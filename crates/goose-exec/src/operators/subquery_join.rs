// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The final equality of an IN mark is tested inside its correlated domain.
//! An empty domain, a missing member, and a NULL member have distinct results.
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::exchange::CompiledKeys;
use super::hash_join::lookup::KeyScratch;
use super::hash_join::lookup::Lookup;
use super::hash_join::lookup::LookupUse;
use super::hash_join::lookup::Probe;
use super::hash_join::lookup::equal_value;
use super::hash_join::take_with_null_sentinel;
use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_filter;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::pool::MorselThreadPool;

struct ResidualProjection<'a> {
    predicate: &'a Expr,
    schema: Arc<Schema>,
    compiled: Option<CompiledProgram>,
    left_filter_cols: Vec<usize>,
    right_filter_cols: Vec<usize>,
    fallible: bool,
}

impl<'a> ResidualProjection<'a> {
    fn new(predicate: &'a Expr, left: &Schema, right: &Schema) -> exn::Result<Self, ExecError> {
        let combined = left.merge(right);
        let mut keys = HashSet::new();
        predicate.referenced_ids_in(&combined, &mut keys);
        let columns = |schema: &Schema| {
            schema
                .fields
                .iter()
                .enumerate()
                .filter_map(|(index, field)| keys.contains(&field.column_id()).then_some(index))
                .collect::<Vec<_>>()
        };
        let left_filter_cols = columns(left);
        let right_filter_cols = columns(right);
        let positions = left_filter_cols
            .iter()
            .copied()
            .chain(right_filter_cols.iter().map(|index| left.len() + index))
            .collect::<Vec<_>>();
        let schema = Arc::new(combined.project(&positions).map_err(ExecError::from)?);
        let compiled = ExprCompiler::compile_filter_arc(predicate, Arc::clone(&schema), None).ok();
        let fallible = !goose_function::expr_is_infallible(predicate, Some(&schema));
        Ok(Self {
            predicate,
            schema,
            compiled,
            left_filter_cols,
            right_filter_cols,
            fallible,
        })
    }
}

struct Membership {
    _null_rows_charge: MemoryReservation,
    index: Lookup,
    null_domains: Option<Lookup>,
    null_rows: Vec<u32>,
}

struct Candidates<'a> {
    left: &'a RowVector,
    right: &'a RowVector,
    residual: Option<&'a ResidualProjection<'a>>,
    chunk_limit: usize,
    rows: Vec<u32>,
    repeated: Vec<u32>,
}

impl Candidates<'_> {
    fn visit_qualifying(
        &mut self,
        domain: &Probe<'_>,
        left_row: usize,
        row_map: Option<&[u32]>,
        mut visit: impl FnMut(u32) -> bool,
    ) -> exn::Result<(), ExecError> {
        let map = |row| row_map.map_or(row, |map| map[row as usize]);
        let Some(projection) = self.residual else {
            domain.visit(left_row, |row| visit(map(row)));
            return Ok(());
        };
        let mut result = Ok(true);
        domain.visit(left_row, |right_row| {
            self.rows.push(map(right_row));
            if self.rows.len() == self.chunk_limit {
                result = self.apply(projection, left_row, &mut visit);
                self.rows.clear();
            }
            matches!(result, Ok(true))
        });
        if result? && !self.rows.is_empty() {
            self.apply(projection, left_row, &mut visit)?;
            self.rows.clear();
        }
        Ok(())
    }

    fn apply(
        &mut self,
        projection: &ResidualProjection<'_>,
        left_row: usize,
        visit: &mut impl FnMut(u32) -> bool,
    ) -> exn::Result<bool, ExecError> {
        self.repeated.resize(self.rows.len(), left_row as u32);
        self.repeated.fill(left_row as u32);
        let columns = projection
            .left_filter_cols
            .iter()
            .map(|&column| Arc::new(self.left.column(column).take(&self.repeated)))
            .chain(
                projection
                    .right_filter_cols
                    .iter()
                    .map(|&column| Arc::new(self.right.column(column).take(&self.rows))),
            )
            .collect();
        let pairs = RowVector::new_with_rows(projection.schema.clone(), columns, self.rows.len())
            .map_err(ExecError::from_vector)?;
        let selected = match projection
            .compiled
            .as_ref()
            .and_then(|program| program.try_eval_filter_trusted(&pairs, None))
        {
            Some(result) => result?,
            None => eval_filter(projection.predicate, &pairs)?,
        };
        Ok(self
            .rows
            .iter()
            .copied()
            .enumerate()
            .filter_map(|(pos, row)| selected.is_selected(pos).then_some(row))
            .all(visit))
    }

    fn any(
        &mut self,
        domain: &Probe<'_>,
        row: usize,
        row_map: Option<&[u32]>,
    ) -> exn::Result<bool, ExecError> {
        if self.residual.is_none() {
            return Ok(domain.contains(row));
        }
        let mut found = false;
        self.visit_qualifying(domain, row, row_map, |_| {
            found = true;
            false
        })?;
        Ok(found)
    }
}

pub(crate) struct SubqueryJoin<'a> {
    right: &'a RowVector,
    kind: JoinType,
    on: &'a [(Expr, Expr)],
    probe_keys: CompiledKeys,
    schema: Arc<Schema>,
    drivers: usize,
    batch_size: usize,
    build: Vec<FlatVector>,
    domain_len: usize,
    domain: Lookup,
    membership: Option<Membership>,
    residual: Option<ResidualProjection<'a>>,
    _charges: Vec<MemoryReservation>,
}

fn key_slabs(keys: &[FlatVector]) -> SharedSlabs {
    let mut slabs = SharedSlabs::default();
    for key in keys {
        key.visit_allocations(&mut |id, bytes| {
            slabs.insert((id, bytes), bytes);
        });
    }
    slabs
}

pub(crate) fn reserved_lookup(
    keys: Vec<FlatVector>,
    rows: usize,
    drivers: usize,
    memory: Option<Arc<MemoryPool>>,
    donor: Option<&mut MemoryReservation>,
) -> exn::Result<(Lookup, MemoryReservation), ExecError> {
    lookup_for(keys, rows, drivers, memory, donor, LookupUse::Rows(&[]))
}

fn lookup_for(
    keys: Vec<FlatVector>,
    rows: usize,
    drivers: usize,
    memory: Option<Arc<MemoryPool>>,
    donor: Option<&mut MemoryReservation>,
    usage: LookupUse<'_>,
) -> exn::Result<(Lookup, MemoryReservation), ExecError> {
    let mut charge = MemoryReservation::new(memory.clone(), "SubqueryJoinLookup");
    let slabs = key_slabs(&keys);
    let key_bytes = slabs.values().sum::<usize>();
    charge.charge_batch(0, slabs, donor)?;
    let index = Lookup::build_for(
        keys,
        rows,
        drivers,
        super::hash_join::direct_memory_budget_from_pool(memory.as_ref()),
        usage,
        |total| charge.try_resize(total.saturating_sub(key_bytes)),
    )?;
    // A bitmap does not retain key slabs. Its complete size is already reserved.
    if index.int_bitset_info().is_none() {
        charge.try_resize(index.approx_memory_bytes().saturating_sub(key_bytes))?;
    }
    Ok((index, charge))
}

pub(crate) fn is_fixed_width_scalar_type(dt: &goose_ir::DataType) -> bool {
    match dt {
        goose_ir::DataType::Null
        | goose_ir::DataType::Boolean
        | goose_ir::DataType::Int8
        | goose_ir::DataType::Int16
        | goose_ir::DataType::Int32
        | goose_ir::DataType::Int64
        | goose_ir::DataType::UInt8
        | goose_ir::DataType::UInt16
        | goose_ir::DataType::UInt32
        | goose_ir::DataType::UInt64
        | goose_ir::DataType::Float32
        | goose_ir::DataType::Float64
        | goose_ir::DataType::Decimal(..)
        | goose_ir::DataType::Date32
        | goose_ir::DataType::TimestampMicros => true,
        goose_ir::DataType::Utf8 | goose_ir::DataType::Binary | goose_ir::DataType::Variant => {
            false
        }
    }
}

pub(crate) fn single_scalar_value(
    right: &RowVector,
    schema: &Schema,
) -> exn::Result<goose_ir::ScalarValue, ExecError> {
    let dt = &schema
        .fields
        .last()
        .ok_or_else(|| ExecError::internal("Missing subquery output"))?
        .data_type;
    let column = right
        .columns
        .first()
        .ok_or_else(|| ExecError::internal("Missing scalar payload"))?;
    let row = if right.active_rows() == 1 {
        if right.selection.is_some() {
            let compact = right.compact();
            return Ok(take_with_null_sentinel(&compact.columns[0], &[0], dt).get_scalar(0));
        }
        0u32
    } else {
        u32::MAX
    };
    Ok(take_with_null_sentinel(column, &[row], dt).get_scalar(0))
}

impl<'a> SubqueryJoin<'a> {
    #[expect(
        clippy::too_many_arguments,
        reason = "The join binds the input schemas, keys, predicates and execution resources"
    )]
    pub(crate) fn build(
        left: &Schema,
        right: &'a RowVector,
        kind: JoinType,
        on: &'a [(Expr, Expr)],
        residual: Option<&'a Expr>,
        schema: Arc<Schema>,
        drivers: usize,
        batch_size: usize,
        memory: Option<Arc<MemoryPool>>,
    ) -> exn::Result<Self, ExecError> {
        let pool = MorselThreadPool::global();
        let drivers = drivers.max(1);
        let domain_len = match kind {
            JoinType::LeftMarkIn => on
                .len()
                .checked_sub(1)
                .ok_or_else(|| ExecError::internal("IN mark requires membership keys"))?,
            JoinType::Single | JoinType::LeftMark => on.len(),
            _ => {
                return Err(exn::Exn::new(ExecError::internal(
                    "Expected mark or scalar join",
                )));
            }
        };
        let build_keys_compiled =
            CompiledKeys::new(on.iter().map(|(_, r)| r.clone()).collect(), &right.schema);
        let build = pool
            .map(on.len(), drivers, |i| {
                build_keys_compiled.eval_one(i, right).map(|v| v.to_flat())
            })
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        let probe_keys = CompiledKeys::new(
            on.iter().map(|(l, _)| l.clone()).collect(),
            &Arc::new(left.clone()),
        );
        let mut build_keys = MemoryReservation::new(memory.clone(), "SubqueryJoinKeys");
        build_keys.sync_shared_slabs(key_slabs(&build))?;
        // An unfiltered EXISTS only calls contains(). Scalar joins and residual
        // predicates need row IDs, and IN must distinguish NULL from an empty domain.
        let usage = if kind == JoinType::LeftMark
            && residual.is_none()
            && let ([(probe, _)], [key]) = (on, build.as_slice())
            && probe.data_type(left).ok() == Some(key.data_type())
        {
            LookupUse::Exists
        } else {
            LookupUse::Rows(&[])
        };
        let (domain, domain_charge) = lookup_for(
            build[..domain_len].to_vec(),
            right.num_rows,
            drivers,
            memory.clone(),
            None,
            usage,
        )?;
        let mut charges = vec![build_keys, domain_charge];
        let mut lookup = |keys, rows| {
            let (index, charge) = reserved_lookup(keys, rows, drivers, memory.clone(), None)?;
            charges.push(charge);
            Ok::<_, exn::Exn<ExecError>>(index)
        };
        let residual = residual
            .map(|predicate| ResidualProjection::new(predicate, left, &right.schema))
            .transpose()?;
        // An infallible residual can only affect matching or NULL members. Fallible
        // residuals must also see nonmatching members in the correlated domain.
        let membership = if kind == JoinType::LeftMarkIn
            && residual
                .as_ref()
                .is_none_or(|projection| !projection.fallible)
        {
            let mut null_rows_charge =
                MemoryReservation::new(memory.clone(), "SubqueryJoinNullRows");
            let mut nulls = Vec::new();
            if let Some(valid) = build[domain_len].nulls() {
                let count = right.num_rows - valid.count_ones();
                null_rows_charge.try_grow(count * size_of::<u32>())?;
                nulls.reserve_exact(count);
                nulls.extend(
                    (0..right.num_rows)
                        .filter(|&row| !valid.is_set(row))
                        .map(|row| row as u32),
                );
            }
            let null_domains = if nulls.is_empty() {
                None
            } else {
                Some(lookup(
                    build[..domain_len].iter().map(|v| v.take(&nulls)).collect(),
                    nulls.len(),
                )?)
            };
            Some(Membership {
                index: lookup(build.clone(), right.num_rows)?,
                _null_rows_charge: null_rows_charge,
                null_domains,
                null_rows: nulls,
            })
        } else {
            None
        };

        Ok(Self {
            right,
            kind,
            on,
            probe_keys,
            schema,
            drivers,
            batch_size,
            build,
            domain_len,
            domain,
            membership,
            residual,
            _charges: charges,
        })
    }

    pub(crate) fn probe(&self, left: &[RowVector]) -> exn::Result<Vec<RowVector>, ExecError> {
        if self.kind == JoinType::Single
            && self.on.is_empty()
            && self.residual.is_none()
            && self
                .schema
                .fields
                .last()
                .is_some_and(|f| is_fixed_width_scalar_type(&f.data_type))
        {
            let right_rows = self.right.active_rows();
            let has_left_rows = left.iter().any(|b| b.active_rows() > 0);
            if right_rows > 1 && has_left_rows {
                exn::bail!(ExecError::invalid_sql(
                    "Scalar subquery returned more than one row"
                ));
            }
            let scalar = single_scalar_value(self.right, &self.schema)?;
            let mut out = Vec::with_capacity(left.len());
            for b in left {
                if b.num_rows == 0 {
                    continue;
                }
                let mut columns = b.columns.clone();
                columns.push(Arc::new(Vector::new_constant(scalar.clone(), b.num_rows)));
                out.push(RowVector {
                    schema: self.schema.clone(),
                    columns,
                    num_rows: b.num_rows,
                    selection: b.selection.clone(),
                });
            }
            return Ok(out);
        }
        let domain_len = self.domain_len;
        let pool = MorselThreadPool::global();
        let size = self.batch_size.max(1);
        let mut pieces = Vec::new();
        for b in left {
            for offset in (0..b.num_rows).step_by(size) {
                pieces.push(b.slice(offset, size.min(b.num_rows - offset)));
            }
        }
        pool.map(pieces.len(), self.drivers, |i| {
            let batch = pieces[i].compact();
            let n = batch.num_rows;
            let keys = self
                .probe_keys
                .eval(&batch)?
                .into_iter()
                .map(|v| v.to_flat())
                .collect::<Vec<_>>();
            let (mut d, mut m, mut u) = (
                KeyScratch::default(),
                KeyScratch::default(),
                KeyScratch::default(),
            );
            let domain = self.domain.probe(&keys[..domain_len], n, d.buffers());
            let members = self.membership.as_ref().map(|membership| {
                (
                    membership.index.probe(&keys, n, m.buffers()),
                    membership
                        .null_domains
                        .as_ref()
                        .map(|v| v.probe(&keys[..domain_len], n, u.buffers())),
                    membership.null_rows.as_slice(),
                )
            });
            let mut values = MutableBitmap::with_capacity(n);
            let mut validity = MutableBitmap::with_capacity(n);
            let mut payload = Vec::new();
            let mut candidates = Candidates {
                left: &batch,
                right: self.right,
                residual: self.residual.as_ref(),
                chunk_limit: size,
                rows: Vec::new(),
                repeated: Vec::new(),
            };
            for row in 0..n {
                let (mark, valid) = match self.kind {
                    JoinType::LeftMark => (candidates.any(&domain, row, None)?, true),
                    JoinType::Single => {
                        let mut first = None;
                        let mut duplicate = false;
                        candidates.visit_qualifying(&domain, row, None, |matched| {
                            if first.is_some() {
                                duplicate = true;
                                false
                            } else {
                                first = Some(matched);
                                true
                            }
                        })?;
                        if duplicate {
                            exn::bail!(ExecError::invalid_sql(
                                "Scalar subquery returned more than one row"
                            ));
                        }
                        payload.push(first.unwrap_or(u32::MAX));
                        continue;
                    }
                    JoinType::LeftMarkIn => {
                        let probe = &keys[domain_len];
                        if probe.is_null(row) {
                            (false, !candidates.any(&domain, row, None)?)
                        } else if let Some((set, null_domains, null_rows)) = &members {
                            if candidates.any(set, row, None)? {
                                (true, true)
                            } else {
                                let unknown = if let Some(set) = null_domains.as_ref() {
                                    candidates.any(set, row, Some(null_rows))?
                                } else {
                                    false
                                };
                                (false, !unknown)
                            }
                        } else {
                            let member = &self.build[domain_len];
                            let mut unknown = false;
                            let mut matched = false;
                            candidates.visit_qualifying(&domain, row, None, |r| {
                                unknown |= member.is_null(r as usize);
                                matched = equal_value(probe, row, member, r as usize);
                                !matched
                            })?;
                            (matched, matched || !unknown)
                        }
                    }
                    _ => unreachable!(),
                };
                values.push(mark);
                validity.push(valid);
            }
            let column = if self.kind == JoinType::Single {
                let dt = &self
                    .schema
                    .fields
                    .last()
                    .ok_or_else(|| ExecError::internal("Missing subquery output"))?
                    .data_type;
                let column = self
                    .right
                    .columns
                    .first()
                    .ok_or_else(|| ExecError::internal("Missing scalar payload"))?;
                let v = take_with_null_sentinel(column, &payload, dt);
                if *dt == goose_ir::DataType::Null {
                    v
                } else {
                    Vector::Flat(v.to_flat())
                }
            } else {
                let valid = validity.freeze();
                Vector::Flat(FlatVector::Boolean {
                    values: values.freeze(),
                    len: n,
                    nulls: (!valid.all_set()).then_some(valid),
                })
            };
            let mut columns = batch.columns;
            columns.push(Arc::new(column));
            RowVector::new_with_rows(self.schema.clone(), columns, n)
                .map_err(ExecError::from_vector)
        })
        .into_iter()
        .collect()
    }
}

#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "Tests exercise all join parameters"
)]
pub(crate) fn execute(
    left: Vec<RowVector>,
    right: &RowVector,
    kind: JoinType,
    on: &[(Expr, Expr)],
    residual: Option<&Expr>,
    schema: Arc<Schema>,
    drivers: usize,
    batch_size: usize,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let Some(first) = left.first() else {
        return Ok(Vec::new());
    };
    SubqueryJoin::build(
        &first.schema,
        right,
        kind,
        on,
        residual,
        schema,
        drivers,
        batch_size,
        None,
    )?
    .probe(&left)
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarValue::Boolean;
    use goose_ir::ScalarValue::Int64;
    use goose_ir::ScalarValue::Null;
    use goose_ir::ScalarValue::Utf8;
    use goose_ir::col_ref;
    use goose_ir::lit;

    use super::*;

    fn batch(fields: Vec<Field>, columns: Vec<Vec<goose_ir::ScalarValue>>) -> RowVector {
        let schema = Arc::new(Schema::new(fields));
        let columns = schema
            .fields
            .iter()
            .zip(columns)
            .map(|(field, values)| {
                Arc::new(Vector::from_scalars(&field.data_type, &values).unwrap())
            })
            .collect();
        RowVector::new(schema, columns).unwrap()
    }

    fn int_field(name: &str) -> Field {
        Field::new(name, DataType::Int64, true).with_id(goose_ir::next_column_id())
    }

    #[test]
    fn exists_bitmap_tracks_only_present_non_null_keys_and_releases_memory() {
        let left = batch(
            vec![int_field("probe")],
            vec![vec![
                Int64(-65),
                Int64(-64),
                Int64(0),
                Int64(1),
                Null(DataType::Int64),
            ]],
        );
        let right = batch(
            vec![int_field("member")],
            vec![
                (0..65_536)
                    .map(|i| match i % 3 {
                        0 => Int64(-65),
                        1 => Int64(0),
                        _ => Null(DataType::Int64),
                    })
                    .collect(),
            ],
        );
        let keys = [(
            col_ref(&left.schema.fields[0]),
            col_ref(&right.schema.fields[0]),
        )];
        let output = Arc::new(left.schema.merge(&Schema::new(vec![Field::new(
            "mark",
            DataType::Boolean,
            false,
        )])));
        let pool = MemoryPool::new(600 * 1024);
        let join = SubqueryJoin::build(
            &left.schema,
            &right,
            JoinType::LeftMark,
            &keys,
            None,
            output,
            2,
            64,
            Some(pool.clone()),
        )
        .unwrap();
        let (min, _, bits, _) = join.domain.int_bitset_info().unwrap();
        assert_eq!((min, bits), (-65, [1, 2].as_slice()));
        let held = pool.reserved_bytes();
        assert_eq!(held, key_slabs(&join.build).values().sum::<usize>() + 16);
        let out = join.probe(&[left]).unwrap();
        for (i, expected) in [true, false, true, false, false].into_iter().enumerate() {
            assert_eq!(out[0].column(1).get_scalar(i), Boolean(expected));
        }
        drop(join);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn exists_preserves_row_ids_for_residuals_and_falls_back_for_sparse_keys() {
        let left = batch(vec![int_field("probe")], vec![vec![Int64(1), Int64(2)]]);
        let output = Arc::new(left.schema.merge(&Schema::new(vec![Field::new(
            "mark",
            DataType::Boolean,
            false,
        )])));
        let right = batch(
            vec![int_field("member"), int_field("flag")],
            vec![
                vec![Int64(1), Int64(1), Int64(2)],
                vec![Int64(0), Int64(1), Int64(0)],
            ],
        );
        let predicate = col_ref(&right.schema.fields[1]).eq(lit(1_i64));
        let sparse = batch(
            vec![int_field("member")],
            vec![vec![Int64(i64::MIN), Int64(1), Int64(i64::MAX)]],
        );
        for (build, filter) in [(&right, Some(&predicate)), (&sparse, None)] {
            let keys = [(
                col_ref(&left.schema.fields[0]),
                col_ref(&build.schema.fields[0]),
            )];
            let join = SubqueryJoin::build(
                &left.schema,
                build,
                JoinType::LeftMark,
                &keys,
                filter,
                output.clone(),
                1,
                64,
                None,
            )
            .unwrap();
            assert!(join.domain.int_bitset_info().is_none());
            let out = join.probe(std::slice::from_ref(&left)).unwrap();
            assert_eq!(out[0].column(1).get_scalar(0), Boolean(true));
            assert_eq!(out[0].column(1).get_scalar(1), Boolean(false));
        }
    }

    #[test]
    fn correlated_membership_holds_all_indexes_with_deduplicated_key_buffers() {
        let left = Schema::new(vec![int_field("domain"), int_field("needle")]);
        let right = batch(
            vec![int_field("d"), int_field("member")],
            vec![
                (0..256).map(|i| Int64(i % 8)).collect(),
                (0..256)
                    .map(|i| {
                        if i % 3 == 0 {
                            Null(DataType::Int64)
                        } else {
                            Int64(i)
                        }
                    })
                    .collect(),
            ],
        );
        let keys = (0..2)
            .map(|i| (col_ref(&left.fields[i]), col_ref(&right.schema.fields[i])))
            .collect::<Vec<_>>();
        let make_join = |pool: Arc<MemoryPool>| {
            SubqueryJoin::build(
                &left,
                &right,
                JoinType::LeftMarkIn,
                &keys,
                None,
                Arc::new(left.clone()),
                2,
                64,
                Some(pool),
            )
        };
        let pool = MemoryPool::unbounded();
        let join = make_join(pool.clone()).unwrap();
        let held = pool.reserved_bytes();
        let membership = join.membership.as_ref().unwrap();
        assert!(
            held >= membership.index.approx_memory_bytes()
                + membership.null_rows.len() * size_of::<u32>()
        );
        assert!(membership.null_domains.is_some());
        drop(join);
        assert_eq!(pool.reserved_bytes(), 0);
        let limited = MemoryPool::new(held - 1);
        let err = make_join(limited.clone()).err().unwrap();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        assert!(err.message.contains("SubqueryJoinLookup"));
        assert_eq!(limited.reserved_bytes(), 0);
    }

    #[test]
    fn exists_short_circuits_a_wide_domain_but_in_keeps_fallible_nonmatches() {
        let left = batch(vec![int_field("probe")], vec![vec![Int64(1)]]);
        let count = 4096;
        let right = batch(
            vec![
                int_field("member"),
                int_field("denominator"),
                Field::new("unused", DataType::Utf8, false),
            ],
            vec![
                vec![Int64(2); count],
                std::iter::once(Int64(1))
                    .chain(std::iter::repeat_n(Int64(0), count - 1))
                    .collect(),
                vec![Utf8("wide unused data".repeat(32)); count],
            ],
        );
        let filter = (lit(1_i64) / col_ref(&right.schema.fields[1])).eq(lit(1_i64));
        let projection = ResidualProjection::new(&filter, &left.schema, &right.schema).unwrap();
        assert!(projection.left_filter_cols.is_empty());
        assert_eq!(projection.right_filter_cols, [1]);
        let output = Arc::new(left.schema.merge(&Schema::new(vec![Field::new(
            "mark",
            DataType::Boolean,
            true,
        )])));
        let exists = execute(
            vec![left.clone()],
            &right,
            JoinType::LeftMark,
            &[],
            Some(&filter),
            output.clone(),
            1,
            1,
        )
        .unwrap();
        assert_eq!(exists[0].column(1).get_scalar(0), Boolean(true));
        let failure = execute(
            vec![left.clone()],
            &right,
            JoinType::LeftMarkIn,
            &[(
                col_ref(&left.schema.fields[0]),
                col_ref(&right.schema.fields[0]),
            )],
            Some(&filter),
            output,
            1,
            1,
        )
        .unwrap_err();
        assert_eq!(failure.code, ErrorCode::DivisionByZero);
    }

    #[test]
    fn scalar_reports_a_second_match_across_chunks() {
        let left = batch(vec![int_field("left")], vec![vec![Int64(0)]]);
        let right = batch(vec![int_field("right")], vec![vec![Int64(7), Int64(8)]]);
        let schema = Arc::new(left.schema.merge(&right.schema));
        let result = execute(
            vec![left],
            &right,
            JoinType::Single,
            &[],
            Some(&lit(true)),
            schema,
            1,
            1,
        )
        .unwrap_err();
        assert_eq!(result.code, ErrorCode::InvalidSql);
        assert_eq!(result.message, "Scalar subquery returned more than one row");
    }

    #[test]
    fn uncorrelated_single_emits_constant_and_preserves_selection_and_sql_errors() {
        let mut left = batch(
            vec![int_field("left")],
            vec![vec![Int64(10), Int64(20), Int64(30)]],
        );
        let mut bits = MutableBitmap::with_capacity(3);
        bits.push(true);
        bits.push(false);
        bits.push(true);
        let sel = goose_vector::SelectivityVector::from_bitmap(bits.freeze());
        left = left.with_selection(sel);

        let right_one = batch(vec![int_field("right")], vec![vec![Int64(99)]]);
        let schema = Arc::new(left.schema.merge(&right_one.schema));
        let out = execute(
            vec![left.clone()],
            &right_one,
            JoinType::Single,
            &[],
            None,
            schema.clone(),
            4,
            1024,
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].num_rows, 3);
        assert_eq!(out[0].active_rows(), 2);
        assert!(matches!(out[0].column(1).as_ref(), Vector::Constant(_)));
        assert_eq!(out[0].column(1).get_scalar(0), Int64(99));
        assert_eq!(out[0].column(1).get_scalar(2), Int64(99));

        // Empty right yields NULL constant of the target data type.
        let right_empty = batch(vec![int_field("right")], vec![vec![]]);
        let out_null = execute(
            vec![left.clone()],
            &right_empty,
            JoinType::Single,
            &[],
            None,
            schema.clone(),
            4,
            1024,
        )
        .unwrap();
        assert!(matches!(
            out_null[0].column(1).as_ref(),
            Vector::Constant(_)
        ));
        assert_eq!(out_null[0].column(1).get_scalar(0), Null(DataType::Int64));

        // >1 right rows with active left rows errors.
        let right_two = batch(vec![int_field("right")], vec![vec![Int64(1), Int64(2)]]);
        let err = execute(
            vec![left.clone()],
            &right_two,
            JoinType::Single,
            &[],
            None,
            schema.clone(),
            4,
            1024,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql);
        assert_eq!(err.message, "Scalar subquery returned more than one row");

        // >1 right rows with 0 active left rows does not error.
        let left_inactive = left
            .clone()
            .with_selection(goose_vector::SelectivityVector::empty(3));
        let ok = execute(
            vec![left_inactive],
            &right_two,
            JoinType::Single,
            &[],
            None,
            schema,
            4,
            1024,
        )
        .unwrap();
        assert_eq!(ok[0].active_rows(), 0);

        // Variable-width scalar (e.g. wide Utf8) stays on the regular flat path so each batch
        // does not deep-clone heap payloads outside the pool reservation.
        let right_str = batch(
            vec![Field::new("s", DataType::Utf8, true)],
            vec![vec![Utf8("wide".repeat(64))]],
        );
        let str_schema = Arc::new(left.schema.merge(&right_str.schema));
        let out_str = execute(
            vec![left],
            &right_str,
            JoinType::Single,
            &[],
            None,
            str_schema,
            2,
            1024,
        )
        .unwrap();
        assert_eq!(out_str.len(), 1);
        assert!(matches!(out_str[0].column(1).as_ref(), Vector::Flat(_)));
        assert_eq!(out_str[0].column(1).get_scalar(0), Utf8("wide".repeat(64)));
    }
}
