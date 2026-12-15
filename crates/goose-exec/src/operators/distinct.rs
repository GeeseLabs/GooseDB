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

use std::sync::Arc;

use goose_common::ErrorCode;
use goose_ir::SetOp;
use goose_types::Schema;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use super::hash_agg::GenericAggTable;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

#[derive(Clone)]
pub(crate) struct SetResources {
    pub pool: Option<Arc<MemoryPool>>,
    pub spill: Option<Arc<dyn SpillRuntime>>,
    pub metrics: Arc<OperatorMetrics>,
}

impl SetResources {
    pub(crate) fn collector(&self, drivers: usize) -> SpillableBatchBuffer {
        SpillableBatchBuffer::new(
            self.pool.clone(),
            self.spill.clone(),
            self.metrics.clone(),
            "SetOperationExec",
        )
        .split_budget(drivers.saturating_mul(2))
    }

    fn charge(&self) -> MemoryReservation {
        MemoryReservation::new(self.pool.clone(), "SetOperationExec")
    }
}

pub(crate) struct SetOperation<'a> {
    pub cancelled: Option<&'a std::sync::atomic::AtomicBool>,
    pub parent_cancelled: Option<&'a std::sync::atomic::AtomicBool>,
    pub resources: SetResources,
    pub schema: Arc<Schema>,
    pub op: SetOp,
    pub all: bool,
    pub batch_size: usize,
}

impl SetOperation<'_> {
    fn check_cancelled(&self) -> exn::Result<(), ExecError> {
        if goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            || [self.cancelled, self.parent_cancelled]
                .into_iter()
                .flatten()
                .any(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
        {
            exn::bail!(ExecError::cancelled("Set operation cancelled"));
        }
        Ok(())
    }

    fn visit(
        &self,
        input: &BatchStream,
        mut visit: impl FnMut(&RowVector, &[u64]) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let mut scratch = self.resources.charge();
        input.visit_batches(self.resources.pool.as_ref(), |b| {
            let rows = b.active_rows();
            if rows == 0 {
                return Ok(());
            }
            let byte_width = b.decoded_bytes().div_ceil(rows).saturating_add(24);
            let cap = self.resources.pool.as_ref().map_or(usize::MAX, |p| {
                (p.limit_bytes() / 12 / byte_width.max(1)).max(1)
            });
            // Work on bounded physical slices even when a producer returns a large selected batch.
            for start in (0..b.num_rows).step_by(cap.min(u32::MAX as usize)) {
                self.check_cancelled()?;
                let slice = b.slice(start, cap.min(u32::MAX as usize).min(b.num_rows - start));
                let n = slice.active_rows();
                if n == 0 {
                    continue;
                }
                scratch.try_resize(slice.decoded_bytes().saturating_add(n.saturating_mul(24)))?;
                let mut dense = slice.compact();
                let mut hashes = vec![0; dense.num_rows];
                let width = dense.columns.len();
                for (i, col) in dense.columns.iter_mut().enumerate() {
                    if matches!(col.as_ref(), Vector::Dictionary(_)) {
                        *col = Arc::new(Vector::Flat(col.to_flat()));
                    }
                    goose_vector::hash_key_column(col, &mut hashes, i, width);
                }
                visit(&dense, &hashes)?;
            }
            Ok(())
        })
    }

    fn in_memory(
        &self,
        left: &BatchStream,
        right: &BatchStream,
    ) -> exn::Result<BatchStream, ExecError> {
        let mut keys = GenericAggTable::for_set(&self.schema);
        let mut counts = Vec::<usize>::new();
        let mut table = self.resources.charge();
        table.try_resize(keys.approx_memory_bytes())?;
        self.visit(right, |b, h| {
            let rows: Vec<_> = (0..b.num_rows as u32).collect();
            keys.visit_set_keys::<true>(b, &rows, h, |_, g| {
                let id = g.expect("inserted key");
                if id == counts.len() {
                    counts.push(0);
                }
                counts[id] += 1;
            });
            table.try_resize(
                keys.approx_memory_bytes()
                    .saturating_add(counts.capacity() * std::mem::size_of::<usize>()),
            )
        })?;
        let mut out = self.resources.collector(1);
        self.visit(left, |b, h| {
            let rows: Vec<_> = (0..b.num_rows as u32).collect();
            let mut selected = Vec::new();
            if self.op == SetOp::Except && !self.all {
                keys.visit_set_keys::<true>(b, &rows, h, |r, g| {
                    if g == Some(counts.len()) {
                        counts.push(0);
                        selected.push(r);
                    }
                });
                table.try_resize(
                    keys.approx_memory_bytes()
                        .saturating_add(counts.capacity() * std::mem::size_of::<usize>()),
                )?;
            } else {
                keys.visit_set_keys::<false>(b, &rows, h, |r, g| {
                    let matched = g.is_some_and(|i| {
                        if counts[i] == 0 {
                            return false;
                        }
                        if self.all {
                            counts[i] -= 1;
                        } else {
                            counts[i] = 0;
                        }
                        true
                    });
                    if matched == (self.op == SetOp::Intersect) {
                        selected.push(r);
                    }
                });
            }
            for chunk in selected.chunks(self.batch_size.max(1)) {
                let mut batch = b.take(chunk);
                batch.schema = self.schema.clone();
                out.push(batch)?;
            }
            Ok(())
        })?;
        out.finish()
    }

    fn partition(
        &self,
        input: &BatchStream,
        depth: u32,
    ) -> exn::Result<Vec<BatchStream>, ExecError> {
        let mut parts: Vec<_> = (0..8)
            .map(|_| self.resources.collector(1).spill_output(true))
            .collect();
        self.visit(input, |b, h| {
            let mut ids: [Vec<u32>; 8] = Default::default();
            for (i, &hash) in h.iter().enumerate() {
                let part = (goose_common::hash::hash_u64(hash ^ u64::from(depth)) & 7) as usize;
                ids[part].push(i as u32);
            }
            for (part, rows) in parts.iter_mut().zip(ids) {
                if !rows.is_empty() {
                    part.push(b.take(&rows))?;
                }
            }
            Ok(())
        })?;
        parts
            .into_iter()
            .map(SpillableBatchBuffer::finish)
            .collect()
    }

    pub fn evaluate(
        &self,
        left: BatchStream,
        right: BatchStream,
        depth: u32,
    ) -> exn::Result<BatchStream, ExecError> {
        match self.in_memory(&left, &right) {
            Err(err)
                if err.code == ErrorCode::MemoryLimitExceeded
                    && self.resources.spill.is_some()
                    && depth < 8 => {}
            result => return result,
        }
        let lhs = self.partition(&left, depth)?;
        drop(left);
        let rhs = self.partition(&right, depth)?;
        drop(right);
        let mut out = self.resources.collector(1);
        for (l, r) in lhs.into_iter().zip(rhs) {
            self.evaluate(l, r, depth + 1)?
                .visit_batches(None, |b| out.push(b))?;
        }
        out.finish()
    }
}
#[cfg(test)]
mod tests {
    use goose_types::DataType;
    use goose_types::Field;
    use goose_value::ScalarValue;

    use super::*;

    fn set_operation_with_drivers(
        left: &[RowVector],
        right: &[RowVector],
        op: SetOp,
        all: bool,
        schema: Arc<Schema>,
        batch_size: usize,
        _drivers: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let resources = SetResources {
            pool: None,
            spill: None,
            metrics: OperatorMetrics::new_arc(),
        };
        let input = |rows: &[RowVector]| -> exn::Result<BatchStream, ExecError> {
            let mut c = resources.collector(1);
            for b in rows {
                c.push(b.clone())?;
            }
            c.finish()
        };
        let left = input(left)?;
        let right = input(right)?;
        SetOperation {
            cancelled: None,
            parent_cancelled: None,
            resources: resources.clone(),
            schema,
            op,
            all,
            batch_size,
        }
        .evaluate(left, right, 0)?
        .into_batches()
    }

    #[test]
    fn partitioned_set_stream_reports_rows_before_replay() {
        let resources = SetResources {
            pool: None,
            spill: Some(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            ))),
            metrics: OperatorMetrics::new_arc(),
        };
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
        let values = (0..64).map(ScalarValue::Int32).collect::<Vec<_>>();
        let column = Arc::new(Vector::from_scalars(&DataType::Int32, &values).unwrap());
        let mut input = resources.collector(1);
        input
            .push(RowVector::new(schema.clone(), vec![column]).unwrap())
            .unwrap();
        let op = SetOperation {
            cancelled: None,
            parent_cancelled: None,
            resources: resources.clone(),
            schema,
            op: SetOp::Intersect,
            all: false,
            batch_size: 8,
        };
        let input = input.finish().unwrap();
        let parts = op.partition(&input, 1).unwrap();
        assert_eq!(parts.iter().map(|part| part.num_rows()).sum::<usize>(), 64);
        for part in parts {
            let rows = part.num_rows();
            let stream = part;
            assert_eq!(stream.num_rows(), rows);
            assert_eq!(
                stream
                    .into_batches()
                    .unwrap()
                    .iter()
                    .map(RowVector::active_rows)
                    .sum::<usize>(),
                rows
            );
        }
    }

    #[test]
    fn positional_sets_partition_nulls_duplicates_and_unmatched_keys() {
        let ty = DataType::Decimal(18, 2);
        let make = |right: bool| {
            let name = if right { "rhs" } else { "lhs" };
            let schema = Arc::new(Schema::new(vec![
                Field::new(name, DataType::Int32, false),
                Field::new(name, ty.clone(), true),
            ]));
            let mut k = Vec::new();
            let mut v = Vec::new();
            // Each key has two distinct rows on the left. The right has one matching NULL for half
            // of them.
            for i in 0..2048 {
                if right && i % 2 == 1 {
                    continue;
                }
                let values = if right {
                    vec![ScalarValue::Null(ty.clone())]
                } else {
                    vec![
                        ScalarValue::Null(ty.clone()),
                        ScalarValue::Null(ty.clone()),
                        ScalarValue::Decimal128(7, 18, 2),
                    ]
                };
                for val in values {
                    k.push(ScalarValue::Int32(i));
                    v.push(val);
                }
            }
            RowVector::new(
                schema,
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int32, &k).unwrap()),
                    Arc::new(Vector::from_scalars(&ty, &v).unwrap()),
                ],
            )
            .unwrap()
        };
        let left = make(false);
        let right = make(true);
        for (op, all, expected) in [
            (SetOp::Intersect, false, 1024),
            (SetOp::Intersect, true, 1024),
            (SetOp::Except, false, 3072),
            (SetOp::Except, true, 5120),
        ] {
            let result = set_operation_with_drivers(
                std::slice::from_ref(&left),
                std::slice::from_ref(&right),
                op,
                all,
                left.schema.clone(),
                128,
                4,
            )
            .unwrap();
            assert_eq!(result.iter().map(|b| b.num_rows).sum::<usize>(), expected);
            let mut counts = vec![[0; 2]; 2048];
            for b in result {
                assert!(b.num_rows <= 128);
                for r in 0..b.num_rows {
                    let ScalarValue::Int32(k) = b.column(0).get_scalar(r) else {
                        panic!()
                    };
                    counts[k as usize][usize::from(b.column(1).is_null(r))] += 1;
                }
            }
            for (k, count) in counts.into_iter().enumerate() {
                let matched = usize::from(k % 2 == 0);
                assert_eq!(
                    count,
                    match (op, all) {
                        (SetOp::Intersect, _) => [0, matched],
                        (SetOp::Except, true) => [1, 2 - matched],
                        (SetOp::Except, false) => [1, 1 - matched],
                    }
                );
            }
        }
        let zero = Arc::new(Schema::new(vec![]));
        for (n, expected) in [(0, 0), (5, 1)] {
            let b = RowVector::new_with_rows(zero.clone(), vec![], n).unwrap();
            let result =
                set_operation_with_drivers(&[b], &[], SetOp::Except, false, zero.clone(), 4, 1)
                    .unwrap();
            assert_eq!(result.iter().map(|b| b.num_rows).sum::<usize>(), expected);
        }
    }
}
