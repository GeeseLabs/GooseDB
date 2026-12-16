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
use std::sync::OnceLock;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantBuilder;
use goose_ir::hash::TableMap;
use goose_ir::hash::TableSet;
use goose_ir::variant::VariantRef;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_expr_with_active;
use crate::expr_eval::eval_filter;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;

pub struct UnnestOp {
    outer_on: Option<Expr>,
    exprs: Vec<Expr>,
    fields: Vec<Field>,
    batch_size: usize,
    pool: Option<Arc<MemoryPool>>,
    cached_output_schema: OnceLock<(Arc<Schema>, Arc<Schema>)>,
    compiled_exprs: OnceLock<Option<CompiledProgram>>,
    compiled_outer_on: OnceLock<Option<CompiledProgram>>,
    pub metrics: Arc<OperatorMetrics>,
}

impl UnnestOp {
    #[cfg(test)]
    pub fn new(
        outer_on: Option<Expr>,
        exprs: Vec<Expr>,
        fields: Vec<Field>,
        batch_size: usize,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self {
            outer_on,
            exprs,
            fields,
            batch_size: batch_size.max(1),
            pool,
            cached_output_schema: OnceLock::new(),
            compiled_exprs: OnceLock::new(),
            compiled_outer_on: OnceLock::new(),
            metrics: OperatorMetrics::new_arc(),
        }
    }

    pub fn new_compiled(
        outer_on: Option<Expr>,
        exprs: Vec<Expr>,
        fields: Vec<Field>,
        input_schema: &Schema,
        batch_size: usize,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let input_arc = Arc::new(input_schema.clone());
        let mut out_schema = input_schema.clone();
        out_schema.fields.extend(fields.iter().cloned());
        let out_arc = Arc::new(out_schema);
        let compiled_exprs = ExprCompiler::compile_arc(&exprs, Arc::clone(&input_arc), None).ok();
        let compiled_outer_on = outer_on
            .as_ref()
            .filter(|on| !matches!(on, Expr::Literal(ScalarValue::Boolean(true))))
            .and_then(|on| ExprCompiler::compile_filter_arc(on, Arc::clone(&out_arc), None).ok());
        Self {
            outer_on,
            exprs,
            fields,
            batch_size: batch_size.max(1),
            pool,
            cached_output_schema: OnceLock::from((input_arc, out_arc)),
            compiled_exprs: OnceLock::from(compiled_exprs),
            compiled_outer_on: OnceLock::from(compiled_outer_on),
            metrics: OperatorMetrics::new_arc(),
        }
    }

    fn output_schema_for(&self, input_schema: &Arc<Schema>) -> Arc<Schema> {
        let (cached_in, cached_out) = self.cached_output_schema.get_or_init(|| {
            let mut schema = input_schema.as_ref().clone();
            schema.fields.extend(self.fields.iter().cloned());
            (Arc::clone(input_schema), Arc::new(schema))
        });
        if Arc::ptr_eq(cached_in, input_schema) || cached_in.as_ref() == input_schema.as_ref() {
            Arc::clone(cached_out)
        } else {
            let mut schema = input_schema.as_ref().clone();
            schema.fields.extend(self.fields.iter().cloned());
            Arc::new(schema)
        }
    }

    pub fn process(
        &self,
        batch: RowVector,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let started = Instant::now();
        let active = batch.active_rows();
        self.metrics.add_rows_in(active as u64);
        self.metrics.add_batches_in(1);
        if active == 0 {
            return Ok(());
        }
        let mut inputs = MemoryReservation::new(self.pool.clone(), "UnnestExec inputs");
        let mut retained = TableSet::default();
        if self.pool.is_some() {
            batch.visit_allocations(|id, _| {
                retained.insert(id);
            });
        }
        let compiled_exprs = self.compiled_exprs.get_or_init(|| {
            ExprCompiler::compile_arc(&self.exprs, Arc::clone(&batch.schema), None).ok()
        });
        let raw_vectors = match compiled_exprs
            .as_ref()
            .and_then(|p| p.try_eval_trusted_with_active(&batch, batch.selection.as_ref()))
        {
            Some(result) => result?,
            None => self
                .exprs
                .iter()
                .map(|expr| eval_expr_with_active(expr, &batch, batch.selection.as_ref()))
                .collect::<exn::Result<Vec<_>, ExecError>>()?,
        };
        let vectors = raw_vectors
            .into_iter()
            .map(|values| {
                if !matches!(values.data_type(), DataType::Variant | DataType::Null) {
                    exn::bail!(ExecError::type_mismatch("UNNEST expects a VARIANT array"));
                }
                if self.pool.is_some() {
                    let mut bytes = 0usize;
                    values.visit_allocations(&mut |id, size| {
                        if retained.insert(id) {
                            bytes = bytes.saturating_add(size);
                        }
                    });
                    inputs.try_grow(bytes)?;
                }
                Ok(values)
            })
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let schema = self.output_schema_for(&batch.schema);
        let mut charge = MemoryReservation::new(self.pool.clone(), "UnnestExec");
        let mut chunk = Chunk::new(vectors.len(), self.fields.len() > vectors.len());
        let mut arrays = Vec::with_capacity(vectors.len());
        let mut elements = Vec::with_capacity(vectors.len());
        let fixed = std::mem::size_of::<u32>().saturating_add(schema.len().saturating_mul(48));
        let condition = self
            .outer_on
            .as_ref()
            .filter(|on| !matches!(on, Expr::Literal(ScalarValue::Boolean(true))));
        if vectors.len() == 1
            && condition.is_none()
            && let Vector::Dictionary(dict) = vectors[0].as_ref()
            && self.try_process_dictionary(
                &batch,
                active,
                dict,
                &schema,
                fixed,
                &mut charge,
                &mut emit,
            )?
        {
            self.metrics
                .add_wall_ns(started.elapsed().as_nanos() as u64);
            return Ok(());
        }
        let mut variant_builder = VariantBuilder::new();
        let mut flush =
            |chunk: &mut Chunk, charge: &mut MemoryReservation, fallback: Option<usize>| {
                let out = if let Some(row) = fallback {
                    charge.try_grow(fixed)?;
                    let mut columns = batch.take(&[row as u32]).columns;
                    columns.extend(self.fields.iter().map(|f| {
                        Arc::new(Vector::new_constant(
                            ScalarValue::Null(f.data_type.clone()),
                            1,
                        ))
                    }));
                    RowVector::new(schema.clone(), columns).map_err(ExecError::from_vector)?
                } else {
                    let out = chunk.take(&batch, &schema)?;
                    if let Some(on) = condition {
                        let compiled_on = self.compiled_outer_on.get_or_init(|| {
                            ExprCompiler::compile_filter_arc(on, Arc::clone(&out.schema), None).ok()
                        });
                        let selected = match compiled_on
                            .as_ref()
                            .and_then(|p| p.try_eval_filter_trusted(&out, None))
                        {
                            Some(result) => result?,
                            None => eval_filter(on, &out)?,
                        };
                        if selected.active_count() == out.num_rows {
                            out
                        } else {
                            out.take(&selected.to_indices())
                        }
                    } else {
                        out
                    }
                };
                let n = out.num_rows;
                if n > 0 {
                    self.metrics.add_rows_out(n as u64);
                    self.metrics.add_batches_out(1);
                    emit(out)?;
                }
                charge.clear();
                Ok::<_, exn::Exn<ExecError>>(n)
            };
        let mut reserved = 0usize;
        let bulk_grow = fixed.saturating_mul(self.batch_size.min(256));
        for row in 0..batch.num_rows {
            if batch
                .selection
                .as_ref()
                .is_some_and(|s| !s.is_selected(row))
            {
                continue;
            }
            arrays.clear();
            for vector in &vectors {
                arrays.push(match vector.variant_at(row) {
                    None | Some(VariantRef::JsonNull) => None,
                    Some(VariantRef::Array(array)) => Some(array),
                    Some(_) => exn::bail!(ExecError::type_mismatch(
                        "UNNEST encountered a non-array VARIANT"
                    )),
                });
            }
            let count = arrays.iter().flatten().map(|a| a.len()).max().unwrap_or(0);
            let mut matched = 0;
            for index in 0..count {
                elements.clear();
                elements.extend(arrays.iter().map(|a| a.as_ref().and_then(|a| a.get(index))));
                let encoded_bytes = elements.iter().flatten().fold(0usize, |n, value| {
                    n.saturating_add(value.encoded_size_upper_bound())
                });
                let arena_limit = u32::MAX as usize;
                if encoded_bytes > arena_limit {
                    exn::bail!(ExecError::overflow(
                        "UNNEST row exceeds the Variant arena limit"
                    ));
                }
                if chunk.encoded_bytes.saturating_add(encoded_bytes) > arena_limit {
                    matched += flush(&mut chunk, &mut charge, None)?;
                    reserved = 0;
                }
                // Allow for growing builder capacities, temporary encodings, and the final arena.
                let bytes = fixed.saturating_add(encoded_bytes.saturating_mul(4));
                if reserved < bytes {
                    let deficit = bytes - reserved;
                    let chunk_grow = deficit.max(bulk_grow);
                    match charge.try_grow(chunk_grow) {
                        Ok(()) => reserved += chunk_grow,
                        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                            if let Err(exact_err) = charge.try_grow(deficit) {
                                if exact_err.code != ErrorCode::MemoryLimitExceeded
                                    || chunk.rows.is_empty()
                                {
                                    return Err(exact_err);
                                }
                                matched += flush(&mut chunk, &mut charge, None)?;
                                charge.try_grow(bytes)?;
                                reserved = bytes;
                            } else {
                                reserved += deficit;
                            }
                        }
                        Err(err) => return Err(err),
                    }
                }
                reserved -= bytes;
                chunk.rows.push(
                    u32::try_from(row)
                        .map_err(|_| ExecError::overflow("UNNEST row index overflow"))?,
                );
                chunk.encoded_bytes += encoded_bytes;
                if let Some(ordinals) = &mut chunk.ordinals {
                    ordinals.push((index + 1) as i64);
                }
                for (out, element) in chunk.columns.iter_mut().zip(&elements) {
                    match element {
                        Some(value) => {
                            variant_builder.clear();
                            variant_builder.add_value(*value).map_err(ExecError::from)?;
                            out.try_append_builder(&mut variant_builder)
                                .map_err(ExecError::from_vector)?;
                        }
                        None => out.append_null(),
                    }
                }
                if chunk.rows.len() == self.batch_size {
                    matched += flush(&mut chunk, &mut charge, None)?;
                    reserved = 0;
                }
            }
            if condition.is_some() {
                if !chunk.rows.is_empty() {
                    matched += flush(&mut chunk, &mut charge, None)?;
                    reserved = 0;
                }
                if matched == 0 {
                    flush(&mut chunk, &mut charge, Some(row))?;
                    reserved = 0;
                }
            } else if self.outer_on.is_some() && count == 0 {
                if !chunk.rows.is_empty() {
                    flush(&mut chunk, &mut charge, None)?;
                }
                flush(&mut chunk, &mut charge, Some(row))?;
                reserved = 0;
            }
        }
        if !chunk.rows.is_empty() {
            flush(&mut chunk, &mut charge, None)?;
        }
        self.metrics
            .add_wall_ns(started.elapsed().as_nanos() as u64);
        Ok(())
    }

    /// Preserves dictionary encoding for single-column `UNNEST` over a `Dictionary` array vector:
    /// each referenced dictionary array is expanded once into a deduplicated element dictionary,
    /// avoiding per-row Variant re-encoding and letting downstream operators (e.g. `CAST`,
    /// `HashAgg`) keep operating on compact dictionary codes.
    #[expect(
        clippy::too_many_arguments,
        reason = "internal fast path shares caller-owned schema, reservation, and emit closure"
    )]
    fn try_process_dictionary(
        &self,
        batch: &RowVector,
        active: usize,
        dict: &DictionaryVector,
        schema: &Arc<Schema>,
        fixed: usize,
        charge: &mut MemoryReservation,
        emit: &mut impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<bool, ExecError> {
        let dict_len = dict.values.len();
        if dict_len == 0
            || dict_len > active / 2
            || !matches!(dict.values.as_ref(), Vector::Flat(_))
        {
            return Ok(false);
        }
        let (valid_rows, used_codes) = dict.active_codes(
            batch
                .selection
                .as_ref()
                .and_then(goose_vector::SelectivityVector::bitmap),
        );
        let mut dict_charge = MemoryReservation::new(self.pool.clone(), "UnnestExec dict");
        let mut elem_builder = VariantVectorBuilder::with_capacity(dict_len);
        let mut variant_builder = VariantBuilder::new();
        let mut scratch = Vec::new();
        let mut seen: TableMap<Vec<u8>, u32> = TableMap::default();
        let mut flat_elem_ids: Vec<u32> = Vec::new();
        let mut code_spans: Vec<(u32, u32)> = vec![(0, 0); dict_len];
        let mut next_elem_id = 0u32;
        let mut elem_arena_bytes = 0usize;

        for (code, span) in code_spans.iter_mut().enumerate() {
            if !used_codes.is_set(code) {
                continue;
            }
            let array = match dict.values.variant_at(code) {
                None | Some(VariantRef::JsonNull) => continue,
                Some(VariantRef::Array(array)) => array,
                Some(_) => exn::bail!(ExecError::type_mismatch(
                    "UNNEST encountered a non-array VARIANT"
                )),
            };
            let span_start = match u32::try_from(flat_elem_ids.len()) {
                Ok(v) => v,
                Err(_) => return Ok(false),
            };
            let mut span_len = 0u32;
            for idx in 0..array.len() {
                let Some(val) = array.get(idx) else {
                    break;
                };
                variant_builder.clear();
                variant_builder.add_value(val).map_err(ExecError::from)?;
                scratch.clear();
                variant_builder
                    .finish_append_to(&mut scratch)
                    .map_err(ExecError::from)?;
                let elem_id = if let Some(&existing) = seen.get(scratch.as_slice()) {
                    existing
                } else {
                    if elem_arena_bytes.saturating_add(scratch.len()) > u32::MAX as usize {
                        return Ok(false);
                    }
                    let grow = scratch.len().saturating_mul(3).saturating_add(64);
                    if let Err(err) = dict_charge.try_grow(grow) {
                        if err.code == ErrorCode::MemoryLimitExceeded {
                            return Ok(false);
                        }
                        return Err(err);
                    }
                    let id = next_elem_id;
                    next_elem_id = match next_elem_id.checked_add(1) {
                        Some(v) => v,
                        None => return Ok(false),
                    };
                    elem_builder
                        .try_append_variant_bytes(&scratch)
                        .map_err(ExecError::from_vector)?;
                    elem_arena_bytes += scratch.len();
                    seen.insert(scratch.clone(), id);
                    id
                };
                flat_elem_ids.push(elem_id);
                span_len += 1;
            }
            *span = (span_start, span_len);
        }
        drop(seen);
        drop(scratch);

        let elem_values = Arc::new(Vector::Flat(elem_builder.finish()));
        let with_ordinality = self.fields.len() > 1;
        let cap = self.batch_size.min(4096);
        let mut row_indices = Vec::with_capacity(cap);
        let mut elem_indices = Vec::with_capacity(cap);
        let mut ordinals = with_ordinality.then(|| MutableBuffer::with_capacity(cap));
        let dict_indices = dict.indices.as_slice();

        let mut flush_chunk = |row_indices: &mut Vec<u32>,
                               elem_indices: &mut Vec<u32>,
                               ordinals: &mut Option<MutableBuffer<i64>>,
                               charge: &mut MemoryReservation,
                               fallback: Option<usize>|
         -> exn::Result<(), ExecError> {
            let out = if let Some(row) = fallback {
                charge.try_grow(fixed)?;
                let mut columns = batch.take(&[row as u32]).columns;
                columns.extend(self.fields.iter().map(|f| {
                    Arc::new(Vector::new_constant(
                        ScalarValue::Null(f.data_type.clone()),
                        1,
                    ))
                }));
                RowVector::new(schema.clone(), columns).map_err(ExecError::from_vector)?
            } else {
                let count = row_indices.len();
                if count == 0 {
                    return Ok(());
                }
                let mut columns = take_input_columns(batch, schema.len(), row_indices);
                let out_indices = AlignedBuffer::from_slice(elem_indices);
                columns.push(Arc::new(Vector::Dictionary(DictionaryVector {
                    indices: out_indices,
                    values: elem_values.clone(),
                    nulls: None,
                })));
                if let Some(ords) = ordinals {
                    let frozen =
                        std::mem::replace(ords, MutableBuffer::with_capacity(cap)).freeze();
                    columns.push(Arc::new(Vector::Flat(FlatVector::Int64 {
                        values: frozen,
                        nulls: None,
                    })));
                }
                row_indices.clear();
                elem_indices.clear();
                RowVector::new_with_rows(schema.clone(), columns, count)
                    .map_err(ExecError::from_vector)?
            };
            self.metrics.add_rows_out(out.num_rows as u64);
            self.metrics.add_batches_out(1);
            emit(out)?;
            charge.clear();
            Ok(())
        };

        let mut reserved = 0usize;
        let bulk_grow = fixed.saturating_mul(self.batch_size.min(4096));
        for row in 0..batch.num_rows {
            if batch
                .selection
                .as_ref()
                .is_some_and(|s| !s.is_selected(row))
            {
                continue;
            }
            let is_valid = valid_rows.as_ref().is_none_or(|b| b.is_set(row));
            let (span_start, span_len) = if is_valid {
                code_spans[dict_indices[row] as usize]
            } else {
                (0, 0)
            };
            if span_len == 0 {
                if self.outer_on.is_some() {
                    if !row_indices.is_empty() {
                        flush_chunk(
                            &mut row_indices,
                            &mut elem_indices,
                            &mut ordinals,
                            charge,
                            None,
                        )?;
                    }
                    flush_chunk(
                        &mut row_indices,
                        &mut elem_indices,
                        &mut ordinals,
                        charge,
                        Some(row),
                    )?;
                    reserved = 0;
                }
                continue;
            }
            let row_u32 =
                u32::try_from(row).map_err(|_| ExecError::overflow("UNNEST row index overflow"))?;
            let slice = &flat_elem_ids[span_start as usize..(span_start + span_len) as usize];
            for (k, &elem_id) in slice.iter().enumerate() {
                if reserved < fixed {
                    let deficit = fixed - reserved;
                    let chunk_grow = deficit.max(bulk_grow);
                    match charge.try_grow(chunk_grow) {
                        Ok(()) => reserved += chunk_grow,
                        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                            if let Err(exact_err) = charge.try_grow(deficit) {
                                if exact_err.code != ErrorCode::MemoryLimitExceeded
                                    || row_indices.is_empty()
                                {
                                    return Err(exact_err);
                                }
                                flush_chunk(
                                    &mut row_indices,
                                    &mut elem_indices,
                                    &mut ordinals,
                                    charge,
                                    None,
                                )?;
                                charge.try_grow(fixed)?;
                                reserved = fixed;
                            } else {
                                reserved += deficit;
                            }
                        }
                        Err(err) => return Err(err),
                    }
                }
                reserved -= fixed;
                row_indices.push(row_u32);
                elem_indices.push(elem_id);
                if let Some(ords) = &mut ordinals {
                    ords.push((k + 1) as i64);
                }
                if row_indices.len() == self.batch_size {
                    flush_chunk(
                        &mut row_indices,
                        &mut elem_indices,
                        &mut ordinals,
                        charge,
                        None,
                    )?;
                    reserved = 0;
                }
            }
        }
        if !row_indices.is_empty() {
            flush_chunk(
                &mut row_indices,
                &mut elem_indices,
                &mut ordinals,
                charge,
                None,
            )?;
        }
        Ok(true)
    }
}

fn take_input_columns(input: &RowVector, out_cols: usize, rows: &[u32]) -> Vec<Arc<Vector>> {
    // Share input payloads across each repeat of a row, including variable-length constants.
    let mut columns = Vec::with_capacity(out_cols);
    let mut constant_indices: Option<AlignedBuffer<u32>> = None;
    for values in &input.columns {
        let gathered = match values.as_ref() {
            Vector::Constant(c)
                if matches!(c.value, ScalarValue::Variant(_) | ScalarValue::Utf8(_)) =>
            {
                let indices = constant_indices
                    .get_or_insert_with(|| AlignedBuffer::from_slice(rows))
                    .clone();
                Vector::Dictionary(DictionaryVector {
                    indices,
                    values: values.clone(),
                    nulls: None,
                })
            }
            _ => values.take_shared(rows),
        };
        columns.push(Arc::new(gathered));
    }
    columns
}

struct Chunk {
    ordinals: Option<goose_vector::MutableBuffer<i64>>,
    rows: Vec<u32>,
    columns: Vec<VariantVectorBuilder>,
    encoded_bytes: usize,
}

impl Chunk {
    fn new(cols: usize, ordinality: bool) -> Self {
        Self {
            ordinals: ordinality.then(goose_vector::MutableBuffer::new),
            rows: Vec::new(),
            columns: (0..cols)
                .map(|_| VariantVectorBuilder::with_capacity(0))
                .collect(),
            encoded_bytes: 0,
        }
    }

    fn take(
        &mut self,
        input: &RowVector,
        schema: &Arc<Schema>,
    ) -> exn::Result<RowVector, ExecError> {
        let mut columns = take_input_columns(input, schema.len(), &self.rows);
        for builder in &mut self.columns {
            let finished =
                std::mem::replace(builder, VariantVectorBuilder::with_capacity(0)).finish();
            columns.push(Arc::new(Vector::Flat(finished)));
        }
        if let Some(ordinals) = &mut self.ordinals {
            columns.push(Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
                values: std::mem::take(ordinals).freeze(),
                nulls: None,
            })));
        }
        let count = self.rows.len();
        self.rows = Vec::new();
        self.encoded_bytes = 0;
        RowVector::new_with_rows(schema.clone(), columns, count).map_err(ExecError::from_vector)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::col_ref;
    use goose_ir::variant::parse_json;
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;

    use super::*;

    #[test]
    fn unnest_flushes_on_budget_and_ignores_inactive_rows() {
        let tags = Field::new("tags", DataType::Variant, false);
        let schema = Arc::new(Schema::new(vec![tags.clone()]));
        let array = format!("[{}]", vec!["42"; 30].join(","));
        let values = Vector::from_scalars(
            &DataType::Variant,
            &[
                ScalarValue::Variant(parse_json(&array).unwrap()),
                ScalarValue::Variant(parse_json(r#""not an array""#).unwrap()),
            ],
        )
        .unwrap();
        let batch = RowVector::new_with_rows(schema, vec![Arc::new(values)], 2)
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, false,
            ])));
        let pool = MemoryPool::new(4096);
        let output = Field::new("tag", DataType::Variant, true);
        let op = UnnestOp::new(
            None,
            vec![col_ref(&tags)],
            vec![output],
            30,
            Some(pool.clone()),
        );
        let mut chunk_sizes = Vec::new();
        op.process(batch, |chunk| {
            assert!(pool.reserved_bytes() > 0);
            chunk_sizes.push(chunk.num_rows);
            let tags = chunk.column(1);
            assert!((0..chunk.num_rows).all(|row| matches!(
                tags.variant_at(row),
                Some(VariantRef::UInt(42) | VariantRef::Int(42))
            )));
            Ok(())
        })
        .unwrap();
        assert!(chunk_sizes.len() > 1, "{chunk_sizes:?}");
        assert_eq!(chunk_sizes.iter().sum::<usize>(), 30);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn unnest_dictionary_preserves_encoding_deduplicates_elements_and_matches_flat() {
        let id = Field::new("id", DataType::Int64, false);
        let tags = Field::new("tags", DataType::Variant, true);
        let schema = Arc::new(Schema::new(vec![id.clone(), tags.clone()]));
        let dict_vals = Vector::from_scalars(
            &DataType::Variant,
            &[
                ScalarValue::Variant(parse_json(r#"["a","b","a"]"#).unwrap()),
                ScalarValue::Variant(parse_json(r#"["b",null]"#).unwrap()),
                ScalarValue::Variant(parse_json(r#"[]"#).unwrap()),
                ScalarValue::Variant(parse_json(r#"null"#).unwrap()),
                // Unreferenced non-array dictionary entry must not raise an error.
                ScalarValue::Variant(parse_json(r#""ignored_non_array""#).unwrap()),
            ],
        )
        .unwrap();
        let indices = vec![0u32, 1, 2, 3, 0, 1, 0, 4, 0, 1, 2, 0];
        let row_nulls = Bitmap::from_bools(&[
            true, true, true, true, false, true, true, true, true, true, true, true,
        ]);
        // Row 7 points at code 4 ("ignored_non_array") but is deselected.
        let selection = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            true, true, true, true, true, true, true, false, true, true, true, true,
        ]));
        let dict_vec = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&indices),
            values: Arc::new(dict_vals),
            nulls: Some(row_nulls),
        });
        let flat_vec = Vector::Flat(dict_vec.to_flat());
        let ids: Vec<ScalarValue> = (0..indices.len() as i64).map(ScalarValue::Int64).collect();
        let id_vec = Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap());

        let dict_batch = RowVector::new_with_rows(
            schema.clone(),
            vec![id_vec.clone(), Arc::new(dict_vec)],
            indices.len(),
        )
        .unwrap()
        .with_selection(selection.clone());
        let flat_batch =
            RowVector::new_with_rows(schema, vec![id_vec, Arc::new(flat_vec)], indices.len())
                .unwrap()
                .with_selection(selection);

        let collect = |batch: RowVector, outer: bool, with_ord: bool| {
            let mut fields = vec![Field::new("tag", DataType::Variant, true)];
            if with_ord {
                fields.push(Field::new("ord", DataType::Int64, true));
            }
            let op = UnnestOp::new(
                outer.then_some(Expr::Literal(ScalarValue::Boolean(true))),
                vec![col_ref(&tags)],
                fields,
                4,
                None,
            );
            let mut rows = Vec::new();
            let mut saw_dict_out = false;
            op.process(batch, |chunk| {
                if let Vector::Dictionary(d) = chunk.column(2).as_ref() {
                    saw_dict_out = true;
                    // Distinct elements across active arrays are "a", "b", and json null (3 total).
                    assert_eq!(d.values.len(), 3);
                }
                for r in 0..chunk.num_rows {
                    let ord = with_ord.then(|| chunk.column(3).get_scalar(r));
                    rows.push((
                        chunk.column(0).get_scalar(r),
                        chunk.column(2).get_scalar(r),
                        ord,
                    ));
                }
                Ok(())
            })
            .unwrap();
            (rows, saw_dict_out)
        };

        for outer in [false, true] {
            for with_ord in [false, true] {
                let (got, saw_dict) = collect(dict_batch.clone(), outer, with_ord);
                let (expected, _) = collect(flat_batch.clone(), outer, with_ord);
                assert!(
                    saw_dict,
                    "expected Dictionary output (outer={outer}, ord={with_ord})"
                );
                assert_eq!(got, expected, "mismatch for outer={outer}, ord={with_ord}");
            }
        }
    }

    #[test]
    fn unnest_dictionary_rejects_active_non_array_and_handles_tight_budget() {
        let tags = Field::new("tags", DataType::Variant, false);
        let schema = Arc::new(Schema::new(vec![tags.clone()]));
        let bad_dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 0, 1, 0]),
            values: Arc::new(
                Vector::from_scalars(
                    &DataType::Variant,
                    &[
                        ScalarValue::Variant(parse_json(r#"[1,2]"#).unwrap()),
                        ScalarValue::Variant(parse_json(r#"{"not":"array"}"#).unwrap()),
                    ],
                )
                .unwrap(),
            ),
            nulls: None,
        });
        let bad_batch =
            RowVector::new_with_rows(schema.clone(), vec![Arc::new(bad_dict)], 4).unwrap();
        let op = UnnestOp::new(
            None,
            vec![col_ref(&tags)],
            vec![Field::new("tag", DataType::Variant, true)],
            16,
            None,
        );
        let err = op.process(bad_batch, |_| Ok(())).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch);

        // Tight memory budget that rejects dict pre-expansion falls back seamlessly to streaming.
        let big_elem = format!(r#"["{}"]"#, "x".repeat(512));
        let tight_dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32; 8]),
            values: Arc::new(
                Vector::from_scalars(
                    &DataType::Variant,
                    &[ScalarValue::Variant(parse_json(&big_elem).unwrap())],
                )
                .unwrap(),
            ),
            nulls: None,
        });
        let tight_batch = RowVector::new_with_rows(schema, vec![Arc::new(tight_dict)], 8).unwrap();
        let pool = MemoryPool::new(4096);
        let tight_op = UnnestOp::new(
            None,
            vec![col_ref(&tags)],
            vec![Field::new("tag", DataType::Variant, true)],
            8,
            Some(pool.clone()),
        );
        let mut total = 0usize;
        tight_op
            .process(tight_batch, |chunk| {
                total += chunk.num_rows;
                Ok(())
            })
            .unwrap();
        assert_eq!(total, 8);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
