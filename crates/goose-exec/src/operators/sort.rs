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

mod merge;

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
pub use merge::FinishSortParams;
pub use merge::LocalSortState;
pub(crate) use merge::SortOutput;
pub(crate) use merge::finish_sort_states;
pub(crate) use merge::finish_sort_states_for_output;
pub(crate) use merge::finish_sort_states_with_spill_output;

use super::ordering::comparator;
use super::ordering::concat_batches;
use super::ordering::sql_cmp_f32;
use super::ordering::sql_cmp_f64;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::estimate_batches_bytes;
use crate::operators::exchange::PreparedValue;
use crate::pool::MorselThreadPool;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

#[inline]
pub fn compare_scalars_with_sort(a: &ScalarValue, b: &ScalarValue, s: &SortExpr) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if s.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if s.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let base = match (a, b) {
                (ScalarValue::Float32(x), ScalarValue::Float32(y)) => sql_cmp_f32(*x, *y),
                (ScalarValue::Float64(x), ScalarValue::Float64(y)) => sql_cmp_f64(*x, *y),
                _ => a.sql_partial_cmp(b).unwrap_or_else(|| a.cmp(b)),
            };
            if s.asc { base } else { base.reverse() }
        }
    }
}

#[inline]
pub(super) fn compare_vector_row_to_scalar(
    vec: &Vector,
    row: usize,
    other: &ScalarValue,
    s: &SortExpr,
) -> Ordering {
    match (vec.is_null(row), other.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if s.nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if s.nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let base = match (vec, other) {
                (Vector::Flat(FlatVector::Int32 { values, .. }), ScalarValue::Int32(b))
                | (Vector::Flat(FlatVector::Date32 { values, .. }), ScalarValue::Date32(b)) => {
                    values[row].cmp(b)
                }
                (Vector::Flat(FlatVector::Int64 { values, .. }), ScalarValue::Int64(b))
                | (
                    Vector::Flat(FlatVector::TimestampMicros { values, .. }),
                    ScalarValue::TimestampMicros(b),
                ) => values[row].cmp(b),
                (
                    Vector::Flat(FlatVector::Decimal128 { values, scale, .. }),
                    ScalarValue::Decimal128(b, _, b_scale),
                ) => {
                    if *scale == *b_scale {
                        values[row].cmp(b)
                    } else {
                        goose_ir::decimal::compare(values[row], *scale, *b, *b_scale)
                    }
                }
                (Vector::Flat(FlatVector::Float32 { values, .. }), ScalarValue::Float32(b)) => {
                    sql_cmp_f32(values[row], *b)
                }
                (Vector::Flat(FlatVector::Float64 { values, .. }), ScalarValue::Float64(b)) => {
                    sql_cmp_f64(values[row], *b)
                }
                (Vector::Flat(FlatVector::Boolean { values, .. }), ScalarValue::Boolean(b)) => {
                    values.is_set(row).cmp(b)
                }
                (Vector::Flat(FlatVector::Utf8 { views, buffers, .. }), ScalarValue::Utf8(b)) => {
                    views[row].as_bytes(buffers).cmp(b.as_bytes())
                }
                _ => {
                    let a = vec.get_scalar(row);
                    return compare_scalars_with_sort(&a, other, s);
                }
            };
            if s.asc { base } else { base.reverse() }
        }
    }
}

/// A single cache for the sort, shared across drivers, spills and replay.
/// Separate programs release each key's intermediates before admitting the next.
pub(crate) struct SortPrograms {
    pub(crate) exprs: Arc<Vec<SortExpr>>,
    values: Vec<PreparedValue>,
}

impl SortPrograms {
    pub(crate) fn new(exprs: Arc<Vec<SortExpr>>) -> Arc<Self> {
        let values = exprs.iter().map(|_| PreparedValue::default()).collect();
        Arc::new(Self { exprs, values })
    }

    fn eval_one(
        &self,
        index: usize,
        batch: &RowVector,
        preserve_dictionaries: bool,
    ) -> exn::Result<Arc<Vector>, ExecError> {
        if preserve_dictionaries {
            self.values[index].eval_preserving_dictionaries(
                &self.exprs[index].expr,
                batch,
                batch.selection.as_ref(),
            )
        } else {
            self.values[index].eval(&self.exprs[index].expr, batch, batch.selection.as_ref())
        }
    }

    fn flat(
        &self,
        batch: &RowVector,
        drivers: usize,
        reservation: &mut MemoryReservation,
        live: usize,
        seen: goose_ir::hash::TableSet<usize>,
    ) -> exn::Result<Vec<FlatVector>, ExecError> {
        let mut evaluated_keys = 0;
        self.flat_tracking(batch, drivers, reservation, live, seen, &mut evaluated_keys)
    }

    fn flat_tracking(
        &self,
        batch: &RowVector,
        drivers: usize,
        reservation: &mut MemoryReservation,
        mut live: usize,
        mut seen: goose_ir::hash::TableSet<usize>,
        evaluated_keys: &mut usize,
    ) -> exn::Result<Vec<FlatVector>, ExecError> {
        let bounded = reservation.pool().is_some_and(|pool| pool.is_bounded());
        let compacted;
        let eval_batch = if bounded {
            let referenced =
                exprs_referenced_columns(self.exprs.iter().map(|s| &s.expr), &batch.schema);
            let before = reservation.bytes();
            compacted = compact_dictionary_columns(
                batch,
                batch.selection.as_ref(),
                &referenced,
                reservation,
                &mut seen,
                None,
            )?;
            live = live.saturating_add(reservation.bytes().saturating_sub(before));
            &compacted
        } else {
            batch
        };
        if bounded {
            let mut out = Vec::with_capacity(self.exprs.len());
            for i in 0..self.exprs.len() {
                reservation.try_resize(live)?;
                let eval_scope = reservation
                    .pool()
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let val = self.eval_one(i, eval_batch, true)?;
                *evaluated_keys += 1;
                let mut temporary = goose_ir::hash::TableSet::default();
                let mut peak = live;
                val.visit_allocations(&mut |id, bytes| {
                    if !seen.contains(&id) && temporary.insert(id) {
                        peak = peak.saturating_add(bytes);
                    }
                });
                reservation.absorb_eval_scope_resize(eval_scope, peak)?;
                let flatten_target =
                    peak.saturating_add(super::window::flatten_workspace_bytes(&val));
                reservation.try_grow(flatten_target.saturating_sub(reservation.bytes()))?;
                let key = val.try_to_flat_shared().map_err(ExecError::from_vector)?;
                drop(val);
                let mut flat_extra = 0usize;
                key.visit_allocations(&mut |id, bytes| {
                    if seen.insert(id) {
                        flat_extra = flat_extra.saturating_add(bytes);
                    }
                });
                live = live.saturating_add(flat_extra);
                reservation.try_resize(live)?;
                out.push(key);
            }
            return Ok(out);
        }
        let evaluate = |i| self.eval_one(i, eval_batch, false).map(|v| v.to_flat());
        let parallel = drivers > 1 && self.exprs.len() > 1;
        let admit = |result: exn::Result<FlatVector, ExecError>| {
            let key = result?;
            *evaluated_keys += 1;
            key.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    live = live.saturating_add(bytes);
                }
            });
            // The initial workspace estimate may already cover these outputs.
            reservation.try_grow(live.saturating_sub(reservation.bytes()))?;
            Ok(key)
        };
        if parallel {
            MorselThreadPool::global()
                .map(self.exprs.len(), drivers, evaluate)
                .into_iter()
                .map(admit)
                .collect()
        } else {
            (0..self.exprs.len()).map(evaluate).map(admit).collect()
        }
    }
}

// Deferred input still needs every column. Share variable-width broadcasts
// through their original Arc instead of copying the payload on each retry.
pub(crate) fn spill_slice(
    batch: &RowVector,
    start: usize,
    len: usize,
    pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<(RowVector, MemoryReservation), ExecError> {
    let mut charge = MemoryReservation::new(pool.cloned(), "Spill broadcast indices");
    let slice = spill_slice_with_budget(batch, start, len, &mut charge, 0)?;
    Ok((slice, charge))
}

/// Reuse a worker's prepaid bytes for both its workspace and the one
/// shared index buffer. The caller keeps the charge until the slice retires.
pub(crate) fn spill_slice_with_budget(
    batch: &RowVector,
    start: usize,
    len: usize,
    charge: &mut MemoryReservation,
    workspace: usize,
) -> exn::Result<RowVector, ExecError> {
    charge.try_grow(workspace.saturating_sub(charge.bytes()))?;
    if len == batch.num_rows {
        return Ok(batch.clone());
    }
    let mut zeros = None;
    let mut columns = Vec::with_capacity(batch.columns.len());
    for col in &batch.columns {
        let value =
            if matches!(col.as_ref(), Vector::Constant(_)) && col.data_type().is_variable_width() {
                if zeros.is_none() {
                    let needed = workspace.saturating_add(len.saturating_mul(size_of::<u32>()));
                    charge.try_grow(needed.saturating_sub(charge.bytes()))?;
                }
                Vector::Dictionary(goose_vector::DictionaryVector {
                    values: col.clone(),
                    indices: zeros
                        .get_or_insert_with(|| goose_vector::AlignedBuffer::new_filled(0, len))
                        .clone(),
                    nulls: None,
                })
            } else {
                col.slice(start, len)
            };
        columns.push(Arc::new(value));
    }
    Ok(RowVector {
        schema: batch.schema.clone(),
        columns,
        num_rows: len,
        selection: batch.selection.as_ref().map(|m| m.slice(start, len)),
    })
}

fn input_allocations(batch: &RowVector) -> goose_ir::hash::TableSet<usize> {
    let mut seen = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        seen.insert(id);
    });
    seen
}

#[cfg(test)]
pub(crate) fn sort_batches_parallel(
    batches: Vec<RowVector>,
    schema: Arc<Schema>,
    sort_exprs: &[SortExpr],
    batch_size: usize,
    drivers: usize,
    output: std::ops::Range<usize>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut reservation = MemoryReservation::new(None, "SortExec");
    sort_batches_parallel_with_reservation(
        &batches,
        schema,
        &SortPrograms::new(Arc::new(sort_exprs.to_vec())),
        batch_size,
        drivers,
        output,
        &mut reservation,
    )
}

/// A monotone prefix narrows most comparisons to one machine word. Prefix ties still
/// use the full SQL ordering, including explicit NULL placement and stable input order.
fn sort_prefixes(key: &FlatVector, spec: &SortExpr) -> Option<Vec<u64>> {
    let valid = key.nulls();
    let normalize = |row: usize, value: u64| {
        if valid.is_some_and(|mask| !mask.is_set(row)) {
            if spec.nulls_first { 0 } else { u64::MAX }
        } else if spec.asc {
            value
        } else {
            !value
        }
    };
    macro_rules! prefixes {
        ($items:expr, $encode:expr) => {
            $items
                .iter()
                .enumerate()
                .map(|(i, v)| normalize(i, ($encode)(*v)))
                .collect()
        };
    }
    const SIGN: u64 = 1 << 63;
    Some(match key {
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            prefixes!(values.as_slice(), |v: i32| (i64::from(v) as u64) ^ SIGN)
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            prefixes!(values.as_slice(), |v: i64| (v as u64) ^ SIGN)
        }
        FlatVector::UInt64 { values, .. } => prefixes!(values.as_slice(), |v| v),
        FlatVector::Utf8 { views, .. } => prefixes!(
            views.as_slice(),
            |v: goose_vector::StringView| u64::from(v.prefix_u32_be())
        ),
        FlatVector::Binary { views, .. } => views
            .as_slice()
            .iter()
            .enumerate()
            .map(|(i, v)| normalize(i, u64::from(v.0.prefix_u32_be())))
            .collect(),
        _ => return None,
    })
}

fn sort_range<T: Copy + Send + Sync>(
    items: &mut [T],
    start: usize,
    end: usize,
    drivers: usize,
    cmp: impl Fn(&T, &T) -> Ordering + Sync,
) {
    if start > 0 {
        items.select_nth_unstable_by(start, &cmp);
    }
    let tail = &mut items[start..];
    if end < start + tail.len() {
        tail.select_nth_unstable_by(end - start, &cmp);
    }
    super::ordering::sort_row_indices(&mut tail[..end - start], drivers, cmp);
}

fn sort_batches_parallel_with_reservation(
    batches: &[RowVector],
    schema: Arc<Schema>,
    compiled: &SortPrograms,
    batch_size: usize,
    drivers: usize,
    output: std::ops::Range<usize>,
    reservation: &mut MemoryReservation,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let sort_exprs = &compiled.exprs;
    let total_rows: usize = batches.iter().map(|b| b.active_rows()).sum();
    // Row indices are u32. A larger run reports a memory miss before copying any
    // input, so an external sort writes it as smaller sorted runs instead.
    if total_rows > u32::MAX as usize {
        exn::bail!(ExecError::memory_limit_exceeded(format!(
            "Sort run of {total_rows} rows exceeds the u32 row index limit"
        )));
    }
    let input_bytes = estimate_batches_bytes(batches);
    let copied_bytes = batches
        .iter()
        .map(RowVector::decoded_bytes)
        .sum::<usize>()
        .max(total_rows.saturating_mul(schema.nominal_row_bytes()));
    let workspace = total_rows.saturating_mul(sort_exprs.len().saturating_mul(8).saturating_add(8));
    // Input, concat output and workspace can all be live at the same time.
    reservation.try_resize(
        input_bytes
            .saturating_add(copied_bytes)
            .saturating_add(workspace),
    )?;
    let merged = concat_batches(schema, batches, drivers)?;
    let n = merged.num_rows;
    let merged_bytes = merged.approx_memory_bytes();
    reservation.try_resize(
        input_bytes
            .saturating_add(merged_bytes)
            .saturating_add(workspace),
    )?;
    let end = output.end.min(n);
    let start = output.start.min(end);
    if n == 0 {
        return Ok(vec![]);
    }

    u32::try_from(n).map_err(|_| ExecError::internal("Sort input exceeds vector row limit"))?;
    let pool = MorselThreadPool::global();
    let drivers = MorselThreadPool::effective_workers(n, 32, drivers);
    let live = input_bytes
        .saturating_add(merged_bytes)
        .saturating_add(n.saturating_mul(2 * std::mem::size_of::<u32>()));
    let keys = compiled.flat(
        &merged,
        drivers,
        reservation,
        live,
        input_allocations(&merged),
    )?;
    if start == end {
        return Ok(vec![]);
    }
    let key_order = comparator(&keys, sort_exprs);
    let cmp = |a: &u32, b: &u32| key_order(*a as usize, *b as usize).then_with(|| a.cmp(b));
    // Keep the index-only path when the pool cannot admit two 64-bit packed runs.
    let prefix_bytes = n.saturating_mul(std::mem::size_of::<u64>());
    let prefix = match (keys.first(), sort_exprs.first()) {
        (Some(key), Some(spec)) if n >= 4096 && reservation.try_grow(prefix_bytes).is_ok() => {
            sort_prefixes(key, spec)
        }
        _ => None,
    };
    let mut indices;
    let selected = if let Some(mut packed) = prefix {
        let (first, rest) = packed.split_first().expect("nonempty sort");
        let differing = rest.iter().fold(0, |bits, value| bits | (first ^ value));
        // Skip common leading bits so narrow numeric ranges retain useful low bits.
        let shift = 32u32.saturating_sub(differing.leading_zeros());
        for (row, word) in packed.iter_mut().enumerate() {
            *word = ((*word >> shift) << 32) | row as u64;
        }
        sort_range(&mut packed, start, end, drivers, |a, b| {
            (a >> 32)
                .cmp(&(b >> 32))
                .then_with(|| cmp(&(*a as u32), &(*b as u32)))
        });
        indices = packed[start..end]
            .iter()
            .map(|word| *word as u32)
            .collect::<Vec<_>>();
        &indices[..]
    } else {
        indices = (0..n as u32).collect::<Vec<_>>();
        sort_range(&mut indices, start, end, drivers, cmp);
        &indices[start..end]
    };
    drop(key_order);
    drop(keys);
    // The gathered results coexist with the source until the parallel gather completes.
    reservation.try_resize(
        input_bytes
            .saturating_add(merged_bytes.saturating_mul(2))
            .saturating_add(n.saturating_mul(2 * std::mem::size_of::<u32>())),
    )?;
    let size = batch_size.max(1);
    let output_rows = selected.len();
    let out = pool.map(output_rows.div_ceil(size), drivers, |i| {
        merged.take(&selected[i * size..((i + 1) * size).min(output_rows)])
    });
    Ok(out)
}

#[derive(Clone)]
struct HeapItem {
    keys: Vec<ScalarValue>,
    row: Vec<ScalarValue>,
    sort_exprs: Arc<Vec<SortExpr>>,
    bytes: usize,
}

/// Heap candidates own both their output row and their ordering keys as scalar values.
pub(crate) fn heap_candidate_bytes(columns: usize, keys: usize) -> usize {
    std::mem::size_of::<HeapItem>().saturating_add(
        columns
            .saturating_add(keys)
            .saturating_mul(std::mem::size_of::<ScalarValue>()),
    )
}

pub(crate) fn scalar_slice_bytes(vals: &[ScalarValue]) -> usize {
    let base = vals
        .len()
        .saturating_mul(std::mem::size_of::<ScalarValue>());
    let heap = vals.iter().fold(0usize, |acc, v| match v {
        ScalarValue::Utf8(s) => acc.saturating_add(s.capacity()),
        ScalarValue::Variant(value) => acc.saturating_add(value.as_bytes().len()),
        ScalarValue::Binary(value) => acc.saturating_add(value.capacity()),
        _ => acc,
    });
    base.saturating_add(heap)
}

impl HeapItem {
    fn new(keys: Vec<ScalarValue>, row: Vec<ScalarValue>, sort_exprs: Arc<Vec<SortExpr>>) -> Self {
        let bytes = std::mem::size_of::<Self>()
            .saturating_add(scalar_slice_bytes(&keys))
            .saturating_add(scalar_slice_bytes(&row));
        Self {
            keys,
            row,
            sort_exprs,
            bytes,
        }
    }
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapItem {}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Max-heap ordering: largest (worst) element sits at root so we can evict in O(log K).
impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        for (i, se) in self.sort_exprs.iter().enumerate() {
            let ord = compare_scalars_with_sort(&self.keys[i], &other.keys[i], se);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }
}

/// Per-driver bounded Top-K heap merged across drivers at the end of the pipeline.
pub struct LocalTopNState {
    compiled: Arc<SortPrograms>,
    fetch: usize,
    heap: BinaryHeap<HeapItem>,
    reservation: MemoryReservation,
    fallback: Option<Box<LocalSortState>>,
    sorting: bool,
    cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
}

pub(crate) fn exprs_referenced_columns<'a>(
    exprs: impl IntoIterator<Item = &'a goose_ir::Expr>,
    schema: &Schema,
) -> Vec<bool> {
    let mut referenced = vec![false; schema.len()];
    let mut unresolved = false;
    for expr in exprs {
        expr.any_expr(&mut |node| {
            if let goose_ir::Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = node
            {
                if let Some(slot) = schema.resolve_column(*id, qualifier.as_deref(), name) {
                    referenced[slot] = true;
                } else {
                    unresolved = true;
                }
            }
            false
        });
    }
    if unresolved {
        referenced.fill(true);
    }
    referenced
}

pub(crate) fn descriptor_bytes(ty: &goose_ir::DataType, len: usize) -> usize {
    use goose_ir::DataType;
    match ty {
        DataType::Boolean => len.div_ceil(8),
        DataType::Int8 | DataType::UInt8 => len,
        DataType::Int16 | DataType::UInt16 => len.saturating_mul(2),
        DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => {
            len.saturating_mul(4)
        }
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::TimestampMicros => {
            len.saturating_mul(8)
        }
        DataType::Decimal(..) => len.saturating_mul(16),
        DataType::Null | DataType::Utf8 | DataType::Binary => {
            len.saturating_mul(std::mem::size_of::<goose_vector::StringView>())
        }
        DataType::Variant => len.saturating_mul(std::mem::size_of::<goose_vector::VariantSlice>()),
    }
}

fn take_shared_descriptor_bytes(values: &Vector, used_len: usize) -> usize {
    let desc = descriptor_bytes(&values.data_type(), used_len);
    let validity = if values.may_have_nulls() {
        used_len.div_ceil(8)
    } else {
        0
    };
    desc.saturating_add(validity)
}

/// Compact referenced dictionary columns down to active slice codes using shared variable-width
/// buffers (`take_shared`), metering both scratch and retained new allocations.
pub(crate) fn compact_dictionary_columns(
    batch: &RowVector,
    active: Option<&goose_vector::SelectivityVector>,
    referenced: &[bool],
    scratch: &mut MemoryReservation,
    seen: &mut goose_ir::hash::TableSet<usize>,
    mut added_ids: Option<&mut Vec<usize>>,
) -> exn::Result<RowVector, ExecError> {
    let mut changed = false;
    let mut columns = Vec::with_capacity(batch.columns.len());
    for (col_idx, col) in batch.columns.iter().enumerate() {
        if !referenced.get(col_idx).copied().unwrap_or(false) {
            columns.push(Arc::clone(col));
            continue;
        }
        if let Vector::Dictionary(dict) = col.as_ref()
            && dict.values.len() > 1
        {
            let col_base = scratch.bytes();
            let indices_bytes = batch.num_rows.saturating_mul(std::mem::size_of::<u32>());
            let used_bytes = batch
                .num_rows
                .min(dict.values.len())
                .saturating_mul(std::mem::size_of::<u32>());
            let dense = dict.values.len() <= batch.num_rows.saturating_mul(2);
            let remap_bytes = if dense {
                dict.values.len().saturating_mul(std::mem::size_of::<u32>())
            } else {
                batch.num_rows.saturating_mul(16)
            };
            let temp_bytes = remap_bytes
                .saturating_add(used_bytes)
                .saturating_add(indices_bytes);
            scratch.try_grow(temp_bytes)?;

            let mut used = Vec::new();
            let mut indices = Vec::with_capacity(batch.num_rows);
            if dense {
                let mut remap = vec![u32::MAX; dict.values.len()];
                for (row, &code) in dict.indices.as_slice().iter().enumerate() {
                    let inactive = active.is_some_and(|a| !a.is_selected(row))
                        || batch
                            .selection
                            .as_ref()
                            .is_some_and(|s| !s.is_selected(row))
                        || dict.nulls.as_ref().is_some_and(|n| !n.is_set(row));
                    if inactive {
                        indices.push(0);
                        continue;
                    }
                    let slot = code as usize;
                    let next = if remap[slot] == u32::MAX {
                        let id = used.len() as u32;
                        remap[slot] = id;
                        used.push(code);
                        id
                    } else {
                        remap[slot]
                    };
                    indices.push(next);
                }
            } else {
                let mut remap = std::collections::HashMap::with_capacity(batch.num_rows);
                for (row, &code) in dict.indices.as_slice().iter().enumerate() {
                    let inactive = active.is_some_and(|a| !a.is_selected(row))
                        || batch
                            .selection
                            .as_ref()
                            .is_some_and(|s| !s.is_selected(row))
                        || dict.nulls.as_ref().is_some_and(|n| !n.is_set(row));
                    if inactive {
                        indices.push(0);
                        continue;
                    }
                    let next = *remap.entry(code).or_insert_with(|| {
                        let id = used.len() as u32;
                        used.push(code);
                        id
                    });
                    indices.push(next);
                }
            }
            if used.len() < dict.values.len() {
                changed = true;
                if used.is_empty() {
                    drop(used);
                    drop(indices);
                    scratch.shrink(temp_bytes);
                    columns.push(Arc::new(Vector::new_constant(
                        ScalarValue::Null(dict.values.data_type()),
                        batch.num_rows,
                    )));
                } else {
                    let est_values = take_shared_descriptor_bytes(dict.values.as_ref(), used.len());
                    scratch.try_grow(est_values.saturating_add(indices_bytes))?;
                    let values = dict.values.take_shared(&used);
                    let compacted = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                        indices: goose_vector::AlignedBuffer::from_slice(&indices),
                        values: Arc::new(values),
                        nulls: dict.nulls.clone(),
                    }));
                    drop(used);
                    drop(indices);
                    let mut retained = 0usize;
                    compacted.visit_allocations(&mut |id, bytes| {
                        if seen.insert(id) {
                            if let Some(out) = added_ids.as_deref_mut() {
                                out.push(id);
                            }
                            retained = retained.saturating_add(bytes);
                        }
                    });
                    scratch.try_resize(col_base.saturating_add(retained))?;
                    columns.push(compacted);
                }
                continue;
            }
            drop(used);
            drop(indices);
            scratch.shrink(temp_bytes);
        }
        columns.push(Arc::clone(col));
    }
    if !changed {
        return Ok(batch.clone());
    }
    Ok(RowVector {
        schema: Arc::clone(&batch.schema),
        columns,
        num_rows: batch.num_rows,
        selection: batch.selection.clone(),
    })
}

/// Counts distinct fallible operations in `expr` (capped at 2). Expressions with at most 1
/// fallible operation preserve exact row-order error semantics under left-to-right batch slicing.
#[stacksafe::stacksafe]
pub(crate) fn count_fallible_ops(expr: &goose_ir::Expr, schema: &Schema) -> usize {
    if goose_function::expr_is_infallible(expr, Some(schema)) {
        return 0;
    }
    let count = match expr {
        goose_ir::Expr::Alias { expr, .. }
        | goose_ir::Expr::IsNull(expr)
        | goose_ir::Expr::IsNotNull(expr)
        | goose_ir::Expr::TryCast { expr, .. } => count_fallible_ops(expr, schema),
        goose_ir::Expr::Cast { expr, data_type } => {
            let inner = count_fallible_ops(expr, schema);
            let cast_total = expr
                .data_type(schema)
                .is_ok_and(|src| src.widens_to(data_type));
            inner.saturating_add(usize::from(!cast_total))
        }
        goose_ir::Expr::BinaryExpr {
            left, right, op, ..
        } => {
            let children =
                count_fallible_ops(left, schema).saturating_add(count_fallible_ops(right, schema));
            let same_type = left
                .data_type(schema)
                .ok()
                .zip(right.data_type(schema).ok())
                .is_some_and(|(l, r)| l == r);
            let op_infallible = same_type
                && matches!(
                    op,
                    goose_ir::BinaryOp::Eq
                        | goose_ir::BinaryOp::NotEq
                        | goose_ir::BinaryOp::Lt
                        | goose_ir::BinaryOp::LtEq
                        | goose_ir::BinaryOp::Gt
                        | goose_ir::BinaryOp::GtEq
                        | goose_ir::BinaryOp::IsDistinctFrom
                        | goose_ir::BinaryOp::IsNotDistinctFrom
                        | goose_ir::BinaryOp::And
                        | goose_ir::BinaryOp::Or
                );
            children.saturating_add(usize::from(!op_infallible))
        }
        goose_ir::Expr::UnaryExpr { op, expr, .. } => {
            let op_fallible = !matches!(op, goose_ir::UnaryOp::Not | goose_ir::UnaryOp::BitNot);
            count_fallible_ops(expr, schema).saturating_add(usize::from(op_fallible))
        }
        goose_ir::Expr::ScalarFunction { func, args, .. } => {
            let mut sum = 0usize;
            for arg in args {
                sum = sum.saturating_add(count_fallible_ops(arg, schema));
                if sum >= 2 {
                    return 2;
                }
            }
            let total_on_args = goose_function::scalar_is_total(*func)
                || (matches!(
                    func,
                    goose_ir::ScalarFunc::Length | goose_ir::ScalarFunc::OctetLength
                ) && args.len() == 1
                    && args[0].data_type(schema).is_ok_and(|dt| {
                        matches!(dt, goose_ir::DataType::Utf8 | goose_ir::DataType::Binary)
                    }));
            sum.saturating_add(usize::from(!total_on_args))
        }
        _ => 2,
    };
    count.min(2)
}

/// A compound key must run as one program over all buffered rows. Concatenate
/// only its inputs, keeping physical slots stable for the cached program. If
/// this cannot fit, propagate the admission failure without splitting guards
/// or changing the relative order of fallible operations.
pub(super) fn merged_validation_input(
    batches: &[RowVector],
    key: &goose_ir::Expr,
    memory: &mut MemoryReservation,
    check: crate::spill_arbiter::CheckCancelled<'_>,
) -> exn::Result<Option<RowVector>, ExecError> {
    if batches.len() <= 1 || count_fallible_ops(key, &batches[0].schema) <= 1 {
        return Ok(None);
    }
    check()?;
    let schema = &batches[0].schema;
    let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
    if rows > u32::MAX as usize {
        exn::bail!(ExecError::memory_limit_exceeded(
            "Too many rows for compound key validation"
        ));
    }
    let referenced = exprs_referenced_columns(std::iter::once(key), schema);
    memory.try_grow(
        schema
            .len()
            .saturating_mul(size_of::<Arc<Vector>>() + size_of::<Vector>()),
    )?;
    let mut columns = Vec::with_capacity(schema.len());
    let mut seen = goose_ir::hash::TableSet::default();
    for (index, used) in referenced.into_iter().enumerate() {
        if !used {
            columns.push(Arc::new(Vector::new_null(
                schema.field(index).data_type.clone(),
                rows,
            )));
            continue;
        }
        let mut scratch = MemoryReservation::new(memory.pool().cloned(), "Validation inputs");
        scratch.try_grow(
            batches
                .len()
                .saturating_mul(size_of::<Arc<Vector>>() + size_of::<&Vector>()),
        )?;
        let mut parts = Vec::with_capacity(batches.len());
        for batch in batches {
            check()?;
            let column = batch.column(index);
            column.visit_allocations(&mut |id, _| {
                seen.insert(id);
            });
            if let Some(mask) = &batch.selection {
                let bytes = mask.active_count().saturating_mul(size_of::<u32>());
                scratch.try_grow(bytes)?;
                let scope = scratch.pool().and_then(MemoryPool::enter_eval_memory_scope);
                let mut indices = Vec::with_capacity(mask.active_count());
                indices.extend(mask.iter_selected().map(|i| i as u32));
                let part = column
                    .gather_with_indices(&indices, &mut None)
                    .map_err(ExecError::from_vector)?;
                drop(indices);
                scratch.absorb_eval_scope(scope, goose_vector::eval_memory::held_bytes())?;
                scratch.shrink(bytes);
                parts.push(Arc::new(part));
            } else {
                parts.push(column.clone());
            }
        }
        let mut retained = memory.bytes();
        memory.try_grow(super::window::concat_workspace_bytes(&parts))?;
        let refs = parts.iter().map(Arc::as_ref).collect::<Vec<_>>();
        let column =
            Arc::new(Vector::concat(&parts[0].data_type(), &refs).map_err(ExecError::from_vector)?);
        // Retire concat scratch before the next column. The outer Vector
        // was prepaid above, and shared slabs still belong to the input.
        seen.insert(Arc::as_ptr(&column) as usize);
        column.visit_allocations(&mut |id, bytes| {
            if seen.insert(id) {
                retained = retained.saturating_add(bytes);
            }
        });
        memory.try_resize(retained)?;
        columns.push(column);
    }
    RowVector::new_with_rows(schema.clone(), columns, rows)
        .map(Some)
        .map_err(ExecError::from_vector)
}

/// Validate a complete key across the buffered input before advancing to
/// the next key. Only expressions with one fallible operation can subdivide
/// a batch without changing which operation fails first.
fn validate_fallible_keys_in_order(
    compiled: &SortPrograms,
    batches: &[RowVector],
    validated_keys: &mut usize,
    pool: Option<&Arc<MemoryPool>>,
    referenced: &[bool],
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> exn::Result<(), ExecError> {
    let bounded = pool.is_some_and(|p| p.is_bounded());
    let mut scratch = MemoryReservation::new(pool.cloned(), "Sort key validation");
    while *validated_keys < compiled.exprs.len() {
        let index = *validated_keys;
        let key = &compiled.exprs[index].expr;
        let mut input = MemoryReservation::new(pool.cloned(), "Sort validation input");
        let merged = merged_validation_input(batches, key, &mut input, &|| {
            merge::check_sort_cancelled(cancelled, parent_cancelled)
        })?;
        for batch in merged.as_ref().map_or(batches, std::slice::from_ref) {
            merge::check_sort_cancelled(cancelled, parent_cancelled)?;
            let ops = count_fallible_ops(key, &batch.schema);
            if ops == 0 {
                continue;
            }
            let mut start = 0;
            let mut step = if bounded && ops == 1 {
                batch.num_rows.min(1024)
            } else {
                batch.num_rows
            };
            while start < batch.num_rows {
                merge::check_sort_cancelled(cancelled, parent_cancelled)?;
                let len = step.min(batch.num_rows - start);
                let mut attempt = || -> exn::Result<(), ExecError> {
                    let slice;
                    let current = if len == batch.num_rows {
                        batch
                    } else {
                        slice = super::window::slice_referenced_columns(
                            batch,
                            start,
                            len,
                            referenced,
                            &mut scratch,
                        )?;
                        &slice
                    };
                    let mut seen = input_allocations(current);
                    let compacted;
                    let eval_batch = if bounded {
                        compacted = compact_dictionary_columns(
                            current,
                            current.selection.as_ref(),
                            referenced,
                            &mut scratch,
                            &mut seen,
                            None,
                        )?;
                        &compacted
                    } else {
                        current
                    };
                    let scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
                    let value = compiled.eval_one(index, eval_batch, bounded)?;
                    let mut extra = 0usize;
                    value.visit_allocations(&mut |id, bytes| {
                        if seen.insert(id) {
                            extra = extra.saturating_add(bytes);
                        }
                    });
                    scratch.absorb_eval_scope(scope, extra)
                };
                match attempt() {
                    Ok(()) => start += len,
                    Err(err)
                        if ops == 1 && len > 1 && err.code == ErrorCode::MemoryLimitExceeded =>
                    {
                        step = len / 2;
                    }
                    Err(err) => return Err(err),
                }
                scratch.clear();
            }
        }
        *validated_keys += 1;
    }
    Ok(())
}

impl LocalTopNState {
    #[cfg(test)]
    pub fn new(fetch: usize, sort_exprs: Arc<Vec<SortExpr>>) -> Self {
        Self::new_with_pool(fetch, SortPrograms::new(sort_exprs), None)
    }

    pub(crate) fn new_with_pool(
        fetch: usize,
        compiled: Arc<SortPrograms>,
        memory_pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self {
            fetch,
            compiled,
            heap: BinaryHeap::new(),
            reservation: MemoryReservation::new(memory_pool, "TopNExec"),
            fallback: None,
            sorting: false,
            cancelled: None,
        }
    }

    pub(crate) fn with_cancellation(
        mut self,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Self {
        self.cancelled = cancelled;
        self
    }

    pub(crate) fn with_fallback(mut self, sort: Option<LocalSortState>) -> Self {
        self.fallback = sort.map(Box::new);
        self
    }

    fn ingest_heap(
        &mut self,
        input: (&RowVector, usize, usize),
        preserve_dictionaries: bool,
        referenced: &[bool],
        next_row: &mut usize,
        evaluated_keys: &mut usize,
        key_oom: &mut bool,
    ) -> exn::Result<(), ExecError> {
        let mut scratch = MemoryReservation::new(self.reservation.pool().cloned(), "TopN keys");
        let (source, start, len) = input;
        let slice;
        let batch = if len == source.num_rows {
            source
        } else {
            slice = super::window::slice_referenced_columns(
                source,
                start,
                len,
                referenced,
                &mut scratch,
            )?;
            &slice
        };
        let mut seen = input_allocations(batch);
        let compacted;
        let eval_batch = if preserve_dictionaries {
            match compact_dictionary_columns(
                batch,
                batch.selection.as_ref(),
                referenced,
                &mut scratch,
                &mut seen,
                None,
            ) {
                Ok(c) => {
                    compacted = c;
                    &compacted
                }
                Err(err) => {
                    if err.code == ErrorCode::MemoryLimitExceeded {
                        *key_oom = true;
                    }
                    return Err(err);
                }
            }
        } else {
            batch
        };
        let mut key_vecs = Vec::with_capacity(self.compiled.exprs.len());
        for index in 0..self.compiled.exprs.len() {
            let eval_scope = scratch.pool().and_then(MemoryPool::enter_eval_memory_scope);
            let value = match self
                .compiled
                .eval_one(index, eval_batch, preserve_dictionaries)
            {
                Ok(v) => v,
                Err(err) => {
                    if err.code == ErrorCode::MemoryLimitExceeded {
                        *key_oom = true;
                    }
                    return Err(err);
                }
            };
            *evaluated_keys = index + 1;
            let mut extra = 0usize;
            value.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    extra = extra.saturating_add(bytes);
                }
            });
            if let Err(err) = scratch.absorb_eval_scope(eval_scope, extra) {
                if err.code == ErrorCode::MemoryLimitExceeded {
                    *key_oom = true;
                }
                return Err(err);
            }
            key_vecs.push(value);
        }

        let all = goose_vector::SelectivityVector::all(batch.num_rows);
        for row in batch.selection.as_ref().unwrap_or(&all).iter_selected() {
            *next_row = row;
            let mut evicted = 0;
            if self.heap.len() == self.fetch {
                let worst = self.heap.peek().expect("full TopN heap");
                let order = self
                    .compiled
                    .exprs
                    .iter()
                    .enumerate()
                    .map(|(i, se)| {
                        compare_vector_row_to_scalar(&key_vecs[i], row, &worst.keys[i], se)
                    })
                    .find(|order| !order.is_eq())
                    .unwrap_or(Ordering::Equal);
                if !order.is_lt() {
                    continue;
                }
                evicted = worst.bytes;
            }
            let item = HeapItem::new(
                key_vecs.iter().map(|key| key.get_scalar(row)).collect(),
                source.get_row(start + row),
                Arc::clone(&self.compiled.exprs),
            );
            let new_bytes = self
                .reservation
                .bytes()
                .saturating_sub(evicted)
                .saturating_add(item.bytes);
            if let Err(err) = self.reservation.try_resize(new_bytes) {
                if err.code == ErrorCode::MemoryLimitExceeded && scratch.bytes() > 0 {
                    *key_oom = true;
                }
                return Err(err);
            }
            if evicted != 0 {
                self.heap.pop();
            }
            self.heap.push(item);
        }
        Ok(())
    }

    pub fn ingest(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        self.ingest_with(batch, None, None)
    }

    pub(crate) fn ingest_with(
        &mut self,
        batch: &RowVector,
        cancelled: Option<&std::sync::atomic::AtomicBool>,
        parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(), ExecError> {
        if self.fetch == 0 || batch.active_rows() == 0 {
            return Ok(());
        }
        let self_cancelled = self.cancelled.clone();
        let eff_cancelled = cancelled.or(self_cancelled.as_deref());
        merge::check_sort_cancelled(eff_cancelled, parent_cancelled)?;
        if self.sorting {
            return self
                .fallback
                .as_mut()
                .expect("TopN switched to Sort")
                .ingest_unmetered_with(batch.clone(), eff_cancelled, parent_cancelled);
        }

        let fallible_ops: Vec<usize> = self
            .compiled
            .exprs
            .iter()
            .map(|s| count_fallible_ops(&s.expr, &batch.schema))
            .collect();
        let compact;
        let batch = if batch.selection.is_some() && fallible_ops.iter().any(|&c| c > 0) {
            compact = batch.compact();
            &compact
        } else {
            batch
        };
        let referenced =
            exprs_referenced_columns(self.compiled.exprs.iter().map(|s| &s.expr), &batch.schema);
        let bounded = self.reservation.pool().is_some_and(|p| p.is_bounded());
        let mut slice_safe = fallible_ops.iter().sum::<usize>() <= 1;
        let mut start = 0;
        let mut step = batch.num_rows;
        while start < batch.num_rows {
            merge::check_sort_cancelled(eff_cancelled, parent_cancelled)?;
            let len = step.min(batch.num_rows - start);
            let is_full = start == 0 && len == batch.num_rows;
            let mut slice_next = 0;
            let mut evaluated_keys = 0;
            let mut key_oom = false;
            match self.ingest_heap(
                (batch, start, len),
                bounded || !is_full,
                &referenced,
                &mut slice_next,
                &mut evaluated_keys,
                &mut key_oom,
            ) {
                Ok(()) => {
                    start += len;
                    step = len;
                }
                Err(error)
                    if error.code == ErrorCode::MemoryLimitExceeded
                        && key_oom
                        && (slice_next > 0 || len > 1) =>
                {
                    if !slice_safe && is_full {
                        let remaining_ops: usize = fallible_ops[evaluated_keys..].iter().sum();
                        if remaining_ops <= 1 {
                            slice_safe = true;
                        } else {
                            let mut validated = evaluated_keys;
                            match validate_fallible_keys_in_order(
                                &self.compiled,
                                std::slice::from_ref(batch),
                                &mut validated,
                                self.reservation.pool(),
                                &referenced,
                                eff_cancelled,
                                parent_cancelled,
                            ) {
                                Ok(()) => slice_safe = true,
                                Err(err) if err.code != ErrorCode::MemoryLimitExceeded => {
                                    return Err(err);
                                }
                                Err(_) => {}
                            }
                        }
                    }
                    if slice_safe {
                        start += slice_next;
                        step = (len / 2).max(1);
                    } else if let Some(sort) = self.fallback.as_mut() {
                        let candidates = std::mem::take(&mut self.heap).into_sorted_vec();
                        spill_topn_candidates(
                            sort,
                            &batch.schema,
                            candidates,
                            &mut self.reservation,
                            eff_cancelled,
                            parent_cancelled,
                        )?;
                        self.sorting = true;
                        return ingest_fallback_suffix(
                            sort,
                            batch,
                            start + slice_next,
                            self.reservation.pool(),
                            eff_cancelled,
                            parent_cancelled,
                        );
                    } else {
                        return Err(error);
                    }
                }
                Err(error)
                    if error.code == ErrorCode::MemoryLimitExceeded && self.fallback.is_some() =>
                {
                    let sort = self.fallback.as_mut().expect("spill fallback");
                    let candidates = std::mem::take(&mut self.heap).into_sorted_vec();
                    spill_topn_candidates(
                        sort,
                        &batch.schema,
                        candidates,
                        &mut self.reservation,
                        eff_cancelled,
                        parent_cancelled,
                    )?;
                    self.sorting = true;
                    return ingest_fallback_suffix(
                        sort,
                        batch,
                        start + slice_next,
                        self.reservation.pool(),
                        eff_cancelled,
                        parent_cancelled,
                    );
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

fn topn_batch(items: &[HeapItem], schema: &Arc<Schema>) -> exn::Result<RowVector, ExecError> {
    let mut cols = Vec::with_capacity(schema.len());
    for (index, field) in schema.fields.iter().enumerate() {
        let scalars: Vec<ScalarValue> = items.iter().map(|item| item.row[index].clone()).collect();
        let column =
            Vector::from_scalars(&field.data_type, &scalars).map_err(ExecError::from_vector)?;
        cols.push(Arc::new(column));
    }
    RowVector::new_with_rows(Arc::clone(schema), cols, items.len()).map_err(ExecError::from_vector)
}

fn ingest_fallback_suffix(
    sort: &mut LocalSortState,
    batch: &RowVector,
    resume: usize,
    pool: Option<&Arc<MemoryPool>>,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> exn::Result<(), ExecError> {
    if resume >= batch.num_rows {
        return Ok(());
    }
    if resume == 0 {
        return sort.ingest_unmetered_with(batch.clone(), cancelled, parent_cancelled);
    }
    // `resume > 0` only happens after every key on the full batch has already
    // been validated (or `slice_safe` is true), so chunking the remaining suffix
    // preserves error precedence while bounding the broadcast zero-index buffer.
    let budget_rows = pool
        .map(|p| (p.limit_bytes() / 8 / size_of::<u32>()).max(1))
        .unwrap_or(usize::MAX);
    let max_chunk = sort.spill_batch_size().max(1).min(budget_rows);
    let mut pos = resume;
    let mut chunk = max_chunk;
    while pos < batch.num_rows {
        merge::check_sort_cancelled(cancelled, parent_cancelled)?;
        let len = chunk.min(batch.num_rows - pos);
        let (slice, _charge) = match spill_slice(batch, pos, len, pool) {
            Ok(sliced) => sliced,
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded && len > 1 => {
                chunk = len.div_ceil(2);
                continue;
            }
            Err(err) => return Err(err),
        };
        sort.ingest_unmetered_with(slice, cancelled, parent_cancelled)?;
        pos += len;
        chunk = len.saturating_mul(2).min(max_chunk);
    }
    Ok(())
}

fn spill_topn_candidates(
    sort: &mut LocalSortState,
    schema: &Arc<Schema>,
    sorted: Vec<HeapItem>,
    reservation: &mut MemoryReservation,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    parent_cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> exn::Result<(), ExecError> {
    sort.spill_ordered_batches(
        sorted
            .chunks(sort.spill_batch_size())
            .map(|items| topn_batch(items, schema)),
        cancelled,
        parent_cancelled,
    )?;
    drop(sorted);
    reservation.clear();
    Ok(())
}

fn topn_sort_fallback(
    params: &FinishSortParams<'_>,
    runtime: Arc<dyn SpillRuntime>,
    compiled: Arc<SortPrograms>,
) -> LocalSortState {
    LocalSortState::with_programs(
        params.schema.clone(),
        compiled,
        params.batch_size,
        params.memory_pool.clone(),
        Some(runtime),
        params.metrics.clone(),
    )
}

pub(crate) fn merge_topn_states(
    states: Vec<LocalTopNState>,
    params: FinishSortParams<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let start = Instant::now();
    let fetch = params.fetch.expect("TopN always has a fetch bound");
    if fetch == 0 || states.is_empty() {
        return Ok(BatchStream::default());
    }
    if states.iter().any(|state| state.sorting) {
        let mut sort_states = Vec::with_capacity(states.len());
        for state in states {
            let LocalTopNState {
                heap,
                fallback,
                mut reservation,
                ..
            } = state;
            let mut sort = *fallback.expect("every driver shares the spill runtime");
            spill_topn_candidates(
                &mut sort,
                &params.schema,
                heap.into_sorted_vec(),
                &mut reservation,
                params.cancelled,
                params.parent_cancelled,
            )?;
            sort_states.push(sort);
        }
        return finish_sort_states(sort_states, params);
    }

    let compiled = states[0].compiled.clone();
    let mut combined: BinaryHeap<HeapItem> = BinaryHeap::new();
    let mut charge = MemoryReservation::new(params.memory_pool.clone(), "TopNMerge");
    for state in states {
        let LocalTopNState {
            heap,
            mut reservation,
            ..
        } = state;
        for item in heap {
            let evicted = if combined.len() < fetch {
                0
            } else {
                let worst = combined.peek().expect("full TopN heap");
                if !item.cmp(worst).is_lt() {
                    reservation.shrink(item.bytes);
                    continue;
                }
                worst.bytes
            };
            if item.bytes > evicted {
                charge.take_charge(&mut reservation, item.bytes - evicted)?;
            } else {
                charge.shrink(evicted - item.bytes);
            }
            reservation.shrink(evicted.min(item.bytes));
            if evicted != 0 {
                combined.pop();
            }
            combined.push(item);
        }
    }

    let sorted = combined.into_sorted_vec();
    let chunk_rows = params.batch_size.max(1);
    let skip = params.skip.min(sorted.len());
    let workspace = sorted[skip..]
        .chunks(chunk_rows)
        .map(|items| items.iter().map(|item| item.bytes).sum::<usize>())
        .max()
        .unwrap_or_default();
    let mut workspace_reservation = MemoryReservation::new(params.memory_pool.clone(), "TopNMerge");
    if let Err(error) = workspace_reservation.try_grow(workspace) {
        if error.code != ErrorCode::MemoryLimitExceeded {
            return Err(error);
        }
        let Some(runtime) = params.spill_runtime.clone() else {
            return Err(error);
        };
        let mut sort = topn_sort_fallback(&params, runtime, compiled);
        spill_topn_candidates(
            &mut sort,
            &params.schema,
            sorted,
            &mut charge,
            params.cancelled,
            params.parent_cancelled,
        )?;
        return finish_sort_states(vec![sort], params);
    }

    let mut out = SpillableBatchBuffer::new(
        params.memory_pool,
        params.spill_runtime,
        params.metrics.clone(),
        "TopNOutput",
    );
    let mut items = sorted.into_iter();
    let skipped_bytes = items.by_ref().take(skip).map(|item| item.bytes).sum();
    charge.shrink(skipped_bytes);
    let mut batch = Vec::with_capacity(chunk_rows.min(fetch));
    loop {
        batch.extend(items.by_ref().take(chunk_rows));
        if batch.is_empty() {
            break;
        }
        let values = topn_batch(&batch, &params.schema)?;
        if crate::flow::is_active() {
            params
                .metrics
                .add_output_bytes(values.decoded_bytes() as u64);
        }
        let released = batch.iter().map(|item| item.bytes).sum();
        batch.clear();
        charge.shrink(released);
        out.push(values)?;
    }
    let out = out.finish()?;
    params.metrics.add_rows_out(out.num_rows() as u64);
    params.metrics.add_batches_out(out.num_batches() as u64);
    params
        .metrics
        .add_wall_ns(start.elapsed().as_nanos() as u64);
    Ok(out)
}

pub fn split_row_vector(batch: RowVector, batch_size: usize) -> Vec<RowVector> {
    let b_size = batch_size.max(1);
    if batch.num_rows == 0 {
        return vec![];
    }
    if batch.num_rows <= b_size {
        return vec![batch];
    }
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset < batch.num_rows {
        let len = (batch.num_rows - offset).min(b_size);
        out.push(batch.slice(offset, len));
        offset += len;
    }
    out
}

#[cfg(test)]
mod topn_budget_tests {
    use goose_io::DiskSpillRuntime;
    use goose_ir::DataType;
    use goose_ir::Field;

    use super::*;
    use crate::metrics::OperatorMetrics;

    #[test]
    fn topn_capacity_failure_spills_candidates_and_preserves_fetch_and_metrics() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let sort_exprs = Arc::new(vec![SortExpr::new(
            goose_ir::col_ref(&schema.fields[0]),
            true,
            false,
        )]);
        let metrics = OperatorMetrics::new_arc();
        let pool = MemoryPool::new(16 * 1024);
        let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(std::env::temp_dir()));
        let fallback = LocalSortState::new(
            schema.clone(),
            sort_exprs.clone(),
            16,
            Some(pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let fetch = 200;
        let mut state = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(pool.clone()),
        )
        .with_fallback(Some(fallback));
        let mut strict = LocalTopNState::new_with_pool(
            fetch,
            SortPrograms::new(sort_exprs.clone()),
            Some(MemoryPool::new(16 * 1024)),
        );
        let mut strict_failed = false;
        for start in (0..640_i32).step_by(16).rev() {
            let values: Vec<_> = (start..start + 16)
                .rev()
                .map(|value| ScalarValue::Int64(i64::from(value)))
                .collect();
            let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
            let batch =
                RowVector::new_with_rows(schema.clone(), vec![Arc::new(column)], 16).unwrap();
            metrics.add_rows_in(batch.num_rows as u64);
            metrics.add_batches_in(1);
            state.ingest(&batch).unwrap();
            if !strict_failed && let Err(err) = strict.ingest(&batch) {
                assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
                strict_failed = true;
            }
        }
        assert!(strict_failed && state.sorting);
        let stream = merge_topn_states(
            vec![state],
            FinishSortParams {
                schema,
                sort_exprs: &sort_exprs,
                batch_size: 16,
                drivers: 1,
                fetch: Some(fetch),
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            rows.extend((0..batch.num_rows).map(|r| batch.column(0).get_scalar(r)));
        }
        assert_eq!(
            rows,
            (0..fetch as i64)
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        );
        let counts = metrics.snapshot();
        assert_eq!(counts.rows_in, 640);
        assert_eq!(counts.batches_in, 40);
        assert_eq!(counts.rows_out, fetch as u64);
        assert!(counts.spill_files > 0 && counts.spilled_bytes > 0);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= 16 * 1024);
    }

    #[test]
    fn wide_topn_keys_slice_input_instead_of_abandoning_heap() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let values: Vec<_> = (0..512_u32)
            .rev()
            .map(|i| ScalarValue::Utf8(format!("{i:04}")))
            .collect();
        let batch = RowVector::new(
            schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
            )],
        )
        .unwrap();
        let key = scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]);
        let sort_exprs = Arc::new(vec![SortExpr::new(key, true, false)]);
        let programs = SortPrograms::new(sort_exprs.clone());
        let pool = MemoryPool::new(2 << 20);
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let metrics = OperatorMetrics::new_arc();
        let fallback = LocalSortState::with_programs(
            schema.clone(),
            programs.clone(),
            64,
            Some(pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let mut state = LocalTopNState::new_with_pool(1, programs, Some(pool.clone()))
            .with_fallback(Some(fallback));
        state.ingest(&batch).unwrap();
        assert!(
            !state.sorting,
            "TopN should slice wide keys instead of abandoning heap"
        );
        let stream = merge_topn_states(
            vec![state],
            FinishSortParams {
                schema,
                sort_exprs: &sort_exprs,
                batch_size: 16,
                drivers: 1,
                fetch: Some(1),
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut rows = Vec::new();
        while let Some(out) = stream.next_batch().unwrap() {
            rows.extend((0..out.num_rows).map(|r| out.column(0).get_scalar(r)));
        }
        assert_eq!(rows, vec![ScalarValue::Utf8("0000".to_owned())]);
        let counts = metrics.snapshot();
        assert_eq!(counts.spill_files, 0);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= 2 << 20);

        // Scratch-induced heap admission failure (2 MiB + 10 KiB) also retries smaller slices.
        let tight = MemoryPool::new((2 << 20) + (10 << 10));
        let mut no_spill = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(sort_exprs.clone()),
            Some(tight.clone()),
        );
        no_spill.ingest(&batch).unwrap();
        assert!(!no_spill.sorting);
        assert!(tight.peak_bytes() <= (2 << 20) + (10 << 10));
        drop(no_spill);
        assert_eq!(tight.reserved_bytes(), 0);
    }

    #[test]
    fn sliced_dictionary_topn_compacts_active_codes_and_preserves_fallible_key_order() {
        use goose_ir::BinaryOp;
        use goose_ir::ScalarFunc;
        use goose_ir::binary;
        use goose_ir::cast;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        // 4,096 rows over 2,048 dictionary entries where the first 2,048 rows have 1,024 refs to
        // a 512B string + 1,024 distinct 4B strings (1,025 active codes > 1,024 half-density
        // threshold), plus an unreferenced dictionary payload column that must not be copied.
        let mut dict_vals = Vec::with_capacity(2_048);
        dict_vals.push(ScalarValue::Utf8("z".repeat(512)));
        for i in 1..2_048_u32 {
            dict_vals.push(ScalarValue::Utf8(format!("{i:04}")));
        }
        let dict_vec = Arc::new(Vector::from_scalars(&DataType::Utf8, &dict_vals).unwrap());
        let mut codes = vec![0_u32; 1_024];
        codes.extend(1_u32..=1_024);
        codes.extend(1_u32..2_048);
        codes.push(1);
        let col_vec = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&codes),
            values: dict_vec.clone(),
            nulls: None,
        }));
        let payload_vec = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&codes),
            values: dict_vec,
            nulls: None,
        }));
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("p", DataType::Utf8, false),
        ]));
        let batch = RowVector::new(schema.clone(), vec![col_vec, payload_vec.clone()]).unwrap();
        let key = scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]);
        let sort_exprs = Arc::new(vec![SortExpr::new(key, true, false)]);
        let pool = MemoryPool::new(8 << 20);
        let mut topn =
            LocalTopNState::new_with_pool(1, SortPrograms::new(sort_exprs), Some(pool.clone()));
        topn.ingest(&batch).unwrap();
        assert!(!topn.sorting);
        assert!(pool.peak_bytes() <= 8 << 20);
        drop(topn);
        assert_eq!(pool.reserved_bytes(), 0);

        // Unreferenced dictionary payloads are never copied by compact_dictionary_columns, and
        // sparse Variant gathers share their backing arena via `take_shared` without copying it.
        let slice = batch.slice(0, 2_048);
        let mut scratch = MemoryReservation::new(Some(pool.clone()), "compact test");
        let mut seen = input_allocations(&slice);
        let compacted =
            compact_dictionary_columns(&slice, None, &[true, false], &mut scratch, &mut seen, None)
                .unwrap();
        assert!(Arc::ptr_eq(compacted.column(1), slice.column(1)));
        assert!(scratch.bytes() > 0);
        drop(scratch);
        assert_eq!(pool.reserved_bytes(), 0);

        let big_variant_a = goose_ir::VariantValue::string(&"v".repeat(1 << 20)).unwrap();
        let big_variant_b = goose_ir::VariantValue::string(&"w".repeat(1 << 20)).unwrap();
        let var_dict = Arc::new(
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    ScalarValue::Variant(big_variant_a),
                    ScalarValue::Variant(big_variant_b),
                ],
            )
            .unwrap(),
        );
        let var_col = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&[0_u32; 16]),
            values: var_dict,
            nulls: None,
        }));
        let var_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, false)]));
        let var_batch = RowVector::new(var_schema, vec![var_col]).unwrap();
        let var_pool = MemoryPool::new(64 << 10);
        let mut var_scratch = MemoryReservation::new(Some(var_pool.clone()), "var compact");
        let mut var_seen = input_allocations(&var_batch);
        let var_compacted = compact_dictionary_columns(
            &var_batch,
            None,
            &[true],
            &mut var_scratch,
            &mut var_seen,
            None,
        )
        .unwrap();
        assert_eq!(var_compacted.num_rows, 16);
        assert!(var_pool.peak_bytes() <= 64 << 10);
        drop(var_scratch);
        assert_eq!(var_pool.reserved_bytes(), 0);

        // First bounded evaluation preserves dictionaries for `LENGTH(REPEAT(s, 1024))` on
        // 32,768 rows with 16,385 active codes (> 50% density) without 8 GiB amplification.
        let mut wide_dict_vals = Vec::with_capacity(16_385);
        wide_dict_vals.push(ScalarValue::Utf8("z".repeat(512)));
        for i in 1..16_385_u32 {
            wide_dict_vals.push(ScalarValue::Utf8(format!("{i:04}")));
        }
        let wide_dict_vec =
            Arc::new(Vector::from_scalars(&DataType::Utf8, &wide_dict_vals).unwrap());
        let mut wide_codes = vec![0_u32; 16_384];
        wide_codes.extend(1_u32..16_385);
        let wide_col = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&wide_codes),
            values: wide_dict_vec,
            nulls: None,
        }));
        let wide_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let wide_batch = RowVector::new(wide_schema, vec![wide_col]).unwrap();
        let len_repeat_key = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)])],
        );
        let wide_pool = MemoryPool::new(8 << 20);
        let mut wide_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(len_repeat_key, true, false)])),
            Some(wide_pool.clone()),
        );
        wide_topn.ingest(&wide_batch).unwrap();
        assert!(!wide_topn.sorting);
        assert!(wide_pool.peak_bytes() <= 8 << 20);
        drop(wide_topn);
        assert_eq!(wide_pool.reserved_bytes(), 0);

        // Fallible multi-key & compound-key TopN preserves key 1 cast before key 2 div under
        // both direct retry and spill fallback.
        let err_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("c", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
        ]));
        let s_vals = vec![ScalarValue::Utf8("a".repeat(4)); 512];
        let mut c_vals = vec![ScalarValue::Utf8("1".to_owned()); 256];
        c_vals.extend(vec![ScalarValue::Utf8("bad".to_owned()); 256]);
        let mut d_vals = vec![ScalarValue::Int64(0); 256];
        d_vals.extend(vec![ScalarValue::Int64(1); 256]);
        let err_batch = RowVector::new(
            err_schema.clone(),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Utf8, &s_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Utf8, &c_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &d_vals).unwrap()),
            ],
        )
        .unwrap();
        let err_keys = Arc::new(vec![
            SortExpr::new(
                scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]),
                true,
                false,
            ),
            SortExpr::new(cast(col("c"), DataType::Int64), true, false),
            SortExpr::new(binary(lit(1_i64), BinaryOp::IntDiv, col("d")), true, false),
        ]);
        let mut oom_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(err_keys.clone()),
            Some(MemoryPool::new(1 << 20)),
        );
        let err = oom_topn.ingest(&err_batch).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch);

        // Compound-key `CAST(c AS BIGINT) + (1 DIV d)` preserves TypeMismatch before DivByZero.
        let compound_keys = Arc::new(vec![
            SortExpr::new(
                scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]),
                true,
                false,
            ),
            SortExpr::new(
                binary(
                    cast(col("c"), DataType::Int64),
                    BinaryOp::Add,
                    binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
                ),
                true,
                false,
            ),
        ]);
        let mut compound_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(compound_keys),
            Some(MemoryPool::new(1 << 20)),
        );
        let compound_err = compound_topn.ingest(&err_batch).unwrap_err();
        assert_eq!(compound_err.code, ErrorCode::TypeMismatch);

        // Spill-enabled 1 MiB fallback also preserves TypeMismatch (never DivisionByZero).
        let spill_pool = MemoryPool::new(1 << 20);
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let metrics = OperatorMetrics::new_arc();
        let spill_programs = SortPrograms::new(err_keys.clone());
        let fallback = LocalSortState::with_programs(
            err_schema.clone(),
            spill_programs.clone(),
            64,
            Some(spill_pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let mut spill_topn =
            LocalTopNState::new_with_pool(1, spill_programs, Some(spill_pool.clone()))
                .with_fallback(Some(fallback));
        let spill_err = spill_topn
            .ingest(&err_batch)
            .and_then(|()| {
                let stream = merge_topn_states(
                    vec![spill_topn],
                    FinishSortParams {
                        schema: err_schema.clone(),
                        sort_exprs: &err_keys,
                        batch_size: 16,
                        drivers: 1,
                        fetch: Some(1),
                        skip: 0,
                        memory_pool: Some(spill_pool.clone()),
                        spill_runtime: Some(spill),
                        cancelled: None,
                        parent_cancelled: None,
                        metrics: &metrics,
                    },
                )?;
                while stream.next_batch()?.is_some() {}
                Ok(())
            })
            .unwrap_err();
        assert_eq!(spill_err.code, ErrorCode::TypeMismatch);
        assert_eq!(spill_pool.reserved_bytes(), 0);

        let mut err_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(err_keys),
            Some(MemoryPool::new(4 << 20)),
        );
        let err = err_topn.ingest(&err_batch).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch);

        // Valid multi-key external sort (32,768 rows, 2 UTF-8->BIGINT keys, 2 MiB pool) validates
        // fallible keys in order and spills cleanly.
        let ext_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Utf8, false),
        ]));
        let a_vals: Vec<_> = (0..32_768_u32)
            .rev()
            .map(|i| ScalarValue::Utf8(format!("{i:06}")))
            .collect();
        let b_vals: Vec<_> = (0..32_768_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:06}")))
            .collect();
        let ext_batch = RowVector::new(
            ext_schema.clone(),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Utf8, &a_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Utf8, &b_vals).unwrap()),
            ],
        )
        .unwrap();
        let ext_keys = Arc::new(vec![
            SortExpr::new(cast(col("a"), DataType::Int64), true, false),
            SortExpr::new(cast(col("b"), DataType::Int64), true, false),
        ]);
        let ext_pool = MemoryPool::new(2 << 20);
        let ext_dir = tempfile::tempdir().unwrap();
        let ext_spill: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(ext_dir.path()));
        let ext_metrics = OperatorMetrics::new_arc();
        let mut ext_sort = LocalSortState::with_programs(
            ext_schema.clone(),
            SortPrograms::new(ext_keys.clone()),
            1024,
            Some(ext_pool.clone()),
            Some(ext_spill.clone()),
            ext_metrics.clone(),
        );
        ext_sort.ingest_unmetered(ext_batch).unwrap();
        let ext_stream = finish_sort_states(
            vec![ext_sort],
            FinishSortParams {
                schema: ext_schema,
                sort_exprs: &ext_keys,
                batch_size: 1024,
                drivers: 1,
                fetch: Some(1),
                skip: 0,
                memory_pool: Some(ext_pool.clone()),
                spill_runtime: Some(ext_spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &ext_metrics,
            },
        )
        .unwrap();
        let first = ext_stream.next_batch().unwrap().unwrap();
        assert_eq!(
            first.column(0).get_scalar(0),
            ScalarValue::Utf8("000000".to_owned())
        );
        drop(ext_stream);
        assert_eq!(ext_pool.reserved_bytes(), 0);

        // Valid multi-fallible-key TopN retries once all fallible keys have evaluated cleanly.
        let valid_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let valid_vals: Vec<_> = (0..512_u32)
            .rev()
            .map(|i| ScalarValue::Utf8(format!("{i:04}")))
            .collect();
        let valid_batch = RowVector::new(
            valid_schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &valid_vals).unwrap(),
            )],
        )
        .unwrap();
        let valid_keys = Arc::new(vec![
            SortExpr::new(cast(col("s"), DataType::Int64), true, false),
            SortExpr::new(
                scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)]),
                true,
                false,
            ),
        ]);
        let valid_pool = MemoryPool::new(2 << 20);
        let mut valid_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(valid_keys),
            Some(valid_pool.clone()),
        );
        valid_topn.ingest(&valid_batch).unwrap();
        assert!(!valid_topn.sorting);
        assert_eq!(
            valid_topn.heap.peek().unwrap().row,
            vec![ScalarValue::Utf8("0000".to_owned())]
        );
        assert!(valid_pool.peak_bytes() <= 2 << 20);
        drop(valid_topn);
        assert_eq!(valid_pool.reserved_bytes(), 0);

        // `~CAST(s AS BIGINT)` counts as a single fallible operation (BitNot is infallible) so
        // 262,144 rows spill and sort cleanly under a 1 MiB pool.
        let bitnot_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let bitnot_vals: Vec<_> = (0..262_144_u32)
            .map(|i| ScalarValue::Utf8(format!("{i}")))
            .collect();
        let bitnot_batch = RowVector::new(
            bitnot_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &bitnot_vals).unwrap(),
            )],
        )
        .unwrap();
        let bitnot_expr = goose_ir::Expr::UnaryExpr {
            op: goose_ir::UnaryOp::BitNot,
            expr: Box::new(cast(col("s"), DataType::Int64)),
            data_type: DataType::Int64,
        };
        assert_eq!(count_fallible_ops(&bitnot_expr, &bitnot_schema), 1);
        let bitnot_keys = Arc::new(vec![SortExpr::new(bitnot_expr, true, false)]);
        let bitnot_pool = MemoryPool::new(1 << 20);
        let bitnot_dir = tempfile::tempdir().unwrap();
        let bitnot_spill: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(bitnot_dir.path()));
        let bitnot_metrics = OperatorMetrics::new_arc();
        let mut bitnot_sort = LocalSortState::with_programs(
            bitnot_schema.clone(),
            SortPrograms::new(bitnot_keys.clone()),
            1024,
            Some(bitnot_pool.clone()),
            Some(bitnot_spill.clone()),
            bitnot_metrics.clone(),
        );
        bitnot_sort.ingest_unmetered(bitnot_batch).unwrap();
        let bitnot_stream = finish_sort_states(
            vec![bitnot_sort],
            FinishSortParams {
                schema: bitnot_schema,
                sort_exprs: &bitnot_keys,
                batch_size: 1024,
                drivers: 1,
                fetch: Some(1),
                skip: 0,
                memory_pool: Some(bitnot_pool.clone()),
                spill_runtime: Some(bitnot_spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &bitnot_metrics,
            },
        )
        .unwrap();
        let bitnot_first = bitnot_stream.next_batch().unwrap().unwrap();
        assert_eq!(
            bitnot_first.column(0).get_scalar(0),
            ScalarValue::Utf8("262143".to_owned())
        );
        drop(bitnot_stream);
        assert_eq!(bitnot_pool.reserved_bytes(), 0);

        // Live kernel metering regressions:
        // 1) 30 nested REPEAT(s, 1) completes linearly (no exponential AST preflight).
        let nested_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let nested_batch = RowVector::new(
            nested_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("abcd".to_owned())])
                    .unwrap(),
            )],
        )
        .unwrap();
        let mut nested_expr = col("s");
        for _ in 0..30 {
            nested_expr = scalar_fn(ScalarFunc::Repeat, vec![nested_expr, lit(1_i64)]);
        }
        let nested_pool = MemoryPool::new(4 << 20);
        let mut nested_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(nested_expr, true, false)])),
            Some(nested_pool.clone()),
        );
        nested_topn.ingest(&nested_batch).unwrap();
        drop(nested_topn);
        assert_eq!(nested_pool.reserved_bytes(), 0);

        // 2) Column-driven LENGTH(REPEAT(s, n)) with n=65536 on 8,192 4-byte rows (2 GiB raw)
        //    meters live in the kernel and adaptively slices strictly inside an 8 MiB pool.
        let dyn_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let dyn_s: Vec<_> = (0..8192_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:04}")))
            .collect();
        let dyn_n = vec![ScalarValue::Int64(65_536); 8192];
        let dyn_batch = RowVector::new(
            dyn_schema.clone(),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Utf8, &dyn_s).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &dyn_n).unwrap()),
            ],
        )
        .unwrap();
        let dyn_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), col("n")])],
        );
        let dyn_pool = MemoryPool::new(8 << 20);
        let mut dyn_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(dyn_expr, true, false)])),
            Some(dyn_pool.clone()),
        );
        dyn_topn.ingest(&dyn_batch).unwrap();
        assert!(dyn_pool.peak_bytes() <= 8 << 20);
        drop(dyn_topn);
        assert_eq!(dyn_pool.reserved_bytes(), 0);

        // 3) Guarded CASE WHEN false THEN REPEAT(s, 1_000_000) ELSE s END never trips OOM, and
        //    TRY(REPEAT(s, 100_000_000)) yields NULL via recoverable Overflow (not OOM).
        let guard_schema = Arc::new(Schema::new(vec![
            Field::new("keep", DataType::Boolean, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let guard_batch = RowVector::new(
            guard_schema.clone(),
            vec![
                Arc::new(Vector::new_constant(ScalarValue::Boolean(false), 16)),
                Arc::new(Vector::new_constant(ScalarValue::Utf8("x".to_owned()), 16)),
            ],
        )
        .unwrap();
        let case_expr = goose_ir::Expr::Case {
            operand: None,
            when_then: vec![(
                col("keep"),
                scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1_000_000_i64)]),
            )],
            else_expr: Some(Box::new(col("s"))),
            data_type: DataType::Utf8,
        };
        let try_expr = goose_ir::Expr::Try(Box::new(scalar_fn(
            ScalarFunc::Repeat,
            vec![col("s"), lit(100_000_000_i64)],
        )));
        let guard_pool = MemoryPool::new(8 << 20);
        let mut guard_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![
                SortExpr::new(case_expr, true, false),
                SortExpr::new(try_expr, true, false),
            ])),
            Some(guard_pool.clone()),
        );
        guard_topn.ingest(&guard_batch).unwrap();
        assert_eq!(
            guard_topn.heap.peek().unwrap().keys[1],
            ScalarValue::Null(DataType::Utf8)
        );
        drop(guard_topn);
        assert_eq!(guard_pool.reserved_bytes(), 0);

        // 4) LocalTopNState honours cancellation flag cleanly.
        let cancel_flag = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut cancel_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(col("s"), true, false)])),
            Some(MemoryPool::new(1 << 20)),
        )
        .with_cancellation(Some(cancel_flag));
        let cancel_err = cancel_topn.ingest(&nested_batch).unwrap_err();
        assert_eq!(cancel_err.code, ErrorCode::Cancelled);
    }

    #[test]
    fn live_eval_memory_round9_regressions() {
        use goose_ir::ErrorCode;
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        // 1) TRY_CAST propagates MemoryLimitExceeded (never turns OOM into NULL) so adaptive
        //    slicing shrinks the batch and selects the true minimum 16 KiB row instead of 24 KiB.
        let try_cast_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("b", DataType::Binary, false),
        ]));
        let try_cast_batch = RowVector::new(
            try_cast_schema,
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[
                            ScalarValue::Int64(1),
                            ScalarValue::Int64(2),
                            ScalarValue::Int64(3),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Binary,
                        &[
                            ScalarValue::Binary(vec![b'a'; 32 << 10]),
                            ScalarValue::Binary(vec![b'b'; 24 << 10]),
                            ScalarValue::Binary(vec![b'c'; 16 << 10]),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let try_cast_expr = scalar_fn(
            ScalarFunc::Length,
            vec![goose_ir::Expr::TryCast {
                expr: Box::new(col("b")),
                data_type: DataType::Utf8,
            }],
        );
        let try_cast_pool = MemoryPool::new(64 << 10);
        let mut try_cast_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(try_cast_expr, true, false)])),
            Some(try_cast_pool.clone()),
        );
        try_cast_topn.ingest(&try_cast_batch).unwrap();
        assert_eq!(
            try_cast_topn.heap.peek().unwrap().row[0],
            ScalarValue::Int64(3)
        );
        assert!(try_cast_pool.peak_bytes() <= 64 << 10);
        drop(try_cast_topn);
        assert_eq!(try_cast_pool.reserved_bytes(), 0);

        // 2) Bounded UTF-8 CASE returns MemoryLimitExceeded cleanly instead of panicking.
        let case_schema = Arc::new(Schema::new(vec![
            Field::new("flag", DataType::Boolean, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let case_batch = RowVector::new(
            case_schema.clone(),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Boolean,
                        &[
                            ScalarValue::Boolean(true),
                            ScalarValue::Boolean(false),
                            ScalarValue::Boolean(true),
                            ScalarValue::Boolean(false),
                        ],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &[
                            ScalarValue::Utf8("x".repeat(64 << 10)),
                            ScalarValue::Utf8("y".repeat(64 << 10)),
                            ScalarValue::Utf8("z".repeat(64 << 10)),
                            ScalarValue::Utf8("w".repeat(64 << 10)),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let case_expr = goose_ir::Expr::Case {
            operand: None,
            when_then: vec![(col("flag"), col("s"))],
            else_expr: Some(Box::new(lit("fallback"))),
            data_type: DataType::Utf8,
        };
        let case_prog =
            crate::expr_compile::ExprCompiler::compile_one(&case_expr, &case_schema, None).unwrap();
        let case_pool = MemoryPool::new(32 << 10);
        let case_scope = case_pool.enter_eval_memory_scope();
        let case_err = case_prog
            .try_eval_one_trusted(&case_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(case_err.code, ErrorCode::MemoryLimitExceeded);
        drop(case_scope);
        assert_eq!(case_pool.reserved_bytes(), 0);

        // 3) Unreserved large literals do not deduct another node's live reservation.
        let lit_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let lit_batch = RowVector::new(
            lit_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("a".repeat(32 << 10)),
                        ScalarValue::Utf8("b".repeat(32 << 10)),
                    ],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let big_literal = "L".repeat(256 << 10);
        let rev_concat = scalar_fn(
            ScalarFunc::Reverse,
            vec![scalar_fn(
                ScalarFunc::Concat,
                vec![col("s"), lit(big_literal)],
            )],
        );
        let lit_prog =
            crate::expr_compile::ExprCompiler::compile_one(&rev_concat, &lit_schema, None).unwrap();
        let lit_pool = MemoryPool::new(4 << 20);
        let lit_scope = lit_pool.enter_eval_memory_scope();
        let _out = lit_prog
            .try_eval_one_trusted(&lit_batch, None)
            .unwrap()
            .unwrap();
        // Output is 2 rows * (32 KiB + 256 KiB) = 576 KiB; held bytes must still cover it.
        assert!(lit_pool.reserved_bytes() >= 512 << 10);
        drop(lit_scope);
        assert_eq!(lit_pool.reserved_bytes(), 0);

        // 4) Mixed-type CONCAT(REPEAT(s, 65536), 42) streams under 8 MiB without 2 GiB
        //    Vec<ScalarValue>.
        let mix_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let mix_dict = Arc::new(
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("abcd".to_owned())]).unwrap(),
        );
        let mix_col = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&vec![0_u32; 8192]),
            values: mix_dict,
            nulls: None,
        }));
        let mix_batch = RowVector::new(mix_schema, vec![mix_col]).unwrap();
        let mix_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(
                ScalarFunc::Concat,
                vec![
                    scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(65_536_i64)]),
                    lit(42_i64),
                ],
            )],
        );
        let mix_pool = MemoryPool::new(8 << 20);
        let mut mix_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(mix_expr, true, false)])),
            Some(mix_pool.clone()),
        );
        mix_topn.ingest(&mix_batch).unwrap();
        assert_eq!(
            mix_topn.heap.peek().unwrap().keys[0],
            ScalarValue::Int32(262_146)
        );
        assert!(mix_pool.peak_bytes() <= 8 << 20);
        drop(mix_topn);
        assert_eq!(mix_pool.reserved_bytes(), 0);

        // 4b) Non-dictionary mixed-type CONCAT(s, id) streams directly into StringViewBuilder
        //     without Vec<ScalarValue> accumulation and slices 32 MiB cleanly inside 8 MiB.
        let flat_mix_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let flat_mix_s = vec![ScalarValue::Utf8("x".repeat(128 << 10)); 256];
        let flat_mix_id: Vec<_> = (0..256_i64).map(ScalarValue::Int64).collect();
        let flat_mix_batch = RowVector::new(
            flat_mix_schema,
            vec![
                Arc::new(Vector::from_scalars(&DataType::Utf8, &flat_mix_s).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &flat_mix_id).unwrap()),
            ],
        )
        .unwrap();
        let flat_mix_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(ScalarFunc::Concat, vec![col("s"), col("id")])],
        );
        let flat_mix_pool = MemoryPool::new(8 << 20);
        let mut flat_mix_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(flat_mix_expr, true, false)])),
            Some(flat_mix_pool.clone()),
        );
        flat_mix_topn.ingest(&flat_mix_batch).unwrap();
        assert!(flat_mix_pool.peak_bytes() <= 8 << 20);
        drop(flat_mix_topn);
        assert_eq!(flat_mix_pool.reserved_bytes(), 0);

        // 4c) Flat 2 GiB mixed CONCAT(REPEAT(s, 65536), id) rejects cleanly at 8 MiB (never
        //     allocating a 2 GiB Vec<ScalarValue>).
        let big_mix_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let big_mix_s = vec![ScalarValue::Utf8("abcd".to_owned()); 8192];
        let big_mix_id: Vec<_> = (0..8192_i64).map(ScalarValue::Int64).collect();
        let big_mix_batch = RowVector::new(
            big_mix_schema,
            vec![
                Arc::new(Vector::from_scalars(&DataType::Utf8, &big_mix_s).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &big_mix_id).unwrap()),
            ],
        )
        .unwrap();
        let big_mix_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(
                ScalarFunc::Concat,
                vec![
                    scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(65_536_i64)]),
                    col("id"),
                ],
            )],
        );
        let big_mix_pool = MemoryPool::new(8 << 20);
        let mut big_mix_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(big_mix_expr, true, false)])),
            Some(big_mix_pool.clone()),
        );
        let big_mix_err = big_mix_topn.ingest(&big_mix_batch).unwrap_err();
        assert_eq!(big_mix_err.code, ErrorCode::MemoryLimitExceeded);
        assert!(big_mix_pool.peak_bytes() <= 8 << 20);
        drop(big_mix_topn);
        assert_eq!(big_mix_pool.reserved_bytes(), 0);

        // 5) TRY recovery releases failed-attempt bytes and meters recovered strings cleanly.
        let try_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let try_s = vec![ScalarValue::Utf8("abcd".to_owned()); 16];
        let mut try_n = vec![ScalarValue::Int64(4096); 16];
        try_n[0] = ScalarValue::Int64(100_000_000); // recoverable Overflow -> NULL
        try_n[7] = ScalarValue::Int64(100_000_000);
        let try_batch = RowVector::new(
            try_schema,
            vec![
                Arc::new(Vector::from_scalars(&DataType::Utf8, &try_s).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &try_n).unwrap()),
            ],
        )
        .unwrap();
        let try_expr = scalar_fn(
            ScalarFunc::Length,
            vec![goose_ir::Expr::Try(Box::new(scalar_fn(
                ScalarFunc::Repeat,
                vec![col("s"), col("n")],
            )))],
        );
        let try_pool = MemoryPool::new(256 << 10);
        let mut try_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(try_expr, true, false)])),
            Some(try_pool.clone()),
        );
        try_topn.ingest(&try_batch).unwrap();
        assert_eq!(
            try_topn.heap.peek().unwrap().keys[0],
            ScalarValue::Int32(16_384)
        );
        assert!(try_pool.peak_bytes() <= 256 << 10);
        drop(try_topn);
        assert_eq!(try_pool.reserved_bytes(), 0);

        // 6) Inline string descriptors (`views + nulls`) are admitted on builder creation so
        //    262,144 inline `REPEAT('ab', 2)` rows slice inside a 1 MiB pool.
        let inline_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let inline_vals = vec![ScalarValue::Utf8("ab".to_owned()); 262_144];
        let inline_batch = RowVector::new(
            inline_schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &inline_vals).unwrap(),
            )],
        )
        .unwrap();
        let inline_expr = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(2_i64)])],
        );
        let inline_pool = MemoryPool::new(1 << 20);
        let mut inline_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(inline_expr, true, false)])),
            Some(inline_pool.clone()),
        );
        inline_topn.ingest(&inline_batch).unwrap();
        assert!(inline_pool.peak_bytes() <= 1 << 20);
        drop(inline_topn);
        assert_eq!(inline_pool.reserved_bytes(), 0);

        // 7) TopN spill fallback (`sorting == true`) forwards cancellation into LocalSortState.
        let spill_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let spill_vals: Vec<_> = (0..256_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:08}")))
            .collect();
        let spill_batch = RowVector::new(
            spill_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &spill_vals).unwrap(),
            )],
        )
        .unwrap();
        let spill_dir = tempfile::tempdir().unwrap();
        let spill_rt: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(spill_dir.path()));
        let cancel_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let spill_pool = MemoryPool::new(16 << 10);
        let spill_progs = SortPrograms::new(Arc::new(vec![SortExpr::new(col("s"), true, false)]));
        let fallback_sort = LocalSortState::with_programs(
            spill_schema,
            spill_progs.clone(),
            1024,
            Some(spill_pool.clone()),
            Some(spill_rt),
            OperatorMetrics::new_arc(),
        );
        let mut spill_topn = LocalTopNState::new_with_pool(10_000, spill_progs, Some(spill_pool))
            .with_fallback(Some(fallback_sort))
            .with_cancellation(Some(cancel_flag.clone()));
        // Trigger spill fallback while uncancelled, then assert cancellation is enforced on
        // the `sorting == true` fallback path.
        spill_topn.ingest(&spill_batch).unwrap();
        assert!(spill_topn.sorting);
        cancel_flag.store(true, std::sync::atomic::Ordering::Relaxed);
        let err = spill_topn.ingest(&spill_batch).unwrap_err();
        assert_eq!(err.code, ErrorCode::Cancelled);
    }

    fn eval_in_pool(
        expr: &goose_ir::Expr,
        columns: Vec<(&str, Vector)>,
        limit: usize,
    ) -> exn::Result<Arc<Vector>, ExecError> {
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(name, v)| Field::new(*name, v.data_type(), false))
                .collect(),
        ));
        let batch = RowVector::new(
            schema.clone(),
            columns.into_iter().map(|(_, v)| Arc::new(v)).collect(),
        )
        .unwrap();
        let program = crate::expr_compile::ExprCompiler::compile_one(expr, &schema, None).unwrap();
        let pool = MemoryPool::new(limit);
        let scope = pool.enter_eval_memory_scope();
        let result = program.try_eval_one_trusted(&batch, None).unwrap();
        drop(scope);
        assert_eq!(pool.reserved_bytes(), 0);
        result
    }

    #[test]
    fn suffix_broadcasts_share_one_admitted_index_buffer() {
        let schema = Arc::new(Schema::new(
            (0..100)
                .map(|i| Field::new(format!("s{i}"), DataType::Utf8, false))
                .collect(),
        ));
        let column = Arc::new(Vector::new_constant(
            ScalarValue::Utf8("text".into()),
            100001,
        ));
        let batch = RowVector::new(schema, vec![column; 100]).unwrap();
        let pool = MemoryPool::new(400000);
        let (slice, lease) = spill_slice(&batch, 1, 100000, Some(&pool)).unwrap();
        assert_eq!(lease.bytes(), 400000);
        let index = |i| match slice.column(i).as_ref() {
            Vector::Dictionary(d) => d.indices.as_ptr(),
            _ => panic!("expected broadcast"),
        };
        assert_eq!(index(0), index(99));
        assert!(spill_slice(&batch, 1, 100000, Some(&pool)).is_err());
        drop((slice, lease));
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn suffix_spill_chunks_large_broadcasts_under_tight_pool() {
        let rows = 50_000_usize;
        let fetch = 1_000_usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s0", DataType::Utf8, false),
            Field::new("s1", DataType::Utf8, false),
            Field::new("s2", DataType::Utf8, false),
            Field::new("s3", DataType::Utf8, false),
        ]));
        let keys = Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &(0..rows as i64)
                    .rev()
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        let text = Arc::new(Vector::new_constant(ScalarValue::Utf8("text".into()), rows));
        let batch = RowVector::new(
            schema.clone(),
            vec![keys, text.clone(), text.clone(), text.clone(), text],
        )
        .unwrap();
        let sort_exprs = Arc::new(vec![SortExpr::new(goose_ir::col("k"), true, false)]);
        let programs = SortPrograms::new(sort_exprs.clone());

        // Pool smaller than `4 * rows` (200 KiB) so slicing the entire remaining suffix at once
        // would fail OOM; chunked fallback suffix ingestion must spill and finish cleanly.
        let limit = 128 << 10;
        let pool = MemoryPool::new(limit);
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let metrics = OperatorMetrics::new_arc();
        let fallback = LocalSortState::with_programs(
            schema.clone(),
            programs.clone(),
            1_024,
            Some(pool.clone()),
            Some(spill.clone()),
            metrics.clone(),
        );
        let mut topn = LocalTopNState::new_with_pool(fetch, programs, Some(pool.clone()))
            .with_fallback(Some(fallback));
        topn.ingest(&batch).unwrap();
        assert!(topn.sorting);
        let stream = merge_topn_states(
            vec![topn],
            FinishSortParams {
                schema,
                sort_exprs: &sort_exprs,
                batch_size: 256,
                drivers: 1,
                fetch: Some(fetch),
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(spill),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut out = Vec::new();
        while let Some(b) = stream.next_batch().unwrap() {
            for r in 0..b.num_rows {
                match b.column(0).get_scalar(r) {
                    ScalarValue::Int64(v) => out.push(v),
                    other => panic!("unexpected scalar: {other:?}"),
                }
            }
        }
        assert_eq!(out, (0..fetch as i64).collect::<Vec<_>>());
        assert!(pool.peak_bytes() <= limit);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn compiled_case_admits_fixed_width_intermediate_before_selection() {
        use goose_ir::Expr;
        use goose_ir::col;
        use goose_ir::lit;

        let n = 1_000_000;
        let keep = Vector::Flat(FlatVector::Boolean {
            values: goose_vector::Bitmap::from_bools(
                &(0..n).map(|i| i % 2 == 0).collect::<Vec<_>>(),
            ),
            nulls: None,
            len: n,
        });
        let x = Vector::Flat(FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_fn(n, |i| i as i64),
            nulls: None,
        });
        let case = Expr::Case {
            operand: None,
            when_then: vec![(col("keep"), col("x"))],
            else_expr: Some(Box::new(lit(0_i64))),
            data_type: DataType::Int64,
        };
        let expr = Expr::IsNotNull(Box::new(case));
        let err = eval_in_pool(&expr, vec![("keep", keep), ("x", x)], 1 << 20).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    }

    #[test]
    fn case_admits_decoded_variants_and_releases_predicate_gathers() {
        use goose_ir::Expr;
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let array = |c: &str| {
            Vector::new_constant(
                ScalarValue::Variant(
                    goose_ir::variant::parse_json(&format!(r#"["{}"]"#, c.repeat(128 << 10)))
                        .unwrap(),
                ),
                8192,
            )
        };
        let keep = Vector::from_scalars(
            &DataType::Boolean,
            &(0..8192)
                .map(|i| ScalarValue::Boolean(i % 2 == 0))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        for fallback in [
            col("b"),
            Expr::Literal(ScalarValue::Variant(
                goose_ir::variant::parse_json("[]").unwrap(),
            )),
        ] {
            let case = Expr::Case {
                operand: None,
                when_then: vec![(col("keep"), col("a"))],
                else_expr: Some(Box::new(fallback)),
                data_type: DataType::Variant,
            };
            let err = eval_in_pool(
                &scalar_fn(ScalarFunc::ArrayLength, vec![case]),
                vec![("keep", keep.clone()), ("a", array("a")), ("b", array("b"))],
                8 << 20,
            )
            .unwrap_err();
            assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        }

        let case = Expr::Case {
            operand: None,
            when_then: vec![(col("k").eq(lit(0_i64)), lit(1_i64)); 41],
            else_expr: Some(Box::new(lit(2_i64))),
            data_type: DataType::Int64,
        };
        let values = (0..4096).map(ScalarValue::Int64).collect::<Vec<_>>();
        let input = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        let out = eval_in_pool(&case, vec![("k", input)], 1 << 20).unwrap();
        assert_eq!(out.get_scalar(4095), ScalarValue::Int64(2));
    }

    #[test]
    fn recovery_parses_a_gathered_json_broadcast_once() {
        use goose_ir::BinaryOp;
        use goose_ir::Expr;
        use goose_ir::ScalarFunc;
        use goose_ir::binary;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let json = Vector::new_constant(
            ScalarValue::Utf8(format!(r#"["{}"]"#, "x".repeat(65536))),
            2048,
        );
        let mut values = vec![ScalarValue::Int64(1); 2048];
        values[0] = ScalarValue::Int64(0);
        let d = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        let parsed = scalar_fn(ScalarFunc::ParseJson, vec![col("s")]);
        let len = scalar_fn(ScalarFunc::ArrayLength, vec![parsed]);
        let expr = Expr::Try(Box::new(binary(
            len,
            BinaryOp::Add,
            binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
        )));
        let out = eval_in_pool(&expr, vec![("s", json), ("d", d)], 8 << 20).unwrap();
        assert!(out.is_null(0));
        assert_eq!(out.get_scalar(2047), ScalarValue::Int64(2));
    }

    #[test]
    fn try_replace_checks_overflow_before_admitting_scratch() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let replacement = scalar_fn(ScalarFunc::Repeat, vec![lit("a"), lit(2048_i64)]);
        let expr = goose_ir::Expr::Try(Box::new(scalar_fn(
            ScalarFunc::Replace,
            vec![col("s"), lit("x"), replacement],
        )));
        let eval = |n| {
            let input = Vector::new_constant(ScalarValue::Utf8("x".repeat(n)), 1);
            eval_in_pool(&expr, vec![("s", input)], 5 << 20)
        };
        assert!(eval(9000).unwrap().is_null(0));
        assert_eq!(eval(3072).unwrap_err().code, ErrorCode::MemoryLimitExceeded);
    }

    #[test]
    fn to_json_admits_decimal_expansion_before_formatting() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::scalar_fn;

        let array = format!("[{}]", vec!["1e-300"; 1024].join(","));
        let value = ScalarValue::Variant(goose_ir::variant::parse_json(&array).unwrap());
        let json = scalar_fn(ScalarFunc::ToJson, vec![col("v")]);
        let length = scalar_fn(ScalarFunc::Length, vec![json]);
        for input in [
            Vector::new_constant(value.clone(), 1),
            Vector::from_scalars(&DataType::Variant, &[value]).unwrap(),
        ] {
            assert_eq!(
                eval_in_pool(&length, vec![("v", input)], 256 << 10)
                    .unwrap_err()
                    .code,
                ErrorCode::MemoryLimitExceeded
            );
        }
    }

    #[test]
    fn regex_replacement_and_validation_respect_tight_budgets() {
        use goose_ir::Expr;
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let replace = scalar_fn(
            ScalarFunc::RegexpReplace,
            vec![col("s"), lit("x"), lit("xx"), lit("g")],
        );
        let s = Vector::new_constant(ScalarValue::Utf8("x".repeat(4 << 20)), 1);
        assert_eq!(
            eval_in_pool(&replace, vec![("s", s)], 5 << 20)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        let overflow = Expr::Try(Box::new(scalar_fn(
            ScalarFunc::RegexpReplace,
            vec![col("s"), lit("x"), lit("a".repeat(2048)), lit("g")],
        )));
        let s = Vector::new_constant(ScalarValue::Utf8("x".repeat(9000)), 1);
        assert!(
            eval_in_pool(&overflow, vec![("s", s)], 5 << 20)
                .unwrap()
                .is_null(0)
        );
        let expr = Expr::Try(Box::new(scalar_fn(
            ScalarFunc::RegexpMatches,
            vec![col("s"), col("p")],
        )));
        let p =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".repeat(4097))]).unwrap();
        let s = Vector::new_constant(ScalarValue::Utf8("a".into()), 1);
        assert!(
            eval_in_pool(&expr, vec![("s", s), ("p", p)], 1 << 20)
                .unwrap()
                .is_null(0)
        );
    }

    #[test]
    fn json_paths_binary_formatting_and_result_copies_are_admitted() {
        use goose_ir::ScalarFunc;
        use goose_ir::VariantValue;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let path = Vector::from_scalars(
            &DataType::Utf8,
            &[ScalarValue::Utf8("$".to_owned() + &".a".repeat(500000))],
        )
        .unwrap();
        let scalar = scalar_fn(ScalarFunc::JsonExtractScalar, vec![col("v"), col("p")]);
        let json = Vector::new_constant(ScalarValue::Utf8("0".into()), 1);
        assert_eq!(
            eval_in_pool(&scalar, vec![("v", json), ("p", path)], 2 << 20)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        for (func, value) in [
            (
                ScalarFunc::JsonExtractScalar,
                VariantValue::binary(&vec![0; 1 << 20]).unwrap(),
            ),
            (
                ScalarFunc::JsonExtract,
                VariantValue::string(&"x".repeat(2 << 20)).unwrap(),
            ),
        ] {
            let input = Vector::new_constant(ScalarValue::Variant(value), 1);
            let extract = scalar_fn(func, vec![col("v"), lit("$")]);
            assert_eq!(
                eval_in_pool(&extract, vec![("v", input)], 1 << 20)
                    .unwrap_err()
                    .code,
                ErrorCode::MemoryLimitExceeded
            );
        }
    }

    #[test]
    fn variant_display_measures_decimal_expansion_and_quoted_paths() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let array = format!("[{}]", vec!["1e-300"; 1024].join(","));
        let value = ScalarValue::Variant(goose_ir::variant::parse_json(&array).unwrap());
        let display = scalar_fn(ScalarFunc::JsonExtractString, vec![col("v"), lit("$")]);
        for input in [
            Vector::new_constant(value.clone(), 1),
            Vector::from_scalars(&DataType::Variant, &[value]).unwrap(),
        ] {
            assert_eq!(
                eval_in_pool(&display, vec![("v", input)], 256 << 10)
                    .unwrap_err()
                    .code,
                ErrorCode::MemoryLimitExceeded
            );
        }

        let dots = ".".repeat(65536);
        let obj = goose_ir::variant::parse_json(&format!(r#"{{"{dots}":7}}"#)).unwrap();
        let extract = scalar_fn(ScalarFunc::JsonExtractScalar, vec![col("v"), col("p")]);
        for quote in ['\'', '"'] {
            let path = ScalarValue::Utf8(format!("$[{quote}{dots}{quote}]"));
            let columns = vec![
                (
                    "v",
                    Vector::new_constant(ScalarValue::Variant(obj.clone()), 1),
                ),
                ("p", Vector::from_scalars(&DataType::Utf8, &[path]).unwrap()),
            ];
            assert_eq!(
                eval_in_pool(&extract, columns, 256 << 10)
                    .unwrap()
                    .get_scalar(0),
                ScalarValue::Utf8("7".into())
            );
        }
    }

    #[test]
    fn dynamic_extract_evicts_idle_patterns_for_output() {
        let expr = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::RegexpExtract,
            vec![goose_ir::col("s"), goose_ir::col("p")],
        );
        let strings = |a: &str, b: &str| {
            Vector::from_scalars(
                &DataType::Utf8,
                &[ScalarValue::Utf8(a.into()), ScalarValue::Utf8(b.into())],
            )
            .unwrap()
        };
        let large = "b".repeat(2 << 20);
        let columns = vec![("s", strings("a", &large)), ("p", strings("a+", "b+"))];
        let result = eval_in_pool(&expr, columns, 9 << 20).unwrap();
        assert_eq!(result.get_scalar(0), ScalarValue::Utf8("a".into()));
        assert_eq!(result.get_scalar(1), ScalarValue::Utf8(large));
    }

    #[test]
    fn dynamic_patterns_are_admitted_and_evicted() {
        let expr = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::RegexpMatches,
            vec![goose_ir::col("s"), goose_ir::col("p")],
        );
        let columns = || {
            vec![
                ("s", Vector::new_constant(ScalarValue::Utf8("a".into()), 3)),
                (
                    "p",
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &[1000, 2000, 3000].map(|n| ScalarValue::Utf8(format!("[ab]{{{n}}}"))),
                    )
                    .unwrap(),
                ),
            ]
        };
        assert_eq!(
            eval_in_pool(&expr, columns(), 1 << 20).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        let result = eval_in_pool(&expr, columns(), 5 << 20).unwrap();
        assert_eq!(result.get_scalar(2), ScalarValue::Boolean(false));
    }

    #[test]
    fn variant_admission_tracks_parser_and_selected_output() {
        use goose_ir::ScalarFunc::*;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let flat = |s| Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(s)]).unwrap();
        let json = flat(format!("[{}0]", "0,".repeat(500000)));
        let extract = scalar_fn(JsonExtractScalar, vec![col("s"), lit("$[0]")]);
        assert_eq!(
            eval_in_pool(&extract, vec![("s", json)], 2 << 20)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );

        let payload = "x".repeat(4 << 20);
        for (text, expr) in [
            (
                format!(r#"{{"k":"{payload}"}}"#),
                scalar_fn(ObjectKeys, vec![col("v")]),
            ),
            (
                format!(r#"["{payload}"]"#),
                scalar_fn(ArraySlice, vec![col("v"), lit(2_i64), lit(1_i64)]),
            ),
        ] {
            let v = ScalarValue::Variant(goose_ir::variant::parse_json(&text).unwrap());
            let flat = Vector::from_scalars(&DataType::Variant, std::slice::from_ref(&v)).unwrap();
            for input in [flat, Vector::new_constant(v, 1)] {
                let output = eval_in_pool(&expr, vec![("v", input)], 1 << 20).unwrap();
                assert!(output.variant_at(0).unwrap().as_array().unwrap().len() <= 1);
            }
        }
        let split = goose_ir::Expr::Try(Box::new(scalar_fn(StringSplit, vec![col("s"), lit("")])));
        let input = flat("x".repeat(1_400_000));
        assert!(
            eval_in_pool(&split, vec![("s", input)], 128 << 20)
                .unwrap()
                .is_null(0)
        );
    }

    #[test]
    fn try_recovery_borrows_unused_constant_payloads() {
        use goose_ir::BinaryOp;
        use goose_ir::Expr;
        use goose_ir::col;
        use goose_ir::lit;

        let expr = Expr::Try(Box::new(Expr::Case {
            operand: None,
            when_then: vec![(
                col("keep"),
                goose_ir::scalar_fn(goose_ir::ScalarFunc::Length, vec![col("s")]),
            )],
            else_expr: Some(Box::new(goose_ir::binary(
                lit(1_i64),
                BinaryOp::IntDiv,
                col("d"),
            ))),
            data_type: DataType::Int64,
        }));
        let schema = Arc::new(Schema::new(vec![
            Field::new("keep", DataType::Boolean, false),
            Field::new("s", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
        ]));
        let source = Arc::new(Vector::new_constant(
            ScalarValue::Utf8("x".repeat(8 << 20)),
            4,
        ));
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Arc::new(Vector::new_constant(ScalarValue::Boolean(false), 4)),
                source.clone(),
                Arc::new(
                    Vector::from_scalars(&DataType::Int64, &[1, 0, 1, 1].map(ScalarValue::Int64))
                        .unwrap(),
                ),
            ],
        )
        .unwrap();
        let program = crate::expr_compile::ExprCompiler::compile_one(&expr, &schema, None).unwrap();
        let pool = MemoryPool::new(1 << 20);
        let _scope = pool.enter_eval_memory_scope();
        let subset = batch.gather_selected(&[1], &[1, 3]).unwrap();
        let Vector::Dictionary(d) = subset.column(0).as_ref() else {
            panic!("expected shared constant")
        };
        assert!(Arc::ptr_eq(&source, &d.values));
        for out in [
            crate::expr_eval::eval_expr(&expr, &batch),
            program.try_eval_one_trusted(&batch, None).unwrap(),
        ] {
            let out = out.unwrap();
            assert!(out.is_null(1));
            assert_eq!(out.get_scalar(3), ScalarValue::Int64(1));
        }
    }

    #[test]
    fn shared_inputs_retain_only_allocations_still_in_use() {
        use goose_ir::ScalarFunc::*;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let text =
            || Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".into())]).unwrap();
        let repeat = scalar_fn(Repeat, vec![col("s"), lit(1_048_576_i64)]);
        let concat = scalar_fn(
            Concat,
            vec![
                scalar_fn(NullIf, vec![repeat.clone(), lit("")]),
                scalar_fn(Left, vec![repeat.clone(), lit(0_i64)]),
            ],
        );
        // REPEAT fits, but its aliased result, CONCAT scratch and output must coexist.
        let err = eval_in_pool(&concat, vec![("s", text())], 5 << 19).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);

        let dict = Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::new(text()),
            indices: goose_vector::AlignedBuffer::new_filled(0, 32),
            nulls: None,
        });
        let reverse = scalar_fn(Reverse, vec![scalar_fn(Upper, vec![repeat])]);
        eval_in_pool(&reverse, vec![("s", dict)], 7 << 19).unwrap();

        let constant = Vector::new_constant(ScalarValue::Utf8("x".repeat(1 << 20)), 1);
        let upper = scalar_fn(Upper, vec![scalar_fn(Lower, vec![col("s")])]);
        let err = eval_in_pool(&upper, vec![("s", constant)], 3 << 19).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    }

    #[test]
    fn mixed_concat_borrows_repeated_binary_constants() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::scalar_fn;

        let flat =
            |n| Vector::from_scalars(&DataType::Int64, &vec![ScalarValue::Int64(1); n]).unwrap();
        let dict = Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::new(flat(1)),
            indices: goose_vector::AlignedBuffer::new_filled(0, 4),
            nulls: None,
        });
        let mut args = vec![col("id")];
        args.extend(std::iter::repeat_n(col("b"), 64));
        let expr = scalar_fn(ScalarFunc::Concat, args);
        for id in [
            flat(4),
            Vector::new_constant(ScalarValue::Int64(1), 4),
            dict,
        ] {
            let binary = Vector::new_constant(ScalarValue::Binary(vec![1; 8 << 20]), 4);
            let err = eval_in_pool(&expr, vec![("id", id), ("b", binary)], 1 << 20).unwrap_err();
            assert!(matches!(
                err.code,
                ErrorCode::Overflow | ErrorCode::MemoryLimitExceeded
            ));
        }
    }

    #[test]
    fn try_concat_checks_overflow_before_scratch_admission() {
        let s = Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("x".repeat(16 << 20))])
            .unwrap();
        let concat = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::Concat,
            vec![goose_ir::col("s"), goose_ir::lit("!")],
        );
        let result = eval_in_pool(
            &goose_ir::Expr::Try(Box::new(concat)),
            vec![("s", s)],
            8 << 20,
        )
        .unwrap();
        assert!(result.is_null(0));
    }

    #[test]
    fn dag_charges_only_referenced_allocation_tables() {
        let fragmented = Vector::Flat(FlatVector::Utf8 {
            views: goose_vector::AlignedBuffer::new_filled(goose_vector::StringView::default(), 1),
            buffers: Arc::new(
                (0..65536)
                    .map(|_| goose_vector::StringBuffer::from(vec![0; 16]))
                    .collect(),
            ),
            nulls: None,
        });
        let case = goose_ir::Expr::Case {
            operand: None,
            when_then: vec![(goose_ir::col("keep"), goose_ir::col("s"))],
            else_expr: Some(Box::new(goose_ir::col("t"))),
            data_type: DataType::Utf8,
        };
        let keep = Vector::from_scalars(
            &DataType::Boolean,
            &[ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
        )
        .unwrap();
        let strings = fragmented.take_shared(&[0, 0]);
        let parts = [
            Arc::new(fragmented.clone()),
            Arc::new(Vector::new_constant(ScalarValue::Utf8("v".into()), 1)),
        ];
        assert!(crate::operators::window::concat_workspace_bytes(&parts) > 1 << 20);
        let err = eval_in_pool(
            &case,
            vec![
                ("keep", keep),
                ("s", strings),
                ("t", Vector::new_constant(ScalarValue::Utf8("v".into()), 2)),
            ],
            1 << 20,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        let columns = || {
            vec![
                ("s", fragmented.clone()),
                ("id", Vector::new_constant(ScalarValue::Int64(1), 1)),
            ]
        };
        // Bare leaf column references skip `LiveAllocations` altogether (zero scratch).
        eval_in_pool(&goose_ir::col("s"), columns(), 1 << 20).unwrap();
        // Non-leaf blocks only charge allocation tracking for referenced slots.
        eval_in_pool(
            &goose_ir::col("id").eq(goose_ir::lit(1i64)),
            columns(),
            1 << 20,
        )
        .unwrap();
        let err = eval_in_pool(
            &goose_ir::col("s").eq(goose_ir::lit("")),
            columns(),
            1 << 20,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    }

    #[test]
    fn concat_borrows_masked_broadcasts_and_preflights_flat_rows() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::scalar_fn;

        let mask = goose_vector::Bitmap::from_bools(&[true, false]);
        let masked = Vector::new_constant(ScalarValue::Utf8("x".repeat(8 << 20)), 2)
            .with_active_rows(Some(&mask))
            .unwrap();
        let concat = scalar_fn(ScalarFunc::Concat, vec![col("s"); 64]);
        let err = eval_in_pool(&concat, vec![("s", masked)], 1 << 20).unwrap_err();
        assert_eq!(err.code, ErrorCode::Overflow);
        let flat = |s| Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(s)]).unwrap();
        for func in [ScalarFunc::Concat, ScalarFunc::ConcatWs] {
            let mut args = vec![col("a"), col("b"), col("c")];
            if func == ScalarFunc::ConcatWs {
                args.insert(0, col("c"));
            }
            let expr = goose_ir::Expr::Try(Box::new(scalar_fn(func, args)));
            let columns = vec![
                ("a", flat("x".repeat(16 << 20))),
                ("b", flat("!".into())),
                ("c", flat(String::new())),
            ];
            assert!(eval_in_pool(&expr, columns, 8 << 20).unwrap().is_null(0));
        }
    }

    #[test]
    fn variant_builders_admit_rows_before_parsing_or_expansion() {
        use goose_ir::ScalarFunc;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let series = scalar_fn(
            ScalarFunc::GenerateSeries,
            vec![col("n"), lit(1_000_000_i64)],
        );
        let one = Vector::new_constant(ScalarValue::Int64(1), 1);
        assert_eq!(
            eval_in_pool(&series, vec![("n", one)], 1 << 20)
                .unwrap_err()
                .code,
            ErrorCode::MemoryLimitExceeded
        );
        for end in ["1]", "?"] {
            let s = ScalarValue::Utf8(format!("[{}{end}", "1,".repeat(100_000)));
            let flat = Vector::from_scalars(&DataType::Utf8, std::slice::from_ref(&s)).unwrap();
            for input in [flat, Vector::new_constant(s, 1)] {
                let parse = scalar_fn(ScalarFunc::TryParseJson, vec![col("s")]);
                let err = eval_in_pool(&parse, vec![("s", input)], 1 << 20).unwrap_err();
                assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
            }
        }
    }

    #[test]
    fn flattened_keys_release_temporary_broadcasts() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let source = Arc::new(Vector::new_constant(
            ScalarValue::Utf8("a".repeat(1 << 20)),
            2,
        ));
        let batch = RowVector::new(schema, vec![source.clone()]).unwrap();
        let key = goose_ir::scalar_fn(goose_ir::ScalarFunc::Upper, vec![goose_ir::col("s")]);
        let programs = SortPrograms::new(Arc::new(vec![SortExpr::new(key, true, false)]));
        let mut memory = MemoryReservation::new(Some(MemoryPool::new(3 << 20)), "sort");
        let keys = programs
            .flat(&batch, 1, &mut memory, 0, input_allocations(&batch))
            .unwrap();
        assert!(memory.bytes() < 2 << 20);
        assert_eq!(keys[0].len(), 2);
        let (slice, _charge) = spill_slice(&batch, 1, 1, memory.pool()).unwrap();
        let Vector::Dictionary(dict) = slice.column(0).as_ref() else {
            panic!("expected shared broadcast")
        };
        assert!(Arc::ptr_eq(&dict.values, &source));
    }

    #[test]
    fn try_recovery_admits_decoded_variant_rows() {
        let values = [
            ScalarValue::Utf8("{".into()),
            ScalarValue::Utf8(format!("\"{}\"", "x".repeat(256 << 10))),
        ];
        let parse = goose_ir::scalar_fn(goose_ir::ScalarFunc::ParseJson, vec![goose_ir::col("s")]);
        let expr = goose_ir::Expr::Try(Box::new(parse));
        for malformed in [0, 8191] {
            let dict = Vector::Dictionary(goose_vector::DictionaryVector {
                values: Arc::new(Vector::from_scalars(&DataType::Utf8, &values).unwrap()),
                indices: goose_vector::AlignedBuffer::from_fn(8192, |i| u32::from(i != malformed)),
                nulls: None,
            });
            let err = eval_in_pool(&expr, vec![("s", dict)], 8 << 20).unwrap_err();
            assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        }

        // Rebuilding the final arena needs admission while the recovered rows are live.
        let value = goose_ir::variant::parse_json("42").unwrap();
        let bytes = 2 * size_of::<goose_vector::VariantSlice>() + value.as_bytes().len() + 1;
        let rows = [
            ScalarValue::Variant(value),
            ScalarValue::Null(DataType::Variant),
        ];
        let pool = MemoryPool::new(bytes);
        let scope = pool.enter_eval_memory_scope();
        let out = Vector::from_scalars(&DataType::Variant, &rows).unwrap();
        assert_eq!(pool.reserved_bytes(), bytes);
        assert_eq!(out.get_scalar(0), rows[0]);
        assert!(out.is_null(1));
        assert!(Vector::from_scalars(&DataType::Variant, &rows).is_err());
        drop(scope);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn flattening_uses_prepaid_space_and_charges_masked_constant_payload_once() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let mask = goose_vector::Bitmap::from_bools(&[true, false]);
        let value = Vector::new_constant(ScalarValue::Utf8("x".repeat(1 << 20)), 2)
            .with_active_rows(Some(&mask))
            .unwrap();
        let required = (1 << 20) + descriptor_bytes(&DataType::Utf8, 2) + 1;
        assert_eq!(
            crate::operators::window::flatten_workspace_bytes(&value),
            required
        );
        let batch = RowVector::new(schema, vec![Arc::new(value)]).unwrap();
        let flatten = |limit: usize| {
            let key = goose_ir::col("s");
            let cache = crate::expr_compile::ExprCompiler::compile_one(&key, &batch.schema, None)
                .unwrap()
                .approx_memory_bytes();
            let programs = SortPrograms::new(Arc::new(vec![SortExpr::new(key, true, false)]));
            let pool = MemoryPool::new(limit + cache);
            let mut reservation = MemoryReservation::new(Some(pool), "sort");
            reservation.try_grow(8 * batch.num_rows).unwrap();
            programs.flat(&batch, 1, &mut reservation, 0, input_allocations(&batch))
        };
        assert_eq!(
            flatten(required - 1).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        let keys = flatten(required).unwrap();
        assert!(!keys[0].is_null(0));
        assert!(keys[0].is_null(1));
    }

    #[test]
    fn borrowed_key_releases_prepaid_space_for_later_computation() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let strings = Vector::from_scalars(
            &DataType::Utf8,
            &vec![ScalarValue::Utf8("abc".into()); 10_000],
        )
        .unwrap();
        let batch = RowVector::new(schema, vec![Arc::new(strings)]).unwrap();
        let key = goose_ir::col("s");
        let upper = goose_ir::scalar_fn(goose_ir::ScalarFunc::Upper, vec![key.clone()]);
        let programs = SortPrograms::new(Arc::new(vec![
            SortExpr::new(key, true, false),
            SortExpr::new(upper, true, false),
        ]));
        let mut reservation = MemoryReservation::new(Some(MemoryPool::new(200_000)), "sort");
        reservation.try_grow(160_000).unwrap();
        let keys = programs
            .flat(&batch, 1, &mut reservation, 0, input_allocations(&batch))
            .unwrap();
        assert_eq!(keys[1].get_scalar(9999), ScalarValue::Utf8("ABC".into()));
    }

    #[test]
    fn live_eval_memory_round10_regressions() {
        use goose_ir::BinaryOp;
        use goose_ir::ErrorCode;
        use goose_ir::ScalarFunc;
        use goose_ir::binary;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        // 1) Shared backing buffers (NULLIF returning a new Arc sharing REPEAT's buffers) keep
        //    their reservation alive until REVERSE finishes.
        let nullif_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let nullif_batch = RowVector::new(
            nullif_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("abcd".to_owned()),
                        ScalarValue::Utf8("efgh".to_owned()),
                    ],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let rev_nullif = scalar_fn(
            ScalarFunc::Reverse,
            vec![scalar_fn(
                ScalarFunc::NullIf,
                vec![
                    scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(32_768_i64)]),
                    lit(""),
                ],
            )],
        );
        let nullif_prog =
            crate::expr_compile::ExprCompiler::compile_one(&rev_nullif, &nullif_schema, None)
                .unwrap();
        // REPEAT produces 2 * 128 KiB = 256 KiB; REVERSE needs another 256 KiB concurrently
        // (+ 128 KiB scratch = 640 KiB total), so a 512 KiB pool MUST fail with OOM.
        let tight_pool = MemoryPool::new(512 << 10);
        let tight_scope = tight_pool.enter_eval_memory_scope();
        let err = nullif_prog
            .try_eval_one_trusted(&nullif_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        drop(tight_scope);
        assert_eq!(tight_pool.reserved_bytes(), 0);

        // 2) Mixed CONCAT(binary_col, 42) borrows binary directly and enforces output/memory limits
        //    before allocating hex scratch.
        let bin_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Binary, false)]));
        let big_bin_batch = RowVector::new(
            bin_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Binary,
                    &[ScalarValue::Binary(vec![0xab; 10 << 20])],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let bin_concat = scalar_fn(ScalarFunc::Concat, vec![col("b"), lit(42_i64)]);
        let bin_prog =
            crate::expr_compile::ExprCompiler::compile_one(&bin_concat, &bin_schema, None).unwrap();
        let bin_pool = MemoryPool::new(1 << 20);
        let bin_scope = bin_pool.enter_eval_memory_scope();
        let bin_err = bin_prog
            .try_eval_one_trusted(&big_bin_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(bin_err.code, ErrorCode::Overflow);
        assert!(bin_pool.peak_bytes() <= 1 << 20);
        drop(bin_scope);
        assert_eq!(bin_pool.reserved_bytes(), 0);

        let med_bin_batch = RowVector::new(
            bin_schema,
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Binary,
                    &[ScalarValue::Binary(vec![0xab; 1 << 20])],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let med_pool = MemoryPool::new(512 << 10);
        let med_scope = med_pool.enter_eval_memory_scope();
        let med_err = bin_prog
            .try_eval_one_trusted(&med_bin_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(med_err.code, ErrorCode::MemoryLimitExceeded);
        drop(med_scope);
        assert_eq!(med_pool.reserved_bytes(), 0);

        // 3) TRY recovery reserves rows + ScalarValue workspace before allocating on 262,144 rows.
        let try_div_schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Int64, false)]));
        let mut div_vals = vec![ScalarValue::Int64(1); 262_144];
        div_vals[100_000] = ScalarValue::Int64(0);
        let try_div_batch = RowVector::new(
            try_div_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &div_vals).unwrap(),
            )],
        )
        .unwrap();
        let try_div_expr =
            goose_ir::Expr::Try(Box::new(binary(lit(1_i64), BinaryOp::IntDiv, col("d"))));
        let try_div_prog =
            crate::expr_compile::ExprCompiler::compile_one(&try_div_expr, &try_div_schema, None)
                .unwrap();
        let try_div_pool = MemoryPool::new(1 << 20);
        let try_div_scope = try_div_pool.enter_eval_memory_scope();
        let try_div_err = try_div_prog
            .try_eval_one_trusted(&try_div_batch, None)
            .unwrap()
            .unwrap_err();
        assert_eq!(try_div_err.code, ErrorCode::MemoryLimitExceeded);
        drop(try_div_scope);
        assert_eq!(try_div_pool.reserved_bytes(), 0);

        // 4) HEX and UPPER meter scratch before growth.
        let scratch_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let scratch_batch = RowVector::new(
            scratch_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".repeat(1 << 20))])
                    .unwrap(),
            )],
        )
        .unwrap();
        for func in [ScalarFunc::Hex, ScalarFunc::Upper] {
            let expr = scalar_fn(func, vec![col("s")]);
            let prog = crate::expr_compile::ExprCompiler::compile_one(&expr, &scratch_schema, None)
                .unwrap();
            let p = MemoryPool::new(512 << 10);
            let sc = p.enter_eval_memory_scope();
            let e = prog
                .try_eval_one_trusted(&scratch_batch, None)
                .unwrap()
                .unwrap_err();
            assert_eq!(e.code, ErrorCode::MemoryLimitExceeded);
            drop(sc);
            assert_eq!(p.reserved_bytes(), 0);
        }

        // 5) TRY_CAST counts as 0 extra fallible ops so `LENGTH(TRY_CAST(REPEAT(s, 1024) AS
        //    BINARY))` adaptively slices 4,096 4-byte rows (16 MiB raw) cleanly inside a 2 MiB
        //    pool.
        let tc_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let tc_vals: Vec<_> = (0..4096_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:04}")))
            .collect();
        let tc_batch = RowVector::new(
            tc_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &tc_vals).unwrap(),
            )],
        )
        .unwrap();
        let tc_expr = scalar_fn(
            ScalarFunc::Length,
            vec![goose_ir::Expr::TryCast {
                expr: Box::new(scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)])),
                data_type: DataType::Binary,
            }],
        );
        assert_eq!(count_fallible_ops(&tc_expr, &tc_schema), 1);
        let tc_pool = MemoryPool::new(2 << 20);
        let mut tc_topn = LocalTopNState::new_with_pool(
            1,
            SortPrograms::new(Arc::new(vec![SortExpr::new(tc_expr, true, false)])),
            Some(tc_pool.clone()),
        );
        tc_topn.ingest(&tc_batch).unwrap();
        assert!(tc_pool.peak_bytes() <= 2 << 20);
        drop(tc_topn);
        assert_eq!(tc_pool.reserved_bytes(), 0);

        // 6) Sort flattening reserves inline constant descriptor bytes BEFORE flattening.
        let const_sort_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let const_sort_batch = RowVector::new(
            const_sort_schema.clone(),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Utf8("ab".to_owned()),
                262_144,
            ))],
        )
        .unwrap();
        let const_progs = SortPrograms::new(Arc::new(vec![SortExpr::new(col("s"), true, false)]));
        let const_pool = MemoryPool::new(1 << 20);
        let mut const_res = MemoryReservation::new(Some(const_pool.clone()), "sort flatten");
        let const_seen = input_allocations(&const_sort_batch);
        let mut eval_keys = 0;
        let const_err = const_progs
            .flat_tracking(
                &const_sort_batch,
                1,
                &mut const_res,
                0,
                const_seen,
                &mut eval_keys,
            )
            .unwrap_err();
        assert_eq!(const_err.code, ErrorCode::MemoryLimitExceeded);
        assert!(const_pool.reserved_bytes() > 0);
        drop(const_res);
        drop(const_progs);
        assert_eq!(const_pool.reserved_bytes(), 0);

        // 7) spill_ordered_batches stops between batch writes when cancelled mid-spill.
        let mid_cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mid_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let mid_dir = tempfile::tempdir().unwrap();
        let mid_rt: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(mid_dir.path()));
        let mut mid_sort = LocalSortState::with_programs(
            mid_schema.clone(),
            SortPrograms::new(Arc::new(vec![SortExpr::new(col("x"), true, false)])),
            16,
            Some(MemoryPool::new(1 << 20)),
            Some(mid_rt),
            OperatorMetrics::new_arc(),
        );
        let flag_ref = mid_cancel.clone();
        let mut produced = 0usize;
        let batches_iter = (0..4_i64).map(move |i| {
            produced += 1;
            if produced == 2 {
                flag_ref.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            RowVector::new(
                mid_schema.clone(),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(i)]).unwrap(),
                )],
            )
            .map_err(ExecError::from_vector)
        });
        let mid_err = mid_sort
            .spill_ordered_batches(batches_iter, Some(mid_cancel.as_ref()), None)
            .unwrap_err();
        assert_eq!(mid_err.code, ErrorCode::Cancelled);

        // 8) Direct FuncRegistry::eval_scalar CONCAT_WS(',', 7) agrees for flat and constant Int64.
        let reg = goose_function::FuncRegistry::get();
        let flat_sep =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(",".into())]).unwrap();
        let flat_num = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap();
        let const_sep = Vector::new_constant(ScalarValue::Utf8(",".into()), 1);
        let const_num = Vector::new_constant(ScalarValue::Int64(7), 1);
        let flat_ws = reg
            .eval_scalar(
                ScalarFunc::ConcatWs,
                &[&flat_sep, &flat_num],
                None,
                &DataType::Utf8,
                1,
            )
            .unwrap();
        let const_ws = reg
            .eval_scalar(
                ScalarFunc::ConcatWs,
                &[&const_sep, &const_num],
                None,
                &DataType::Utf8,
                1,
            )
            .unwrap();
        assert_eq!(flat_ws.get_scalar(0), ScalarValue::Utf8("7".into()));
        assert_eq!(const_ws.get_scalar(0), ScalarValue::Utf8("7".into()));
    }
}
