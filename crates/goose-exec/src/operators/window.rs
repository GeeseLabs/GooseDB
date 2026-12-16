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

mod frames;
mod keys;
mod rank_cutoffs;
mod spill;
mod unordered;

use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFrameBound as Bound;
use goose_ir::WindowFrameUnits;
use goose_ir::WindowFunc;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
pub(crate) use spill::execute_stream_filtered;

use super::ordering::comparator;
use super::ordering::concat_batches;
use crate::config::ExecutionConfig;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::estimate_batches_bytes;
use crate::operators::exchange::CompiledKeys;
use crate::operators::exchange::PreparedFilter;
use crate::operators::exchange::PreparedValue;
use crate::operators::filter::FilterOp;
use crate::operators::hash_agg::AggSlot;
use crate::operators::hash_agg::AggSpec;
use crate::pool::MorselThreadPool;

struct PreparedWindow<'a> {
    expr: &'a WindowExpr,
    aggregate: Option<AggSpec>,
    values: Option<FlatVector>,
    offsets: Option<FlatVector>,
    selected: Option<SelectivityVector>,
}

// Bounded windows can leave the wide payload in its source batches. Gather
// survivors by source and restore their shard-local order before appending results.
struct DeferredInput<'a> {
    batches: &'a [RowVector],
    ends: Vec<usize>,
    selections: Vec<Option<Vec<u32>>>,
    schema: Arc<Schema>,
}

impl DeferredInput<'_> {
    fn gather(&self, rows: &[u32]) -> exn::Result<RowVector, ExecError> {
        let mut order: Vec<usize> = (0..rows.len()).collect();
        order.sort_unstable_by_key(|&i| rows[i]);
        let mut inverse = vec![0u32; rows.len()];
        let mut pieces = Vec::new();
        let mut pos = 0;
        while pos < rows.len() {
            let index = self
                .ends
                .partition_point(|&end| end <= rows[order[pos]] as usize);
            let start = if index == 0 { 0 } else { self.ends[index - 1] };
            let count = order[pos..].partition_point(|&i| (rows[i] as usize) < self.ends[index]);
            let take = order[pos..pos + count]
                .iter()
                .enumerate()
                .map(|(j, &i)| {
                    inverse[i] = (pos + j) as u32;
                    let local = rows[i] as usize - start;
                    self.selections[index]
                        .as_ref()
                        .map_or(local as u32, |s| s[local])
                })
                .collect::<Vec<_>>();
            pieces.push(self.batches[index].take(&take));
            pos += count;
        }
        let gathered =
            RowVector::concat(self.schema.clone(), &pieces).map_err(ExecError::from_vector)?;
        Ok(gathered.take(&inverse))
    }
}

#[cfg(test)]
pub(crate) fn execute_batches(
    batches: &[RowVector],
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
) -> exn::Result<Vec<RowVector>, ExecError> {
    execute_batches_with_pool(batches, input, exprs, limit, schema, config, None)
}

#[derive(Default)]
struct WindowKeys(OnceLock<Vec<PreparedValue>>);

impl WindowKeys {
    fn key_expr(expr: &WindowExpr, index: usize) -> &Expr {
        let partitions = expr.partition_by.len();
        if index < partitions {
            &expr.partition_by[index]
        } else {
            &expr.order_by[index - partitions].expr
        }
    }

    fn get(&self, expr: &WindowExpr) -> &[PreparedValue] {
        self.0.get_or_init(|| {
            let count = expr.partition_by.len() + expr.order_by.len();
            (0..count).map(|_| PreparedValue::default()).collect()
        })
    }

    fn eval_value(
        &self,
        expr: &WindowExpr,
        index: usize,
        batch: &RowVector,
    ) -> exn::Result<Arc<Vector>, ExecError> {
        self.get(expr)[index].eval(Self::key_expr(expr, index), batch, batch.selection.as_ref())
    }

    fn eval(
        &self,
        expr: &WindowExpr,
        batch: &RowVector,
    ) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        let count = expr.partition_by.len() + expr.order_by.len();
        (0..count)
            .map(|i| self.eval_value(expr, i, batch))
            .collect()
    }

    fn eval_one(
        &self,
        expr: &WindowExpr,
        index: usize,
        batch: &RowVector,
    ) -> exn::Result<FlatVector, ExecError> {
        Ok(self.eval_value(expr, index, batch)?.to_flat())
    }

    fn evaluate(
        &self,
        first: &WindowExpr,
        parallel: Option<(&MorselThreadPool, usize)>,
        evaluate: impl Fn(usize) -> exn::Result<FlatVector, ExecError> + Sync,
        mut admit: impl FnMut(&FlatVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(Vec<FlatVector>, Vec<FlatVector>), ExecError> {
        let partitions = first.partition_by.len();
        let count = partitions + first.order_by.len();
        if count == 0 {
            return Ok((Vec::new(), Vec::new()));
        }
        let Some((pool, workers)) = parallel else {
            let mut keys = Vec::with_capacity(count);
            for i in 0..count {
                let col = evaluate(i)?;
                admit(&col)?;
                keys.push(col);
            }
            let ordering = keys.split_off(partitions);
            return Ok((keys, ordering));
        };
        // Map preserves input order. Each key also collects its chunks in order,
        // so scheduling cannot change which key or chunk reports an error.
        let mut keys = if count == 1 {
            vec![evaluate(0)?]
        } else {
            pool.map(count, workers, evaluate)
                .into_iter()
                .collect::<exn::Result<Vec<_>, _>>()?
        };
        for col in &keys {
            admit(col)?;
        }
        let ordering = keys.split_off(partitions);
        Ok((keys, ordering))
    }
}

// A local rank prefix may evaluate later partition operations before
// earlier ones have seen rows owned by other batches or drivers.
fn competing_partition_keys(keys: &[Expr], schema: &Schema) -> bool {
    keys.iter()
        .map(|key| super::sort::count_fallible_ops(key, schema))
        .sum::<usize>()
        > 1
}

/// Reduces each driver's output before the window input buffer takes ownership.
#[derive(Clone)]
pub(crate) struct RankPrefix {
    keys: Arc<WindowKeys>,
    exprs: Arc<[WindowExpr]>,
    limit: usize,
    function: WindowFunc,
}

impl RankPrefix {
    pub(crate) fn new(exprs: &[WindowExpr], limit: Option<usize>) -> Option<Self> {
        let limit = limit.filter(|&k| k > 0)?;
        if exprs.is_empty() || !exprs.iter().all(|w| w.func.is_rank()) {
            return None;
        }
        Some(Self {
            limit,
            keys: Default::default(),
            function: WindowExpr::prefix_function(exprs)?,
            exprs: exprs.into(),
        })
    }

    pub(crate) fn driver(&self) -> DriverRankPrefix {
        DriverRankPrefix {
            prefix: self.clone(),
            cutoffs: None,
        }
    }
}

pub(crate) struct DriverRankPrefix {
    prefix: RankPrefix,
    cutoffs: Option<Box<rank_cutoffs::PartitionCutoffs>>,
}

impl DriverRankPrefix {
    pub(crate) fn reduce(
        &mut self,
        batch: RowVector,
        pool: Option<&Arc<MemoryPool>>,
    ) -> exn::Result<RowVector, ExecError> {
        let prefix = &self.prefix;
        if competing_partition_keys(&prefix.exprs[0].partition_by, &batch.schema) {
            return Ok(batch);
        }
        let batch = if prefix.exprs.len() == 1 && prefix.function == WindowFunc::Rank {
            rank_cutoffs::filter_compiled(
                batch,
                &prefix.exprs[0],
                &prefix.keys,
                prefix.limit,
                pool,
                &mut self.cutoffs,
            )?
        } else {
            batch
        };
        // A batch with at most `k` active rows cannot drop any row in any partition.
        if batch.active_rows() <= prefix.limit {
            return Ok(batch);
        }
        let candidates = prefilter_with_keys(
            std::slice::from_ref(&batch),
            (&prefix.exprs[0], &prefix.keys),
            &prefix.exprs,
            prefix.limit,
            prefix.function,
            1,
            pool,
        )?;
        Ok(candidates
            .and_then(|mut batches| batches.pop())
            .unwrap_or(batch))
    }
}

/// A row outside a batch's partition prefix cannot enter the global prefix. Keep
/// only local candidates and let the exact window combine them across batches.
fn streaming_bounded_rank_prefilter(
    batches: &[RowVector],
    first: &WindowExpr,
    exprs: &[WindowExpr],
    k: usize,
    bound_func: WindowFunc,
    workers: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    prefilter_with_keys(
        batches,
        (first, &WindowKeys::default()),
        exprs,
        k,
        bound_func,
        workers,
        memory_pool,
    )
}

fn constant_payload_bytes(vec: &Vector) -> usize {
    let Vector::Constant(c) = vec else {
        return 0;
    };
    match c.value() {
        ScalarValue::Utf8(s) if s.len() > 12 => s.len(),
        ScalarValue::Binary(b) if b.len() > 12 => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

pub(crate) fn peeled_constant_payload_bytes(vec: &Vector) -> usize {
    constant_payload_bytes(vec)
}

pub(crate) fn flatten_workspace_bytes(vec: &Vector) -> usize {
    match vec {
        Vector::Flat(_) => 0,
        Vector::Constant(c) => {
            let desc = super::sort::descriptor_bytes(&c.value().data_type(), c.len);
            let nulls = if c.value().is_null() {
                c.len.div_ceil(8)
            } else {
                0
            };
            desc.saturating_add(nulls)
                .saturating_add(constant_payload_bytes(vec))
        }
        Vector::Dictionary(_) => vec.dictionary_decode_bytes(vec.len().div_ceil(8)),
    }
}

pub(crate) fn concat_workspace_bytes(parts: &[Arc<Vector>]) -> usize {
    if parts.is_empty() {
        return 0;
    }
    let total_len: usize = parts.iter().map(|p| p.len()).sum();
    let ty = parts[0].data_type();
    if let Vector::Constant(first) = parts[0].as_ref()
        && parts
            .iter()
            .all(|p| matches!(p.as_ref(), Vector::Constant(c) if first.same_value(c)))
    {
        return 0;
    }
    if let Vector::Dictionary(first) = parts[0].as_ref()
        && parts.iter().all(|p| matches!(p.as_ref(), Vector::Dictionary(d) if Arc::ptr_eq(&first.values, &d.values)))
    {
        return total_len.saturating_mul(size_of::<u32>()).saturating_add(total_len.div_ceil(8));
    }
    let desc = super::sort::descriptor_bytes(&ty, total_len);
    let any_null = parts.iter().any(|p| p.may_have_nulls());
    let nulls = if any_null { total_len.div_ceil(8) } else { 0 };
    let peak_part_flat = parts
        .iter()
        .map(|p| {
            let flat = flatten_workspace_bytes(p);
            // Byte-view concat retains these copies in the output slabs
            // accounted for below. Only descriptors are temporary.
            if matches!(ty, goose_ir::DataType::Utf8 | goose_ir::DataType::Binary) {
                flat.saturating_sub(peeled_constant_payload_bytes(p))
            } else {
                flat
            }
        })
        .max()
        .unwrap_or(0);
    if ty == goose_ir::DataType::Variant {
        // `VariantVectorBuilder::finish` copies its arena once during finalization.
        let variant_payload = parts
            .iter()
            .fold(0usize, |n, p| n.saturating_add(p.decoded_bytes()));
        return desc
            .saturating_add(nulls)
            .saturating_add(variant_payload.saturating_mul(3))
            .saturating_add(peak_part_flat);
    }
    // Byte-view concatenation remaps every source buffer, even if only
    // one view in the branch is selected. Include mapping, backing Vec
    // growth and the identity table with spare buckets during a rehash.
    let mut remap = 0usize;
    if matches!(ty, goose_ir::DataType::Utf8 | goose_ir::DataType::Binary) {
        let per_buffer = size_of::<u32>()
            + 4 * size_of::<goose_vector::StringBuffer>()
            + 4 * (size_of::<((usize, usize), u32)>() + 1);
        for part in parts {
            let count = match part.as_ref() {
                Vector::Flat(
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. },
                ) => buffers.len(),
                Vector::Dictionary(dict) => match dict.values.as_ref() {
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. } => {
                        buffers.len()
                    }
                    _ => 0,
                },
                Vector::Constant(_) => usize::from(constant_payload_bytes(part.as_ref()) != 0),
                _ => 0,
            };
            remap = remap.saturating_add(count.saturating_mul(per_buffer));
        }
    }
    let const_payload: usize = parts.iter().map(|p| peeled_constant_payload_bytes(p)).sum();
    desc.saturating_add(nulls)
        .saturating_add(remap)
        .saturating_add(const_payload)
        .saturating_add(peak_part_flat)
}

// Keep physical column indices stable without cloning unrelated broadcasts.
pub(super) fn slice_referenced_columns(
    batch: &RowVector,
    start: usize,
    len: usize,
    referenced: &[bool],
    memory: &mut MemoryReservation,
) -> exn::Result<RowVector, ExecError> {
    if len == batch.num_rows {
        return Ok(batch.clone());
    }
    let mut columns = Vec::with_capacity(batch.columns.len());
    for (idx, col) in batch.columns.iter().enumerate() {
        let used = referenced.get(idx).copied().unwrap_or(false);
        columns.push(Arc::new(if used {
            memory.try_grow(constant_payload_bytes(col))?;
            col.slice(start, len)
        } else {
            Vector::new_null(col.data_type(), len)
        }));
    }
    Ok(RowVector {
        schema: batch.schema.clone(),
        columns,
        num_rows: len,
        selection: batch
            .selection
            .as_ref()
            .map(|s| s.slice(start, len))
            .filter(|s| !s.is_all_selected()),
    })
}

fn slice_selectivity(
    sel: &goose_vector::SelectivityVector,
    start: usize,
    len: usize,
) -> goose_vector::SelectivityVector {
    if sel.is_all_selected() {
        return goose_vector::SelectivityVector::all(len);
    }
    let mut bits = goose_vector::MutableBitmap::new_all_unset(len);
    for i in 0..len {
        if sel.is_selected(start + i) {
            bits.set(i);
        }
    }
    goose_vector::SelectivityVector::from_bitmap(bits.freeze())
}

fn prefilter_with_keys(
    batches: &[RowVector],
    (first, programs): (&WindowExpr, &WindowKeys),
    exprs: &[WindowExpr],
    k: usize,
    bound_func: WindowFunc,
    workers: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    if k == 0
        || batches.is_empty()
        || !exprs.iter().all(|w| {
            matches!(
                w.func,
                WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank
            ) && w.partition_by == first.partition_by
                && w.order_by == first.order_by
        })
    {
        return Ok(None);
    }
    let fallback = std::sync::atomic::AtomicBool::new(false);
    let candidates = MorselThreadPool::global()
        .map(
            batches.len(),
            workers,
            |i| -> exn::Result<Option<_>, ExecError> {
                use std::sync::atomic::Ordering::Relaxed;
                if fallback.load(Relaxed) {
                    return Ok(None);
                }
                let batch = &batches[i];
                let n = batch.num_rows;
                // Hashes, collision chains, group offsets, scatter indices, peers, and candidates.
                let mut scratch =
                    MemoryReservation::new(memory_pool.cloned(), "WindowExec top-k candidates");
                if scratch.try_grow(n.saturating_mul(128)).is_err() {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                }
                let mut allocations = goose_ir::hash::TableSet::default();
                batch.visit_allocations(|id, _| {
                    allocations.insert(id);
                });
                let bounded = memory_pool.is_some_and(|p| p.is_bounded());
                let (partition, ordering) = if bounded {
                    let count = first.partition_by.len() + first.order_by.len();
                    let mut all_keys = Vec::with_capacity(count);
                    let mut oom = false;
                    for index in 0..count {
                        let key_expr = WindowKeys::key_expr(first, index);
                        let referenced = super::sort::exprs_referenced_columns(
                            std::iter::once(key_expr),
                            &batch.schema,
                        );
                        let base = scratch.bytes();
                        let mut temp_seen = allocations.clone();
                        let compacted = match super::sort::compact_dictionary_columns(
                            batch,
                            batch.selection.as_ref(),
                            &referenced,
                            &mut scratch,
                            &mut temp_seen,
                            None,
                        ) {
                            Ok(c) => c,
                            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                                oom = true;
                                break;
                            }
                            Err(err) => return Err(err),
                        };
                        let eval_scope =
                            scratch.pool().and_then(MemoryPool::enter_eval_memory_scope);
                        let val = match programs.get(first)[index].eval_preserving_dictionaries(
                            key_expr,
                            &compacted,
                            compacted.selection.as_ref(),
                        ) {
                            Ok(v) => v,
                            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                                oom = true;
                                break;
                            }
                            Err(err) => return Err(err),
                        };
                        let mut extra = 0usize;
                        val.visit_allocations(&mut |id, bytes| {
                            if temp_seen.insert(id) {
                                extra = extra.saturating_add(bytes);
                            }
                        });
                        if let Err(err) = scratch.absorb_eval_scope(eval_scope, extra) {
                            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                                oom = true;
                                break;
                            }
                            return Err(err);
                        }
                        if let Err(err) = scratch.try_grow(flatten_workspace_bytes(&val)) {
                            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                                oom = true;
                                break;
                            }
                            return Err(err);
                        }
                        let flat = val.try_to_flat_shared().map_err(ExecError::from_vector)?;
                        let mut retained = 0usize;
                        flat.visit_allocations(&mut |id, bytes| {
                            if allocations.insert(id) {
                                retained = retained.saturating_add(bytes);
                            }
                        });
                        if let Err(err) = scratch.try_resize(base.saturating_add(retained)) {
                            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                                oom = true;
                                break;
                            }
                            return Err(err);
                        }
                        all_keys.push(flat);
                    }
                    if oom {
                        fallback.store(true, Relaxed);
                        return Ok(None);
                    }
                    let ordering = all_keys.split_off(first.partition_by.len());
                    (all_keys, ordering)
                } else {
                    match programs.evaluate(
                        first,
                        None,
                        |index| programs.eval_one(first, index, batch),
                        |col| {
                            let mut new_bytes = 0usize;
                            col.visit_allocations(&mut |id, bytes| {
                                if allocations.insert(id) {
                                    new_bytes = new_bytes.saturating_add(bytes);
                                }
                            });
                            scratch.try_grow(new_bytes)
                        },
                    ) {
                        Ok(pair) => pair,
                        Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                            fallback.store(true, Relaxed);
                            return Ok(None);
                        }
                        Err(err) => return Err(err),
                    }
                };
                let hashes = if keys::is_single_int(&partition) {
                    Vec::new()
                } else {
                    let mut h = vec![0; n];
                    for (i, v) in partition.iter().enumerate() {
                        goose_function::hash_key_column(
                            &Vector::Flat(v.clone()),
                            &mut h,
                            i,
                            partition.len(),
                        );
                    }
                    h
                };
                let (mut rows, offsets) =
                    keys::groups((0..n as u32).collect(), &hashes, &partition);
                let compare = comparator(&ordering, &first.order_by);
                let mut peers = Vec::new();
                let mut kept = Vec::new();
                let mut no_scratch = MemoryReservation::new(None, "WindowExec prefilter");
                for part in offsets.windows(2) {
                    let group = &mut rows[part[0]..part[1]];
                    let count = order_partition(
                        group,
                        first,
                        Some(bound_func),
                        Some(k),
                        &compare,
                        None,
                        &mut peers,
                        1,
                        &mut no_scratch,
                    );
                    kept.extend_from_slice(&group[..count]);
                }
                if n >= 256 && kept.len() >= n - n / 4 {
                    fallback.store(true, Relaxed);
                    return Ok(None);
                }
                kept.sort_unstable();
                scratch.try_resize(kept.capacity() * size_of::<u32>())?;
                Ok(Some((kept, scratch)))
            },
        )
        .into_iter()
        .collect::<exn::Result<Option<Vec<_>>, ExecError>>()?;
    let Some(candidates) = candidates else {
        return Ok(None);
    };
    let kept = candidates.iter().map(|(rows, _)| rows.len()).sum::<usize>();
    let total = batches.iter().map(|b| b.num_rows).sum::<usize>();
    if kept >= total - total / 4 {
        return Ok(None);
    }
    Ok(Some(
        batches
            .iter()
            .zip(candidates)
            .filter(|(_, (rows, _))| !rows.is_empty())
            .map(|(batch, (rows, _charge))| batch.take(&rows))
            .collect(),
    ))
}

#[cfg(test)]
pub(crate) fn execute_batches_with_pool(
    batches: &[RowVector],
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
    memory_pool: Option<Arc<MemoryPool>>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    execute_batches_with_cancel(
        batches,
        input,
        exprs,
        limit,
        schema,
        config,
        memory_pool,
        &|| {
            config
                .query_deadline
                .remaining_ms()
                .is_some_and(|ms| ms == 0)
                .then(|| ExecError::cancelled("Query deadline expired"))
                .map_or(Ok(()), |error| Err(error.into()))
        },
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "A window stage shares execution resources with its input pipeline"
)]
pub(crate) fn execute_batches_with_cancel(
    batches: &[RowVector],
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
    memory_pool: Option<Arc<MemoryPool>>,
    check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut reservation = MemoryReservation::new(memory_pool.clone(), "WindowExec");
    let mut owned = batches.to_vec();
    Ok(execute_charged(
        &mut owned,
        0,
        false,
        input,
        exprs,
        limit,
        schema,
        config,
        memory_pool,
        &mut reservation,
        None,
        check_cancelled,
    )?
    .batches)
}

pub(super) struct WindowOutput {
    pub(super) batches: Vec<RowVector>,
    pub(super) pre_filter_rows: u64,
    pub(super) pre_filter_batches: u64,
}

fn uses_values_output(dt: &goose_ir::DataType, expr: &WindowExpr) -> bool {
    use goose_ir::DataType;
    !matches!(dt, DataType::Null)
        && ((expr.func.is_offset() && expr.args.len() == 3)
            || (!expr.func.is_value()
                && !matches!(expr.func, WindowFunc::Min | WindowFunc::Max)
                && matches!(dt, DataType::UInt64)))
}

#[expect(
    clippy::too_many_arguments,
    reason = "A window stage shares execution resources with its input pipeline"
)]
fn execute_charged(
    input_batches: &mut Vec<RowVector>,
    input_bytes: usize,
    drop_input_early: bool,
    input: &Schema,
    exprs: &[WindowExpr],
    limit: Option<usize>,
    schema: &Schema,
    config: &ExecutionConfig,
    memory_pool: Option<Arc<MemoryPool>>,
    reservation: &mut MemoryReservation,
    post_filter: Option<&FilterOp>,
    check_cancelled: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<WindowOutput, ExecError> {
    check_cancelled()?;
    let first = exprs
        .first()
        .ok_or_else(|| ExecError::internal("Window stage has no functions"))?;
    let dense = if input_batches.iter().any(|b| b.selection.is_some()) {
        let mut out = Vec::with_capacity(input_batches.len());
        for batch in input_batches.iter() {
            check_cancelled()?;
            if batch.selection.is_some() {
                reservation.try_grow(estimate_batches_bytes(std::slice::from_ref(batch)))?;
                out.push(batch.compact());
            } else {
                out.push(batch.clone());
            }
        }
        Some(out)
    } else {
        None
    };
    let bound_func = WindowExpr::prefix_function(exprs);
    let workers = config.num_drivers.max(1);
    let raw_rows: usize = dense
        .as_deref()
        .unwrap_or(input_batches.as_slice())
        .iter()
        .map(|b| b.active_rows())
        .sum();
    let programs = WindowKeys::default();
    let mut prefiltered = if let (
        Some(k),
        Some(bf @ (WindowFunc::Rank | WindowFunc::RowNumber | WindowFunc::DenseRank)),
    ) = (limit, bound_func)
    {
        let src = dense.as_deref().unwrap_or(input_batches.as_slice());
        if src.len() >= 2
            && raw_rows >= k.saturating_mul(16).max(8_192)
            && !competing_partition_keys(&first.partition_by, input)
        {
            prefilter_with_keys(
                src,
                (first, &programs),
                exprs,
                k,
                bf,
                workers,
                memory_pool.as_ref(),
            )?
        } else {
            None
        }
    } else {
        None
    };
    let mut dense = if prefiltered.is_some() { None } else { dense };
    let total_rows: usize = prefiltered
        .as_deref()
        .or(dense.as_deref())
        .unwrap_or(input_batches.as_slice())
        .iter()
        .map(|b| b.active_rows())
        .sum();
    if total_rows > u32::MAX as usize {
        exn::bail!(ExecError::overflow(
            "Window stage exceeds the row index limit"
        ));
    }
    if limit.is_none() && exprs.len() == 1 {
        let src = prefiltered
            .as_deref()
            .or(dense.as_deref())
            .unwrap_or(input_batches.as_slice());
        if let Some(result) = unordered::decimal_window(
            src,
            input,
            first,
            schema,
            workers,
            reservation,
            check_cancelled,
        )? {
            let pre_filter_rows: u64 = result.iter().map(|b| b.active_rows() as u64).sum();
            let pre_filter_batches = result.len() as u64;
            let batches = if let Some(filter) = post_filter {
                if workers > 1 && result.len() >= 2 && pre_filter_rows >= 32_768 {
                    let eff =
                        MorselThreadPool::effective_workers(pre_filter_rows as usize, 16, workers)
                            .min(result.len());
                    let num_chunks = eff.saturating_mul(4).min(result.len()).max(1);
                    let chunk_size = result.len().div_ceil(num_chunks);
                    let mut chunks: Vec<parking_lot::Mutex<Vec<RowVector>>> =
                        Vec::with_capacity(num_chunks);
                    let mut iter = result.into_iter();
                    loop {
                        let piece: Vec<RowVector> = iter.by_ref().take(chunk_size).collect();
                        if piece.is_empty() {
                            break;
                        }
                        chunks.push(parking_lot::Mutex::new(piece));
                    }
                    let filtered = MorselThreadPool::global().map(chunks.len(), eff, |ci| {
                        let piece = std::mem::take(&mut *chunks[ci].lock());
                        let mut out = Vec::with_capacity(piece.len());
                        for batch in piece {
                            check_cancelled()?;
                            if let Some(f) = filter.process(batch)? {
                                out.push(f);
                            }
                        }
                        Ok::<Vec<RowVector>, exn::Exn<ExecError>>(out)
                    });
                    let mut kept = Vec::new();
                    for chunk in filtered {
                        kept.extend(chunk?);
                    }
                    kept
                } else {
                    let mut kept = Vec::with_capacity(result.len());
                    for b in result {
                        if let Some(f) = filter.process(b)? {
                            kept.push(f);
                        }
                    }
                    kept
                }
            } else {
                result
            };
            return Ok(WindowOutput {
                batches,
                pre_filter_rows,
                pre_filter_batches,
            });
        }
    }
    let output_width = schema.fields[input.len()..]
        .iter()
        .fold(0usize, |total, field| {
            // Frame state, result validity, winners and the materialized result may coexist.
            total.saturating_add(
                field
                    .data_type
                    .nominal_byte_width()
                    .max(8)
                    .saturating_mul(3),
            )
        });
    // Row order, survivors, and peer ranges remain live while the shard
    // computes its frames. Partitioned input retains u32 scatter indices,
    // compact u32 collision chains while grouping the shard, and a global u64
    // hash array unless the partition key is a single fixed-width integer
    // (whose shard grouping looks up the integer directly without hashes).
    let single_int_partition = first.partition_by.len() == 1
        && first.partition_by[0].data_type(input).is_ok_and(|dt| {
            matches!(
                dt,
                goose_ir::DataType::Int8
                    | goose_ir::DataType::Int16
                    | goose_ir::DataType::Int32
                    | goose_ir::DataType::Date32
                    | goose_ir::DataType::Int64
                    | goose_ir::DataType::TimestampMicros
                    | goose_ir::DataType::UInt8
                    | goose_ir::DataType::UInt16
                    | goose_ir::DataType::UInt32
                    | goose_ir::DataType::UInt64
            )
        });
    let row_scratch = size_of::<u32>() + size_of::<u32>() + 2 * size_of::<std::ops::Range<usize>>();
    let grouping_width = if first.partition_by.is_empty() {
        row_scratch
    } else {
        row_scratch
            + if single_int_partition {
                0
            } else {
                size_of::<u64>()
            }
            + 3 * size_of::<u32>()
            + 2 * size_of::<(u32, u32, u32)>()
            + 3 * (size_of::<(u64, u32)>() + 1)
    };
    let work_bytes = {
        let src = prefiltered
            .as_deref()
            .or(dense.as_deref())
            .unwrap_or(input_batches.as_slice());
        estimate_batches_bytes(src)
            .saturating_mul(3)
            .saturating_add(total_rows.saturating_mul(grouping_width.saturating_add(output_width)))
    };
    reservation.try_grow(work_bytes)?;
    // A bounded ranking stage needs the payload only for surviving rows.
    let mut names = std::collections::HashSet::new();
    for w in exprs {
        for e in w.expressions() {
            e.referenced_ids_in(input, &mut names);
        }
    }
    let indices: Vec<_> = input
        .fields
        .iter()
        .enumerate()
        .filter_map(|(i, f)| names.contains(&f.column_id()).then_some(i))
        .collect();
    let deferred = limit.is_some() && indices.len() < input.len();
    let workers = config.num_drivers.max(1);
    let pool = MorselThreadPool::global();
    let input_schema = Arc::new(input.clone());
    let batch = {
        let src = prefiltered
            .as_deref()
            .or(dense.as_deref())
            .unwrap_or(input_batches.as_slice());
        if deferred {
            let narrow = Arc::new(input.project(&indices).map_err(ExecError::from)?);
            let inputs = pool.map(src.len(), workers, |i| {
                let b = &src[i];
                RowVector {
                    schema: narrow.clone(),
                    columns: indices.iter().map(|&c| b.column(c).clone()).collect(),
                    num_rows: b.num_rows,
                    selection: b.selection.clone(),
                }
            });
            concat_batches(narrow, &inputs, workers)?
        } else {
            concat_batches(input_schema.clone(), src, workers)?
        }
    };
    let mut dropped_input = false;
    if !deferred {
        prefiltered = None;
        dense = None;
        if drop_input_early && !input_batches.is_empty() {
            input_batches.clear();
            input_batches.shrink_to_fit();
            reservation.shrink(input_bytes.min(reservation.bytes()));
            dropped_input = true;
        }
    }
    let n = batch.num_rows;
    if n == 0 || limit == Some(0) {
        return Ok(WindowOutput {
            batches: vec![],
            pre_filter_rows: 0,
            pre_filter_batches: 0,
        });
    }
    u32::try_from(n).map_err(|_| ExecError::internal("Window input exceeds vector row limit"))?;
    let eval_workers = MorselThreadPool::effective_workers(n, 16, workers);
    let bounded = reservation.pool().is_some_and(|p| p.is_bounded());
    let mut allocations = goose_ir::hash::TableSet::default();
    batch.visit_allocations(|id, _| {
        allocations.insert(id);
    });
    let eval_chunked_unbounded =
        |e: &Expr, program: &PreparedValue| -> exn::Result<FlatVector, ExecError> {
            if eval_workers <= 1
                || matches!(e, Expr::Column { .. } | Expr::Literal(_))
                || super::sort::count_fallible_ops(e, &batch.schema) > 1
            {
                return Ok(program.eval(e, &batch, None)?.to_flat());
            }
            let chunk = n.div_ceil(eval_workers).max(8192);
            let chunks = n.div_ceil(chunk);
            let eval_chunk =
                |i: usize| program.eval(e, &batch.slice(i * chunk, chunk.min(n - i * chunk)), None);
            let parts = pool
                .map(chunks, eval_workers, eval_chunk)
                .into_iter()
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Vector::concat(
                &parts[0].data_type(),
                &parts.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
            )
            .map_err(ExecError::from_vector)?
            .to_flat())
        };
    let eval_chunked_bounded = |e: &Expr,
                                program: &PreparedValue,
                                active: Option<&goose_vector::SelectivityVector>,
                                reservation: &mut MemoryReservation,
                                allocations: &mut goose_ir::hash::TableSet<usize>|
     -> exn::Result<FlatVector, ExecError> {
        let base = reservation.bytes();
        let referenced = super::sort::exprs_referenced_columns(std::iter::once(e), &batch.schema);
        let mut temp_seen = allocations.clone();
        let can_slice = super::sort::count_fallible_ops(e, &batch.schema) <= 1;
        let out = if matches!(e, Expr::Column { .. } | Expr::Literal(_)) || n <= 1 || !can_slice {
            let compacted = super::sort::compact_dictionary_columns(
                &batch,
                active,
                &referenced,
                reservation,
                &mut temp_seen,
                None,
            )?;
            let eval_scope = reservation
                .pool()
                .and_then(MemoryPool::enter_eval_memory_scope);
            let val = program.eval_preserving_dictionaries(e, &compacted, active)?;
            let mut extra = 0usize;
            val.visit_allocations(&mut |id, bytes| {
                if temp_seen.insert(id) {
                    extra = extra.saturating_add(bytes);
                }
            });
            reservation.absorb_eval_scope(eval_scope, extra)?;
            reservation.try_grow(flatten_workspace_bytes(&val))?;
            val.try_to_flat_shared().map_err(ExecError::from_vector)?
        } else {
            let mut parts: Vec<Arc<Vector>> = Vec::new();
            let mut start = 0usize;
            let mut step = if eval_workers <= 1 {
                n.clamp(1, 8192)
            } else {
                n.div_ceil(eval_workers).max(8192)
            };
            let mut compacted_added = Vec::new();
            let mut part_added = Vec::new();
            while start < n {
                check_cancelled()?;
                let len = step.min(n - start);
                let slice_base = reservation.bytes();
                let slice = slice_referenced_columns(&batch, start, len, &referenced, reservation)?;
                let slice_active_owned = active.map(|sel| slice_selectivity(sel, start, len));
                let slice_active = slice_active_owned.as_ref();
                compacted_added.clear();
                let compacted = match super::sort::compact_dictionary_columns(
                    &slice,
                    slice_active,
                    &referenced,
                    reservation,
                    &mut temp_seen,
                    Some(&mut compacted_added),
                ) {
                    Ok(c) => c,
                    Err(err)
                        if can_slice
                            && err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                            && len > 1 =>
                    {
                        for id in compacted_added.drain(..) {
                            temp_seen.remove(&id);
                        }
                        reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                        step = (len / 2).max(1);
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                let eval_scope = reservation
                    .pool()
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let part = match program.eval_preserving_dictionaries(e, &compacted, slice_active) {
                    Ok(v) => v,
                    Err(err)
                        if can_slice
                            && err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                            && len > 1 =>
                    {
                        drop(eval_scope);
                        drop(compacted);
                        for id in compacted_added.drain(..) {
                            temp_seen.remove(&id);
                        }
                        reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                        step = (len / 2).max(1);
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                drop(compacted);
                for id in compacted_added.drain(..) {
                    temp_seen.remove(&id);
                }
                part_added.clear();
                let mut part_retained = 0usize;
                part.visit_allocations(&mut |id, bytes| {
                    if !temp_seen.contains(&id) && !part_added.contains(&id) {
                        part_added.push(id);
                        part_retained = part_retained.saturating_add(bytes);
                    }
                });
                if let Err(err) = reservation
                    .absorb_eval_scope_resize(eval_scope, slice_base.saturating_add(part_retained))
                {
                    if can_slice && err.code == goose_ir::ErrorCode::MemoryLimitExceeded && len > 1
                    {
                        drop(part);
                        reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                        step = (len / 2).max(1);
                        continue;
                    }
                    return Err(err);
                }
                temp_seen.extend(part_added.drain(..));
                parts.push(part);
                start += len;
                step = len;
            }
            if parts.len() == 1 {
                let only = parts.pop().unwrap();
                reservation.try_grow(flatten_workspace_bytes(&only))?;
                only.try_to_flat_shared().map_err(ExecError::from_vector)?
            } else {
                reservation.try_grow(concat_workspace_bytes(&parts))?;
                let refs: Vec<&Vector> = parts.iter().map(AsRef::as_ref).collect();
                let joined =
                    Vector::concat(&parts[0].data_type(), &refs).map_err(ExecError::from_vector)?;
                drop(parts);
                reservation.try_grow(flatten_workspace_bytes(&joined))?;
                joined
                    .try_to_flat_shared()
                    .map_err(ExecError::from_vector)?
            }
        };
        let mut retained = 0usize;
        out.visit_allocations(&mut |id, bytes| {
            if allocations.insert(id) {
                retained = retained.saturating_add(bytes);
            }
        });
        reservation.try_resize(base.saturating_add(retained))?;
        Ok(out)
    };
    let (keys, ordering) = if bounded {
        let partitions = first.partition_by.len();
        let count = partitions + first.order_by.len();
        let mut all_keys = Vec::with_capacity(count);
        for index in 0..count {
            let col = eval_chunked_bounded(
                WindowKeys::key_expr(first, index),
                &programs.get(first)[index],
                None,
                reservation,
                &mut allocations,
            )?;
            all_keys.push(col);
        }
        let ordering = all_keys.split_off(partitions);
        (all_keys, ordering)
    } else {
        let evaluate_key = |index: usize| -> exn::Result<FlatVector, ExecError> {
            eval_chunked_unbounded(
                WindowKeys::key_expr(first, index),
                &programs.get(first)[index],
            )
        };
        let mut charge_vector = |column: &FlatVector| -> exn::Result<(), ExecError> {
            let mut new_bytes = 0usize;
            column.visit_allocations(&mut |id, bytes| {
                if allocations.insert(id) {
                    new_bytes = new_bytes.saturating_add(bytes);
                }
            });
            reservation.try_grow(new_bytes)
        };
        let parallel = (workers > 1).then_some((pool.as_ref(), workers));
        programs.evaluate(first, parallel, evaluate_key, &mut charge_vector)?
    };
    let eval_filter_chunked_bounded =
        |pred: &Expr,
         program: &PreparedFilter,
         reservation: &mut MemoryReservation,
         allocations: &goose_ir::hash::TableSet<usize>|
         -> exn::Result<goose_vector::SelectivityVector, ExecError> {
            let base = reservation.bytes();
            let can_slice = super::sort::count_fallible_ops(pred, &batch.schema) <= 1;
            let referenced =
                super::sort::exprs_referenced_columns(std::iter::once(pred), &batch.schema);
            let mut temp_seen = allocations.clone();
            if n <= 1 || !can_slice {
                let compacted = super::sort::compact_dictionary_columns(
                    &batch,
                    None,
                    &referenced,
                    reservation,
                    &mut temp_seen,
                    None,
                )?;
                let eval_scope = reservation
                    .pool()
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let sel = program.eval(pred, &compacted)?;
                drop(compacted);
                reservation
                    .absorb_eval_scope_resize(eval_scope, base.saturating_add(n.div_ceil(8)))?;
                return Ok(sel);
            }
            let mut bits = goose_vector::MutableBitmap::with_capacity(n);
            let bitmap_bytes = n.div_ceil(8);
            reservation.try_grow(bitmap_bytes)?;
            let out_base = reservation.bytes();
            let mut start = 0usize;
            let mut step = if eval_workers <= 1 {
                n.clamp(1, 8192)
            } else {
                n.div_ceil(eval_workers).max(8192)
            };
            let mut compacted_added = Vec::new();
            while start < n {
                check_cancelled()?;
                let len = step.min(n - start);
                let slice_base = reservation.bytes();
                let slice = slice_referenced_columns(&batch, start, len, &referenced, reservation)?;
                compacted_added.clear();
                let compacted = match super::sort::compact_dictionary_columns(
                    &slice,
                    None,
                    &referenced,
                    reservation,
                    &mut temp_seen,
                    Some(&mut compacted_added),
                ) {
                    Ok(c) => c,
                    Err(err)
                        if can_slice
                            && err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                            && len > 1 =>
                    {
                        for id in compacted_added.drain(..) {
                            temp_seen.remove(&id);
                        }
                        reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                        step = (len / 2).max(1);
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                let eval_scope = reservation
                    .pool()
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let sel = match program.eval(pred, &compacted) {
                    Ok(s) => s,
                    Err(err)
                        if can_slice
                            && err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                            && len > 1 =>
                    {
                        drop(eval_scope);
                        drop(compacted);
                        for id in compacted_added.drain(..) {
                            temp_seen.remove(&id);
                        }
                        reservation.shrink(reservation.bytes().saturating_sub(slice_base));
                        step = (len / 2).max(1);
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                drop(eval_scope);
                drop(compacted);
                for id in compacted_added.drain(..) {
                    temp_seen.remove(&id);
                }
                reservation.shrink(reservation.bytes().saturating_sub(out_base));
                for i in 0..len {
                    bits.push(sel.is_selected(i));
                }
                start += len;
                step = len;
            }
            Ok(goose_vector::SelectivityVector::from_bitmap(bits.freeze()))
        };
    let compare = comparator(&ordering, &first.order_by);
    let mut prepared = Vec::with_capacity(exprs.len());
    for expr in exprs {
        let aggregate = expr
            .func
            .aggregate()
            .map(|func| {
                AggSpec::from_expr(
                    &Expr::Aggregate {
                        func,
                        args: expr.args.clone(),

                        order_by: Vec::new(),
                        distinct: false,
                        filter: None,
                        data_type: expr.get_type(),
                    },
                    &batch.schema,
                )
            })
            .transpose()?;
        let selected = expr
            .filter
            .as_ref()
            .map(|pred| {
                if bounded {
                    eval_filter_chunked_bounded(
                        pred,
                        &PreparedFilter::default(),
                        reservation,
                        &allocations,
                    )
                } else {
                    PreparedFilter::default().eval(pred, &batch)
                }
            })
            .transpose()?;
        let values = expr
            .args
            .first()
            .map(|arg| {
                if bounded {
                    eval_chunked_bounded(
                        arg,
                        &PreparedValue::default(),
                        selected.as_ref(),
                        reservation,
                        &mut allocations,
                    )
                } else if let Some(selected) = &selected {
                    PreparedValue::default()
                        .eval(arg, &batch, Some(selected))
                        .map(|v| v.to_flat())
                } else {
                    eval_chunked_unbounded(arg, &PreparedValue::default())
                }
            })
            .transpose()?;
        let offsets = expr
            .args
            .get(1)
            .map(|arg| {
                if bounded {
                    eval_chunked_bounded(
                        arg,
                        &PreparedValue::default(),
                        None,
                        reservation,
                        &mut allocations,
                    )
                } else {
                    eval_chunked_unbounded(arg, &PreparedValue::default())
                }
            })
            .transpose()?;
        if !bounded {
            for column in values.iter().chain(&offsets) {
                let mut new_bytes = 0usize;
                column.visit_allocations(&mut |id, bytes| {
                    if allocations.insert(id) {
                        new_bytes = new_bytes.saturating_add(bytes);
                    }
                });
                reservation.try_grow(new_bytes)?;
            }
        }
        prepared.push(PreparedWindow {
            expr,
            aggregate,
            values,
            offsets,
            selected,
        });
    }
    let fields = &schema.fields[input.len()..];
    if fields.len() != prepared.len() {
        return Err(exn::Exn::new(ExecError::internal(
            "Window output schema mismatch",
        )));
    }
    // Once all input and prepared expression vectors are charged and no window column
    // allocates dynamically sized output buffers, no further MemoryLimitExceeded
    // can occur — drop the caller's raw input batches before allocating hash/scatter/output.
    let has_values_output = fields
        .iter()
        .zip(&prepared)
        .any(|(f, w)| uses_values_output(&f.data_type, w.expr));
    if !deferred && !dropped_input && !has_values_output && !input_batches.is_empty() {
        input_batches.clear();
        input_batches.shrink_to_fit();
        reservation.shrink(input_bytes.min(reservation.bytes()));
    }

    let nshards = if keys.is_empty() {
        1
    } else {
        n.div_ceil(4096)
            .min(workers.min(64) * 4)
            .next_power_of_two()
    };
    let chunk = n.div_ceil(workers).max(8192);
    let retain_hashes = !keys.is_empty() && !keys::is_single_int(&keys);
    let partitions = if keys.is_empty() {
        vec![]
    } else {
        pool.map(n.div_ceil(chunk), workers, |i| {
            let start = i * chunk;
            let len = chunk.min(n - start);
            let mut hashes = vec![0; len];
            for (k, v) in keys.iter().enumerate() {
                goose_function::hash_key_column(
                    &Vector::Flat(v.slice(start, len)),
                    &mut hashes,
                    k,
                    keys.len(),
                );
            }
            let mut ends = vec![0; nshards + 1];
            for &h in &hashes {
                ends[(h as usize & (nshards - 1)) + 1] += 1;
            }
            for j in 1..ends.len() {
                ends[j] += ends[j - 1];
            }
            let mut cursor = ends[..nshards].to_vec();
            let mut rows = vec![0u32; len];
            for (r, &h) in hashes.iter().enumerate() {
                let shard = h as usize & (nshards - 1);
                rows[cursor[shard]] = (start + r) as u32;
                cursor[shard] += 1;
            }
            let saved_hashes = if retain_hashes { hashes } else { Vec::new() };
            (saved_hashes, ends, rows)
        })
    };
    let mut hashes = Vec::with_capacity(if retain_hashes { n } else { 0 });
    let scatter = partitions
        .into_iter()
        .map(|(mut part, ends, rows)| {
            if retain_hashes {
                hashes.append(&mut part);
            }
            (ends, rows)
        })
        .collect::<Vec<_>>();

    let bound_func = WindowExpr::prefix_function(exprs);
    let deferred_src = prefiltered
        .as_deref()
        .or(dense.as_deref())
        .unwrap_or(input_batches.as_slice());
    let deferred = deferred.then(|| {
        let mut end = 0;
        DeferredInput {
            batches: deferred_src,
            ends: deferred_src
                .iter()
                .map(|b| {
                    end += b.active_rows();
                    end
                })
                .collect(),
            selections: deferred_src
                .iter()
                .map(|b| b.selection.as_ref().map(|s| s.to_indices()))
                .collect(),
            schema: input_schema,
        }
    });
    let schema = Arc::new(schema.clone());
    let packed = PackedOrder::try_new(&ordering, &first.order_by);
    let process_shard = |i: usize, shard_workers: usize| -> exn::Result<_, ExecError> {
        let rows: Vec<u32> = if keys.is_empty() {
            (0..n as u32).collect()
        } else {
            scatter
                .iter()
                .flat_map(|(ends, rows)| rows[ends[i]..ends[i + 1]].iter().copied())
                .collect()
        };
        let mut output_charge = MemoryReservation::new(memory_pool.clone(), "WindowExec");
        if rows.is_empty() {
            return Ok((Vec::new(), output_charge, 0u64, 0u64));
        }
        let (mut rows, offsets) = keys::groups(rows, &hashes, &keys);
        let mut cols = fields
            .iter()
            .zip(&prepared)
            .map(|(f, w)| {
                frames::Column::new(&f.data_type, w.expr, memory_pool.clone(), rows.len())
            })
            .collect::<Vec<_>>();
        let mut bounded_survivors = limit
            .is_some()
            .then(|| Vec::with_capacity(rows.len().min(4096)));
        let mut peers = Vec::new();
        let mut packed_scratch =
            MemoryReservation::new(memory_pool.clone(), "WindowExec packed order");
        for span in offsets.windows(2) {
            check_cancelled()?;
            let group = &mut rows[span[0]..span[1]];
            let len = order_partition(
                group,
                first,
                bound_func,
                limit,
                &compare,
                packed.as_ref(),
                &mut peers,
                shard_workers,
                &mut packed_scratch,
            );
            let kept = &group[..len];
            for (w, col) in prepared.iter().zip(&mut cols) {
                frames::compute(w, &batch, kept, &peers, &ordering, col)?;
            }
            if let Some(surv) = &mut bounded_survivors {
                surv.extend_from_slice(kept);
            }
        }
        drop(packed_scratch);
        drop(offsets);
        drop(peers);
        let survivors = match bounded_survivors {
            Some(surv) => {
                drop(rows);
                surv
            }
            None => rows,
        };
        let columns = cols
            .into_iter()
            .zip(&prepared)
            .map(|(c, w)| {
                let (vector, mut charge) = c.finish(w.values.as_ref())?;
                let bytes = charge.bytes();
                output_charge.take_charge(&mut charge, bytes)?;
                Ok(vector)
            })
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let size = config.batch_size.max(1);
        let num_chunks = survivors.len().div_ceil(size);
        let chunk_results = pool
            .map(num_chunks, shard_workers, |j| {
                let kept = &survivors[j * size..((j + 1) * size).min(survivors.len())];
                let mut out = if let Some(source) = &deferred {
                    source.gather(kept)?
                } else {
                    batch.take(kept)
                };
                out.columns.extend(
                    columns
                        .iter()
                        .map(|v| Arc::new(v.slice(j * size, kept.len()))),
                );
                out.schema = schema.clone();
                let pre_rows = out.active_rows() as u64;
                let filtered = match post_filter {
                    Some(filter) => filter.process(out)?,
                    None => Some(out),
                };
                Ok((filtered, pre_rows))
            })
            .into_iter()
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let mut batches = Vec::with_capacity(chunk_results.len());
        let mut pre_rows = 0u64;
        let pre_batches = chunk_results.len() as u64;
        for (batch_opt, r) in chunk_results {
            pre_rows += r;
            if let Some(b) = batch_opt {
                batches.push(b);
            }
        }
        Ok((batches, output_charge, pre_rows, pre_batches))
    };

    // Under skewed partition distributions (e.g. Zipf), a single shard can carry a large
    // fraction of all rows. Run light shards in parallel across workers first, then run any
    // heavy shard sequentially with full intra-shard parallelism (zero nested pool contention).
    let mut light_shards = Vec::with_capacity(nshards);
    let mut heavy_shards = Vec::new();
    if nshards > 1 && workers > 1 {
        for i in 0..nshards {
            let shard_len: usize = scatter.iter().map(|(ends, _)| ends[i + 1] - ends[i]).sum();
            if shard_len >= 8192 && shard_len.saturating_mul(workers) >= n {
                heavy_shards.push(i);
            } else {
                light_shards.push(i);
            }
        }
    } else {
        light_shards.extend(0..nshards);
    }

    let light_workers = workers.div_ceil(light_shards.len().max(1));
    let mut ordered_results: Vec<Option<_>> = (0..nshards).map(|_| None).collect();
    if !light_shards.is_empty() {
        let light_out = pool
            .map(light_shards.len(), workers, |idx| {
                let shard_idx = light_shards[idx];
                Ok::<_, exn::Exn<ExecError>>((shard_idx, process_shard(shard_idx, light_workers)?))
            })
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        for (shard_idx, res) in light_out {
            ordered_results[shard_idx] = Some(res);
        }
    }
    for shard_idx in heavy_shards {
        ordered_results[shard_idx] = Some(process_shard(shard_idx, workers)?);
    }
    let results = ordered_results.into_iter().flatten();
    let mut output = Vec::new();
    let mut pre_filter_rows = 0u64;
    let mut pre_filter_batches = 0u64;
    for (batches, mut charge, r, b) in results {
        let bytes = charge.bytes();
        reservation.take_charge(&mut charge, bytes)?;
        output.extend(batches);
        pre_filter_rows += r;
        pre_filter_batches += b;
    }
    Ok(WindowOutput {
        batches: output,
        pre_filter_rows,
        pre_filter_batches,
    })
}

/// Order-preserving fixed-width column encoder for cache-local window partition sorting.
/// Only constructed for non-null fixed-width columns so each row encodes directly into a `u64`
/// matching the exact canonical SQL ordering (`OrderedF32`/`OrderedF64` for floats).
enum PackedCol<'a> {
    Int8(&'a [i8], bool),
    Int16(&'a [i16], bool),
    Int32(&'a [i32], bool),
    Int64(&'a [i64], bool),
    UInt8(&'a [u8], bool),
    UInt16(&'a [u16], bool),
    UInt32(&'a [u32], bool),
    UInt64(&'a [u64], bool),
    Float32(&'a [f32], bool),
    Float64(&'a [f64], bool),
}

impl<'a> PackedCol<'a> {
    fn from_flat(v: &'a FlatVector, asc: bool) -> Option<Self> {
        if v.nulls().is_some() {
            return None;
        }
        Some(match v {
            FlatVector::Int8 { values, .. } => Self::Int8(values.as_slice(), asc),
            FlatVector::Int16 { values, .. } => Self::Int16(values.as_slice(), asc),
            FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                Self::Int32(values.as_slice(), asc)
            }
            FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                Self::Int64(values.as_slice(), asc)
            }
            FlatVector::UInt8 { values, .. } => Self::UInt8(values.as_slice(), asc),
            FlatVector::UInt16 { values, .. } => Self::UInt16(values.as_slice(), asc),
            FlatVector::UInt32 { values, .. } => Self::UInt32(values.as_slice(), asc),
            FlatVector::UInt64 { values, .. } => Self::UInt64(values.as_slice(), asc),
            FlatVector::Float32 { values, .. } => Self::Float32(values.as_slice(), asc),
            FlatVector::Float64 { values, .. } => Self::Float64(values.as_slice(), asc),
            _ => return None,
        })
    }

    #[inline]
    fn key(&self, row: usize) -> u64 {
        let (k, asc) = match *self {
            Self::Int8(s, asc) => ((s[row] as i64 as u64) ^ (1u64 << 63), asc),
            Self::Int16(s, asc) => ((s[row] as i64 as u64) ^ (1u64 << 63), asc),
            Self::Int32(s, asc) => ((s[row] as i64 as u64) ^ (1u64 << 63), asc),
            Self::Int64(s, asc) => ((s[row] as u64) ^ (1u64 << 63), asc),
            Self::UInt8(s, asc) => (s[row] as u64, asc),
            Self::UInt16(s, asc) => (s[row] as u64, asc),
            Self::UInt32(s, asc) => (s[row] as u64, asc),
            Self::UInt64(s, asc) => (s[row], asc),
            Self::Float32(s, asc) => {
                let bits = goose_ir::types::canonical_f32_bits(s[row]);
                let ord = if (bits >> 31) != 0 {
                    !bits
                } else {
                    bits ^ (1u32 << 31)
                };
                (ord as u64, asc)
            }
            Self::Float64(s, asc) => {
                let bits = goose_ir::types::canonical_f64_bits(s[row]);
                let ord = if (bits >> 63) != 0 {
                    !bits
                } else {
                    bits ^ (1u64 << 63)
                };
                (ord, asc)
            }
        };
        if asc { k } else { !k }
    }
}

enum PackedOrder<'a> {
    One(PackedCol<'a>),
    Two(PackedCol<'a>, PackedCol<'a>),
}

impl<'a> PackedOrder<'a> {
    fn try_new(keys: &'a [FlatVector], specs: &[goose_ir::SortExpr]) -> Option<Self> {
        match (keys, specs) {
            ([v0], [s0]) => Some(Self::One(PackedCol::from_flat(v0, s0.asc)?)),
            ([v0, v1], [s0, s1]) => Some(Self::Two(
                PackedCol::from_flat(v0, s0.asc)?,
                PackedCol::from_flat(v1, s1.asc)?,
            )),
            _ => None,
        }
    }
}

fn order_partition_packed<K: Copy + Ord + Send + Sync>(
    rows: &mut [u32],
    mut packed: Vec<(K, u32)>,
    bound_func: Option<WindowFunc>,
    limit: Option<usize>,
    peers: &mut Vec<std::ops::Range<usize>>,
    workers: usize,
) -> usize {
    let mut len = packed.len();
    if let Some(k) = limit.filter(|k| *k > 0 && *k < packed.len())
        && matches!(bound_func, Some(WindowFunc::Rank | WindowFunc::RowNumber))
    {
        let (_, boundary, _) = packed.select_nth_unstable(k - 1);
        let boundary_key = boundary.0;
        if bound_func == Some(WindowFunc::RowNumber) {
            len = k;
        } else {
            let mut kept = 0;
            for pos in 0..packed.len() {
                if packed[pos].0 <= boundary_key {
                    packed.swap(kept, pos);
                    kept += 1;
                }
            }
            len = kept;
        }
    }
    let slice = &mut packed[..len];
    super::ordering::sort_row_indices(slice, workers, |a, b| a.cmp(b));
    peers.clear();
    let mut pos = 0;
    while pos < slice.len() {
        if bound_func == Some(WindowFunc::DenseRank) && limit.is_some_and(|k| peers.len() >= k) {
            len = pos;
            break;
        }
        let start = pos;
        let key = slice[start].0;
        pos += 1;
        while pos < slice.len() && slice[pos].0 == key {
            pos += 1;
        }
        peers.push(start..pos);
    }
    for (dst, &(_, row)) in rows[..len].iter_mut().zip(&slice[..len]) {
        *dst = row;
    }
    len
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal partition ordering helper threads limit, comparators, pool, and worker count"
)]
fn order_partition(
    rows: &mut [u32],
    first: &WindowExpr,
    bound_func: Option<WindowFunc>,
    limit: Option<usize>,
    compare: &(impl Fn(usize, usize) -> Ordering + Sync),
    packed: Option<&PackedOrder<'_>>,
    peers: &mut Vec<std::ops::Range<usize>>,
    workers: usize,
    packed_scratch: &mut MemoryReservation,
) -> usize {
    let tiny_bounded_topk = limit.is_some_and(|k| {
        matches!(bound_func, Some(WindowFunc::RowNumber | WindowFunc::Rank))
            && k > 0
            && k.saturating_mul(4) < rows.len()
    });
    if rows.len() >= 512
        && !tiny_bounded_topk
        && !first.order_by.is_empty()
        && let Some(order) = packed
    {
        let scratch_factor = if workers > 1 { 2 } else { 1 };
        match order {
            PackedOrder::One(c0) => {
                let bytes = rows
                    .len()
                    .saturating_mul(size_of::<(u64, u32)>())
                    .saturating_mul(scratch_factor);
                if packed_scratch.try_resize(bytes).is_ok() {
                    let mut buf = Vec::with_capacity(rows.len());
                    for &r in rows.iter() {
                        buf.push((c0.key(r as usize), r));
                    }
                    return order_partition_packed(rows, buf, bound_func, limit, peers, workers);
                }
            }
            PackedOrder::Two(c0, c1) => {
                let bytes = rows
                    .len()
                    .saturating_mul(size_of::<((u64, u64), u32)>())
                    .saturating_mul(scratch_factor);
                if packed_scratch.try_resize(bytes).is_ok() {
                    let mut buf = Vec::with_capacity(rows.len());
                    for &r in rows.iter() {
                        let ru = r as usize;
                        buf.push(((c0.key(ru), c1.key(ru)), r));
                    }
                    return order_partition_packed(rows, buf, bound_func, limit, peers, workers);
                }
            }
        }
    }
    let mut len = rows.len();
    let total_order = |a: &u32, b: &u32| compare(*a as usize, *b as usize).then_with(|| a.cmp(b));
    // The Kth row bounds RANK as well as ROW_NUMBER. RANK retains every peer
    // of that boundary. DENSE_RANK instead stops after K distinct keys.
    if let Some(k) = limit.filter(|k| *k > 0 && *k < rows.len())
        && matches!(bound_func, Some(WindowFunc::Rank | WindowFunc::RowNumber))
    {
        let (_, boundary, _) = rows.select_nth_unstable_by(k - 1, total_order);
        let boundary = *boundary as usize;
        if bound_func == Some(WindowFunc::RowNumber) {
            len = k;
        } else {
            let mut kept = 0;
            for pos in 0..rows.len() {
                if compare(rows[pos] as usize, boundary).is_le() {
                    rows.swap(kept, pos);
                    kept += 1;
                }
            }
            len = kept;
        }
    }
    let rows = &mut rows[..len];
    if !first.order_by.is_empty() || limit.is_some() {
        super::ordering::sort_row_indices(rows, workers, total_order);
    }
    peers.clear();
    let mut pos = 0;
    while pos < rows.len() {
        if bound_func == Some(WindowFunc::DenseRank) && limit.is_some_and(|k| peers.len() >= k) {
            len = pos;
            break;
        }
        let start = pos;
        pos += 1;
        while pos < rows.len()
            && compare(rows[start] as usize, rows[pos] as usize) == Ordering::Equal
        {
            pos += 1;
        }
        peers.push(start..pos);
    }

    len
}

// Return a clamped, half-open endpoint. Apply the exclusive-end adjustment
// before clamping so a frame entirely before the partition stays empty.
fn endpoint(bound: Bound, row: usize, peer: usize, len: usize, end: bool, range: bool) -> usize {
    let adjust = usize::from(end);
    match bound {
        Bound::UnboundedPreceding => 0,
        Bound::UnboundedFollowing => len,
        Bound::RangePreceding(_) | Bound::RangeFollowing(_) => unreachable!("numeric RANGE"),
        Bound::CurrentRow if range => peer,
        Bound::CurrentRow => row + adjust,
        Bound::Preceding(n) => {
            (row + adjust).saturating_sub(usize::try_from(n).unwrap_or(usize::MAX))
        }
        Bound::Following(n) => (row + adjust)
            .saturating_add(usize::try_from(n).unwrap_or(usize::MAX))
            .min(len),
    }
}

#[cfg(test)]
mod prefilter_tests {
    use std::collections::BTreeMap;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::SortExpr;
    use goose_ir::col;

    use super::*;

    fn rows_multiset(batches: &[RowVector]) -> BTreeMap<String, usize> {
        let mut counts = BTreeMap::new();
        for b in batches {
            for r in 0..b.num_rows {
                let row = (0..b.columns.len())
                    .map(|c| format!("{:?}", b.columns[c].get_scalar(r)))
                    .collect::<Vec<_>>()
                    .join("|");
                *counts.entry(row).or_insert(0) += 1;
            }
        }
        counts
    }

    #[test]
    fn independent_window_keys_use_driver_pool_and_report_errors_in_key_order() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;
        use goose_ir::cast;
        use goose_ir::lit;

        let pool = MorselThreadPool::new(4);
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Int64(0),
                16_384,
            ))],
        )
        .unwrap();
        assert_eq!(
            MorselThreadPool::effective_workers(batch.num_rows, 16, 4),
            1
        );
        let expr = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![
                col("d").add(lit(1_i64)),
                binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
            ],
            order_by: vec![
                SortExpr::new(cast(lit("bad"), DataType::Int64), true, false),
                SortExpr::new(col("d"), true, true),
            ],
            filter: None,
            frame: None,
            output_name: "rn".into(),
            data_type: DataType::Int64,
        };
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let keys = WindowKeys::default();
        let err = keys
            .evaluate(
                &expr,
                Some((&pool, 4)),
                |index| {
                    assert!(crate::pool::current_pipeline_driver().is_some());
                    calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    keys.eval_one(&expr, index, &batch)
                },
                |_| Ok(()),
            )
            .unwrap_err();
        assert_eq!(calls.into_inner(), 4);
        assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);
    }

    #[test]
    fn bounded_window_keys_evaluate_sequentially_and_admit_incrementally() {
        use goose_ir::ScalarFunc;
        use goose_ir::cast;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let values = vec![ScalarValue::Utf8("abcd".to_owned()); 4_096];
        let batch = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
            )],
        )
        .unwrap();
        let repeat = |n: i64| scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(n)]);
        let len_repeat = |n: i64| scalar_fn(ScalarFunc::Length, vec![repeat(n)]);
        let expr = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![
                SortExpr::new(len_repeat(383), true, false),
                SortExpr::new(len_repeat(384), true, false),
            ],
            filter: None,
            frame: None,
            output_name: "rn".into(),
            data_type: DataType::Int64,
        };
        let mem = MemoryPool::new(8 << 20);
        let mut charge = MemoryReservation::new(Some(mem.clone()), "Window keys");
        let programs = WindowKeys::default();
        let (keys, ordering) = programs
            .evaluate(
                &expr,
                None,
                |index| programs.eval_one(&expr, index, &batch),
                |column| {
                    let mut bytes = 0usize;
                    column.visit_allocations(&mut |_, b| bytes += b);
                    charge.try_grow(bytes)
                },
            )
            .unwrap();
        assert!(keys.is_empty() && ordering.len() == 2);
        assert_eq!(ordering[0].get_scalar(0), ScalarValue::Int32(1532));
        assert_eq!(ordering[1].get_scalar(0), ScalarValue::Int32(1536));
        assert!(
            programs
                .get(&expr)
                .iter()
                .all(|key| key.compiled().unwrap().len() == 1)
        );
        drop(ordering);
        charge.clear();

        // When key 0's output fills the tight pool, key 1 is rejected before key 2 runs.
        let tight = MemoryPool::new(2 << 20);
        let mut tight_charge = MemoryReservation::new(Some(tight.clone()), "Window keys");
        let oom_expr = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![
                SortExpr::new(repeat(100), true, false),
                SortExpr::new(repeat(101), true, false),
                SortExpr::new(cast(lit("bad"), DataType::Int64), true, false),
            ],
            filter: None,
            frame: None,
            output_name: "rn".into(),
            data_type: DataType::Int64,
        };
        let oom_programs = WindowKeys::default();
        let err = oom_programs
            .evaluate(
                &oom_expr,
                None,
                |index| oom_programs.eval_one(&oom_expr, index, &batch),
                |column| {
                    let mut bytes = 0usize;
                    column.visit_allocations(&mut |_, b| bytes += b);
                    tight_charge.try_grow(bytes)
                },
            )
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert!(oom_programs.get(&oom_expr)[2].compiled().is_none());
        drop(tight_charge);
        assert_eq!(tight.reserved_bytes(), 0);

        // Rank prefilter also admits keys incrementally and abandons prefiltering before key 2
        // runs.
        let prefilter_pool = MemoryPool::new(2 << 20);
        let prefilter_programs = WindowKeys::default();
        let reduced = prefilter_with_keys(
            std::slice::from_ref(&batch),
            (&oom_expr, &prefilter_programs),
            std::slice::from_ref(&oom_expr),
            1,
            WindowFunc::RowNumber,
            1,
            Some(&prefilter_pool),
        )
        .unwrap();
        assert!(reduced.is_none());
        assert!(prefilter_programs.get(&oom_expr)[2].compiled().is_none());
        drop(prefilter_programs);
        assert_eq!(prefilter_pool.reserved_bytes(), 0);
    }

    #[test]
    fn masked_chunks_and_untyped_nulls_include_flattened_storage() {
        let mask = goose_vector::Bitmap::from_bools(&[true, false]);
        let parts: Vec<_> = (0..8)
            .map(|_| {
                Arc::new(
                    Vector::new_constant(ScalarValue::Utf8("x".repeat(1 << 20)), 2)
                        .with_active_rows(Some(&mask))
                        .unwrap(),
                )
            })
            .collect();
        // Distinct unmasked broadcasts still copy their payloads during concat;
        // masked broadcasts are single-layer FlatVector dictionaries whose backing buffers are
        // shared.
        let unmasked: Vec<_> = (0..8)
            .map(|i| {
                Arc::new(Vector::new_constant(
                    ScalarValue::Utf8(format!("{i}{}", "x".repeat(1 << 20))),
                    2,
                ))
            })
            .collect();
        assert!(concat_workspace_bytes(&unmasked) >= 8 << 20);
        assert!(concat_workspace_bytes(&parts) < 1 << 20);
        assert!(flatten_workspace_bytes(&Vector::new_null(DataType::Null, 262_144)) >= 4 << 20);
    }

    #[test]
    fn flatten_admits_sanitized_codes_and_validity() {
        let base = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)])
            .unwrap()
            .to_flat();
        let clean = Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::new(base.clone()),
            indices: goose_vector::AlignedBuffer::new_filled(0, 1024),
            nulls: Some(goose_vector::Bitmap::new_all_set(1024)),
        });
        let oob = Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::new(base),
            indices: goose_vector::AlignedBuffer::new_filled(u32::MAX, 1024),
            nulls: Some(goose_vector::Bitmap::new_all_unset(1024)),
        });
        assert!(flatten_workspace_bytes(&oob) >= flatten_workspace_bytes(&clean) + 4096);
    }

    #[test]
    fn compound_window_keys_and_filters_preserve_bounded_error_order() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;
        use goose_ir::cast;
        use goose_ir::lit;

        let input = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
        ]));
        let batches = [("1", 0), ("bad", 1)].map(|(s, d)| {
            RowVector::new(
                input.clone(),
                vec![
                    Arc::new(Vector::new_constant(s.into(), 16_384)),
                    Arc::new(Vector::new_constant(ScalarValue::Int64(d), 16_384)),
                ],
            )
            .unwrap()
        });
        let key =
            cast(col("s"), DataType::Int64).add(binary(lit(1_i64), BinaryOp::IntDiv, col("d")));
        let exprs = [WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![SortExpr::new(key, true, false)],
            filter: None,
            frame: None,
            output_name: "rn".into(),
            data_type: DataType::Int64,
        }];
        let schema = WindowExpr::stage_schema(&exprs, None, &input).unwrap();
        let config = ExecutionConfig {
            num_drivers: 2,
            ..Default::default()
        };
        let error = execute_batches(&batches, &input, &exprs, None, &schema, &config).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::TypeMismatch);
        let bounded_error = execute_batches_with_pool(
            &batches,
            &input,
            &exprs,
            None,
            &schema,
            &config,
            Some(MemoryPool::new(64 << 20)),
        )
        .unwrap_err();
        assert_eq!(bounded_error.code, goose_ir::ErrorCode::TypeMismatch);
        // Single-driver bounded evaluation must preserve whole-batch error precedence
        // (`TypeMismatch`) matching unbounded single-driver evaluation for compound
        // fallible expressions.
        let single_config = ExecutionConfig {
            num_drivers: 1,
            ..Default::default()
        };
        let single_unbounded =
            execute_batches(&batches, &input, &exprs, None, &schema, &single_config).unwrap_err();
        assert_eq!(single_unbounded.code, goose_ir::ErrorCode::TypeMismatch);
        let single_bounded = execute_batches_with_pool(
            &batches,
            &input,
            &exprs,
            None,
            &schema,
            &single_config,
            Some(MemoryPool::new(64 << 20)),
        )
        .unwrap_err();
        assert_eq!(single_bounded.code, goose_ir::ErrorCode::TypeMismatch);

        let count = [WindowExpr {
            func: WindowFunc::Count,
            order_by: vec![],
            filter: Some(Box::new(binary(
                cast(col("s"), DataType::Int64),
                BinaryOp::Gt,
                binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
            ))),
            ..exprs[0].clone()
        }];
        let count_schema = WindowExpr::stage_schema(&count, None, &input).unwrap();
        for cfg in [&single_config, &config] {
            for pool in [None, Some(MemoryPool::new(64 << 20))] {
                let err = execute_batches_with_pool(
                    &batches,
                    &input,
                    &count,
                    None,
                    &count_schema,
                    cfg,
                    pool,
                )
                .unwrap_err();
                assert_eq!(err.code, goose_ir::ErrorCode::TypeMismatch);
            }
        }

        // Filtered 2-driver compound expression must also match unbounded filtered evaluation
        // (`TypeMismatch`, not `DivisionByZero` from chunk slicing).
        let filt_input = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
            Field::new("keep", DataType::Boolean, false),
        ]));
        let filt_batches: Vec<RowVector> = batches
            .iter()
            .map(|b| {
                RowVector::new(
                    filt_input.clone(),
                    vec![
                        b.column(0).clone(),
                        b.column(1).clone(),
                        Arc::new(Vector::new_constant(ScalarValue::Boolean(true), b.num_rows)),
                    ],
                )
                .unwrap()
            })
            .collect();
        let filt_exprs = [WindowExpr {
            func: WindowFunc::Count,
            args: vec![cast(col("s"), DataType::Int64).add(binary(
                lit(1_i64),
                BinaryOp::IntDiv,
                col("d"),
            ))],
            partition_by: vec![],
            order_by: vec![],
            filter: Some(Box::new(col("keep"))),
            frame: None,
            output_name: "cnt".into(),
            data_type: DataType::Int64,
        }];
        let filt_schema = WindowExpr::stage_schema(&filt_exprs, None, &filt_input).unwrap();
        let filt_unbounded = execute_batches(
            &filt_batches,
            &filt_input,
            &filt_exprs,
            None,
            &filt_schema,
            &config,
        )
        .unwrap_err();
        assert_eq!(filt_unbounded.code, goose_ir::ErrorCode::TypeMismatch);
        let filt_bounded = execute_batches_with_pool(
            &filt_batches,
            &filt_input,
            &filt_exprs,
            None,
            &filt_schema,
            &config,
            Some(MemoryPool::new(64 << 20)),
        )
        .unwrap_err();
        assert_eq!(filt_bounded.code, goose_ir::ErrorCode::TypeMismatch);
    }

    #[test]
    fn computed_window_masks_division_before_ordered_sum() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;
        use goose_ir::lit;

        use crate::expr_eval::eval_expr;
        use crate::expr_eval::eval_expr_with_active;
        use crate::expr_eval::eval_filter;

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let values = [0, 2, 1, 4, 3].map(ScalarValue::Int64);
        let batch = RowVector::new(
            schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &values).unwrap(),
            )],
        )
        .unwrap();
        let mut output = (*schema).clone();
        output.fields.push(Field::new("s", DataType::Int64, true));
        let expr = WindowExpr {
            func: WindowFunc::Sum,
            args: vec![binary(lit(12_i64), BinaryOp::IntDiv, col("x"))],
            partition_by: vec![binary(col("x"), BinaryOp::Mod, lit(2_i64))],
            order_by: vec![SortExpr::new(
                binary(lit(0_i64), BinaryOp::Sub, col("x")),
                true,
                false,
            )],
            filter: Some(Box::new(binary(col("x"), BinaryOp::NotEq, lit(0_i64)))),
            frame: None,
            output_name: "s".into(),
            data_type: DataType::Int64,
        };
        let partition = eval_expr(&expr.partition_by[0], &batch).unwrap();
        let order = eval_expr(&expr.order_by[0].expr, &batch).unwrap();
        let selected = eval_filter(expr.filter.as_ref().unwrap(), &batch).unwrap();
        let arg = eval_expr_with_active(&expr.args[0], &batch, Some(&selected)).unwrap();
        let expected = (0..batch.num_rows)
            .map(|i| {
                let sum = selected
                    .iter_selected()
                    .filter(|&j| {
                        partition.get_scalar(i) == partition.get_scalar(j)
                            && order
                                .get_scalar(j)
                                .partial_cmp(&order.get_scalar(i))
                                .unwrap()
                                .is_le()
                    })
                    .map(|j| match arg.get_scalar(j) {
                        ScalarValue::Int64(n) => n,
                        _ => unreachable!(),
                    })
                    .sum::<i64>();
                (values[i].clone(), ScalarValue::Int64(sum))
            })
            .collect::<goose_ir::hash::TableMap<_, _>>();
        let out = execute_batches(
            &[batch],
            &schema,
            &[expr],
            None,
            &output,
            &ExecutionConfig::default(),
        )
        .unwrap();
        assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), values.len());
        for b in out {
            for i in 0..b.num_rows {
                assert_eq!(
                    b.column(1).get_scalar(i),
                    expected[&b.column(0).get_scalar(i)]
                );
            }
        }
    }

    #[test]
    fn bounded_rank_evaluates_only_selected_rows_and_charges_candidates() {
        let txt_field =
            Field::new("txt", DataType::Utf8, false).with_id(goose_ir::next_column_id());
        let schema = Arc::new(Schema::new(vec![txt_field.clone()]));
        let mut fields = schema.fields.clone();
        fields.push(Field::new("rn", DataType::Int64, false).with_id(goose_ir::next_column_id()));
        let output = Schema::new(fields);
        let exprs = [WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![SortExpr::new(
                goose_ir::cast(goose_ir::col_ref(&txt_field), DataType::Int64),
                true,
                false,
            )],
            frame: None,
            filter: None,
            output_name: "rn".into(),
            data_type: DataType::Int64,
        }];
        let batches: Vec<_> = (0..2)
            .map(|i| {
                let values: Vec<_> = (0..4097)
                    .map(|j| {
                        ScalarValue::Utf8(if j == 0 {
                            "invalid_int".into()
                        } else {
                            (i * 4096 + j).to_string()
                        })
                    })
                    .collect();
                let selected: Vec<_> = (0..values.len()).map(|j| j != 0).collect();
                RowVector::new(
                    schema.clone(),
                    vec![Arc::new(
                        Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
                    )],
                )
                .unwrap()
                .with_selection(goose_vector::SelectivityVector::from_bitmap(
                    goose_vector::Bitmap::from_bools(&selected),
                ))
            })
            .collect();
        let config = ExecutionConfig::default().with_num_drivers(2);
        let out =
            execute_batches_with_pool(&batches, &schema, &exprs, Some(3), &output, &config, None)
                .unwrap();
        let mut values: Vec<_> = out
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.column(0).get_scalar(i).to_string()))
            .collect();
        values.sort();
        assert_eq!(values, ["1", "2", "3"]);

        let dense: Vec<_> = batches.iter().map(RowVector::compact).collect();
        let pool = MemoryPool::new(256);
        let error = execute_batches_with_pool(
            &dense,
            &schema,
            &exprs,
            Some(3),
            &output,
            &config,
            Some(pool.clone()),
        )
        .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert!(error.to_string().contains("WindowExec"));
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn streaming_bounded_rank_prefilter_matches_exact_window_with_ties_and_nulls() {
        let p_field = Field::new("p", DataType::Utf8, true).with_id(goose_ir::next_column_id());
        let o_field =
            Field::new("o", DataType::Decimal(18, 2), true).with_id(goose_ir::next_column_id());
        let payload_field =
            Field::new("payload", DataType::Int32, false).with_id(goose_ir::next_column_id());
        let schema = Arc::new(Schema::new(vec![
            p_field.clone(),
            o_field.clone(),
            payload_field.clone(),
        ]));
        let out_schema = Schema::new(vec![
            p_field.clone(),
            o_field.clone(),
            payload_field,
            Field::new("rk", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]);

        // Build 6 multi-batch chunks with 4 partitions (including NULL), NULL order keys,
        // and heavy ties right on the K=5 boundary.
        let mut batches = Vec::new();
        let mut payload = 0i32;
        for chunk in 0..6usize {
            let mut ps = Vec::with_capacity(64);
            let mut os = Vec::with_capacity(64);
            let mut vals = Vec::with_capacity(64);
            for i in 0..64usize {
                let p = match (chunk + i) % 4 {
                    0 => ScalarValue::Null(DataType::Utf8),
                    1 => ScalarValue::Utf8("cat_short".into()),
                    2 => ScalarValue::Utf8("cat_long_out_of_line_name".into()),
                    _ => ScalarValue::Utf8("cat_other_long_name_xyz".into()),
                };
                // Values include NULL and repeated ties at 100, 90, 80, etc.
                let o = if (chunk * 7 + i) % 13 == 0 {
                    ScalarValue::Null(DataType::Decimal(18, 2))
                } else {
                    let bucket = ((chunk * 17 + i * 3) % 11) as i128 * 10;
                    ScalarValue::Decimal128(bucket, 18, 2)
                };
                ps.push(p);
                os.push(o);
                vals.push(ScalarValue::Int32(payload));
                payload += 1;
            }
            batches.push(
                RowVector::new(
                    schema.clone(),
                    vec![
                        Arc::new(Vector::from_scalars(&DataType::Utf8, &ps).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Decimal(18, 2), &os).unwrap()),
                        Arc::new(Vector::from_scalars(&DataType::Int32, &vals).unwrap()),
                    ],
                )
                .unwrap(),
            );
        }
        let single_batch = vec![concat_batches(schema.clone(), &batches, 1).unwrap()];
        let cfg = ExecutionConfig::default().with_num_drivers(4);

        for (func, asc, nulls_first, with_part) in [
            (WindowFunc::DenseRank, false, false, true),
            (WindowFunc::Rank, false, false, true),
            (WindowFunc::Rank, false, true, true),
            (WindowFunc::Rank, true, true, true),
            (WindowFunc::Rank, true, false, false),
            (WindowFunc::RowNumber, false, false, true),
            (WindowFunc::RowNumber, true, false, false),
        ] {
            let win = WindowExpr {
                func,
                args: vec![],
                partition_by: if with_part {
                    vec![goose_ir::col_ref(&p_field), goose_ir::lit(1i64)]
                } else {
                    vec![]
                },
                order_by: vec![
                    SortExpr::new(goose_ir::col_ref(&o_field), asc, nulls_first),
                    SortExpr::new(goose_ir::col_ref(&p_field), !asc, !nulls_first),
                ],
                frame: None,
                output_name: "rk".into(),
                data_type: DataType::Int64,
                filter: None,
            };
            let exprs = [win];
            let k = 5;

            // Reference: single batch bypasses streaming prefilter.
            let expected =
                execute_batches(&single_batch, &schema, &exprs, Some(k), &out_schema, &cfg)
                    .unwrap();

            // Prefilter directly, verify reduction, then evaluate exact window.
            let prefiltered =
                streaming_bounded_rank_prefilter(&batches, &exprs[0], &exprs, k, func, 4, None)
                    .unwrap()
                    .expect("prefilter should trigger on multi-batch decimal rank/row_number");
            let pre_rows: usize = prefiltered.iter().map(|b| b.num_rows).sum();
            let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
            assert!(
                pre_rows < total_rows,
                "prefilter should discard outranked rows"
            );

            let actual =
                execute_batches(&prefiltered, &schema, &exprs, Some(k), &out_schema, &cfg).unwrap();

            if func != WindowFunc::RowNumber {
                assert_eq!(rows_multiset(&actual), rows_multiset(&expected));
            } else {
                // For ROW_NUMBER with ties, exact payload tie-breaking across drivers can pick any
                // tied peer, so compare (partition, order_key, rank) multisets and total row
                // counts.
                let proj_keys = |bs: &[RowVector]| -> BTreeMap<String, usize> {
                    let mut m = BTreeMap::new();
                    for b in bs {
                        for r in 0..b.num_rows {
                            let k = format!(
                                "{:?}|{:?}|{:?}",
                                b.columns[0].get_scalar(r),
                                b.columns[1].get_scalar(r),
                                b.columns[3].get_scalar(r),
                            );
                            *m.entry(k).or_insert(0) += 1;
                        }
                    }
                    m
                };
                assert_eq!(proj_keys(&actual), proj_keys(&expected));
            }
        }
    }

    #[test]
    fn window_partition_groups_handles_single_int_nulls_and_multi_key_without_global_hashes() {
        let int_col = Vector::from_scalars(
            &DataType::Int32,
            &[
                ScalarValue::Int32(-5),
                ScalarValue::Null(DataType::Int32),
                ScalarValue::Int32(42),
                ScalarValue::Int32(-5),
                ScalarValue::Null(DataType::Int32),
                ScalarValue::Int32(0),
                ScalarValue::Int32(42),
            ],
        )
        .unwrap()
        .to_flat();
        let rows: Vec<u32> = (0..7).collect();
        let (grouped, offsets) = keys::groups(rows.clone(), &[], std::slice::from_ref(&int_col));
        let mut spans: Vec<Vec<u32>> = offsets
            .windows(2)
            .map(|w| {
                let mut s = grouped[w[0]..w[1]].to_vec();
                s.sort_unstable();
                s
            })
            .collect();
        spans.sort();
        assert_eq!(spans, vec![vec![0, 3], vec![1, 4], vec![2, 6], vec![5]]);

        // Multi-key fallback (Int32 + Utf8) with NULLs and duplicates.
        let str_col = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("a".into()),
                ScalarValue::Utf8("b".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("a".into()),
                ScalarValue::Utf8("b".into()),
                ScalarValue::Utf8("c".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
        )
        .unwrap()
        .to_flat();
        let (mg, moff) = keys::groups(rows, &[], &[int_col, str_col]);
        let mut mspans: Vec<Vec<u32>> = moff
            .windows(2)
            .map(|w| {
                let mut s = mg[w[0]..w[1]].to_vec();
                s.sort_unstable();
                s
            })
            .collect();
        mspans.sort();
        assert_eq!(mspans, vec![vec![0, 3], vec![1, 4], vec![2, 6], vec![5]]);

        // Single Int64 extreme values (i64::MIN, i64::MAX, -1, 0) + NULLs + tied ORDER BY
        // across ROWS frame, RANGE frame, and RANK() peer grouping via full WindowExec.
        use goose_ir::WindowFrame;
        let win_schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Int64, true),
            Field::new("o", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let p_vals = vec![
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(-1),
            ScalarValue::Int64(0),
        ];
        // Include duplicate order keys (10, 10) and NULL order keys to test peer grouping.
        let o_vals = vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(5),
            ScalarValue::Int64(1),
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
            ScalarValue::Int64(7),
            ScalarValue::Int64(7),
        ];
        let v_vals = vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
            ScalarValue::Int64(4),
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
            ScalarValue::Int64(100),
            ScalarValue::Int64(200),
            ScalarValue::Int64(400),
            ScalarValue::Int64(9),
            ScalarValue::Int64(8),
        ];
        let batch = RowVector::new(
            Arc::clone(&win_schema),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &p_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &o_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &v_vals).unwrap()),
            ],
        )
        .unwrap();
        let make_win = |func: WindowFunc,
                        args: Vec<Expr>,
                        frame: Option<WindowFrame>,
                        out_name: &str| WindowExpr {
            func,
            args,
            partition_by: vec![col("p")],
            order_by: vec![SortExpr::new(col("o"), true, true)],
            frame,
            output_name: out_name.to_string(),
            data_type: DataType::Int64,
            filter: None,
        };
        let exprs = vec![
            make_win(WindowFunc::Rank, vec![], None, "rk"),
            make_win(WindowFunc::DenseRank, vec![], None, "drk"),
            make_win(
                WindowFunc::Sum,
                vec![col("v")],
                Some(WindowFrame {
                    units: WindowFrameUnits::Range,
                    start: Bound::UnboundedPreceding,
                    end: Bound::CurrentRow,
                }),
                "range_sum",
            ),
            make_win(
                WindowFunc::Sum,
                vec![col("v")],
                Some(WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start: Bound::UnboundedPreceding,
                    end: Bound::CurrentRow,
                }),
                "rows_sum",
            ),
        ];
        let out_schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &win_schema).unwrap());
        let cfg = ExecutionConfig::default().with_num_drivers(4);
        let out = execute_batches(&[batch], &win_schema, &exprs, None, &out_schema, &cfg).unwrap();
        type WinRow = (Option<i64>, Option<i64>, i64, i64, i64, i64, i64);
        let mut got: Vec<WinRow> = Vec::new();
        for b in &out {
            let b = b.compact();
            for r in 0..b.num_rows {
                let opt_i64 = |col_idx: usize| match b.columns[col_idx].get_scalar(r) {
                    ScalarValue::Int64(x) => Some(x),
                    ScalarValue::Null(_) => None,
                    other => panic!("unexpected scalar {other:?}"),
                };
                got.push((
                    opt_i64(0),
                    opt_i64(1),
                    opt_i64(2).unwrap(),
                    opt_i64(3).unwrap(),
                    opt_i64(4).unwrap(),
                    opt_i64(5).unwrap(),
                    opt_i64(6).unwrap(),
                ));
            }
        }
        got.sort();
        // Verify exact partition isolation (i64::MIN, i64::MAX, NULL, -1, 0), tied RANK/DENSE_RANK
        // (1, 1, 3 / 1, 1, 2), RANGE sum including all tied peers (1+2=3, 100+200=300), and ROWS
        // running sum respecting peer tie order.
        let mut expected = vec![
            // NULL partition: o=1 (v=100,200 tied peers -> rk=1, drk=1, range=300), o=2 (v=400 ->
            // rk=3, drk=2, range=700)
            (None, Some(1), 100, 1, 1, 300, 100),
            (None, Some(1), 200, 1, 1, 300, 300),
            (None, Some(2), 400, 3, 2, 700, 700),
            // i64::MIN partition: o=10 (v=1,2 tied -> rk=1, drk=1, range=3), o=20 (v=4 -> rk=3,
            // drk=2, range=7)
            (Some(i64::MIN), Some(10), 1, 1, 1, 3, 1),
            (Some(i64::MIN), Some(10), 2, 1, 1, 3, 3),
            (Some(i64::MIN), Some(20), 4, 3, 2, 7, 7),
            // -1 and 0 partitions isolated
            (Some(-1), Some(7), 9, 1, 1, 9, 9),
            (Some(0), Some(7), 8, 1, 1, 8, 8),
            // i64::MAX partition: NULLS FIRST -> o=NULL (v=10), o=5 (v=20)
            (Some(i64::MAX), None, 10, 1, 1, 10, 10),
            (Some(i64::MAX), Some(5), 20, 2, 2, 30, 30),
        ];
        expected.sort();
        // Note: ROWS running sum within equal-order peers may visit (100,200) or (200,100)
        // depending on sort tie order, so check exact (p, o, rk, drk, range_sum) and verify
        // ROWS sum per partition matches prefix sums of visited peer values.
        let proj = |rows: &[WinRow]| {
            let mut v: Vec<_> = rows
                .iter()
                .map(|&(p, o, val, rk, drk, rsum, _)| (p, o, val, rk, drk, rsum))
                .collect();
            v.sort();
            v
        };
        assert_eq!(proj(&got), proj(&expected));
        // For distinct-order rows, ROWS sum must equal exact RANGE sum.
        for &(p, o, _, _, _, rsum, rows_sum) in &got {
            if matches!(o, None | Some(2 | 5 | 7 | 20)) {
                assert_eq!(rows_sum, rsum, "mismatch for p={p:?} o={o:?}");
            }
        }
    }

    #[test]
    fn packed_order_key_matches_canonical_comparator_across_types_and_directions() {
        use goose_ir::SortExpr;

        let f64_vals = [
            f64::NEG_INFINITY,
            -1e100,
            -1.0,
            -0.0,
            0.0,
            1.0,
            1e100,
            f64::INFINITY,
            f64::from_bits(0xfff8_0000_0000_0001),
            f64::from_bits(0x7ff8_0000_0000_0002),
        ];
        let f64_flat = Vector::from_scalars(
            &DataType::Float64,
            &f64_vals
                .iter()
                .map(|&v| ScalarValue::Float64(v))
                .collect::<Vec<_>>(),
        )
        .unwrap()
        .to_flat();
        let i64_vals = [i64::MIN, -100, -1, 0, 1, 100, i64::MAX];
        let i64_flat = Vector::from_scalars(
            &DataType::Int64,
            &i64_vals
                .iter()
                .map(|&v| ScalarValue::Int64(v))
                .collect::<Vec<_>>(),
        )
        .unwrap()
        .to_flat();
        let u64_vals = [0u64, 1, 1u64 << 63, u64::MAX];
        let u64_flat = Vector::from_scalars(
            &DataType::UInt64,
            &u64_vals
                .iter()
                .map(|&v| ScalarValue::UInt64(v))
                .collect::<Vec<_>>(),
        )
        .unwrap()
        .to_flat();

        for (flat, len) in [
            (&f64_flat, f64_vals.len()),
            (&i64_flat, i64_vals.len()),
            (&u64_flat, u64_vals.len()),
        ] {
            for asc in [true, false] {
                let spec = SortExpr {
                    expr: goose_ir::col("x"),
                    asc,
                    nulls_first: false,
                };
                let cmp = comparator(std::slice::from_ref(flat), &[spec]);
                let packed = PackedCol::from_flat(flat, asc).unwrap();
                for a in 0..len {
                    for b in 0..len {
                        assert_eq!(
                            packed.key(a).cmp(&packed.key(b)),
                            cmp(a, b),
                            "order mismatch asc={asc} a={a} b={b}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn skewed_giant_partition_window_matches_single_threaded_reference() {
        use goose_ir::Field;
        use goose_ir::SortExpr;

        // 20,000 rows where partition 0 carries 12,000 rows (> 50%, triggering heavy-shard
        // intra-shard parallelism and packed 2-key sorting).
        let n = 20_000usize;
        let mut p_vals = Vec::with_capacity(n);
        let mut o1_vals = Vec::with_capacity(n);
        let mut o2_vals = Vec::with_capacity(n);
        let mut amt_vals = Vec::with_capacity(n);
        for i in 0..n {
            let p = if i < 12_000 {
                0
            } else {
                ((i - 12_000) % 63 + 1) as i64
            };
            // Deterministic scrambled timestamps with deliberate ties on o1.
            let o1 = ((i.wrapping_mul(2654435761) >> 16) % 500) as i64;
            let o2 = (n - i) as i64;
            let amt = ((i % 97) as f64) * 1.25 - 40.0;
            p_vals.push(ScalarValue::Int64(p));
            o1_vals.push(ScalarValue::Int64(o1));
            o2_vals.push(ScalarValue::Int64(o2));
            amt_vals.push(ScalarValue::Float64(amt));
        }
        let input_schema = Schema::new(vec![
            Field::new("p", DataType::Int64, false),
            Field::new("o1", DataType::Int64, false),
            Field::new("o2", DataType::Int64, false),
            Field::new("amt", DataType::Float64, false),
        ]);
        let batch = RowVector::new(
            Arc::new(input_schema.clone()),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &p_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &o1_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &o2_vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Float64, &amt_vals).unwrap()),
            ],
        )
        .unwrap();
        let part = vec![goose_ir::col("p")];
        let ord = vec![
            SortExpr {
                expr: goose_ir::col("o1"),
                asc: true,
                nulls_first: false,
            },
            SortExpr {
                expr: goose_ir::col("o2"),
                asc: false,
                nulls_first: false,
            },
        ];
        let exprs = vec![
            WindowExpr {
                func: WindowFunc::RowNumber,
                args: vec![],
                partition_by: part.clone(),
                order_by: ord.clone(),
                frame: None,
                filter: None,
                output_name: "rn".to_string(),
                data_type: DataType::Int64,
            },
            WindowExpr {
                func: WindowFunc::Rank,
                args: vec![],
                partition_by: part.clone(),
                order_by: ord.clone(),
                frame: None,
                filter: None,
                output_name: "rk".to_string(),
                data_type: DataType::Int64,
            },
            WindowExpr {
                func: WindowFunc::Sum,
                args: vec![goose_ir::col("amt")],
                partition_by: part,
                order_by: ord,
                frame: Some(goose_ir::WindowFrame {
                    units: goose_ir::WindowFrameUnits::Rows,
                    start: Bound::UnboundedPreceding,
                    end: Bound::CurrentRow,
                }),
                filter: None,
                output_name: "rsum".to_string(),
                data_type: DataType::Float64,
            },
        ];
        let mut out_fields = input_schema.fields.clone();
        out_fields.push(Field::new("rn", DataType::Int64, false));
        out_fields.push(Field::new("rk", DataType::Int64, false));
        out_fields.push(Field::new("rsum", DataType::Float64, true));
        let out_schema = Schema::new(out_fields);

        let cfg1 = ExecutionConfig {
            num_drivers: 1,
            ..ExecutionConfig::default()
        };
        let cfg4 = ExecutionConfig {
            num_drivers: 4,
            ..ExecutionConfig::default()
        };

        let collect_rows = |batches: Vec<RowVector>| {
            let mut rows = Vec::with_capacity(n);
            for b in batches {
                for r in 0..b.num_rows {
                    let ScalarValue::Int64(p) = b.columns[0].get_scalar(r) else {
                        unreachable!()
                    };
                    let ScalarValue::Int64(o1) = b.columns[1].get_scalar(r) else {
                        unreachable!()
                    };
                    let ScalarValue::Int64(o2) = b.columns[2].get_scalar(r) else {
                        unreachable!()
                    };
                    let ScalarValue::Int64(rn) = b.columns[4].get_scalar(r) else {
                        unreachable!()
                    };
                    let ScalarValue::Int64(rk) = b.columns[5].get_scalar(r) else {
                        unreachable!()
                    };
                    let ScalarValue::Float64(rsum) = b.columns[6].get_scalar(r) else {
                        unreachable!()
                    };
                    rows.push((p, o1, o2, rn, rk, rsum.to_bits()));
                }
            }
            rows.sort_unstable();
            rows
        };

        let ref_rows = collect_rows(
            execute_batches_with_pool(
                std::slice::from_ref(&batch),
                &input_schema,
                &exprs,
                None,
                &out_schema,
                &cfg1,
                None,
            )
            .unwrap(),
        );
        let par_rows = collect_rows(
            execute_batches_with_pool(
                std::slice::from_ref(&batch),
                &input_schema,
                &exprs,
                None,
                &out_schema,
                &cfg4,
                None,
            )
            .unwrap(),
        );
        assert_eq!(ref_rows.len(), n);
        assert_eq!(par_rows, ref_rows);
    }

    #[test]
    fn bounded_window_checks_cancellation_before_retrying_values_and_filters() {
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::Ordering::Relaxed;

        use goose_ir::ScalarFunc;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let input = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let data = vec![ScalarValue::Utf8("x".into()); 256];
        let batch = RowVector::new(
            input.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &data).unwrap(),
            )],
        )
        .unwrap();
        let repeat = scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(65536_i64)]);
        for filter in [false, true] {
            let exprs = [WindowExpr {
                func: WindowFunc::Count,
                args: if filter { vec![] } else { vec![repeat.clone()] },
                filter: filter.then(|| Box::new(goose_ir::is_not_null(repeat.clone()))),
                partition_by: vec![],
                order_by: vec![],
                frame: None,
                data_type: DataType::Int64,
                output_name: "cnt".into(),
            }];
            let schema = WindowExpr::stage_schema(&exprs, None, &input).unwrap();
            let pool = MemoryPool::new(8 << 20);
            let cancelled = AtomicBool::new(false);
            let err = execute_batches_with_cancel(
                std::slice::from_ref(&batch),
                &input,
                &exprs,
                None,
                &schema,
                &ExecutionConfig::default(),
                Some(pool.clone()),
                &|| {
                    if pool.peak_bytes() > 4 << 20 {
                        cancelled.store(true, Relaxed);
                    }
                    if cancelled.load(Relaxed) {
                        exn::bail!(ExecError::cancelled("cancelled during evaluation"));
                    }
                    Ok(())
                },
            )
            .unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }

    #[test]
    fn bounded_window_charges_each_chunk_incrementally_before_concat() {
        use goose_ir::ScalarFunc;
        use goose_ir::lit;
        use goose_ir::scalar_fn;

        let n = 65_536usize;
        let dict_vals: Vec<_> = (0..128_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:04}{}", "x".repeat(124))))
            .collect();
        let dict_vec = Arc::new(
            Vector::from_scalars(&DataType::Utf8, &dict_vals)
                .unwrap()
                .to_flat(),
        );
        let codes: Vec<u32> = (0..n).map(|i| (i % 128) as u32).collect();
        let s_col = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&codes),
            values: dict_vec,
            nulls: None,
        }));
        let input_schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
        let batch = RowVector::new(Arc::new(input_schema.clone()), vec![s_col]).unwrap();
        let exprs = vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)])],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            output_name: "rn".to_owned(),
        }];
        let out_schema = Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("rn", DataType::Int64, false),
        ]);
        let cfg = ExecutionConfig {
            num_drivers: 4,
            ..ExecutionConfig::default()
        };
        let pool = MemoryPool::new(32 << 20);
        let err = execute_batches_with_pool(
            std::slice::from_ref(&batch),
            &input_schema,
            &exprs,
            None,
            &out_schema,
            &cfg,
            Some(pool.clone()),
        )
        .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert!(pool.peak_bytes() <= 32 << 20);
        assert_eq!(pool.reserved_bytes(), 0);

        // Constant 4 KiB string over 65,536 rows flattens with shared payload (~1 MiB, not 257 MiB)
        // and therefore succeeds cleanly under a 32 MiB bounded pool.
        let const_batch = RowVector::new(
            Arc::new(input_schema.clone()),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Utf8("k".repeat(4096)),
                n,
            ))],
        )
        .unwrap();
        let const_exprs = vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col("s")],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            output_name: "rn".to_owned(),
        }];
        let const_pool = MemoryPool::new(32 << 20);
        let const_out = execute_batches_with_pool(
            std::slice::from_ref(&const_batch),
            &input_schema,
            &const_exprs,
            None,
            &out_schema,
            &cfg,
            Some(const_pool.clone()),
        )
        .unwrap();
        let const_rows: usize = const_out.iter().map(|b| b.num_rows).sum();
        assert_eq!(const_rows, n);
        assert!(const_pool.peak_bytes() <= 32 << 20);
        assert_eq!(const_pool.reserved_bytes(), 0);

        // Bounded Window chunks compact referenced dictionaries and preserve dictionary evaluation
        // for `LENGTH(REPEAT(s, 1024))` on 32,768 rows (> 50% density) without 8 GiB amplification.
        let mut wide_dict_vals = Vec::with_capacity(16_385);
        wide_dict_vals.push(ScalarValue::Utf8("z".repeat(512)));
        for i in 1..16_385_u32 {
            wide_dict_vals.push(ScalarValue::Utf8(format!("{i:04}")));
        }
        let wide_dict_vec = Arc::new(
            Vector::from_scalars(&DataType::Utf8, &wide_dict_vals)
                .unwrap()
                .to_flat(),
        );
        let mut wide_codes = vec![0_u32; 16_384];
        wide_codes.extend(1_u32..16_385);
        let wide_batch = RowVector::new(
            Arc::new(input_schema.clone()),
            vec![Arc::new(Vector::Dictionary(
                goose_vector::DictionaryVector {
                    indices: goose_vector::AlignedBuffer::from_slice(&wide_codes),
                    values: wide_dict_vec,
                    nulls: None,
                },
            ))],
        )
        .unwrap();
        let wide_exprs = vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![scalar_fn(
                ScalarFunc::Length,
                vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)])],
            )],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            output_name: "rn".to_owned(),
        }];
        let wide_pool = MemoryPool::new(32 << 20);
        let wide_out = execute_batches_with_pool(
            std::slice::from_ref(&wide_batch),
            &input_schema,
            &wide_exprs,
            None,
            &out_schema,
            &cfg,
            Some(wide_pool.clone()),
        )
        .unwrap();
        let wide_rows: usize = wide_out.iter().map(|b| b.num_rows).sum();
        assert_eq!(wide_rows, 32_768);
        assert!(wide_pool.peak_bytes() <= 32 << 20);
        assert_eq!(wide_pool.reserved_bytes(), 0);

        // Filtered window argument (`FILTER (WHERE keep)`) compacts dictionary against the
        // effective selection so 16,384 repeated rows collapse to 1 active code instead of 8 GiB.
        let keep_vals: Vec<ScalarValue> = (0..32_768)
            .map(|i| ScalarValue::Boolean(i < 16_384))
            .collect();
        let filt_schema = Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("keep", DataType::Boolean, false),
        ]);
        let filt_batch = RowVector::new(
            Arc::new(filt_schema.clone()),
            vec![
                wide_batch.column(0).clone(),
                Arc::new(Vector::from_scalars(&DataType::Boolean, &keep_vals).unwrap()),
            ],
        )
        .unwrap();
        let filt_exprs = vec![WindowExpr {
            func: WindowFunc::Count,
            args: vec![scalar_fn(
                ScalarFunc::Length,
                vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(1024_i64)])],
            )],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: Some(Box::new(col("keep"))),
            data_type: DataType::Int64,
            output_name: "cnt".to_owned(),
        }];
        let filt_out_schema = Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("keep", DataType::Boolean, false),
            Field::new("cnt", DataType::Int64, false),
        ]);
        let filt_pool = MemoryPool::new(16 << 20);
        let filt_out = execute_batches_with_pool(
            std::slice::from_ref(&filt_batch),
            &filt_schema,
            &filt_exprs,
            None,
            &filt_out_schema,
            &cfg,
            Some(filt_pool.clone()),
        )
        .unwrap();
        let filt_rows: usize = filt_out.iter().map(|b| b.num_rows).sum();
        assert_eq!(filt_rows, 32_768);
        assert!(filt_pool.peak_bytes() <= 16 << 20);
        assert_eq!(filt_pool.reserved_bytes(), 0);

        // Filtered window argument with ALL 32,768 rows selected also adaptively slices inside
        // 16 MiB without materializing the 70 MiB whole-batch intermediate.
        let all_keep_vals = vec![ScalarValue::Boolean(true); 32_768];
        let all_filt_batch = RowVector::new(
            Arc::new(filt_schema.clone()),
            vec![
                wide_batch.column(0).clone(),
                Arc::new(Vector::from_scalars(&DataType::Boolean, &all_keep_vals).unwrap()),
            ],
        )
        .unwrap();
        let all_filt_pool = MemoryPool::new(16 << 20);
        let all_filt_out = execute_batches_with_pool(
            std::slice::from_ref(&all_filt_batch),
            &filt_schema,
            &filt_exprs,
            None,
            &filt_out_schema,
            &cfg,
            Some(all_filt_pool.clone()),
        )
        .unwrap();
        let all_filt_rows: usize = all_filt_out.iter().map(|b| b.num_rows).sum();
        assert_eq!(all_filt_rows, 32_768);
        assert!(all_filt_pool.peak_bytes() <= 16 << 20);
        assert_eq!(all_filt_pool.reserved_bytes(), 0);

        // Bounded Window FILTER (WHERE LENGTH(REPEAT(s, n)) > 0) meters live in the kernel
        // and slices 8,192 4-byte rows * 65536 (2 GiB raw) strictly inside an 8 MiB pool.
        let wf_schema = Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]);
        let wf_s: Vec<_> = (0..8192_u32)
            .map(|i| ScalarValue::Utf8(format!("{i:04}")))
            .collect();
        let wf_n = vec![ScalarValue::Int64(65_536); 8192];
        let wf_batch = RowVector::new(
            Arc::new(wf_schema.clone()),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Utf8, &wf_s).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &wf_n).unwrap()),
            ],
        )
        .unwrap();
        let wf_pred = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(ScalarFunc::Repeat, vec![col("s"), col("n")])],
        )
        .gt(lit(0_i32));
        let wf_exprs = vec![WindowExpr {
            func: WindowFunc::Count,
            args: vec![],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: Some(Box::new(wf_pred)),
            data_type: DataType::Int64,
            output_name: "cnt".to_owned(),
        }];
        let wf_out_schema = Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
            Field::new("cnt", DataType::Int64, false),
        ]);
        let wf_pool = MemoryPool::new(8 << 20);
        let wf_out = execute_batches_with_pool(
            std::slice::from_ref(&wf_batch),
            &wf_schema,
            &wf_exprs,
            None,
            &wf_out_schema,
            &cfg,
            Some(wf_pool.clone()),
        )
        .unwrap();
        assert_eq!(wf_out[0].column(2).get_scalar(0), ScalarValue::Int64(8192));
        assert!(wf_pool.peak_bytes() <= 8 << 20);
        assert_eq!(wf_pool.reserved_bytes(), 0);
    }
}
