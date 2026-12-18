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

//! Fused deduplicating probe step for SQL `INTERSECT` and `EXCEPT` (`DISTINCT`).
//!
//! Recognizes `HashAgg(Single, group_by = all join keys, aggs = [])` directly over a
//! residual-free null-safe `LeftSemi` or `LeftAnti` `HashJoin` and deduplicates surviving
//! probe rows inline during the parallel probe phase, avoiding a separate global
//! deduplicating hash aggregate and intermediate materialization.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::GlobalContext;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::hash::TableSet;
use goose_ir::hash::hash_u64;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use parking_lot::Mutex;

use super::ExecutionContext;
use super::grouping::bare_column_index;
use super::pipeline::join_build::BuiltJoin;
use super::pipeline::join_build::build_one_join;
use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::EMPTY_BUCKET;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinProbeScratch;
use crate::planner::BuildSide;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality::plan_base_rows;

const OVERFLOW_SHARDS: usize = 256;
const UNKNOWN_LEFT_OVERFLOW_FLOOR_BYTES: usize = 256 * 1024 * 1024;

fn is_exact_setop_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Boolean
            | DataType::Utf8
            | DataType::Binary
            | DataType::Decimal(..)
    )
}

fn is_existence_int_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int32 | DataType::Date32 | DataType::Int64 | DataType::TimestampMicros
    )
}

#[derive(Default)]
struct OverflowShard {
    set: TableSet<i64>,
    charged: usize,
}

struct ShardedI64Set {
    shards: Box<[Mutex<OverflowShard>]>,
    reservation: Mutex<MemoryReservation>,
}

impl ShardedI64Set {
    fn new(pool: Option<Arc<MemoryPool>>) -> Self {
        let shards = (0..OVERFLOW_SHARDS)
            .map(|_| Mutex::new(OverflowShard::default()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            reservation: Mutex::new(MemoryReservation::new(pool, "SetOpDedupOverflow")),
        }
    }

    fn insert_batch(
        &self,
        candidates: &[(u32, i64)],
        out_bits: &mut MutableBitmap,
    ) -> exn::Result<usize, ExecError> {
        let mut buckets: [Vec<(u32, i64)>; OVERFLOW_SHARDS] = std::array::from_fn(|_| Vec::new());
        for &(row, val) in candidates {
            let shard = (hash_u64(val as u64) as usize) & (OVERFLOW_SHARDS - 1);
            buckets[shard].push((row, val));
        }
        let mut kept = 0usize;
        for (shard_idx, entries) in buckets.iter().enumerate() {
            if entries.is_empty() {
                continue;
            }
            let mut shard = self.shards[shard_idx].lock();
            for &(row, val) in entries {
                if shard.set.insert(val) {
                    out_bits.set(row as usize);
                    kept += 1;
                }
            }
            let needed = shard.set.capacity().saturating_mul(16);
            if needed > shard.charged {
                let delta = needed - shard.charged;
                self.reservation.lock().try_grow(delta)?;
                shard.charged = needed;
            }
        }
        Ok(kept)
    }
}

pub(super) struct MatchedPlan<'a> {
    agg_plan: &'a PhysicalPlan,
    join_plan: &'a PhysicalPlan,
    pub(super) left: &'a PhysicalPlan,
    join_type: JoinType,
    key_slots: Vec<usize>,
    out_left_slots: Vec<usize>,
    identity_output: bool,
    agg_schema: Arc<Schema>,
}

impl<'a> MatchedPlan<'a> {
    pub(super) fn match_plan(plan: &'a PhysicalPlan, ctx: &ExecutionContext<'_>) -> Option<Self> {
        let PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            mode: HashAggMode::Single,
            default_groups,
            schema: agg_schema,
            ..
        } = plan
        else {
            return None;
        };
        if !aggr_exprs.is_empty() || !default_groups.is_empty() || group_exprs.is_empty() {
            return None;
        }
        let PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left,
            right,
            join_type: join_type @ (JoinType::LeftSemi | JoinType::LeftAnti),
            on,
            null_equals_null,
            filter: None,
            schema: join_schema,
            output_projection,
        } = input.as_ref()
        else {
            return None;
        };
        if on.is_empty()
            || null_equals_null.len() != on.len()
            || !null_equals_null.iter().all(|&flag| flag)
        {
            return None;
        }
        if let Some((_, r_idxs)) = output_projection
            && !r_idxs.is_empty()
        {
            return None;
        }

        let left_schema = left.schema();
        let mut out_left_slots = Vec::with_capacity(group_exprs.len());
        let mut out_seen = HashSet::with_capacity(group_exprs.len());
        for expr in group_exprs {
            let join_slot = bare_column_index(expr, join_schema)?;
            let left_slot = match output_projection {
                Some((l_idxs, _)) => *l_idxs.get(join_slot)?,
                None => join_slot,
            };
            if left_slot >= left_schema.len() || !out_seen.insert(left_slot) {
                return None;
            }
            if !is_exact_setop_type(&left_schema.field(left_slot).data_type) {
                return None;
            }
            out_left_slots.push(left_slot);
        }

        let mut key_slots = Vec::with_capacity(on.len());
        let mut key_seen = HashSet::with_capacity(on.len());
        for (l_key, _) in on {
            let slot = bare_column_index(l_key, &left_schema)?;
            if !key_seen.insert(slot) {
                return None;
            }
            key_slots.push(slot);
        }
        if key_slots.len() != out_left_slots.len()
            || !out_left_slots.iter().all(|slot| key_seen.contains(slot))
        {
            return None;
        }

        if *join_type == JoinType::LeftAnti {
            let l_dt = &left_schema.field(key_slots[0]).data_type;
            if key_slots.len() != 1 || !is_existence_int_type(l_dt) {
                return None;
            }
            let right_schema = right.schema();
            let r_dt = on[0].1.data_type(&right_schema).ok()?;
            let compatible = r_dt == *l_dt
                || matches!(
                    (l_dt, &r_dt),
                    (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32)
                );
            if !compatible {
                return None;
            }
        }

        // Guard against tight bounded memory pools when Grace spill is armed so we
        // never scan the build side twice or risk unrecoverable overflow OOM.
        if ctx.spill_runtime.is_some()
            && let Some(pool) = ctx.memory_pool.as_ref().filter(|p| p.is_bounded())
        {
            let avail = pool.available_bytes();
            let right_schema = right.schema();
            let right_est = plan_base_rows(right, ctx.catalog).map(|rows| {
                (rows as usize).saturating_mul(right_schema.nominal_row_bytes().max(8))
            });
            if right_est.is_some_and(|bytes| bytes > avail / 2) {
                return None;
            }
            if *join_type == JoinType::LeftAnti {
                let left_overflow_est = plan_base_rows(left, ctx.catalog)
                    .map_or(UNKNOWN_LEFT_OVERFLOW_FLOOR_BYTES, |rows| {
                        (rows as usize).saturating_mul(16)
                    });
                if left_overflow_est > avail / 4 {
                    return None;
                }
            }
        }

        let identity_output = out_left_slots.len() == left_schema.len()
            && out_left_slots
                .iter()
                .enumerate()
                .all(|(i, &slot)| slot == i);

        Some(Self {
            agg_plan: plan,
            join_plan: input.as_ref(),
            left: left.as_ref(),
            join_type: *join_type,
            key_slots,
            out_left_slots,
            identity_output,
            agg_schema: Arc::new(agg_schema.clone()),
        })
    }
}

enum State {
    Empty,
    SemiNullOnly {
        key_slot: usize,
        null_claimed: AtomicBool,
    },
    SemiBitset {
        key_slot: usize,
        min: i64,
        span: u64,
        words: Vec<AtomicU64>,
        null_unemitted: AtomicBool,
        _reservation: MemoryReservation,
    },
    AntiBitset {
        key_slot: usize,
        min: i64,
        span: u64,
        words: Vec<AtomicU64>,
        null_seen: AtomicBool,
        overflow: OnceLock<ShardedI64Set>,
        _reservation: MemoryReservation,
    },
    SemiLookup {
        table: Arc<HashJoinTable>,
        key_slots: Vec<usize>,
        claimed_build: Vec<AtomicU64>,
        _reservation: MemoryReservation,
    },
    AntiLookupInt {
        table: Arc<HashJoinTable>,
        key_slot: usize,
        null_seen: AtomicBool,
        overflow: ShardedI64Set,
    },
}

pub struct SetOpDedup {
    state: State,
    join_type: JoinType,
    out_left_slots: Vec<usize>,
    identity_output: bool,
    agg_schema: Arc<Schema>,
    pool: Option<Arc<MemoryPool>>,
    pub(super) join_metrics: Arc<OperatorMetrics>,
    pub(super) agg_metrics: Arc<OperatorMetrics>,
    right_profile: ExecutionProfileNode,
}

impl SetOpDedup {
    pub(super) fn try_build<'a>(
        plan: &'a PhysicalPlan,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<Option<(&'a PhysicalPlan, Self)>, ExecError> {
        let Some(matched) = MatchedPlan::match_plan(plan, ctx) else {
            return Ok(None);
        };
        let built = build_one_join(
            matched.join_plan,
            &Default::default(),
            None,
            None,
            Vec::new(),
            true,
            ctx,
        )?;
        let BuiltJoin::Full {
            table,
            right_profile,
            ..
        } = built
        else {
            return Ok(None);
        };

        let join_metrics = Arc::clone(&table.metrics);
        let agg_metrics = OperatorMetrics::new_arc();
        ctx.register_flow_plan(matched.agg_plan, &agg_metrics);

        let state = match matched.join_type {
            JoinType::LeftSemi => match table.index.as_ref() {
                None => State::Empty,
                Some(index) if index.is_empty_storage() => State::Empty,
                Some(index) if index.is_null_only() => State::SemiNullOnly {
                    key_slot: matched.key_slots[0],
                    null_claimed: AtomicBool::new(false),
                },
                Some(index) => {
                    if let Some(view) = index.int_bitset_words() {
                        let min = view.min;
                        let span = view.span;
                        let null_matches = view.null_matches;
                        let bytes = view.words.len().saturating_mul(std::mem::size_of::<u64>());
                        let raw = Arc::clone(view.words);
                        drop(table);
                        let mut reservation =
                            MemoryReservation::new(ctx.memory_pool.clone(), "SetOpDedupBitset");
                        reservation.try_grow(bytes)?;
                        let words: Vec<AtomicU64> = match Arc::try_unwrap(raw) {
                            Ok(vec) => vec.into_iter().map(AtomicU64::new).collect(),
                            Err(arc) => arc.iter().map(|&w| AtomicU64::new(w)).collect(),
                        };
                        State::SemiBitset {
                            key_slot: matched.key_slots[0],
                            min,
                            span,
                            words,
                            null_unemitted: AtomicBool::new(null_matches),
                            _reservation: reservation,
                        }
                    } else {
                        let word_count = index.rows().div_ceil(64);
                        let bytes = word_count.saturating_mul(std::mem::size_of::<u64>());
                        let mut reservation =
                            MemoryReservation::new(ctx.memory_pool.clone(), "SetOpDedupClaimed");
                        reservation.try_grow(bytes)?;
                        let claimed_build = (0..word_count).map(|_| AtomicU64::new(0)).collect();
                        State::SemiLookup {
                            table,
                            key_slots: matched.key_slots,
                            claimed_build,
                            _reservation: reservation,
                        }
                    }
                }
            },
            JoinType::LeftAnti => {
                let key_slot = matched.key_slots[0];
                if let Some(index) = table.index.as_ref()
                    && let Some(view) = index.int_bitset_words()
                {
                    let min = view.min;
                    let span = view.span;
                    let null_matches = view.null_matches;
                    let bytes = view.words.len().saturating_mul(std::mem::size_of::<u64>());
                    let raw = Arc::clone(view.words);
                    drop(table);
                    let mut reservation =
                        MemoryReservation::new(ctx.memory_pool.clone(), "SetOpDedupBitset");
                    reservation.try_grow(bytes)?;
                    let words: Vec<AtomicU64> = match Arc::try_unwrap(raw) {
                        Ok(vec) => vec.into_iter().map(AtomicU64::new).collect(),
                        Err(arc) => arc.iter().map(|&w| AtomicU64::new(w)).collect(),
                    };
                    State::AntiBitset {
                        key_slot,
                        min,
                        span,
                        words,
                        null_seen: AtomicBool::new(null_matches),
                        overflow: OnceLock::new(),
                        _reservation: reservation,
                    }
                } else {
                    State::AntiLookupInt {
                        table,
                        key_slot,
                        null_seen: AtomicBool::new(false),
                        overflow: ShardedI64Set::new(ctx.memory_pool.clone()),
                    }
                }
            }
            _ => unreachable!(),
        };

        Ok(Some((
            matched.left,
            Self {
                state,
                join_type: matched.join_type,
                out_left_slots: matched.out_left_slots,
                identity_output: matched.identity_output,
                agg_schema: matched.agg_schema,
                pool: ctx.memory_pool.clone(),
                join_metrics,
                agg_metrics,
                right_profile,
            },
        )))
    }

    pub(super) fn process_batch(
        &self,
        batch: RowVector,
        scratch: &mut JoinProbeScratch,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let active_in = batch.active_rows();
        self.join_metrics.add_rows_in(active_in as u64);
        self.join_metrics.add_batches_in(1);
        if active_in == 0 {
            return Ok(None);
        }
        let start_ns = GlobalContext::current().monotonic_ns();
        let mut out_bits = MutableBitmap::new_all_unset(batch.num_rows);
        let kept = match &self.state {
            State::Empty => 0,
            State::SemiNullOnly {
                key_slot,
                null_claimed,
            } => {
                if null_claimed.load(Ordering::Relaxed) {
                    0
                } else {
                    let col = &batch.columns[*key_slot];
                    let found = match batch.selection.as_ref() {
                        Some(sel) => sel.iter_selected().find(|&r| col.is_null(r)),
                        None => (0..batch.num_rows).find(|&r| col.is_null(r)),
                    };
                    if let Some(row) = found
                        && !null_claimed.swap(true, Ordering::Relaxed)
                    {
                        out_bits.set(row);
                        1
                    } else {
                        0
                    }
                }
            }
            State::SemiBitset {
                key_slot,
                min,
                span,
                words,
                null_unemitted,
                ..
            } => {
                let col = &batch.columns[*key_slot];
                let owned;
                let flat = match col {
                    Vector::Flat(f) => f,
                    other => {
                        owned = other.to_flat();
                        &owned
                    }
                };
                probe_semi_bitset_dedup(
                    flat,
                    batch.selection.as_ref(),
                    *min,
                    *span,
                    words,
                    null_unemitted,
                    &mut out_bits,
                )
            }
            State::AntiBitset {
                key_slot,
                min,
                span,
                words,
                null_seen,
                overflow,
                ..
            } => {
                let col = &batch.columns[*key_slot];
                let owned;
                let flat = match col {
                    Vector::Flat(f) => f,
                    other => {
                        owned = other.to_flat();
                        &owned
                    }
                };
                let mut overflow_candidates = Vec::new();
                let mut kept = probe_anti_bitset_dedup(
                    flat,
                    batch.selection.as_ref(),
                    *min,
                    *span,
                    words,
                    null_seen,
                    &mut out_bits,
                    &mut overflow_candidates,
                );
                if !overflow_candidates.is_empty() {
                    let set = overflow.get_or_init(|| ShardedI64Set::new(self.pool.clone()));
                    kept += set.insert_batch(&overflow_candidates, &mut out_bits)?;
                }
                kept
            }
            State::SemiLookup {
                table,
                key_slots,
                claimed_build,
                ..
            } => probe_semi_lookup_dedup(
                table,
                &batch,
                key_slots,
                claimed_build,
                scratch,
                &mut out_bits,
            ),
            State::AntiLookupInt {
                table,
                key_slot,
                null_seen,
                overflow,
            } => probe_anti_lookup_int_dedup(
                table,
                &batch,
                *key_slot,
                null_seen,
                overflow,
                scratch,
                &mut out_bits,
            )?,
        };
        let elapsed_ns = GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(start_ns);
        self.join_metrics.add_wall_ns(elapsed_ns);
        if kept == 0 {
            return Ok(None);
        }
        self.join_metrics.add_rows_out(kept as u64);
        self.join_metrics.add_batches_out(1);
        self.agg_metrics.add_rows_in(kept as u64);
        self.agg_metrics.add_batches_in(1);
        self.agg_metrics.add_rows_out(kept as u64);
        self.agg_metrics.add_batches_out(1);

        let num_rows = batch.num_rows;
        let had_sel = batch.selection.is_some();
        let columns = if self.identity_output {
            batch.columns
        } else {
            self.out_left_slots
                .iter()
                .map(|&slot| batch.columns[slot].clone())
                .collect()
        };
        let mut out = RowVector::new(Arc::clone(&self.agg_schema), columns)
            .map_err(ExecError::from_vector)?;
        if kept < num_rows || had_sel {
            out = out.with_selection(SelectivityVector::from_bitmap(out_bits.freeze()));
        }
        Ok(Some(out))
    }

    pub(crate) fn profile(&self, child: ExecutionProfileNode) -> ExecutionProfileNode {
        let join_node = ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: self.join_metrics.join_id,
                ..Default::default()
            },
            operator: format!("HashJoinExec ({}, dedup)", self.join_type),
            metrics: self.join_metrics.snapshot(),
            children: vec![child, self.right_profile.clone()],
        };
        ExecutionProfileNode {
            kind: Kind::HashAgg(AggProfile::Single),
            rf_meta: Default::default(),
            operator: "HashAggExec (Single, fused set-op dedup)".into(),
            metrics: self.agg_metrics.snapshot(),
            children: vec![join_node],
        }
    }
}

#[inline(always)]
fn claim_semi_bit(v: i64, min: i64, span: u64, words: &[AtomicU64]) -> bool {
    let offset = (v as u64).wrapping_sub(min as u64);
    if offset > span {
        return false;
    }
    let word = &words[(offset >> 6) as usize];
    let mask = 1u64 << (offset & 63);
    (word.load(Ordering::Relaxed) & mask) != 0
        && (word.fetch_and(!mask, Ordering::Relaxed) & mask) != 0
}

fn scan_semi_bitset<T: Copy + Into<i64>>(
    values: &[T],
    valid: Option<&Bitmap>,
    sel: Option<&SelectivityVector>,
    (min, span): (i64, u64),
    words: &[AtomicU64],
    null_unemitted: &AtomicBool,
    out_bits: &mut MutableBitmap,
) -> usize {
    let mut kept = 0usize;
    match (sel, valid) {
        (None, None) => {
            for (row, &val) in values.iter().enumerate() {
                if claim_semi_bit(val.into(), min, span, words) {
                    out_bits.set(row);
                    kept += 1;
                }
            }
        }
        (Some(rows), None) => {
            for row in rows.iter_selected() {
                if claim_semi_bit(values[row].into(), min, span, words) {
                    out_bits.set(row);
                    kept += 1;
                }
            }
        }
        (None, Some(valid)) => {
            for (row, &val) in values.iter().enumerate() {
                let emit = if valid.is_set(row) {
                    claim_semi_bit(val.into(), min, span, words)
                } else {
                    null_unemitted.load(Ordering::Relaxed)
                        && null_unemitted.swap(false, Ordering::Relaxed)
                };
                if emit {
                    out_bits.set(row);
                    kept += 1;
                }
            }
        }
        (Some(rows), Some(valid)) => {
            for row in rows.iter_selected() {
                let emit = if valid.is_set(row) {
                    claim_semi_bit(values[row].into(), min, span, words)
                } else {
                    null_unemitted.load(Ordering::Relaxed)
                        && null_unemitted.swap(false, Ordering::Relaxed)
                };
                if emit {
                    out_bits.set(row);
                    kept += 1;
                }
            }
        }
    }
    kept
}

fn probe_semi_bitset_dedup(
    flat: &FlatVector,
    sel: Option<&SelectivityVector>,
    min: i64,
    span: u64,
    words: &[AtomicU64],
    null_unemitted: &AtomicBool,
    out_bits: &mut MutableBitmap,
) -> usize {
    match flat {
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            scan_semi_bitset(
                values.as_slice(),
                nulls.as_ref(),
                sel,
                (min, span),
                words,
                null_unemitted,
                out_bits,
            )
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            scan_semi_bitset(
                values.as_slice(),
                nulls.as_ref(),
                sel,
                (min, span),
                words,
                null_unemitted,
                out_bits,
            )
        }
        _ => unreachable!("verified existence integer key type"),
    }
}

#[inline(always)]
fn claim_anti_bit(
    row: usize,
    v: i64,
    min: i64,
    span: u64,
    words: &[AtomicU64],
    overflow: &mut Vec<(u32, i64)>,
) -> bool {
    let offset = (v as u64).wrapping_sub(min as u64);
    if offset <= span {
        let word = &words[(offset >> 6) as usize];
        let mask = 1u64 << (offset & 63);
        (word.load(Ordering::Relaxed) & mask) == 0
            && (word.fetch_or(mask, Ordering::Relaxed) & mask) == 0
    } else {
        overflow.push((row as u32, v));
        false
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Hot vectorized loop avoids struct indirection across integer widths"
)]
fn scan_anti_bitset<T: Copy + Into<i64>>(
    values: &[T],
    valid: Option<&Bitmap>,
    sel: Option<&SelectivityVector>,
    min: i64,
    span: u64,
    words: &[AtomicU64],
    null_seen: &AtomicBool,
    out_bits: &mut MutableBitmap,
    overflow: &mut Vec<(u32, i64)>,
) -> usize {
    let mut kept = 0usize;
    match (sel, valid) {
        (None, None) => {
            for (row, &val) in values.iter().enumerate() {
                if claim_anti_bit(row, val.into(), min, span, words, overflow) {
                    out_bits.set(row);
                    kept += 1;
                }
            }
        }
        (Some(rows), None) => {
            for row in rows.iter_selected() {
                if claim_anti_bit(row, values[row].into(), min, span, words, overflow) {
                    out_bits.set(row);
                    kept += 1;
                }
            }
        }
        (None, Some(valid)) => {
            for (row, &val) in values.iter().enumerate() {
                let emit = if valid.is_set(row) {
                    claim_anti_bit(row, val.into(), min, span, words, overflow)
                } else {
                    !null_seen.load(Ordering::Relaxed) && !null_seen.swap(true, Ordering::Relaxed)
                };
                if emit {
                    out_bits.set(row);
                    kept += 1;
                }
            }
        }
        (Some(rows), Some(valid)) => {
            for row in rows.iter_selected() {
                let emit = if valid.is_set(row) {
                    claim_anti_bit(row, values[row].into(), min, span, words, overflow)
                } else {
                    !null_seen.load(Ordering::Relaxed) && !null_seen.swap(true, Ordering::Relaxed)
                };
                if emit {
                    out_bits.set(row);
                    kept += 1;
                }
            }
        }
    }
    kept
}

#[expect(
    clippy::too_many_arguments,
    reason = "Dispatches flat integer vector into scan_anti_bitset"
)]
fn probe_anti_bitset_dedup(
    flat: &FlatVector,
    sel: Option<&SelectivityVector>,
    min: i64,
    span: u64,
    words: &[AtomicU64],
    null_seen: &AtomicBool,
    out_bits: &mut MutableBitmap,
    overflow: &mut Vec<(u32, i64)>,
) -> usize {
    match flat {
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            scan_anti_bitset(
                values.as_slice(),
                nulls.as_ref(),
                sel,
                min,
                span,
                words,
                null_seen,
                out_bits,
                overflow,
            )
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            scan_anti_bitset(
                values.as_slice(),
                nulls.as_ref(),
                sel,
                min,
                span,
                words,
                null_seen,
                out_bits,
                overflow,
            )
        }
        _ => unreachable!("verified existence integer key type"),
    }
}

#[inline(always)]
fn claim_build_row(br: u32, claimed_build: &[AtomicU64]) -> bool {
    let word = &claimed_build[(br as usize) >> 6];
    let mask = 1u64 << (br & 63);
    (word.load(Ordering::Relaxed) & mask) == 0
        && (word.fetch_or(mask, Ordering::Relaxed) & mask) == 0
}

fn probe_semi_lookup_dedup(
    table: &HashJoinTable,
    batch: &RowVector,
    key_slots: &[usize],
    claimed_build: &[AtomicU64],
    scratch: &mut JoinProbeScratch,
    out_bits: &mut MutableBitmap,
) -> usize {
    let Some(index) = table.index.as_ref() else {
        return 0;
    };
    let flat: Vec<FlatVector> = key_slots
        .iter()
        .map(|&slot| batch.columns[slot].to_flat())
        .collect();
    let probe = index.probe(
        &flat,
        batch.num_rows,
        (&mut scratch.probe_hashes, &mut scratch.packed_wide),
    );
    let mut kept = 0usize;
    let sel = batch.selection.as_ref();
    if let (Some((build_vals, buckets, links)), Some((probe_vals, valid))) =
        (index.hashed_u64_info(), probe.hashed_u64_slices())
    {
        let mask = buckets.len() - 1;
        let mut check_row = |row: usize| {
            if valid.is_some_and(|v| !v.is_set(row)) {
                return;
            }
            let key = probe_vals[row];
            let mut hit = buckets[hash_u64(key) as usize & mask];
            while hit != EMPTY_BUCKET {
                let i = hit as usize;
                if build_vals[i] == key {
                    if claim_build_row(hit, claimed_build) {
                        out_bits.set(row);
                        kept += 1;
                    }
                    break;
                }
                hit = links[i];
            }
        };
        match sel {
            Some(rows) => {
                for row in rows.iter_selected() {
                    check_row(row);
                }
            }
            None => {
                for row in 0..batch.num_rows {
                    check_row(row);
                }
            }
        }
        return kept;
    }

    let mut check_row = |row: usize| {
        let mut first_match = None;
        probe.visit(row, |br| {
            first_match = Some(br);
            false
        });
        if let Some(br) = first_match
            && claim_build_row(br, claimed_build)
        {
            out_bits.set(row);
            kept += 1;
        }
    };
    match sel {
        Some(rows) => {
            for row in rows.iter_selected() {
                check_row(row);
            }
        }
        None => {
            for row in 0..batch.num_rows {
                check_row(row);
            }
        }
    }
    kept
}

fn probe_anti_lookup_int_dedup(
    table: &HashJoinTable,
    batch: &RowVector,
    key_slot: usize,
    null_seen: &AtomicBool,
    overflow: &ShardedI64Set,
    scratch: &mut JoinProbeScratch,
    out_bits: &mut MutableBitmap,
) -> exn::Result<usize, ExecError> {
    let flat = batch.columns[key_slot].to_flat();
    let probe = table.index.as_ref().map(|index| {
        index.probe(
            std::slice::from_ref(&flat),
            batch.num_rows,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        )
    });
    let mut kept = 0usize;
    let mut candidates = Vec::new();
    let sel = batch.selection.as_ref();

    let packed_u64 = table.index.as_ref().and_then(|index| {
        let (build_vals, buckets, links) = index.hashed_u64_info()?;
        let (probe_vals, valid) = probe.as_ref()?.hashed_u64_slices()?;
        Some((build_vals, buckets, links, probe_vals, valid))
    });

    macro_rules! scan_int {
        ($values:expr, $nulls:expr) => {{
            let valid = $nulls.as_ref();
            if let Some((build_vals, buckets, links, probe_vals, probe_valid)) = packed_u64 {
                let mask = buckets.len() - 1;
                let mut visit_row = |row: usize| {
                    if valid.is_some_and(|v| !v.is_set(row)) {
                        if !null_seen.load(Ordering::Relaxed)
                            && !null_seen.swap(true, Ordering::Relaxed)
                        {
                            out_bits.set(row);
                            kept += 1;
                        }
                        return;
                    }
                    if probe_valid.is_none_or(|v| v.is_set(row)) {
                        let key = probe_vals[row];
                        let mut hit = buckets[hash_u64(key) as usize & mask];
                        while hit != EMPTY_BUCKET {
                            let i = hit as usize;
                            if build_vals[i] == key {
                                return;
                            }
                            hit = links[i];
                        }
                    }
                    candidates.push((row as u32, i64::from($values[row])));
                };
                match sel {
                    Some(rows) => {
                        for row in rows.iter_selected() {
                            visit_row(row);
                        }
                    }
                    None => {
                        for row in 0..batch.num_rows {
                            visit_row(row);
                        }
                    }
                }
            } else {
                let mut visit_row = |row: usize| {
                    if probe.as_ref().is_some_and(|p| p.contains(row)) {
                        return;
                    }
                    if valid.is_some_and(|v| !v.is_set(row)) {
                        if !null_seen.load(Ordering::Relaxed)
                            && !null_seen.swap(true, Ordering::Relaxed)
                        {
                            out_bits.set(row);
                            kept += 1;
                        }
                    } else {
                        candidates.push((row as u32, i64::from($values[row])));
                    }
                };
                match sel {
                    Some(rows) => {
                        for row in rows.iter_selected() {
                            visit_row(row);
                        }
                    }
                    None => {
                        for row in 0..batch.num_rows {
                            visit_row(row);
                        }
                    }
                }
            }
        }};
    }

    match &flat {
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            scan_int!(values.as_slice(), nulls);
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            scan_int!(values.as_slice(), nulls);
        }
        _ => unreachable!("verified existence integer key type"),
    }

    if !candidates.is_empty() {
        kept += overflow.insert_batch(&candidates, out_bits)?;
    }
    Ok(kept)
}
