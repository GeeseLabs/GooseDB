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

//! An inner join to a unique grouped integer extremum needs state only for
//! keys present in the other input. Both exchanges have finished producing.
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering::Relaxed;

use goose_ir::AggFunc;
use goose_ir::properties::direct_slot;
use goose_vector::MutableBuffer;

use super::super::*;
use super::FlatVector;
use super::MutableBitmap;
use super::SelectivityVector;
use super::groups::WitnessGroups;
use super::groups::WitnessSlotValue;
use super::integer;
use crate::planner::BuildSide;

// Bound each hash slot to a cache line, including its key. The presence
// bit is independent from NULL validity: an all-NULL group still joins.
const LANES: usize = 4;
const PRESENT: u8 = 1 << LANES;
struct State {
    values: [AtomicI64; LANES],
    flags: AtomicU8,
}

impl WitnessSlotValue for State {
    fn empty() -> Self {
        Self {
            values: [const { AtomicI64::new(i64::MAX) }; LANES],
            flags: AtomicU8::new(0),
        }
    }
}

struct Index {
    groups: WitnessGroups<State>,
    maxima: Vec<bool>,
    _charge: MemoryReservation,
}

impl Index {
    fn observe(&self, batch: &RowVector) {
        let keys = batch.column(0);
        for row in batch.active_indices() {
            let Some(slot) = integer(keys, row).and_then(|key| self.groups.get(&key)) else {
                continue;
            };
            let mut flags = PRESENT;
            for (i, &max) in self.maxima.iter().enumerate() {
                if let Some(v) = integer(batch.column(i + 1), row) {
                    // Bitwise complement reverses the entire signed order,
                    // including both endpoints. Readers start after all writers finish.
                    slot.values[i].fetch_min(if max { !v } else { v }, Relaxed);
                    flags |= 1 << i;
                }
            }
            slot.flags.fetch_or(flags, Relaxed);
        }
    }
}

pub(in crate::engine) struct Join {
    index: Index,
    key: usize,
    schema: Arc<Schema>,
    right: ExecutionProfileNode,
    pub(in crate::engine) metrics: Arc<OperatorMetrics>,
}

impl Join {
    pub(in crate::engine) fn profile(&self, left: ExecutionProfileNode) -> ExecutionProfileNode {
        ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: self.metrics.join_id,
                ..Default::default()
            },
            operator: format!(
                "HashJoinExec (Inner, candidate extrema, keys={})",
                self.index.groups.len()
            ),
            metrics: self.metrics.snapshot(),
            children: vec![left, self.right.clone()],
        }
    }

    pub(in crate::engine) fn emit(
        &self,
        mut batch: RowVector,
        scratch: &mut MemoryReservation,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let t = Instant::now();
        let n = batch.num_rows;
        let width = self.index.maxima.len();
        scratch.try_grow(
            n.saturating_mul(size_of::<Option<&State>>() + width * size_of::<i64>())
                .saturating_add((width + 1) * n.div_ceil(64) * size_of::<u64>()),
        )?;
        let mut keep = MutableBitmap::with_capacity(n);
        let keys = batch.column(self.key);
        let slots: Vec<_> = (0..n)
            .map(|r| {
                let s = integer(keys, r)
                    .and_then(|k| self.index.groups.get(&k))
                    .filter(|s| s.flags.load(Relaxed) & PRESENT != 0);
                keep.push(
                    s.is_some()
                        && batch
                            .selection
                            .as_ref()
                            .is_none_or(|sel| sel.is_selected(r)),
                );
                s
            })
            .collect();
        self.metrics.add_rows_in(batch.active_rows() as u64);
        self.metrics.add_batches_in(1);
        batch.columns.push(keys.clone());
        for (i, &max) in self.index.maxima.iter().enumerate() {
            let mut valid = MutableBitmap::with_capacity(n);
            let mut lane = |s: Option<&State>| {
                let val = s
                    .filter(|s| s.flags.load(Relaxed) & (1 << i) != 0)
                    .map(|s| s.values[i].load(Relaxed));
                valid.push(val.is_some());
                val.map_or(0, |v| if max { !v } else { v })
            };
            let col = if self.schema.field(batch.columns.len()).data_type == DataType::Int32 {
                let mut values = MutableBuffer::with_capacity(n);
                for &s in &slots {
                    values.push(lane(s) as i32);
                }
                FlatVector::Int32 {
                    values: values.freeze(),
                    nulls: Some(valid.freeze()),
                }
            } else {
                let mut values = MutableBuffer::with_capacity(n);
                for &s in &slots {
                    values.push(lane(s));
                }
                FlatVector::Int64 {
                    values: values.freeze(),
                    nulls: Some(valid.freeze()),
                }
            };
            batch.columns.push(Arc::new(Vector::Flat(col)));
        }
        batch.schema = self.schema.clone();
        batch = batch.with_selection(SelectivityVector::from_bitmap(keep.freeze()));
        let active = batch.active_rows();
        if active > 0 {
            self.metrics.add_rows_out(active as u64);
            self.metrics.add_batches_out(1);
        }
        self.metrics.add_wall_ns(t.elapsed().as_nanos() as u64);
        Ok((active > 0).then_some(batch))
    }
}

type Built = (PipelineSource<'static>, Option<StreamStep>);

pub(in crate::engine) fn try_build(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<Built>, ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type: JoinType::Inner,
        on,
        null_equals_null,
        filter: None,
        build_side: BuildSide::Right,
        schema,
        output_projection: None,
    } = plan
    else {
        return Ok(None);
    };
    let PhysicalPlan::ExchangeSource {
        exchange_id: a,
        schema: lhs,
        ..
    } = left.as_ref()
    else {
        return Ok(None);
    };
    let PhysicalPlan::HashAgg {
        input,
        group_exprs,
        aggr_exprs,
        mode: HashAggMode::Final,
        default_groups,
        schema: rhs,
        ..
    } = right.as_ref()
    else {
        return Ok(None);
    };
    let PhysicalPlan::ExchangeSource {
        exchange_id: b,
        schema: partial,
        ..
    } = input.as_ref()
    else {
        return Ok(None);
    };
    let ([(l, r)], [group]) = (on.as_slice(), group_exprs.as_slice()) else {
        return Ok(None);
    };
    let Some(key) = direct_slot(l, lhs) else {
        return Ok(None);
    };
    if !ctx
        .paired_exchanges
        .is_some_and(|ids| ids == [*a, *b] || ids == [*b, *a])
        || a == b
        || ctx.spill_runtime.is_none()
        || !default_groups.is_empty()
        || !schema
            .fields
            .iter()
            .zip(lhs.fields.iter().chain(&rhs.fields))
            .all(|(out, col)| out.data_type == col.data_type)
        || null_equals_null.iter().any(|&v| v)
        || !(1..=LANES).contains(&aggr_exprs.len())
        || partial.len() != 1 + aggr_exprs.len()
        || partial.len() != rhs.len()
        || schema.len() != lhs.len() + rhs.len()
        || direct_slot(r, rhs) != Some(0)
        || direct_slot(group, partial) != Some(0)
        || !matches!(lhs.field(key).data_type, DataType::Int32 | DataType::Int64)
        || lhs.field(key).data_type != rhs.field(0).data_type
        || partial.field(0).data_type != rhs.field(0).data_type
    {
        return Ok(None);
    }
    let mut maxima = Vec::new();
    for (i, expr) in aggr_exprs.iter().enumerate() {
        let Expr::Aggregate {
            func,
            distinct: false,
            filter: None,
            order_by,
            data_type,
            args,
        } = expr
        else {
            return Ok(None);
        };
        if !matches!(func, AggFunc::Min | AggFunc::Max)
            || !order_by.is_empty()
            || args.len() != 1
            || !matches!(data_type, DataType::Int32 | DataType::Int64)
            || *data_type != partial.field(i + 1).data_type
            || *data_type != rhs.field(i + 1).data_type
        {
            return Ok(None);
        }
        maxima.push(*func == AggFunc::Max);
    }
    let mut captured = run_streaming_pipeline(left, PipelineSinkKind::Collect, ctx)?;
    let GlobalSinkResult::Batches(batches) = captured.sink_result else {
        unreachable!()
    };
    let metrics = OperatorMetrics::new_join();
    let start = Instant::now();
    let mut groups = WitnessGroups::<State>::default();
    let mut charge = MemoryReservation::new(ctx.memory_pool.clone(), "Candidate extrema index");
    let budget = ctx
        .memory_pool
        .as_ref()
        .map_or(usize::MAX, |p| p.available_bytes() / 4);
    // Replay the entire left input on refusal. The right stream has not
    // been opened, and no output from either plan has been published.
    if let Err(err) = groups.reserve(batches.num_rows(), budget, &mut charge) {
        if err.code != goose_common::ErrorCode::MemoryLimitExceeded {
            return Err(err);
        }
        let disk = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            metrics.clone(),
            "Candidate join fallback",
        )
        .spill_output(true);
        let batches = batches.into_buffer(disk, &|| ctx.check_cancelled())?;
        captured
            .profile
            .metrics
            .merge_spills_from(&metrics.snapshot());
        let source = PipelineSource::replay(batches, lhs.clone(), captured.profile);
        return pipeline::join_materialized_probe(plan, source, None, ctx).map(Some);
    }
    ctx.register_flow_plan(plan, &metrics);
    batches.visit_batches(ctx.memory_pool.as_ref(), |batch| {
        ctx.check_cancelled()?;
        for row in batch.active_indices() {
            if let Some(k) = integer(batch.column(key), row) {
                groups.insert(k, budget, &mut charge)?;
            }
        }
        Ok(())
    })?;
    let index = Index {
        groups,
        maxima,
        _charge: charge,
    };
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    let push = |_: usize, batch: RowVector, _: Option<&mut MemoryReservation>| {
        let t = Instant::now();
        index.observe(&batch);
        metrics.add_rows_in(batch.active_rows() as u64);
        metrics.add_batches_in(1);
        metrics.add_wall_ns(t.elapsed().as_nanos() as u64);
        Ok(())
    };
    let witness = run_streaming_pipeline(
        input,
        PipelineSinkKind::Branch {
            push: &push,
            target: &PipelineSinkKind::Collect,
            done: &|| false,
            flush: &|| Ok(()),
            ordered: false,
        },
        ctx,
    )?;
    let source = PipelineSource::replay(batches, lhs.clone(), captured.profile);
    let step = StreamStep::FinalExtrema(Box::new(Join {
        index,
        key,
        schema: Arc::new(schema.clone()),
        right: witness.profile,
        metrics,
    }));
    Ok(Some((source, Some(step))))
}

#[cfg(test)]
mod tests;
