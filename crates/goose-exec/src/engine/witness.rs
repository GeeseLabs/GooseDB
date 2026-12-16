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

//! Engine pipeline wiring for extrema-based witness joins.

use fastant::Instant;

mod stacked;
#[cfg(test)]
mod tests;

use self::stacked::*;
use super::*;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
pub(super) use crate::operators::witness::CandidateIndex;
pub(super) use crate::operators::witness::CandidateJoin;
#[cfg(test)]
pub(super) use crate::operators::witness::Extrema;
pub(super) use crate::operators::witness::FusedObserve;
pub(super) use crate::operators::witness::NotEqState;
pub(super) use crate::operators::witness::StackedFilterSpec;
#[cfg(test)]
pub(super) use crate::operators::witness::WitnessGroups;
#[cfg(test)]
pub(super) use crate::operators::witness::WitnessTable;
#[cfg(test)]
pub(super) use crate::operators::witness::repeated_probes_favor_exact;
use crate::planner::WitnessSpec as Spec;

pub(super) fn admitted(spec: &Spec, ctx: &ExecutionContext<'_>) -> bool {
    crate::operators::witness::admitted(spec, ctx.spill_runtime.is_some(), ctx.memory_pool.as_ref())
}

pub(super) fn scan_filter_for_plan(
    index: &CandidateIndex,
    right: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    charge: &mut MemoryReservation,
) -> Option<RuntimeFilter> {
    if !index.spec.can_filter_scan || index.len() == 0 {
        return None;
    }
    let (PhysicalPlan::Scan { spec }, name) =
        crate::planner::filter_lineage::origin(right, index.spec.right_key)?
    else {
        return None;
    };
    let source = ctx.catalog.get(&spec.table_name)?;
    let domain = source
        .estimated_distinct_count(&name)
        .unwrap_or(index.spec.witness_rows);
    let schema = right.schema();
    let dt = &schema.field(index.spec.right_key).data_type;
    index.build_scan_filter(&name, dt, domain, ctx.memory_pool.as_ref(), charge)
}

pub(super) fn build(
    plan: &PhysicalPlan,
    spec: Spec,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'static>, Option<StreamStep>), ExecError> {
    if let Some(stacked) = match_stacked_witness(plan, spec, ctx) {
        return build_stacked(plan, stacked, ctx);
    }
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        output_projection,
        schema,
        ..
    } = plan
    else {
        unreachable!()
    };
    let left_result = run_streaming_pipeline(left, PipelineSinkKind::Collect, ctx)?;
    let GlobalSinkResult::Batches(batches) = left_result.sink_result else {
        unreachable!()
    };
    let metrics = OperatorMetrics::new_join();
    ctx.register_flow_plan(plan, &metrics);
    let start = Instant::now();
    let actual_rows = batches.num_rows();
    let within_ratio = actual_rows as u64 <= spec.witness_rows / 4;
    let index = if within_ratio {
        CandidateIndex::create(
            spec,
            None,
            &batches,
            ctx.memory_pool.as_ref(),
            &|| ctx.check_cancelled(),
            Arc::clone(&metrics),
        )?
    } else {
        None
    };
    // The full hash build normally runs before any probe batches are held. Preserve
    // that headroom on fallback, without re-opening an exchange or one-shot scan.
    let batches = if index.is_none() && ctx.spill_runtime.is_some() && ctx.memory_pool.is_some() {
        let disk = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            Arc::clone(&metrics),
            "Candidate join fallback",
        )
        .spill_output(true);
        batches.into_buffer(disk, &|| ctx.check_cancelled())?
    } else {
        batches
    };
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    let profile = if index.is_none() {
        metrics.add_rows_out(batches.num_rows() as u64);
        metrics.add_batches_out(batches.num_batches() as u64);
        ExecutionProfileNode {
            kind: Kind::Other,
            rf_meta: Default::default(),
            operator: format!(
                "CandidateReplay (regular join fallback, reason={})",
                if within_ratio {
                    "index headroom"
                } else {
                    "observed row ratio"
                }
            ),
            metrics: metrics.snapshot(),
            children: vec![left_result.profile],
        }
    } else {
        left_result.profile
    };
    let source = PipelineSource::replay(batches, left.schema(), profile);
    let Some(index) = index else {
        return super::pipeline::join_materialized_probe(plan, source, None, ctx);
    };
    let filter_start = Instant::now();
    let mut filter_charge = MemoryReservation::new(ctx.memory_pool.clone(), "RuntimeFilter");
    let filters = scan_filter_for_plan(&index, right, ctx, &mut filter_charge)
        .into_iter()
        .collect();
    metrics.add_wall_ns(filter_start.elapsed().as_nanos() as u64);
    let right_result =
        run_pipeline_with_filters(right, PipelineSinkKind::Witness(&index), ctx, filters)?;
    drop(filter_charge);
    let name = format!(
        "HashJoinExec ({join_type}, candidate extrema, rows={actual_rows}, keys={})",
        index.len()
    );
    Ok((
        source,
        Some(StreamStep::CandidateJoin(Box::new(CandidateJoin::new(
            index,
            *join_type == JoinType::LeftSemi,
            None,
            Arc::new(schema.clone()),
            output_projection.as_ref().map(|(left, _)| left.clone()),
            metrics,
            right_result.profile,
            name,
        )))),
    ))
}
