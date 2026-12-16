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

//! Engine wiring for reversed probe-side membership filtering.

use super::*;
use crate::error::ExecError;
use crate::operators::semi_filter::build_probe_filters;

/// Materialize the small preserved side once. A necessary membership filter on the
/// opposite scan can discard rows even for ANTI because the preserved side is untouched.
pub(super) fn build(
    plan: &PhysicalPlan,
    keys: &[(usize, String)],
    base: u64,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'static>, Option<StreamStep>), ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        on,
        join_type,
        ..
    } = plan
    else {
        unreachable!()
    };
    let (probe, lp) = execute_node_stream(left, ctx, &mut None)?;
    let left_schema = left.schema();
    let right_schema = right.schema();
    let filters = build_probe_filters(
        &probe,
        keys,
        on,
        &left_schema,
        &right_schema,
        base,
        *join_type == JoinType::Inner,
        ctx.config.num_drivers,
        ctx.memory_pool.as_ref(),
        &|| ctx.check_cancelled(),
    )?;
    let source = PipelineSource::replay(probe, left_schema, lp);
    super::pipeline::join_materialized_probe(plan, source, Some(filters), ctx)
}
