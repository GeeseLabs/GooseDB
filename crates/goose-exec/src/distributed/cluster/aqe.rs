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

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::HashMap;

use super::FragmentSources;
use super::SHARED_EXCHANGE;
use super::StageInputPlan;
use super::TcpExecEnv;
use super::exchange_stream::CompletedExchange;
use crate::distributed::DistributedError;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::SkewChunkSlice;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::push_chunk_blocking;
use crate::distributed::transport::restore_exchange_chunks;
use crate::distributed::transport::send_rpc_typed;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

struct SkewSplitCandidate {
    probe_eid: u64,
    build_eids: Vec<u64>,
    bcast_eids: Vec<u64>,
}

fn push_unique(dst: &mut Vec<u64>, eid: u64) {
    if !dst.contains(&eid) {
        dst.push(eid);
    }
}

fn is_left_distributive_join(join_type: goose_ir::JoinType, allow_cross: bool) -> bool {
    matches!(
        join_type,
        goose_ir::JoinType::Inner
            | goose_ir::JoinType::Left
            | goose_ir::JoinType::LeftSemi
            | goose_ir::JoinType::LeftAnti
            | goose_ir::JoinType::LeftMarkIn
    ) || (allow_cross && join_type == goose_ir::JoinType::Cross)
}

fn is_right_distributive_broadcast_join(join_type: goose_ir::JoinType) -> bool {
    matches!(
        join_type,
        goose_ir::JoinType::Inner
            | goose_ir::JoinType::Right
            | goose_ir::JoinType::RightSemi
            | goose_ir::JoinType::Cross
    )
}

/// Returns every broadcast exchange backing `plan` when the entire subtree depends solely on
/// replicated broadcast exchanges (so every worker evaluates the exact same full relation).
fn try_collect_broadcast_subtree(
    plan: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
) -> Option<Vec<u64>> {
    #[stacksafe::stacksafe]
    fn collect(
        plan: &PhysicalPlan,
        completed: &HashMap<u64, CompletedExchange>,
        out: &mut Vec<u64>,
    ) -> bool {
        match plan {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                let Some(ce) = completed.get(exchange_id) else {
                    return false;
                };
                if !ce.is_broadcast {
                    return false;
                }
                push_unique(out, *exchange_id);
                true
            }
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Unnest { input, .. }
            | PhysicalPlan::Expand { input, .. }
            | PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::TopN { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::HashAgg { input, .. }
            | PhysicalPlan::Distinct { input, .. }
            | PhysicalPlan::Window { input, .. } => collect(input, completed, out),
            PhysicalPlan::HashJoin { left, right, .. }
            | PhysicalPlan::AsofJoin { left, right, .. } => {
                collect(left, completed, out) && collect(right, completed, out)
            }
            PhysicalPlan::Union { inputs, .. } | PhysicalPlan::SetOperation { inputs, .. } => {
                !inputs.is_empty() && inputs.iter().all(|c| collect(c, completed, out))
            }
            _ => false,
        }
    }

    let mut out = Vec::new();
    collect(plan, completed, &mut out).then_some(out)
}

/// Collects a co-partitioned build subtree whose hash buckets will be replicated identically to
/// every worker participating in a hot probe bucket.
#[stacksafe::stacksafe]
fn collect_replicated_build_subtree(
    plan: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
    build_eids: &mut Vec<u64>,
    bcast_eids: &mut Vec<u64>,
) -> bool {
    match plan {
        PhysicalPlan::ExchangeSource { exchange_id, .. } => {
            let Some(ce) = completed.get(exchange_id) else {
                return false;
            };
            if ce.is_broadcast {
                push_unique(bcast_eids, *exchange_id);
                true
            } else if ce.is_hash {
                push_unique(build_eids, *exchange_id);
                true
            } else {
                false
            }
        }
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Expand { input, .. } => {
            collect_replicated_build_subtree(input, completed, build_eids, bcast_eids)
        }
        PhysicalPlan::HashAgg {
            input,
            mode: HashAggMode::Partial | HashAggMode::RollupPartial(_),
            ..
        }
        | PhysicalPlan::Distinct {
            input,
            partial: true,
        }
        | PhysicalPlan::Window {
            input,
            partial: true,
            ..
        } => collect_replicated_build_subtree(input, completed, build_eids, bcast_eids),
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            on,
            ..
        } => {
            if let Some(r_bcasts) = try_collect_broadcast_subtree(right, completed) {
                if !is_left_distributive_join(*join_type, true) {
                    return false;
                }
                for eid in r_bcasts {
                    push_unique(bcast_eids, eid);
                }
                return collect_replicated_build_subtree(left, completed, build_eids, bcast_eids);
            }
            if let Some(l_bcasts) = try_collect_broadcast_subtree(left, completed) {
                if !is_right_distributive_broadcast_join(*join_type) {
                    return false;
                }
                for eid in l_bcasts {
                    push_unique(bcast_eids, eid);
                }
                return collect_replicated_build_subtree(right, completed, build_eids, bcast_eids);
            }
            !on.is_empty()
                && is_left_distributive_join(*join_type, false)
                && collect_replicated_build_subtree(left, completed, build_eids, bcast_eids)
                && collect_replicated_build_subtree(right, completed, build_eids, bcast_eids)
        }
        _ => false,
    }
}

/// Locates a skew-splittable probe exchange along a partition-independent spine through one or
/// more joins, collecting all co-partitioned hash build exchanges and replicated broadcast
/// exchanges needed to keep every worker's slice semantically exact.
///
/// Operators requiring complete partition ownership (`HashAgg` in `Final`/`Single`/`Rollup`/
/// `RollupPrunedPartial`, global `Distinct`, global `Window`, non-zero `Limit` skip, and
/// `Right`/`Full`/`RightSemi` hash joins) strictly block skew splitting.
fn find_skew_split_candidate(
    plan: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
) -> Option<SkewSplitCandidate> {
    #[stacksafe::stacksafe]
    fn walk(
        plan: &PhysicalPlan,
        completed: &HashMap<u64, CompletedExchange>,
        saw_join: bool,
        build_eids: &mut Vec<u64>,
        bcast_eids: &mut Vec<u64>,
    ) -> Option<u64> {
        match plan {
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Unnest { input, .. }
            | PhysicalPlan::Expand { input, .. } => {
                walk(input, completed, saw_join, build_eids, bcast_eids)
            }
            PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::TopN { input, .. }
            | PhysicalPlan::Sink { input, .. }
            | PhysicalPlan::Limit { input, skip: 0, .. }
            | PhysicalPlan::HashAgg {
                input,
                mode: HashAggMode::Partial | HashAggMode::RollupPartial(_),
                ..
            }
            | PhysicalPlan::Distinct {
                input,
                partial: true,
            }
            | PhysicalPlan::Window {
                input,
                partial: true,
                ..
            } if !saw_join => walk(input, completed, saw_join, build_eids, bcast_eids),
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                on,
                ..
            } => {
                if let Some(r_bcasts) = try_collect_broadcast_subtree(right, completed) {
                    if !is_left_distributive_join(*join_type, true) {
                        return None;
                    }
                    for eid in r_bcasts {
                        push_unique(bcast_eids, eid);
                    }
                    return walk(left, completed, true, build_eids, bcast_eids);
                }
                if let Some(l_bcasts) = try_collect_broadcast_subtree(left, completed) {
                    if !is_right_distributive_broadcast_join(*join_type) {
                        return None;
                    }
                    for eid in l_bcasts {
                        push_unique(bcast_eids, eid);
                    }
                    return walk(right, completed, true, build_eids, bcast_eids);
                }
                if on.is_empty() || !is_left_distributive_join(*join_type, false) {
                    return None;
                }
                let mut r_builds = Vec::new();
                let mut r_bcasts = Vec::new();
                if !collect_replicated_build_subtree(right, completed, &mut r_builds, &mut r_bcasts)
                    || r_builds.is_empty()
                {
                    return None;
                }
                for eid in r_builds {
                    push_unique(build_eids, eid);
                }
                for eid in r_bcasts {
                    push_unique(bcast_eids, eid);
                }
                walk(left, completed, true, build_eids, bcast_eids)
            }
            PhysicalPlan::ExchangeSource { exchange_id, .. } if saw_join => {
                let ce = completed.get(exchange_id)?;
                ce.is_hash.then_some(*exchange_id)
            }
            _ => None,
        }
    }

    let mut build_eids = Vec::new();
    let mut bcast_eids = Vec::new();
    let probe_eid = walk(plan, completed, false, &mut build_eids, &mut bcast_eids)?;
    if build_eids.contains(&probe_eid) || bcast_eids.contains(&probe_eid) {
        return None;
    }
    let mut probe_refs = 0usize;
    plan.visit(&mut |node| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = node
            && *exchange_id == probe_eid
        {
            probe_refs += 1;
        }
    });
    if probe_refs != 1 {
        return None;
    }
    Some(SkewSplitCandidate {
        probe_eid,
        build_eids,
        bcast_eids,
    })
}

/// The exchange that supplies every row of a join input, through row-preserving or
/// row-removing operators only.
fn only_source(mut plan: &PhysicalPlan) -> Option<u64> {
    loop {
        match plan {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => return Some(*exchange_id),
            PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } => {
                plan = input
            }
            _ => return None,
        }
    }
}

/// The exchange that supplies every row of a join input without post-exchange filtering.
fn unfiltered_only_source(mut plan: &PhysicalPlan) -> Option<u64> {
    loop {
        match plan {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => return Some(*exchange_id),
            PhysicalPlan::Project { input, .. } => plan = input,
            _ => return None,
        }
    }
}

/// Whether a hash join reads two committed, co-partitioned hash exchanges whose observed
/// right (build) bytes reach the configured multiple of the left (probe) bytes.
fn build_swap_wanted(
    join: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
    config: &crate::ExecutionConfig,
) -> bool {
    let PhysicalPlan::HashJoin { left, right, .. } = join else {
        return false;
    };
    let (Some(probe_eid), Some(build_eid)) = (only_source(left), unfiltered_only_source(right))
    else {
        return false;
    };
    if probe_eid == build_eid {
        return false;
    }
    let (Some(probe), Some(build)) = (completed.get(&probe_eid), completed.get(&build_eid)) else {
        return false;
    };
    probe.is_hash
        && build.is_hash
        && probe.num_buckets == build.num_buckets
        && build.total_bytes >= config.aqe_swap_build_min_bytes
        && build.total_bytes
            >= probe
                .total_bytes
                .saturating_mul(config.aqe_swap_build_ratio)
}

#[stacksafe::stacksafe]
fn swap_build_sides(
    node: &mut PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
    config: &crate::ExecutionConfig,
) -> u64 {
    if build_swap_wanted(node, completed, config)
        && let Some(swapped) = crate::planner::swap_build_side(node)
    {
        *node = swapped;
        return 1;
    }
    let mut swaps = 0;
    node.for_each_child_mut(|child| swaps += swap_build_sides(child, completed, config));
    swaps
}

/// Reverses each hash join of a stage whose inputs were both committed by earlier stages
/// and whose observed build is much larger than its probe. The decision reads only
/// existing exchange statistics, so it never adds or delays a stage boundary.
pub(super) fn swap_committed_build_sides(
    stage_plan: &PhysicalPlan,
    env: &TcpExecEnv<'_>,
) -> Option<PhysicalPlan> {
    if !env.config.aqe_enabled || env.config.aqe_swap_build_ratio == 0 {
        return None;
    }
    let completed = env.stages.completed_exchanges.lock();
    let mut wanted = false;
    stage_plan.visit(&mut |node| wanted |= build_swap_wanted(node, &completed, env.config));
    if !wanted {
        return None;
    }
    let mut plan = stage_plan.clone();
    let swaps = swap_build_sides(&mut plan, &completed, env.config);
    drop(completed);
    if swaps == 0 {
        return None;
    }
    env.stages.aqe.lock().build_swaps += swaps;
    Some(plan)
}

impl IncomingExchangeSpec {
    /// Bucket ownership is set by the stage planner. Fragment replay attaches
    /// committed runs and producer addresses at the dispatch boundary.
    pub(super) fn assigned(
        exchange_id: u64,
        total_buckets: u16,
        is_broadcast: bool,
        assigned_buckets: Vec<u16>,
    ) -> Self {
        Self {
            exchange_id,
            total_buckets,
            is_broadcast,
            assigned_buckets,
            skew_slices: Vec::new(),
            committed: Vec::new(),
            producer_addrs: Vec::new(),
        }
    }
}

fn build_default_stage_inputs(
    source_eids: &[u64],
    active_workers: usize,
    completed: &HashMap<u64, CompletedExchange>,
) -> StageInputPlan {
    let mut per_worker_specs = vec![Vec::new(); active_workers];
    for &eid in source_eids {
        let Some(ce) = completed.get(&eid) else {
            continue;
        };
        for (w, worker_specs) in per_worker_specs.iter_mut().enumerate() {
            let (total, buckets) = if ce.is_broadcast {
                (1, ce.broadcast_buckets.clone())
            } else if ce.is_single {
                (1, if w == 0 { vec![0] } else { Vec::new() })
            } else {
                (
                    ce.num_buckets,
                    (0..ce.num_buckets)
                        .filter(|b| usize::from(*b) % active_workers == w)
                        .collect(),
                )
            };
            worker_specs.push(IncomingExchangeSpec::assigned(
                eid,
                total,
                ce.is_broadcast,
                buckets,
            ));
        }
    }
    StageInputPlan {
        reserved_stage: None,
        active_workers,
        per_worker_specs,
    }
}

fn try_plan_skew_split(
    stage_plan: &PhysicalPlan,
    source_eids: &[u64],
    env: &TcpExecEnv<'_>,
    completed: &HashMap<u64, CompletedExchange>,
) -> Option<StageInputPlan> {
    if source_eids.is_empty() {
        return None;
    }
    let candidate = find_skew_split_candidate(stage_plan, completed)?;
    let probe_eid = candidate.probe_eid;
    for &eid in source_eids {
        if eid != probe_eid
            && !candidate.build_eids.contains(&eid)
            && !candidate.bcast_eids.contains(&eid)
        {
            return None;
        }
    }
    let ce_probe = completed.get(&probe_eid)?;
    if !ce_probe.is_hash || !ce_probe.replayable {
        return None;
    }
    let direct = env.shuffle_spec.is_none() && !env.stages.is_object_store_exchange(probe_eid);
    let m = usize::from(ce_probe.num_buckets);
    let n = env.worker_addrs.len();
    if m == 0 || n <= 1 || ce_probe.per_bucket_bytes.len() != m {
        return None;
    }
    let mut build_exchanges = Vec::with_capacity(candidate.build_eids.len());
    for &eid in &candidate.build_eids {
        let ce = completed.get(&eid)?;
        if !ce.is_hash
            || !ce.replayable
            || ce.num_buckets != ce_probe.num_buckets
            || ce.per_bucket_bytes.len() != m
        {
            return None;
        }
        build_exchanges.push((eid, ce));
    }
    let mut bcast_exchanges = Vec::with_capacity(candidate.bcast_eids.len());
    for &eid in &candidate.bcast_eids {
        let ce = completed.get(&eid)?;
        if !ce.is_broadcast {
            return None;
        }
        bcast_exchanges.push((eid, ce));
    }

    let mut nonzero: Vec<u64> = ce_probe
        .per_bucket_bytes
        .iter()
        .copied()
        .filter(|&b| b > 0)
        .collect();
    if nonzero.is_empty() {
        return None;
    }
    nonzero.sort_unstable();
    let median = nonzero[nonzero.len() / 2];
    let replica_budget = env.replication_budget();
    let minimum = env.config.aqe_skew_bucket_min_bytes.min(replica_budget);
    let factor_limit = env.config.aqe_skew_factor.saturating_mul(median.max(1));
    let mut hot_buckets: Vec<u16> = (0..m)
        .filter(|&b| {
            let bytes = ce_probe.per_bucket_bytes[b];
            bytes >= minimum && bytes > factor_limit
        })
        .map(|b| b as u16)
        .collect();
    if hot_buckets.is_empty() {
        return None;
    }
    hot_buckets.sort_by_key(|&b| Reverse(ce_probe.per_bucket_bytes[usize::from(b)]));

    let target = replica_budget.max(1);
    let mut is_hot = vec![false; m];
    let mut worker_load = vec![0u64; n];
    let mut probe_assigned = vec![Vec::<u16>::new(); n];
    let mut probe_slices = vec![Vec::<SkewChunkSlice>::new(); n];
    let mut probe_runs = vec![Vec::new(); n];
    let mut build_assigned = vec![vec![Vec::<u16>::new(); n]; build_exchanges.len()];
    let mut replicated = 0u64;

    for b in hot_buckets {
        let bytes = ce_probe.per_bucket_bytes[usize::from(b)];
        let build_bytes: u64 = build_exchanges.iter().fold(0u64, |acc, (_, ce)| {
            acc.saturating_add(ce.per_bucket_bytes[usize::from(b)])
        });
        let mut k = bytes.div_ceil(target).clamp(2, n as u64) as usize;
        let mut runs = Vec::new();
        if direct {
            runs.extend(ce_probe.committed.iter().filter(|r| r.bucket == b).copied());
            k = k.min(runs.len());
            // Whole producer runs retain their identity across replay and rechunking.
            runs.sort_unstable_by_key(|r| Reverse(r.count));
        }
        // Both transports read the entire build bucket on every additional worker.
        let extra = build_bytes.saturating_mul(k.saturating_sub(1) as u64);
        if k < 2 || extra > replica_budget.saturating_sub(replicated) || extra >= bytes {
            continue;
        }
        replicated += extra;
        is_hot[usize::from(b)] = true;
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&w| (worker_load[w], w));
        let share = bytes.div_ceil(k as u64);
        for (j, &w) in order.iter().take(k).enumerate() {
            if !direct {
                probe_slices[w].push(SkewChunkSlice {
                    bucket_id: b,
                    chunk_offset: j as u16,
                    chunk_stride: k as u16,
                });
            }
            for assigned in &mut build_assigned {
                assigned[w].push(b);
            }
            worker_load[w] = worker_load[w]
                .saturating_add(share)
                .saturating_add(build_bytes);
        }
        for (idx, run) in runs.into_iter().enumerate() {
            probe_runs[order[idx % k]].push(run);
        }
    }
    let hot = is_hot.iter().filter(|hot| **hot).count() as u64;
    if hot == 0 {
        return None;
    }
    let mut counters = env.stages.aqe.lock();
    counters.skew_splits += 1;
    counters.skew_hot_buckets += hot;
    drop(counters);

    let bucket_load = |b: usize| -> u64 {
        build_exchanges
            .iter()
            .fold(ce_probe.per_bucket_bytes[b], |acc, (_, ce)| {
                acc.saturating_add(ce.per_bucket_bytes[b])
            })
    };
    let mut non_hot: Vec<usize> = (0..m).filter(|&b| !is_hot[b]).collect();
    non_hot.sort_by_key(|&b| (Reverse(bucket_load(b)), b));
    for b in non_hot {
        let w = (0..n)
            .min_by_key(|&idx| (worker_load[idx], idx))
            .unwrap_or(0);
        let load = bucket_load(b);
        worker_load[w] = worker_load[w].saturating_add(load);
        probe_assigned[w].push(b as u16);
        for assigned in &mut build_assigned {
            assigned[w].push(b as u16);
        }
    }

    let bcast_specs: Vec<IncomingExchangeSpec> = bcast_exchanges
        .iter()
        .map(|&(eid, ce)| {
            IncomingExchangeSpec::assigned(eid, 1, true, ce.broadcast_buckets.clone())
        })
        .collect();
    let mut per_worker_specs = Vec::with_capacity(n);
    for w in 0..n {
        probe_assigned[w].sort_unstable();
        let mut probe = IncomingExchangeSpec::assigned(
            probe_eid,
            ce_probe.num_buckets,
            false,
            std::mem::take(&mut probe_assigned[w]),
        );
        probe.skew_slices = std::mem::take(&mut probe_slices[w]);
        probe.committed = std::mem::take(&mut probe_runs[w]);
        let mut worker_specs = Vec::with_capacity(1 + build_exchanges.len() + bcast_specs.len());
        worker_specs.push(probe);
        for (bi, &(build_eid, ce_build)) in build_exchanges.iter().enumerate() {
            build_assigned[bi][w].sort_unstable();
            worker_specs.push(IncomingExchangeSpec::assigned(
                build_eid,
                ce_build.num_buckets,
                false,
                std::mem::take(&mut build_assigned[bi][w]),
            ));
        }
        worker_specs.extend(bcast_specs.iter().cloned());
        per_worker_specs.push(worker_specs);
    }
    Some(StageInputPlan {
        reserved_stage: None,
        active_workers: n,
        per_worker_specs,
    })
}

type DrainPage = Vec<(u16, Vec<u8>)>;

/// Drains exchange `eid` from each source worker one bounded page at a time, handing each
/// page to `deliver` before taking the next. The coordinator holds at most one page per
/// source, and no reply grows with the size of the exchange.
///
/// The first `TakeExchangeChunks` round completes on every source worker before any page is
/// delivered so that each source has already moved its pre-drain buckets out of `job.exchanges`
/// into `job.draining`; broadcast chunks pushed back during `deliver` then land in the fresh
/// `job.exchanges` slot and cannot be snapshotted and re-broadcast a second time.
fn drain_exchange_pages(
    source_workers: &[usize],
    eid: u64,
    env: &TcpExecEnv<'_>,
    deliver: impl Fn(DrainPage) -> Result<(), DistributedError> + Sync,
) -> Result<(), DistributedError> {
    let take_page = |w: usize| -> Result<(DrainPage, bool), DistributedError> {
        let addr = &env.worker_addrs[w];
        let request = WireMessage::TakeExchangeChunks {
            job_id: env.job_id,
            exchange_id: eid,
            max_bytes: WireMessage::DRAIN_PAGE_BYTES as u64,
        };
        match send_rpc_typed(addr, &request).map_err(|e| (*e).clone())? {
            WireMessage::ExchangeChunks { chunks, more } => Ok((chunks, more)),
            other => Err(DistributedError::transport(format!(
                "Unexpected TakeExchangeChunks response: {other:?}"
            ))),
        }
    };
    let first_pages = env.run_tasks(source_workers, |&w| {
        let (chunks, more) = take_page(w)?;
        Ok((w, chunks, more))
    })?;
    env.run_tasks(first_pages, |(w, mut chunks, mut more)| {
        loop {
            if !chunks.is_empty() {
                deliver(chunks)?;
            }
            if !more {
                return Ok(());
            }
            (chunks, more) = take_page(w)?;
        }
    })?;
    Ok(())
}

fn redistribute_inbox_buckets(
    eid: u64,
    old_owners: &[u16],
    new_owners: &[u16],
    env: &TcpExecEnv<'_>,
) -> Result<(), DistributedError> {
    if old_owners.len() != new_owners.len() {
        return Err(DistributedError::internal(
            "Bucket owner length mismatch during AQE bucket coalescing",
        ));
    }
    let mut workers_to_drain: Vec<usize> = old_owners
        .iter()
        .enumerate()
        .filter_map(|(b, &old_w)| (new_owners[b] != old_w).then_some(usize::from(old_w)))
        .collect();
    workers_to_drain.sort_unstable();
    workers_to_drain.dedup();
    if workers_to_drain.is_empty() {
        return Ok(());
    }
    drain_exchange_pages(&workers_to_drain, eid, env, |page| {
        let mut per_dest: BTreeMap<usize, Vec<(u16, Vec<u8>)>> = BTreeMap::new();
        for (bid, bytes) in page {
            let dst = *new_owners.get(usize::from(bid)).ok_or_else(|| {
                DistributedError::data_corruption("Drained chunk bucket_id out of bounds")
            })?;
            per_dest
                .entry(usize::from(dst))
                .or_default()
                .push((bid, bytes));
        }
        env.run_tasks(per_dest, |(dst, chunks)| {
            restore_exchange_chunks(
                &env.worker_addrs[dst],
                env.job_id,
                eid,
                chunks,
                &env.stages.cancelled,
            )
            .map_err(|e| (*e).clone())
        })?;
        Ok(())
    })
}

fn try_plan_bucket_coalescing(
    source_eids: &[u64],
    env: &TcpExecEnv<'_>,
) -> Result<Option<StageInputPlan>, DistributedError> {
    let mut hash_eids = Vec::new();
    let mut bcast_eids = Vec::new();
    let mut num_buckets: Option<u16> = None;
    {
        let guard = env.stages.completed_exchanges.lock();
        for &eid in source_eids {
            let Some(ce) = guard.get(&eid) else {
                return Ok(None);
            };
            if ce.is_broadcast {
                bcast_eids.push(eid);
            } else if ce.is_hash {
                match num_buckets {
                    None => num_buckets = Some(ce.num_buckets),
                    Some(prev) if prev != ce.num_buckets => return Ok(None),
                    Some(_) => {}
                }
                hash_eids.push(eid);
            } else {
                return Ok(None);
            }
        }
    }
    let Some(m_u16) = num_buckets else {
        return Ok(None);
    };
    let m = usize::from(m_u16);
    if m == 0 || env.worker_addrs.len() <= 1 {
        return Ok(None);
    }

    // Keep room for the operator's build state, output and spill/codec buffers.
    let byte_target = env
        .config
        .aqe_target_stage_bytes_per_worker
        .min(env.memory_limit_bytes.map_or(u64::MAX, |n| n / 4))
        .max(1);
    let row_target = env.config.morsel_size.max(1) as u64;
    let is_object_store =
        |eid: u64| env.shuffle_spec.is_some() || env.stages.is_object_store_exchange(eid);
    let any_object_store = env.shuffle_spec.is_some()
        || hash_eids
            .iter()
            .any(|&eid| env.stages.is_object_store_exchange(eid));
    let mut buckets = vec![(0u64, 0u64); m];
    let mut pushed_bytes = 0u64;
    let mut has_non_replayable_direct = false;
    {
        let guard = env.stages.completed_exchanges.lock();
        for &eid in &hash_eids {
            let ce = &guard[&eid];
            for ((bytes, rows), (&b, &r)) in buckets
                .iter_mut()
                .zip(ce.per_bucket_bytes.iter().zip(&ce.per_bucket_rows))
            {
                *bytes = bytes.saturating_add(b);
                *rows = rows.saturating_add(r);
            }
            if !is_object_store(eid) && !ce.replayable {
                // Reassigning a pushed inbox may drain and repush all its chunks.
                pushed_bytes = pushed_bytes.saturating_add(ce.total_bytes);
                has_non_replayable_direct = true;
            }
        }
    }
    // A narrow or dictionary-encoded bucket can still have many rows to hash.
    // Normalize row work to the byte target so both dimensions guide placement.
    let bucket_work: Vec<u128> = buckets
        .into_iter()
        .map(|(bytes, rows)| {
            u128::from(bytes)
                .max(u128::from(rows) * u128::from(byte_target) / u128::from(row_target))
        })
        .collect();
    let total_work = bucket_work
        .iter()
        .copied()
        .fold(u128::from(pushed_bytes), u128::saturating_add);
    let w_eff = total_work
        .div_ceil(u128::from(byte_target))
        .clamp(1, env.worker_addrs.len() as u128) as usize;
    if (!any_object_store || has_non_replayable_direct) && w_eff == env.worker_addrs.len() {
        return Ok(None);
    }

    let (buckets_for_worker, new_owners) =
        assign_buckets_to_workers(&bucket_work, w_eff, any_object_store);
    if w_eff < env.worker_addrs.len() {
        let mut counters = env.stages.aqe.lock();
        counters.bucket_coalesces += 1;
        counters.coalesced_workers_released += (env.worker_addrs.len() - w_eff) as u64;
    }

    if env.shuffle_spec.is_none() {
        let to_move: Vec<(u64, Vec<u16>)> = {
            let guard = env.stages.completed_exchanges.lock();
            hash_eids
                .iter()
                .filter_map(|&eid| {
                    let ce = &guard[&eid];
                    (!is_object_store(eid) && !ce.replayable && ce.bucket_owners != new_owners)
                        .then(|| (eid, ce.bucket_owners.clone()))
                })
                .collect()
        };
        for (eid, old_owners) in to_move {
            redistribute_inbox_buckets(eid, &old_owners, &new_owners, env)?;
            if let Some(ce) = env.stages.completed_exchanges.lock().get_mut(&eid) {
                ce.bucket_owners = new_owners.clone();
            }
        }
    }

    let mut per_worker_specs = vec![Vec::new(); w_eff];
    let bcast_specs: Vec<IncomingExchangeSpec> = {
        let guard = env.stages.completed_exchanges.lock();
        bcast_eids
            .iter()
            .map(|&eid| {
                IncomingExchangeSpec::assigned(eid, 1, true, guard[&eid].broadcast_buckets.clone())
            })
            .collect()
    };
    for (w, worker_specs) in per_worker_specs.iter_mut().enumerate() {
        for &eid in &hash_eids {
            worker_specs.push(IncomingExchangeSpec::assigned(
                eid,
                m_u16,
                false,
                buckets_for_worker[w].clone(),
            ));
        }
        worker_specs.extend(bcast_specs.iter().cloned());
    }
    Ok(Some(StageInputPlan {
        reserved_stage: None,
        active_workers: w_eff,
        per_worker_specs,
    }))
}

pub(super) fn plan_stage_inputs(
    stage_plan: &PhysicalPlan,
    keep_worker_ring: bool,
    force_single_sink: bool,
    broadcast_output: bool,
    env: &TcpExecEnv<'_>,
) -> Result<StageInputPlan, DistributedError> {
    let mut plan = assign_stage_inputs(
        stage_plan,
        keep_worker_ring,
        force_single_sink,
        broadcast_output,
        env,
    )?;
    attach_committed_runs(
        &mut plan.per_worker_specs,
        &env.stages.completed_exchanges.lock(),
        env.worker_addrs,
    );
    Ok(plan)
}

/// Gives each spec of a replayable exchange the committed runs of its assigned
/// and skew-split buckets, in commit order. A dense bucket mask makes this
/// linear in specs times runs, including broadcast specs that own every bucket.
fn attach_committed_runs(
    per_worker_specs: &mut [Vec<IncomingExchangeSpec>],
    completed: &HashMap<u64, CompletedExchange>,
    producer_addrs: &[String],
) {
    let mut wanted = Vec::new();
    for spec in per_worker_specs.iter_mut().flatten() {
        let Some(exchange) = completed.get(&spec.exchange_id).filter(|e| e.replayable) else {
            continue;
        };
        spec.producer_addrs = producer_addrs.to_vec();
        wanted.clear();
        let buckets = spec.assigned_buckets.iter().copied();
        for bucket in buckets.chain(spec.skew_slices.iter().map(|s| s.bucket_id)) {
            let bucket = usize::from(bucket);
            if bucket >= wanted.len() {
                wanted.resize(bucket + 1, false);
            }
            wanted[bucket] = true;
        }
        spec.committed.extend(
            exchange
                .committed
                .iter()
                .filter(|run| wanted.get(usize::from(run.bucket)) == Some(&true)),
        );
    }
}

/// Upper bound on total estimated resident scan input bytes for collapsing a leaf stage
/// onto a single worker instead of fanning out to the full cluster.
const SMALL_LEAF_STAGE_MAX_BYTES: u64 = 16 * 1024 * 1024;
/// Upper bound on total resident row-count upper bound for single-worker leaf collapse.
const SMALL_LEAF_STAGE_MAX_ROWS: u64 = 256_000;

fn scan_leaf_input_bytes(
    spec: &goose_ir::TableScanSpec,
    source: &dyn goose_vector::TableSource,
) -> Option<u64> {
    let effective_proj = spec.projection.as_ref().map(|cols| {
        if spec.filters.is_empty() {
            return cols.clone();
        }
        let mut refs = std::collections::HashSet::new();
        for f in &spec.filters {
            f.referenced_columns(&mut refs);
        }
        let mut combined = cols.clone();
        combined.extend(refs.iter().filter_map(|name| spec.schema.index_of(name)));
        combined.sort_unstable();
        combined.dedup();
        combined
    });
    source
        .estimated_scan_input_bytes(effective_proj.as_deref(), &spec.filters)
        .or_else(|| source.estimated_size_bytes())
}

/// Returns `true` when a leaf stage only scans small resident-known inputs (e.g., dimension
/// tables, `VALUES`, `EmptyRelation`) and has no sharded exchange inputs or row-multiplying
/// operators, so fanning out across all workers would only waste RPCs and broadcast edges.
fn should_collapse_small_leaf_stage(
    stage_plan: &PhysicalPlan,
    source_eids: &[u64],
    worker_count: usize,
    byte_cap: u64,
    catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    completed: &HashMap<u64, CompletedExchange>,
) -> bool {
    if worker_count <= 1 || byte_cap == 0 || source_eids.iter().any(|id| id & SHARED_EXCHANGE != 0)
    {
        return false;
    }
    let byte_cap = SMALL_LEAF_STAGE_MAX_BYTES.min(byte_cap);
    let mut total_bytes = 0u64;
    let mut total_rows = 0u64;
    for &eid in source_eids {
        let Some(ce) = completed.get(&eid) else {
            return false;
        };
        if !ce.is_broadcast && !ce.is_single {
            return false;
        }
        total_bytes = total_bytes.saturating_add(ce.total_bytes);
        total_rows = total_rows.saturating_add(ce.total_rows);
    }
    if total_bytes > byte_cap || total_rows > SMALL_LEAF_STAGE_MAX_ROWS {
        return false;
    }
    let mut eligible = true;
    stage_plan.visit(&mut |node| {
        if !eligible {
            return;
        }
        match node {
            PhysicalPlan::Sink { .. }
            | PhysicalPlan::Unnest { .. }
            | PhysicalPlan::Expand { .. } => {
                eligible = false;
            }
            PhysicalPlan::HashJoin { join_type, on, .. }
                if matches!(join_type, goose_ir::JoinType::Cross) || on.is_empty() =>
            {
                eligible = false;
            }
            PhysicalPlan::Scan { spec } => {
                let Some(source) = catalog.get(&spec.table_name) else {
                    eligible = false;
                    return;
                };
                let Some(rows) = source.row_count_upper_bound() else {
                    eligible = false;
                    return;
                };
                let Some(bytes) = scan_leaf_input_bytes(spec, source.as_ref()) else {
                    eligible = false;
                    return;
                };
                total_bytes = total_bytes.saturating_add(bytes);
                total_rows = total_rows.saturating_add(rows);
            }
            PhysicalPlan::Values { schema, rows } => {
                let n = rows.len() as u64;
                total_rows = total_rows.saturating_add(n);
                total_bytes =
                    total_bytes.saturating_add(n.saturating_mul(schema.nominal_row_bytes() as u64));
            }
            _ => {}
        }
    });
    eligible && total_bytes <= byte_cap && total_rows <= SMALL_LEAF_STAGE_MAX_ROWS
}

fn assign_stage_inputs(
    stage_plan: &PhysicalPlan,
    keep_worker_ring: bool,
    force_single_sink: bool,
    broadcast_output: bool,
    env: &TcpExecEnv<'_>,
) -> Result<StageInputPlan, DistributedError> {
    let sources = FragmentSources::inspect(stage_plan, env.stages);
    let source_eids = sources.exchanges;
    if force_single_sink || sources.single {
        let guard = env.stages.completed_exchanges.lock();
        return Ok(build_default_stage_inputs(&source_eids, 1, &guard));
    }
    if env.config.aqe_enabled
        && broadcast_output
        && sources.has_leaf
        && !keep_worker_ring
        && env.worker_addrs.len() > 1
    {
        let guard = env.stages.completed_exchanges.lock();
        if should_collapse_small_leaf_stage(
            stage_plan,
            &source_eids,
            env.worker_addrs.len(),
            env.config.aqe_target_stage_bytes_per_worker,
            env.stages.catalog,
            &guard,
        ) {
            env.stages.aqe.lock().small_leaf_collapses += 1;
            return Ok(build_default_stage_inputs(&source_eids, 1, &guard));
        }
    }
    if env.config.aqe_enabled
        && !sources.has_leaf
        && !keep_worker_ring
        && !source_eids.is_empty()
        && !source_eids.iter().any(|id| id & SHARED_EXCHANGE != 0)
    {
        {
            let guard = env.stages.completed_exchanges.lock();
            if let Some(skew) = try_plan_skew_split(stage_plan, &source_eids, env, &guard) {
                return Ok(skew);
            }
        }
        if let Some(coalesced) = try_plan_bucket_coalescing(&source_eids, env)? {
            return Ok(coalesced);
        }
    }

    let guard = env.stages.completed_exchanges.lock();
    Ok(build_default_stage_inputs(
        &source_eids,
        env.worker_addrs.len(),
        &guard,
    ))
}

pub(super) fn promote_exchange_to_broadcast(
    eid: u64,
    env: &TcpExecEnv<'_>,
) -> Result<(), DistributedError> {
    if env
        .stages
        .completed_exchanges
        .lock()
        .get(&eid)
        .is_some_and(|ce| ce.replayable)
    {
        let mut guard = env.stages.completed_exchanges.lock();
        if let Some(ce) = guard.get_mut(&eid) {
            ce.is_broadcast = true;
            ce.is_hash = false;
            ce.broadcast_buckets = (0..ce.num_buckets)
                .filter(|&b| {
                    let idx = usize::from(b);
                    ce.per_bucket_rows.get(idx).copied().unwrap_or(0) > 0
                        || ce.per_bucket_bytes.get(idx).copied().unwrap_or(0) > 0
                })
                .collect();
        }
        return Ok(());
    }

    let mut source_workers: Vec<usize> = {
        let guard = env.stages.completed_exchanges.lock();
        let Some(ce) = guard.get(&eid) else {
            return Ok(());
        };
        ce.bucket_owners.iter().map(|&w| usize::from(w)).collect()
    };
    source_workers.sort_unstable();
    source_workers.dedup();

    // Each drained page is broadcast before the next is taken. Pages come from a snapshot of
    // the source exchange, so the copies pushed back into it are not drained again.
    let drained_any = std::sync::atomic::AtomicBool::new(false);
    drain_exchange_pages(&source_workers, eid, env, |page| {
        drained_any.store(true, std::sync::atomic::Ordering::Relaxed);
        env.run_tasks(env.worker_addrs, |addr| {
            for (_, bytes) in &page {
                push_chunk_blocking(addr, env.job_id, eid, 0, bytes, Some(&env.stages.cancelled))
                    .map_err(|e| (*e).clone())?;
            }
            Ok(())
        })?;
        Ok(())
    })?;

    if let Some(ce) = env.stages.completed_exchanges.lock().get_mut(&eid) {
        ce.is_broadcast = true;
        ce.is_hash = false;
        ce.num_buckets = 1;
        ce.bucket_owners = vec![0];
        ce.broadcast_buckets = if !drained_any.into_inner() {
            Vec::new()
        } else {
            vec![0]
        };
    }
    Ok(())
}

/// Assigns `bucket_work.len()` virtual buckets across `w_eff` workers.
///
/// For object-store shuffles (`prefer_contiguous = true`), keeps contiguous bucket ranges
/// aligned with `OutgoingExchange::for_targets` so each consumer's frames stay adjacent inside
/// packed segments for range coalescing, falling back to LPT bin-packing whenever contiguous
/// blocks would exceed 1.15x the LPT max worker load.
fn assign_buckets_to_workers(
    bucket_work: &[u128],
    w_eff: usize,
    prefer_contiguous: bool,
) -> (Vec<Vec<u16>>, Vec<u16>) {
    let m = bucket_work.len();
    let mut order: Vec<usize> = (0..m).collect();
    order.sort_by_key(|&b| (Reverse(bucket_work[b]), b));
    let mut lpt_loads = vec![0u128; w_eff];
    let mut lpt_buckets = vec![Vec::<u16>::new(); w_eff];
    let mut lpt_owners = vec![0u16; m];
    for b in order {
        let w = (0..w_eff)
            .min_by_key(|&idx| (lpt_loads[idx], idx))
            .unwrap_or(0);
        lpt_loads[w] = lpt_loads[w].saturating_add(bucket_work[b]);
        lpt_buckets[w].push(b as u16);
        lpt_owners[b] = w as u16;
    }
    for list in &mut lpt_buckets {
        list.sort_unstable();
    }
    if prefer_contiguous && w_eff > 1 && m > w_eff {
        let lpt_max = lpt_loads.into_iter().max().unwrap_or(0);
        let mut contig_loads = vec![0u128; w_eff];
        let mut contig_buckets = vec![Vec::<u16>::new(); w_eff];
        let mut contig_owners = vec![0u16; m];
        for (b, &work) in bucket_work.iter().enumerate() {
            let w = (b * w_eff) / m;
            contig_loads[w] = contig_loads[w].saturating_add(work);
            contig_buckets[w].push(b as u16);
            contig_owners[b] = w as u16;
        }
        let contig_max = contig_loads.into_iter().max().unwrap_or(0);
        if contig_max.saturating_mul(100) <= lpt_max.saturating_mul(115) {
            return (contig_buckets, contig_owners);
        }
    }
    (lpt_buckets, lpt_owners)
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;
    use std::sync::Mutex;

    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::Partitioning;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    use super::*;
    use crate::config::DispatchEvent;
    use crate::config::DispatchObserver;
    use crate::config::ExecutionConfig;
    use crate::distributed::cluster::coordinator::Coordinator;
    use crate::distributed::cluster::worker::WorkerNode;
    use crate::planner::BuildSide;

    struct StubSource {
        name: String,
        schema: Schema,
        rows: Option<u64>,
        size_bytes: Option<u64>,
        col_bytes: Vec<u64>,
    }

    impl TableSource for StubSource {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn name(&self) -> &str {
            &self.name
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.size_bytes
        }
        fn estimated_scan_input_bytes(
            &self,
            projection: Option<&[usize]>,
            _filters: &[Expr],
        ) -> Option<u64> {
            if self.col_bytes.is_empty() {
                return None;
            }
            let sum: u64 = match projection {
                Some(cols) => cols
                    .iter()
                    .filter_map(|&idx| self.col_bytes.get(idx).copied())
                    .sum(),
                None => self.col_bytes.iter().copied().sum(),
            };
            Some(sum)
        }
        fn row_count_upper_bound(&self) -> Option<u64> {
            self.rows
        }
        fn plan_morsels(
            &self,
            _projection: Option<&[usize]>,
            _filters: &[Expr],
            _morsel_size: usize,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            Ok((Vec::new(), ScanPlanStats::default()))
        }
        fn read_morsel(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            Ok(vec![RowVector::empty(Arc::new(self.schema.clone()))])
        }
    }

    fn test_schema() -> Schema {
        Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, false),
        ])
    }

    fn scan_plan(table: &str, projection: Option<Vec<usize>>, filters: Vec<Expr>) -> PhysicalPlan {
        PhysicalPlan::Scan {
            spec: TableScanSpec {
                table_name: table.to_owned(),
                schema: test_schema(),
                projection,
                filters,
                limit: None,
                key_sets: Vec::new(),
            },
        }
    }

    fn stub_exchange(
        is_broadcast: bool,
        is_single: bool,
        rows: u64,
        bytes: u64,
    ) -> CompletedExchange {
        CompletedExchange {
            retain_next: false,
            replayable: false,
            committed: Vec::new(),
            is_single,
            is_broadcast,
            is_hash: !is_broadcast && !is_single,
            num_buckets: 8,
            total_rows: rows,
            total_bytes: bytes,
            per_bucket_rows: Vec::new(),
            per_bucket_bytes: Vec::new(),
            bucket_owners: Vec::new(),
            broadcast_buckets: vec![0],
        }
    }

    #[test]
    fn small_leaf_stage_collapses_within_resident_limits_and_respects_all_guards() {
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "dim_small".into(),
            Arc::new(StubSource {
                name: "dim_small".into(),
                schema: test_schema(),
                rows: Some(73_049),
                size_bytes: Some(2 * 1024 * 1024),
                col_bytes: vec![1024 * 1024, 1024 * 1024],
            }),
        );
        catalog.insert(
            "dim_many_rows".into(),
            Arc::new(StubSource {
                name: "dim_many_rows".into(),
                schema: test_schema(),
                rows: Some(SMALL_LEAF_STAGE_MAX_ROWS + 1),
                size_bytes: Some(1024 * 1024),
                col_bytes: vec![512 * 1024, 512 * 1024],
            }),
        );
        catalog.insert(
            "dim_wide_filter_col".into(),
            Arc::new(StubSource {
                name: "dim_wide_filter_col".into(),
                schema: test_schema(),
                rows: Some(100_000),
                size_bytes: Some(25 * 1024 * 1024),
                col_bytes: vec![1024 * 1024, 24 * 1024 * 1024],
            }),
        );
        catalog.insert(
            "dim_unknown".into(),
            Arc::new(StubSource {
                name: "dim_unknown".into(),
                schema: test_schema(),
                rows: None,
                size_bytes: Some(1024),
                col_bytes: vec![512, 512],
            }),
        );

        let mut completed = HashMap::new();
        completed.insert(10, stub_exchange(true, false, 1_000, 64 * 1024));
        completed.insert(11, stub_exchange(true, false, 10_000, 20 * 1024 * 1024));
        completed.insert(12, stub_exchange(false, false, 1_000, 64 * 1024));

        let cap = 64 * 1024 * 1024;
        let small = scan_plan("dim_small", Some(vec![0]), vec![]);
        assert!(should_collapse_small_leaf_stage(
            &small,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[],
            1,
            cap,
            &catalog,
            &completed
        ));
        // Respects smaller AQE per-worker byte cap.
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[],
            8,
            512 * 1024,
            &catalog,
            &completed
        ));

        // Values and EmptyRelation collapse cleanly.
        let values = PhysicalPlan::Values {
            schema: test_schema(),
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Utf8("a".into())]],
        };
        assert!(should_collapse_small_leaf_stage(
            &values,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let empty = PhysicalPlan::EmptyRelation {
            produce_one_row: true,
            schema: test_schema(),
        };
        assert!(should_collapse_small_leaf_stage(
            &empty,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));

        // Row upper bound, filter-referenced column bytes, and unknown metadata keep full width.
        let many_rows = scan_plan("dim_many_rows", Some(vec![0]), vec![]);
        assert!(!should_collapse_small_leaf_stage(
            &many_rows,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let wide_proj_only = scan_plan("dim_wide_filter_col", Some(vec![0]), vec![]);
        assert!(should_collapse_small_leaf_stage(
            &wide_proj_only,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let wide_with_filter = scan_plan(
            "dim_wide_filter_col",
            Some(vec![0]),
            vec![col("v").eq(lit("x"))],
        );
        assert!(!should_collapse_small_leaf_stage(
            &wide_with_filter,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let unknown = scan_plan("dim_unknown", Some(vec![0]), vec![]);
        assert!(!should_collapse_small_leaf_stage(
            &unknown,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));

        // Broadcast exchange within budget collapses; oversized broadcast or sharded exchange does
        // not.
        assert!(should_collapse_small_leaf_stage(
            &small,
            &[10],
            8,
            cap,
            &catalog,
            &completed
        ));
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[11],
            8,
            cap,
            &catalog,
            &completed
        ));
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[12],
            8,
            cap,
            &catalog,
            &completed
        ));
        assert!(!should_collapse_small_leaf_stage(
            &small,
            &[SHARED_EXCHANGE | 10],
            8,
            cap,
            &catalog,
            &completed
        ));

        // Cross join, Unnest, and Expand keep full width.
        let cross = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(small.clone()),
            right: Box::new(small.clone()),
            join_type: JoinType::Cross,
            on: vec![],
            null_equals_null: vec![],
            filter: None,
            schema: test_schema(),
            output_projection: None,
        };
        assert!(!should_collapse_small_leaf_stage(
            &cross,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
        let expand = PhysicalPlan::Expand {
            input: Box::new(small.clone()),
            projections: vec![
                vec![col("k")],
                vec![lit(ScalarValue::Null(DataType::Int64))],
            ],
            schema: Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        };
        assert!(!should_collapse_small_leaf_stage(
            &expand,
            &[],
            8,
            cap,
            &catalog,
            &completed
        ));
    }

    #[test]
    fn small_dimension_leaf_dispatches_one_fragment_while_large_fact_fans_out() {
        static DISPATCHED: Mutex<Vec<(String, u64, usize)>> = Mutex::new(Vec::new());
        fn record(job: &str, _exec: u64, event: DispatchEvent<'_>) {
            if let DispatchEvent::Fragment { stage, shard, .. } = event {
                DISPATCHED.lock().unwrap().push((job.into(), stage, shard));
            }
        }

        let dim_schema = Arc::new(Schema::new(vec![Field::new("dk", DataType::Int64, false)]));
        let fact_schema = Arc::new(Schema::new(vec![
            Field::new("fk", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let dim_batch = RowVector::new(
            dim_schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..16i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let fact_rows = (SMALL_LEAF_STAGE_MAX_ROWS as usize) + 1_024;
        let fact_batch = RowVector::new(
            fact_schema.clone(),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..fact_rows as i64)
                            .map(|i| ScalarValue::Int64(i % 32))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ),
                Arc::new(Vector::new_constant(ScalarValue::Int64(1), fact_rows)),
            ],
        )
        .unwrap();

        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "dim".into(),
            Arc::new(MemoryTableSource::new(
                "dim",
                dim_schema.as_ref().clone(),
                vec![dim_batch],
            )),
        );
        catalog.insert(
            "fact".into(),
            Arc::new(MemoryTableSource::new(
                "fact",
                fact_schema.as_ref().clone(),
                vec![fact_batch],
            )),
        );

        let mut cfg = ExecutionConfig::default().with_num_drivers(1);
        cfg.aqe_enabled = true;
        let workers: Vec<_> = (0..4)
            .map(|_| WorkerNode::start("127.0.0.1:0", cfg.clone()).unwrap())
            .collect();
        let addrs: Vec<String> = workers.iter().map(WorkerNode::addr).collect();

        let join_schema = Schema::new(vec![
            Field::new("fk", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
            Field::new("dk", DataType::Int64, false),
        ]);
        let dim_scan = PhysicalPlan::Scan {
            spec: TableScanSpec {
                table_name: "dim".into(),
                schema: dim_schema.as_ref().clone(),
                projection: None,
                filters: vec![],
                limit: None,
                key_sets: Vec::new(),
            },
        };
        let fact_scan = PhysicalPlan::Scan {
            spec: TableScanSpec {
                table_name: "fact".into(),
                schema: fact_schema.as_ref().clone(),
                projection: None,
                filters: vec![],
                limit: None,
                key_sets: Vec::new(),
            },
        };
        let plan = PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: BuildSide::Right,
                left: Box::new(fact_scan),
                right: Box::new(PhysicalPlan::Exchange {
                    input: Box::new(dim_scan.clone()),
                    partitioning: Partitioning::Broadcast,
                }),
                join_type: JoinType::Inner,
                on: vec![(col("fk"), col("dk"))],
                null_equals_null: vec![],
                filter: None,
                schema: join_schema,
                output_projection: None,
            }),
            partitioning: Partitioning::Single,
        };

        let job_tag = "job_tag";
        DISPATCHED.lock().unwrap().retain(|(j, _, _)| j != job_tag);
        cfg.dispatch_observer = Some(DispatchObserver {
            job: job_tag.into(),
            emit: record,
        });
        cfg.execution_mode = crate::config::ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        };
        let (batches, _profile) = Coordinator::default()
            .execute_plan(&plan, &cfg, &catalog)
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(total_rows, fact_rows / 2);

        let mut per_stage: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for &(ref j, stage, shard) in DISPATCHED.lock().unwrap().iter() {
            if j == job_tag {
                per_stage.entry(stage).or_default().push(shard);
            }
        }
        let widths: Vec<usize> = per_stage.values().map(Vec::len).collect();
        // Stage 1: small dim leaf collapses to 1 worker; Stage 2: large fact probe fans out to 4;
        // Stage 3: Single root gather runs on 1 worker.
        assert!(
            widths.contains(&4),
            "expected large fact stage to fan out to 4 workers, got stage widths {widths:?}"
        );
        assert!(
            widths.iter().filter(|&&w| w == 1).count() >= 2,
            "expected small dim leaf and root gather to run on 1 worker, got stage widths {widths:?}"
        );

        // Non-broadcast small leaf stages (e.g. a single-stage distributed scan feeding Single)
        // must keep full cluster fanout instead of collapsing to worker 0.
        let small_gather_plan = PhysicalPlan::Exchange {
            input: Box::new(dim_scan),
            partitioning: Partitioning::Single,
        };
        let gather_job_tag = "gather_job_tag";
        DISPATCHED
            .lock()
            .unwrap()
            .retain(|(j, _, _)| j != gather_job_tag);
        cfg.dispatch_observer = Some(DispatchObserver {
            job: gather_job_tag.into(),
            emit: record,
        });
        let (gather_batches, _) = Coordinator::default()
            .execute_plan(&small_gather_plan, &cfg, &catalog)
            .unwrap();
        let gather_rows: usize = gather_batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(gather_rows, 16);
        let mut gather_stages: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for &(ref j, stage, shard) in DISPATCHED.lock().unwrap().iter() {
            if j == gather_job_tag {
                gather_stages.entry(stage).or_default().push(shard);
            }
        }
        let gather_widths: Vec<usize> = gather_stages.values().map(Vec::len).collect();
        assert!(
            gather_widths.contains(&4),
            "expected non-broadcast small leaf stage to keep 4-worker fanout, got {gather_widths:?}"
        );
    }

    fn hash_input(rows: Vec<Vec<ScalarValue>>) -> PhysicalPlan {
        PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Values {
                schema: Schema::new(vec![
                    Field::new("k", DataType::Int64, true),
                    Field::new("id", DataType::Int64, false),
                ]),
                rows,
            }),
            partitioning: Partitioning::Hash(vec![col("k")], 4),
        }
    }

    #[test]
    fn build_swap_requires_two_committed_hash_inputs_and_the_configured_ratio() {
        let mut cfg = ExecutionConfig {
            aqe_swap_build_ratio: 3,
            aqe_swap_build_min_bytes: 1_000,
            ..ExecutionConfig::default()
        };
        let source = |exchange_id| PhysicalPlan::ExchangeSource {
            has_filter_or_reduction: false,
            estimated_base_rows: None,
            exchange_id,
            schema: test_schema(),
        };
        let join = |left, right| PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(PhysicalPlan::Filter {
                input: Box::new(source(left)),
                predicate: col("k").eq(lit(1i64)),
            }),
            right: Box::new(PhysicalPlan::Project {
                input: Box::new(source(right)),
                exprs: vec![col("k"), col("v")],
                schema: test_schema(),
            }),
            join_type: JoinType::Inner,
            on: vec![(col("k"), col("k"))],
            null_equals_null: vec![false],
            filter: None,
            schema: test_schema().merge(&test_schema()),
            output_projection: None,
        };
        let filtered_build = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(source(1)),
            right: Box::new(PhysicalPlan::Filter {
                input: Box::new(source(2)),
                predicate: col("k").eq(lit(1i64)),
            }),
            join_type: JoinType::Inner,
            on: vec![(col("k"), col("k"))],
            null_equals_null: vec![false],
            filter: None,
            schema: test_schema().merge(&test_schema()),
            output_projection: None,
        };
        let completed = HashMap::from([
            (1, stub_exchange(false, false, 10, 1_000)),
            (2, stub_exchange(false, false, 30, 3_000)),
            (3, stub_exchange(false, false, 29, 2_999)),
            (4, stub_exchange(true, false, 30, 3_000)),
            (5, stub_exchange(false, false, 1, 300)),
            (6, stub_exchange(false, false, 1, 900)),
        ]);
        assert!(build_swap_wanted(&join(1, 2), &completed, &cfg));
        // A post-exchange filter on the build side invalidates its pre-filter exchange size;
        // self-joins on the same exchange, below-ratio, replicated, uncommitted, and tiny builds
        // stay.
        assert!(!build_swap_wanted(&filtered_build, &completed, &cfg));
        assert!(!build_swap_wanted(&join(2, 2), &completed, &cfg));
        assert!(!build_swap_wanted(&join(1, 3), &completed, &cfg));
        assert!(!build_swap_wanted(&join(1, 4), &completed, &cfg));
        assert!(!build_swap_wanted(&join(1, 7), &completed, &cfg));
        assert!(!build_swap_wanted(&join(5, 6), &completed, &cfg));
        cfg.aqe_swap_build_min_bytes = 0;
        assert!(build_swap_wanted(&join(5, 6), &completed, &cfg));
    }

    /// Runs one co-partitioned join with the swap off and on, and checks that the swapped
    /// stage returns identical rows, NULL padding and positional schema.
    #[test]
    fn build_swap_over_committed_inputs_preserves_rows_nulls_and_column_order() {
        let base = ExecutionConfig::default().with_num_drivers(2);
        let workers: Vec<_> = (0..4)
            .map(|_| WorkerNode::start("127.0.0.1:0", base.clone()).unwrap())
            .collect();
        let mut cfg = base.with_execution_mode(crate::ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
        });
        // Keep both inputs hash partitioned so the join stage reads two committed exchanges.
        cfg.aqe_broadcast_join_threshold_bytes = 0;
        cfg.aqe_swap_build_min_bytes = 0;
        let key = |k: i64| {
            if k % 17 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(k)
            }
        };
        let probe: Vec<_> = (0..64)
            .map(|i| vec![key(i), ScalarValue::Int64(1_000 + i)])
            .collect();
        let build: Vec<_> = (0..1_280)
            .map(|i| vec![key(i % 48), ScalarValue::Int64(i)])
            .collect();
        let pair = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("id", DataType::Int64, false),
        ]);
        let cases = [
            (JoinType::Inner, None),
            (JoinType::Inner, Some((vec![1], vec![1, 0]))),
            (JoinType::Left, None),
            (JoinType::Left, Some((vec![1], vec![1]))),
            (JoinType::LeftSemi, None),
            (JoinType::LeftSemi, Some((vec![1], vec![]))),
        ];
        for (join_type, projection) in cases {
            let padded = |f: &Field| {
                let mut f = f.clone();
                f.nullable |= join_type == JoinType::Left;
                f
            };
            let schema = match &projection {
                Some((l, r)) => Schema::new(
                    l.iter()
                        .map(|&i| pair.field(i).clone())
                        .chain(r.iter().map(|&i| padded(pair.field(i))))
                        .collect(),
                ),
                None if join_type == JoinType::LeftSemi => pair.clone(),
                None => Schema::new(
                    pair.fields
                        .iter()
                        .cloned()
                        .chain(pair.fields.iter().map(padded))
                        .collect(),
                ),
            };
            let plan = PhysicalPlan::Exchange {
                input: Box::new(PhysicalPlan::HashJoin {
                    build_side: BuildSide::Right,
                    left: Box::new(hash_input(probe.clone())),
                    right: Box::new(hash_input(build.clone())),
                    join_type,
                    on: vec![(col("k"), col("k"))],
                    null_equals_null: vec![false],
                    filter: None,
                    schema,
                    output_projection: projection.clone(),
                }),
                partitioning: Partitioning::Single,
            };
            let mut arms = Vec::new();
            for ratio in [0, 3] {
                cfg.aqe_swap_build_ratio = ratio;
                let (batches, profile) =
                    Coordinator::execute(&plan, &cfg, &HashMap::new()).unwrap();
                let fields: Vec<_> = batches
                    .first()
                    .map(|b| b.schema.fields.iter().map(|f| f.nullable).collect())
                    .unwrap_or_default();
                let mut rows: Vec<_> = batches
                    .iter()
                    .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
                    .collect();
                rows.sort();
                assert_eq!(
                    profile.aqe.build_swaps,
                    u64::from(ratio > 0),
                    "{join_type:?} {projection:?}"
                );
                arms.push((fields, rows));
            }
            assert!(!arms[0].1.is_empty());
            assert_eq!(arms[0], arms[1], "{join_type:?} {projection:?}");
            if join_type == JoinType::Left && projection.is_none() {
                let padded = arms[1].1.iter().filter(|row| row[2].is_null()).count();
                // NULL keys and keys 48..64 without a build match.
                assert_eq!(padded, 4 + 16 - 1);
            }
        }
    }

    #[test]
    fn assign_buckets_preserves_contiguous_blocks_for_uniform_object_store_and_uses_lpt_on_skew() {
        // Uniform-ish 16 buckets across 4 workers -> contiguous [0..4], [4..8], [8..12], [12..16].
        let uniform = vec![
            100, 104, 98, 102, 99, 101, 103, 97, 100, 96, 105, 99, 102, 98, 101, 100,
        ];
        let (buckets, owners) = assign_buckets_to_workers(&uniform, 4, true);
        assert_eq!(
            buckets,
            vec![
                vec![0, 1, 2, 3],
                vec![4, 5, 6, 7],
                vec![8, 9, 10, 11],
                vec![12, 13, 14, 15],
            ]
        );
        assert_eq!(owners, vec![0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3]);

        // Heavily skewed buckets 0..4 (all hot) -> contiguous would overload worker 0 (4000 vs
        // 400), so LPT must spread buckets 0..4 across distinct workers.
        let mut skewed = vec![100u128; 16];
        for w in &mut skewed[0..4] {
            *w = 1000;
        }
        let (_, skewed_owners) = assign_buckets_to_workers(&skewed, 4, true);
        let mut hot_workers: Vec<u16> = skewed_owners[0..4].to_vec();
        hot_workers.sort_unstable();
        hot_workers.dedup();
        assert_eq!(hot_workers.len(), 4);
    }

    const SCALE_WORKERS: usize = 256;
    const SCALE_BUCKETS: u16 = 1024;
    const SCALE_FRAGMENTS: u32 = 4;

    fn completed_scale_exchange(is_broadcast: bool) -> CompletedExchange {
        let committed = (0..SCALE_FRAGMENTS)
            .flat_map(|fragment| {
                (0..SCALE_BUCKETS).map(move |bucket| crate::distributed::protocol::ChunkRun {
                    attempt: u64::from(fragment) + 1,
                    fragment,
                    bucket,
                    count: u64::from(bucket % 3) + 1,
                })
            })
            .collect();
        CompletedExchange {
            retain_next: false,
            replayable: true,
            committed,
            is_single: false,
            is_broadcast,
            is_hash: !is_broadcast,
            num_buckets: SCALE_BUCKETS,
            total_rows: 0,
            total_bytes: 0,
            per_bucket_rows: vec![0; usize::from(SCALE_BUCKETS)],
            per_bucket_bytes: vec![0; usize::from(SCALE_BUCKETS)],
            bucket_owners: (0..SCALE_BUCKETS)
                .map(|b| b % SCALE_WORKERS as u16)
                .collect(),
            broadcast_buckets: if is_broadcast {
                (0..SCALE_BUCKETS).collect()
            } else {
                Vec::new()
            },
        }
    }

    fn scale_addrs() -> Vec<String> {
        (0..SCALE_WORKERS).map(|w| format!("w{w}:7000")).collect()
    }

    #[test]
    fn hash_replay_routes_each_committed_run_to_its_bucket_owner_at_256_workers() {
        let exchanges = HashMap::from([(7, completed_scale_exchange(false))]);
        let mut plan = build_default_stage_inputs(&[7], SCALE_WORKERS, &exchanges);
        let addrs = scale_addrs();
        attach_committed_runs(&mut plan.per_worker_specs, &exchanges, &addrs);

        let mut seen = 0;
        for (w, specs) in plan.per_worker_specs.iter().enumerate() {
            let [spec] = specs.as_slice() else {
                panic!("one spec per worker");
            };
            assert_eq!(spec.producer_addrs, addrs);
            assert_eq!(
                spec.assigned_buckets.len(),
                usize::from(SCALE_BUCKETS) / SCALE_WORKERS
            );
            assert_eq!(
                spec.committed.len(),
                spec.assigned_buckets.len() * SCALE_FRAGMENTS as usize
            );
            assert!(
                spec.committed
                    .iter()
                    .all(|run| usize::from(run.bucket) % SCALE_WORKERS == w)
            );
            // Commit order survives the filter.
            assert!(spec.committed.windows(2).all(
                |pair| (pair[0].fragment, pair[0].bucket) < (pair[1].fragment, pair[1].bucket)
            ));
            seen += spec.committed.len();
        }
        assert_eq!(seen, exchanges[&7].committed.len());
    }

    #[test]
    fn broadcast_replay_gives_every_worker_all_runs_at_256_workers() {
        let exchanges = HashMap::from([(9, completed_scale_exchange(true))]);
        let mut plan = build_default_stage_inputs(&[9], SCALE_WORKERS, &exchanges);
        attach_committed_runs(&mut plan.per_worker_specs, &exchanges, &scale_addrs());
        for specs in &plan.per_worker_specs {
            let [spec] = specs.as_slice() else {
                panic!("one spec per worker");
            };
            assert!(spec.is_broadcast);
            assert_eq!(spec.assigned_buckets.len(), usize::from(SCALE_BUCKETS));
            assert_eq!(spec.committed, exchanges[&9].committed);
        }
    }

    #[test]
    fn skew_slices_and_non_replayable_exchanges_select_runs_exactly() {
        let mut replay = completed_scale_exchange(false);
        replay
            .committed
            .push(crate::distributed::protocol::ChunkRun {
                attempt: 9,
                fragment: 9,
                bucket: crate::distributed::protocol::COMPLETION_BUCKET,
                count: 1,
            });
        let mut direct = completed_scale_exchange(false);
        direct.replayable = false;
        let exchanges = HashMap::from([(1, replay), (2, direct)]);
        let mut skewed = IncomingExchangeSpec::assigned(1, SCALE_BUCKETS, false, vec![3]);
        skewed.skew_slices.push(SkewChunkSlice {
            bucket_id: SCALE_BUCKETS - 1,
            chunk_offset: 0,
            chunk_stride: 2,
        });
        let mut specs = vec![vec![
            skewed,
            IncomingExchangeSpec::assigned(2, SCALE_BUCKETS, false, vec![3]),
        ]];
        attach_committed_runs(&mut specs, &exchanges, &scale_addrs());
        let buckets: Vec<u16> = specs[0][0].committed.iter().map(|r| r.bucket).collect();
        assert_eq!(
            buckets,
            [3, SCALE_BUCKETS - 1].repeat(SCALE_FRAGMENTS as usize)
        );
        assert!(specs[0][1].committed.is_empty());
        assert!(specs[0][1].producer_addrs.is_empty());
    }

    fn ex_src(exchange_id: u64) -> PhysicalPlan {
        PhysicalPlan::ExchangeSource {
            has_filter_or_reduction: false,
            estimated_base_rows: None,
            exchange_id,
            schema: test_schema(),
        }
    }

    fn hash_join_plan(
        left: PhysicalPlan,
        right: PhysicalPlan,
        join_type: JoinType,
        filter: Option<Expr>,
    ) -> PhysicalPlan {
        PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(left),
            right: Box::new(right),
            join_type,
            on: vec![(col("k"), col("k"))],
            null_equals_null: vec![false],
            filter,
            schema: test_schema().merge(&test_schema()),
            output_projection: None,
        }
    }

    fn hash_exchange_with_buckets(
        num_buckets: u16,
        per_bucket_bytes: Vec<u64>,
        per_bucket_rows: Vec<u64>,
        replayable: bool,
        committed: Vec<crate::distributed::protocol::ChunkRun>,
        workers: usize,
    ) -> CompletedExchange {
        let total_bytes: u64 = per_bucket_bytes.iter().copied().sum();
        let total_rows: u64 = per_bucket_rows.iter().copied().sum();
        let bucket_owners = (0..num_buckets).map(|b| b % workers as u16).collect();
        CompletedExchange {
            retain_next: false,
            replayable,
            committed,
            is_single: false,
            is_broadcast: false,
            is_hash: true,
            num_buckets,
            total_rows,
            total_bytes,
            per_bucket_rows,
            per_bucket_bytes,
            bucket_owners,
            broadcast_buckets: Vec::new(),
        }
    }

    fn with_test_tcp_env<R>(
        addrs: &[String],
        cfg: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        exchanges: HashMap<u64, CompletedExchange>,
        object_store: bool,
        memory_limit_bytes: Option<u64>,
        f: impl FnOnce(&TcpExecEnv<'_>) -> R,
    ) -> (R, crate::metrics::AqeCounters) {
        let roster = super::super::stage_recovery::StageRoster::new(addrs, None);
        let stages = super::super::exchange_stream::StageExchanges::with_workers(
            catalog,
            memory_limit_bytes.map(|b| b as usize),
            addrs.len(),
        );
        {
            let mut guard = stages.completed_exchanges.lock();
            for (eid, ce) in exchanges {
                guard.insert(eid, ce);
            }
        }
        let output_started = std::sync::atomic::AtomicBool::new(false);
        let noop = || {};
        let shuffle_spec =
            object_store.then(|| crate::distributed::protocol::ObjectStoreShuffleSpec {
                shuffle_uri: "file:///tmp/unit-test-shuffle".into(),
                credentials: Vec::new(),
            });
        let env = TcpExecEnv {
            direct_output: None,
            output: None,
            output_started: &output_started,
            mark_live_query: &noop,
            roster: &roster,
            job_id: 42,
            worker_addrs: addrs,
            stages: &stages,
            config: cfg,
            credit_job: None,
            shuffle_spec: shuffle_spec.as_ref(),
            shuffle_store: None,
            memory_limit_bytes,
        };
        let out = f(&env);
        let aqe = *stages.aqe.lock();
        (out, aqe)
    }

    #[test]
    fn find_skew_split_candidate_accepts_safe_nested_wrappers_and_rejects_barriers() {
        let completed = HashMap::from([
            (1, stub_exchange(false, false, 1_000, 100_000)),
            (2, stub_exchange(false, false, 100, 4_000)),
            (3, stub_exchange(true, false, 50, 2_000)),
            (4, stub_exchange(false, false, 80, 3_000)),
            (5, stub_exchange(false, true, 10, 500)),
        ]);

        for jt in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::LeftMarkIn,
        ] {
            let join = hash_join_plan(ex_src(1), ex_src(2), jt, None);
            let cand = find_skew_split_candidate(&join, &completed).expect("bare join");
            assert_eq!(cand.probe_eid, 1, "{jt:?}");
            assert_eq!(cand.build_eids, vec![2], "{jt:?}");
            assert!(cand.bcast_eids.is_empty(), "{jt:?}");

            let wrapped = PhysicalPlan::Project {
                input: Box::new(PhysicalPlan::Filter {
                    input: Box::new(PhysicalPlan::Distinct {
                        partial: true,
                        input: Box::new(PhysicalPlan::Window {
                            input: Box::new(PhysicalPlan::HashAgg {
                                input: Box::new(PhysicalPlan::Limit {
                                    input: Box::new(join),
                                    skip: 0,
                                    fetch: Some(100),
                                }),
                                group_exprs: vec![col("k")],
                                aggr_exprs: vec![],
                                schema: test_schema(),
                                mode: HashAggMode::Partial,
                                default_groups: vec![],
                                default_key_positions: vec![],
                            }),
                            window_exprs: vec![],
                            partition_limit: Some(10),
                            partial: true,
                            schema: test_schema(),
                        }),
                    }),
                    predicate: col("k").gt(lit(0i64)),
                }),
                exprs: vec![col("k"), col("v")],
                schema: test_schema(),
            };
            let cand = find_skew_split_candidate(&wrapped, &completed).expect("wrapped join");
            assert_eq!(cand.probe_eid, 1, "wrapped {jt:?}");
            assert_eq!(cand.build_eids, vec![2], "wrapped {jt:?}");
        }

        // Unsafe hash-hash join types are strictly rejected.
        for jt in [
            JoinType::Right,
            JoinType::Full,
            JoinType::Cross,
            JoinType::RightSemi,
        ] {
            let join = hash_join_plan(ex_src(1), ex_src(2), jt, None);
            assert!(
                find_skew_split_candidate(&join, &completed).is_none(),
                "{jt:?}"
            );
        }

        // Outer broadcast joins with left-distributive types descend into the inner hash join,
        // while unsafe outer Right/Full/RightSemi broadcast joins are rejected.
        let inner = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
        for jt in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::Cross,
        ] {
            let outer = hash_join_plan(inner.clone(), ex_src(3), jt, None);
            let cand = find_skew_split_candidate(&outer, &completed)
                .unwrap_or_else(|| panic!("outer broadcast {jt:?}"));
            assert_eq!(cand.probe_eid, 1);
            assert_eq!(cand.build_eids, vec![2]);
            assert_eq!(cand.bcast_eids, vec![3]);
        }
        for jt in [JoinType::Right, JoinType::Full, JoinType::RightSemi] {
            let outer = hash_join_plan(inner.clone(), ex_src(3), jt, None);
            assert!(
                find_skew_split_candidate(&outer, &completed).is_none(),
                "unsafe outer right-broadcast {jt:?}"
            );
        }

        // Symmetric left-broadcast outer join descends into right only for right-distributive
        // join types (`Inner`, `Right`, `RightSemi`, `Cross`).
        for jt in [
            JoinType::Inner,
            JoinType::Right,
            JoinType::RightSemi,
            JoinType::Cross,
        ] {
            let outer = hash_join_plan(ex_src(3), inner.clone(), jt, None);
            let cand = find_skew_split_candidate(&outer, &completed)
                .unwrap_or_else(|| panic!("outer left-broadcast {jt:?}"));
            assert_eq!(cand.probe_eid, 1);
            assert_eq!(cand.build_eids, vec![2]);
            assert_eq!(cand.bcast_eids, vec![3]);
        }
        for jt in [
            JoinType::Left,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
        ] {
            let outer = hash_join_plan(ex_src(3), inner.clone(), jt, None);
            assert!(
                find_skew_split_candidate(&outer, &completed).is_none(),
                "unsafe outer left-broadcast {jt:?}"
            );
        }

        // Broadcast join inside probe or build subtree AND chained co-partitioned hash joins.
        let probe_with_bcast = hash_join_plan(ex_src(1), ex_src(3), JoinType::Left, None);
        let build_with_bcast = hash_join_plan(ex_src(2), ex_src(3), JoinType::Inner, None);
        let nested_both = hash_join_plan(probe_with_bcast, build_with_bcast, JoinType::Inner, None);
        let cand = find_skew_split_candidate(&nested_both, &completed).expect("nested bcast");
        assert_eq!(cand.probe_eid, 1);
        assert_eq!(cand.build_eids, vec![2]);
        assert_eq!(cand.bcast_eids, vec![3]);

        let chained = hash_join_plan(inner.clone(), ex_src(4), JoinType::Left, None);
        let cand = find_skew_split_candidate(&chained, &completed).expect("chained hash joins");
        assert_eq!(cand.probe_eid, 1);
        assert_eq!(cand.build_eids, vec![4, 2]);
        assert!(cand.bcast_eids.is_empty());

        // Self-join and Single-partitioned build are rejected.
        let self_join = hash_join_plan(ex_src(1), ex_src(1), JoinType::Inner, None);
        assert!(find_skew_split_candidate(&self_join, &completed).is_none());
        let single_build = hash_join_plan(ex_src(1), ex_src(5), JoinType::Inner, None);
        assert!(find_skew_split_candidate(&single_build, &completed).is_none());

        // Partition-dependent barriers strictly block skew split discovery.
        let prune_spec = Box::new(crate::operators::hash_agg::RollupPruneSpec {
            final_schema: test_schema(),
            complete_levels: 1,
            window_exprs: vec![],
            partition_limit: 10,
        });
        for mode in [
            HashAggMode::Final,
            HashAggMode::Single,
            HashAggMode::Rollup,
            HashAggMode::RollupPrunedPartial(prune_spec),
        ] {
            let blocked = PhysicalPlan::HashAgg {
                input: Box::new(inner.clone()),
                group_exprs: vec![col("k")],
                aggr_exprs: vec![],
                schema: test_schema(),
                mode: mode.clone(),
                default_groups: vec![],
                default_key_positions: vec![],
            };
            assert!(
                find_skew_split_candidate(&blocked, &completed).is_none(),
                "{mode:?}"
            );
        }
        let distinct_global = PhysicalPlan::Distinct {
            input: Box::new(inner.clone()),
            partial: false,
        };
        assert!(find_skew_split_candidate(&distinct_global, &completed).is_none());
        let window_global = PhysicalPlan::Window {
            input: Box::new(inner.clone()),
            window_exprs: vec![],
            partition_limit: None,
            partial: false,
            schema: test_schema(),
        };
        assert!(find_skew_split_candidate(&window_global, &completed).is_none());
        let limit_skip = PhysicalPlan::Limit {
            input: Box::new(inner.clone()),
            skip: 1,
            fetch: Some(10),
        };
        assert!(find_skew_split_candidate(&limit_skip, &completed).is_none());

        // Pre-gather / partial operators below an enclosing join must NOT pass through:
        // splitting the inner probe across k workers would multiply their outputs before the outer
        // join.
        for inner_op in [
            PhysicalPlan::Limit {
                input: Box::new(inner.clone()),
                skip: 0,
                fetch: Some(10),
            },
            PhysicalPlan::HashAgg {
                input: Box::new(inner.clone()),
                group_exprs: vec![col("k")],
                aggr_exprs: vec![],
                schema: test_schema(),
                mode: HashAggMode::Partial,
                default_groups: vec![],
                default_key_positions: vec![],
            },
            PhysicalPlan::Distinct {
                input: Box::new(inner.clone()),
                partial: true,
            },
            PhysicalPlan::Window {
                input: Box::new(inner),
                window_exprs: vec![],
                partition_limit: Some(5),
                partial: true,
                schema: test_schema(),
            },
        ] {
            let wrapped_under_join = hash_join_plan(inner_op, ex_src(3), JoinType::Inner, None);
            assert!(
                find_skew_split_candidate(&wrapped_under_join, &completed).is_none(),
                "pre-gather/partial operator under outer join must block skew split"
            );
        }
    }

    #[test]
    fn try_plan_skew_split_handles_nested_broadcast_and_chained_hash_stages() {
        let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
        let catalog = HashMap::new();
        let cfg = ExecutionConfig {
            aqe_enabled: true,
            aqe_skew_factor: 4,
            aqe_skew_bucket_min_bytes: 32 * 1024,
            aqe_target_stage_bytes_per_worker: 128 * 1024,
            ..ExecutionConfig::default()
        };
        let make_runs =
            |bucket: u16, count: usize| -> Vec<crate::distributed::protocol::ChunkRun> {
                (0..count)
                    .map(|f| crate::distributed::protocol::ChunkRun {
                        attempt: 1,
                        fragment: f as u32,
                        bucket,
                        count: 100,
                    })
                    .collect()
            };

        let skewed_probe = hash_exchange_with_buckets(
            8,
            vec![
                300 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
            ],
            vec![1_000, 100, 100, 100, 100, 100, 100, 100],
            true,
            make_runs(0, 4),
            4,
        );
        let build_a =
            hash_exchange_with_buckets(8, vec![8 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
        let build_b =
            hash_exchange_with_buckets(8, vec![12 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
        // Non-replayable Direct TCP pushed broadcast exchange must still attach cleanly.
        let bcast_dim = stub_exchange(true, false, 64, 4 * 1024);

        // 1. Nested stage: Partial HashAgg -> Outer Broadcast Join -> Chained Hash-Hash Joins
        //    ((probe ⋈ build_a) ⋈ build_b) ⋈ bcast_dim.
        let join1 = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
        let join2 = hash_join_plan(join1, ex_src(3), JoinType::Left, None);
        let outer_bcast = hash_join_plan(join2, ex_src(4), JoinType::Inner, None);
        let stage_plan = PhysicalPlan::HashAgg {
            input: Box::new(outer_bcast),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![],
            schema: test_schema(),
            mode: HashAggMode::Partial,
            default_groups: vec![],
            default_key_positions: vec![],
        };

        let exchanges = HashMap::from([
            (1, skewed_probe.clone()),
            (2, build_a.clone()),
            (3, build_b.clone()),
            (4, bcast_dim.clone()),
        ]);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            exchanges.clone(),
            false,
            None,
            |env| {
                try_plan_skew_split(
                    &stage_plan,
                    &[1, 2, 3, 4],
                    env,
                    &env.stages.completed_exchanges.lock(),
                )
            },
        );
        let plan = plan.expect("nested broadcast + chained hash skew split");
        assert_eq!(aqe.skew_splits, 1);
        assert_eq!(aqe.skew_hot_buckets, 1);
        assert_eq!(plan.active_workers, 4);
        let mut build_a_hot = 0usize;
        let mut build_b_hot = 0usize;
        let mut probe_runs = 0usize;
        for specs in &plan.per_worker_specs {
            assert_eq!(specs.len(), 4);
            assert_eq!(specs[0].exchange_id, 1);
            assert_eq!(specs[1].exchange_id, 3);
            assert_eq!(specs[2].exchange_id, 2);
            assert_eq!(specs[3].exchange_id, 4);
            assert!(specs[3].is_broadcast);
            probe_runs += specs[0].committed.len();
            if specs[1].assigned_buckets.contains(&0) {
                build_b_hot += 1;
            }
            if specs[2].assigned_buckets.contains(&0) {
                build_a_hot += 1;
            }
            // Non-hot buckets must stay strictly co-assigned across probe and both builds.
            let non_hot_b: Vec<u16> = specs[1]
                .assigned_buckets
                .iter()
                .copied()
                .filter(|&b| b != 0)
                .collect();
            let non_hot_a: Vec<u16> = specs[2]
                .assigned_buckets
                .iter()
                .copied()
                .filter(|&b| b != 0)
                .collect();
            assert_eq!(specs[0].assigned_buckets, non_hot_b);
            assert_eq!(specs[0].assigned_buckets, non_hot_a);
        }
        assert_eq!(build_a_hot, 3);
        assert_eq!(build_b_hot, 3);
        assert_eq!(probe_runs, 4);

        // 2. Combined build replication budget guard: each build bucket is 35 KiB (sum = 70 KiB); k
        //    = 3 needs extra = 140 KiB > replica_budget (128 KiB), so skew split declines even
        //    though each individual build alone (70 KiB) would have fit.
        let mid_build_a =
            hash_exchange_with_buckets(8, vec![35 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
        let mid_build_b =
            hash_exchange_with_buckets(8, vec![35 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([
                (1, skewed_probe.clone()),
                (2, mid_build_a),
                (3, mid_build_b),
                (4, bcast_dim.clone()),
            ]),
            true,
            None,
            |env| {
                try_plan_skew_split(
                    &stage_plan,
                    &[1, 2, 3, 4],
                    env,
                    &env.stages.completed_exchanges.lock(),
                )
            },
        );
        assert!(plan.is_none());
        assert_eq!(aqe.skew_splits, 0);

        // 3. Broadcast-only join over a skewed hash exchange splits with zero extra build bytes.
        let bcast_only = hash_join_plan(ex_src(1), ex_src(4), JoinType::Inner, None);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, skewed_probe), (4, bcast_dim)]),
            true,
            None,
            |env| {
                try_plan_skew_split(
                    &bcast_only,
                    &[1, 4],
                    env,
                    &env.stages.completed_exchanges.lock(),
                )
            },
        );
        let plan = plan.expect("broadcast-only join over skewed hash");
        assert_eq!(aqe.skew_splits, 1);
        assert_eq!(aqe.skew_hot_buckets, 1);
        let slice_count: usize = plan
            .per_worker_specs
            .iter()
            .map(|s| s[0].skew_slices.len())
            .sum();
        assert_eq!(slice_count, 3);
        assert!(
            plan.per_worker_specs
                .iter()
                .all(|s| s.len() == 2 && s[1].is_broadcast)
        );
    }

    #[test]
    fn build_swap_guards_mismatched_buckets_join_types_zero_probe_and_nested_joins() {
        let cfg = ExecutionConfig {
            aqe_enabled: true,
            aqe_swap_build_ratio: 3,
            aqe_swap_build_min_bytes: 1_000,
            ..ExecutionConfig::default()
        };
        let mut diff_buckets = stub_exchange(false, false, 30, 5_000);
        diff_buckets.num_buckets = 16;
        let completed = HashMap::from([
            (1, stub_exchange(false, false, 10, 1_000)),
            (2, stub_exchange(false, false, 30, 5_000)),
            (3, diff_buckets),
            (4, stub_exchange(false, true, 10, 1_000)),
            (5, stub_exchange(false, false, 0, 0)),
            (6, stub_exchange(false, false, 10, u64::MAX / 2)),
        ]);

        // Mismatched bucket counts and Single exchanges are rejected.
        assert!(!build_swap_wanted(
            &hash_join_plan(ex_src(1), ex_src(3), JoinType::Inner, None),
            &completed,
            &cfg
        ));
        assert!(!build_swap_wanted(
            &hash_join_plan(ex_src(4), ex_src(2), JoinType::Inner, None),
            &completed,
            &cfg
        ));
        // Empty probe (0 bytes) with build >= min_bytes swaps cleanly.
        assert!(build_swap_wanted(
            &hash_join_plan(ex_src(5), ex_src(2), JoinType::Inner, None),
            &completed,
            &cfg
        ));
        // Overflow in probe_bytes * ratio saturates safely without panicking or false-swapping.
        assert!(!build_swap_wanted(
            &hash_join_plan(ex_src(6), ex_src(2), JoinType::Inner, None),
            &completed,
            &cfg
        ));

        // Join types unsupported by swap_build_side (Right/Full/LeftAnti/filtered LeftSemi) must
        // not increment swap count even when byte ratio matches.
        for (jt, filter) in [
            (JoinType::Right, None),
            (JoinType::Full, None),
            (JoinType::LeftAnti, None),
            (JoinType::LeftSemi, Some(col("k").gt(lit(0i64)))),
        ] {
            let mut plan = hash_join_plan(ex_src(1), ex_src(2), jt, filter);
            assert_eq!(swap_build_sides(&mut plan, &completed, &cfg), 0, "{jt:?}");
        }

        // Nested stage: outer join reads a non-exchange left child so it cannot swap, while the
        // inner join underneath does swap and increments build_swaps by 1.
        let inner = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
        let nested = hash_join_plan(inner, ex_src(2), JoinType::Inner, None);
        let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
        let catalog = HashMap::new();
        let (swapped, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            completed.clone(),
            false,
            None,
            |env| swap_committed_build_sides(&nested, env),
        );
        assert!(swapped.is_some());
        assert_eq!(aqe.build_swaps, 1);

        // Ratio == 0 or aqe_enabled == false disables swap_committed_build_sides completely.
        let mut disabled = cfg.clone();
        disabled.aqe_swap_build_ratio = 0;
        let (none_ratio, aqe_ratio) = with_test_tcp_env(
            &addrs,
            &disabled,
            &catalog,
            completed.clone(),
            false,
            None,
            |env| swap_committed_build_sides(&nested, env),
        );
        assert!(none_ratio.is_none());
        assert_eq!(aqe_ratio.build_swaps, 0);

        let mut aqe_off = cfg;
        aqe_off.aqe_enabled = false;
        let (none_off, aqe_zero) =
            with_test_tcp_env(&addrs, &aqe_off, &catalog, completed, false, None, |env| {
                swap_committed_build_sides(&nested, env)
            });
        assert!(none_off.is_none());
        assert_eq!(aqe_zero.build_swaps, 0);
    }

    #[test]
    fn try_plan_skew_split_enforces_factor_runs_budget_and_transport_invariants() {
        let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
        let catalog = HashMap::new();
        let cfg = ExecutionConfig {
            aqe_enabled: true,
            aqe_skew_factor: 4,
            aqe_skew_bucket_min_bytes: 64 * 1024,
            aqe_target_stage_bytes_per_worker: 128 * 1024,
            ..ExecutionConfig::default()
        };
        let join = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);

        // 8 buckets: median = 10 KiB -> factor_limit = 40 KiB; hot bucket 0 at exact limit (40 KiB)
        // must NOT split (strict `>`), while 256 KiB splits.
        let make_runs =
            |bucket: u16, count: usize| -> Vec<crate::distributed::protocol::ChunkRun> {
                (0..count)
                    .map(|f| crate::distributed::protocol::ChunkRun {
                        attempt: 1,
                        fragment: f as u32,
                        bucket,
                        count: 100,
                    })
                    .collect()
            };

        // 1. Exact threshold boundary (bytes == factor * median) declines.
        let at_limit_probe = hash_exchange_with_buckets(
            8,
            vec![
                40 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
            ],
            vec![100; 8],
            true,
            make_runs(0, 4),
            4,
        );
        let small_build =
            hash_exchange_with_buckets(8, vec![4 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, at_limit_probe), (2, small_build.clone())]),
            true,
            None,
            |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
        );
        assert!(plan.is_none());
        assert_eq!(aqe.skew_splits, 0);

        // 2. Direct TCP with only 1 committed producer run on the hot bucket cannot split (k < 2).
        let hot_probe_one_run = hash_exchange_with_buckets(
            8,
            vec![
                300 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
            ],
            vec![1_000, 100, 100, 100, 100, 100, 100, 100],
            true,
            make_runs(0, 1),
            4,
        );
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, hot_probe_one_run), (2, small_build.clone())]),
            false,
            None,
            |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
        );
        assert!(plan.is_none());
        assert_eq!(aqe.skew_splits, 0);

        // 3. Direct TCP with 4 producer runs splits hot bucket 0 across k = ceil(300/128) = 3
        //    workers via committed runs (skew_slices empty) and replicates build bucket 0 to 3.
        let hot_probe_direct = hash_exchange_with_buckets(
            8,
            vec![
                300 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
            ],
            vec![1_000, 100, 100, 100, 100, 100, 100, 100],
            true,
            make_runs(0, 4),
            4,
        );
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, hot_probe_direct.clone()), (2, small_build.clone())]),
            false,
            None,
            |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
        );
        let plan = plan.expect("direct TCP skew split");
        assert_eq!(aqe.skew_splits, 1);
        assert_eq!(aqe.skew_hot_buckets, 1);
        assert_eq!(plan.active_workers, 4);
        let mut build_hot_copies = 0usize;
        let mut probe_hot_runs = 0usize;
        for specs in &plan.per_worker_specs {
            assert!(specs[0].skew_slices.is_empty());
            probe_hot_runs += specs[0].committed.len();
            if specs[1].assigned_buckets.contains(&0) {
                build_hot_copies += 1;
            }
        }
        assert_eq!(build_hot_copies, 3);
        assert_eq!(probe_hot_runs, 4);

        // 4. ObjectStore splits hot bucket 0 with SkewChunkSlice { offset: 0..k, stride: k } even
        //    with empty committed runs, and covers every non-hot bucket 1..8 exactly once.
        let hot_probe_obj = hash_exchange_with_buckets(
            8,
            vec![
                300 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
            ],
            vec![1_000, 100, 100, 100, 100, 100, 100, 100],
            true,
            Vec::new(),
            4,
        );
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, hot_probe_obj), (2, small_build.clone())]),
            true,
            None,
            |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
        );
        let plan = plan.expect("object-store skew split");
        assert_eq!(aqe.skew_splits, 1);
        assert_eq!(aqe.skew_hot_buckets, 1);
        let mut slice_offsets = Vec::new();
        let mut non_hot_probe = Vec::new();
        for specs in &plan.per_worker_specs {
            for s in &specs[0].skew_slices {
                assert_eq!(s.bucket_id, 0);
                assert_eq!(s.chunk_stride, 3);
                slice_offsets.push(s.chunk_offset);
            }
            non_hot_probe.extend_from_slice(&specs[0].assigned_buckets);
        }
        slice_offsets.sort_unstable();
        assert_eq!(slice_offsets, vec![0, 1, 2]);
        non_hot_probe.sort_unstable();
        assert_eq!(non_hot_probe, vec![1, 2, 3, 4, 5, 6, 7]);

        // 5. Replication budget exhaustion: two hot buckets (0 and 1), build bucket = 60 KiB each,
        //    replica_budget = 128 KiB, k = 3 -> extra per bucket = 120 KiB -> first bucket fits
        //    (120 KiB <= 128 KiB), second exceeds remaining 8 KiB -> skew_hot_buckets == 1.
        let two_hot_probe = hash_exchange_with_buckets(
            8,
            vec![
                300 * 1024,
                280 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
            ],
            vec![1_000; 8],
            true,
            Vec::new(),
            4,
        );
        let heavy_build = hash_exchange_with_buckets(
            8,
            vec![
                60 * 1024,
                60 * 1024,
                4 * 1024,
                4 * 1024,
                4 * 1024,
                4 * 1024,
                4 * 1024,
                4 * 1024,
            ],
            vec![500; 8],
            true,
            Vec::new(),
            4,
        );
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, two_hot_probe), (2, heavy_build)]),
            true,
            None,
            |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
        );
        assert!(plan.is_some());
        assert_eq!(aqe.skew_splits, 1);
        assert_eq!(aqe.skew_hot_buckets, 1);

        // 6. Non-replayable exchange declines skew split.
        let mut non_replay = hot_probe_direct;
        non_replay.replayable = false;
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, non_replay), (2, small_build)]),
            false,
            None,
            |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
        );
        assert!(plan.is_none());
        assert_eq!(aqe.skew_splits, 0);
    }

    #[test]
    fn try_plan_bucket_coalescing_respects_bytes_rows_memory_limit_and_broadcast_mix() {
        let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
        let catalog = HashMap::new();
        let cfg = ExecutionConfig {
            aqe_enabled: true,
            morsel_size: 4_096,
            aqe_target_stage_bytes_per_worker: 1024 * 1024, // 1 MiB
            ..ExecutionConfig::default()
        };

        // 1. Small hash exchange + broadcast exchange -> coalesces 4 -> 1 worker, releases 3, and
        //    gives the active worker both all 8 hash buckets and the broadcast spec.
        let small_hash =
            hash_exchange_with_buckets(8, vec![8 * 1024; 8], vec![64; 8], true, Vec::new(), 4);
        let bcast = stub_exchange(true, false, 16, 1_024);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, small_hash.clone()), (2, bcast)]),
            false,
            None,
            |env| try_plan_bucket_coalescing(&[1, 2], env).unwrap(),
        );
        let plan = plan.expect("coalesced plan");
        assert_eq!(plan.active_workers, 1);
        assert_eq!(aqe.bucket_coalesces, 1);
        assert_eq!(aqe.coalesced_workers_released, 3);
        assert_eq!(plan.per_worker_specs[0].len(), 2);
        assert_eq!(
            plan.per_worker_specs[0][0].assigned_buckets,
            vec![0, 1, 2, 3, 4, 5, 6, 7]
        );
        assert!(plan.per_worker_specs[0][1].is_broadcast);

        // 2. Narrow-row dominance: tiny byte total (8 KiB) but 16_384 rows (4 * morsel_size) ->
        //    w_eff = 4 -> Direct TCP returns None with zero coalescing.
        let many_narrow_rows =
            hash_exchange_with_buckets(8, vec![1_024; 8], vec![2_048; 8], true, Vec::new(), 4);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, many_narrow_rows.clone())]),
            false,
            None,
            |env| try_plan_bucket_coalescing(&[1], env).unwrap(),
        );
        assert!(plan.is_none());
        assert_eq!(aqe.bucket_coalesces, 0);
        assert_eq!(aqe.coalesced_workers_released, 0);

        // ObjectStore still plans contiguous blocks at full width without recording a coalesce.
        let (obj_plan, obj_aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, many_narrow_rows)]),
            true,
            None,
            |env| try_plan_bucket_coalescing(&[1], env).unwrap(),
        );
        let obj_plan = obj_plan.expect("object-store contiguous plan");
        assert_eq!(obj_plan.active_workers, 4);
        assert_eq!(obj_aqe.bucket_coalesces, 0);
        assert_eq!(obj_aqe.coalesced_workers_released, 0);

        // 3. Tight memory_limit_bytes shrinks byte_target = min(1 MiB, mem / 4) = 32 KiB: 64 KiB
        //    total across 8 buckets needs 2 workers instead of 1 (releases 2, not 3).
        let (tight_plan, tight_aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, small_hash.clone())]),
            false,
            Some(128 * 1024),
            |env| try_plan_bucket_coalescing(&[1], env).unwrap(),
        );
        let tight_plan = tight_plan.expect("memory-capped coalescing");
        assert_eq!(tight_plan.active_workers, 2);
        assert_eq!(tight_aqe.bucket_coalesces, 1);
        assert_eq!(tight_aqe.coalesced_workers_released, 2);

        // 4. Mismatched bucket counts across two hash exchanges or Single exchange returns None.
        let hash_16 =
            hash_exchange_with_buckets(16, vec![1_024; 16], vec![8; 16], true, Vec::new(), 4);
        let single = stub_exchange(false, true, 8, 1_024);
        let (mismatch, _) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, small_hash.clone()), (2, hash_16), (3, single)]),
            false,
            None,
            |env| {
                (
                    try_plan_bucket_coalescing(&[1, 2], env).unwrap(),
                    try_plan_bucket_coalescing(&[1, 3], env).unwrap(),
                )
            },
        );
        assert!(mismatch.0.is_none());
        assert!(mismatch.1.is_none());
    }

    #[test]
    fn assign_buckets_to_workers_checks_exact_115_percent_contiguous_boundary() {
        // 4 buckets across 2 workers:
        // Contiguous blocks [0, 1] vs [2, 3]: loads = [115, 85], max = 115.
        // LPT puts 60+40=100 and 55+45=100, max = 100 -> 115 * 100 == 100 * 115 -> contiguous wins.
        let at_115 = vec![60u128, 55, 45, 40];
        let (buckets, owners) = assign_buckets_to_workers(&at_115, 2, true);
        assert_eq!(buckets, vec![vec![0, 1], vec![2, 3]]);
        assert_eq!(owners, vec![0, 0, 1, 1]);

        // Bump bucket 0 by 1 (61+55=116 vs LPT max 101 -> 116*100 = 11600 <= 101*115 = 11615 still
        // fits), bump by 2 (62+55=117 vs LPT 62+40=102, 55+45=100 -> 11700 <= 11730),
        // use [62, 56, 44, 38]: LPT = [62+38=100, 56+44=100] (max 100), contig = [118, 82] (max 118
        // > 115) -> LPT!
        let over_115 = vec![62u128, 56, 44, 38];
        let (lpt_buckets, lpt_owners) = assign_buckets_to_workers(&over_115, 2, true);
        assert_eq!(lpt_buckets, vec![vec![0, 3], vec![1, 2]]);
        assert_eq!(lpt_owners, vec![0, 1, 1, 0]);
    }

    #[test]
    fn assign_stage_inputs_enforces_skew_precedence_and_all_opt_out_guards() {
        let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
        let catalog = HashMap::new();
        let cfg = ExecutionConfig {
            aqe_enabled: true,
            aqe_skew_factor: 4,
            aqe_skew_bucket_min_bytes: 32 * 1024,
            aqe_target_stage_bytes_per_worker: 256 * 1024,
            ..ExecutionConfig::default()
        };

        // Total work (140 KiB) < byte_target (256 KiB), so bucket coalescing would collapse 4 -> 1,
        // while bucket 0 (120 KiB) > 4 * median (2 KiB) triggers skew split first!
        let skewed_probe = hash_exchange_with_buckets(
            8,
            vec![
                120 * 1024,
                2 * 1024,
                2 * 1024,
                2 * 1024,
                2 * 1024,
                2 * 1024,
                2 * 1024,
                2 * 1024,
            ],
            vec![200; 8],
            true,
            Vec::new(),
            4,
        );
        let tiny_build =
            hash_exchange_with_buckets(8, vec![1_024; 8], vec![20; 8], true, Vec::new(), 4);
        let exchanges = HashMap::from([(1, skewed_probe), (2, tiny_build)]);

        // Inner join: skew_split takes precedence over bucket_coalescing.
        let inner = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            exchanges.clone(),
            true,
            None,
            |env| assign_stage_inputs(&inner, false, false, false, env).unwrap(),
        );
        assert_eq!(plan.active_workers, 4);
        assert_eq!(aqe.skew_splits, 1);
        assert_eq!(aqe.bucket_coalesces, 0);

        // Right join: skew_split declines, so assign_stage_inputs falls through to
        // bucket_coalescing.
        let right = hash_join_plan(ex_src(1), ex_src(2), JoinType::Right, None);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            exchanges.clone(),
            true,
            None,
            |env| assign_stage_inputs(&right, false, false, false, env).unwrap(),
        );
        assert_eq!(plan.active_workers, 1);
        assert_eq!(aqe.skew_splits, 0);
        assert_eq!(aqe.bucket_coalesces, 1);
        assert_eq!(aqe.coalesced_workers_released, 3);

        // keep_worker_ring = true disables both skew_split and bucket_coalescing.
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            exchanges.clone(),
            true,
            None,
            |env| assign_stage_inputs(&inner, true, false, false, env).unwrap(),
        );
        assert_eq!(plan.active_workers, 4);
        assert_eq!(aqe, crate::metrics::AqeCounters::default());

        // force_single_sink = true forces 1 worker without recording AQE counters.
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            exchanges.clone(),
            true,
            None,
            |env| assign_stage_inputs(&inner, false, true, false, env).unwrap(),
        );
        assert_eq!(plan.active_workers, 1);
        assert_eq!(aqe, crate::metrics::AqeCounters::default());

        // SHARED_EXCHANGE disables skew_split and bucket_coalescing.
        let shared_inner = hash_join_plan(
            ex_src(SHARED_EXCHANGE | 1),
            ex_src(2),
            JoinType::Inner,
            None,
        );
        let mut shared_ex = exchanges.clone();
        let ce1 = shared_ex.remove(&1).unwrap();
        shared_ex.insert(SHARED_EXCHANGE | 1, ce1);
        let (plan, aqe) = with_test_tcp_env(&addrs, &cfg, &catalog, shared_ex, true, None, |env| {
            assign_stage_inputs(&shared_inner, false, false, false, env).unwrap()
        });
        assert_eq!(plan.active_workers, 4);
        assert_eq!(aqe, crate::metrics::AqeCounters::default());

        // aqe_enabled = false disables all AQE planning.
        let mut aqe_off = cfg;
        aqe_off.aqe_enabled = false;
        let (plan, aqe) =
            with_test_tcp_env(&addrs, &aqe_off, &catalog, exchanges, true, None, |env| {
                assign_stage_inputs(&inner, false, false, false, env).unwrap()
            });
        assert_eq!(plan.active_workers, 4);
        assert_eq!(aqe, crate::metrics::AqeCounters::default());
    }

    #[test]
    fn aqe_recognizes_per_exchange_auto_object_store_offload_for_skew_and_coalescing() {
        let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
        let catalog = HashMap::new();
        let cfg = ExecutionConfig {
            aqe_enabled: true,
            morsel_size: 4_096,
            aqe_skew_factor: 4,
            aqe_skew_bucket_min_bytes: 32 * 1024,
            aqe_target_stage_bytes_per_worker: 128 * 1024,
            ..ExecutionConfig::default()
        };

        // 1. Skew split under `ShuffleMode::Auto` (`env.shuffle_spec == None`) when `probe_eid` was
        //    auto-offloaded to object storage: emits `SkewChunkSlice` even with empty committed
        //    runs (which DirectTcp would otherwise decline).
        let join = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
        let skewed_probe = hash_exchange_with_buckets(
            8,
            vec![
                300 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
                10 * 1024,
            ],
            vec![1_000, 100, 100, 100, 100, 100, 100, 100],
            true,
            Vec::new(),
            4,
        );
        let small_build =
            hash_exchange_with_buckets(8, vec![4 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(1, skewed_probe), (2, small_build)]),
            false,
            None,
            |env| {
                env.stages.record_object_store_exchange(1);
                try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock())
            },
        );
        let plan = plan.expect("auto-offloaded object-store skew split");
        assert_eq!(aqe.skew_splits, 1);
        assert_eq!(aqe.skew_hot_buckets, 1);
        let mut offsets: Vec<u16> = plan
            .per_worker_specs
            .iter()
            .flat_map(|s| s[0].skew_slices.iter().map(|sl| sl.chunk_offset))
            .collect();
        offsets.sort_unstable();
        assert_eq!(offsets, vec![0, 1, 2]);

        // 2. Bucket coalescing at full width (`w_eff == 4`) with an auto-offloaded object-store
        //    exchange uses contiguous bucket blocks (`[0,1]`, `[2,3]`, `[4,5]`, `[6,7]`) without
        //    recording a worker release.
        let wide_offloaded =
            hash_exchange_with_buckets(8, vec![64 * 1024; 8], vec![2_048; 8], true, Vec::new(), 4);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(10, wide_offloaded.clone())]),
            false,
            None,
            |env| {
                env.stages.record_object_store_exchange(10);
                try_plan_bucket_coalescing(&[10], env).unwrap()
            },
        );
        let plan = plan.expect("contiguous plan for auto-offloaded exchange");
        assert_eq!(plan.active_workers, 4);
        assert_eq!(aqe.bucket_coalesces, 0);
        let per_w: Vec<Vec<u16>> = plan
            .per_worker_specs
            .iter()
            .map(|s| s[0].assigned_buckets.clone())
            .collect();
        assert_eq!(per_w, vec![vec![0, 1], vec![2, 3], vec![4, 5], vec![6, 7]]);

        // 3. Mixed stage at full width (`w_eff == 4`) combining an auto-offloaded exchange with a
        //    non-replayable pushed DirectTcp exchange skips contiguous reshuffling to avoid
        //    draining and repushing the direct inbox.
        let pushed_direct =
            hash_exchange_with_buckets(8, vec![1_024; 8], vec![64; 8], false, Vec::new(), 4);
        let (plan, aqe) = with_test_tcp_env(
            &addrs,
            &cfg,
            &catalog,
            HashMap::from([(10, wide_offloaded), (11, pushed_direct)]),
            false,
            None,
            |env| {
                env.stages.record_object_store_exchange(10);
                try_plan_bucket_coalescing(&[10, 11], env).unwrap()
            },
        );
        assert!(plan.is_none());
        assert_eq!(aqe.bucket_coalesces, 0);
    }
}
