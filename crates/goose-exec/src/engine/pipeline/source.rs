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

//! Pipeline sources: table scans with pushed projections and runtime filters, unions,
//! and materialized children.

use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::ScanMorsels;
use goose_vector::TableSource;
use goose_vector::Vector;

use super::Rank;
use super::join_filters::UnionSemiFilterSpec;
use super::union::execute_filtered_union;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::config::ExecutionConfig;
use crate::engine::ExecutionContext;
use crate::engine::buffer_batches;
use crate::engine::execute_node_stream;
use crate::engine::grouping::GroupingRequest;
use crate::engine::grouping::compute_step_needed_cols;
use crate::engine::grouping::execute_grouping_filtered;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::sort::SplitRank;
use crate::operators::sort::TopNCutoff;
use crate::planner::PhysicalPlan;

/// Push join-key-only drops through the initial chain of probes to the scan.
fn fold_elided_join_projections(
    spec: &TableScanSpec,
    steps: &mut [StreamStep],
) -> exn::Result<Option<Vec<usize>>, ExecError> {
    let mut has_drop = false;
    let prefix = steps
        .iter()
        .take_while(|step| match step {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                has_drop |= left_indices.is_some();
                true
            }
            StreamStep::HashJoinProbe {
                table,
                residual_filter: None,
                ..
            } => !crate::operators::hash_join::emits_build_after_probe(table.join_type),
            _ => false,
        })
        .count();
    if !has_drop {
        return Ok(spec.projection.clone());
    }
    let scan = spec.try_projected_schema().map_err(ExecError::from)?;
    let schema_at = |after: usize| -> &Schema {
        if after == 0 {
            return &scan;
        }
        match &steps[after - 1] {
            StreamStep::ElidedJoinProject { output_schema, .. }
            | StreamStep::HashJoinProbe { output_schema, .. } => output_schema,
            _ => unreachable!(),
        }
    };
    let mut needed: Vec<usize> = (0..schema_at(prefix).len()).collect();
    let mut rewrites = Vec::with_capacity(prefix);
    for i in (0..prefix).rev() {
        let input = schema_at(i);
        let mut left_out = Vec::new();
        let mut right_out = Vec::new();
        let (keys, full_right) = match &steps[i] {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                left_out.extend(
                    needed
                        .iter()
                        .map(|&slot| left_indices.as_ref().map_or(slot, |l| l[slot])),
                );
                (&[][..], Some(0))
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                probe_schema,
                output_projection,
                ..
            } => {
                for &slot in &needed {
                    let (left, right) = crate::planner::properties::join_input_slots(
                        slot,
                        probe_schema.len(),
                        output_projection.as_ref(),
                    );
                    left_out.extend(left);
                    right_out.extend(right);
                }
                let full_right =
                    if matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                        Some(0)
                    } else {
                        table
                            .right_col_map
                            .is_none()
                            .then_some(table.build_batch.columns.len())
                    };
                (probe_keys.as_slice(), full_right)
            }
            _ => unreachable!(),
        };
        let output = Arc::new(schema_at(i + 1).project(&needed).map_err(ExecError::from)?);
        needed.clone_from(&left_out);
        let mut refs = HashSet::new();
        for key in keys {
            key.referenced_keys_in(input, &mut refs);
        }
        for key in refs {
            let Some(slot) = input.index_of_key(&key) else {
                return Ok(spec.projection.clone());
            };
            needed.push(slot);
        }
        needed.sort_unstable();
        needed.dedup();
        let mut positions = vec![0; input.len()];
        for (position, &slot) in needed.iter().enumerate() {
            positions[slot] = position;
        }
        for slot in &mut left_out {
            *slot = positions[*slot];
        }
        let identity = left_out.iter().copied().eq(0..needed.len())
            && full_right.is_some_and(|n| right_out.iter().copied().eq(0..n));
        let projection = (!identity).then_some((left_out, right_out));
        rewrites.push((
            input.project(&needed).map_err(ExecError::from)?,
            output,
            projection,
        ));
    }
    // Commit only after every probe key resolved, so a refused fold keeps the original chain.
    for (step, (input, output, projection)) in steps.iter_mut().zip(rewrites.into_iter().rev()) {
        match step {
            StreamStep::ElidedJoinProject {
                left_indices,
                output_schema,
                ..
            } => {
                *left_indices = projection.map(|(left, _)| left);
                *output_schema = output;
            }
            StreamStep::HashJoinProbe {
                probe_schema,
                output_schema,
                output_projection,
                ..
            } => {
                *probe_schema = input;
                *output_schema = output;
                *output_projection = projection;
            }
            _ => unreachable!(),
        }
    }
    if let Some(original) = &spec.projection {
        for slot in &mut needed {
            *slot = original[*slot];
        }
    }
    Ok((!needed.iter().copied().eq(0..spec.schema.len())).then_some(needed))
}

/// A whole file of a scan, placed like a storage range before the file is opened.
#[derive(Debug)]
struct WholeFile {
    index: usize,
    name: String,
    bytes: u64,
}

impl goose_vector::CustomMorsel for WholeFile {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        Some(self.bytes)
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.name)
    }
}

/// A whole file holds at most this multiple of one worker's average bytes. Placement fills
/// owners to 125% of the average before any overflows, so an owner exceeds that by at most
/// one such file, while every worker opens only its own files instead of every footer.
const MAX_WHOLE_FILE_SKEW: u128 = 2;

/// Which of `files` this worker owns, placed with the stage's range placement as ranges
/// that are never subdivided. Every worker computes the same owners from the same listing,
/// so the owners partition the files. Declines a listing with fewer files than workers,
/// which would leave a worker idle, or with a file larger than `MAX_WHOLE_FILE_SKEW`
/// workers' average share.
fn owned_whole_files(
    files: &[(&str, u64)],
    ring: &[u64],
    shard: usize,
    shared_cache: bool,
    pool: Option<Arc<crate::memory_pool::MemoryPool>>,
) -> exn::Result<Option<Vec<bool>>, ExecError> {
    let bytes = |size: u64| u128::from(size.max(1));
    let total: u128 = files.iter().map(|&(_, size)| bytes(size)).sum();
    let largest = files.iter().map(|&(_, size)| bytes(size)).max();
    if files.len() < ring.len()
        || largest.is_none_or(|largest| largest * ring.len() as u128 > total * MAX_WHOLE_FILE_SKEW)
    {
        return Ok(None);
    }
    let mut units: Vec<IoMorsel> = files
        .iter()
        .enumerate()
        .map(|(index, &(name, bytes))| {
            IoMorsel::custom(WholeFile {
                index,
                name: name.to_owned(),
                bytes,
            })
        })
        .collect();
    let Some(placements) =
        crate::engine::affinity::Placements::inventory(&units, 1, ring.len(), false, pool)?
    else {
        return Ok(None);
    };
    placements.retain(&mut units, ring, shard, shared_cache)?;
    let mut owned = vec![false; files.len()];
    for unit in &units {
        if let Some(file) = unit.downcast_custom::<WholeFile>() {
            owned[file.index] = true;
        }
    }
    Ok(Some(owned))
}

/// The scan column carrying a global TopN's primary key, with the cutoff its drivers share.
pub(in crate::engine) struct ScanTopN {
    output: usize,
    cutoff: Arc<TopNCutoff>,
}

impl ScanTopN {
    /// Follows the primary key from the TopN input back through filters and plain column
    /// projections to a scan output column. Any other step may change or add rows.
    ///
    /// A skipped split also skips every error its rows would raise, so the scan filters,
    /// every step expression and every ordering key must be infallible over their inputs.
    fn new(
        cutoff: &Arc<TopNCutoff>,
        steps: &[StreamStep],
        scan: &Schema,
        infallible_filters: bool,
    ) -> Option<Self> {
        if !infallible_filters {
            return None;
        }
        let infallible =
            |expr: &Expr, schema: &Schema| goose_function::expr_is_infallible(expr, Some(schema));
        let mut schema = scan;
        for step in steps {
            match step {
                StreamStep::RuntimeFilter { .. } => {}
                StreamStep::Filter { op, .. } if infallible(&op.predicate, schema) => {}
                StreamStep::Project { op, .. }
                    if op.exprs.iter().all(|expr| infallible(expr, schema)) =>
                {
                    schema = op.output_schema.as_ref();
                }
                _ => return None,
            }
        }
        if !cutoff
            .order()
            .iter()
            .all(|key| infallible(&key.expr, schema))
        {
            return None;
        }
        let primary = cutoff.primary();
        let mut expr = &primary.expr;
        for step in steps.iter().rev() {
            if let StreamStep::Project { op, .. } = step {
                let index = column_index(expr, &op.output_schema)?;
                expr = op.exprs.get(index)?;
            }
        }
        let output = column_index(expr, scan)?;
        (scan.field(output).data_type == primary.expr.get_type()).then(|| Self {
            output,
            cutoff: Arc::clone(cutoff),
        })
    }

    /// Orders splits by the best primary key their statistics allow, so the first splits
    /// read tighten the cutoff that lets later ones be skipped. The order is stable. Splits
    /// keep their planned order when none has bounds or the ranking cannot be charged.
    /// Cancellation is checked at least every 256 splits ranked, compared, merged, wrapped
    /// in a check or moved; a cancelled schedule leaves every split in `splits`.
    ///
    /// Returns, per reordered split, a check that holds once the cutoff dominates it, so
    /// read-ahead can pass over it; empty when the splits keep their planned order. The
    /// workspace stays charged for the ranks, the checks and the read-ahead plan the
    /// source builds from them, all sized by the retained splits.
    pub(in crate::engine) fn schedule(
        &self,
        source: &dyn TableSource,
        splits: &mut [IoMorsel],
        pool: Option<Arc<MemoryPool>>,
        check_cancelled: &dyn Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Vec<Option<goose_vector::SplitSkipCheck>>, ExecError> {
        /// Units of work between cancellation checks.
        const CHECK_EVERY: usize = 256;
        let len = splits.len();
        let mut steps = 0usize;
        let mut tick = || {
            steps += 1;
            if steps.is_multiple_of(CHECK_EVERY) {
                check_cancelled()
            } else {
                Ok(())
            }
        };
        let rank = std::mem::size_of::<SplitRank>();
        let index = std::mem::size_of::<usize>();
        let check = std::mem::size_of::<Option<goose_vector::SplitSkipCheck>>()
            // The check's shared allocation: two counts, three captured handles and the
            // split's index.
            .saturating_add(2 * index + 3 * index + index);
        // A source's read-ahead plan per split: an entry in the order, in the set of planned
        // slots and with its check, both while the plan is built and as it is kept.
        let plan = index
            .saturating_mul(3)
            .saturating_add(std::mem::size_of::<goose_vector::SplitSkipCheck>())
            .saturating_mul(2);
        let retained_per_split = rank.saturating_add(check).saturating_add(plan);
        let mut workspace = MemoryReservation::new(pool, "TopNScanSchedule");
        // The ranks, the order and its merge buffer, the checks and the read-ahead plan.
        let fixed = len.saturating_mul(index.saturating_mul(2).saturating_add(retained_per_split));
        if workspace.try_grow(fixed).is_err() {
            return Ok(Vec::new());
        }
        check_cancelled()?;
        let mut ranks = Vec::with_capacity(len);
        let mut known = false;
        let mut value_bytes = 0usize;
        for split in splits.iter() {
            tick()?;
            // Bound bytes are charged before they are copied and stay charged with the rank.
            let mut refused = false;
            let bounds = source.split_sort_bounds(split, self.output, &mut |bytes| {
                refused = workspace.try_grow(bytes).is_err();
                value_bytes = value_bytes.saturating_add(bytes);
                !refused
            });
            if refused {
                return Ok(Vec::new());
            }
            let rank = self.cutoff.split_order(bounds);
            known |= !matches!(rank, SplitRank::Unknown);
            ranks.push(rank);
        }
        if !known {
            return Ok(Vec::new());
        }

        // A bottom-up stable merge sort of split indices: short runs, then merge passes
        // that check for cancellation as they place each index.
        let before = |a: usize, b: usize| self.cutoff.rank_cmp(&ranks[a], &ranks[b]).is_lt();
        let mut order: Vec<usize> = Vec::with_capacity(len);
        for split in 0..len {
            tick()?;
            order.push(split);
        }
        for run in order.chunks_mut(CHECK_EVERY) {
            check_cancelled()?;
            run.sort_by(|&a, &b| self.cutoff.rank_cmp(&ranks[a], &ranks[b]));
        }
        let mut merged = vec![0usize; len];
        let mut width = CHECK_EVERY;
        while width < len {
            for start in (0..len).step_by(width.saturating_mul(2)) {
                let middle = start.saturating_add(width).min(len);
                let end = middle.saturating_add(width).min(len);
                let (mut left, mut right) = (start, middle);
                for slot in &mut merged[start..end] {
                    tick()?;
                    let take_right =
                        right < end && (left == middle || before(order[right], order[left]));
                    let from = if take_right { &mut right } else { &mut left };
                    *slot = order[*from];
                    *from += 1;
                }
            }
            std::mem::swap(&mut order, &mut merged);
            width = width.saturating_mul(2);
        }
        drop(merged);

        // Every split keeps its rank behind one shared allocation, and the workspace stays
        // charged while any check can still run.
        let mut checks = Vec::with_capacity(len);
        let ranks = Arc::new(ranks);
        let retained = len
            .saturating_mul(retained_per_split)
            .saturating_add(value_bytes);
        if retained < workspace.bytes() {
            workspace.shrink(workspace.bytes() - retained);
        }
        let charge = Arc::new(workspace);
        for &split in &order {
            tick()?;
            if matches!(ranks[split], SplitRank::Unknown) {
                checks.push(None);
                continue;
            }
            let cutoff = Arc::clone(&self.cutoff);
            let ranks = Arc::clone(&ranks);
            let charge = Arc::clone(&charge);
            let check: goose_vector::SplitSkipCheck = Arc::new(move || {
                let _charge = &charge;
                cutoff.dominates_rank(&ranks[split])
            });
            checks.push(Some(check));
        }

        // Move each split to its place by following the permutation's cycles. A cancelled
        // move leaves every split in `splits`, in some order.
        const PLACED: usize = usize::MAX;
        for start in 0..len {
            let mut at = start;
            loop {
                let from = std::mem::replace(&mut order[at], PLACED);
                if from == PLACED || from == start {
                    break;
                }
                tick()?;
                splits.swap(at, from);
                at = from;
            }
        }
        Ok(checks)
    }

    /// Reads `split`'s bounds with their bytes charged, and decides on them. Bounds whose
    /// charge is refused are unknown, so the split is kept.
    fn decide(
        &self,
        source: &dyn TableSource,
        split: &IoMorsel,
        decide: impl FnOnce(&TopNCutoff, Option<&goose_vector::SplitSortBounds>) -> bool,
    ) -> bool {
        if self.cutoff.version() == 0 {
            return false;
        }
        let mut charge =
            MemoryReservation::new(self.cutoff.memory_pool().cloned(), "TopNScanProbe");
        let bounds = source.split_sort_bounds(split, self.output, &mut |bytes| {
            charge.try_grow(bytes).is_ok()
        });
        decide(&self.cutoff, bounds.as_ref())
    }

    /// Whether no row of `split` can reach the TopN result, checked before it is read.
    /// Counts the split as pruned; the caller must then skip it.
    pub(in crate::engine) fn excludes(&self, source: &dyn TableSource, split: &IoMorsel) -> bool {
        self.decide(source, split, TopNCutoff::excludes_split)
    }

    /// [`Self::excludes`] without counting, for readiness probes and lookahead that must
    /// neither wait on nor start reads of a split that will be skipped.
    pub(in crate::engine) fn would_exclude(
        &self,
        source: &dyn TableSource,
        split: &IoMorsel,
    ) -> bool {
        self.decide(source, split, TopNCutoff::dominates)
    }
}

fn column_index(expr: &Expr, schema: &Schema) -> Option<usize> {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => schema.resolve_column(*id, qualifier.as_deref(), name),
        _ => None,
    }
}

pub(super) fn build_scan_source(
    spec: &TableScanSpec,
    steps: &mut Vec<StreamStep>,
    mut runtime_filters: Vec<RuntimeFilter>,
    cutoff: Option<&Arc<TopNCutoff>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    for set in &spec.key_sets {
        let filter = RuntimeFilter::from_exchange_keys(spec.schema.field(set.slot), set);
        // Local join IDs start at one. Zero marks a completed exchange in scan feedback.
        runtime_filters.push(filter.with_producer_join_id(0).advisory());
    }
    let _deadline = ctx.config.query_deadline.enter();
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_scan(spec, &metrics);
    let _flow_op = crate::flow::enter_op(&metrics);
    let ts = ctx.catalog.get(&spec.table_name).ok_or_else(|| {
        ExecError::table_not_found(format!("Table '{}' not found in catalog", spec.table_name))
    })?;
    let effective_proj = if ts.supports_unprojected_filters() {
        fold_elided_join_projections(spec, steps)?
    } else {
        spec.projection.clone()
    };
    // Sources may expose extra columns only when a projection is explicit.
    let visible = (ts.schema().len() != spec.schema.len())
        .then(|| (0..spec.schema.len()).collect::<Vec<_>>());
    let shared_projection = spec.projection.as_deref().or(visible.as_deref());

    let has_filters = !spec.filters.is_empty() || !runtime_filters.is_empty();
    let projection = effective_proj.as_deref().or(visible.as_deref());
    // Only the committed exchange domain and static predicates are shared
    // across shards. Keep them together for scan sizing and ownership.
    runtime_filters.sort_by_key(|rf| rf.producer_join_id != Some(0));
    let shared_count = runtime_filters.partition_point(|rf| rf.producer_join_id == Some(0));
    let shared_filters = &runtime_filters[..shared_count];
    let (morsel_size, target_drivers) = match &ctx.stage_split_policy {
        Some(policy) => (
            ExecutionConfig::morsel_size_for_policy(
                policy,
                &spec.schema,
                shared_projection,
                !spec.filters.is_empty() || !shared_filters.is_empty(),
            ),
            policy.target_drivers.max(1),
        ),
        None => (
            ctx.config
                .effective_morsel_size(&spec.schema, projection, has_filters),
            ctx.config.num_drivers.max(1),
        ),
    };
    // A distributed worker places storage ranges on the stage's worker ring. With file
    // owners chosen before any file opens, it plans only its own files and nothing remains
    // to place.
    let ring = ctx
        .stage_split_policy
        .as_ref()
        .map(|p| p.worker_ring.as_ref())
        .unwrap_or_default();
    // On one host, native file owners share the kernel page cache. Scan-only
    // stages have identical split lists and can stripe their morsels directly.
    let shared_cache = ctx
        .stage_split_policy
        .as_ref()
        .is_some_and(|p| p.all_loopback)
        && ts.host_page_cache();
    let places_ranges = (!shared_cache || !ctx.stage_can_subdivide_scan_ranges)
        && !ring.is_empty()
        && ts.prefers_cache_affinity();
    let mut placement_error = None;
    let owned_files = match ctx.worker_shard {
        Some((shard, width)) if places_ranges && width > 1 && ring.len() == width => ts
            .plan_worker_files(
                projection,
                &spec.filters,
                &runtime_filters,
                shared_count,
                morsel_size,
                target_drivers,
                &mut |files| {
                    owned_whole_files(files, ring, shard, shared_cache, ctx.memory_pool.clone())
                        .unwrap_or_else(|error| {
                            placement_error = Some(error);
                            None
                        })
                },
            )
            .map_err(ExecError::from_io)?,
        _ => None,
    };
    if let Some(error) = placement_error {
        return Err(error);
    }
    let placed_files = owned_files.is_some();
    let (mut morsels, mut scan_stats) = match owned_files {
        Some((morsels, stats)) => (ScanMorsels::Fixed(morsels), stats),
        None if ctx.worker_shard.is_none() && ctx.stage_split_policy.is_none() => ts
            .plan_local_morsels(
                projection,
                &spec.filters,
                &runtime_filters,
                morsel_size,
                target_drivers,
            )
            .map_err(ExecError::from_io)?,
        None => ts
            .plan_morsels_for_drivers(
                projection,
                &spec.filters,
                &runtime_filters,
                morsel_size,
                target_drivers,
            )
            .map(|(morsels, stats)| (ScanMorsels::Fixed(morsels), stats))
            .map_err(ExecError::from_io)?,
    };
    let mut name = format!("MorselScanExec ({})", spec.table_name);
    if !runtime_filters.is_empty() {
        let routed = runtime_filters
            .iter()
            .map(|rf| {
                let kind = match &rf.kind {
                    RuntimeFilterKind::Empty => "empty",
                    RuntimeFilterKind::Int32 {
                        exact_bitset: Some(_),
                        ..
                    }
                    | RuntimeFilterKind::Int64 {
                        exact_bitset: Some(_),
                        ..
                    } => "exact",
                    RuntimeFilterKind::Int32 { bloom: Some(_), .. }
                    | RuntimeFilterKind::Int64 { bloom: Some(_), .. }
                    | RuntimeFilterKind::Utf8 { .. } => "bloom",
                    _ => "range",
                };
                format!("{} {kind}", rf.column_name)
            })
            .collect::<Vec<_>>()
            .join(", ");
        name.push_str(&format!(" [runtime filters: {routed}]"));
    }
    let rf_meta = RfMeta::applied(&runtime_filters);
    let split_shard = ctx
        .worker_shard
        .filter(|&(_, width)| !placed_files && width > 1);
    // Attribute bytes per retained range consistently across local, single-worker,
    // whole-file, and split scans for columnar sources whose ranges all carry weights
    // (preserving source-reported totals for incomplete weights and overhead-bearing sources).
    let mut use_range_bytes = ts.split_scan_bytes_from_ranges();
    if let Some((shard, width)) = split_shard {
        let ScanMorsels::Fixed(fixed) = &mut morsels else {
            unreachable!("Distributed scans plan indexed morsels");
        };
        let mut placements = None;
        let shared_inventory;
        let splits = if places_ranges {
            if ring.len() != width {
                return Err(exn::Exn::new(ExecError::internal(
                    "Scan affinity ring does not match the stage width",
                )));
            }
            // Even a shard with no surviving splits needs the shared inventory.
            // A local rejection of a shared file only skips this shard's row groups.
            if shared_count < runtime_filters.len() || projection != shared_projection {
                (shared_inventory, scan_stats) = ts
                    .plan_morsels_for_drivers(
                        shared_projection,
                        &spec.filters,
                        shared_filters,
                        morsel_size,
                        target_drivers,
                    )
                    .map_err(ExecError::from_io)?;
                &shared_inventory
            } else {
                &*fixed
            }
        } else {
            &*fixed
        };
        // Decide byte accounting consistently across all workers from the shared split
        // inventory so every shard agrees when any range lacks a weight.
        use_range_bytes = use_range_bytes
            && splits
                .iter()
                .all(|range| range.planned_scan_bytes().is_some());
        if places_ranges && !splits.is_empty() {
            placements = crate::engine::affinity::Placements::inventory(
                splits,
                spec.schema.nominal_row_bytes().max(1),
                width,
                ctx.stage_can_subdivide_scan_ranges,
                ctx.memory_pool.clone(),
            )?;
        }
        // Shard zero reports exclusions from shared predicates once. Each owner
        // adds the groups that disappeared under its local filters.
        if shard != 0 {
            scan_stats = Default::default();
        }
        if let Some(placements) = placements {
            scan_stats.pruned_row_groups += placements.retain(fixed, ring, shard, shared_cache)?;
        } else {
            let mut index = 0;
            fixed.retain(|_| {
                let keep = index % width == shard;
                index += 1;
                keep
            });
        }
    }
    let scan_output_schema = match projection {
        Some(indices) => Arc::new(spec.schema.project(indices).map_err(ExecError::from)?),
        None => Arc::new(spec.schema.clone()),
    };
    let needs_stream_rf = !runtime_filters.is_empty()
        && (!ts.supports_unprojected_filters()
            || matches!(&morsels, ScanMorsels::Fixed(fixed) if matches!(fixed.first(), Some(IoMorsel::Memory(_)))));
    if needs_stream_rf {
        let rf_names: Vec<String> = runtime_filters
            .iter()
            .map(|r| r.column_name.clone())
            .collect();
        let col_slots = runtime_filters
            .iter()
            .map(|r| scan_output_schema.index_of(&r.column_name))
            .collect();
        steps.insert(
            0,
            StreamStep::RuntimeFilter {
                filters: Arc::new(runtime_filters),
                col_slots,
                metrics: OperatorMetrics::new_arc(),
                name: format!("RuntimeFilterExec ([{}])", rf_names.join(", ")),
            },
        );
    }
    let infallible_filters = spec
        .filters
        .iter()
        .all(|e| goose_function::expr_is_infallible(e, Some(&spec.schema)));
    let topn = cutoff
        .and_then(|cutoff| ScanTopN::new(cutoff, steps, &scan_output_schema, infallible_filters));
    let mut skip = Vec::new();
    if let (Some(topn), ScanMorsels::Fixed(fixed)) = (&topn, &mut morsels) {
        skip = topn.schedule(ts.as_ref(), fixed, ctx.memory_pool.clone(), &|| {
            ctx.check_cancelled()
        })?;
    }
    if let ScanMorsels::Fixed(fixed) = &morsels {
        if skip.is_empty() {
            ts.arm_morsels(fixed);
        } else {
            ts.arm_morsels_ranked(fixed, &skip, &|| ctx.check_cancelled().is_err());
        }
    }
    // Progress and split owners use the same projected bytes after all pruning and placement.
    let range_bytes = std::cell::LazyCell::new(|| match &morsels {
        ScanMorsels::Fixed(fixed) => fixed.iter().try_fold(0_u64, |sum, range| {
            sum.checked_add(range.planned_scan_bytes()?)
        }),
        ScanMorsels::Deferred(_) => None,
    });
    if use_range_bytes && let Some(bytes) = *range_bytes {
        scan_stats.bytes_scanned = bytes;
    }
    let scan_pass = ctx.scan_occurrences.as_ref().map(|scans| {
        scans.open(
            std::ptr::from_ref(spec) as usize,
            &ctx.config.scan_byte_budget,
            || *range_bytes,
        )
    });
    metrics.add_scan_stats(&scan_stats);
    Ok(PipelineSource::Table {
        scan_table: spec.table_name.clone(),
        scan_pass,
        rf_meta,
        source: Arc::clone(ts),
        morsels,
        output_schema: scan_output_schema,
        infallible_filters,
        metrics,
        name,
        topn,
    })
}

pub(super) fn build_pipeline_source<'plan>(
    plan: &'plan PhysicalPlan,
    steps: &mut Vec<StreamStep>,
    runtime_filters: Vec<RuntimeFilter>,
    grouped: Option<&std::collections::HashMap<String, String>>,
    rank: Option<Rank<'_>>,
    semi_filter: Option<UnionSemiFilterSpec>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'plan>, ExecError> {
    match plan {
        PhysicalPlan::Scan { spec } => build_scan_source(
            spec,
            steps,
            runtime_filters,
            rank.and_then(|rank| rank.cutoff),
            ctx,
        ),
        PhysicalPlan::Values { schema, rows } => {
            let (worker, workers) = ctx.worker_shard.unwrap_or((0, 1));
            let rows: Vec<_> = rows.iter().skip(worker).step_by(workers.max(1)).collect();
            let mut batches = Vec::new();
            if !rows.is_empty() {
                let mut cols = Vec::with_capacity(schema.len());
                for (ci, f) in schema.fields.iter().enumerate() {
                    let scalars: Vec<_> = rows.iter().map(|r| r[ci].clone()).collect();
                    cols.push(Arc::new(
                        Vector::from_scalars(&f.data_type, &scalars)
                            .map_err(ExecError::from_vector)?,
                    ));
                }
                batches.push(
                    RowVector::new_with_rows(Arc::new(schema.clone()), cols, rows.len())
                        .map_err(ExecError::from_vector)?,
                );
            }
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "Values")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::Values,
                rf_meta: Default::default(),
                name: "ValuesExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::EmptyRelation {
            produce_one_row,
            schema,
        } => {
            let batches = if *produce_one_row && ctx.worker_shard.is_none_or(|(id, _)| id == 0) {
                vec![
                    RowVector::new_with_rows(Arc::new(schema.clone()), vec![], 1)
                        .map_err(ExecError::from_vector)?,
                ]
            } else {
                vec![]
            };
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "EmptyRelation")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::EmptyRelation,
                rf_meta: Default::default(),
                name: "EmptyRelationExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::ExchangeSource {
            exchange_id,
            schema,
            ..
        } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            let stream = ctx
                .exchange_stream_override
                .as_ref()
                .map(|open| open(plan))
                .transpose()?
                .flatten();
            if let Some(stream) = stream {
                Ok(PipelineSource::ExchangeStream {
                    exchange_id: *exchange_id,
                    stream,
                    output_schema: Arc::new(schema.clone()),
                    metrics,
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                })
            } else {
                let batches = ctx
                    .exchange_override
                    .as_ref()
                    .and_then(|f| f(plan))
                    .unwrap_or_default();
                Ok(PipelineSource::Materialized {
                    batches: buffer_batches(batches, ctx, &metrics, "ExchangeInput")?,
                    schema: schema.clone(),
                    metrics,
                    preserved_metrics: None,
                    profile_kind: Kind::ExchangeSource {
                        exchange_id: *exchange_id,
                    },
                    rf_meta: Default::default(),
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                    children_profiles: vec![],
                })
            }
        }
        PhysicalPlan::Union { inputs, schema } if crate::engine::union_streams(plan) => Ok(
            PipelineSource::Union(inputs, Arc::new(schema.clone()), runtime_filters),
        ),
        PhysicalPlan::Union { inputs, schema } => {
            let (batches, profile) =
                execute_filtered_union(inputs, schema, &runtime_filters, ctx, &mut None)?;
            Ok(PipelineSource::replay(batches, schema.clone(), profile))
        }
        PhysicalPlan::AsofJoin { .. } => build_asof_source(plan, ctx),
        other => {
            let (batches, child_prof) = match other {
                PhysicalPlan::HashAgg {
                    default_key_positions,
                    default_groups,
                    input,
                    group_exprs,
                    aggr_exprs,
                    mode,
                    schema,
                } if default_groups.is_empty()
                    && (*mode == HashAggMode::Single
                        || (*mode == HashAggMode::Final && runtime_filters.is_empty())) =>
                {
                    let needed = compute_step_needed_cols(steps, schema);
                    let filters = runtime_filters
                        .into_iter()
                        .filter_map(|mut rf| {
                            if !rf.is_advisory() {
                                return None;
                            }
                            rf.column_name = grouped?.get(&rf.column_name)?.clone();
                            Some(rf)
                        })
                        .collect();
                    match execute_grouping_filtered(
                        GroupingRequest {
                            plan: Some(other),
                            input,
                            group_exprs: group_exprs.clone(),
                            aggr_exprs,
                            mode: mode.clone(),
                            schema,
                            default_groups,
                            default_key_positions,
                            operator: format!("HashAggExec ({mode:?})"),
                            needed_output_cols: needed.as_deref(),
                            positional_input: None,
                        },
                        ctx,
                        filters,
                        steps,
                        rank.map(|rank| (rank.fetch, rank.order)),
                        semi_filter,
                    )? {
                        crate::engine::grouping::GroupingOutput::Complete(rows, profile) => {
                            (rows, profile)
                        }
                        crate::engine::grouping::GroupingOutput::Pipeline(source, mut prefix) => {
                            prefix.append(steps);
                            *steps = prefix;
                            return Ok(source);
                        }
                    }
                }
                PhysicalPlan::Window {
                    input,
                    window_exprs,
                    partition_limit,
                    schema,
                    ..
                } if !crate::engine::steps::streams_row_numbers(other) => {
                    let post_filter = match steps.first() {
                        Some(StreamStep::Filter { op, .. })
                            if op.can_filter_final_groups(schema) =>
                        {
                            match steps.remove(0) {
                                StreamStep::Filter { op, name } => Some((op, name)),
                                _ => unreachable!(),
                            }
                        }
                        _ => None,
                    };
                    crate::engine::execute_window(
                        other,
                        input,
                        window_exprs,
                        *partition_limit,
                        schema,
                        post_filter,
                        ctx,
                    )?
                }
                _ => execute_node_stream(other, ctx, &mut None)?,
            };
            Ok(PipelineSource::replay(batches, other.schema(), child_prof))
        }
    }
}

fn build_asof_source(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::AsofJoin {
        left,
        right,
        join_type,
        on,
        left_time,
        right_time,
        match_op,
        schema,
        output_projection,
    } = plan
    else {
        unreachable!("ASOF source requires AsofJoin")
    };
    let (left_keys, right_keys): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
    let left_sort = crate::operators::asof_join::sort_order(&left_keys, left_time, *match_op);
    let right_sort = crate::operators::asof_join::sort_order(&right_keys, right_time, *match_op);
    // With a finite pool and spill available, release the left sort footprint before
    // reserving space for the right sort.
    let (sorted_left, lp) =
        crate::engine::execute_sort_node_with_spill_output(left, &left_sort, ctx, true)?;
    // Equal right times select the first matching input row. Keep source ranges
    // in order as the sorted runs are built, even when drivers finish out of order.
    let (sorted_right, rp) = crate::engine::run_sort(
        right,
        &right_sort,
        ctx,
        crate::engine::SortOutput::Buffer,
        true,
        0..usize::MAX,
        OperatorMetrics::new_arc(),
    )?;
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    metrics.add_rows_in(
        sorted_left
            .num_rows()
            .saturating_add(sorted_right.num_rows()) as u64,
    );
    metrics.add_batches_in(
        sorted_left
            .num_batches()
            .saturating_add(sorted_right.num_batches()) as u64,
    );

    let batches =
        crate::operators::asof_join::merge_stream(crate::operators::asof_join::AsofMergeSpec {
            sorted_left,
            sorted_right,
            left_keys,
            right_keys,
            left_time: left_time.clone(),
            right_time: right_time.clone(),
            left_schema: left.schema(),
            right_schema: right.schema(),
            output_schema: Arc::new(schema.clone()),
            output_projection: output_projection.clone(),
            join_type: *join_type,
            match_op: *match_op,
            pool: ctx.memory_pool.clone(),
            batch_size: ctx.config.batch_size,
        });
    Ok(PipelineSource::Materialized {
        batches,
        schema: schema.clone(),
        metrics,
        profile_kind: crate::ProfileOperatorKind::AsofJoin,
        rf_meta: Default::default(),
        preserved_metrics: None,
        name: format!("AsofJoinExec ({join_type:?})"),
        children_profiles: vec![lp, rp],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each worker computes its whole files independently; together the owners partition
    /// the listing, and each worker's bytes stay within the placement slack.
    #[test]
    fn whole_file_affinity_partitions_listing_across_workers() {
        let names: Vec<String> = (0..256)
            .map(|i| format!("s3://warehouse/t/data/{i:05}.goose"))
            .collect();
        let files: Vec<(&str, u64)> = names
            .iter()
            .enumerate()
            .map(|(i, name)| (name.as_str(), 1_000 + (i as u64 * 7_919) % 9_000))
            .collect();
        let total: u128 = files.iter().map(|&(_, bytes)| u128::from(bytes)).sum();
        let ring = [31, 26, 19, 63, 7, 12, 44, 90];
        for shared_cache in [false, true] {
            let mut owners = vec![0; files.len()];
            let mut loads = vec![0_u128; ring.len()];
            for (shard, load) in loads.iter_mut().enumerate() {
                let owned = owned_whole_files(&files, &ring, shard, shared_cache, None)
                    .unwrap()
                    .expect("small files are placed whole");
                for (index, _) in owned.iter().enumerate().filter(|(_, own)| **own) {
                    owners[index] += 1;
                    *load += u128::from(files[index].1);
                }
            }
            assert!(owners.iter().all(|&count| count == 1), "{shared_cache}");
            let ceiling = (total * 5).div_ceil(4 * ring.len() as u128);
            assert!(
                loads.iter().all(|&load| 0 < load && load <= ceiling),
                "{shared_cache}: {loads:?} over {ceiling}"
            );
        }
        // The owners follow the files, not their listing order.
        let mut reversed = files.clone();
        reversed.reverse();
        let forward = owned_whole_files(&files, &ring, 3, false, None)
            .unwrap()
            .unwrap();
        let backward = owned_whole_files(&reversed, &ring, 3, false, None)
            .unwrap()
            .unwrap();
        assert!(forward.iter().eq(backward.iter().rev()));
    }

    /// A listing with fewer files than workers, or with one file over twice a worker's
    /// average share, is declined.
    #[test]
    fn whole_file_affinity_declines_uneven_listings() {
        let ring = [5, 9, 13];
        assert!(
            owned_whole_files(&[], &ring, 0, false, None)
                .unwrap()
                .is_none()
        );
        let few = [("a", 10), ("b", 10)];
        assert!(
            owned_whole_files(&few, &ring, 0, false, None)
                .unwrap()
                .is_none()
        );
        let names: Vec<String> = (0..64).map(|i| format!("f{i}")).collect();
        let mut skewed: Vec<(&str, u64)> = names.iter().map(|name| (name.as_str(), 10)).collect();
        // 2,000 of 2,630 bytes is over twice the 877-byte share of each of three workers.
        skewed[0].1 = 2_000;
        assert!(
            owned_whole_files(&skewed, &ring, 0, false, None)
                .unwrap()
                .is_none()
        );
        skewed[0].1 = 10;
        assert!(
            owned_whole_files(&skewed, &ring, 0, false, None)
                .unwrap()
                .is_some()
        );
    }

    /// Two equal files per worker are placed whole: 32 workers each own exactly two of 64
    /// files, so no worker opens another worker's footer.
    #[test]
    fn whole_file_affinity_places_two_equal_files_per_worker() {
        let names: Vec<String> = (0..64)
            .map(|i| format!("s3://warehouse/t/data/{i:05}.parquet"))
            .collect();
        let files: Vec<(&str, u64)> = names.iter().map(|name| (name.as_str(), 1 << 30)).collect();
        let ring: Vec<u64> = (0..32).map(|i| 1_000 + i * 37).collect();
        for shared_cache in [false, true] {
            let mut owners = vec![0; files.len()];
            for shard in 0..ring.len() {
                let owned = owned_whole_files(&files, &ring, shard, shared_cache, None)
                    .unwrap()
                    .expect("64 equal files are placed whole on 32 workers");
                assert_eq!(owned.iter().filter(|&&own| own).count(), 2, "{shard}");
                for (index, _) in owned.iter().enumerate().filter(|(_, own)| **own) {
                    owners[index] += 1;
                }
            }
            assert!(owners.iter().all(|&count| count == 1), "{shared_cache}");
        }
    }
}
