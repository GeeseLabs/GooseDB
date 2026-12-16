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

//! Query-scoped estimates for deciding which side of a join can be replicated.
use goose_ir::BinaryOp;
use goose_ir::StatisticsProvider;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::cardinality as rows;

use super::cardinality::CatalogStatsOverlay;
use super::*;

#[derive(Clone, Copy, Debug)]
pub(super) struct PlanSizeEstimate {
    pub est_rows: f64,
    pub base_rows: f64,
    pub est_bytes: u64,
    pub broadcast_bytes: u64,
}

impl PlanSizeEstimate {
    fn cardinality(self) -> CardinalityEstimate {
        CardinalityEstimate {
            est_rows: self.est_rows,
            base_rows: self.base_rows,
        }
    }
}

/// Approximate exchange volume introduced by spreading one worker's plan over a ring.
/// Counts may be reused for different idle capacities without replanning under admission.
#[derive(Clone, Debug, Default)]
pub struct FanoutEstimate {
    exchanges: Vec<ExchangeVolume>,
}
#[derive(Clone, Debug)]
enum ExchangeVolume {
    Gather(u64),
    Partition(u64),
    Partial {
        input: u64,
        groups: u64,
    },
    Join {
        repartition: u64,
        hash_rows: u64,
        broadcast: Option<u64>,
    },
}

impl FanoutEstimate {
    pub fn new(
        plan: &LogicalPlan,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
        config: &ExecutionConfig,
    ) -> Self {
        let mut result = Self::default();
        let mut sizes = PlanSizer::new_with_stats(catalog, stats);
        result.collect(plan, &mut sizes, config);
        result
    }

    fn collect(&mut self, plan: &LogicalPlan, sizes: &mut PlanSizer, config: &ExecutionConfig) {
        if let LogicalPlan::WithCtes { ctes, body } = plan {
            sizes.in_cte_scope(ctes, |sizes| {
                for def in ctes {
                    self.collect(&def.plan, sizes, config);
                    sizes.record_cte(def.id, &def.plan);
                }
                self.collect(body, sizes, config);
            });
            return;
        }
        for child in plan.children() {
            self.collect(child, sizes, config);
        }
        let movement = match plan {
            LogicalPlan::Aggregate {
                input,
                aggr_exprs,
                group_exprs,
                ..
            } => {
                let source = sizes.size(input);
                let grouped = sizes.size(plan);
                let schema = input.schema();
                let mut state_width = 0usize;
                for key in group_exprs {
                    state_width += key.data_type(&schema).map_or(0, |t| t.nominal_byte_width());
                }
                let partial = aggr_exprs.iter().enumerate().all(|(i, a)| {
                    let Ok(spec) = AggSpec::from_expr(a, &schema) else {
                        return false;
                    };
                    if spec.distinct || spec.func.is_holistic() {
                        return false;
                    }
                    state_width += spec
                        .partial_fields(i)
                        .iter()
                        .map(|f| f.data_type.nominal_byte_width())
                        .sum::<usize>();
                    true
                });
                if partial {
                    ExchangeVolume::Partial {
                        input: (source.est_rows * state_width as f64).ceil() as u64,
                        groups: (grouped.est_rows * state_width as f64).ceil() as u64,
                    }
                } else {
                    ExchangeVolume::Partition(source.est_bytes)
                }
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                ..
            } if !kind.is_asof() => {
                let Some(join_type) = kind.non_asof_join_type() else {
                    unreachable!("asof excluded above");
                };
                let (l, r) = (sizes.size(left), sizes.size(right));
                let (on, _) = sizes.split_join_condition(condition.as_ref(), left, right);
                let has_keys = !on.is_empty() || kind.is_mark_in();
                let threshold = config.effective_broadcast_threshold_bytes(2);
                let eligible = |build, probe| {
                    goose_ir::stats::broadcast_exchange_cost(build, probe, None, threshold, 2)
                        .map(|_| build)
                };
                let right = (!matches!(join_type, JoinType::Right | JoinType::Full))
                    .then(|| eligible(r.broadcast_bytes, l.est_bytes))
                    .flatten();
                let left = matches!(join_type, JoinType::Inner | JoinType::Right)
                    .then(|| eligible(l.broadcast_bytes, r.est_bytes))
                    .flatten();
                ExchangeVolume::Join {
                    repartition: l.est_bytes.saturating_add(r.est_bytes),
                    hash_rows: if !has_keys {
                        0
                    } else {
                        (l.est_rows + r.est_rows).ceil() as u64
                    },
                    broadcast: left.into_iter().chain(right).min(),
                }
            }
            LogicalPlan::Sort { input, .. } => ExchangeVolume::Gather(sizes.size(input).est_bytes),
            LogicalPlan::Window {
                input,
                window_exprs,
                ..
            } if window_exprs
                .first()
                .is_some_and(|w| w.partition_by.is_empty()) =>
            {
                ExchangeVolume::Gather(sizes.size(input).est_bytes)
            }
            LogicalPlan::Window { input, .. } => {
                ExchangeVolume::Partition(sizes.size(input).est_bytes)
            }
            _ => return,
        };
        self.exchanges.push(movement);
    }

    /// Charge bytes sent on the wire separately from encoding and decoding.
    /// Adding cores divides partitioned codec work, never the byte count. A
    /// gather retains its single receiver bottleneck.
    pub fn transfer_cost(
        &self,
        workers: usize,
        baseline_cores: usize,
        active_cores: usize,
    ) -> u128 {
        if workers <= 1 {
            return 0;
        }
        let n = workers as u128;
        let partition = |bytes: u128| bytes * (n - 1) / n;
        let cost = |wire: u128, scatter: u128| {
            wire.saturating_add(
                (wire + scatter).saturating_mul(baseline_cores as u128)
                    / active_cores.max(1) as u128,
            )
        };
        self.exchanges
            .iter()
            .map(|v| match *v {
                ExchangeVolume::Gather(bytes) => partition(u128::from(bytes)) * 2,
                ExchangeVolume::Partition(bytes) => cost(partition(u128::from(bytes)), 0),
                ExchangeVolume::Partial { input, groups } => {
                    cost(partition(u128::from(input).min(u128::from(groups) * n)), 0)
                }
                ExchangeVolume::Join {
                    repartition,
                    broadcast,
                    hash_rows,
                } => {
                    let hash = partition(u128::from(repartition));
                    if let Some(wire) = broadcast
                        .map(|b| u128::from(b) * (n - 1))
                        .filter(|&b| b + b / 2 <= hash)
                    {
                        return cost(wire, 0);
                    }
                    // partition_batch hashes all input rows and permutes their indices,
                    // even for locally owned buckets. Neither buffer is sent on the wire.
                    let index_bytes = size_of::<u64>() + size_of::<u32>();
                    cost(hash, u128::from(hash_rows) * index_bytes as u128)
                }
            })
            .fold(0, u128::saturating_add)
    }
}

/// Competing implementations of the same logical group and required property.
/// A missing cost means the alternative cannot deliver that property safely.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Strategy {
    OrderedLimit,
    BoundedHeap,
    ColumnarSort,
    Repartition,
    BroadcastRight,
    BroadcastLeft,
    KeepAlignment,
    PreferredLookahead,
    NaturalGrouping,
    JoinKeyGrouping,
    GatherThenLimit,
    PartialThenGather,
}

/// Estimates only rank legal implementations. Network movement is the first
/// objective of distributed choices, then processed bytes, then retained state.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Cost {
    exchange_bytes: u64,
    work_bytes: u64,
    state_bytes: u64,
}
impl Cost {
    pub(super) fn movement(exchange_bytes: u64, work_bytes: u64) -> Self {
        Self {
            exchange_bytes,
            work_bytes,
            state_bytes: 0,
        }
    }
    pub(super) fn exchange(bytes: u64) -> Self {
        Self::movement(bytes, 0)
    }
    /// Cost of broadcasting `build_bytes` to all `workers`: `exchange_cost`
    /// captures wire fan-out plus build amplification, while `work_bytes` and
    /// `state_bytes` expose the N-copy cluster hash-table footprint in EXPLAIN.
    pub(super) fn broadcast(exchange_cost: u64, build_bytes: u64, workers: usize) -> Self {
        let cluster_build = build_bytes.saturating_mul(workers.max(1) as u64);
        Self {
            exchange_bytes: exchange_cost,
            work_bytes: cluster_build,
            state_bytes: cluster_build,
        }
    }
    /// Cost of hash-repartitioning a join whose build side occupies a single
    /// partitioned `build_bytes` footprint across the cluster.
    pub(super) fn repartition(exchange_cost: u64, build_bytes: u64) -> Self {
        Self {
            exchange_bytes: exchange_cost,
            work_bytes: build_bytes,
            state_bytes: build_bytes,
        }
    }
    fn state(state_bytes: u64) -> Self {
        Self {
            state_bytes,
            ..Self::default()
        }
    }
}

pub(super) struct PlanSizer<'a> {
    catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&'a dyn goose_ir::StatisticsProvider>,
    ctes: HashMap<u64, PlanSizeEstimate>,
    cte_plans: HashMap<u64, LogicalPlan>,
    cte_partitionings: HashMap<u64, (Schema, Option<Partitioning>)>,
    parent_exchange_benefit: Option<u64>,
    pub(super) search: properties::Search,
}

fn estimate(rows: f64, base: f64, bytes: f64) -> PlanSizeEstimate {
    PlanSizeEstimate {
        est_rows: rows,
        base_rows: base,
        est_bytes: bytes.ceil() as u64,
        broadcast_bytes: bytes.ceil() as u64,
    }
}

fn scaled(c: PlanSizeEstimate, rows: f64) -> PlanSizeEstimate {
    let fraction = rows / c.est_rows.max(1.0);
    PlanSizeEstimate {
        est_rows: rows,
        est_bytes: (c.est_bytes as f64 * fraction).ceil() as u64,
        broadcast_bytes: (c.broadcast_bytes as f64 * fraction).ceil() as u64,
        ..c
    }
}

fn cold_row_bytes(schema: &Schema) -> usize {
    // Allow longer decoded payloads on cold variable-width scans until measurement is available.
    schema
        .fields
        .iter()
        .map(|field| {
            if field.data_type.is_variable_width() {
                512
            } else {
                field.data_type.nominal_byte_width()
            }
        })
        .sum::<usize>()
        .max(1)
}

/// Carry decoded and admission estimates through row-shape changes. Fixed-width output
/// uses its own layout; variable-width output retains the input's measured size per nominal byte.
/// Variable-width join outputs retain the observed per-row widths of their
/// contributing inputs. Semi and anti joins contribute only their probe width.
fn join_size(
    rows: f64,
    base: f64,
    schema: &Schema,
    left: PlanSizeEstimate,
    right: Option<PlanSizeEstimate>,
) -> PlanSizeEstimate {
    let mut size = estimate(rows, base, rows * schema.nominal_row_bytes() as f64);
    if schema.has_variable_width_fields() {
        let bytes = |measure: fn(PlanSizeEstimate) -> u64| {
            let width = |side: PlanSizeEstimate| measure(side) as f64 / side.est_rows.max(1.0);
            (rows * (width(left) + right.map_or(0.0, width))).ceil() as u64
        };
        size.est_bytes = bytes(|c| c.est_bytes);
        size.broadcast_bytes = bytes(|c| c.broadcast_bytes);
    }
    size
}

fn reshape(c: PlanSizeEstimate, rows: f64, input: &Schema, output: &Schema) -> PlanSizeEstimate {
    let nominal = output.nominal_row_bytes() as f64;
    let bytes = rows * nominal;
    let mut next = estimate(rows, c.base_rows, bytes);
    if output.has_variable_width_fields() {
        if input.has_variable_width_fields() {
            let ratio = rows / c.est_rows.max(1.0) * nominal / input.nominal_row_bytes() as f64;
            next.est_bytes = (c.est_bytes as f64 * ratio).ceil() as u64;
            next.broadcast_bytes = (c.broadcast_bytes as f64 * ratio).ceil() as u64;
        } else {
            next.broadcast_bytes = (rows * cold_row_bytes(output) as f64).ceil() as u64;
        }
    }
    next
}

impl<'a> PlanSizer<'a> {
    #[cfg(test)]
    pub fn new(catalog: &'a HashMap<String, Arc<dyn TableSource>>) -> Self {
        Self::new_with_stats(catalog, None)
    }

    pub fn new_with_stats(
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
        stats: Option<&'a dyn goose_ir::StatisticsProvider>,
    ) -> Self {
        Self {
            catalog,
            stats,
            ctes: HashMap::new(),
            cte_plans: HashMap::new(),
            cte_partitionings: HashMap::new(),
            parent_exchange_benefit: None,
            search: properties::Search::default(),
        }
    }
    /// Scope the estimated parent exchange bytes saved when a child subtree
    /// satisfies the active `preferred` distribution. Restores the previous
    /// value on return so nested operators stay isolated.
    pub(super) fn with_preference_benefit<T>(
        &mut self,
        benefit: Option<u64>,
        plan: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let prev = std::mem::replace(&mut self.parent_exchange_benefit, benefit);
        let result = plan(self);
        self.parent_exchange_benefit = prev;
        result
    }
    pub(super) fn preference_benefit(&self) -> Option<u64> {
        self.parent_exchange_benefit
    }
    /// Estimated join output bytes matching `PlanSizer::size` for `LogicalPlan::Join`
    /// without allocating a temporary logical node.
    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Join fields alongside precomputed side estimates"
    )]
    pub(super) fn join_output_bytes(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        l_est: PlanSizeEstimate,
        r_est: PlanSizeEstimate,
        join_type: JoinType,
        on: &[(Expr, Expr)],
        filter: Option<&Expr>,
        schema: &Schema,
    ) -> u64 {
        let keys: Vec<_> = on
            .iter()
            .map(|(lk, rk)| (self.ndv(left, lk), self.ndv(right, rk)))
            .collect();
        let merged = goose_ir::stats::estimate_join_cardinality_with_ndvs(
            l_est.cardinality(),
            r_est.cardinality(),
            join_type,
            on.len(),
            &keys,
            filter,
        );
        let right_side = (schema.len() > left.schema_ref().len()).then_some(r_est);
        join_size(merged.est_rows, merged.base_rows, schema, l_est, right_side).est_bytes
    }
    /// Estimated exchange bytes an aggregate incurs if its input is not already
    /// co-located with its grouping keys, accounting for 2-phase partial shrinkage.
    pub(super) fn partial_agg_exchange_bytes(
        &mut self,
        input: &LogicalPlan,
        group_exprs: &[Expr],
        aggr_exprs: &[Expr],
        workers: usize,
    ) -> u64 {
        let source = self.size(input);
        let schema = input.schema();
        let mut state_width = 0usize;
        for key in group_exprs {
            state_width += key.data_type(&schema).map_or(0, |t| t.nominal_byte_width());
        }
        let mut partial = true;
        for (i, a) in aggr_exprs.iter().enumerate() {
            let Ok(spec) = AggSpec::from_expr(a, &schema) else {
                partial = false;
                break;
            };
            if spec.distinct || spec.func.is_holistic() {
                partial = false;
                break;
            }
            state_width += spec
                .partial_fields(i)
                .iter()
                .map(|f| f.data_type.nominal_byte_width())
                .sum::<usize>();
        }
        if !partial {
            return source.est_bytes;
        }
        let ndvs: Vec<_> = group_exprs.iter().map(|k| self.ndv(input, k)).collect();
        let grouped_rows = goose_ir::stats::estimate_group_count(source.est_rows, &ndvs);
        let input_state = (source.est_rows * state_width as f64).ceil() as u64;
        let grouped_state = (grouped_rows * state_width as f64).ceil() as u64;
        source
            .est_bytes
            .min(input_state.min(grouped_state.saturating_mul(workers.max(1) as u64)))
    }
    pub fn record_cte(&mut self, id: u64, plan: &LogicalPlan) {
        let est = self.size(plan);
        self.ctes.insert(id, est);
        self.cte_plans.insert(id, plan.clone());
    }

    /// Derive executable equi-join keys and residual filter from a logical join condition,
    /// allowing infallible expressions and certified bounded integer offset equalities.
    pub(super) fn split_join_condition(
        &self,
        condition: Option<&Expr>,
        left: &LogicalPlan,
        right: &LogicalPlan,
    ) -> (Vec<(Expr, Expr)>, Option<Expr>) {
        let ls = left.schema_ref();
        let rs = right.schema_ref();
        let merged = ls.merge(&rs);
        goose_ir::split_join_condition_with(condition, &ls, &rs, |c| {
            goose_function::expr_is_infallible(c, Some(&merged))
                || self.is_bounded_int_equality(c, left, &ls, right, &rs)
        })
    }

    fn is_bounded_int_equality(
        &self,
        expr: &Expr,
        left: &LogicalPlan,
        ls: &Schema,
        right: &LogicalPlan,
        rs: &Schema,
    ) -> bool {
        let Expr::BinaryExpr {
            left: a,
            op: BinaryOp::Eq,
            right: b,
            ..
        } = expr
        else {
            return false;
        };
        if a.get_type() != b.get_type() || !a.get_type().is_integer() {
            return false;
        }
        let left_index = goose_ir::properties::SchemaSlotIndex::new(ls);
        let right_index = goose_ir::properties::SchemaSlotIndex::new(rs);
        let side_of = |e: &Expr| -> Option<bool> {
            let mut saw_l = false;
            let mut saw_r = false;
            let mut bad = false;
            e.any_expr(&mut |node| {
                if matches!(node, Expr::Column { .. }) {
                    match (
                        left_index.unique_slot(node).is_some(),
                        right_index.unique_slot(node).is_some(),
                    ) {
                        (true, false) => saw_l = true,
                        (false, true) => saw_r = true,
                        _ => bad = true,
                    }
                }
                bad
            });
            if bad || saw_l == saw_r {
                None
            } else {
                Some(saw_l)
            }
        };
        let Some((left_expr, right_expr)) = (match (side_of(a), side_of(b)) {
            (Some(true), Some(false)) => Some((a.as_ref(), b.as_ref())),
            (Some(false), Some(true)) => Some((b.as_ref(), a.as_ref())),
            _ => None,
        }) else {
            return false;
        };
        let lookup = IntBoundLookup::new(self.overlay(), &self.cte_plans);
        [(left_expr, left, ls), (right_expr, right, rs)]
            .into_iter()
            .all(|(e, plan, schema)| {
                matches!(e, Expr::Column { .. })
                    || matches!(
                        goose_ir::properties::expr_numeric_bound(e, schema, false, &|slot| {
                            lookup.column(plan, slot)
                        }),
                        Some(goose_ir::properties::NumericBound::Integer(..))
                    )
            })
    }

    pub fn record_cte_partitioning(
        &mut self,
        id: u64,
        schema: Schema,
        partitioning: Option<Partitioning>,
    ) {
        self.cte_partitionings.insert(id, (schema, partitioning));
    }
    pub fn cte_partitioning(&self, id: u64, consumer_schema: &Schema) -> Option<Partitioning> {
        let (producer_schema, part) = self.cte_partitionings.get(&id)?;
        let part = part.as_ref()?;
        match part {
            Partitioning::Hash(keys, n) => {
                if producer_schema == consumer_schema {
                    return Some(Partitioning::Hash(keys.clone(), *n));
                }
                let slots =
                    goose_ir::properties::cte_replay_slots(producer_schema, consumer_schema);
                let mut producer_to_consumer = vec![None; producer_schema.len()];
                for (consumer_idx, src) in slots.into_iter().enumerate() {
                    if let Some(producer_idx) = src {
                        producer_to_consumer[producer_idx] = Some(consumer_idx);
                    }
                }
                let remapped: Option<Vec<Expr>> = keys
                    .iter()
                    .map(|key| {
                        goose_ir::transform_expr_up_opt(key.clone(), &mut |e| {
                            if matches!(e, Expr::Column { .. }) {
                                let p_slot =
                                    goose_ir::properties::column_slot(&e, producer_schema)?;
                                let c_slot = producer_to_consumer.get(p_slot).copied().flatten()?;
                                Some(goose_ir::Transformed::yes(col_ref(
                                    consumer_schema.field(c_slot),
                                )))
                            } else {
                                Some(goose_ir::Transformed::no(e))
                            }
                        })
                        .map(|t| t.data)
                    })
                    .collect();
                remapped.map(|keys| Partitioning::Hash(keys, *n))
            }
            other => Some(other.clone()),
        }
    }
    fn overlay(&self) -> cardinality::CatalogStatsOverlay<'a> {
        cardinality::CatalogStatsOverlay::new(self.catalog, self.stats)
    }

    pub(super) fn ndv(&self, p: &LogicalPlan, e: &Expr) -> Option<u64> {
        rows::key_ndv_expr_with_ctes(p, e, &self.overlay(), &HashMap::new())
    }

    pub(super) fn preferred_key_domain(
        &self,
        p: &LogicalPlan,
        e: &Expr,
        dt: &DataType,
    ) -> Option<u64> {
        let overlay = self.overlay();
        let estimate =
            goose_ir::stats::cardinality::key_domain(p, e, &HashMap::new(), |table, col| {
                overlay.distinct_estimate(table, col).or_else(|| {
                    if *dt == DataType::Boolean {
                        return None;
                    }
                    let rows = overlay.table_stats(table)?.num_rows?.costing_value();
                    let fallback = (rows as f64).sqrt().floor() as u64;
                    (fallback > 0).then_some(goose_ir::stats::Estimate::Upper {
                        limit: fallback,
                        source: goose_ir::stats::Provenance::Unspecified,
                    })
                })
            })?;
        let mut domain = estimate.costing_value();
        if *dt == DataType::Boolean {
            domain = domain.min(3);
        }
        Some(domain)
    }

    pub(super) fn preferred_positions(
        &self,
        preferred: &[Expr],
        groups: &[Expr],
        input: &LogicalPlan,
        output: &Schema,
        workers: usize,
    ) -> Vec<usize> {
        if workers < 2 || preferred.is_empty() {
            return vec![];
        }
        let mut positions = Vec::new();
        let mut ndv = 1u64;
        for key in preferred {
            let index = match key {
                Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } => output.resolve_column(*id, qualifier.as_deref(), name),
                _ => groups.iter().position(|g| g == key),
            };
            let Some(i) = index.filter(|&i| i < groups.len()) else {
                return vec![];
            };
            if positions.contains(&i) {
                continue;
            }
            if groups[i].data_type(&input.schema()).ok().as_ref()
                != Some(&output.field(i).data_type)
            {
                return vec![];
            }
            let Some(domain) =
                self.preferred_key_domain(input, &groups[i], &output.field(i).data_type)
            else {
                return vec![];
            };
            positions.push(i);
            ndv = ndv.saturating_mul(domain);
        }
        if ndv < (workers as u64).saturating_mul(2) {
            Vec::new()
        } else {
            positions
        }
    }
    pub(super) fn scan_build_bytes(
        &self,
        plan: &PhysicalPlan,
        estimate: PlanSizeEstimate,
    ) -> Option<f64> {
        let PhysicalPlan::Scan { spec } = plan else {
            return None;
        };
        let rows =
            cardinality::split_equality_rows(&spec.filters, self.catalog.get(&spec.table_name))
                .unwrap_or(estimate.est_rows);
        let width = estimate.est_bytes as f64 / estimate.est_rows.max(1.0);
        Some(rows.min(spec.limit.map_or(f64::INFINITY, |limit| limit as f64)) * (width + 24.0))
    }

    pub(super) fn scan(&self, s: &TableScanSpec, filters: &[Expr]) -> PlanSizeEstimate {
        let source = self.catalog.get(&s.table_name);
        let projected = s.projected_schema();
        let cardinality = cardinality::scan(
            s,
            filters,
            self.catalog,
            self.stats,
            Some(goose_ir::stats::cardinality::DEFAULT_BASE_ROWS),
        )
        .expect("costing provides a default scan cardinality");
        let (base, rows) = (cardinality.base_rows, cardinality.est_rows);
        // A zero-column projection still carries row cardinality through COUNT(*).
        // Preserve its nominal per-row scan cost even when a footer reports no payload.
        if projected.is_empty() {
            return estimate(rows, base, rows);
        }
        if let Some(total) = source.and_then(|source| {
            let add_column = |bytes: u64, index| {
                Some(bytes.saturating_add(source.estimated_decoded_column_bytes(index)?))
            };
            match s.projection.as_deref() {
                Some(indices) => indices.iter().copied().try_fold(0, add_column),
                None => (0..s.schema.len()).try_fold(0, add_column),
            }
        }) {
            return estimate(rows, base, total as f64 * rows / base.max(1.0));
        }
        let nominal = projected.nominal_row_bytes() as f64;
        let file_bytes = source
            .and_then(|source| source.estimated_size_bytes())
            .unwrap_or(0) as f64;
        let raw = (file_bytes * nominal / s.schema.nominal_row_bytes() as f64).max(base * nominal);
        let mut size = estimate(rows, base, raw * rows / base.max(1.0));
        if projected.has_variable_width_fields() {
            size.broadcast_bytes = size
                .est_bytes
                .saturating_mul(4)
                .max((rows * cold_row_bytes(&projected) as f64).ceil() as u64);
        }
        size
    }

    /// CTE IDs are lexically scoped. A physical winner can depend on the
    /// materialized definition's partitioning even with identical reference IR.
    pub(super) fn in_cte_scope<T>(
        &mut self,
        defs: &[goose_ir::CteDef],
        plan: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let outer = std::mem::take(&mut self.search.groups);
        let previous: Vec<_> = defs
            .iter()
            .map(|d| {
                (
                    d.id,
                    self.ctes.remove(&d.id),
                    self.cte_plans.remove(&d.id),
                    self.cte_partitionings.remove(&d.id),
                )
            })
            .collect();
        let result = plan(self);
        self.search.groups = outer;
        for (id, estimate, cte_plan, partition) in previous.into_iter().rev() {
            self.ctes.remove(&id);
            self.cte_plans.remove(&id);
            self.cte_partitionings.remove(&id);
            if let Some(e) = estimate {
                self.ctes.insert(id, e);
            }
            if let Some(p) = cte_plan {
                self.cte_plans.insert(id, p);
            }
            if let Some(p) = partition {
                self.cte_partitionings.insert(id, p);
            }
        }
        result
    }

    pub(super) fn choose_cost(
        &mut self,
        property: &str,
        candidates: &[(Strategy, Option<Cost>)],
    ) -> Option<Strategy> {
        let best = candidates
            .iter()
            .filter_map(|&(s, c)| Some((s, c?)))
            .min_by_key(|&(_, c)| c)?
            .0;
        if let Some(trace) = &mut self.search.trace {
            let costs = candidates
                .iter()
                .map(|(s, c)| match c {
                    Some(c) => format!(
                        "{s:?}=(exchange={}B work={}B state={}B)",
                        c.exchange_bytes, c.work_bytes, c.state_bytes
                    ),
                    None => format!("{s:?}=ineligible"),
                })
                .collect::<Vec<_>>()
                .join(", ");
            trace.push(format!("{property}: {costs} -> {best:?}"));
        }
        Some(best)
    }

    pub(super) fn ordered_limit_strategy(
        &mut self,
        input: &LogicalPlan,
        schema: &Schema,
        keys: &[SortExpr],
        fetch: usize,
        config: &ExecutionConfig,
        ordered: bool,
    ) -> Strategy {
        let item = crate::operators::sort::heap_candidate_bytes(schema.len(), keys.len());
        let heap = fetch
            .saturating_add(fetch.min(config.batch_size))
            .saturating_mul(item);
        let bounded = config.memory_limit_bytes.filter(|&b| b != usize::MAX);
        // Choosing a full sort over a heap that fits a finite budget requires a hard
        // row and width bound. Cardinality estimates can be arbitrarily wrong.
        let full_admissible = fetch > config.batch_size
            && bounded.is_none_or(|budget| {
                if heap >= budget {
                    return true;
                }
                if schema.has_variable_width_fields()
                    || keys.iter().any(|k| !matches!(k.expr, Expr::Column { .. }))
                {
                    return false;
                }
                let width = schema.nominal_row_bytes().saturating_add(schema.len());
                let workspace = width
                    .saturating_mul(3)
                    .saturating_add(keys.len().saturating_add(1).saturating_mul(8));
                self.row_bound(input)
                    .is_some_and(|n| n.saturating_mul(workspace as u64) < budget as u64)
            });
        let sort = full_admissible.then(|| self.size(input).est_bytes);
        self.choose_cost(
            "ordered LIMIT (retained bytes)",
            &[
                (Strategy::OrderedLimit, ordered.then_some(Cost::state(0))),
                (Strategy::ColumnarSort, sort.map(Cost::state)),
                (Strategy::BoundedHeap, Some(Cost::state(heap as u64))),
            ],
        )
        .expect("bounded heap is always available")
    }

    /// Work through operators which preserve or reduce cardinality without trusting a
    /// selectivity estimate for admission to an in-memory sort.
    pub(super) fn row_bound(&self, mut plan: &LogicalPlan) -> Option<u64> {
        loop {
            match plan {
                LogicalPlan::TableScan(spec) => {
                    return self.catalog.get(&spec.table_name)?.row_count_upper_bound();
                }
                LogicalPlan::Values { rows, .. } => return Some(rows.len() as u64),
                LogicalPlan::Limit { fetch: Some(n), .. } => {
                    return Some(*n as u64);
                }
                LogicalPlan::Project { input, .. } | LogicalPlan::Filter { input, .. } => {
                    plan = input
                }
                _ => return None,
            }
        }
    }

    pub fn size(&mut self, p: &LogicalPlan) -> PlanSizeEstimate {
        match p {
            LogicalPlan::TableScan(s) => self.scan(s, &s.filters),
            LogicalPlan::Filter { input, predicate } => {
                let (node, mut filters) = rows::filter_chain(input, predicate);
                if let LogicalPlan::TableScan(s) = node {
                    filters.extend_from_slice(&s.filters);
                    return self.scan(s, &filters);
                }
                let c = self.size(node);
                let sel = rows::resolved_filter_selectivity(
                    node,
                    &filters,
                    &self.overlay(),
                    &HashMap::new(),
                )
                .map_or_else(
                    || goose_ir::stats::default_filter_selectivity(&filters),
                    |(sel, _)| sel,
                );
                scaled(c, c.est_rows * sel)
            }
            LogicalPlan::Project {
                input,
                schema,
                exprs,
            } => {
                let c = self.size(input);
                let mut size = reshape(c, c.est_rows, &input.schema(), schema);
                if schema.has_variable_width_fields() {
                    let width = exprs.iter().try_fold(0., |sum, expr| {
                        let (table, name) =
                            goose_ir::stats::cardinality::source_column(input, expr)?;
                        let source = self.catalog.get(table)?;
                        let i = source.schema().index_of(&name)?;
                        Some(
                            sum + source.estimated_decoded_column_bytes(i)? as f64
                                / source
                                    .estimated_row_count()
                                    .map(goose_ir::stats::Estimate::costing_value)?
                                    .max(1) as f64,
                        )
                    });
                    if let Some(width) = width {
                        size.est_bytes = (c.est_rows * width).ceil() as u64;
                        size.broadcast_bytes = size.est_bytes;
                    }
                }
                size
            }
            LogicalPlan::Window { input, schema, .. } => {
                let c = self.size(input);
                reshape(c, c.est_rows, &input.schema(), schema)
            }
            LogicalPlan::Sort { input, .. } => self.size(input),
            LogicalPlan::Limit { input, .. } => {
                let c = self.size(input);
                scaled(c, rows::unary_rows(p, c.est_rows, |e| self.ndv(input, e)))
            }
            LogicalPlan::WithCtes { ctes, body } => self.in_cte_scope(ctes, |sizes| {
                for def in ctes {
                    sizes.record_cte(def.id, &def.plan);
                }
                sizes.size(body)
            }),
            LogicalPlan::CteRef { id, schema } => {
                if let Some(c) = self.ctes.get(id) {
                    return *c;
                }
                let n = rows::DEFAULT_BASE_ROWS;
                estimate(n, n, n * schema.nominal_row_bytes() as f64)
            }
            LogicalPlan::Aggregate { input, .. } | LogicalPlan::Unnest { input, .. } => {
                let c = self.size(input);
                let output_rows = rows::unary_rows(p, c.est_rows, |e| self.ndv(input, e));
                reshape(c, output_rows, &input.schema_ref(), &p.schema_ref())
            }
            LogicalPlan::Union { inputs, .. } => {
                let children: Vec<_> = inputs.iter().map(|i| self.size(i)).collect();
                let bound = rows::set_bound(None, children.iter().map(|c| c.cardinality()));
                let union_rows = children.iter().map(|c| c.est_rows).sum();
                let combined = PlanSizeEstimate {
                    est_rows: union_rows,
                    base_rows: children.iter().map(|c| c.base_rows).sum(),
                    est_bytes: children
                        .iter()
                        .fold(0u64, |n, c| n.saturating_add(c.est_bytes)),
                    broadcast_bytes: children
                        .iter()
                        .fold(0u64, |n, c| n.saturating_add(c.broadcast_bytes)),
                };
                scaled(combined, bound.est_rows)
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                schema,
                ..
            } => {
                let l = self.size(left);
                let r = self.size(right);
                let merged = rows::join_rows_with_split(
                    p,
                    l.cardinality(),
                    r.cardinality(),
                    |plan, e| self.ndv(plan, e),
                    |cond, l_plan, r_plan| self.split_join_condition(cond, l_plan, r_plan),
                );
                let right = (kind.is_asof() || schema.len() > left.schema_ref().len()).then_some(r);
                join_size(merged.est_rows, merged.base_rows, schema, l, right)
            }
            LogicalPlan::Values { .. } => {
                let c = rows::literal_rows(p);
                estimate(
                    c.est_rows,
                    c.base_rows,
                    c.est_rows * p.schema_ref().nominal_row_bytes() as f64,
                )
            }
        }
    }
}

type IntBound = (i128, i128);
type IntBoundCache = std::cell::RefCell<HashMap<(usize, usize), Option<IntBound>>>;

struct IntBoundLookup<'a> {
    overlay: CatalogStatsOverlay<'a>,
    root_ctes: HashMap<u64, &'a LogicalPlan>,
    cache: IntBoundCache,
}

impl<'a> IntBoundLookup<'a> {
    fn new(overlay: CatalogStatsOverlay<'a>, cte_plans: &'a HashMap<u64, LogicalPlan>) -> Self {
        Self {
            overlay,
            root_ctes: cte_plans.iter().map(|(&id, p)| (id, p)).collect(),
            cache: std::cell::RefCell::new(HashMap::new()),
        }
    }

    fn column(
        &self,
        plan: &'a LogicalPlan,
        slot: usize,
    ) -> Option<goose_ir::properties::NumericBound> {
        self.column_inner(plan, slot, &self.root_ctes)
            .map(|(lo, hi)| goose_ir::properties::NumericBound::Integer(lo, hi))
    }

    fn expr_bound(
        &self,
        expr: &Expr,
        input: &'a LogicalPlan,
        ctes: &HashMap<u64, &'a LogicalPlan>,
    ) -> Option<(i128, i128)> {
        match goose_ir::properties::expr_numeric_bound(expr, &input.schema_ref(), false, &|slot| {
            self.column_inner(input, slot, ctes)
                .map(|(lo, hi)| goose_ir::properties::NumericBound::Integer(lo, hi))
        })? {
            goose_ir::properties::NumericBound::Integer(lo, hi) => Some((lo, hi)),
            goose_ir::properties::NumericBound::Decimal(..) => None,
        }
    }

    fn row_bound(&self, input: &LogicalPlan) -> Option<i128> {
        let rows = goose_ir::stats::cardinality::estimate_with_evidence(
            input,
            Some(&self.overlay),
            &HashMap::new(),
            |_| None,
        );
        let limit = rows.output.upper_bound()?;
        (0.0..(1_u64 << 53) as f64)
            .contains(&limit)
            .then_some(limit.ceil() as i128)
    }

    #[stacksafe::stacksafe]
    fn column_inner(
        &self,
        plan: &'a LogicalPlan,
        slot: usize,
        ctes: &HashMap<u64, &'a LogicalPlan>,
    ) -> Option<(i128, i128)> {
        let key = (std::ptr::from_ref(plan) as usize, slot);
        if let Some(&cached) = self.cache.borrow().get(&key) {
            return cached;
        }
        // Break potential CTE cycles before recursing.
        self.cache.borrow_mut().insert(key, None);
        let result = self.compute(plan, slot, ctes).filter(|(lo, hi)| lo <= hi);
        self.cache.borrow_mut().insert(key, result);
        result
    }

    fn compute(
        &self,
        plan: &'a LogicalPlan,
        slot: usize,
        ctes: &HashMap<u64, &'a LogicalPlan>,
    ) -> Option<(i128, i128)> {
        let intersect = |a: Option<(i128, i128)>, b: Option<(i128, i128)>| match (a, b) {
            (Some((a, b)), Some((c, d))) => Some((a.max(c), b.min(d))),
            (a, b) => a.or(b),
        };
        let peel_alias = |mut e: &'a Expr| {
            while let Expr::Alias { expr, .. } = e {
                e = expr;
            }
            e
        };
        match plan {
            LogicalPlan::Values { rows, schema } => {
                let ty = &schema.fields.get(slot)?.data_type;
                let mut range: Option<(i128, i128)> = None;
                for row in rows {
                    let value = row.get(slot)?;
                    if value.is_null() {
                        continue;
                    }
                    if value.data_type() != *ty {
                        return None;
                    }
                    let n = value.as_integer()?;
                    range = Some(range.map_or((n, n), |(lo, hi)| (lo.min(n), hi.max(n))));
                }
                range
            }
            LogicalPlan::TableScan(spec) => {
                let i = match &spec.projection {
                    Some(indices) => *indices.get(slot)?,
                    None => slot,
                };
                let field = spec.schema.fields.get(i)?;
                if spec
                    .schema
                    .fields
                    .iter()
                    .enumerate()
                    .any(|(j, f)| i != j && f.name == field.name)
                {
                    return None;
                }
                self.overlay.integer_bounds(&spec.table_name, &field.name)
            }
            LogicalPlan::Filter { input, predicate } => {
                let input_schema = input.schema_ref();
                let mut restriction: Option<(i128, i128)> = None;
                let mut stack = vec![predicate];
                while let Some(e) = stack.pop() {
                    match peel_alias(e) {
                        Expr::BinaryExpr {
                            left,
                            op: BinaryOp::And,
                            right,
                            ..
                        } => {
                            stack.push(right);
                            stack.push(left);
                        }
                        term => {
                            if let Some((col_slot, domain)) =
                                goose_ir::domain::ProvenDomain::from_predicate(term, &input_schema)
                                && col_slot == slot
                                && let Some(goose_ir::properties::NumericBound::Integer(lo, hi)) =
                                    domain.to_numeric_bound()
                            {
                                restriction = intersect(restriction, Some((lo, hi)));
                            }
                        }
                    }
                }
                intersect(self.column_inner(input, slot, ctes), restriction)
            }
            LogicalPlan::Project { input, exprs, .. } => {
                let expr = peel_alias(exprs.get(slot)?);
                let input_schema = input.schema_ref();
                if matches!(expr, Expr::Column { .. })
                    && let Some(i) =
                        goose_ir::properties::SchemaSlotIndex::new(&input_schema).unique_slot(expr)
                {
                    self.column_inner(input, i, ctes)
                } else {
                    self.expr_bound(expr, input, ctes)
                }
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                ..
            } if default_groups.is_empty() && grouping_sets.is_empty() => {
                if let Some(expr) = group_exprs.get(slot) {
                    return self.expr_bound(expr, input, ctes);
                }
                let Expr::Aggregate { func, args, .. } =
                    peel_alias(aggr_exprs.get(slot - group_exprs.len())?)
                else {
                    return None;
                };
                match (func, args.as_slice()) {
                    (goose_ir::AggFunc::Min | goose_ir::AggFunc::Max, [arg]) => {
                        self.expr_bound(arg, input, ctes)
                    }
                    (goose_ir::AggFunc::Count, _) => Some((0, self.row_bound(input)?)),
                    _ => None,
                }
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                ..
            } => {
                let inputs = input.schema_ref().len();
                if slot < inputs {
                    return self.column_inner(input, slot, ctes);
                }
                let func = window_exprs.get(slot - inputs)?.func;
                if func.is_rank() {
                    let limit = partition_limit.filter(|_| {
                        goose_ir::WindowExpr::prefix_function(window_exprs) == Some(func)
                    });
                    let upper = limit.map(|n| n as i128).or_else(|| self.row_bound(input))?;
                    Some((1, upper))
                } else if func == goose_ir::WindowFunc::Count {
                    Some((0, self.row_bound(input)?))
                } else {
                    None
                }
            }
            LogicalPlan::Sort { input, .. } | LogicalPlan::Limit { input, .. } => {
                self.column_inner(input, slot, ctes)
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                ..
            } => {
                let join_type = kind.non_asof_join_type()?;
                let (input, src_slot) = if join_type == JoinType::RightSemi {
                    (right.as_ref(), slot)
                } else {
                    let width = left.schema_ref().len();
                    if slot < width {
                        (left.as_ref(), slot)
                    } else if matches!(
                        join_type,
                        JoinType::LeftSemi
                            | JoinType::LeftAnti
                            | JoinType::LeftMark
                            | JoinType::LeftMarkIn
                    ) {
                        return None;
                    } else {
                        (right.as_ref(), slot - width)
                    }
                };
                let mut bound = self.column_inner(input, src_slot, ctes);
                if join_type == JoinType::LeftSemi
                    && let Some(expr) = condition
                {
                    let (ls, rs) = (left.schema_ref(), right.schema_ref());
                    for term in goose_ir::split_conjunction(expr.clone()) {
                        if let Expr::BinaryExpr {
                            left: l,
                            op: BinaryOp::IsNotDistinctFrom,
                            right: r,
                            ..
                        } = &term
                            && let Some((l_idx, r_idx)) =
                                goose_ir::properties::equal_slots(l, r, &ls, &rs)
                                    .or_else(|| goose_ir::properties::equal_slots(r, l, &ls, &rs))
                            && l_idx == src_slot
                        {
                            bound = intersect(bound, self.column_inner(right, r_idx, ctes));
                        }
                    }
                }
                bound
            }
            LogicalPlan::Union { inputs, .. } => {
                let mut inputs = inputs.iter();
                let first = self.column_inner(inputs.next()?, slot, ctes)?;
                inputs.try_fold(first, |(lo, hi), branch| {
                    let (a, b) = self.column_inner(branch, slot, ctes)?;
                    Some((lo.min(a), hi.max(b)))
                })
            }
            LogicalPlan::WithCtes { ctes: defs, body } => {
                let mut local = ctes.clone();
                for def in defs {
                    if local.insert(def.id, &def.plan).is_some() {
                        return None;
                    }
                }
                self.column_inner(body, slot, &local)
            }
            LogicalPlan::CteRef { id, schema } => {
                let def = *ctes.get(id)?;
                let producer_schema = def.schema_ref();
                let replay = goose_ir::properties::cte_replay_slots(&producer_schema, schema);
                let src_slot = (*replay.get(slot)?)?;
                self.column_inner(def, src_slot, ctes)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::ColumnStatistics;
    use goose_ir::TableStatistics;

    use super::*;

    struct Bounds;

    impl goose_ir::StatisticsProvider for Bounds {
        fn table_stats(&self, _: &str) -> Option<TableStatistics> {
            Some(TableStatistics {
                num_rows: Some(goose_ir::stats::Estimate::Exact {
                    value: 1000,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
                total_byte_size: None,
            })
        }

        fn column_stats(&self, _: &str, column: &str) -> Option<ColumnStatistics> {
            (column == "key").then_some(ColumnStatistics {
                min_value: Some(ScalarValue::Int64(0)),
                max_value: Some(ScalarValue::Int64(99)),
                null_count: Some(100),
                nan_count: None,
                distinct_count: Some(goose_ir::stats::Estimate::Exact {
                    value: 100,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
            })
        }
    }

    #[test]
    fn movement_and_optimizer_agree_on_offset_and_zero_fetch() {
        let key = Schema::new(vec![Field::new("key", DataType::Int64, false)]);
        let input = LogicalPlan::TableScan(TableScanSpec::new("fixture", key));
        let catalog = HashMap::new();
        let mut sizes = PlanSizer::new_with_stats(&catalog, Some(&Bounds));
        for (skip, fetch, expected) in [(990, Some(20), 10.), (1001, None, 0.), (0, Some(0), 0.)] {
            let plan = LogicalPlan::Limit {
                input: Box::new(input.clone()),
                skip,
                fetch,
            };
            let size = sizes.size(&plan);
            assert_eq!(size.est_rows, expected);
            assert_eq!(
                size.cardinality(),
                rows::estimate_cardinality(&plan, Some(&Bounds))
            );
            assert_eq!(size.est_bytes, expected as u64 * 8);
            let physical = PhysicalPlan::Limit {
                input: Box::new(PhysicalPlan::CteRef {
                    id: 1,
                    schema: input.schema(),
                    partitioning: None,
                }),
                skip,
                fetch,
            };
            assert_eq!(
                cardinality::filter_rows(&physical, &catalog, &HashMap::from([(1, 1000.0)])),
                Some(expected)
            );
        }
    }

    #[test]
    fn sizing_a_shadowed_cte_restores_the_enclosing_estimate() {
        let schema = Schema::new(Vec::new());
        let relation = |one| {
            if one {
                LogicalPlan::one_row()
            } else {
                LogicalPlan::empty(schema.clone())
            }
        };
        let reference = LogicalPlan::CteRef {
            id: 1,
            schema: schema.clone(),
        };
        let catalog = HashMap::new();
        let mut sizes = PlanSizer::new(&catalog);
        sizes.record_cte(1, &relation(true));
        let inner = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                materialized: false,
                id: 1,
                plan: relation(false),
            }],
            body: Box::new(reference.clone()),
        };
        assert_eq!(sizes.size(&inner).est_rows, 0.0);
        assert_eq!(sizes.size(&reference).est_rows, 1.0);
    }

    #[test]
    fn optional_fanout_prices_the_partial_group_domain() {
        let key = Field::new("key", DataType::Int64, false);
        let schema = Schema::new(vec![key.clone()]);
        let input = LogicalPlan::TableScan(TableScanSpec::new("fixture", schema.clone()));
        let grouped = LogicalPlan::Aggregate {
            input: Box::new(input.clone()),
            group_exprs: vec![goose_ir::col_ref(&key)],
            grouping_sets: Vec::new(),
            aggr_exprs: Vec::new(),
            default_groups: Vec::new(),
            schema,
        };
        let catalog = HashMap::new();
        let movement =
            |plan| FanoutEstimate::new(plan, &catalog, Some(&Bounds), &ExecutionConfig::default());
        assert_eq!(movement(&input).transfer_cost(4, 2, 8), 0);
        assert_eq!(movement(&grouped).transfer_cost(1, 2, 2), 0);
        // At most 100 groups per worker, each carrying its 8-byte key.
        assert_eq!(
            movement(&grouped).transfer_cost(4, 2, 8),
            100 * 8 * 3 + 100 * 8 * 3 / 4
        );
        let sorted = LogicalPlan::Sort {
            input: Box::new(input.clone()),
            exprs: vec![],
        };
        assert_eq!(
            movement(&sorted).transfer_cost(4, 2, 8),
            movement(&sorted).transfer_cost(4, 2, 2)
        );
    }

    #[test]
    fn distributed_hash_scatter_prices_the_hashes_of_locally_owned_rows() {
        let volume = |broadcast| FanoutEstimate {
            exchanges: vec![ExchangeVolume::Join {
                repartition: 1600,
                hash_rows: 100,
                broadcast,
            }],
        };
        let hash = volume(None);
        assert_eq!(hash.transfer_cost(1, 2, 2), 0);
        assert_eq!(hash.transfer_cost(2, 2, 4), 800 + (800 + 1200) / 2);
        assert_eq!(hash.transfer_cost(4, 2, 8), 1200 + (1200 + 1200) / 4);
        assert_eq!(volume(Some(100)).transfer_cost(4, 2, 8), 300 + 300 / 4);
    }

    #[test]
    fn projected_alias_uses_the_width_of_its_source_column() {
        let schema = Schema::new(vec![
            Field::new("narrow", DataType::Utf8, false),
            Field::new("wide", DataType::Utf8, false),
        ]);
        let batch = goose_vector::RowVector::new(
            Arc::new(schema.clone()),
            [3, 1000]
                .map(|width| {
                    goose_vector::Vector::from_scalars(
                        &DataType::Utf8,
                        &[ScalarValue::Utf8("x".repeat(width))],
                    )
                    .unwrap()
                })
                .into(),
        )
        .unwrap();
        let table = goose_vector::MemoryTableSource::new("t", schema.clone(), vec![batch]);
        let bytes = table.estimated_decoded_column_bytes(0).unwrap();
        assert!(bytes < table.estimated_decoded_column_bytes(1).unwrap());
        let catalog = HashMap::from([("t".into(), Arc::new(table) as Arc<dyn TableSource>)]);
        let mut sizer = PlanSizer::new(&catalog);
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", schema))),
            exprs: vec![col("narrow").alias("result")],
            schema: Schema::new(vec![Field::new("result", DataType::Utf8, false)]),
        };
        assert_eq!(sizer.size(&plan).broadcast_bytes, bytes);
    }

    #[test]
    fn scan_sizes_ignore_implied_bounds_in_an_and_expression() {
        let key = Field::new("key", DataType::Int64, true);
        let field = goose_ir::col_ref(&key);
        let mut scan = TableScanSpec::new("fixture", Schema::new(vec![key]));
        scan.filters.push(Expr::InList {
            expr: Box::new(field.clone()),
            list: vec![goose_ir::lit(10_i64), goose_ir::lit(20_i64)],
            negated: false,
        });
        let scan = LogicalPlan::TableScan(scan);
        let redundant = LogicalPlan::Filter {
            input: Box::new(scan.clone()),
            predicate: field
                .clone()
                .gte(goose_ir::lit(10_i64))
                .and(field.lte(goose_ir::lit(20_i64))),
        };
        let catalog = HashMap::new();
        let mut sizer = PlanSizer::new_with_stats(&catalog, Some(&Bounds));
        // Size the wrapper first to exercise the combined scan and filter terms.
        assert_eq!(sizer.size(&redundant).est_rows, sizer.size(&scan).est_rows);
    }

    #[test]
    fn scan_sizes_use_the_intersection_of_pushdown_and_outer_bounds() {
        let key = Field::new("key", DataType::Int64, true);
        let field = goose_ir::col_ref(&key);
        let mut scan = TableScanSpec::new("fixture", Schema::new(vec![key]));
        scan.filters.push(field.clone().gte(goose_ir::lit(20_i64)));
        let catalog = HashMap::new();
        let mut sizer = PlanSizer::new_with_stats(&catalog, Some(&Bounds));
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(scan)),
            predicate: field.clone().lt(goose_ir::lit(30_i64)),
        };
        let sized = sizer.size(&plan);
        // 900 non-null rows * 0.1 of the key domain; 0.1 is inexact, so the product
        // rounds to 90.00000000000001.
        assert_eq!(sized.est_rows, 90.00000000000001);
        let empty = sizer.size(&LogicalPlan::Filter {
            input: Box::new(plan),
            predicate: field.gt(goose_ir::lit(100_i64)),
        });
        assert_eq!(empty.est_rows, 0.0);
        assert_eq!(empty.est_bytes, 0);
    }

    #[test]
    fn non_scan_filter_sizes_use_resolved_column_statistics() {
        let key = Field::new("key", DataType::Int64, true);
        let projected = Field::new("k", DataType::Int64, true);
        let scan = LogicalPlan::TableScan(TableScanSpec::new(
            "fixture",
            Schema::new(vec![key.clone()]),
        ));
        let proj = LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![goose_ir::col_ref(&key).alias("k")],
            schema: Schema::new(vec![projected.clone()]),
        };
        let filtered = LogicalPlan::Filter {
            input: Box::new(proj),
            predicate: goose_ir::col_ref(&projected)
                .gte(goose_ir::lit(20_i64))
                .and(goose_ir::col_ref(&projected).lt(goose_ir::lit(30_i64))),
        };
        let catalog = HashMap::new();
        let mut sizer = PlanSizer::new_with_stats(&catalog, Some(&Bounds));
        // Bounds reports 1000 rows, 100 nulls (900 non-null) uniformly over [0, 99]:
        // [20, 30) covers 10 of 100 discrete keys -> 90 surviving rows.
        assert_eq!(sizer.size(&filtered).est_rows, 90.00000000000001);
        // Without column statistics, same-column range bounds keep the single tightest
        // selectivity (0.33) rather than multiplying the two half-bounds.
        let mut no_stats = PlanSizer::new(&catalog);
        assert_eq!(
            no_stats.size(&filtered).est_rows,
            rows::DEFAULT_BASE_ROWS * 0.33
        );
    }

    #[test]
    fn tight_memory_and_wide_cluster_reject_amplifying_broadcast_and_surface_cost_in_explain() {
        const MIB: u64 = 1024 * 1024;
        struct DistStub {
            name: &'static str,
            schema: Schema,
            rows: u64,
            bytes: u64,
        }
        impl TableSource for DistStub {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn name(&self) -> &str {
                self.name
            }
            fn schema(&self) -> &Schema {
                &self.schema
            }
            fn supports_distributed_scan(&self) -> bool {
                true
            }
            fn estimated_size_bytes(&self) -> Option<u64> {
                Some(self.bytes)
            }
            fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
                Some(goose_ir::stats::Estimate::Exact {
                    value: self.rows,
                    source: goose_ir::stats::Provenance::Catalog,
                })
            }
            fn plan_morsels(
                &self,
                _projection: Option<&[usize]>,
                _filters: &[Expr],
                _morsel_size: usize,
            ) -> exn::Result<
                (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
                goose_vector::IoError,
            > {
                Ok((Vec::new(), goose_vector::ScanPlanStats::default()))
            }
            fn read_morsel(
                &self,
                _morsel: &goose_vector::IoMorsel,
                _batch_size: usize,
            ) -> exn::Result<Vec<goose_vector::RowVector>, goose_vector::IoError> {
                Ok(Vec::new())
            }
        }

        let fact_schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(goose_ir::ColumnId(1)),
            Field::new("v", DataType::Int64, false).with_id(goose_ir::ColumnId(2)),
        ]);
        let dim_schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(goose_ir::ColumnId(3)),
            Field::new("v", DataType::Int64, false).with_id(goose_ir::ColumnId(4)),
        ]);
        let fact_scan = LogicalPlan::TableScan(TableScanSpec::new("fact", fact_schema.clone()));
        let dim_scan = LogicalPlan::TableScan(TableScanSpec::new("dim", dim_schema.clone()));
        let out_schema = fact_schema.merge(&dim_schema);
        let join = LogicalPlan::Join {
            left: Box::new(fact_scan),
            right: Box::new(dim_scan),
            kind: JoinType::Inner.into(),
            condition: Some(col_ref(fact_schema.field(0)).eq(col_ref(dim_schema.field(0)))),
            schema: out_schema,
        };
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "fact".into(),
            Arc::new(DistStub {
                name: "fact",
                schema: fact_schema,
                rows: 10_000_000,
                bytes: 300 * MIB,
            }),
        );
        catalog.insert(
            "dim".into(),
            Arc::new(DistStub {
                name: "dim",
                schema: dim_schema,
                rows: 500_000,
                bytes: 16 * MIB,
            }),
        );

        // 16 MiB dim joining 300 MiB fact:
        // - Unbounded 4 workers: broadcasts and surfaces non-zero N-copy work/state in EXPLAIN.
        // - Unbounded 16 workers: N-copy amplification makes Repartition cheaper than Broadcast.
        // - Unbounded 64 workers: dynamic threshold (~11.3 MiB) rejects 16 MiB broadcast.
        // - Tight 64 MiB memory pool on 4 workers: dynamic threshold (8 MiB) rejects 16 MiB
        //   broadcast even at 4 workers.
        let mk_cfg = |workers, memory_limit_bytes| ExecutionConfig {
            execution_mode: crate::ExecutionMode::DistributedInProcess {
                num_workers: workers,
            },
            broadcast_threshold_bytes: 32 * MIB,
            memory_limit_bytes,
            ..ExecutionConfig::default()
        };

        let cfg_4w = mk_cfg(4, None);
        let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
            .plan_for_workers(&join, 4)
            .unwrap();
        assert!(
            plan_4w.display_tree().contains("Broadcast"),
            "4w unbounded should broadcast 16 MiB dim:\n{}",
            plan_4w.display_tree()
        );
        let explain_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
            .explain_for_workers(&join, 4)
            .unwrap();
        assert!(
            explain_4w.contains("BroadcastRight=(exchange=")
                && explain_4w.contains("work=")
                && !explain_4w.contains("work=0B state=0B"),
            "EXPLAIN must surface non-zero broadcast build work/state:\n{explain_4w}"
        );

        for workers in [16usize, 64usize] {
            let cfg_w = mk_cfg(workers, None);
            let plan = PhysicalPlanner::new(&cfg_w, &catalog)
                .plan_for_workers(&join, workers)
                .unwrap();
            assert!(
                !plan.display_tree().contains("Broadcast"),
                "{workers}w must switch 16 MiB dim to hash repartition:\n{}",
                plan.display_tree()
            );
        }

        let tight = mk_cfg(4, Some((64 * MIB) as usize));
        let plan_tight = PhysicalPlanner::new(&tight, &catalog)
            .plan_for_workers(&join, 4)
            .unwrap();
        assert!(
            !plan_tight.display_tree().contains("Broadcast"),
            "tight 64 MiB memory pool on 4w must reject 16 MiB broadcast:\n{}",
            plan_tight.display_tree()
        );
    }
}
