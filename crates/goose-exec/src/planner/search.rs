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

//! Bounded top-down `PlanMemo`-backed physical search engine (`PHY-6b`).
//!
//! Uses compact `Copy` keys `(PlanId, ScopeId, ReqPropsId, CteEnvId)` with
//! branch-and-bound pruning, single-point zero-stacking enforcer synthesis,
//! top-down `OrderReq` propagation, `Union` branch distribution coordination,
//! and structured [`PhysicalPlannerTrace`] output.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col_ref;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::direct_slot;

use super::PhysicalCteDef;
use super::PhysicalPlan;
use super::PhysicalPlanner;
use super::prop_model::CteDeliveredMap;
use super::prop_model::DeliveredDist;
use super::prop_model::DeliveredProps;
use super::prop_model::DistributionReq;
use super::prop_model::EnforceAction;
use super::prop_model::OrderKeyProp;
use super::prop_model::OrderReq;
use super::prop_model::PhysicalCost;
use super::prop_model::PropKey;
use super::prop_model::RequiredProps;
use super::prop_model::apply_enforcer;
use super::prop_model::derive_delivered;
use super::prop_model::derive_delivered_from_children;
use super::prop_model::hash_types_compatible;
use super::prop_model::order_satisfies;
use super::prop_model::plan_enforcer;
use super::size;
use super::trace::CandidateStatus;
use super::trace::PhysicalCandidateTrace;
use super::trace::PhysicalPlannerTrace;
use super::trace::format_logical_facts;
use crate::error::ExecError;

/// Hard per-query physical search state budget. Once reached, uncached subtrees
/// fall back to single-path greedy planning so compilation time stays linear in
/// the worst case.
pub const MAX_SEARCH_STATES: usize = 4096;

/// Interned identifier for a [`RequiredProps`] vector.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ReqPropsId(pub u32);

impl ReqPropsId {
    pub const ANY: Self = Self(0);
}

/// Interned identifier for an active CTE delivery environment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CteEnvId(pub u32);

impl CteEnvId {
    pub const EMPTY: Self = Self(0);
}

/// One CTE binding recorded in a [`CteEnvId`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CteBinding {
    pub schema: Arc<Schema>,
    pub delivered: DeliveredProps,
    pub inlined: bool,
}

/// Compact 16-byte `Copy` memoization key for physical search states.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PhysSearchKey {
    pub plan: PlanId,
    pub scope: ScopeId,
    pub req: ReqPropsId,
    pub cte_env: CteEnvId,
}

/// Cached optimal physical plan for one [`PhysSearchKey`].
#[derive(Clone, Debug)]
pub struct PhysWinner {
    pub plan: Arc<PhysicalPlan>,
    pub delivered: DeliveredProps,
    pub cost: PhysicalCost,
}

#[derive(Debug)]
struct ReqPropsInterner {
    reqs: Vec<RequiredProps>,
    index: HashMap<RequiredProps, ReqPropsId>,
}

impl ReqPropsInterner {
    fn new(workers: usize) -> Self {
        let any = RequiredProps::any(workers);
        let mut index = HashMap::new();
        index.insert(any.clone(), ReqPropsId::ANY);
        Self {
            reqs: vec![any],
            index,
        }
    }

    fn intern(&mut self, req: RequiredProps) -> ReqPropsId {
        if let Some(&id) = self.index.get(&req) {
            return id;
        }
        let id = ReqPropsId(self.reqs.len() as u32);
        self.index.insert(req.clone(), id);
        self.reqs.push(req);
        id
    }
}

#[derive(Debug)]
struct CteEnvInterner {
    envs: Vec<Vec<(u64, CteBinding)>>,
    index: HashMap<Vec<(u64, CteBinding)>, CteEnvId>,
}

impl Default for CteEnvInterner {
    fn default() -> Self {
        let mut index = HashMap::new();
        index.insert(Vec::new(), CteEnvId::EMPTY);
        Self {
            envs: vec![Vec::new()],
            index,
        }
    }
}

impl CteEnvInterner {
    fn intern(&mut self, entries: Vec<(u64, CteBinding)>) -> CteEnvId {
        if entries.is_empty() {
            return CteEnvId::EMPTY;
        }
        if let Some(&id) = self.index.get(&entries) {
            return id;
        }
        let id = CteEnvId(self.envs.len() as u32);
        self.index.insert(entries.clone(), id);
        self.envs.push(entries);
        id
    }

    fn extend(&mut self, base: CteEnvId, cte_id: u64, binding: CteBinding) -> CteEnvId {
        let mut entries = self.envs[base.0 as usize].clone();
        match entries.binary_search_by_key(&cte_id, |(id, _)| *id) {
            Ok(pos) => entries[pos].1 = binding,
            Err(pos) => entries.insert(pos, (cte_id, binding)),
        }
        self.intern(entries)
    }

    /// Project a CTE environment down to only the CTE IDs referenced in a subtree so
    /// unrelated subtrees reuse identical memo entries across CTE candidates.
    fn project(&mut self, base: CteEnvId, free_ctes: &[u64]) -> CteEnvId {
        if base == CteEnvId::EMPTY || free_ctes.is_empty() {
            return CteEnvId::EMPTY;
        }
        let entries = &self.envs[base.0 as usize];
        let projected: Vec<(u64, CteBinding)> = entries
            .iter()
            .filter(|(id, _)| free_ctes.binary_search(id).is_ok())
            .cloned()
            .collect();
        self.intern(projected)
    }

    fn is_broadcast(&self, env: CteEnvId, cte_id: u64) -> bool {
        self.envs[env.0 as usize]
            .iter()
            .any(|(id, b)| *id == cte_id && matches!(b.delivered.dist, DeliveredDist::Broadcast))
    }

    fn to_delivered_map(&self, env: CteEnvId) -> CteDeliveredMap {
        let entries = &self.envs[env.0 as usize];
        let mut map = CteDeliveredMap::with_capacity(entries.len());
        for (id, binding) in entries {
            map.insert(*id, ((*binding.schema).clone(), binding.delivered.clone()));
        }
        map
    }
}

/// Top-down memoized physical planner backed by [`goose_ir::memo::PlanMemo`].
pub struct PhysicalSearchEngine<'a, 'b> {
    planner: &'a PhysicalPlanner<'a>,
    memo: &'b mut PlanMemo,
    sizes: &'b mut size::PlanSizer<'a>,
    workers: usize,
    max_states: usize,
    states_visited: usize,
    cache_hits: usize,
    budget_fallbacks: usize,
    in_greedy_fallback: bool,
    req_interner: ReqPropsInterner,
    cte_envs: CteEnvInterner,
    winners: HashMap<PhysSearchKey, PhysWinner>,
    failed_bounds: HashMap<PhysSearchKey, PhysicalCost>,
    free_ctes_cache: HashMap<PlanId, Arc<[u64]>>,
    trace: Option<PhysicalPlannerTrace>,
}

/// Summary metrics collected during one [`PhysicalSearchEngine`] run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchStats {
    pub states_visited: usize,
    pub cache_hits: usize,
    pub budget_fallbacks: usize,
    pub cached_winners: usize,
}

impl<'a, 'b> PhysicalSearchEngine<'a, 'b> {
    pub fn new(
        planner: &'a PhysicalPlanner<'a>,
        memo: &'b mut PlanMemo,
        sizes: &'b mut size::PlanSizer<'a>,
        workers: usize,
        enable_trace: bool,
    ) -> Self {
        let workers = workers.max(1);
        Self {
            planner,
            memo,
            sizes,
            workers,
            max_states: MAX_SEARCH_STATES,
            states_visited: 0,
            cache_hits: 0,
            budget_fallbacks: 0,
            in_greedy_fallback: false,
            req_interner: ReqPropsInterner::new(workers),
            cte_envs: CteEnvInterner::default(),
            winners: HashMap::new(),
            failed_bounds: HashMap::new(),
            free_ctes_cache: HashMap::new(),
            trace: enable_trace.then(|| PhysicalPlannerTrace::new(workers)),
        }
    }

    pub fn with_max_states(mut self, max_states: usize) -> Self {
        self.max_states = max_states;
        self
    }

    pub fn stats(&self) -> SearchStats {
        SearchStats {
            states_visited: self.states_visited,
            cache_hits: self.cache_hits,
            budget_fallbacks: self.budget_fallbacks,
            cached_winners: self.winners.len(),
        }
    }

    pub fn into_trace(self) -> Option<PhysicalPlannerTrace> {
        self.trace
    }

    /// Optimize `logical` at the root under `req` and return the winning [`PhysWinner`].
    pub fn optimize_root(
        &mut self,
        logical: &LogicalPlan,
        req: &RequiredProps,
    ) -> exn::Result<PhysWinner, ExecError> {
        let winner = self
            .optimize(
                logical,
                ScopeId::EMPTY,
                req,
                CteEnvId::EMPTY,
                PhysicalCost::MAX,
            )?
            .ok_or_else(|| ExecError::internal("Physical search produced no valid candidate"))?;
        Ok(winner)
    }

    /// Optimize a subtree for one `(logical, scope, req, cte_env)` state under `upper_bound`.
    #[stacksafe::stacksafe]
    pub(super) fn optimize(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        req: &RequiredProps,
        cte_env: CteEnvId,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let plan_id = self.memo.intern(logical);
        let free_ctes = self.free_cte_ids(logical, plan_id);
        let effective_env = self.cte_envs.project(cte_env, &free_ctes);
        let req_id = self.req_interner.intern(req.clone());
        let key = PhysSearchKey {
            plan: plan_id,
            scope,
            req: req_id,
            cte_env: effective_env,
        };

        let schema = self.memo.schema_of(plan_id);
        let lprops = self.memo.properties(logical, scope);

        if let Some(cached) = self.winners.get(&key).cloned() {
            self.cache_hits += 1;
            if let Some(trace) = &mut self.trace {
                trace.enter_node(
                    logical_op_name(logical),
                    req.format_with_schema(&schema),
                    Some(plan_id.as_u32()),
                    Some(scope.as_u32()),
                    Some(effective_env.0),
                );
                trace.mark_cache_hit(cached.delivered.format_with_schema(&schema), cached.cost);
                trace.finish_node(
                    Some(cached.delivered.format_with_schema(&schema)),
                    Some(cached.cost),
                );
            }
            if cached.cost.exceeds(upper_bound) {
                return Ok(None);
            }
            return Ok(Some(cached));
        }

        if self
            .failed_bounds
            .get(&key)
            .is_some_and(|&failed| failed >= upper_bound)
        {
            return Ok(None);
        }

        if let Some(trace) = &mut self.trace {
            trace.enter_node(
                logical_op_name(logical),
                req.format_with_schema(&schema),
                Some(plan_id.as_u32()),
                Some(scope.as_u32()),
                Some(effective_env.0),
            );
            trace.set_logical_facts(format_logical_facts(&lprops, &schema));
        }

        if !self.in_greedy_fallback && self.states_visited >= self.max_states {
            self.budget_fallbacks += 1;
            self.in_greedy_fallback = true;
            let res = self.search_node(
                logical,
                &schema,
                scope,
                req,
                effective_env,
                &lprops,
                PhysicalCost::MAX,
            );
            self.in_greedy_fallback = false;
            let fallback = res?
                .ok_or_else(|| ExecError::internal("Greedy physical fallback produced no plan"))?;
            if let Some(trace) = &mut self.trace {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: "GreedyFallback".to_owned(),
                    delivered: Some(fallback.delivered.format_with_schema(&schema)),
                    enforcer: EnforceAction::None,
                    cost: Some(fallback.cost),
                    status: CandidateStatus::Winner,
                    note: Some(format!("search budget ({}) exhausted", self.max_states)),
                });
                trace.finish_node(
                    Some(fallback.delivered.format_with_schema(&schema)),
                    Some(fallback.cost),
                );
            }
            if fallback.cost.exceeds(upper_bound) {
                return Ok(None);
            }
            return Ok(Some(fallback));
        }
        if !self.in_greedy_fallback {
            self.states_visited += 1;
        }

        let best = self.search_node(
            logical,
            &schema,
            scope,
            req,
            effective_env,
            &lprops,
            upper_bound,
        )?;

        if let Some(winner) = best {
            if let Some(trace) = &mut self.trace {
                trace.finish_node(
                    Some(winner.delivered.format_with_schema(&schema)),
                    Some(winner.cost),
                );
            }
            self.winners.insert(key, winner.clone());
            Ok(Some(winner))
        } else {
            if let Some(trace) = &mut self.trace {
                trace.finish_node(None, None);
            }
            self.failed_bounds
                .entry(key)
                .and_modify(|prev| {
                    if upper_bound > *prev {
                        *prev = upper_bound;
                    }
                })
                .or_insert(upper_bound);
            Ok(None)
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Core physical search dispatch takes logical node, schema, scope, required properties, CTE env, logical facts, and B&B bound"
    )]
    #[stacksafe::stacksafe]
    fn search_node(
        &mut self,
        logical: &LogicalPlan,
        schema: &Schema,
        scope: ScopeId,
        req: &RequiredProps,
        cte_env: CteEnvId,
        lprops: &LogicalProperties,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        match logical {
            LogicalPlan::TableScan(spec) => {
                let raw = PhysicalPlan::Scan { spec: spec.clone() };
                let raw_del = DeliveredProps::any(self.workers);
                let self_cost = self.scan_cost(logical);
                self.finish_single_candidate(
                    "Scan",
                    raw,
                    raw_del,
                    self_cost,
                    logical,
                    schema,
                    req,
                    lprops,
                    upper_bound,
                )
            }
            LogicalPlan::Values {
                schema: val_schema,
                rows,
            } => {
                let raw = if rows.is_empty() {
                    PhysicalPlan::EmptyRelation {
                        produce_one_row: false,
                        schema: val_schema.clone(),
                    }
                } else if rows.len() == 1 && val_schema.is_empty() {
                    PhysicalPlan::EmptyRelation {
                        produce_one_row: true,
                        schema: val_schema.clone(),
                    }
                } else {
                    PhysicalPlan::Values {
                        schema: val_schema.clone(),
                        rows: rows.clone(),
                    }
                };
                let raw_del = DeliveredProps::any(self.workers);
                let self_cost = self.leaf_work_cost(logical);
                self.finish_single_candidate(
                    "Values",
                    raw,
                    raw_del,
                    self_cost,
                    logical,
                    schema,
                    req,
                    lprops,
                    upper_bound,
                )
            }
            LogicalPlan::CteRef { id, schema: r_sch } => {
                let cte_map = self.cte_envs.to_delivered_map(cte_env);
                let raw = PhysicalPlan::CteRef {
                    id: *id,
                    schema: r_sch.clone(),
                    partitioning: self.sizes.cte_partitioning(*id, r_sch),
                };
                let raw_del = derive_delivered(&raw, self.workers, &cte_map, Some(lprops));
                let self_cost = self.leaf_work_cost(logical);
                self.finish_single_candidate(
                    "CteRef",
                    raw,
                    raw_del,
                    self_cost,
                    logical,
                    schema,
                    req,
                    lprops,
                    upper_bound,
                )
            }
            LogicalPlan::Filter { input, predicate } => {
                let mut candidates: Vec<(String, PhysWinner, EnforceAction, Option<String>)> =
                    Vec::new();
                let mut bound = upper_bound;

                // Evaluate filter-before-exchange first so `elide_exact_scan_filters` sees bare
                // `PhysicalPlan::Scan` and ties never shuffle unfiltered rows.
                let any_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
                if let Some(child) = self.optimize(input, scope, &any_req, cte_env, bound)? {
                    let filtered = self
                        .planner
                        .elide_exact_scan_filters((*child.plan).clone(), predicate);
                    let del = derive_delivered_from_children(
                        &filtered,
                        &[child.delivered],
                        self.workers,
                        &self.cte_envs.to_delivered_map(cte_env),
                        Some(lprops),
                    );
                    let base_cost = child.cost.saturating_add(self.filter_cost(logical));
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        filtered, del, base_cost, logical, req, lprops, bound,
                    ) {
                        bound = winner.cost;
                        candidates.push(("Filter(Enforce)".to_owned(), winner, action, None));
                    }
                }

                // Native pushdown path: only keep when child delivers `req` without inserting a
                // root `Exchange` below `Filter` (shuffling unfiltered rows is strictly dominated).
                if !self.in_greedy_fallback
                    && !req.is_any()
                    && let Some(child) = self.optimize(input, scope, req, cte_env, bound)?
                    && !matches!(*child.plan, PhysicalPlan::Exchange { .. })
                {
                    let filtered = self
                        .planner
                        .elide_exact_scan_filters((*child.plan).clone(), predicate);
                    let del = derive_delivered_from_children(
                        &filtered,
                        &[child.delivered],
                        self.workers,
                        &self.cte_envs.to_delivered_map(cte_env),
                        Some(lprops),
                    );
                    let base_cost = child.cost.saturating_add(self.filter_cost(logical));
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        filtered, del, base_cost, logical, req, lprops, bound,
                    ) {
                        candidates.push(("Filter(PushReq)".to_owned(), winner, action, None));
                    }
                }

                Ok(self.pick_best_candidate(candidates, schema))
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema: proj_schema,
            } => {
                let in_schema = input.schema();
                let mapped_req = remap_req_through_project(req, exprs, &in_schema, proj_schema);
                let mut candidates: Vec<(String, PhysWinner, EnforceAction, Option<String>)> =
                    Vec::new();
                let mut bound = upper_bound;

                let any_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
                if let Some(child) = self.optimize(input, scope, &any_req, cte_env, bound)? {
                    let projected = PhysicalPlan::Project {
                        input: Box::new((*child.plan).clone()),
                        exprs: exprs.clone(),
                        schema: proj_schema.clone(),
                    };
                    let del = derive_delivered_from_children(
                        &projected,
                        &[child.delivered],
                        self.workers,
                        &self.cte_envs.to_delivered_map(cte_env),
                        Some(lprops),
                    );
                    let base_cost = child.cost.saturating_add(self.project_cost(logical));
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        projected, del, base_cost, logical, req, lprops, bound,
                    ) {
                        bound = winner.cost;
                        candidates.push(("Project(Enforce)".to_owned(), winner, action, None));
                    }
                }

                if !self.in_greedy_fallback
                    && mapped_req != any_req
                    && let Some(child) = self.optimize(input, scope, &mapped_req, cte_env, bound)?
                {
                    let projected = PhysicalPlan::Project {
                        input: Box::new((*child.plan).clone()),
                        exprs: exprs.clone(),
                        schema: proj_schema.clone(),
                    };
                    let del = derive_delivered_from_children(
                        &projected,
                        &[child.delivered],
                        self.workers,
                        &self.cte_envs.to_delivered_map(cte_env),
                        Some(lprops),
                    );
                    let base_cost = child.cost.saturating_add(self.project_cost(logical));
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        projected, del, base_cost, logical, req, lprops, bound,
                    ) {
                        candidates.push(("Project(PushReq)".to_owned(), winner, action, None));
                    }
                }

                Ok(self.pick_best_candidate(candidates, schema))
            }
            LogicalPlan::Sort { input, exprs } => self.search_sort(
                logical,
                input,
                exprs,
                schema,
                scope,
                req,
                cte_env,
                lprops,
                upper_bound,
            ),
            LogicalPlan::Limit { input, skip, fetch } => self.search_limit(
                logical,
                input,
                *skip,
                *fetch,
                schema,
                scope,
                req,
                cte_env,
                lprops,
                upper_bound,
            ),
            LogicalPlan::Union {
                inputs,
                schema: union_schema,
            } => self.search_union(
                logical,
                inputs,
                union_schema,
                scope,
                req,
                cte_env,
                lprops,
                upper_bound,
            ),
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                schema: win_schema,
            } => self.search_window(
                logical,
                input,
                window_exprs,
                *partition_limit,
                win_schema,
                scope,
                req,
                cte_env,
                lprops,
                upper_bound,
            ),
            LogicalPlan::WithCtes { ctes, body } => self.search_with_ctes(
                logical,
                ctes,
                body,
                schema,
                scope,
                req,
                cte_env,
                lprops,
                upper_bound,
            ),
            LogicalPlan::Unnest {
                outer_on,
                input,
                exprs,
                fields,
            } => {
                let input_schema = input.schema();
                let child_req = remap_req_through_unnest(req, &input_schema);
                let Some(child) = self.optimize(input, scope, &child_req, cte_env, upper_bound)?
                else {
                    return Ok(None);
                };
                goose_ir::plan::validate_unnest(
                    &child.plan.schema(),
                    exprs,
                    fields,
                    outer_on.as_ref(),
                )
                .map_err(ExecError::from)?;
                let raw = PhysicalPlan::Unnest {
                    outer_on: outer_on.clone(),
                    input: Box::new((*child.plan).clone()),
                    exprs: exprs.clone(),
                    fields: fields.clone(),
                };
                let raw_del = derive_delivered_from_children(
                    &raw,
                    &[child.delivered],
                    self.workers,
                    &self.cte_envs.to_delivered_map(cte_env),
                    Some(lprops),
                );
                let cost = child.cost.saturating_add(self.leaf_work_cost(logical));
                self.finish_single_candidate(
                    "Unnest",
                    raw,
                    raw_del,
                    cost,
                    logical,
                    schema,
                    req,
                    lprops,
                    upper_bound,
                )
            }
            // Join and Aggregate delegate to the existing operator planners in PHY-6b
            // (joint search and ColumnDemand land in PHY-6c), while still caching
            // winners by (PlanId, ScopeId, ReqPropsId, CteEnvId) and applying the
            // zero-stacking enforcer.
            LogicalPlan::Aggregate { .. } | LogicalPlan::Join { .. } => {
                let preferred = req_to_preferred_exprs(req, schema);
                let plan_workers = if req.local_only { 1 } else { self.workers };
                let raw = self.planner.plan_with_preference_via_engine(
                    logical,
                    plan_workers,
                    self,
                    scope,
                    cte_env,
                    &preferred,
                )?;
                let cte_map = self.cte_envs.to_delivered_map(cte_env);
                let raw_del = derive_delivered(&raw, self.workers, &cte_map, Some(lprops));
                let cost = self.estimate_plan_cost(&raw, logical);
                self.finish_single_candidate(
                    logical_op_name(logical),
                    raw,
                    raw_del,
                    cost,
                    logical,
                    schema,
                    req,
                    lprops,
                    upper_bound,
                )
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Sort search carries logical node, input, keys, schema, scope, required properties, CTE env, logical facts, and B&B bound"
    )]
    #[stacksafe::stacksafe]
    fn search_sort(
        &mut self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        exprs: &[SortExpr],
        schema: &Schema,
        scope: ScopeId,
        req: &RequiredProps,
        cte_env: CteEnvId,
        lprops: &LogicalProperties,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let sort_order: Vec<OrderKeyProp> = exprs
            .iter()
            .map(|e| OrderKeyProp::from_sort_expr(e, schema))
            .collect();
        let child_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
        let Some(child) = self.optimize(input, scope, &child_req, cte_env, upper_bound)? else {
            return Ok(None);
        };

        let single_ok = self.workers == 1 || matches!(child.delivered.dist, DeliveredDist::Single);
        let req_order = OrderReq::Prefix(sort_order.clone());
        let already_ordered_by_stream = !child.delivered.order.is_empty()
            && order_satisfies(&child.delivered.order, &req_order, schema, Some(lprops));
        let single_row_infallible = lprops.max_rows.is_some_and(|n| n <= 1)
            && exprs
                .iter()
                .all(|s| goose_function::expr_is_infallible(&s.expr, Some(schema)));

        let (raw, raw_del, base_cost, strategy, note) = if single_ok
            && (already_ordered_by_stream || single_row_infallible)
        {
            let note = if already_ordered_by_stream {
                "elided SortExec (child already satisfies OrderReq)"
            } else {
                "elided SortExec (max_rows <= 1 with infallible keys)"
            };
            (
                (*child.plan).clone(),
                child.delivered.clone(),
                child.cost,
                "Sort(Elided)",
                Some(note.to_owned()),
            )
        } else {
            // Enforce Single (if distributed) + SortExec.
            let mut plan = (*child.plan).clone();
            let mut cost = child.cost;
            if self.workers > 1 && !matches!(child.delivered.dist, DeliveredDist::Single) {
                let est = self.sizes.size(input);
                cost = cost.saturating_add(PhysicalCost::exchange(est.est_bytes));
                plan = super::properties::exchange(plan, Partitioning::Single);
            }
            let sort_est = self.sizes.size(input);
            cost =
                cost.saturating_add(PhysicalCost::new(0, sort_est.est_bytes, sort_est.est_bytes));
            plan = PhysicalPlan::Sort {
                input: Box::new(plan),
                exprs: exprs.to_vec(),
            };
            let del = DeliveredProps {
                workers: self.workers,
                dist: if self.workers > 1 {
                    DeliveredDist::Single
                } else {
                    child.delivered.dist.clone()
                },
                order: sort_order,
                local_only: child.delivered.local_only,
            };
            (plan, del, cost, "SortExec", None)
        };

        let mut candidates = Vec::new();
        if let Some((winner, action)) =
            self.try_enforce_candidate(raw, raw_del, base_cost, logical, req, lprops, upper_bound)
        {
            candidates.push((strategy.to_owned(), winner, action, note));
        }
        Ok(self.pick_best_candidate(candidates, schema))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Limit search handles both Limit(Sort) TopN/OrderedLimit alternatives and ordinary Limit"
    )]
    #[stacksafe::stacksafe]
    fn search_limit(
        &mut self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        skip: usize,
        fetch: Option<usize>,
        schema: &Schema,
        scope: ScopeId,
        req: &RequiredProps,
        cte_env: CteEnvId,
        lprops: &LogicalProperties,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        if let (
            Some(fetch_n),
            LogicalPlan::Sort {
                input: source,
                exprs,
            },
        ) = (fetch, input)
        {
            let bound_k = skip.saturating_add(fetch_n);
            let source_schema = source.schema_ref();
            let can_topn = bound_k > 0
                || exprs
                    .iter()
                    .all(|s| goose_function::expr_is_infallible(&s.expr, Some(&source_schema)));
            if can_topn {
                let child_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
                let Some(child) = self.optimize(source, scope, &child_req, cte_env, upper_bound)?
                else {
                    return Ok(None);
                };
                let required_legacy = super::Required::ordered(exprs, self.workers);
                let topn = self.planner.plan_ordered_limit(
                    (*child.plan).clone(),
                    source,
                    &required_legacy,
                    bound_k,
                    self.workers,
                    self.sizes,
                    true,
                );
                let raw = if skip == 0 {
                    topn
                } else if let PhysicalPlan::Limit {
                    input,
                    skip: 0,
                    fetch: Some(prefix),
                } = topn
                {
                    let remaining = prefix.saturating_sub(skip);
                    PhysicalPlan::Limit {
                        input,
                        skip,
                        fetch: Some(remaining.min(fetch_n)),
                    }
                } else {
                    PhysicalPlan::Limit {
                        input: Box::new(topn),
                        skip,
                        fetch: Some(fetch_n),
                    }
                };
                let cte_map = self.cte_envs.to_delivered_map(cte_env);
                let raw_del = derive_delivered(&raw, self.workers, &cte_map, Some(lprops));
                let cost = self.estimate_ordered_limit_cost(source, &raw, child.cost, bound_k);
                return self.finish_single_candidate(
                    "OrderedLimit/TopN",
                    raw,
                    raw_del,
                    cost,
                    logical,
                    schema,
                    req,
                    lprops,
                    upper_bound,
                );
            }
        }

        let any_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
        let Some(child) = self.optimize(input, scope, &any_req, cte_env, upper_bound)? else {
            return Ok(None);
        };
        let mut inp = (*child.plan).clone();
        let mut extra_exchange = 0u64;
        let mut child_del = child.delivered;
        if self.workers > 1 && !matches!(child_del.dist, DeliveredDist::Single) {
            let local_lim = PhysicalPlan::Limit {
                input: Box::new(inp),
                skip: 0,
                fetch: fetch.map(|f| skip.saturating_add(f)),
            };
            let est = self.sizes.size(input);
            let moved_bytes = fetch.map_or(est.est_bytes, |f| {
                let total_rows = (skip.saturating_add(f).saturating_mul(self.workers)) as f64;
                let ratio = (total_rows / est.est_rows.max(1.0)).min(1.0);
                (est.est_bytes as f64 * ratio).ceil() as u64
            });
            extra_exchange = moved_bytes;
            inp = super::properties::exchange(local_lim, Partitioning::Single);
            child_del = DeliveredProps::single(self.workers);
        }
        let raw = if let PhysicalPlan::Limit {
            input,
            skip: 0,
            fetch: Some(prefix),
        } = inp
        {
            let remaining = prefix.saturating_sub(skip);
            PhysicalPlan::Limit {
                input,
                skip,
                fetch: Some(fetch.map_or(remaining, |n| remaining.min(n))),
            }
        } else {
            PhysicalPlan::Limit {
                input: Box::new(inp),
                skip,
                fetch,
            }
        };
        let cte_map = self.cte_envs.to_delivered_map(cte_env);
        let raw_del = derive_delivered_from_children(
            &raw,
            &[child_del],
            self.workers,
            &cte_map,
            Some(lprops),
        );
        let cost = child
            .cost
            .saturating_add(PhysicalCost::exchange(extra_exchange));
        self.finish_single_candidate(
            "Limit",
            raw,
            raw_del,
            cost,
            logical,
            schema,
            req,
            lprops,
            upper_bound,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Union branch coordination evaluates AlignedBranches vs LocalOptimalThenExchange"
    )]
    #[stacksafe::stacksafe]
    fn search_union(
        &mut self,
        logical: &LogicalPlan,
        inputs: &[LogicalPlan],
        schema: &Schema,
        scope: ScopeId,
        req: &RequiredProps,
        cte_env: CteEnvId,
        lprops: &LogicalProperties,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let mut candidates: Vec<(String, PhysWinner, EnforceAction, Option<String>)> = Vec::new();
        let mut bound = upper_bound;

        // Candidate 1 (LocalOptimalThenExchange): optimize every branch with Any, then
        // enforce the parent's distribution once above Union.
        let any_req = RequiredProps::any(self.workers).with_local_only(req.local_only);
        let mut local_plans = Vec::with_capacity(inputs.len());
        let mut local_dels = Vec::with_capacity(inputs.len());
        let mut local_cost = PhysicalCost::ZERO;
        let mut local_ok = true;
        for branch in inputs {
            let Some(rem) = local_cost.remaining_budget(bound) else {
                local_ok = false;
                break;
            };
            let Some(w) = self.optimize(branch, scope, &any_req, cte_env, rem)? else {
                local_ok = false;
                break;
            };
            local_cost = local_cost.saturating_add(w.cost);
            local_dels.push(w.delivered);
            local_plans.push((*w.plan).clone());
        }
        if local_ok {
            let union_plan = PhysicalPlan::Union {
                inputs: local_plans,
                schema: schema.clone(),
            };
            let cte_map = self.cte_envs.to_delivered_map(cte_env);
            let del = derive_delivered_from_children(
                &union_plan,
                &local_dels,
                self.workers,
                &cte_map,
                Some(lprops),
            );
            if let Some((winner, action)) =
                self.try_enforce_candidate(union_plan, del, local_cost, logical, req, lprops, bound)
            {
                bound = winner.cost;
                candidates.push(("Union(LocalOptimal)".to_owned(), winner, action, None));
            }
        }

        // Candidate 2 (AlignedBranches): when workers > 1 and parent wants HashExact or
        // HashSubset, push slot-mapped hash requirements into EVERY branch so Union
        // delivers aligned hash partitioning without a post-union shuffle.
        if !self.in_greedy_fallback
            && self.workers > 1
            && matches!(
                req.dist,
                DistributionReq::HashExact { .. } | DistributionReq::HashSubset { .. }
            )
            && !inputs.is_empty()
        {
            let mapped_reqs: Option<Vec<RequiredProps>> = inputs
                .iter()
                .map(|branch| {
                    let b_schema = branch.schema();
                    let dist = remap_dist_by_position(&req.dist, schema, &b_schema)?;
                    Some(RequiredProps {
                        workers: self.workers,
                        dist,
                        order: OrderReq::Any,
                        local_only: req.local_only,
                    })
                })
                .collect();

            if let Some(branch_reqs) = mapped_reqs {
                let mut aligned_plans = Vec::with_capacity(inputs.len());
                let mut aligned_dels = Vec::with_capacity(inputs.len());
                let mut aligned_cost = PhysicalCost::ZERO;
                let mut aligned_ok = true;
                for (branch, b_req) in inputs.iter().zip(&branch_reqs) {
                    let Some(rem) = aligned_cost.remaining_budget(bound) else {
                        aligned_ok = false;
                        break;
                    };
                    let Some(w) = self.optimize(branch, scope, b_req, cte_env, rem)? else {
                        aligned_ok = false;
                        break;
                    };
                    aligned_cost = aligned_cost.saturating_add(w.cost);
                    aligned_dels.push(w.delivered);
                    aligned_plans.push((*w.plan).clone());
                }
                if aligned_ok {
                    let union_plan = PhysicalPlan::Union {
                        inputs: aligned_plans,
                        schema: schema.clone(),
                    };
                    let cte_map = self.cte_envs.to_delivered_map(cte_env);
                    let del = derive_delivered_from_children(
                        &union_plan,
                        &aligned_dels,
                        self.workers,
                        &cte_map,
                        Some(lprops),
                    );
                    if let Some((winner, action)) = self.try_enforce_candidate(
                        union_plan,
                        del,
                        aligned_cost,
                        logical,
                        req,
                        lprops,
                        bound,
                    ) {
                        let note = matches!(action, EnforceAction::None)
                            .then(|| "aligned branches elide post-union Exchange".to_owned());
                        candidates.push((
                            "Union(AlignedBranches)".to_owned(),
                            winner,
                            action,
                            note,
                        ));
                    }
                } else if let Some(trace) = &mut self.trace {
                    trace.record_candidate(PhysicalCandidateTrace {
                        strategy: "Union(AlignedBranches)".to_owned(),
                        delivered: None,
                        enforcer: EnforceAction::None,
                        cost: None,
                        status: CandidateStatus::PrunedByBound { bound },
                        note: None,
                    });
                }
            }
        }

        Ok(self.pick_best_candidate(candidates, schema))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Window search coordinates rollup pruning, partition distribution, prefix pushdown, and order delivery"
    )]
    #[stacksafe::stacksafe]
    fn search_window(
        &mut self,
        logical: &LogicalPlan,
        input: &LogicalPlan,
        window_exprs: &[goose_ir::WindowExpr],
        partition_limit: Option<usize>,
        schema: &Schema,
        scope: ScopeId,
        req: &RequiredProps,
        cte_env: CteEnvId,
        lprops: &LogicalProperties,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let first = window_exprs
            .first()
            .ok_or_else(|| ExecError::internal("Empty window stage"))?;
        let in_schema = input.schema();

        let (mut child_plan, mut child_cost) = if let Some(rollup_planned) = self
            .with_preference_benefit(None, |engine| {
                engine.planner.try_plan_window_rollup_input(
                    input,
                    window_exprs,
                    partition_limit,
                    engine.workers,
                    engine,
                    scope,
                    cte_env,
                )
            })? {
            let cost = self.estimate_plan_cost(&rollup_planned, input);
            (rollup_planned, cost)
        } else if self.workers > 1
            && partition_limit.is_some_and(|k| k > 0)
            && goose_ir::WindowExpr::prefix_function(window_exprs).is_some()
        {
            // Keep unpartitioned inputs unexchanged so `push_local_window_prefix` can place
            // `WindowExec (Partial)` before the shuffle while still nudging naturally aligned
            // inputs (e.g. Join/Aggregate) via soft preference.
            let plan = self.plan_soft_pref_in_scope(input, scope, cte_env, &first.partition_by)?;
            let cost = self.estimate_plan_cost(&plan, input);
            (plan, cost)
        } else {
            let part_req = if self.workers > 1 {
                if first.partition_by.is_empty() {
                    RequiredProps::single(self.workers).with_local_only(req.local_only)
                } else {
                    let keys: Vec<PropKey> = first
                        .partition_by
                        .iter()
                        .map(|e| PropKey::from_expr(e, &in_schema))
                        .collect();
                    RequiredProps::hash_subset(keys, self.workers).with_local_only(req.local_only)
                }
            } else {
                RequiredProps::any(1).with_local_only(req.local_only)
            };
            // Optimize child under partition preference; if child prefers natural + exchange,
            // Stage 2 / Union coordination evaluates both inside `optimize`.
            let Some(child) = self.optimize(input, scope, &part_req, cte_env, upper_bound)? else {
                return Ok(None);
            };
            ((*child.plan).clone(), child.cost)
        };

        if self.workers > 1 {
            let partitioning = if first.partition_by.is_empty() {
                Partitioning::Single
            } else {
                Partitioning::Hash(first.partition_by.clone(), self.workers)
            };
            let legacy_req = super::Required::partition(partitioning, self.workers, true);
            if legacy_req.needs_exchange(&child_plan) {
                child_plan =
                    super::push_local_window_prefix(child_plan, window_exprs, partition_limit)?;
                let est = self.sizes.size(input);
                child_cost = child_cost.saturating_add(PhysicalCost::exchange(est.est_bytes));
            }
            child_plan = legacy_req.enforce(child_plan);
        }

        let child_schema = child_plan.schema();
        let orig_win_start = schema.len().saturating_sub(window_exprs.len());
        let win_names: Vec<&str> = schema.fields[orig_win_start..]
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        let mut phys_schema = goose_ir::WindowExpr::stage_schema(
            window_exprs,
            &win_names,
            partition_limit,
            &child_schema,
        )
        .map_err(ExecError::from)?;
        let base_len = child_schema.len();
        for (pf, orig_f) in phys_schema.fields[base_len..]
            .iter_mut()
            .zip(&schema.fields[orig_win_start..])
        {
            pf.id = orig_f.id;
        }
        let raw = PhysicalPlan::Window {
            input: Box::new(child_plan),
            window_exprs: window_exprs.to_vec(),
            partition_limit,
            partial: false,
            schema: phys_schema,
        };
        let cte_map = self.cte_envs.to_delivered_map(cte_env);
        let raw_del = derive_delivered(&raw, self.workers, &cte_map, Some(lprops));
        let win_est = self.sizes.size(logical);
        let total_cost =
            child_cost.saturating_add(PhysicalCost::new(0, win_est.est_bytes, win_est.est_bytes));
        self.finish_single_candidate(
            "WindowExec",
            raw,
            raw_del,
            total_cost,
            logical,
            schema,
            req,
            lprops,
            upper_bound,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "WithCtes bridges existing CTE planning with PlanMemo ScopeId and CteEnvId propagation"
    )]
    #[stacksafe::stacksafe]
    fn search_with_ctes(
        &mut self,
        logical: &LogicalPlan,
        ctes: &[goose_ir::CteDef],
        body: &LogicalPlan,
        schema: &Schema,
        scope: ScopeId,
        req: &RequiredProps,
        cte_env: CteEnvId,
        lprops: &LogicalProperties,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        if self.workers > 1 && super::uses_cte_as_asof_build(logical) {
            let inner = self.plan_single_worker_subtree(logical)?;
            let raw = PhysicalPlan::Exchange {
                input: Box::new(PhysicalPlan::OrderedProducer {
                    input: Box::new(inner),
                }),
                partitioning: Partitioning::Single,
            };
            let cte_map = self.cte_envs.to_delivered_map(cte_env);
            let raw_del = derive_delivered(&raw, self.workers, &cte_map, Some(lprops));
            let cost = self.estimate_plan_cost(&raw, logical);
            return self.finish_single_candidate(
                "WithCtes(OrderedProducer)",
                raw,
                raw_del,
                cost,
                logical,
                schema,
                req,
                lprops,
                upper_bound,
            );
        }

        let mut active_scope = scope;
        let mut active_env = cte_env;
        let mut phys_ctes = Vec::with_capacity(ctes.len());
        let mut total_cost = PhysicalCost::ZERO;
        let broadcast_threshold = self
            .planner
            .config
            .effective_broadcast_threshold_bytes(self.workers);

        // Save/restore PlanSizer CTE tables cleanly around this lexical WithCtes block.
        let previous_sizer_ctes = self.sizes.save_cte_entries(ctes);
        let result = (|| -> exn::Result<Option<PhysWinner>, ExecError> {
            for (idx, cte) in ctes.iter().enumerate() {
                self.sizes.record_cte(cte.id, &cte.plan);
                let cte_schema = cte.plan.schema();
                let summary = if self.workers > 1 {
                    let consumers: Vec<&LogicalPlan> = ctes[idx + 1..]
                        .iter()
                        .map(|c| &c.plan)
                        .chain(std::iter::once(body))
                        .collect();
                    super::collect_cte_demands(
                        cte.id,
                        &consumers,
                        self.sizes,
                        broadcast_threshold,
                        self.workers,
                    )
                } else {
                    super::CteDemandSummary::default()
                };
                let best_hash = if self.workers > 1 {
                    super::choose_best_cte_hash_keys(
                        &summary,
                        &cte.plan,
                        &cte_schema,
                        self.sizes,
                        broadcast_threshold,
                        self.workers,
                    )
                } else {
                    None
                };
                let cte_req = best_hash
                    .as_ref()
                    .and_then(|(slots, _)| {
                        let keys: Vec<PropKey> = slots
                            .iter()
                            .filter_map(|&slot| {
                                cte_schema
                                    .fields
                                    .get(slot)
                                    .map(|f| PropKey::from_expr(&col_ref(f), &cte_schema))
                            })
                            .collect();
                        (!keys.is_empty()).then(|| {
                            RequiredProps::hash_subset(keys, self.workers)
                                .with_local_only(req.local_only)
                        })
                    })
                    .unwrap_or_else(|| {
                        RequiredProps::any(self.workers).with_local_only(req.local_only)
                    });

                let def_plan_id = self.memo.intern(&cte.plan);
                let def_winner = self
                    .optimize(
                        &cte.plan,
                        active_scope,
                        &RequiredProps::any(self.workers).with_local_only(req.local_only),
                        active_env,
                        PhysicalCost::MAX,
                    )?
                    .ok_or_else(|| ExecError::internal("CTE definition planning failed"))?;

                // If a hash preference was identified, also try planning with that preference
                // (preserving existing CTE pre-partitioning behavior until PHY-6d replaces it).
                let mut plan = if !cte_req.is_any() {
                    let pref_exprs = req_to_preferred_exprs(&cte_req, &cte_schema);
                    self.planner.plan_with_preference_via_engine(
                        &cte.plan,
                        self.workers,
                        self,
                        active_scope,
                        active_env,
                        &pref_exprs,
                    )?
                } else {
                    (*def_winner.plan).clone()
                };

                if self.workers > 1 && summary.ref_count >= 2 {
                    let cte_est = self.sizes.size(&cte.plan);
                    let shared_bcast = summary
                        .all_broadcast_right_builds
                        .then(|| {
                            goose_ir::stats::broadcast_exchange_cost(
                                cte_est.broadcast_bytes,
                                u64::MAX,
                                None,
                                broadcast_threshold,
                                self.workers,
                            )
                        })
                        .flatten();
                    if let Some(bcast_cost) = shared_bcast
                        && summary.individual_broadcast_cost > bcast_cost
                        && !matches!(
                            plan,
                            PhysicalPlan::Exchange {
                                partitioning: Partitioning::Broadcast,
                                ..
                            }
                        )
                    {
                        plan = PhysicalPlan::Exchange {
                            input: Box::new(plan),
                            partitioning: Partitioning::Broadcast,
                        };
                    } else if let Some((best_slots, best_saved)) = best_hash {
                        let existing_saved = super::extract_hash_slots(&plan, &cte_schema)
                            .map(|slots| {
                                super::cte_hash_saved_cost(
                                    &slots,
                                    &summary.hash_demands,
                                    broadcast_threshold,
                                    self.workers,
                                )
                            })
                            .unwrap_or(0);
                        let pre_part_cost = goose_ir::stats::repartition_exchange_cost(
                            cte_est.est_bytes,
                            broadcast_threshold,
                            self.workers,
                        );
                        if best_saved > existing_saved.saturating_add(pre_part_cost) {
                            let keys: Vec<Expr> = best_slots
                                .iter()
                                .filter_map(|&slot| cte_schema.fields.get(slot).map(col_ref))
                                .collect();
                            if !keys.is_empty() {
                                plan = super::properties::exchange(
                                    plan,
                                    Partitioning::Hash(keys, self.workers),
                                );
                            }
                        }
                    }
                }

                let def_lprops = self.memo.properties(&cte.plan, active_scope);
                let cte_map = self.cte_envs.to_delivered_map(active_env);
                let def_delivered =
                    derive_delivered(&plan, self.workers, &cte_map, Some(&def_lprops));
                let def_schema = Arc::new(plan.schema());
                let runtime_part = super::cte_delivered_partitioning(&plan);
                self.sizes.record_cte_partitioning(
                    cte.id,
                    (*def_schema).clone(),
                    runtime_part.clone(),
                );
                // Materialized CteRefExec only preserves runtime Hash/Broadcast partitioning
                // (never Single or cross-driver/worker row order).
                let delivered = DeliveredProps {
                    workers: self.workers,
                    dist: match (&runtime_part, def_delivered.dist) {
                        (
                            Some(_),
                            dist @ (DeliveredDist::Hash { .. } | DeliveredDist::Broadcast),
                        ) => dist,
                        _ => DeliveredDist::Any,
                    },
                    order: Vec::new(),
                    local_only: self.workers == 1,
                };
                total_cost = total_cost.saturating_add(def_winner.cost);
                active_scope =
                    self.memo
                        .extend_scope(active_scope, cte.id, def_plan_id, active_scope);
                active_env = self.cte_envs.extend(
                    active_env,
                    cte.id,
                    CteBinding {
                        schema: def_schema,
                        delivered,
                        inlined: false,
                    },
                );
                phys_ctes.push(PhysicalCteDef { id: cte.id, plan });
            }

            let Some(body_winner) =
                self.optimize(body, active_scope, req, active_env, upper_bound)?
            else {
                return Ok(None);
            };
            let raw = PhysicalPlan::WithCtes {
                ctes: phys_ctes,
                body: Box::new((*body_winner.plan).clone()),
            };
            let cost = total_cost.saturating_add(body_winner.cost);
            self.finish_single_candidate(
                "WithCtes",
                raw,
                body_winner.delivered,
                cost,
                logical,
                schema,
                req,
                lprops,
                upper_bound,
            )
        })();
        self.sizes.restore_cte_entries(previous_sizer_ctes);
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Enforces required properties on a single candidate and records its trace entry"
    )]
    fn finish_single_candidate(
        &mut self,
        strategy: &str,
        raw: PhysicalPlan,
        raw_del: DeliveredProps,
        base_cost: PhysicalCost,
        logical: &LogicalPlan,
        schema: &Schema,
        req: &RequiredProps,
        lprops: &LogicalProperties,
        upper_bound: PhysicalCost,
    ) -> exn::Result<Option<PhysWinner>, ExecError> {
        let mut candidates = Vec::new();
        if let Some((winner, action)) =
            self.try_enforce_candidate(raw, raw_del, base_cost, logical, req, lprops, upper_bound)
        {
            candidates.push((strategy.to_owned(), winner, action, None));
        }
        Ok(self.pick_best_candidate(candidates, schema))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Applies zero-stacking enforcer and prices it against the branch-and-bound upper bound"
    )]
    fn try_enforce_candidate(
        &mut self,
        plan: PhysicalPlan,
        delivered: DeliveredProps,
        base_cost: PhysicalCost,
        logical: &LogicalPlan,
        req: &RequiredProps,
        lprops: &LogicalProperties,
        upper_bound: PhysicalCost,
    ) -> Option<(PhysWinner, EnforceAction)> {
        let action = plan_enforcer(&plan, &delivered, req, Some(lprops), false);
        if let EnforceAction::Rejected(reason) = &action {
            if let Some(trace) = &mut self.trace {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: "Enforcer".to_owned(),
                    delivered: Some(delivered.format_with_schema(&plan.schema())),
                    enforcer: action.clone(),
                    cost: None,
                    status: CandidateStatus::Rejected {
                        reason: (*reason).to_owned(),
                    },
                    note: None,
                });
            }
            return None;
        }
        let enforce_cost = self.enforcer_cost(&action, logical);
        let total_cost = base_cost.saturating_add(enforce_cost);
        if total_cost.exceeds(upper_bound) {
            if let Some(trace) = &mut self.trace {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: "Enforcer".to_owned(),
                    delivered: Some(delivered.format_with_schema(&plan.schema())),
                    enforcer: action,
                    cost: Some(total_cost),
                    status: CandidateStatus::PrunedByBound { bound: upper_bound },
                    note: None,
                });
            }
            return None;
        }
        let (enforced_plan, enforced_del) =
            apply_enforcer(plan, delivered, action.clone(), Some(lprops)).ok()?;
        Some((
            PhysWinner {
                plan: Arc::new(enforced_plan),
                delivered: enforced_del,
                cost: total_cost,
            },
            action,
        ))
    }

    fn pick_best_candidate(
        &mut self,
        candidates: Vec<(String, PhysWinner, EnforceAction, Option<String>)>,
        schema: &Schema,
    ) -> Option<PhysWinner> {
        let best_idx = candidates
            .iter()
            .enumerate()
            .min_by_key(|&(idx, (_, w, _, _))| (w.cost, idx))?
            .0;
        if let Some(trace) = &mut self.trace {
            for (idx, (strategy, winner, action, note)) in candidates.iter().enumerate() {
                trace.record_candidate(PhysicalCandidateTrace {
                    strategy: strategy.clone(),
                    delivered: Some(winner.delivered.format_with_schema(schema)),
                    enforcer: action.clone(),
                    cost: Some(winner.cost),
                    status: if idx == best_idx {
                        CandidateStatus::Winner
                    } else {
                        CandidateStatus::Dominated
                    },
                    note: note.clone(),
                });
            }
        }
        Some(candidates.into_iter().nth(best_idx)?.1)
    }

    fn enforcer_cost(&mut self, action: &EnforceAction, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        let broadcast_threshold = self
            .planner
            .config
            .effective_broadcast_threshold_bytes(self.workers);
        match action {
            EnforceAction::None | EnforceAction::Rejected(_) => PhysicalCost::ZERO,
            EnforceAction::Exchange(part) => match part {
                Partitioning::Broadcast => {
                    let net = est
                        .broadcast_bytes
                        .saturating_mul(self.workers.saturating_sub(1) as u64);
                    PhysicalCost::new(net, est.broadcast_bytes, est.broadcast_bytes)
                }
                Partitioning::Single => PhysicalCost::exchange(est.est_bytes),
                Partitioning::Hash(_, w) | Partitioning::RoundRobin(w) => {
                    let net = goose_ir::stats::repartition_exchange_cost(
                        est.est_bytes,
                        broadcast_threshold,
                        (*w).max(1),
                    );
                    PhysicalCost::exchange(net)
                }
            },
            EnforceAction::Sort(_) => PhysicalCost::new(0, est.est_bytes, est.est_bytes),
            EnforceAction::ExchangeThenSort { partitioning, .. } => {
                let ex =
                    self.enforcer_cost(&EnforceAction::Exchange(partitioning.clone()), logical);
                ex.saturating_add(PhysicalCost::new(0, est.est_bytes, est.est_bytes))
            }
        }
    }

    fn scan_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        PhysicalCost::new(0, est.est_bytes, 0)
    }

    fn leaf_work_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        PhysicalCost::new(0, est.est_bytes, 0)
    }

    fn filter_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        PhysicalCost::new(0, est.est_bytes / 4, 0)
    }

    fn project_cost(&mut self, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        PhysicalCost::new(0, est.est_bytes / 4, 0)
    }

    fn estimate_ordered_limit_cost(
        &mut self,
        source: &LogicalPlan,
        plan: &PhysicalPlan,
        child_cost: PhysicalCost,
        fetch: usize,
    ) -> PhysicalCost {
        let est = self.sizes.size(source);
        let mut extra = PhysicalCost::ZERO;
        if matches!(plan, PhysicalPlan::Limit { .. }) && !plan_contains_sort_or_exchange(plan) {
            return child_cost;
        }
        if plan_contains_exchange(plan) {
            let partial_rows = (fetch.saturating_mul(self.workers) as f64).min(est.est_rows);
            let moved = (est.est_bytes as f64 * partial_rows / est.est_rows.max(1.0)).ceil() as u64;
            extra = extra.saturating_add(PhysicalCost::exchange(moved));
        }
        extra = extra.saturating_add(PhysicalCost::new(
            0,
            est.est_bytes,
            est.est_bytes.min(64 * 1024 * 1024),
        ));
        child_cost.saturating_add(extra)
    }

    fn estimate_plan_cost(&mut self, plan: &PhysicalPlan, logical: &LogicalPlan) -> PhysicalCost {
        let est = self.sizes.size(logical);
        let broadcast_threshold = self
            .planner
            .config
            .effective_broadcast_threshold_bytes(self.workers);
        let mut exchange_bytes = 0u64;
        let mut work_bytes = est.est_bytes;
        let mut state_bytes = 0u64;
        plan.visit(&mut |node| match node {
            PhysicalPlan::Exchange { partitioning, .. } => match partitioning {
                Partitioning::Broadcast => {
                    exchange_bytes = exchange_bytes.saturating_add(
                        est.broadcast_bytes
                            .saturating_mul(self.workers.saturating_sub(1) as u64),
                    );
                }
                Partitioning::Single => {
                    exchange_bytes = exchange_bytes.saturating_add(est.est_bytes);
                }
                Partitioning::Hash(_, w) | Partitioning::RoundRobin(w) => {
                    exchange_bytes =
                        exchange_bytes.saturating_add(goose_ir::stats::repartition_exchange_cost(
                            est.est_bytes,
                            broadcast_threshold,
                            (*w).max(1),
                        ));
                }
            },
            PhysicalPlan::HashJoin { .. }
            | PhysicalPlan::AsofJoin { .. }
            | PhysicalPlan::HashAgg { .. }
            | PhysicalPlan::Sort { .. }
            | PhysicalPlan::Window { .. } => {
                state_bytes = state_bytes.saturating_add(est.est_bytes);
                work_bytes = work_bytes.saturating_add(est.est_bytes);
            }
            _ => {}
        });
        PhysicalCost::new(exchange_bytes, work_bytes, state_bytes)
    }

    fn free_cte_ids(&mut self, logical: &LogicalPlan, plan_id: PlanId) -> Arc<[u64]> {
        if let Some(cached) = self.free_ctes_cache.get(&plan_id) {
            return cached.clone();
        }
        let mut refs = Vec::new();
        let mut bound = HashSet::new();
        collect_free_ctes(logical, &mut bound, &mut refs);
        refs.sort_unstable();
        refs.dedup();
        let arc: Arc<[u64]> = Arc::from(refs);
        self.free_ctes_cache.insert(plan_id, arc.clone());
        arc
    }

    /// Access underlying `PlanSizer` for bridged `Join`/`Aggregate` planning in PHY-6b.
    pub(super) fn sizer_mut(&mut self) -> &mut size::PlanSizer<'a> {
        self.sizes
    }

    pub(super) fn with_preference_benefit<T>(
        &mut self,
        benefit: Option<u64>,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let prev = self.sizes.swap_preference_benefit(benefit);
        let result = f(self);
        self.sizes.swap_preference_benefit(prev);
        result
    }

    /// Plan a subtree with `workers = 1` (e.g., `OrderedProducer` for ASOF non-unique build).
    pub(super) fn plan_single_worker_subtree(
        &mut self,
        logical: &LogicalPlan,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        let mut sub = PhysicalSearchEngine::new(self.planner, self.memo, self.sizes, 1, false);
        let winner = sub.optimize_root(logical, &RequiredProps::any(1))?;
        Ok((*winner.plan).clone())
    }

    /// Returns `true` when `cte_id` is currently bound as pre-broadcast in `cte_env`.
    pub(super) fn is_broadcast_cte(&self, cte_env: CteEnvId, cte_id: u64) -> bool {
        self.cte_envs.is_broadcast(cte_env, cte_id)
    }

    /// Plan a join build input under explicit `DistributionReq::Broadcast` (e.g. a shared
    /// pre-broadcast CTE ref) without relaxing `DistributionReq::Any`'s anti-leak check.
    pub(super) fn plan_broadcast_join_input(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        let req = RequiredProps::broadcast(self.workers);
        let winner = self
            .optimize(logical, scope, &req, cte_env, PhysicalCost::MAX)?
            .ok_or_else(|| ExecError::internal("Broadcast join input planning failed"))?;
        Ok((*winner.plan).clone())
    }

    /// Plan a child subtree under `RequiredProps::any(workers)` inside the active search engine.
    pub(super) fn plan_node_in_scope(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        let any = RequiredProps::any(self.workers);
        let winner = self
            .optimize(logical, scope, &any, cte_env, PhysicalCost::MAX)?
            .ok_or_else(|| ExecError::internal("Physical search produced no candidate"))?;
        Ok((*winner.plan).clone())
    }

    /// Plan a child subtree with a soft hash preference hint (used by `Aggregate` and `Join`
    /// in PHY-6b prior to PHY-6c joint candidate enumeration).
    pub(super) fn plan_soft_pref_in_scope(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        preferred: &[Expr],
    ) -> exn::Result<PhysicalPlan, ExecError> {
        if preferred.is_empty() || self.workers <= 1 {
            return self.plan_node_in_scope(logical, scope, cte_env);
        }
        self.planner.plan_with_preference_via_engine(
            logical,
            self.workers,
            self,
            scope,
            cte_env,
            preferred,
        )
    }

    /// Look up a cached multi-key grouped join input winner in `PlanMemo`-backed search state.
    pub(super) fn cached_join_input(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        required_keys: &[Expr],
    ) -> Option<PhysicalPlan> {
        let schema = logical.schema();
        let keys: Vec<PropKey> = required_keys
            .iter()
            .map(|e| PropKey::from_expr(e, &schema))
            .collect();
        if keys.is_empty() || self.workers <= 1 {
            return None;
        }
        let req = RequiredProps::hash_subset(keys, self.workers);
        let plan_id = self.memo.intern(logical);
        let free = self.free_cte_ids(logical, plan_id);
        let eff_env = self.cte_envs.project(cte_env, &free);
        let req_id = self.req_interner.intern(req);
        let key = PhysSearchKey {
            plan: plan_id,
            scope,
            req: req_id,
            cte_env: eff_env,
        };
        let cached = self.winners.get(&key)?;
        self.cache_hits += 1;
        Some((*cached.plan).clone())
    }

    /// Cache a chosen grouped join input winner under its `(PlanId, ScopeId, ReqPropsId,
    /// CteEnvId)`.
    pub(super) fn remember_join_input(
        &mut self,
        logical: &LogicalPlan,
        scope: ScopeId,
        cte_env: CteEnvId,
        required_keys: &[Expr],
        plan: &PhysicalPlan,
    ) {
        let schema = logical.schema();
        let keys: Vec<PropKey> = required_keys
            .iter()
            .map(|e| PropKey::from_expr(e, &schema))
            .collect();
        if keys.is_empty() || self.workers <= 1 {
            return;
        }
        let req = RequiredProps::hash_subset(keys, self.workers);
        let plan_id = self.memo.intern(logical);
        let free = self.free_cte_ids(logical, plan_id);
        let eff_env = self.cte_envs.project(cte_env, &free);
        let lprops = self.memo.properties(logical, scope);
        let cte_map = self.cte_envs.to_delivered_map(eff_env);
        let delivered = derive_delivered(plan, self.workers, &cte_map, Some(&lprops));
        if delivered.satisfies(&req, &schema, Some(&lprops)) {
            let req_id = self.req_interner.intern(req);
            let cost = self.estimate_plan_cost(plan, logical);
            let key = PhysSearchKey {
                plan: plan_id,
                scope,
                req: req_id,
                cte_env: eff_env,
            };
            self.winners.insert(
                key,
                PhysWinner {
                    plan: Arc::new(plan.clone()),
                    delivered,
                    cost,
                },
            );
        }
    }
}

#[stacksafe::stacksafe]
fn collect_free_ctes(plan: &LogicalPlan, bound: &mut HashSet<u64>, out: &mut Vec<u64>) {
    match plan {
        LogicalPlan::CteRef { id, .. } => {
            if !bound.contains(id) {
                out.push(*id);
            }
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut newly_bound = Vec::new();
            for cte in ctes {
                collect_free_ctes(&cte.plan, bound, out);
                if bound.insert(cte.id) {
                    newly_bound.push(cte.id);
                }
            }
            collect_free_ctes(body, bound, out);
            for id in newly_bound {
                bound.remove(&id);
            }
        }
        other => {
            for child in other.children() {
                collect_free_ctes(child, bound, out);
            }
        }
    }
}

fn logical_op_name(plan: &LogicalPlan) -> &'static str {
    match plan {
        LogicalPlan::TableScan(_) => "Scan",
        LogicalPlan::Values { .. } => "Values",
        LogicalPlan::Filter { .. } => "Filter",
        LogicalPlan::Project { .. } => "Project",
        LogicalPlan::Aggregate { .. } => "Aggregate",
        LogicalPlan::Join { .. } => "Join",
        LogicalPlan::Sort { .. } => "Sort",
        LogicalPlan::Limit { .. } => "Limit",
        LogicalPlan::Union { .. } => "Union",
        LogicalPlan::Window { .. } => "Window",
        LogicalPlan::Unnest { .. } => "Unnest",
        LogicalPlan::WithCtes { .. } => "WithCtes",
        LogicalPlan::CteRef { .. } => "CteRef",
    }
}

fn map_prop_key_through_project(
    key: &PropKey,
    exprs: &[Expr],
    input_schema: &Schema,
    output_schema: &Schema,
) -> Option<PropKey> {
    let out_slot = key.to_slot(output_schema)?;
    let expr = exprs.get(out_slot)?;
    if direct_slot(expr, input_schema).is_some() {
        Some(PropKey::from_expr(expr, input_schema))
    } else {
        None
    }
}

fn remap_req_through_project(
    req: &RequiredProps,
    exprs: &[Expr],
    input_schema: &Schema,
    output_schema: &Schema,
) -> RequiredProps {
    let dist = match &req.dist {
        DistributionReq::Any => DistributionReq::Any,
        DistributionReq::Single => DistributionReq::Single,
        DistributionReq::Broadcast => DistributionReq::Broadcast,
        DistributionReq::HashExact { keys, workers } => {
            let mapped: Option<Vec<PropKey>> = keys
                .iter()
                .map(|k| map_prop_key_through_project(k, exprs, input_schema, output_schema))
                .collect();
            mapped.map_or(DistributionReq::Any, |keys| DistributionReq::HashExact {
                keys,
                workers: *workers,
            })
        }
        DistributionReq::HashSubset { keys, workers } => {
            let mapped: Vec<PropKey> = keys
                .iter()
                .filter_map(|k| map_prop_key_through_project(k, exprs, input_schema, output_schema))
                .collect();
            if mapped.is_empty() {
                DistributionReq::Any
            } else {
                DistributionReq::HashSubset {
                    keys: mapped,
                    workers: *workers,
                }
            }
        }
    };
    let order = match &req.order {
        OrderReq::Any => OrderReq::Any,
        OrderReq::Prefix(keys) => {
            let mapped: Option<Vec<OrderKeyProp>> = keys
                .iter()
                .map(|k| {
                    let mapped_key =
                        map_prop_key_through_project(&k.key, exprs, input_schema, output_schema)?;
                    Some(OrderKeyProp::new(mapped_key, k.asc, k.nulls_first))
                })
                .collect();
            mapped.map_or(OrderReq::Any, OrderReq::Prefix)
        }
    };
    RequiredProps {
        workers: req.workers,
        dist,
        order,
        local_only: req.local_only,
    }
}

fn remap_req_through_unnest(req: &RequiredProps, input_schema: &Schema) -> RequiredProps {
    let dist = match &req.dist {
        DistributionReq::HashExact { keys, workers } => {
            let all_in_input = keys.iter().all(|k| k.to_slot(input_schema).is_some());
            if all_in_input {
                DistributionReq::HashExact {
                    keys: keys.clone(),
                    workers: *workers,
                }
            } else {
                DistributionReq::Any
            }
        }
        DistributionReq::HashSubset { keys, workers } => {
            let kept: Vec<PropKey> = keys
                .iter()
                .filter(|k| k.to_slot(input_schema).is_some())
                .cloned()
                .collect();
            if kept.is_empty() {
                DistributionReq::Any
            } else {
                DistributionReq::HashSubset {
                    keys: kept,
                    workers: *workers,
                }
            }
        }
        DistributionReq::Single => DistributionReq::Single,
        DistributionReq::Any | DistributionReq::Broadcast => DistributionReq::Any,
    };
    RequiredProps {
        workers: req.workers,
        dist,
        order: OrderReq::Any,
        local_only: req.local_only,
    }
}

fn remap_dist_by_position(
    dist: &DistributionReq,
    union_schema: &Schema,
    branch_schema: &Schema,
) -> Option<DistributionReq> {
    let map_keys = |keys: &[PropKey]| -> Option<Vec<PropKey>> {
        keys.iter()
            .map(|k| {
                let slot = k.to_slot(union_schema)?;
                let u_field = union_schema.fields.get(slot)?;
                let b_field = branch_schema.fields.get(slot)?;
                if !hash_types_compatible(&u_field.data_type, &b_field.data_type) {
                    return None;
                }
                if b_field.data_type != u_field.data_type {
                    return None;
                }
                Some(PropKey::from_expr(&col_ref(b_field), branch_schema))
            })
            .collect()
    };
    match dist {
        DistributionReq::HashExact { keys, workers } => Some(DistributionReq::HashExact {
            keys: map_keys(keys)?,
            workers: *workers,
        }),
        DistributionReq::HashSubset { keys, workers } => {
            let mapped = map_keys(keys)?;
            (!mapped.is_empty()).then_some(DistributionReq::HashSubset {
                keys: mapped,
                workers: *workers,
            })
        }
        _ => None,
    }
}

fn req_to_preferred_exprs(req: &RequiredProps, schema: &Schema) -> Vec<Expr> {
    match &req.dist {
        DistributionReq::HashExact { keys, .. } | DistributionReq::HashSubset { keys, .. } => {
            keys.iter().filter_map(|k| k.to_expr(schema)).collect()
        }
        _ => Vec::new(),
    }
}

fn plan_contains_exchange(plan: &PhysicalPlan) -> bool {
    let mut found = false;
    plan.visit(&mut |p| {
        if matches!(p, PhysicalPlan::Exchange { .. }) {
            found = true;
        }
    });
    found
}

fn plan_contains_sort_or_exchange(plan: &PhysicalPlan) -> bool {
    let mut found = false;
    plan.visit(&mut |p| {
        if matches!(
            p,
            PhysicalPlan::Sort { .. } | PhysicalPlan::TopN { .. } | PhysicalPlan::Exchange { .. }
        ) {
            found = true;
        }
    });
    found
}

/// Format a [`PhysicalPlannerTrace`] for `EXPLAIN` or debug diagnostics using default options.
pub fn format_physical_trace(trace: &PhysicalPlannerTrace) -> String {
    trace.to_string()
}

/// Convert [`DataType`] compatibility check helper re-export for unit tests.
pub fn types_hash_compatible(a: &DataType, b: &DataType) -> bool {
    hash_types_compatible(a, b)
}
