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

//! Shared algebraic analysis primitives for the logical optimizer:
//! equivalence classes, subtree infallibility / CTE blocking, and certified
//! integer column bounds.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::domain::ProvenDomain;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::NumericBound;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::checked_integer_bound;
use goose_ir::properties::cte_replay_slots;
use goose_ir::properties::expr_numeric_bound;
use goose_ir::stats::cardinality::estimate_with_evidence;

use crate::FACT_INFALLIBLE;
use crate::FACT_STRUCT_INFALLIBLE;
use crate::rules::bindings::single_slot;
use crate::rules::bindings::slot;
use crate::rules::bindings::unalias;

#[cfg(feature = "test-utils")]
std::thread_local! {
    pub static TEST_CROSS_INVALIDATE_STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub static TEST_SAFETY_FALLBACK_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_COLUMN_BOUNDS_COMPUTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_EXACT_SLOTS_EXTRACTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_EXACT_PROPS_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_FILTER_CONJUNCTS_EXAMINED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_FILTER_RANGE_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_FILTER_SCHEMA_LOADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-utils")]
pub fn reset_bounds_test_counters() {
    TEST_COLUMN_BOUNDS_COMPUTES.with(|c| c.set(0));
    TEST_EXACT_PROPS_NODES.with(|c| c.set(0));
    TEST_EXACT_SLOTS_EXTRACTED.with(|c| c.set(0));
    TEST_FILTER_CONJUNCTS_EXAMINED.with(|c| c.set(0));
    TEST_FILTER_RANGE_WORK.with(|c| c.set(0));
    TEST_FILTER_SCHEMA_LOADS.with(|c| c.set(0));
}

#[cfg(feature = "test-utils")]
pub fn bounds_test_counters() -> (usize, usize, usize) {
    (
        TEST_COLUMN_BOUNDS_COMPUTES.with(std::cell::Cell::get),
        TEST_EXACT_PROPS_NODES.with(std::cell::Cell::get),
        TEST_EXACT_SLOTS_EXTRACTED.with(std::cell::Cell::get),
    )
}

#[cfg(feature = "test-utils")]
pub fn filter_bounds_test_counters() -> (usize, usize, usize) {
    (
        TEST_FILTER_CONJUNCTS_EXAMINED.with(std::cell::Cell::get),
        TEST_FILTER_RANGE_WORK.with(std::cell::Cell::get),
        TEST_FILTER_SCHEMA_LOADS.with(std::cell::Cell::get),
    )
}

// ---------------------------------------------------------------------------
// 1. Disjoint-set equivalence classes
// ---------------------------------------------------------------------------

/// Deterministic union-find over ordered keys with optional edge provenance.
/// Representatives are always the minimum key in each equivalence class.
#[derive(Debug, Clone)]
pub(crate) struct EquivClasses<K: Ord + Copy> {
    parent: BTreeMap<K, K>,
    edges: BTreeMap<K, BTreeSet<usize>>,
}

impl<K: Ord + Copy> Default for EquivClasses<K> {
    fn default() -> Self {
        Self {
            parent: BTreeMap::new(),
            edges: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Copy> EquivClasses<K> {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn add(&mut self, key: K) {
        self.parent.entry(key).or_insert(key);
    }

    pub(crate) fn find(&mut self, key: K) -> K {
        let Some(&p) = self.parent.get(&key) else {
            self.parent.insert(key, key);
            return key;
        };
        if p == key {
            return key;
        }
        let mut root = p;
        while let Some(&next) = self.parent.get(&root) {
            if next == root {
                break;
            }
            root = next;
        }
        let mut cur = key;
        while let Some(slot) = self.parent.get_mut(&cur) {
            let next = *slot;
            if next == root {
                break;
            }
            *slot = root;
            cur = next;
        }
        root
    }

    pub(crate) fn union(&mut self, a: K, b: K) -> K {
        let ra = self.find(a);
        let rb = self.find(b);
        if ra == rb {
            return ra;
        }
        let (keep, merge) = if ra < rb { (ra, rb) } else { (rb, ra) };
        self.parent.insert(merge, keep);
        if let Some(moved) = self.edges.remove(&merge) {
            self.edges.entry(keep).or_default().extend(moved);
        }
        keep
    }

    pub(crate) fn union_edge(&mut self, a: K, b: K, edge_id: usize) -> K {
        let root = self.union(a, b);
        self.edges.entry(root).or_default().insert(edge_id);
        root
    }

    /// Return all equivalence classes sorted by representative, with members sorted
    /// ascending alongside the edge ids that joined each class.
    pub(crate) fn into_classes(mut self) -> Vec<(Vec<K>, BTreeSet<usize>)> {
        let keys: Vec<K> = self.parent.keys().copied().collect();
        let mut groups: BTreeMap<K, Vec<K>> = BTreeMap::new();
        for key in keys {
            let root = self.find(key);
            groups.entry(root).or_default().push(key);
        }
        groups
            .into_iter()
            .map(|(root, members)| {
                let edges = self.edges.remove(&root).unwrap_or_default();
                (members, edges)
            })
            .collect()
    }
}

// ---------------------------------------------------------------------------
// 2. Plan infallibility, properties, and CTE-blocking analysis
// ---------------------------------------------------------------------------

pub type Scope = HashMap<u64, LogicalProperties>;

/// Only infallible CTE producers are present. A consumer must also replay safely.
pub(crate) type SafeCtes = HashMap<u64, Arc<Schema>>;

pub(crate) fn restore_scope<V>(map: &mut HashMap<u64, V>, undo: Vec<(u64, Option<V>)>) {
    for (id, prev) in undo.into_iter().rev() {
        match prev {
            Some(v) => {
                map.insert(id, v);
            }
            None => {
                map.remove(&id);
            }
        }
    }
}

pub(crate) fn safe_replay(producer: &Schema, consumer: &Schema) -> bool {
    producer == consumer
        || cte_replay_slots(producer, consumer)
            .iter()
            .all(Option::is_some)
}

pub(crate) fn join_exprs_safe_with_output(
    left: &Schema,
    right: &Schema,
    output_schema: Option<&Schema>,
    condition: Option<&Expr>,
) -> bool {
    let Some(cond) = condition else {
        return true;
    };
    if crate::rules::bindings::is_simple_bound_equi_join_safe(cond, left, right, false) {
        return true;
    }
    let matches_output = output_schema.is_some_and(|s| {
        s.len() == left.len() + right.len()
            && s.fields[..left.len()] == left.fields
            && s.fields[left.len()..] == right.fields
    });
    let owned_merged;
    let merged: &Schema = if matches_output {
        output_schema.expect("checked above")
    } else {
        owned_merged = left.merge(right);
        &owned_merged
    };
    if !expr_is_infallible(cond, Some(merged)) {
        return false;
    }
    let (on, _) = goose_ir::split_join_condition_with(Some(cond), left, right, |_| true);
    on.iter()
        .all(|(a, b)| match (a.data_type(left), b.data_type(right)) {
            (Ok(ta), Ok(tb)) => {
                ta == tb
                    || (ta.is_numeric() && tb.is_numeric())
                    || ta == goose_ir::DataType::Null
                    || tb == goose_ir::DataType::Null
            }
            _ => false,
        })
}

pub(crate) fn join_exprs_safe(left: &Schema, right: &Schema, condition: Option<&Expr>) -> bool {
    join_exprs_safe_with_output(left, right, None, condition)
}

fn child_schema_ref<'a>(
    child_schemas: Option<&'a [&'a Schema]>,
    idx: usize,
    child: &'a LogicalPlan,
) -> std::borrow::Cow<'a, Schema> {
    if let Some(s) = child_schemas.and_then(|arr| arr.get(idx).copied()) {
        std::borrow::Cow::Borrowed(s)
    } else {
        child.schema_ref()
    }
}

fn node_infallible_inner(
    plan: &LogicalPlan,
    structural: bool,
    child_schemas: Option<&[&Schema]>,
    cte_ok: impl Fn(u64, &Schema) -> bool,
) -> bool {
    let expr_ok = |e: &Expr, schema: &Schema| {
        if structural {
            e.is_infallible()
        } else {
            expr_is_infallible(e, Some(schema))
        }
    };
    match plan {
        LogicalPlan::TableScan(s) => s.filters.iter().all(|e| expr_ok(e, &s.schema)),
        LogicalPlan::Values { .. } | LogicalPlan::Limit { .. } => true,
        LogicalPlan::WithCtes { .. } => structural,
        LogicalPlan::Union { .. } => !structural,
        LogicalPlan::Filter { input, predicate } => {
            if structural {
                predicate.is_infallible()
            } else {
                let source = child_schema_ref(child_schemas, 0, input);
                expr_is_infallible(predicate, Some(&source))
            }
        }
        LogicalPlan::Project { input, exprs, .. } => {
            if structural {
                exprs.iter().all(Expr::is_infallible)
            } else {
                let source = child_schema_ref(child_schemas, 0, input);
                exprs.iter().all(|e| expr_is_infallible(e, Some(&source)))
            }
        }
        LogicalPlan::Sort { exprs, .. } => exprs.iter().all(|s| s.expr.is_infallible()),
        LogicalPlan::Join {
            left,
            right,
            condition,
            schema,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            ..
        } => {
            let Some(c) = condition.as_ref() else {
                return true;
            };
            if structural && !c.is_infallible() {
                return false;
            }
            let ls = child_schema_ref(child_schemas, 0, left);
            let rs = child_schema_ref(child_schemas, 1, right);
            if structural {
                crate::rules::bindings::is_simple_bound_equi_join_safe(c, &ls, &rs, true)
                    || goose_ir::split_join_condition_with(Some(c), &ls, &rs, |_| true)
                        .0
                        .iter()
                        .all(|(a, b)| {
                            a.data_type(&ls)
                                .is_ok_and(|ty| b.data_type(&rs).ok().as_ref() == Some(&ty))
                        })
            } else {
                join_exprs_safe_with_output(&ls, &rs, Some(schema), Some(c))
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
        } => {
            if !default_groups.is_empty()
                || !aggr_exprs.iter().all(|e| e == &goose_ir::count_star())
            {
                return false;
            }
            if structural && !group_exprs.iter().all(Expr::is_infallible) {
                return false;
            }
            let source = child_schema_ref(child_schemas, 0, input);
            goose_ir::plan::validate_default_groups_with_sets(
                default_groups,
                group_exprs,
                grouping_sets,
                &source,
                schema,
            )
            .is_ok()
                && (structural
                    || group_exprs
                        .iter()
                        .all(|e| expr_is_infallible(e, Some(&source))))
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit: None,
            ..
        } => {
            if !window_exprs.iter().all(|w| {
                w.func.is_rank()
                    && w.args.is_empty()
                    && w.filter.is_none()
                    && w.frame.is_none()
                    && w.order_by.is_empty()
            }) {
                return false;
            }
            if structural {
                window_exprs
                    .iter()
                    .all(|w| w.partition_by.iter().all(Expr::is_infallible))
            } else {
                let source = child_schema_ref(child_schemas, 0, input);
                window_exprs.iter().all(|w| {
                    w.partition_by
                        .iter()
                        .all(|e| expr_is_infallible(e, Some(&source)))
                })
            }
        }
        LogicalPlan::CteRef { id, schema } => cte_ok(*id, schema),
        _ => false,
    }
}

pub(crate) fn node_is_infallible(plan: &LogicalPlan, scope: &Scope) -> bool {
    node_infallible_inner(plan, false, None, |id, schema| {
        scope.get(&id).is_some_and(|p| {
            p.infallible && p.schema.as_deref().is_some_and(|s| safe_replay(s, schema))
        })
    })
}

pub(crate) fn node_is_infallible_with_schemas(
    plan: &LogicalPlan,
    scope: &Scope,
    child_schemas: &[Arc<Schema>],
) -> bool {
    let cte_ok = |id, schema: &Schema| {
        scope.get(&id).is_some_and(|p| {
            p.infallible && p.schema.as_deref().is_some_and(|s| safe_replay(s, schema))
        })
    };
    match child_schemas {
        [] => node_infallible_inner(plan, false, Some(&[]), cte_ok),
        [s0] => node_infallible_inner(plan, false, Some(&[s0.as_ref()]), cte_ok),
        [s0, s1] => node_infallible_inner(plan, false, Some(&[s0.as_ref(), s1.as_ref()]), cte_ok),
        _ => {
            let refs: Vec<&Schema> = child_schemas.iter().map(Arc::as_ref).collect();
            node_infallible_inner(plan, false, Some(&refs), cte_ok)
        }
    }
}

pub(crate) fn node_is_structurally_infallible(plan: &LogicalPlan, cte_safe: &SafeCtes) -> bool {
    node_infallible_inner(plan, true, None, |id, schema| {
        cte_safe.get(&id).is_some_and(|p| safe_replay(p, schema))
    })
}

pub(crate) fn node_is_structurally_infallible_with_schemas(
    plan: &LogicalPlan,
    cte_safe: &SafeCtes,
    child_schemas: &[Arc<Schema>],
) -> bool {
    let cte_ok = |id, schema: &Schema| cte_safe.get(&id).is_some_and(|p| safe_replay(p, schema));
    match child_schemas {
        [] => node_infallible_inner(plan, true, Some(&[]), cte_ok),
        [s0] => node_infallible_inner(plan, true, Some(&[s0.as_ref()]), cte_ok),
        [s0, s1] => node_infallible_inner(plan, true, Some(&[s0.as_ref(), s1.as_ref()]), cte_ok),
        _ => {
            let refs: Vec<&Schema> = child_schemas.iter().map(Arc::as_ref).collect();
            node_infallible_inner(plan, true, Some(&refs), cte_ok)
        }
    }
}

fn node_infallible_with_memo_children(
    plan: &LogicalPlan,
    id: PlanId,
    structural: bool,
    memo: &PlanMemo,
) -> bool {
    let needs_schemas = match plan {
        LogicalPlan::Join { condition, .. } => condition.is_some(),
        LogicalPlan::Filter { .. } | LogicalPlan::Project { .. } => !structural,
        LogicalPlan::Aggregate { .. } | LogicalPlan::Window { .. } => true,
        _ => false,
    };
    if !needs_schemas {
        return node_infallible_inner(plan, structural, None, |_, _| false);
    }
    let child_ids = memo.child_ids_of(id);
    match child_ids {
        [c0] => {
            let s0 = memo.schema_of(*c0);
            node_infallible_inner(plan, structural, Some(&[s0.as_ref()]), |_, _| false)
        }
        [c0, c1] => {
            let s0 = memo.schema_of(*c0);
            let s1 = memo.schema_of(*c1);
            node_infallible_inner(
                plan,
                structural,
                Some(&[s0.as_ref(), s1.as_ref()]),
                |_, _| false,
            )
        }
        _ => {
            let arcs: Vec<Arc<Schema>> = child_ids.iter().map(|&cid| memo.schema_of(cid)).collect();
            let refs: Vec<&Schema> = arcs.iter().map(Arc::as_ref).collect();
            node_infallible_inner(plan, structural, Some(&refs), |_, _| false)
        }
    }
}

/// Memoized semantic infallibility check cached in [`PlanMemo`] across all optimizer passes.
#[stacksafe::stacksafe]
pub(crate) fn plan_is_infallible_memo(
    plan: &LogicalPlan,
    id: PlanId,
    scope: ScopeId,
    env: &CteEnv<'_>,
    memo: &mut PlanMemo,
) -> bool {
    if let Some(cached) = memo.get_bool_fact(id, scope, FACT_INFALLIBLE) {
        return cached;
    }
    let result = match plan {
        LogicalPlan::WithCtes { ctes, body } => {
            let child_ids: Vec<PlanId> = memo.child_ids_of(id).to_vec();
            let mut cur_scope = scope;
            let mut safe = true;
            let mut def_meta: Vec<(u64, PlanId, ScopeId)> = Vec::with_capacity(ctes.len());
            for (i, def) in ctes.iter().enumerate() {
                let def_scope = memo.mask_scope(cur_scope, def.id);
                let def_id = child_ids[i];
                let prev_defs: Vec<_> = ctes[..i]
                    .iter()
                    .zip(&def_meta)
                    .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                    .collect();
                let child_env = CteEnv::push_defs(env, prev_defs);
                let def_safe =
                    plan_is_infallible_memo(&def.plan, def_id, def_scope, &child_env, memo);
                safe &= def_safe;
                cur_scope = memo.extend_scope(cur_scope, def.id, def_id, def_scope);
                def_meta.push((def.id, def_id, def_scope));
            }
            let all_defs: Vec<_> = ctes
                .iter()
                .zip(&def_meta)
                .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                .collect();
            let body_env = CteEnv::push_defs(env, all_defs);
            let body_id = child_ids[ctes.len()];
            safe && plan_is_infallible_memo(body, body_id, cur_scope, &body_env, memo)
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            if let Some((def_plan_id, def_scope)) = memo.resolve_cte(scope, *cte_id) {
                let producer_safe = if let Some(cached) =
                    memo.get_bool_fact(def_plan_id, def_scope, FACT_INFALLIBLE)
                {
                    cached
                } else if let Some((def_plan, def_env)) = env.resolve(def_plan_id, def_scope) {
                    plan_is_infallible_memo(def_plan, def_plan_id, def_scope, def_env, memo)
                } else {
                    false
                };
                producer_safe && safe_replay(&memo.schema_of(def_plan_id), schema)
            } else {
                false
            }
        }
        _ => {
            let mut node_ok = node_infallible_with_memo_children(plan, id, false, memo);
            if node_ok {
                let child_ids: Vec<PlanId> = memo.child_ids_of(id).to_vec();
                for (child, &cid) in plan.children().into_iter().zip(&child_ids) {
                    if !plan_is_infallible_memo(child, cid, scope, env, memo) {
                        node_ok = false;
                        break;
                    }
                }
            }
            node_ok
        }
    };
    memo.set_bool_fact(id, scope, FACT_INFALLIBLE, result);
    result
}

/// Memoized structural infallibility check cached in [`PlanMemo`] across all optimizer passes.
#[stacksafe::stacksafe]
pub(crate) fn plan_is_structurally_infallible_memo(
    plan: &LogicalPlan,
    id: PlanId,
    scope: ScopeId,
    env: &CteEnv<'_>,
    memo: &mut PlanMemo,
) -> bool {
    if let Some(cached) = memo.get_bool_fact(id, scope, FACT_STRUCT_INFALLIBLE) {
        return cached;
    }
    let result = match plan {
        LogicalPlan::WithCtes { ctes, body } => {
            let child_ids: Vec<PlanId> = memo.child_ids_of(id).to_vec();
            let mut cur_scope = scope;
            let mut safe = true;
            let mut def_meta: Vec<(u64, PlanId, ScopeId)> = Vec::with_capacity(ctes.len());
            for (i, def) in ctes.iter().enumerate() {
                let def_scope = memo.mask_scope(cur_scope, def.id);
                let def_id = child_ids[i];
                let prev_defs: Vec<_> = ctes[..i]
                    .iter()
                    .zip(&def_meta)
                    .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                    .collect();
                let child_env = CteEnv::push_defs(env, prev_defs);
                let def_safe = plan_is_structurally_infallible_memo(
                    &def.plan, def_id, def_scope, &child_env, memo,
                );
                safe &= def_safe;
                cur_scope = memo.extend_scope(cur_scope, def.id, def_id, def_scope);
                def_meta.push((def.id, def_id, def_scope));
            }
            let all_defs: Vec<_> = ctes
                .iter()
                .zip(&def_meta)
                .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                .collect();
            let body_env = CteEnv::push_defs(env, all_defs);
            let body_id = child_ids[ctes.len()];
            safe && plan_is_structurally_infallible_memo(body, body_id, cur_scope, &body_env, memo)
        }
        LogicalPlan::CteRef { id: cte_id, schema } => {
            if let Some((def_plan_id, def_scope)) = memo.resolve_cte(scope, *cte_id) {
                let producer_safe = if let Some(cached) =
                    memo.get_bool_fact(def_plan_id, def_scope, FACT_STRUCT_INFALLIBLE)
                {
                    cached
                } else if let Some((def_plan, def_env)) = env.resolve(def_plan_id, def_scope) {
                    plan_is_structurally_infallible_memo(
                        def_plan,
                        def_plan_id,
                        def_scope,
                        def_env,
                        memo,
                    )
                } else {
                    false
                };
                producer_safe && safe_replay(&memo.schema_of(def_plan_id), schema)
            } else {
                false
            }
        }
        _ => {
            let mut node_ok = node_infallible_with_memo_children(plan, id, true, memo);
            if node_ok {
                let child_ids: Vec<PlanId> = memo.child_ids_of(id).to_vec();
                for (child, &cid) in plan.children().into_iter().zip(&child_ids) {
                    if !plan_is_structurally_infallible_memo(child, cid, scope, env, memo) {
                        node_ok = false;
                        break;
                    }
                }
            }
            node_ok
        }
    };
    memo.set_bool_fact(id, scope, FACT_STRUCT_INFALLIBLE, result);
    result
}

fn node_is_infallible_bool(plan: &LogicalPlan, cte_safe: &SafeCtes) -> bool {
    node_infallible_inner(plan, false, None, |id, schema| {
        cte_safe.get(&id).is_some_and(|p| safe_replay(p, schema))
    })
}

#[stacksafe::stacksafe]
pub(crate) fn plan_is_structurally_infallible(plan: &LogicalPlan, cte_safe: &mut SafeCtes) -> bool {
    if let LogicalPlan::WithCtes { ctes, body } = plan {
        let mut undo = Vec::with_capacity(ctes.len());
        let mut safe = true;
        for def in ctes {
            let prev = cte_safe.remove(&def.id);
            undo.push((def.id, prev));
            let def_safe = plan_is_structurally_infallible(&def.plan, cte_safe);
            safe &= def_safe;
            if def_safe {
                cte_safe.insert(def.id, Arc::new(def.plan.schema()));
            }
        }
        let body_safe = plan_is_structurally_infallible(body, cte_safe);
        restore_scope(cte_safe, undo);
        return safe && body_safe;
    }
    node_is_structurally_infallible(plan, cte_safe)
        && plan
            .children()
            .into_iter()
            .all(|child| plan_is_structurally_infallible(child, cte_safe))
}

#[stacksafe::stacksafe]
pub(crate) fn plan_is_infallible_in_scope_mut(plan: &LogicalPlan, scope: &mut Scope) -> bool {
    if matches!(plan, LogicalPlan::WithCtes { .. }) {
        return LogicalProperties::in_scope_mut(plan, scope).infallible;
    }
    node_is_infallible(plan, scope)
        && plan
            .children()
            .into_iter()
            .all(|child| plan_is_infallible_in_scope_mut(child, scope))
}

pub(crate) fn derive_node_props(
    plan: &LogicalPlan,
    scope: &Scope,
    child_props: Vec<LogicalProperties>,
) -> LogicalProperties {
    if let LogicalPlan::CteRef { id, schema } = plan {
        return scope
            .get(id)
            .unwrap_or(&LogicalProperties::default())
            .for_cte_consumer(schema);
    }
    LogicalProperties::from_children(plan, child_props)
}

pub(crate) fn derive_node_props_with_output_schema(
    plan: &LogicalPlan,
    scope: &Scope,
    child_props: Vec<LogicalProperties>,
    child_schemas: &[Arc<Schema>],
    out_schema: Option<Arc<Schema>>,
) -> LogicalProperties {
    if matches!(plan, LogicalPlan::CteRef { .. }) {
        return derive_node_props(plan, scope, child_props);
    }
    let call = |refs: &[&Schema]| match out_schema {
        Some(schema) => {
            LogicalProperties::from_children_with_output_schema(plan, child_props, refs, schema)
        }
        None => LogicalProperties::from_children_with_schemas(plan, child_props, refs),
    };
    match child_schemas {
        [] => call(&[]),
        [s0] => call(&[s0.as_ref()]),
        [s0, s1] => call(&[s0.as_ref(), s1.as_ref()]),
        _ => {
            let refs: Vec<&Schema> = child_schemas.iter().map(Arc::as_ref).collect();
            call(&refs)
        }
    }
}

/// Two-pass O(N) analysis precomputing which CTE definitions in each `WithCtes`
/// node are reachable from the preserved side of a fallible outer/semi/anti/ASOF join,
/// plus precomputed per-node infallibility keyed by stable heap address.
pub struct CteBlockAnalysis {
    blocked_by_with: HashMap<usize, HashSet<u64>>,
    node_safe: HashMap<usize, bool>,
    cross_eq_cache: HashMap<usize, HashMap<[usize; 4], bool>>,
    pub(crate) bounds: BoundsCache,
    schema_lens: HashMap<usize, usize>,
}

impl CteBlockAnalysis {
    pub fn analyze(root: &LogicalPlan) -> Self {
        #[stacksafe::stacksafe]
        fn pass1_safe(
            plan: &LogicalPlan,
            in_subquery: bool,
            cte_safe: &mut SafeCtes,
            node_safe: &mut HashMap<usize, bool>,
            subquery_nodes: &mut Vec<usize>,
        ) -> bool {
            let ptr = plan as *const LogicalPlan as usize;
            if in_subquery {
                subquery_nodes.push(ptr);
            }
            if let LogicalPlan::WithCtes { ctes, body } = plan {
                let mut undo = Vec::with_capacity(ctes.len());
                let mut safe = true;
                for def in ctes {
                    let prev = cte_safe.remove(&def.id);
                    undo.push((def.id, prev));
                    let def_safe =
                        pass1_safe(&def.plan, in_subquery, cte_safe, node_safe, subquery_nodes);
                    safe &= def_safe;
                    if def_safe {
                        cte_safe.insert(def.id, Arc::new(def.plan.schema()));
                    }
                }
                let body_safe = pass1_safe(body, in_subquery, cte_safe, node_safe, subquery_nodes);
                restore_scope(cte_safe, undo);
                let total = safe && body_safe;
                node_safe.insert(ptr, total);
                return total;
            }
            crate::rules::cte::visit_direct_subqueries(plan, &mut |sub| {
                pass1_safe(sub, true, cte_safe, node_safe, subquery_nodes);
            });
            let mut children_safe = true;
            for child in plan.children() {
                children_safe &=
                    pass1_safe(child, in_subquery, cte_safe, node_safe, subquery_nodes);
            }
            let total = children_safe && node_is_infallible_bool(plan, cte_safe);
            node_safe.insert(ptr, total);
            total
        }

        #[stacksafe::stacksafe]
        fn pass2_mark(
            plan: &LogicalPlan,
            in_subquery: bool,
            blocked: bool,
            node_safe: &HashMap<usize, bool>,
            owner_of: &mut HashMap<u64, usize>,
            blocked_by_with: &mut HashMap<usize, HashSet<u64>>,
            subquery_ctes: &mut Vec<usize>,
        ) {
            if let LogicalPlan::WithCtes { ctes, body } = plan {
                let with_ptr = ctes.as_ptr() as usize;
                if in_subquery {
                    subquery_ctes.push(with_ptr);
                }
                blocked_by_with.entry(with_ptr).or_default();
                let mut undo = Vec::with_capacity(ctes.len());
                for def in ctes {
                    let prev = owner_of.insert(def.id, with_ptr);
                    undo.push((def.id, prev));
                }
                pass2_mark(
                    body,
                    in_subquery,
                    blocked,
                    node_safe,
                    owner_of,
                    blocked_by_with,
                    subquery_ctes,
                );
                for (def, (id, prev)) in ctes.iter().rev().zip(undo.into_iter().rev()) {
                    match prev {
                        Some(owner) => {
                            owner_of.insert(id, owner);
                        }
                        None => {
                            owner_of.remove(&id);
                        }
                    }
                    let def_blocked = blocked
                        || blocked_by_with
                            .get(&with_ptr)
                            .is_some_and(|s| s.contains(&def.id));
                    pass2_mark(
                        &def.plan,
                        in_subquery,
                        def_blocked,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                }
                return;
            }
            crate::rules::cte::visit_direct_subqueries(plan, &mut |sub| {
                pass2_mark(
                    sub,
                    true,
                    blocked,
                    node_safe,
                    owner_of,
                    blocked_by_with,
                    subquery_ctes,
                );
            });
            if let LogicalPlan::CteRef { id, .. } = plan {
                if blocked
                    && let Some(&owner) = owner_of.get(id)
                    && let Some(set) = blocked_by_with.get_mut(&owner)
                {
                    set.insert(*id);
                }
                return;
            }
            let safe_of = |child: &LogicalPlan| {
                node_safe
                    .get(&(child as *const LogicalPlan as usize))
                    .copied()
                    .unwrap_or(false)
            };
            match plan {
                LogicalPlan::Join {
                    kind:
                        goose_ir::JoinKind::Regular(JoinType::Left | JoinType::LeftAnti)
                        | goose_ir::JoinKind::Asof(_),
                    left,
                    right,
                    ..
                } => {
                    let right_safe = safe_of(right);
                    pass2_mark(
                        right,
                        in_subquery,
                        blocked,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                    pass2_mark(
                        left,
                        in_subquery,
                        blocked || !right_safe,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                }
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::Right),
                    left,
                    right,
                    ..
                } => {
                    let left_safe = safe_of(left);
                    pass2_mark(
                        left,
                        in_subquery,
                        blocked,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                    pass2_mark(
                        right,
                        in_subquery,
                        blocked || !left_safe,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                }
                LogicalPlan::Join { left, right, .. } => {
                    let left_safe = safe_of(left);
                    let right_safe = safe_of(right);
                    pass2_mark(
                        left,
                        in_subquery,
                        blocked || !right_safe,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                    pass2_mark(
                        right,
                        in_subquery,
                        blocked || !left_safe,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                }
                _ => {
                    for child in plan.children() {
                        pass2_mark(
                            child,
                            in_subquery,
                            blocked,
                            node_safe,
                            owner_of,
                            blocked_by_with,
                            subquery_ctes,
                        );
                    }
                }
            }
        }

        let mut cte_safe = HashMap::new();
        let mut node_safe = HashMap::new();
        let mut subquery_nodes = Vec::new();
        pass1_safe(
            root,
            false,
            &mut cte_safe,
            &mut node_safe,
            &mut subquery_nodes,
        );
        let mut owner_of = HashMap::new();
        let mut blocked_by_with = HashMap::new();
        let mut subquery_ctes = Vec::new();
        pass2_mark(
            root,
            false,
            false,
            &node_safe,
            &mut owner_of,
            &mut blocked_by_with,
            &mut subquery_ctes,
        );
        for ptr in subquery_nodes {
            node_safe.remove(&ptr);
        }
        for with_ptr in subquery_ctes {
            blocked_by_with.remove(&with_ptr);
        }
        Self {
            blocked_by_with,
            node_safe,
            cross_eq_cache: HashMap::new(),
            bounds: BoundsCache::default(),
            schema_lens: HashMap::new(),
        }
    }

    /// Lightweight memo-backed analysis: skips `pass1_safe` completely (infallibility comes from
    /// `PlanMemo::bool_facts`) and skips `pass2_mark` entirely when the plan contains no CTEs.
    pub fn analyze_with_memo(root: &LogicalPlan, root_id: PlanId, memo: &mut PlanMemo) -> Self {
        let features = memo.features_of(root_id);
        if !features.intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER)) {
            return Self {
                blocked_by_with: HashMap::new(),
                node_safe: HashMap::new(),
                cross_eq_cache: HashMap::new(),
                bounds: BoundsCache::default(),
                schema_lens: HashMap::new(),
            };
        }
        #[stacksafe::stacksafe]
        #[expect(
            clippy::too_many_arguments,
            reason = "Memoized CTE-blocking pass threads scope, CteEnv, and PlanMemo"
        )]
        fn pass2_mark_memo(
            plan: &LogicalPlan,
            id: PlanId,
            scope: ScopeId,
            env: &CteEnv<'_>,
            in_subquery: bool,
            blocked: bool,
            owner_of: &mut HashMap<u64, usize>,
            blocked_by_with: &mut HashMap<usize, HashSet<u64>>,
            subquery_ctes: &mut Vec<usize>,
            memo: &mut PlanMemo,
        ) {
            let features = memo.features_of(id);
            if !features
                .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
            {
                return;
            }
            let child_ids: Vec<PlanId> = memo.child_ids_of(id).to_vec();
            if let LogicalPlan::WithCtes { ctes, body } = plan {
                let with_ptr = ctes.as_ptr() as usize;
                if in_subquery {
                    subquery_ctes.push(with_ptr);
                }
                blocked_by_with.entry(with_ptr).or_default();
                let mut undo = Vec::with_capacity(ctes.len());
                let mut cur_scope = scope;
                let mut def_meta = Vec::with_capacity(ctes.len());
                for (i, def) in ctes.iter().enumerate() {
                    let prev = owner_of.insert(def.id, with_ptr);
                    undo.push((def.id, prev));
                    let def_scope = memo.mask_scope(cur_scope, def.id);
                    let def_id = child_ids[i];
                    cur_scope = memo.extend_scope(cur_scope, def.id, def_id, def_scope);
                    def_meta.push((def.id, def_id, def_scope));
                }
                let all_defs: Vec<_> = ctes
                    .iter()
                    .zip(&def_meta)
                    .map(|(d, &(cid, pid, sid))| (cid, pid, sid, &d.plan))
                    .collect();
                let body_env = CteEnv::push_defs(env, all_defs);
                let body_id = child_ids[ctes.len()];
                pass2_mark_memo(
                    body,
                    body_id,
                    cur_scope,
                    &body_env,
                    in_subquery,
                    blocked,
                    owner_of,
                    blocked_by_with,
                    subquery_ctes,
                    memo,
                );
                for ((i, def), (cid, prev)) in ctes.iter().enumerate().zip(undo).rev() {
                    match prev {
                        Some(owner) => {
                            owner_of.insert(cid, owner);
                        }
                        None => {
                            owner_of.remove(&cid);
                        }
                    }
                    let def_blocked = blocked
                        || blocked_by_with
                            .get(&with_ptr)
                            .is_some_and(|s| s.contains(&def.id));
                    let (_, def_id, def_scope) = def_meta[i];
                    let prev_defs: Vec<_> = ctes[..i]
                        .iter()
                        .zip(&def_meta[..i])
                        .map(|(d, &(id0, pid0, sid0))| (id0, pid0, sid0, &d.plan))
                        .collect();
                    let child_env = CteEnv::push_defs(env, prev_defs);
                    pass2_mark_memo(
                        &def.plan,
                        def_id,
                        def_scope,
                        &child_env,
                        in_subquery,
                        def_blocked,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                        memo,
                    );
                }
                return;
            }
            if features.intersects(PlanFeatures::HAS_SUBQUERY_OR_OUTER) {
                crate::rules::cte::visit_direct_subqueries(plan, &mut |sub| {
                    let sub_id = memo.intern(sub);
                    pass2_mark_memo(
                        sub,
                        sub_id,
                        scope,
                        env,
                        true,
                        blocked,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                        memo,
                    );
                });
            }
            if let LogicalPlan::CteRef { id: cte_id, .. } = plan {
                if blocked
                    && let Some(&owner) = owner_of.get(cte_id)
                    && let Some(set) = blocked_by_with.get_mut(&owner)
                {
                    set.insert(*cte_id);
                }
                return;
            }
            match plan {
                LogicalPlan::Join {
                    kind:
                        goose_ir::JoinKind::Regular(JoinType::Left | JoinType::LeftAnti)
                        | goose_ir::JoinKind::Asof(_),
                    left,
                    right,
                    ..
                } => {
                    let right_safe = plan_is_infallible_memo(right, child_ids[1], scope, env, memo);
                    pass2_mark_memo(
                        right,
                        child_ids[1],
                        scope,
                        env,
                        in_subquery,
                        blocked,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                        memo,
                    );
                    pass2_mark_memo(
                        left,
                        child_ids[0],
                        scope,
                        env,
                        in_subquery,
                        blocked || !right_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                        memo,
                    );
                }
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::Right),
                    left,
                    right,
                    ..
                } => {
                    let left_safe = plan_is_infallible_memo(left, child_ids[0], scope, env, memo);
                    pass2_mark_memo(
                        left,
                        child_ids[0],
                        scope,
                        env,
                        in_subquery,
                        blocked,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                        memo,
                    );
                    pass2_mark_memo(
                        right,
                        child_ids[1],
                        scope,
                        env,
                        in_subquery,
                        blocked || !left_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                        memo,
                    );
                }
                LogicalPlan::Join { left, right, .. } => {
                    let left_safe = plan_is_infallible_memo(left, child_ids[0], scope, env, memo);
                    let right_safe = plan_is_infallible_memo(right, child_ids[1], scope, env, memo);
                    pass2_mark_memo(
                        left,
                        child_ids[0],
                        scope,
                        env,
                        in_subquery,
                        blocked || !right_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                        memo,
                    );
                    pass2_mark_memo(
                        right,
                        child_ids[1],
                        scope,
                        env,
                        in_subquery,
                        blocked || !left_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                        memo,
                    );
                }
                _ => {
                    for (child, &cid) in plan.children().into_iter().zip(&child_ids) {
                        pass2_mark_memo(
                            child,
                            cid,
                            scope,
                            env,
                            in_subquery,
                            blocked,
                            owner_of,
                            blocked_by_with,
                            subquery_ctes,
                            memo,
                        );
                    }
                }
            }
        }
        let mut owner_of = HashMap::new();
        let mut blocked_by_with = HashMap::new();
        let mut subquery_ctes = Vec::new();
        let empty_env = CteEnv::empty();
        pass2_mark_memo(
            root,
            root_id,
            ScopeId::EMPTY,
            &empty_env,
            false,
            false,
            &mut owner_of,
            &mut blocked_by_with,
            &mut subquery_ctes,
            memo,
        );
        for with_ptr in subquery_ctes {
            blocked_by_with.remove(&with_ptr);
        }
        Self {
            blocked_by_with,
            node_safe: HashMap::new(),
            cross_eq_cache: HashMap::new(),
            bounds: BoundsCache::default(),
            schema_lens: HashMap::new(),
        }
    }

    pub(crate) fn is_blocked(&self, with_ptr: usize, cte_id: u64) -> bool {
        self.blocked_by_with
            .get(&with_ptr)
            .is_none_or(|set| set.contains(&cte_id))
    }

    pub(crate) fn forget_with_ctes(&mut self, with_ptr: usize) {
        self.blocked_by_with.remove(&with_ptr);
    }

    pub(crate) fn is_box_safe(&self, plan: &LogicalPlan) -> bool {
        self.node_safe
            .get(&(plan as *const LogicalPlan as usize))
            .copied()
            .unwrap_or(false)
    }

    pub fn get_cross_eq(&self, ptr: usize, spans: &[usize; 4]) -> Option<bool> {
        self.cross_eq_cache.get(&ptr)?.get(spans).copied()
    }

    pub(crate) fn set_cross_eq(&mut self, ptr: usize, spans: [usize; 4], val: bool) {
        self.cross_eq_cache
            .entry(ptr)
            .or_default()
            .insert(spans, val);
    }

    #[stacksafe::stacksafe]
    pub(crate) fn cached_schema_len(&mut self, plan: &LogicalPlan) -> usize {
        let ptr = plan as *const LogicalPlan as usize;
        if let Some(&len) = self.schema_lens.get(&ptr) {
            return len;
        }
        let len = match plan {
            LogicalPlan::Join { schema, .. }
            | LogicalPlan::Project { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::Union { schema, .. }
            | LogicalPlan::Values { schema, .. }
            | LogicalPlan::Window { schema, .. }
            | LogicalPlan::CteRef { schema, .. } => schema.len(),
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => self.cached_schema_len(input),
            LogicalPlan::WithCtes { body, .. } => self.cached_schema_len(body),
            _ => plan.schema_ref().len(),
        };
        self.schema_lens.insert(ptr, len);
        len
    }

    /// Taking or replacing a node invalidates every proof keyed by its address.
    pub fn forget_node(&mut self, plan: &LogicalPlan) -> Option<bool> {
        let ptr = std::ptr::from_ref(plan) as usize;
        self.schema_lens.remove(&ptr);
        self.bounds.forget_node(ptr);
        #[cfg(feature = "test-utils")]
        TEST_CROSS_INVALIDATE_STEPS.with(|c| c.set(c.get() + 1));
        self.cross_eq_cache.remove(&ptr);
        self.node_safe.remove(&ptr)
    }

    pub(crate) fn set_node_safe(&mut self, plan: &LogicalPlan, safe: bool) {
        self.node_safe
            .insert(plan as *const LogicalPlan as usize, safe);
    }

    pub(crate) fn has_node_safe(&self, plan: &LogicalPlan) -> bool {
        self.node_safe
            .contains_key(&(plan as *const LogicalPlan as usize))
    }

    #[stacksafe::stacksafe]
    pub fn forget_subtree(&mut self, plan: &LogicalPlan) {
        self.forget_node(plan);
        if let LogicalPlan::WithCtes { ctes, .. } = plan {
            self.blocked_by_with.remove(&(ctes.as_ptr() as usize));
        }
        crate::rules::cte::visit_direct_subqueries(plan, &mut |sub| self.forget_subtree(sub));
        for child in plan.children() {
            self.forget_subtree(child);
        }
    }

    #[stacksafe::stacksafe]
    pub fn is_safe_plan(&mut self, plan: &LogicalPlan, scope: &mut Scope) -> bool {
        let ptr = plan as *const LogicalPlan as usize;
        if let Some(&safe) = self.node_safe.get(&ptr) {
            return safe;
        }
        #[cfg(feature = "test-utils")]
        TEST_SAFETY_FALLBACK_NODES.with(|c| c.set(c.get() + 1));
        let safe = if let LogicalPlan::WithCtes { ctes, body } = plan {
            let mut undo = Vec::with_capacity(ctes.len());
            let mut all_safe = true;
            for def in ctes {
                let prev = scope.remove(&def.id);
                undo.push((def.id, prev));
                let def_safe = self.is_safe_plan(&def.plan, scope);
                all_safe &= def_safe;
                let props = LogicalProperties {
                    schema: Some(Arc::new(def.plan.schema())),
                    infallible: def_safe,
                    ..Default::default()
                };
                scope.insert(def.id, props);
            }
            let body_safe = self.is_safe_plan(body, scope);
            restore_scope(scope, undo);
            all_safe && body_safe
        } else if let LogicalPlan::Filter { input, predicate } = plan {
            expr_is_infallible(predicate, Some(&input.schema_ref()))
                && self.is_safe_plan(input, scope)
        } else {
            node_is_infallible(plan, scope)
                && plan
                    .children()
                    .into_iter()
                    .all(|child| self.is_safe_plan(child, scope))
        };
        self.node_safe.insert(ptr, safe);
        safe
    }
}

// ---------------------------------------------------------------------------
// 3. Certified integer column bounds (shared across pushdown & join reorder)
// ---------------------------------------------------------------------------

pub type IntBound = (i128, i128);

/// Bounds enclose non-null values only. Caches misses as well as proofs, and
/// drops a node's entire bucket when a mutable rewrite takes or replaces it.
#[derive(Default)]
pub struct BoundsCache {
    producer_schemas: HashMap<usize, Schema>,
    replay_slots: HashMap<usize, Vec<Option<usize>>>,
    bounds: HashMap<usize, HashMap<usize, Option<IntBound>>>,
    filter_bounds: HashMap<usize, HashMap<usize, IntBound>>,
}

impl BoundsCache {
    pub fn forget_node(&mut self, ptr: usize) {
        self.producer_schemas.remove(&ptr);
        self.replay_slots.remove(&ptr);
        self.bounds.remove(&ptr);
        self.filter_bounds.remove(&ptr);
    }

    #[cfg(feature = "test-utils")]
    pub fn cached_slot_count(&self) -> usize {
        self.bounds.values().map(HashMap::len).sum()
    }
}

/// Read-only scoped view over a `BoundsCache` for immutable region walks such as join reorder.
pub struct BoundLookup<'a> {
    stats: Option<&'a dyn StatisticsProvider>,
    ctes: &'a HashMap<u64, &'a LogicalPlan>,
    cache: RefCell<BoundsCache>,
}

impl<'a> BoundLookup<'a> {
    pub fn new(
        stats: Option<&'a dyn StatisticsProvider>,
        ctes: &'a HashMap<u64, &'a LogicalPlan>,
    ) -> Self {
        Self {
            stats,
            ctes,
            cache: RefCell::default(),
        }
    }

    pub fn column(&self, plan: &LogicalPlan, slot: usize) -> Option<NumericBound> {
        column_bounds(
            plan,
            slot,
            self.ctes,
            self.stats,
            &mut self.cache.borrow_mut(),
        )
        .map(|(lo, hi)| NumericBound::Integer(lo, hi))
    }

    #[cfg(feature = "test-utils")]
    pub fn cached_slot_count(&self) -> usize {
        self.cache.borrow().cached_slot_count()
    }
}

fn filter_slot_restriction(
    plan_ptr: usize,
    predicate: &Expr,
    input: &LogicalPlan,
    index: usize,
    cache: &mut BoundsCache,
) -> Option<IntBound> {
    cache
        .filter_bounds
        .entry(plan_ptr)
        .or_insert_with(|| {
            #[cfg(feature = "test-utils")]
            TEST_FILTER_SCHEMA_LOADS.with(|c| c.set(c.get() + 1));
            let schema_cow = input.schema_ref();
            let schema = schema_cow.as_ref();
            let mut terms = Vec::new();
            let mut stack = vec![predicate];
            while let Some(e) = stack.pop() {
                match unalias(e) {
                    Expr::BinaryExpr {
                        left,
                        op: BinaryOp::And,
                        right,
                        ..
                    } => {
                        stack.push(right);
                        stack.push(left);
                    }
                    leaf => terms.push(leaf),
                }
            }
            let fast_index =
                (terms.len() > 8 && schema.len() > 16).then(|| SchemaSlotIndex::new(schema));
            let mut slot_hulls: HashMap<usize, IntBound> = HashMap::new();
            for term in terms {
                #[cfg(feature = "test-utils")]
                TEST_FILTER_CONJUNCTS_EXAMINED.with(|c| c.set(c.get() + 1));
                let resolved = if let Some(idx) = &fast_index {
                    let Some(col_slot) = single_slot(term, |e| idx.unique_slot(e)) else {
                        continue;
                    };
                    let field = schema.field(col_slot);
                    if !field.data_type.is_integer() {
                        continue;
                    }
                    let mini = Schema::new(vec![field.clone()]);
                    ProvenDomain::from_predicate(term, &mini).map(|(_, d)| (col_slot, d))
                } else {
                    ProvenDomain::from_predicate(term, schema)
                };
                let Some((col_slot, domain)) = resolved else {
                    continue;
                };
                #[cfg(feature = "test-utils")]
                TEST_FILTER_RANGE_WORK.with(|c| c.set(c.get() + 1));
                if let Some(NumericBound::Integer(lo, hi)) = domain.to_numeric_bound() {
                    slot_hulls
                        .entry(col_slot)
                        .and_modify(|(cur_lo, cur_hi)| {
                            *cur_lo = (*cur_lo).max(lo);
                            *cur_hi = (*cur_hi).min(hi);
                        })
                        .or_insert((lo, hi));
                }
            }
            slot_hulls.retain(|_, (lo, hi)| lo <= hi);
            slot_hulls
        })
        .get(&index)
        .copied()
}

pub(crate) fn expr_bounds(
    expr: &Expr,
    input: &LogicalPlan,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    cache: &mut BoundsCache,
) -> Option<IntBound> {
    let cell = RefCell::new(cache);
    match expr_numeric_bound(expr, &input.schema_ref(), false, &|col_slot| {
        column_bounds(input, col_slot, definitions, stats, &mut cell.borrow_mut())
            .map(|(lo, hi)| NumericBound::Integer(lo, hi))
    })? {
        NumericBound::Integer(lo, hi) => Some((lo, hi)),
        NumericBound::Decimal(..) => None,
    }
}

#[stacksafe::stacksafe]
pub fn column_bounds(
    plan: &LogicalPlan,
    index: usize,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    cache: &mut BoundsCache,
) -> Option<IntBound> {
    let ptr = std::ptr::from_ref(plan) as usize;
    let bucket = cache.bounds.entry(ptr).or_default();
    if let Some(&cached) = bucket.get(&index) {
        return cached;
    }
    #[cfg(feature = "test-utils")]
    {
        TEST_COLUMN_BOUNDS_COMPUTES.with(|c| c.set(c.get() + 1));
        if bucket.is_empty() {
            TEST_EXACT_PROPS_NODES.with(|c| c.set(c.get() + 1));
        }
    }
    bucket.insert(index, None);
    let result =
        exact_column_bound(plan, index, definitions, stats, cache).filter(|(lo, hi)| lo <= hi);
    cache.bounds.get_mut(&ptr)?.insert(index, result);
    result
}

fn intersect_bounds(a: Option<IntBound>, b: Option<IntBound>) -> Option<IntBound> {
    match (a, b) {
        (Some((a, b)), Some((c, d))) => Some((a.max(c), b.min(d))),
        (a, b) => a.or(b),
    }
}

fn join_source<'a>(
    kind: JoinType,
    left: &'a LogicalPlan,
    right: &'a LogicalPlan,
    index: usize,
) -> Option<(&'a LogicalPlan, usize)> {
    if kind == JoinType::RightSemi {
        return Some((right, index));
    }
    let width = left.schema_ref().len();
    if index < width {
        Some((left, index))
    } else if matches!(
        kind,
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark | JoinType::LeftMarkIn
    ) {
        None
    } else {
        Some((right, index - width))
    }
}

fn exact_column_bound(
    plan: &LogicalPlan,
    index: usize,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    cache: &mut BoundsCache,
) -> Option<IntBound> {
    use LogicalPlan::*;

    #[cfg(feature = "test-utils")]
    TEST_EXACT_SLOTS_EXTRACTED.with(|c| c.set(c.get() + 1));
    let child = |input: &LogicalPlan, i, cache: &mut BoundsCache| {
        column_bounds(input, i, definitions, stats, cache)
    };
    match plan {
        Values { rows, schema } => {
            let ty = &schema.fields.get(index)?.data_type;
            let mut range: Option<IntBound> = None;
            for row in rows {
                let value = row.get(index)?;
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
        TableScan(spec) => {
            // Scan filters are advisory. Only the source can certify a bound.
            let stats = stats?;
            let i = match &spec.projection {
                Some(indices) => *indices.get(index)?,
                None => index,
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
            let (lo, hi) = stats.integer_bounds(&spec.table_name, &field.name)?;
            match checked_integer_bound(lo, hi, &field.data_type)? {
                NumericBound::Integer(lo, hi) => Some((lo, hi)),
                NumericBound::Decimal(..) => None,
            }
        }
        Filter { input, predicate } => {
            let ptr = std::ptr::from_ref(plan) as usize;
            let restriction = filter_slot_restriction(ptr, predicate, input, index, cache);
            intersect_bounds(child(input, index, cache), restriction)
        }
        Project { input, exprs, .. } => {
            let expr = exprs.get(index)?;
            if let Some(i) = slot(unalias(expr), &input.schema_ref()) {
                child(input, i, cache)
            } else {
                expr_bounds(expr, input, definitions, stats, cache)
            }
        }
        Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            ..
        } if default_groups.is_empty() && grouping_sets.is_empty() => {
            if let Some(expr) = group_exprs.get(index) {
                return expr_bounds(expr, input, definitions, stats, cache);
            }
            let Expr::Aggregate { func, args, .. } =
                unalias(aggr_exprs.get(index - group_exprs.len())?)
            else {
                return None;
            };
            match (func, args.as_slice()) {
                (goose_ir::AggFunc::Min | goose_ir::AggFunc::Max, [arg]) => {
                    expr_bounds(arg, input, definitions, stats, cache)
                }
                (goose_ir::AggFunc::Count, _) => Some((0, row_bound(input, stats)?)),
                _ => None,
            }
        }
        Window {
            input,
            window_exprs,
            partition_limit,
            ..
        } => {
            let inputs = input.schema_ref().len();
            if index < inputs {
                return child(input, index, cache);
            }
            let func = window_exprs.get(index - inputs)?.func;
            if func.is_rank() {
                let limit = partition_limit
                    .filter(|_| goose_ir::WindowExpr::prefix_function(window_exprs) == Some(func));
                let upper = limit
                    .map(|n| n as i128)
                    .or_else(|| row_bound(input, stats))?;
                Some((1, upper))
            } else if func == goose_ir::WindowFunc::Count {
                Some((0, row_bound(input, stats)?))
            } else {
                None
            }
        }
        Sort { input, .. } | Limit { input, .. } => child(input, index, cache),
        Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let join_type = kind.non_asof_join_type()?;
            let (input, i) = join_source(join_type, left, right, index)?;
            let mut bound = child(input, i, cache);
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
                        && l_idx == i
                    {
                        bound = intersect_bounds(bound, child(right, r_idx, cache));
                    }
                }
            }
            bound
        }
        Union { inputs, .. } => {
            let mut inputs = inputs.iter();
            let first = child(inputs.next()?, index, cache)?;
            inputs.try_fold(first, |(lo, hi), branch| {
                let (a, b) = child(branch, index, cache)?;
                Some((lo.min(a), hi.max(b)))
            })
        }
        WithCtes { ctes, body } => {
            let mut local = definitions.clone();
            for def in ctes {
                if local.insert(def.id, &def.plan).is_some() {
                    return None;
                }
            }
            column_bounds(body, index, &local, stats, cache)
        }
        CteRef { id, schema } => {
            let def = *definitions.get(id)?;
            let slots = cache
                .replay_slots
                .entry(std::ptr::from_ref(plan) as usize)
                .or_insert_with(|| {
                    let producer = cache
                        .producer_schemas
                        .entry(std::ptr::from_ref(def) as usize)
                        .or_insert_with(|| def.schema());
                    cte_replay_slots(producer, schema)
                });
            let source = (*slots.get(index)?)?;
            child(def, source, cache)
        }
        _ => None,
    }
}

fn row_bound(input: &LogicalPlan, stats: Option<&dyn StatisticsProvider>) -> Option<i128> {
    let rows = estimate_with_evidence(input, stats, &HashMap::new(), |_| None);
    let limit = rows.output.upper_bound()?;
    (0.0..(1_u64 << 53) as f64)
        .contains(&limit)
        .then_some(limit.ceil() as i128)
}
