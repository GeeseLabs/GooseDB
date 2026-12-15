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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_common::IrError;
use goose_function::expr_is_infallible;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Transformed;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::domain::ProvenDomain;
use goose_ir::plan::validate_default_groups;
use goose_ir::plan::validate_expand_schema;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::expr_proven_numeric_bound;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::properties::sum_bound;
use goose_ir::split_conjunction;
use goose_types::ColumnKey;
use goose_types::DataType;
use goose_types::Schema;
use goose_value::ScalarValue;

pub(super) mod offset;

use super::bindings::ExprKey;
use super::bindings::column_key;
use super::bindings::expr_has_subquery_or_outer;
use super::bindings::map_columns;
use super::bindings::positional_key;
use super::bindings::push_child_filter;
use super::bindings::resolved_col_ref;
use super::bindings::same_physical_expr;
use super::bindings::slot;
use super::bindings::unalias;
use super::bindings::wrap_filter;
use super::disjunction::fold_equalities;
use super::disjunction::scan_bounds;
use super::disjunction::side_predicate_by;
use super::equivalence::Enforced;
use super::equivalence::join_exprs_safe;
use crate::OptimizerRule;

/// Pushes predicates down through `Project`, `SubqueryAlias`, `Aggregate` (group keys only),
/// `Join` (respecting outer-join semantics and extracting equijoin keys), and into
/// `TableScan.filters`.
pub struct PredicatePushdown;

impl OptimizerRule for PredicatePushdown {
    fn name(&self) -> &'static str {
        "PredicatePushdown"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        self.optimize_with_stats(plan, None)
    }

    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), IrError> {
        let mut analysis = super::equivalence::CteBlockAnalysis::analyze(&plan);
        let mut root_scope = HashMap::new();
        let mut structural_scope = HashMap::new();
        let out = push_in_scope(
            plan,
            &mut root_scope,
            &mut structural_scope,
            &HashMap::new(),
            &mut analysis,
            true,
            false,
            None,
            stats,
        )?;
        Ok((out.plan.data, out.plan.transformed))
    }
}

fn push_child_filter_tracked(
    child: &mut LogicalPlan,
    predicates: Vec<Expr>,
    analysis: &mut super::equivalence::CteBlockAnalysis,
) -> bool {
    if predicates.is_empty() {
        return false;
    }
    let old_safe = analysis.forget_node(child);
    let changed = push_child_filter(child, predicates);
    if changed
        && let Some(safe) = old_safe
        && let LogicalPlan::Filter { input, .. } = child
    {
        analysis.set_node_safe(input.as_ref(), safe);
    }
    changed
}

struct PushInScopeOut {
    plan: Transformed<LogicalPlan>,
    safe: bool,
    struct_safe: bool,
    props: Option<LogicalProperties>,
}

#[stacksafe::stacksafe]
#[expect(
    clippy::too_many_arguments,
    reason = "Tracks mutable CTE scopes, O(N) block analysis, and predicate node budget"
)]
fn push_in_scope(
    mut plan: LogicalPlan,
    scope: &mut HashMap<u64, LogicalProperties>,
    structural_scope: &mut super::equivalence::SafeCtes,
    definitions: &HashMap<u64, &LogicalPlan>,
    analysis: &mut super::equivalence::CteBlockAnalysis,
    allow_inverse: bool,
    need_props: bool,
    known_child_nodes: Option<usize>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> Result<PushInScopeOut, IrError> {
    if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
        let with_ptr = ctes.as_ptr() as usize;
        let mut undo = Vec::with_capacity(ctes.len());
        let mut struct_undo = Vec::with_capacity(ctes.len());
        type WithCtesOutcome = (bool, bool, bool, Option<LogicalProperties>);
        let outcome = (|| -> Result<WithCtesOutcome, IrError> {
            // Re-evaluating an outer definition under a shadowed ID could
            // substitute a different producer into its bounds proof.
            let mut definitions = if ctes.iter().any(|def| definitions.contains_key(&def.id)) {
                HashMap::new()
            } else {
                definitions.clone()
            };
            let mut changed = false;
            let mut safe = true;
            let mut struct_safe_all = true;
            for def in ctes.iter_mut() {
                let prev = scope.remove(&def.id);
                undo.push((def.id, prev));
                let sprev = structural_scope.remove(&def.id);
                struct_undo.push((def.id, sprev));
                definitions.remove(&def.id);
                let cte_inv = allow_inverse && !analysis.is_blocked(with_ptr, def.id);
                analysis.forget_node(&def.plan);
                let out = push_in_scope(
                    def.plan.take(),
                    scope,
                    structural_scope,
                    &definitions,
                    analysis,
                    cte_inv,
                    true,
                    None,
                    stats,
                )?;
                safe &= out.safe;
                struct_safe_all &= out.struct_safe;
                def.plan = out.plan.data;
                changed |= out.plan.transformed;
                definitions.insert(def.id, &def.plan);
                let mut props = out.props.expect("producer facts");
                props.infallible |= out.safe;
                if out.struct_safe {
                    structural_scope.insert(def.id, props.schema.clone().expect("producer schema"));
                }
                scope.insert(def.id, props);
            }
            analysis.forget_with_ctes(with_ptr);
            analysis.forget_node(body.as_ref());
            let body_out = push_in_scope(
                body.take(),
                scope,
                structural_scope,
                &definitions,
                analysis,
                allow_inverse,
                need_props,
                known_child_nodes,
                stats,
            )?;
            **body = body_out.plan.data;
            let total_safe = safe && body_out.safe;
            let total_struct_safe = struct_safe_all && body_out.struct_safe;
            let body_props = body_out.props.map(|mut p| {
                p.infallible &= total_safe;
                p
            });
            Ok((
                changed || body_out.plan.transformed,
                total_safe,
                total_struct_safe,
                body_props,
            ))
        })();
        for (id, prev) in undo.into_iter().rev() {
            match prev {
                Some(p) => {
                    scope.insert(id, p);
                }
                None => {
                    scope.remove(&id);
                }
            }
        }
        for (id, prev) in struct_undo.into_iter().rev() {
            match prev {
                Some(v) => {
                    structural_scope.insert(id, v);
                }
                None => {
                    structural_scope.remove(&id);
                }
            }
        }
        let (transformed, safe, struct_safe, props) = outcome?;
        return Ok(PushInScopeOut {
            plan: Transformed {
                data: plan,
                transformed,
            },
            safe,
            struct_safe,
            props,
        });
    }
    let (mut result, mut child_known) = push_node(
        plan,
        scope,
        structural_scope,
        definitions,
        analysis,
        allow_inverse,
        known_child_nodes,
        stats,
    )?;
    if matches!(&result.data, LogicalPlan::WithCtes { .. }) {
        let mut inner = push_in_scope(
            result.data,
            scope,
            structural_scope,
            definitions,
            analysis,
            allow_inverse,
            need_props,
            child_known,
            stats,
        )?;
        inner.plan.transformed |= result.transformed;
        return Ok(inner);
    }
    match &mut result.data {
        LogicalPlan::Join {
            join_type: JoinType::Left | JoinType::LeftAnti,
            left,
            right,
            ..
        }
        | LogicalPlan::AsofJoin { left, right, .. } => {
            analysis.forget_node(right.as_ref());
            let r_out = push_in_scope(
                right.take(),
                scope,
                structural_scope,
                definitions,
                analysis,
                allow_inverse,
                need_props,
                None,
                stats,
            )?;
            **right = r_out.plan.data;
            analysis.forget_node(left.as_ref());
            let l_out = push_in_scope(
                left.take(),
                scope,
                structural_scope,
                definitions,
                analysis,
                allow_inverse && r_out.safe,
                need_props,
                None,
                stats,
            )?;
            **left = l_out.plan.data;
            result.transformed |= l_out.plan.transformed || r_out.plan.transformed;
            let safe = l_out.safe
                && r_out.safe
                && super::equivalence::node_is_infallible(&result.data, scope);
            let struct_safe = l_out.struct_safe
                && r_out.struct_safe
                && super::equivalence::node_is_structurally_infallible(
                    &result.data,
                    structural_scope,
                );
            let props = need_props.then(|| {
                LogicalProperties::from_children(
                    &result.data,
                    vec![
                        l_out.props.expect("left facts"),
                        r_out.props.expect("right facts"),
                    ],
                )
            });
            return Ok(PushInScopeOut {
                plan: result,
                safe,
                struct_safe,
                props,
            });
        }
        LogicalPlan::Join {
            join_type: JoinType::Right,
            left,
            right,
            ..
        } => {
            analysis.forget_node(left.as_ref());
            let l_out = push_in_scope(
                left.take(),
                scope,
                structural_scope,
                definitions,
                analysis,
                allow_inverse,
                need_props,
                None,
                stats,
            )?;
            **left = l_out.plan.data;
            analysis.forget_node(right.as_ref());
            let r_out = push_in_scope(
                right.take(),
                scope,
                structural_scope,
                definitions,
                analysis,
                allow_inverse && l_out.safe,
                need_props,
                None,
                stats,
            )?;
            **right = r_out.plan.data;
            result.transformed |= l_out.plan.transformed || r_out.plan.transformed;
            let safe = l_out.safe
                && r_out.safe
                && super::equivalence::node_is_infallible(&result.data, scope);
            let struct_safe = l_out.struct_safe
                && r_out.struct_safe
                && super::equivalence::node_is_structurally_infallible(
                    &result.data,
                    structural_scope,
                );
            let props = need_props.then(|| {
                LogicalProperties::from_children(
                    &result.data,
                    vec![
                        l_out.props.expect("left facts"),
                        r_out.props.expect("right facts"),
                    ],
                )
            });
            return Ok(PushInScopeOut {
                plan: result,
                safe,
                struct_safe,
                props,
            });
        }
        LogicalPlan::Join { left, right, .. } => {
            let l_safe_pre = analysis.is_safe_plan(left, scope);
            let r_safe_pre = analysis.is_safe_plan(right, scope);
            analysis.forget_node(left.as_ref());
            let l_out = push_in_scope(
                left.take(),
                scope,
                structural_scope,
                definitions,
                analysis,
                allow_inverse && r_safe_pre,
                need_props,
                None,
                stats,
            )?;
            **left = l_out.plan.data;
            analysis.forget_node(right.as_ref());
            let r_out = push_in_scope(
                right.take(),
                scope,
                structural_scope,
                definitions,
                analysis,
                allow_inverse && l_safe_pre,
                need_props,
                None,
                stats,
            )?;
            **right = r_out.plan.data;
            result.transformed |= l_out.plan.transformed || r_out.plan.transformed;
            let safe = l_out.safe
                && r_out.safe
                && super::equivalence::node_is_infallible(&result.data, scope);
            let struct_safe = l_out.struct_safe
                && r_out.struct_safe
                && super::equivalence::node_is_structurally_infallible(
                    &result.data,
                    structural_scope,
                );
            let props = need_props.then(|| {
                LogicalProperties::from_children(
                    &result.data,
                    vec![
                        l_out.props.expect("left facts"),
                        r_out.props.expect("right facts"),
                    ],
                )
            });
            return Ok(PushInScopeOut {
                plan: result,
                safe,
                struct_safe,
                props,
            });
        }
        _ => {}
    }
    for child in result.data.children() {
        analysis.forget_node(child);
    }
    let mut all_safe = true;
    let mut all_struct_safe = true;
    let mut child_props = Vec::new();
    let mut children = goose_ir::map_plan_children(result.data, |p| {
        let next_known = child_known.take();
        let out = push_in_scope(
            p,
            scope,
            structural_scope,
            definitions,
            analysis,
            allow_inverse,
            need_props,
            next_known,
            stats,
        )?;
        all_safe &= out.safe;
        all_struct_safe &= out.struct_safe;
        if need_props {
            child_props.push(out.props.expect("child facts"));
        }
        Ok(out.plan)
    })?;
    children.transformed |= result.transformed;
    let safe = all_safe && super::equivalence::node_is_infallible(&children.data, scope);
    let struct_safe = all_struct_safe
        && super::equivalence::node_is_structurally_infallible(&children.data, structural_scope);
    let props = need_props
        .then(|| super::equivalence::derive_node_props(&children.data, scope, child_props));
    Ok(PushInScopeOut {
        plan: children,
        safe,
        struct_safe,
        props,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "Forwards CTE scopes, precomputed safety analysis, and predicate node budget"
)]
fn push_node(
    mut node: LogicalPlan,
    scope: &mut HashMap<u64, LogicalProperties>,
    structural_scope: &mut super::equivalence::SafeCtes,
    definitions: &HashMap<u64, &LogicalPlan>,
    analysis: &mut super::equivalence::CteBlockAnalysis,
    allow_inverse: bool,
    known_child_nodes: Option<usize>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> Result<(Transformed<LogicalPlan>, Option<usize>), IrError> {
    match &mut node {
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } if filter.as_ref().is_some_and(|p| {
            !expr_has_subquery_or_outer(p)
                && if allow_inverse {
                    expr_is_infallible(p, Some(&left.schema().merge(&right.schema())))
                } else {
                    p.is_infallible()
                }
        }) =>
        {
            // ON controls matching. A one-sided predicate can discard rows only
            // on sides whose unmatched rows would already disappear.
            let (push_left, push_right) = match join_type {
                JoinType::Inner | JoinType::LeftSemi => (true, true),
                JoinType::Left | JoinType::LeftAnti => (false, true),
                JoinType::Right => (true, false),
                _ => return Ok((Transformed::no(node), None)),
            };
            // An emptied input may also skip the other side's hash keys or input.
            // Preserve errors from both evaluation domains; on blocked outer-join
            // paths (`!allow_inverse`), stay within `main`'s structural eligibility
            // so newly pushed ON predicates cannot enter fallible outer targets.
            let eligible = if allow_inverse {
                join_exprs_safe(&left.schema_ref(), &right.schema_ref(), on, None)
                    && analysis.is_safe_plan(left, scope)
                    && analysis.is_safe_plan(right, scope)
            } else {
                on.iter().all(|(l, r)| {
                    l.is_infallible() && r.is_infallible() && l.get_type() == r.get_type()
                }) && super::equivalence::plan_is_structurally_infallible(left, structural_scope)
                    && super::equivalence::plan_is_structurally_infallible(right, structural_scope)
            };
            if !eligible {
                return Ok((Transformed::no(node), None));
            }
            let columns = JoinColumns::new(left, right, None);
            let mut legacy_keys = None;
            let (mut l, mut r, mut keep) = (vec![], vec![], vec![]);
            for c in split_conjunction(filter.take().unwrap()) {
                let side = columns.side(&c);
                let legacy_ok = allow_inverse || {
                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                    legacy_join_side(&c, lk, rk) == side
                };
                match side {
                    JoinSide::Left if push_left && legacy_ok => l.push(c),
                    JoinSide::Right if push_right && legacy_ok => r.push(c),
                    _ => keep.push(c),
                }
            }
            *filter = combine_conjunction(keep);
            let changed = push_child_filter_tracked(left, l, analysis)
                | push_child_filter_tracked(right, r, analysis);
            Ok((
                Transformed {
                    data: node,
                    transformed: changed,
                },
                None,
            ))
        }
        LogicalPlan::Filter { input, predicate } => {
            let norm = normalize_predicate(predicate.take(), &input.schema_ref())?;
            analysis.forget_node(input.as_ref());
            let (mut result, next_known) = push_filter_through(
                input.take(),
                norm.data,
                scope,
                definitions,
                analysis,
                allow_inverse,
                known_child_nodes,
                stats,
            )?;
            result.transformed |= norm.transformed;
            Ok((result, next_known))
        }
        _ => Ok((Transformed::no(node), None)),
    }
}

pub(super) fn normalize_predicate(
    predicate: Expr,
    schema: &Schema,
) -> Result<Transformed<Expr>, IrError> {
    let folded = super::constant_folding::fold_expr(predicate, schema)?;
    let equalities = fold_equalities(folded.data, schema);
    let mut norm = factor_predicate(equalities.data, Some(schema));
    norm.transformed |= equalities.transformed || folded.transformed;
    Ok(norm)
}

fn build_pushdown_map<'a>(
    schema: &Schema,
    exprs: &'a [Expr],
    input: &Schema,
) -> Vec<Option<&'a Expr>> {
    let mut slots = vec![None; schema.len()];
    for (target, expr) in slots.iter_mut().zip(exprs) {
        let inner = unalias(expr);
        if matches!(inner, Expr::Column { .. }) || expr_is_infallible(inner, Some(input)) {
            *target = Some(inner);
        }
    }
    slots
}

pub(super) const MAX_SUBSTITUTED_PREDICATE_NODES: usize = 256;

pub(super) const MAX_PROJECTED_PREDICATE_BYTES: usize = 2 * 1024 * 1024;

fn node_bytes(e: &Expr) -> usize {
    let payload = match e {
        Expr::Literal(ScalarValue::Utf8(s)) => s.len(),
        Expr::Literal(ScalarValue::Binary(b)) => b.len(),
        Expr::Literal(ScalarValue::Variant(v)) => v.as_bytes().len(),
        Expr::Column {
            name, qualifier, ..
        }
        | Expr::OuterColumn {
            name, qualifier, ..
        } => name.len() + qualifier.as_ref().map_or(0, String::len),
        Expr::Alias { name, .. } => name.len(),
        Expr::WindowFunction(w) => w.output_name.len(),
        Expr::Wildcard { qualifier } => qualifier.as_ref().map_or(0, String::len),
        _ => 0,
    };
    size_of::<Expr>() + payload
}

pub(super) fn predicate_bytes(predicate: &Expr) -> usize {
    let mut bytes = 0usize;
    predicate.any_expr(&mut |e| {
        bytes = bytes.saturating_add(node_bytes(e));
        bytes > MAX_PROJECTED_PREDICATE_BYTES
    });
    bytes
}

// Charge each occurrence of a replacement before cloning any of them. Missing
// bindings leave both budgets intact so an affine inverse can still be tried.
pub(super) fn substitute_columns<'a>(
    predicate: &Expr,
    replacement: impl Fn(&Expr) -> Option<&'a Expr>,
    budget: &mut usize,
    max_bytes: &mut usize,
) -> Option<Expr> {
    let mut nodes = usize::from(*budget < MAX_SUBSTITUTED_PREDICATE_NODES);
    let mut bytes = nodes * size_of::<Expr>();
    let mut charge = |e: &Expr| {
        nodes += 1;
        bytes = bytes.saturating_add(node_bytes(e));
        nodes > *budget || bytes > *max_bytes
    };
    let stopped = predicate.any_expr(&mut |e| {
        if matches!(e, Expr::Column { .. }) {
            let Some(expr) = replacement(e) else {
                return true;
            };
            expr.any_expr(&mut charge)
        } else {
            charge(e)
        }
    });
    if bytes > *max_bytes {
        *max_bytes = 0;
        return None;
    }
    if stopped {
        return None;
    }
    #[cfg(test)]
    TEST_SUBSTITUTED_BYTES.set(TEST_SUBSTITUTED_BYTES.get() + bytes);
    let mapped = map_columns(predicate, |e| replacement(e).cloned())?;
    *budget -= nodes;
    *max_bytes -= bytes;
    Some(mapped)
}

#[stacksafe::stacksafe]
pub(super) fn existing_filter_nodes(mut plan: &LogicalPlan) -> usize {
    let mut total = 0usize;
    loop {
        match plan {
            LogicalPlan::SubqueryAlias { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::Expand { input, .. }
            | LogicalPlan::Unnest { input, .. }
            | LogicalPlan::WithCtes { body: input, .. } => plan = input,
            LogicalPlan::Aggregate {
                input,
                default_groups,
                group_exprs,
                ..
            } if default_groups.is_empty() && !group_exprs.is_empty() => plan = input,
            LogicalPlan::Filter { input, predicate } => {
                if total > 0 {
                    total += 1;
                }
                predicate.any_expr(&mut |_| {
                    total += 1;
                    total >= MAX_SUBSTITUTED_PREDICATE_NODES
                });
                if total >= MAX_SUBSTITUTED_PREDICATE_NODES {
                    return MAX_SUBSTITUTED_PREDICATE_NODES;
                }
                plan = input;
            }
            LogicalPlan::Union { inputs, .. } | LogicalPlan::SetOperation { inputs, .. } => {
                let branch_max = inputs.iter().map(existing_filter_nodes).max().unwrap_or(0);
                if total > 0 && branch_max > 0 {
                    total += 1;
                }
                return total
                    .saturating_add(branch_max)
                    .min(MAX_SUBSTITUTED_PREDICATE_NODES);
            }
            LogicalPlan::Join {
                left,
                right,
                on,
                filter,
                ..
            } => {
                for (a, b) in on {
                    if total > 0 {
                        total += 1;
                    }
                    total += 1;
                    a.any_expr(&mut |_| {
                        total += 1;
                        total >= MAX_SUBSTITUTED_PREDICATE_NODES
                    });
                    b.any_expr(&mut |_| {
                        total += 1;
                        total >= MAX_SUBSTITUTED_PREDICATE_NODES
                    });
                    if total >= MAX_SUBSTITUTED_PREDICATE_NODES {
                        return MAX_SUBSTITUTED_PREDICATE_NODES;
                    }
                }
                if let Some(f) = filter {
                    if total > 0 {
                        total += 1;
                    }
                    f.any_expr(&mut |_| {
                        total += 1;
                        total >= MAX_SUBSTITUTED_PREDICATE_NODES
                    });
                    if total >= MAX_SUBSTITUTED_PREDICATE_NODES {
                        return MAX_SUBSTITUTED_PREDICATE_NODES;
                    }
                }
                let branch_max = existing_filter_nodes(left).max(existing_filter_nodes(right));
                if total > 0 && branch_max > 0 {
                    total += 1;
                }
                return total
                    .saturating_add(branch_max)
                    .min(MAX_SUBSTITUTED_PREDICATE_NODES);
            }
            LogicalPlan::AsofJoin { left, right, .. } => {
                let branch_max = existing_filter_nodes(left).max(existing_filter_nodes(right));
                if total > 0 && branch_max > 0 {
                    total += 1;
                }
                return total
                    .saturating_add(branch_max)
                    .min(MAX_SUBSTITUTED_PREDICATE_NODES);
            }
            _ => return total,
        }
    }
}

pub(super) fn expand_invariant_slot<'a, R: AsRef<[Expr]>>(
    projections: &'a [R],
    i: usize,
    input: &Schema,
) -> Option<&'a Expr> {
    let (first, rest) = projections.split_first()?;
    let expr = unalias(first.as_ref().get(i)?);
    if matches!(expr, Expr::Literal(_)) {
        return None;
    }
    // Absent IDs can fall back to different qualified columns in the same input.
    let key = positional_key(expr, input, 0)?;
    for row in rest {
        #[cfg(test)]
        TEST_EXPAND_COMPARISONS.with(|c| c.set(c.get() + 1));
        let other = positional_key(unalias(row.as_ref().get(i)?), input, 0)?;
        if !same_physical_expr(&key, &other) {
            return None;
        }
    }
    Some(expr)
}

/// Returns whether every field's `ColumnKey` resolves back to its own slot under
/// `Schema::index_of_key` in O(W) time, matching `origin/main`'s legacy uniqueness
/// check including mixed-identity collisions (`x#17` followed by ID-less `x`).
pub(super) fn schema_has_unique_legacy_keys(schema: &Schema) -> bool {
    let mut seen_ids = HashSet::with_capacity(schema.len());
    let mut seen_names = HashSet::with_capacity(schema.len());
    for field in &schema.fields {
        match field.id {
            Some(id) if id.is_bound() => {
                if !seen_ids.insert(id) {
                    return false;
                }
            }
            _ => {
                if seen_names.contains(field.name.as_str()) {
                    return false;
                }
            }
        }
        seen_names.insert(field.name.as_str());
    }
    true
}

/// Returns slot indices whose `ColumnKey` collides with another field under legacy
/// key-based lookup (duplicate `ColumnKey`, or an unbound field shadowed by an
/// earlier field of the same name regardless of ID), in O(W) time.
fn schema_legacy_key_collisions(schema: &Schema) -> HashSet<usize> {
    let mut first_key: HashMap<goose_types::ColumnKey, usize> =
        HashMap::with_capacity(schema.len());
    let mut seen_names: HashSet<&str> = HashSet::with_capacity(schema.len());
    let mut collisions = HashSet::new();
    for (i, field) in schema.fields.iter().enumerate() {
        let key = field.key();
        if let Some(&prev) = first_key.get(&key) {
            collisions.insert(prev);
            collisions.insert(i);
        } else {
            first_key.insert(key, i);
        }
        if !field.id.is_some_and(goose_types::ColumnId::is_bound)
            && seen_names.contains(field.name.as_str())
        {
            collisions.insert(i);
        }
        seen_names.insert(field.name.as_str());
    }
    collisions
}

fn conjuncts_need_new_key_proof(
    conjuncts: &[Expr],
    schema: &Schema,
    collisions: &HashSet<usize>,
) -> bool {
    conjuncts.iter().any(|c| {
        c.any_expr(&mut |e| {
            matches!(e, Expr::Column { .. })
                && slot(e, schema).is_some_and(|i| {
                    column_key(e) != Some(schema.field(i).key()) || collisions.contains(&i)
                })
        })
    })
}

fn legacy_key_sets<'a>(
    cache: &'a mut Option<(
        HashSet<goose_types::ColumnKey>,
        HashSet<goose_types::ColumnKey>,
    )>,
    columns: &JoinColumns,
) -> &'a (
    HashSet<goose_types::ColumnKey>,
    HashSet<goose_types::ColumnKey>,
) {
    cache.get_or_insert_with(|| {
        (
            columns
                .left_schema
                .fields
                .iter()
                .map(goose_types::Field::key)
                .collect(),
            columns
                .right_schema
                .fields
                .iter()
                .map(goose_types::Field::key)
                .collect(),
        )
    })
}

struct MappedConjunctOptions<'a> {
    coarse: Option<&'a [bool]>,
    exact_keys_only: bool,
    existing_nodes: usize,
}

/// Grouping and expansion require an infallible predicate with at least one
/// input column. Coarse grouping slots also require value equality.
fn split_mapped_conjuncts(
    conjuncts: Vec<Expr>,
    schema: &Schema,
    child: &LogicalPlan,
    slots: &[Option<&Expr>],
    options: MappedConjunctOptions<'_>,
    mut inverse: impl FnMut(&Expr) -> Option<Expr>,
) -> (Vec<Expr>, Vec<Expr>) {
    let MappedConjunctOptions {
        coarse,
        exact_keys_only,
        existing_nodes,
    } = options;
    let input_schema = child.schema_ref();
    let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES.saturating_sub(existing_nodes);
    let mut bytes = MAX_PROJECTED_PREDICATE_BYTES;
    let output = SchemaSlotIndex::new(schema);
    let replacement = |e: &Expr| {
        let i = output.unique_slot(e)?;
        if exact_keys_only && column_key(e) != Some(schema.field(i).key()) {
            return None;
        }
        *slots.get(i)?
    };
    let (push, keep) = split_ordered(conjuncts, schema, |c| {
        if budget == 0 {
            return false;
        }
        if let Some(coarse) = coarse {
            let mut referenced = false;
            let sensitive = c.any_expr(&mut |e| {
                let Some(i) = output.unique_slot(e) else {
                    return false;
                };
                referenced = true;
                coarse.get(i).copied().unwrap_or(false)
            });
            if !referenced
                || !expr_is_infallible(c, Some(schema))
                || (sensitive && !respects_value_equality(c, schema))
            {
                return false;
            }
        }
        if let Some(mapped) = substitute_columns(c, replacement, &mut budget, &mut bytes) {
            *c = mapped;
            return true;
        }
        if budget > 0
            && bytes > 0
            && let Some(inv) = inverse(c)
        {
            let mut nodes = usize::from(budget < MAX_SUBSTITUTED_PREDICATE_NODES);
            inv.any_expr(&mut |_| {
                nodes += 1;
                false
            });
            let cost = predicate_bytes(&inv);
            if nodes <= budget && cost <= bytes {
                budget -= nodes;
                bytes -= cost;
                *c = inv;
                return true;
            }
        }
        false
    });
    let input = std::cell::LazyCell::new(|| SchemaSlotIndex::new(&input_schema));
    let mut seen = HashSet::with_capacity(push.len());
    let mut deduped = Vec::with_capacity(push.len());
    for expr in push {
        for part in split_conjunction(expr) {
            #[cfg(test)]
            TEST_MAPPED_PARTS.with(|c| c.set(c.get() + 1));
            if !expr_is_infallible(&part, Some(&input_schema))
                || ExprKey::with_index(&part, &input).is_none_or(|key| seen.insert(key))
            {
                deduped.push(part);
            }
        }
    }
    (deduped, keep)
}

pub(super) fn branch_column(e: &Expr, schema: &Schema, branch: &Schema) -> Option<Expr> {
    let i = slot(e, schema)?;
    let field = branch.fields.get(i)?;
    if field.data_type != schema.field(i).data_type {
        return None;
    }
    resolved_col_ref(branch, i)
}

/// Whether `e` gives one result for all values that compare equal, such as -0.0
/// and 0.0. Comparisons qualify; casts and arithmetic like `1 / x` do not.
fn respects_value_equality(e: &Expr, schema: &Schema) -> bool {
    let safe = |e: &Expr| respects_value_equality(e, schema);
    match e {
        Expr::Column { .. } | Expr::Literal(_) => true,
        Expr::Alias { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => safe(expr),
        // Equal numbers convert to equal numbers; text renders -0.0 and 0.0 apart.
        Expr::Cast { expr, data_type } | Expr::TryCast { expr, data_type }
            if data_type.is_numeric() && expr.data_type(schema).is_ok_and(|ty| ty.is_numeric()) =>
        {
            safe(expr)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_distinct_comparison() || op.is_logical() => {
            safe(left) && safe(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => [expr, low, high].into_iter().all(|e| safe(e)),
        Expr::InList { expr, list, .. } => safe(expr) && list.iter().all(safe),
        _ => false,
    }
}

/// A searched CASE only evaluates a division on rows satisfying its guard.
/// The guard must exclude zero for the very slot used as the divisor.
fn guarded_division(guard: &Expr, result: &Expr, schema: &Schema) -> bool {
    let Expr::BinaryExpr {
        left,
        op: BinaryOp::Div,
        right,
        data_type: DataType::Float64,
    } = result
    else {
        return false;
    };
    expr_is_infallible(left, Some(schema))
        && left.data_type(schema).is_ok_and(|ty| ty.is_numeric())
        && ProvenDomain::from_predicate(guard, schema).is_some_and(|(i, domain)| {
            slot(right, schema) == Some(i)
                && matches!(domain.to_numeric_bound(),
                    Some(goose_ir::properties::NumericBound::Integer(lo, hi)) if lo > 0 || hi < 0)
        })
}

/// Stack-safe totality check for filter ordering, including guarded division.
#[stacksafe::stacksafe]
pub(super) fn expr_is_total_for_filter(expr: &Expr, schema: &Schema) -> bool {
    let untyped_null = |e: &Expr| matches!(e, Expr::Literal(ScalarValue::Null(DataType::Null)));
    let expr_ty = |e: &Expr| {
        let t = e.get_type();
        if t == DataType::Null || matches!(e, Expr::Column { .. }) {
            e.data_type(schema).unwrap_or(DataType::Null)
        } else {
            t
        }
    };
    match expr {
        Expr::Alias { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        } => expr_is_total_for_filter(expr, schema),
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_logical() => {
            let (a, b) = (expr_ty(left), expr_ty(right));
            (a == DataType::Boolean || untyped_null(left))
                && (b == DataType::Boolean || untyped_null(right))
                && expr_is_total_for_filter(left, schema)
                && expr_is_total_for_filter(right, schema)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_distinct_comparison() => {
            let (a, b) = (expr_ty(left), expr_ty(right));
            (a == b
                || (a.is_numeric() && b.is_numeric())
                || untyped_null(left)
                || untyped_null(right))
                && expr_is_total_for_filter(left, schema)
                && expr_is_total_for_filter(right, schema)
        }
        Expr::Case {
            operand,
            when_then,
            else_expr: Some(else_expr),
            data_type,
        } if operand
            .as_deref()
            .is_none_or(|t| expr_is_infallible(t, Some(schema)))
            && when_then.iter().all(|(w, t)| {
                expr_is_infallible(w, Some(schema))
                    && (expr_is_infallible(t, Some(schema))
                        || (operand.is_none()
                            && *data_type == DataType::Float64
                            && guarded_division(w, t, schema)))
            }) =>
        {
            if expr_is_infallible(else_expr, Some(schema)) {
                return true;
            }
            let is_zero = |e: &Expr| {
                matches!(
                    unalias(e),
                    Expr::Literal(v)
                        if v.as_integer() == Some(0)
                            || matches!(v, ScalarValue::Float32(0.0) | ScalarValue::Float64(0.0))
                )
            };
            let Expr::BinaryExpr {
                left,
                op: BinaryOp::Div,
                right,
                ..
            } = unalias(else_expr)
            else {
                return false;
            };
            if !expr_is_infallible(left, Some(schema))
                || !left.data_type(schema).is_ok_and(|dt| dt.is_float())
                || !right.data_type(schema).is_ok_and(|dt| dt.is_float())
            {
                return false;
            }
            let Some(denom) = ExprKey::new(unalias(right), schema) else {
                return false;
            };
            let matches_denom =
                |e: &Expr| ExprKey::new(unalias(e), schema).as_ref() == Some(&denom);
            if let Some(target) = operand.as_deref() {
                matches_denom(target) && when_then.iter().any(|(w, _)| is_zero(w))
            } else {
                when_then.iter().any(|(w, _)| {
                    matches!(
                        unalias(w),
                        Expr::BinaryExpr {
                            left: wl,
                            op: BinaryOp::Eq,
                            right: wr,
                            ..
                        } if (matches_denom(wl) && is_zero(wr))
                            || (matches_denom(wr) && is_zero(wl))
                    )
                })
            }
        }
        _ => expr_is_infallible(expr, Some(schema)),
    }
}

/// Splits conjuncts into those `movable` below a node and those kept above it. AND
/// evaluates a conjunct only where every earlier one is not FALSE, so a conjunct that
/// can fail moves only while no earlier conjunct stays behind. Subqueries and outer
/// references always stay above.
fn split_ordered(
    conjuncts: Vec<Expr>,
    schema: &goose_types::Schema,
    mut movable: impl FnMut(&mut Expr) -> bool,
) -> (Vec<Expr>, Vec<Expr>) {
    let (mut push, mut keep) = (Vec::new(), Vec::new());
    let mut saw_fallible_keep = false;
    for mut c in conjuncts {
        if !saw_fallible_keep
            && !expr_has_subquery_or_outer(&c)
            && (keep.is_empty() || goose_function::expr_is_infallible(&c, Some(schema)))
            && movable(&mut c)
        {
            push.push(c);
        } else {
            saw_fallible_keep |= !expr_is_total_for_filter(&c, schema);
            keep.push(c);
        }
    }
    (push, keep)
}

pub(super) fn rejected_constants<'a>(
    conjuncts: &'a [Expr],
    schema: &'a Schema,
) -> impl Fn(usize, &ScalarValue) -> bool + 'a {
    let domains: Vec<_> = conjuncts
        .iter()
        .filter_map(|c| ProvenDomain::from_predicate(c, schema))
        .collect();
    move |i, v| {
        domains.iter().any(|(slot, d)| {
            if *slot != i {
                return false;
            }
            let expected = &schema.field(i).data_type;
            if v.data_type() != *expected {
                return false;
            }
            if v.is_null() {
                return !d.may_be_null();
            }
            if matches!(v, ScalarValue::Float32(x) if x.is_nan())
                || matches!(v, ScalarValue::Float64(x) if x.is_nan())
            {
                return !d.may_be_nan();
            }
            let Some(point) = goose_ir::domain::ValueRange::point(v.clone())
                .and_then(|r| {
                    goose_ir::domain::ValueDomain::try_from_parts(
                        v.data_type(),
                        vec![r],
                        false,
                        false,
                    )
                    .ok()
                })
                .map(ProvenDomain::new)
            else {
                return false;
            };
            point.intersect(d).is_empty()
        })
    }
}

fn unnest_arg_is_safe_array(expr: &Expr, schema: &Schema) -> bool {
    use goose_variant::VariantRef;
    let safe_literal = |v: &ScalarValue| {
        v.is_null()
            || matches!(v, ScalarValue::Variant(val)
            if matches!(val.as_ref(), VariantRef::JsonNull | VariantRef::Array(_)))
    };
    match unalias(expr) {
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::MakeArray,
            args,
            ..
        } => {
            args.len() <= 1024
                && args.iter().all(|a| {
                    expr_is_infallible(a, Some(schema))
                        && a.data_type(schema).is_ok_and(|dt| {
                            !matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant)
                        })
                })
        }
        Expr::Literal(v) => safe_literal(v),
        inner => super::constant_folding::fold_expr(inner.clone(), schema)
            .is_ok_and(|folded| matches!(&folded.data, Expr::Literal(v) if safe_literal(v))),
    }
}

fn window_exprs_are_infallible(windows: &[WindowExpr], schema: &Schema) -> bool {
    use WindowFunc::*;
    windows.iter().all(|w| {
        matches!(
            w.func,
            RowNumber | Rank | DenseRank | Count | Min | Max | FirstValue | LastValue
        ) && w
            .partition_by
            .iter()
            .chain(&w.args)
            .chain(w.order_by.iter().map(|s| &s.expr))
            .chain(w.filter.as_deref())
            .all(|e| {
                // Every signed microsecond timestamp fits in an i32 count of days.
                expr_is_infallible(e, Some(schema))
                    || matches!(unalias(e),
                        Expr::Cast {expr, data_type: DataType::Date32}
                        if expr.data_type(schema).ok() == Some(DataType::TimestampMicros)
                        && expr_is_infallible(expr, Some(schema)))
            })
    })
}

fn aggr_exprs_safe_for_pushdown(
    exprs: &[Expr],
    input: &LogicalPlan,
    schema: &Schema,
    output: &Schema,
    group_len: usize,
) -> bool {
    use AggFunc::*;
    let mut max_rows = None;
    exprs.iter().enumerate().all(|(i, e)| {
        let Expr::Aggregate {
            func,
            args,
            filter,
            order_by,
            ..
        } = unalias(e)
        else {
            return false;
        };
        if !args
            .iter()
            .chain(filter.as_deref())
            .chain(order_by.iter().map(|s| &s.expr))
            .all(|e| expr_is_infallible(e, Some(schema)))
        {
            return false;
        }
        match func {
            Count | Min | Max | AnyValue | BoolAnd | BoolOr | ArgMin | ArgMax => true,
            Sum | Avg => {
                let (Some(arg), Some(out)) = (
                    args.first().and_then(|a| a.data_type(schema).ok()),
                    output.fields.get(group_len + i),
                ) else {
                    return false;
                };
                arg.is_float()
                    || out.data_type.is_float()
                    || max_rows
                        .get_or_insert_with(|| LogicalProperties::derive(input).max_rows)
                        .is_some_and(|rows| sum_bound(&arg, &out.data_type, rows as u64).is_some())
            }
            _ => false,
        }
    })
}

pub(super) fn project_siblings_infallible(
    exprs: &[Expr],
    schema: &Schema,
    props: &LogicalProperties,
) -> bool {
    exprs.iter().all(|e| {
        expr_is_infallible(e, Some(schema))
            || expr_proven_numeric_bound(e, schema, props, false).is_some()
            || offset::date_offset(unalias(e), schema, props).is_some()
    })
}

#[derive(Default)]
struct PartitionKeys {
    columns: HashMap<usize, HashSet<ColumnKey>>,
    shapes: HashSet<(std::mem::Discriminant<Expr>, usize)>,
    expressions: HashSet<ExprKey>,
}

impl PartitionKeys {
    fn new(keys: &[Expr], schema: &Schema) -> Self {
        let mut result = Self::default();
        for raw in keys {
            let e = unalias(raw);
            if let Some(key) = column_key(e) {
                if let Some(i) = slot(e, schema) {
                    let legacy = result.columns.entry(i).or_default();
                    if matches!(raw, Expr::Column { .. }) {
                        legacy.insert(key);
                    }
                }
            } else if let Some(key) = ExprKey::new(e, schema) {
                let mut nodes = 0;
                e.any_expr(&mut |_| {
                    nodes += 1;
                    false
                });
                result.shapes.insert((std::mem::discriminant(e), nodes));
                result.expressions.insert(key);
            }
        }
        result
    }
}

/// Store subtree sizes in the same preorder used by the top-down replacement
/// walk. Replacing a partition expression skips its entire subtree.
#[stacksafe::stacksafe]
fn subtree_sizes(e: &Expr, sizes: &mut Vec<usize>) {
    let start = sizes.len();
    sizes.push(0);
    e.any_child(|child| {
        subtree_sizes(child, sizes);
        false
    });
    sizes[start] = sizes.len() - start;
}

fn partition_filter(
    c: &Expr,
    schema: &Schema,
    child_schema: &Schema,
    partitions: &[PartitionKeys],
    mut child_infallible: impl FnMut() -> bool,
) -> bool {
    if partitions.is_empty() || expr_has_subquery_or_outer(c) {
        return false;
    }
    // Every column referenced by `c` must resolve unambiguously to a window input slot
    // (never to a window output column that shares an input column's display name).
    let child_len = child_schema.len();
    let mut only_input_cols = true;
    c.any_expr(&mut |node| {
        if matches!(node, Expr::Column { .. }) {
            let ok = super::bindings::slot(node, schema).is_some_and(|i| {
                i < child_len && super::bindings::slot(node, child_schema) == Some(i)
            });
            if !ok {
                only_input_cols = false;
                return true;
            }
        }
        false
    });
    if !only_input_cols {
        return false;
    }
    // Treat a complete partition expression as one typed input. No other column may remain.
    let mut placeholders = Schema::empty();
    let mut covered = true;
    let mut coarse = false;
    let mut needs_proof = false;
    let mut sizes = Vec::new();
    if partitions.iter().all(|keys| !keys.expressions.is_empty()) {
        subtree_sizes(c, &mut sizes);
    }
    let mut cursor = 0;
    let check = goose_ir::transform_expr_down_infallible(c.clone(), &mut |e| {
        let size = sizes.get(cursor).copied().unwrap_or(1);
        cursor += 1;
        #[cfg(test)]
        TEST_PARTITION_PROBES.set(TEST_PARTITION_PROBES.get() + 1);
        let inner = unalias(&e);
        let matched = if let Some(key) = column_key(inner) {
            slot(inner, child_schema).is_some_and(|i| {
                partitions.iter().all(|keys| {
                    keys.columns.get(&i).is_some_and(|legacy| {
                        needs_proof |= !legacy.contains(&key);
                        true
                    })
                })
            })
        } else if !sizes.is_empty() && !matches!(inner, Expr::Literal(_)) {
            let nodes = size - usize::from(matches!(e, Expr::Alias { .. }));
            let shape = (std::mem::discriminant(inner), nodes);
            partitions.iter().all(|keys| keys.shapes.contains(&shape)) && {
                #[cfg(test)]
                TEST_PARTITION_KEY_NODES.set(TEST_PARTITION_KEY_NODES.get() + nodes);
                ExprKey::new(inner, child_schema).is_some_and(|key| {
                    partitions
                        .iter()
                        .all(|keys| keys.expressions.contains(&key))
                })
            }
        } else {
            false
        };
        if matched {
            let Ok(dt) = e.data_type(child_schema) else {
                covered = false;
                return Transformed::no(e);
            };
            cursor += size - 1;
            needs_proof |= !matches!(e, Expr::Column { .. });
            coarse |= !is_substitutable_eq_type(&dt);
            let field = goose_types::Field::new(placeholders.len().to_string(), dt, true);
            let key = col_ref(&field);
            placeholders.fields.push(field);
            return Transformed::yes(key);
        }
        covered &= !matches!(e, Expr::Column { .. });
        Transformed::no(e)
    })
    .data;
    covered
        && !placeholders.is_empty()
        && (!needs_proof || child_infallible())
        && expr_is_infallible(&check, Some(&placeholders))
        && (!coarse || respects_value_equality(&check, &placeholders))
}

#[cfg(test)]
std::thread_local! {
    static TEST_JOIN_OUTPUT_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_EXPAND_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static TEST_SUBSTITUTED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static TEST_UNION_COPY_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_MAPPED_PARTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_PARTITION_KEY_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_PARTITION_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_UNNEST_COLUMNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_FACTOR_EXPR_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_FACTOR_KEYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static TEST_SCAN_FILTER_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static TEST_PUSH_IMPLIED_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static TEST_IMPLIED_PUSHDOWNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_SINGLE_RIGHT_DERIVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_CROSS_INSIDE_STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_PROJECT_PROPERTY_WALKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn expr_slot_span(expr: &Expr, schema: &Schema) -> Option<(usize, usize)> {
    let mut span: Option<(usize, usize)> = None;
    let mut failed = false;
    expr.any_expr(&mut |e| {
        if let Expr::Column { .. } = e {
            let Some(i) = slot(e, schema) else {
                failed = true;
                return true;
            };
            span = Some(match span {
                Some((lo, hi)) => (lo.min(i), hi.max(i)),
                None => (i, i),
            });
        }
        false
    });
    (!failed).then_some(span).flatten()
}

fn is_cross_side_in_join(
    pred: &Expr,
    target: &LogicalPlan,
    target_schema: &Schema,
    analysis: &mut super::equivalence::CteBlockAnalysis,
) -> bool {
    let Expr::BinaryExpr {
        left: a,
        op: BinaryOp::Eq,
        right: b,
        ..
    } = pred
    else {
        return false;
    };
    let (Some((mut a_lo, mut a_hi)), Some((mut b_lo, mut b_hi))) = (
        expr_slot_span(a, target_schema),
        expr_slot_span(b, target_schema),
    ) else {
        return false;
    };
    let mut visited = Vec::new();
    let mut cur = target;
    let result = loop {
        let ptr = std::ptr::from_ref(cur) as usize;
        let spans = [a_lo, a_hi, b_lo, b_hi];
        if let Some(cached) = analysis.get_cross_eq(ptr, &spans) {
            break cached;
        }
        #[cfg(test)]
        TEST_CROSS_INSIDE_STEPS.with(|c| c.set(c.get() + 1));
        visited.push((ptr, spans));
        match cur {
            LogicalPlan::Join {
                left: il,
                right: ir,
                join_type: JoinType::Inner | JoinType::Cross,
                on: ion,
                filter: ifilt,
                ..
            } => {
                if (!ion.is_empty() || ifilt.is_some())
                    && !join_exprs_safe(&il.schema_ref(), &ir.schema_ref(), ion, ifilt.as_ref())
                {
                    break false;
                }
                let lw = analysis.cached_schema_len(il);
                let a_left = a_hi < lw;
                let a_right = a_lo >= lw;
                let b_left = b_hi < lw;
                let b_right = b_lo >= lw;
                if (a_left && b_right) || (a_right && b_left) {
                    break true;
                }
                if a_left && b_left {
                    cur = il;
                } else if a_right && b_right {
                    a_lo -= lw;
                    a_hi -= lw;
                    b_lo -= lw;
                    b_hi -= lw;
                    cur = ir;
                } else {
                    break false;
                }
            }
            LogicalPlan::Filter {
                input: fin,
                predicate: fpred,
            } if expr_is_infallible(fpred, Some(&fin.schema_ref())) => {
                cur = fin;
            }
            _ => break false,
        }
    };
    for (ptr, spans) in visited {
        analysis.set_cross_eq(ptr, spans, result);
    }
    result
}

// Each set-operation edge creates a new predicate, including edges between
// binary UNION nodes. Reserve the whole fan-out before copying into the first arm.
#[stacksafe::stacksafe]
fn reserve_set_copies(plan: &LogicalPlan, remaining: &mut usize) -> Result<(), ()> {
    match plan {
        LogicalPlan::Union { inputs, .. } | LogicalPlan::SetOperation { inputs, .. } => {
            *remaining = remaining.checked_sub(inputs.len()).ok_or(())?;
        }
        LogicalPlan::WithCtes { body, .. } => return reserve_set_copies(body, remaining),
        LogicalPlan::Limit { .. } | LogicalPlan::TopN { .. } | LogicalPlan::Sink { .. } => {
            return Ok(());
        }
        _ => {}
    }
    plan.try_for_each_child(|child| reserve_set_copies(child, remaining))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Forwards CTE scopes, precomputed safety analysis, and predicate node budget"
)]
fn push_filter_through(
    mut input: LogicalPlan,
    predicate: Expr,
    scope: &mut HashMap<u64, LogicalProperties>,
    definitions: &HashMap<u64, &LogicalPlan>,
    analysis: &mut super::equivalence::CteBlockAnalysis,
    allow_inverse: bool,
    known_child_nodes: Option<usize>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> Result<(Transformed<LogicalPlan>, Option<usize>), IrError> {
    let set_operation = matches!(input, LogicalPlan::SetOperation { .. });
    if set_operation || matches!(input, LogicalPlan::Union { .. }) {
        let mut remaining = MAX_PROJECTED_PREDICATE_BYTES / predicate_bytes(&predicate);
        if reserve_set_copies(&input, &mut remaining).is_err() {
            return Ok((
                Transformed::no(LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }),
                None,
            ));
        }
    }
    let conjuncts = split_conjunction(predicate.clone());
    match &mut input {
        LogicalPlan::Unnest {
            input: child,
            fields,
            outer_on,
            exprs,
        } => {
            let mut schema = child.schema();
            schema.fields.extend(fields.iter().cloned());
            let source = child.schema_ref();
            let args_safe = exprs.iter().all(|e| unnest_arg_is_safe_array(e, &source));
            let child_safe = args_safe && analysis.is_safe_plan(child, scope);
            let outer_safe = outer_on
                .as_ref()
                .is_none_or(|on| expr_is_infallible(on, Some(&schema)) && child_safe);
            let (push, keep) = split_ordered(conjuncts, &schema, |pred| {
                let mut referenced = false;
                let mut legacy = true;
                let outside = pred.any_expr(&mut |e| {
                    if !matches!(e, Expr::Column { .. }) {
                        return false;
                    }
                    #[cfg(test)]
                    TEST_UNNEST_COLUMNS.set(TEST_UNNEST_COLUMNS.get() + 1);
                    referenced = true;
                    let Some(i) = slot(e, &source) else {
                        return true;
                    };
                    legacy &= column_key(e).and_then(|key| source.index_of_key(&key)) == Some(i);
                    slot(e, &schema) != Some(i)
                });
                // A new binding must not filter away a non-array input or
                // suppress an error in the enclosing plan.
                let allowed = if legacy {
                    child_safe || (outer_on.is_none() && pred.is_infallible())
                } else {
                    allow_inverse && child_safe
                };
                allowed
                    && outer_safe
                    && expr_is_infallible(pred, Some(&schema))
                    && referenced
                    && !outside
            });
            let changed = push_child_filter_tracked(child, push, analysis);
            let next_known = (changed && keep.is_empty())
                .then_some(known_child_nodes)
                .flatten();
            Ok((
                Transformed {
                    data: wrap_filter(input, keep),
                    transformed: changed,
                },
                next_known,
            ))
        }
        LogicalPlan::Expand {
            input: child,
            projections,
            schema,
        } => {
            let source = child.schema_ref();
            if validate_expand_schema(&source, projections, schema).is_err()
                || !projections
                    .iter()
                    .flatten()
                    .all(|e| expr_is_infallible(e, Some(&source)))
            {
                return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
            }
            let old_len = projections.len();
            let child_safe = analysis.is_safe_plan(child, scope);
            if expr_is_infallible(&predicate, Some(schema)) {
                let rejects = rejected_constants(&conjuncts, schema);
                let dead = |row: &Vec<Expr>| {
                    row.iter()
                        .enumerate()
                        .any(|(i, e)| matches!(unalias(e), Expr::Literal(v) if rejects(i,v)))
                };
                if projections.iter().all(dead) {
                    if child_safe && allow_inverse {
                        analysis.forget_subtree(child);
                        return Ok((
                            Transformed::yes(LogicalPlan::EmptyRelation {
                                produce_one_row: false,
                                schema: schema.clone(),
                            }),
                            None,
                        ));
                    }
                } else {
                    projections.retain(|row| !dead(row));
                }
            }
            if !child_safe {
                let changed = projections.len() != old_len;
                return Ok((
                    Transformed {
                        data: wrap_filter(input, conjuncts),
                        transformed: changed,
                    },
                    None,
                ));
            }
            let mut slots = vec![None; schema.len()];
            for (i, slot_expr) in slots.iter_mut().enumerate() {
                *slot_expr = expand_invariant_slot(projections, i, &source)
                    .filter(|e| allow_inverse || matches!(unalias(e), Expr::Column { .. }));
            }
            let mut exact_keys_only = false;
            if !allow_inverse {
                let collisions = schema_legacy_key_collisions(schema);
                if conjuncts_need_new_key_proof(&conjuncts, schema, &collisions) {
                    exact_keys_only = true;
                    for (i, entry) in slots.iter_mut().enumerate() {
                        if collisions.contains(&i) {
                            *entry = None;
                        }
                    }
                }
            }
            let existing = known_child_nodes.unwrap_or_else(|| existing_filter_nodes(child));
            let (pushed, kept) = split_mapped_conjuncts(
                conjuncts,
                schema,
                child,
                &slots,
                MappedConjunctOptions {
                    coarse: Some(&[]),
                    exact_keys_only,
                    existing_nodes: existing,
                },
                |_| None,
            );
            let pushed_child = push_child_filter_tracked(child, pushed, analysis);
            let changed = pushed_child || projections.len() != old_len;
            let next_known = (kept.is_empty() && pushed_child).then_some(existing);
            Ok((
                Transformed {
                    data: wrap_filter(input, kept),
                    transformed: changed,
                },
                next_known,
            ))
        }
        LogicalPlan::Window {
            input: child,
            window_exprs,
            schema,
            ..
        } => {
            // A partition limit drops rows, so only an infallible conjunct may see them.
            let child_schema = child.schema();
            let safe = window_exprs_are_infallible(window_exprs, &child_schema);
            let partitions: Vec<_> = window_exprs
                .iter()
                .map(|w| PartitionKeys::new(&w.partition_by, &child_schema))
                .collect();
            let mut cached_child_infallible: Option<bool> = None;
            let (push, keep) = split_ordered(conjuncts, schema, |c| {
                safe && partition_filter(c, schema, &child_schema, &partitions, || {
                    allow_inverse
                        && *cached_child_infallible
                            .get_or_insert_with(|| analysis.is_safe_plan(child, scope))
                })
            });
            let changed = push_child_filter_tracked(child, push, analysis);
            let next_known = (changed && keep.is_empty())
                .then_some(known_child_nodes)
                .flatten();
            Ok((
                Transformed {
                    data: wrap_filter(input, keep),
                    transformed: changed,
                },
                next_known,
            ))
        }
        LogicalPlan::Union {
            inputs,
            schema,
            all,
        }
        | LogicalPlan::SetOperation {
            inputs,
            schema,
            all,
            ..
        } => {
            if set_operation && !inputs.iter().all(super::equivalence::plan_is_infallible) {
                return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
            }
            let branches: Vec<_> = inputs.iter().map(LogicalPlan::schema).collect();
            let legacy_union_only =
                !allow_inverse || !inputs.iter().all(|b| analysis.is_safe_plan(b, scope));
            if legacy_union_only {
                let legacy_eligible = !set_operation
                    && schema_has_unique_legacy_keys(schema)
                    && branches.iter().all(|b| {
                        b.len() == schema.len()
                            && schema
                                .fields
                                .iter()
                                .zip(&b.fields)
                                .all(|(o, f)| o.data_type == f.data_type)
                            && schema_has_unique_legacy_keys(b)
                    });
                if !legacy_eligible {
                    return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
                }
            }
            let (push, keep) = split_ordered(conjuncts, schema, |c| {
                expr_is_infallible(c, Some(schema))
                    && map_columns(c, |e| {
                        let f = schema.field(slot(e, schema)?);
                        if legacy_union_only && column_key(e) != Some(f.key()) {
                            return None;
                        }
                        (((!set_operation && *all) || is_substitutable_eq_type(&f.data_type))
                            && branches
                                .iter()
                                .all(|b| branch_column(e, schema, b).is_some()))
                        .then(|| col_ref(f))
                    })
                    .is_some()
            });
            let Some(pushed) = combine_conjunction(push) else {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            };
            for (branch_plan, branch) in inputs.iter_mut().zip(branches) {
                let mapped = map_columns(&pushed, |e| branch_column(e, schema, &branch)).unwrap();
                #[cfg(test)]
                TEST_UNION_COPY_BYTES.set(TEST_UNION_COPY_BYTES.get() + predicate_bytes(&mapped));
                push_child_filter_tracked(branch_plan, vec![mapped], analysis);
            }
            Ok((Transformed::yes(wrap_filter(input, keep)), None))
        }
        LogicalPlan::TableScan(spec) if spec.limit.is_none() => {
            let schema = super::bindings::scan_schema(spec);
            let mut conjuncts = conjuncts;
            if let Some(indices) = &spec.projection {
                let projected = schema.project(indices)?;
                conjuncts
                    .retain(|e| super::bindings::same_scan_slots(e, &projected, &schema, indices));
            }
            let index = SchemaSlotIndex::new(&schema);
            let key = |e: &Expr| {
                #[cfg(test)]
                TEST_SCAN_FILTER_PROBES.with(|c| c.set(c.get() + 1));
                ExprKey::with_index(e, &index)
            };
            let mut seen: HashSet<_> = spec.filters.iter().filter_map(key).collect();
            let mut added = false;
            let bounds = conjuncts
                .iter()
                .flat_map(|c| scan_bounds(c, &schema))
                .collect::<Vec<_>>();
            for c in conjuncts.into_iter().chain(bounds) {
                // Keep unresolved predicates in the executable filter only.
                if key(&c).is_some_and(|k| seen.insert(k)) {
                    spec.filters.push(c);
                    added = true;
                }
            }
            let filter_node = LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            };
            if added {
                Ok((Transformed::yes(filter_node), None))
            } else {
                Ok((Transformed::no(filter_node), None))
            }
        }
        LogicalPlan::Filter {
            input: inner,
            predicate: inner_pred,
        } => {
            let mut merged = split_conjunction(inner_pred.take());
            {
                let schema = inner.schema_ref();
                let mut seen: HashSet<_> = merged
                    .iter()
                    .filter_map(|p| ExprKey::new(p, &schema))
                    .collect();
                merged.extend(
                    conjuncts
                        .into_iter()
                        .filter(|c| ExprKey::new(c, &schema).is_none_or(|k| seen.insert(k))),
                );
            }
            let combined = combine_conjunction(merged).unwrap();
            analysis.forget_node(inner.as_ref());
            let (res, next_known) = push_filter_through(
                inner.take(),
                combined,
                scope,
                definitions,
                analysis,
                allow_inverse,
                None,
                stats,
            )?;
            Ok((Transformed::yes(res.data), next_known))
        }
        LogicalPlan::Project {
            input: proj_input,
            exprs,
            schema,
        } => {
            let source = proj_input.schema_ref();
            let mut mapping = build_pushdown_map(schema, exprs, &source);
            // A slot can be unambiguous by qualifier even when its output key
            // is duplicated. Substituting it can skip evaluation of a sibling.
            let mut exact_keys_only = false;
            let collisions = schema_legacy_key_collisions(schema);
            let needs_proof = conjuncts_need_new_key_proof(&conjuncts, schema, &collisions);
            let child_safe_fast =
                needs_proof && allow_inverse && analysis.is_safe_plan(proj_input, scope);
            let mut proof = None;
            let mut prove_siblings = || {
                #[cfg(test)]
                TEST_PROJECT_PROPERTY_WALKS.with(|c| c.set(c.get() + 1));
                let props = LogicalProperties::in_scope_mut(proj_input, scope);
                let siblings = project_siblings_infallible(exprs, &source, &props);
                let inverse =
                    siblings && (props.infallible || analysis.is_safe_plan(proj_input, scope));
                (props, siblings, inverse)
            };
            if needs_proof {
                // Fast path: check enclosing safety, memoized child safety, and local
                // expression infallibility before walking the subtree for LogicalProperties.
                let new_key_safe = child_safe_fast
                    && (exprs.iter().all(|e| expr_is_infallible(e, Some(&source)))
                        || proof.get_or_insert_with(&mut prove_siblings).2);
                if !new_key_safe {
                    exact_keys_only = true;
                    for (i, entry) in mapping.iter_mut().enumerate() {
                        if collisions.contains(&i) {
                            *entry = None;
                        }
                    }
                }
            }
            let existing = known_child_nodes.unwrap_or_else(|| existing_filter_nodes(proj_input));
            let (pushable, keep) = split_mapped_conjuncts(
                conjuncts,
                schema,
                proj_input,
                &mapping,
                MappedConjunctOptions {
                    coarse: None,
                    exact_keys_only,
                    existing_nodes: existing,
                },
                |c| {
                    if !allow_inverse || !offset::may_invert(c, schema, exprs) {
                        return None;
                    }
                    let (props, _, inverse_safe) = proof.get_or_insert_with(&mut prove_siblings);
                    (*inverse_safe)
                        .then(|| offset::inverse(c, schema, exprs, proj_input, props))
                        .flatten()
                },
            );
            if !push_child_filter_tracked(proj_input, pushable, analysis) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            let next_known = keep.is_empty().then_some(existing);
            Ok((Transformed::yes(wrap_filter(input, keep)), next_known))
        }
        LogicalPlan::SubqueryAlias {
            input: sub_input,
            alias,
            ..
        } => {
            let stripped = strip_qualifier(predicate, alias)?;
            push_child_filter_tracked(sub_input, vec![stripped], analysis);
            Ok((Transformed::yes(input), known_child_nodes))
        }
        LogicalPlan::Aggregate {
            default_groups,
            input: agg_input,
            group_exprs,
            aggr_exprs,
            schema,
        } => {
            let source = agg_input.schema();
            let count = default_groups.len();
            if count > 0 {
                let valid_defaults =
                    validate_default_groups(default_groups, group_exprs, &source, schema).is_ok();
                if !valid_defaults
                    || !analysis.is_safe_plan(agg_input, scope)
                    || !aggr_exprs_safe_for_pushdown(
                        aggr_exprs,
                        agg_input,
                        &source,
                        schema,
                        group_exprs.len(),
                    )
                    || !group_exprs
                        .iter()
                        .all(|e| expr_is_infallible(e, Some(&source)))
                {
                    return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
                }
                if allow_inverse && expr_is_infallible(&predicate, Some(schema)) {
                    let rejects = rejected_constants(&conjuncts, schema);
                    default_groups.retain(|row| {
                        !row.iter()
                            .take(group_exprs.len())
                            .enumerate()
                            .any(|(i, v)| rejects(i, v))
                    });
                }
            }
            let pruned = count != default_groups.len();
            if group_exprs.is_empty() || !default_groups.is_empty() {
                return Ok((
                    Transformed {
                        data: wrap_filter(input, conjuncts),
                        transformed: pruned,
                    },
                    None,
                ));
            }
            let mut group_map = build_pushdown_map(schema, group_exprs, &source);
            let mut exact_keys_only = false;
            let collisions = schema_legacy_key_collisions(schema);
            if conjuncts_need_new_key_proof(&conjuncts, schema, &collisions) {
                let agg_safe = allow_inverse
                    && (count > 0
                        || (analysis.is_safe_plan(agg_input, scope)
                            && group_exprs
                                .iter()
                                .all(|e| expr_is_infallible(e, Some(&source)))
                            && aggr_exprs_safe_for_pushdown(
                                aggr_exprs,
                                agg_input,
                                &source,
                                schema,
                                group_exprs.len(),
                            )));
                if !agg_safe {
                    exact_keys_only = true;
                    for (i, entry) in group_map.iter_mut().enumerate() {
                        if collisions.contains(&i) {
                            *entry = None;
                        }
                    }
                }
            }
            // Grouping merges -0.0 with 0.0, so aggregates see members a filter could split.
            let coarse = schema
                .fields
                .iter()
                .take(group_exprs.len())
                .map(|f| !is_substitutable_eq_type(&f.data_type))
                .collect::<Vec<_>>();
            let existing = if pruned {
                existing_filter_nodes(agg_input)
            } else {
                known_child_nodes.unwrap_or_else(|| existing_filter_nodes(agg_input))
            };
            let (pushable, keep) = split_mapped_conjuncts(
                conjuncts,
                schema,
                agg_input,
                &group_map,
                MappedConjunctOptions {
                    coarse: Some(&coarse),
                    exact_keys_only,
                    existing_nodes: existing,
                },
                |_| None,
            );
            let pushed_child = push_child_filter_tracked(agg_input, pushable, analysis);
            if !pushed_child && !pruned {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            let next_known = (keep.is_empty() && pushed_child).then_some(existing);
            Ok((Transformed::yes(wrap_filter(input, keep)), next_known))
        }
        LogicalPlan::AsofJoin {
            left,
            right,
            join_type,
            schema,
            ..
        } => {
            // An unmatched left row may not reach this filter, so a pushed conjunct
            // must not fail on it. Newly enabled qualified/duplicate-slot
            // classifications also require both join inputs to be safe so neither
            // the left push nor subsequent equivalence propagation can suppress errors.
            let columns = JoinColumns::new(left, right, Some((schema, (*join_type).into())));
            let mut legacy_keys = None;
            let both_sides_safe = allow_inverse
                && analysis.is_safe_plan(left, scope)
                && analysis.is_safe_plan(right, scope);
            let (push_left, keep) = split_ordered(conjuncts, schema, |c| {
                columns.side(c) == JoinSide::Left
                    && goose_function::expr_is_infallible(c, Some(schema))
                    && (both_sides_safe || {
                        let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                        legacy_join_side(c, lk, rk) == JoinSide::Left
                    })
            });
            if !push_child_filter_tracked(left, push_left, analysis) {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }
            Ok((Transformed::yes(wrap_filter(input, keep)), None))
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            schema,
        } => {
            // A WHERE restriction may remove a pair before its ON residual runs.
            if !join_exprs_safe(&left.schema_ref(), &right.schema_ref(), on, filter.as_ref()) {
                return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
            }
            let columns = JoinColumns::new(left, right, Some((schema, *join_type)));
            let mut single_right_at_most_one = None;
            let mut push_left = Vec::new();
            let mut push_right = Vec::new();
            let mut keep_above = Vec::new();
            let mut pushed_any = false;
            let mut saw_fallible_keep = false;
            let key_pair = |a: &Expr, b: &Expr| {
                let left = ExprKey::new(a, &columns.left_schema)?;
                let right = ExprKey::new(b, &columns.right_schema)?;
                Some((left, right))
            };
            let mut existing_on: Option<HashSet<_>> = None;
            let mut existing_filter: Option<HashSet<_>> = None;
            let mut legacy_keys: Option<(
                HashSet<goose_types::ColumnKey>,
                HashSet<goose_types::ColumnKey>,
            )> = None;

            for c in conjuncts {
                let side = columns.side(&c);
                if !expr_is_infallible(&c, Some(schema)) {
                    if saw_fallible_keep || !matches!(*join_type, JoinType::Inner | JoinType::Cross)
                    {
                        saw_fallible_keep |= !expr_is_total_for_filter(&c, schema);
                        keep_above.push(c);
                        continue;
                    }
                    let side_safe = match side {
                        JoinSide::Both => true,
                        JoinSide::Left | JoinSide::Right => {
                            if analysis.is_safe_plan(left, scope)
                                && analysis.is_safe_plan(right, scope)
                            {
                                true
                            } else {
                                let (target, target_schema): (&LogicalPlan, &Schema) =
                                    if side == JoinSide::Left {
                                        (left, &columns.left_schema)
                                    } else {
                                        (right, &columns.right_schema)
                                    };
                                is_cross_side_in_join(&c, target, target_schema, analysis)
                            }
                        }
                        JoinSide::Neither | JoinSide::Unresolved => false,
                    };
                    if !side_safe
                        || !offset::safe_equality(
                            &c,
                            left,
                            right,
                            &columns,
                            definitions,
                            stats,
                            &mut analysis.bounds,
                        )
                    {
                        saw_fallible_keep |= !expr_is_total_for_filter(&c, schema);
                        keep_above.push(c);
                        continue;
                    }
                }
                if side == JoinSide::Both
                    && matches!(
                        c,
                        Expr::BinaryExpr {
                            op: BinaryOp::Or,
                            ..
                        }
                    )
                {
                    if !saw_fallible_keep {
                        let both_safe = allow_inverse
                            && analysis.is_safe_plan(left, scope)
                            && analysis.is_safe_plan(right, scope);
                        if matches!(
                            *join_type,
                            JoinType::Inner | JoinType::Cross | JoinType::Left
                        ) && let Some(p) = side_predicate_by(&c, schema, |e| {
                            columns.side(e) == JoinSide::Left
                                && (both_safe || {
                                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                    legacy_join_side(e, lk, rk) == JoinSide::Left
                                })
                        }) && push_implied_in(left, p, Some(analysis), Some(scope))?
                        {
                            pushed_any = true;
                        }
                        if matches!(
                            *join_type,
                            JoinType::Inner | JoinType::Cross | JoinType::Right
                        ) && let Some(p) = side_predicate_by(&c, schema, |e| {
                            columns.side(e) == JoinSide::Right
                                && (both_safe || {
                                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                    legacy_join_side(e, lk, rk) == JoinSide::Right
                                })
                        }) && push_implied_in(right, p, Some(analysis), Some(scope))?
                        {
                            pushed_any = true;
                        }
                    }
                    keep_above.push(c);
                    continue;
                }
                // Match SQL join-pushdown semantics on `main`: standard infallible single-side
                // filters and equijoin keys (e.g. TPC-DS Q24 `c_birth_country <> upper(ca_country)
                // AND s_zip = ca_zip AND s_market_id = 8`) still push past an earlier fallible
                // WHERE conjunct, while newly enabled duplicate-name/mixed-identity slot
                // classifications require BOTH join inputs to be infallible (so neither direct
                // pushdown nor cross-iteration equivalence propagation can reach a fallible
                // input) and no prior fallible WHERE.
                if saw_fallible_keep {
                    let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                    if side != legacy_join_side(&c, lk, rk) {
                        keep_above.push(c);
                        continue;
                    }
                }
                match (side, *join_type) {
                    (
                        JoinSide::Left,
                        JoinType::Inner
                        | JoinType::Cross
                        | JoinType::LeftMark
                        | JoinType::LeftMarkIn
                        | JoinType::Single
                        | JoinType::Left
                        | JoinType::LeftSemi
                        | JoinType::LeftAnti,
                    ) => {
                        if *join_type == JoinType::Single
                            && !*single_right_at_most_one.get_or_insert_with(|| {
                                #[cfg(test)]
                                TEST_SINGLE_RIGHT_DERIVATIONS.with(|c| c.set(c.get() + 1));
                                LogicalProperties::in_scope_mut(right, scope)
                                    .max_rows
                                    .is_some_and(|n| n <= 1)
                            })
                        {
                            keep_above.push(c);
                            continue;
                        }
                        if !allow_inverse
                            || !analysis.is_safe_plan(left, scope)
                            || !analysis.is_safe_plan(right, scope)
                        {
                            let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                            if legacy_join_side(&c, lk, rk) != JoinSide::Left {
                                keep_above.push(c);
                                continue;
                            }
                        }
                        push_left.push(c);
                    }
                    (JoinSide::Right, JoinType::Inner | JoinType::Cross | JoinType::Right) => {
                        if !allow_inverse
                            || !analysis.is_safe_plan(left, scope)
                            || !analysis.is_safe_plan(right, scope)
                        {
                            let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                            if legacy_join_side(&c, lk, rk) != JoinSide::Right {
                                keep_above.push(c);
                                continue;
                            }
                        }
                        push_right.push(c);
                    }
                    (JoinSide::Both, JoinType::Inner | JoinType::Cross) => {
                        if let Some(keys) = columns.equijoin(&c) {
                            if !allow_inverse
                                || saw_fallible_keep
                                || !analysis.is_safe_plan(left, scope)
                                || !analysis.is_safe_plan(right, scope)
                            {
                                let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                if !matches!(
                                    (
                                        legacy_join_side(&keys.0, lk, rk),
                                        legacy_join_side(&keys.1, lk, rk),
                                    ),
                                    (JoinSide::Left, JoinSide::Right)
                                        | (JoinSide::Right, JoinSide::Left)
                                ) {
                                    keep_above.push(c);
                                    continue;
                                }
                            }
                            let Some(norm_pair) = key_pair(&keys.0, &keys.1) else {
                                keep_above.push(c);
                                continue;
                            };
                            let on_index = existing_on.get_or_insert_with(|| {
                                on.iter().filter_map(|(a, b)| key_pair(a, b)).collect()
                            });
                            if on_index.insert(norm_pair) {
                                on.push(keys);
                            }
                            *join_type = JoinType::Inner;
                        } else {
                            if saw_fallible_keep {
                                keep_above.push(c);
                                continue;
                            }
                            if !allow_inverse
                                || !analysis.is_safe_plan(left, scope)
                                || !analysis.is_safe_plan(right, scope)
                            {
                                let (lk, rk) = legacy_key_sets(&mut legacy_keys, &columns);
                                if legacy_join_side(&c, lk, rk) != JoinSide::Both {
                                    keep_above.push(c);
                                    continue;
                                }
                            }
                            let Some(nc) = ExprKey::new(&c, schema) else {
                                keep_above.push(c);
                                continue;
                            };
                            let filter_index = existing_filter.get_or_insert_with(|| {
                                filter
                                    .iter()
                                    .cloned()
                                    .flat_map(split_conjunction)
                                    .filter_map(|part| ExprKey::new(&part, schema))
                                    .collect()
                            });
                            if filter_index.insert(nc) {
                                *filter = Some(match filter.take() {
                                    Some(prev) => prev.and(c),
                                    None => c,
                                });
                            }
                        }
                    }
                    _ => {
                        keep_above.push(c);
                        continue;
                    }
                }
                pushed_any = true;
            }

            if !pushed_any {
                return Ok((
                    Transformed::no(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                    None,
                ));
            }

            push_child_filter_tracked(left, push_left, analysis);
            push_child_filter_tracked(right, push_right, analysis);
            Ok((Transformed::yes(wrap_filter(input, keep_above)), None))
        }
        LogicalPlan::Sort {
            input: sort_input,
            exprs,
        } => {
            let source = sort_input.schema_ref();
            if !exprs
                .iter()
                .all(|s| expr_is_infallible(&s.expr, Some(&source)))
            {
                return Ok((Transformed::no(wrap_filter(input, conjuncts)), None));
            }
            push_child_filter_tracked(sort_input, vec![predicate], analysis);
            Ok((Transformed::yes(input), known_child_nodes))
        }
        LogicalPlan::Distinct { input: dist_input } => {
            let schema = dist_input.schema();
            let (push, keep) = split_ordered(conjuncts, &schema, |c| {
                expr_is_infallible(c, Some(&schema))
                    && (respects_value_equality(c, &schema)
                        || map_columns(c, |e| {
                            let field = schema.field(slot(e, &schema)?);
                            is_substitutable_eq_type(&field.data_type).then(|| col_ref(field))
                        })
                        .is_some())
            });
            let changed = push_child_filter_tracked(dist_input, push, analysis);
            let next_known = (changed && keep.is_empty())
                .then_some(known_child_nodes)
                .flatten();
            Ok((
                Transformed {
                    data: wrap_filter(input, keep),
                    transformed: changed,
                },
                next_known,
            ))
        }
        LogicalPlan::WithCtes { body, .. }
            if expr_is_infallible(&predicate, Some(&body.schema_ref())) =>
        {
            push_child_filter_tracked(body, vec![predicate], analysis);
            Ok((Transformed::yes(input), known_child_nodes))
        }
        _ => Ok((
            Transformed::no(LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            }),
            None,
        )),
    }
}

// Normalize the implied filter through the child before testing for change.
// Existing scan predicates and stacked filters deduplicate after alias substitution.
pub(super) fn push_implied(child: &mut LogicalPlan, predicate: Expr) -> Result<bool, IrError> {
    #[cfg(test)]
    TEST_PUSH_IMPLIED_CALLS.with(|c| c.set(c.get() + 1));
    push_implied_in(child, predicate, None, None)
}

fn push_implied_in(
    child: &mut LogicalPlan,
    predicate: Expr,
    outer_analysis: Option<&mut super::equivalence::CteBlockAnalysis>,
    scope: Option<&mut HashMap<u64, LogicalProperties>>,
) -> Result<bool, IrError> {
    let mut empty_scope;
    let scope = match scope {
        Some(s) => s,
        None => {
            empty_scope = HashMap::new();
            &mut empty_scope
        }
    };
    // Look for the form that ordinary pushdown stores, including through wrappers.
    let predicate = normalize_predicate(predicate, &child.schema_ref())?.data;
    if Enforced::all(
        split_conjunction(predicate.clone())
            .iter()
            .map(|part| super::equivalence::enforced(child, part, scope)),
    ) != Enforced::No
    {
        return Ok(false);
    }
    #[cfg(test)]
    TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(c.get() + 1));
    let filter = LogicalPlan::Filter {
        input: Box::new(child.clone()),
        predicate,
    };
    let mut analysis = super::equivalence::CteBlockAnalysis::analyze(&filter);
    let mut root_scope = HashMap::new();
    let mut structural_scope = HashMap::new();
    let out = push_in_scope(
        filter,
        &mut root_scope,
        &mut structural_scope,
        &HashMap::new(),
        &mut analysis,
        false,
        false,
        None,
        None,
    )?;
    if out.plan.data == *child {
        return Ok(false);
    }
    if let Some(outer) = outer_analysis {
        outer.forget_subtree(child);
    }
    *child = out.plan.data;
    Ok(true)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum JoinSide {
    Left,
    Right,
    Both,
    Neither,
    Unresolved,
}

pub(super) struct JoinColumns<'a> {
    left_schema: Schema,
    right_schema: Schema,
    merged: Schema,
    output: Option<(&'a Schema, usize)>,
}

impl<'a> JoinColumns<'a> {
    // ON sees both inputs. WHERE can only use positions forwarded by the join.
    pub(super) fn new(
        left: &LogicalPlan,
        right: &LogicalPlan,
        output: Option<(&'a Schema, JoinType)>,
    ) -> Self {
        let left_schema = left.schema();
        let right_schema = right.schema();
        let merged = left_schema.merge(&right_schema);
        let output = output.map(|(schema, kind)| {
            let width = match kind {
                JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::LeftMarkIn
                | JoinType::Single => left_schema.len(),
                JoinType::RightSemi => 0,
                _ => merged.len(),
            };
            (schema, width)
        });
        Self {
            left_schema,
            right_schema,
            merged,
            output,
        }
    }
    pub(super) fn side(&self, expr: &Expr) -> JoinSide {
        let left_len = self.left_schema.len();
        let mut saw_left = false;
        let mut saw_right = false;
        let mut unresolved = false;
        expr.any_expr(&mut |e| {
            if !matches!(e, Expr::Column { .. }) {
                return false;
            }
            let merged = slot(e, &self.merged);
            if let Some((schema, width)) = self.output {
                #[cfg(test)]
                TEST_JOIN_OUTPUT_LOOKUPS.with(|c| c.set(c.get() + 1));
                if slot(e, schema).is_none_or(|i| {
                    i >= width
                        || merged != Some(i)
                        || schema.field(i).data_type != self.merged.field(i).data_type
                }) {
                    unresolved = true;
                    return true;
                }
            }
            match merged {
                Some(i) if i < left_len => {
                    if slot(e, &self.left_schema) == Some(i) {
                        saw_left = true;
                    } else {
                        unresolved = true;
                    }
                }
                Some(i) => {
                    if slot(e, &self.right_schema) == Some(i - left_len) {
                        saw_right = true;
                    } else {
                        unresolved = true;
                    }
                }
                None => unresolved = true,
            }
            unresolved
        });
        if unresolved {
            return JoinSide::Unresolved;
        }
        match (saw_left, saw_right) {
            (true, false) => JoinSide::Left,
            (false, true) => JoinSide::Right,
            (true, true) => JoinSide::Both,
            (false, false) => JoinSide::Neither,
        }
    }
    fn equijoin(&self, expr: &Expr) -> Option<(Expr, Expr)> {
        let Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } = expr
        else {
            return None;
        };
        let (l, r) = match (self.side(left), self.side(right)) {
            (JoinSide::Left, JoinSide::Right) => (left, right),
            (JoinSide::Right, JoinSide::Left) => (right, left),
            _ => return None,
        };
        Some(((**l).clone(), (**r).clone()))
    }
}

fn legacy_join_side(
    expr: &Expr,
    left_keys: &HashSet<goose_types::ColumnKey>,
    right_keys: &HashSet<goose_types::ColumnKey>,
) -> JoinSide {
    let mut refs = HashSet::new();
    expr.referenced_column_keys(&mut refs);
    match (!refs.is_disjoint(left_keys), !refs.is_disjoint(right_keys)) {
        (true, false) if refs.is_subset(left_keys) => JoinSide::Left,
        (false, true) if refs.is_subset(right_keys) => JoinSide::Right,
        (true, true) => JoinSide::Both,
        _ => JoinSide::Neither,
    }
}

fn strip_qualifier(expr: Expr, alias: &str) -> Result<Expr, IrError> {
    let res = goose_ir::transform_expr_up_infallible(expr, &mut |mut node| match &mut node {
        Expr::Column {
            qualifier: q @ Some(_),
            ..
        } if q.as_deref() == Some(alias) => {
            *q = None;
            Transformed::yes(node)
        }
        _ => Transformed::no(node),
    });
    Ok(res.data)
}

/// Extract common conjuncts so a join key present in every OR arm can become a hash key.
/// SQL AND/OR distribution also holds for UNKNOWN.
///
/// AND evaluates its right operand only where the left is not FALSE, so hoisting a
/// conjunct ahead of the others can evaluate it on rows an arm had already rejected.
/// Even a total conjunct can suppress an earlier error in either arm.
/// A fallible conjunct needs its guards. The hoisted prefix keeps the left arm's
/// order, so `(a <> 0 AND 1 / a > 1) OR (a > 0 AND 1 / a > 1)` stays unchanged.
pub(super) fn factor_common_conjuncts(expr: Expr) -> Result<Transformed<Expr>, IrError> {
    Ok(factor_predicate(expr, None))
}

#[derive(Clone, Copy, Default)]
struct FactorSummary {
    total: bool,
    key: Option<u32>,
    conjunction: Option<usize>,
    nodes: usize,
}

type FactorTerm = (Expr, FactorSummary);

/// Only leaves own an expression. Every other key stores local metadata and
/// the interned IDs of its immediate children in IR traversal order.
#[derive(Hash, PartialEq, Eq)]
enum InternKey {
    Leaf(ExprKey),
    Column(usize, ColumnKey),
    Binary(BinaryOp, DataType, u32, u32),
    Unary(goose_ir::UnaryOp, DataType, u32),
    Alias(String, u32),
    Cast(DataType, u32),
    TryCast(DataType, u32),
    Try(u32),
    IsNull(u32),
    IsNotNull(u32),
    Between(bool, u32, u32, u32),
    InList(bool, Vec<u32>),
    Case(DataType, bool, bool, Vec<u32>),
    Scalar(goose_ir::ScalarFunc, DataType, Vec<u32>),
    Grouping(Vec<u32>),
    Aggregate(AggFunc, DataType, bool, bool, Vec<(bool, bool)>, Vec<u32>),
}

#[derive(Default)]
struct Factoring<'a> {
    schema: Option<&'a Schema>,
    index: Option<SchemaSlotIndex<'a>>,
    keys: HashMap<InternKey, u32>,
    conjunctions: Vec<[FactorSummary; 2]>,
    remaining: usize,
    changed: bool,
}

fn factor_predicate(expr: Expr, schema: Option<&Schema>) -> Transformed<Expr> {
    let mut nodes = 0usize;
    let mut has_or = false;
    expr.any_expr(&mut |e| {
        nodes += 1;
        has_or |= matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        );
        false
    });
    #[cfg(test)]
    TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + nodes);
    if !has_or {
        return Transformed::no(expr);
    }
    let mut state = Factoring {
        schema,
        index: schema.map(SchemaSlotIndex::new),
        // Limit repeated totality checks and re-splitting rewritten conjunctions
        // to a constant number of full-tree passes across the entire predicate.
        remaining: nodes.saturating_mul(8),
        ..Default::default()
    };
    let (data, _) = state.visit(expr);
    Transformed {
        data,
        transformed: state.changed,
    }
}

impl Factoring<'_> {
    fn intern(&mut self, key: InternKey) -> Option<u32> {
        let id = u32::try_from(self.keys.len()).ok()?;
        Some(*self.keys.entry(key).or_insert(id))
    }

    fn key(&mut self, expr: &Expr, ids: Vec<u32>) -> Option<u32> {
        use InternKey as K;
        let key = match expr {
            // A positional match must also preserve the key which authorized
            // pushdown through a fallible operator.
            Expr::Column { .. } if let Some(index) = &self.index => {
                K::Column(index.unique_slot(expr)?, column_key(expr)?)
            }
            Expr::OuterColumn { .. } if self.index.is_some() => return None,
            Expr::Column { .. }
            | Expr::OuterColumn { .. }
            | Expr::Literal(_)
            | Expr::Wildcard { .. } => {
                #[cfg(test)]
                TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 3);
                K::Leaf(ExprKey::unbound(expr)?)
            }
            Expr::BinaryExpr { op, data_type, .. } => {
                K::Binary(*op, data_type.clone(), ids[0], ids[1])
            }
            Expr::UnaryExpr { op, data_type, .. } => K::Unary(*op, data_type.clone(), ids[0]),
            Expr::Alias { name, .. } => K::Alias(name.clone(), ids[0]),
            Expr::Cast { data_type, .. } => K::Cast(data_type.clone(), ids[0]),
            Expr::TryCast { data_type, .. } => K::TryCast(data_type.clone(), ids[0]),
            Expr::Try(_) => K::Try(ids[0]),
            Expr::IsNull(_) => K::IsNull(ids[0]),
            Expr::IsNotNull(_) => K::IsNotNull(ids[0]),
            Expr::Between { negated, .. } => K::Between(*negated, ids[0], ids[1], ids[2]),
            Expr::InList { negated, .. } => K::InList(*negated, ids),
            Expr::Case {
                operand,
                else_expr,
                data_type,
                ..
            } => K::Case(
                data_type.clone(),
                operand.is_some(),
                else_expr.is_some(),
                ids,
            ),
            Expr::ScalarFunction {
                func, data_type, ..
            } => K::Scalar(*func, data_type.clone(), ids),
            Expr::Grouping(_) => K::Grouping(ids),
            Expr::Aggregate {
                func,
                data_type,
                distinct,
                filter,
                order_by,
                ..
            } => K::Aggregate(
                *func,
                data_type.clone(),
                *distinct,
                filter.is_some(),
                order_by.iter().map(|s| (s.asc, s.nulls_first)).collect(),
                ids,
            ),
            // Never clone opaque plans or use their SQL equality as physical identity.
            Expr::WindowFunction(_)
            | Expr::ScalarSubquery(_)
            | Expr::Exists { .. }
            | Expr::InSubquery { .. } => return None,
        };
        self.intern(key)
    }

    fn spend(&mut self, nodes: usize) -> bool {
        if nodes > self.remaining {
            return false;
        }
        self.remaining -= nodes;
        #[cfg(test)]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + nodes);
        true
    }

    fn logical(&mut self, expr: &Expr, l: FactorSummary, r: FactorSummary) -> FactorSummary {
        #[cfg(test)]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 1);
        let Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } = expr
        else {
            unreachable!()
        };
        // Logical operands must be typed booleans or untyped NULL literals.
        let boolean = |e: &Expr| {
            e.get_type() == DataType::Boolean
                || matches!(e, Expr::Literal(ScalarValue::Null(DataType::Null)))
        };
        let total = l.total && r.total && boolean(left) && boolean(right);
        let key = l
            .key
            .zip(r.key)
            .and_then(|(a, b)| self.intern(InternKey::Binary(*op, data_type.clone(), a, b)));
        let conjunction = (*op == BinaryOp::And).then(|| {
            self.conjunctions.push([l, r]);
            self.conjunctions.len() - 1
        });
        FactorSummary {
            total,
            key,
            conjunction,
            nodes: 1 + l.nodes + r.nodes,
        }
    }

    #[stacksafe::stacksafe]
    fn visit(&mut self, mut expr: Expr) -> FactorTerm {
        #[cfg(test)]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 1);
        if let Expr::BinaryExpr {
            left, op, right, ..
        } = &mut expr
            && op.is_logical()
        {
            let (a, l) = self.visit(left.take());
            let (b, r) = self.visit(right.take());
            **left = a;
            **right = b;
            if *op == BinaryOp::Or {
                if let Some(schema) = self.schema
                    && let Some(merged) = goose_ir::stats::merge_closed_ranges(left, right, schema)
                    // A merged range uses the field's key for both endpoints.
                    && !conjuncts_need_new_key_proof(std::slice::from_ref(&expr), schema, &HashSet::new())
                {
                    self.changed = true;
                    return self.visit(merged);
                }
                if let Some(factored) = self.factor(&mut expr, l, r) {
                    self.changed = true;
                    return factored;
                }
            }
            let summary = self.logical(&expr, l, r);
            return (expr, summary);
        }
        let mut ids = Some(Vec::new());
        let mut children_total = true;
        let mut nodes = 1;
        let expr = goose_ir::map_expr_children_infallible(expr, |child| {
            let (child, summary) = self.visit(child);
            children_total &= summary.total;
            nodes += summary.nodes;
            if let Some(key) = summary.key {
                if let Some(ids) = &mut ids {
                    ids.push(key);
                }
            } else {
                ids = None;
            }
            Transformed::no(child)
        })
        .data;
        let key = ids.and_then(|ids| self.key(&expr, ids));
        // Reuse child proofs for transparent wrappers. The general totality
        // oracle may inspect arbitrarily deep operands, so charge the entire
        // subtree before calling it. An unproven operand retains its guards.
        let total = match &expr {
            Expr::Column { .. } | Expr::OuterColumn { .. } | Expr::Literal(_) => true,
            Expr::Alias { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::TryCast { .. }
            | Expr::UnaryExpr {
                op: goose_ir::UnaryOp::Not | goose_ir::UnaryOp::BitNot,
                ..
            } => children_total,
            Expr::Try(_) => key.is_some(),
            _ => {
                children_total
                    && self.spend(nodes)
                    && expr.is_infallible_with(None, true, &goose_function::scalar_is_total, None)
            }
        };
        (
            expr,
            FactorSummary {
                total,
                key,
                nodes,
                conjunction: None,
            },
        )
    }

    // Split only the summaries until we know the rewrite will succeed.
    fn conjuncts(&mut self, root: FactorSummary) -> Option<Vec<FactorSummary>> {
        let mut pending = vec![root];
        let mut keys = Vec::new();
        while let Some(term) = pending.pop() {
            if !self.spend(1) {
                return None;
            }
            if let Some(i) = term.conjunction {
                let [l, r] = self.conjunctions[i];
                pending.extend([r, l]);
            } else {
                keys.push(term);
            }
        }
        #[cfg(test)]
        TEST_FACTOR_KEYS.set(TEST_FACTOR_KEYS.get() + keys.len());
        Some(keys)
    }

    fn combine(&mut self, (a, l): FactorTerm, op: BinaryOp, (b, r): FactorTerm) -> FactorTerm {
        let expr = goose_ir::binary(a, op, b);
        let summary = self.logical(&expr, l, r);
        (expr, summary)
    }

    fn factor(
        &mut self,
        expr: &mut Expr,
        l: FactorSummary,
        r: FactorSummary,
    ) -> Option<FactorTerm> {
        let Expr::BinaryExpr { left, right, .. } = expr else {
            unreachable!()
        };
        if l.conjunction.is_none() && r.conjunction.is_none() {
            #[cfg(test)]
            TEST_FACTOR_KEYS.set(TEST_FACTOR_KEYS.get() + 2);
            return (l.key.is_some() && l.key == r.key && l.total == r.total)
                .then(|| (right.take(), r));
        }
        let lhs = self.conjuncts(l)?;
        let rhs = self.conjuncts(r)?;
        let matches = common_conjuncts(&lhs, &rhs)?;
        #[cfg(test)]
        TEST_FACTOR_EXPR_NODES.set(TEST_FACTOR_EXPR_NODES.get() + 2 * (lhs.len() + rhs.len()) - 2);
        let mut right: Vec<_> = split_conjunction(right.take())
            .into_iter()
            .zip(rhs)
            .map(Some)
            .collect();
        let mut shared = Vec::new();
        let mut rest = Vec::new();
        for (term, matched) in split_conjunction(left.take())
            .into_iter()
            .zip(lhs)
            .zip(matches)
        {
            if let Some(i) = matched {
                shared.push(right[i].take().expect("each match is used once"));
            } else {
                rest.push(term);
            }
        }
        let mut and = |a, b| self.combine(a, BinaryOp::And, b);
        if let (Some(l), Some(r)) = (
            rest.into_iter().reduce(&mut and),
            right.into_iter().flatten().reduce(&mut and),
        ) {
            shared.push(self.combine(l, BinaryOp::Or, r));
        }
        shared
            .into_iter()
            .reduce(|a, b| self.combine(a, BinaryOp::And, b))
    }
}

fn common_conjuncts(
    left_keys: &[FactorSummary],
    right_keys: &[FactorSummary],
) -> Option<Vec<Option<usize>>> {
    // Pop duplicate matches in their original order without shifting the tail.
    let mut positions = HashMap::<_, Vec<usize>>::new();
    for (i, &FactorSummary { total, key, .. }) in right_keys.iter().enumerate().rev() {
        if let Some(key) = key {
            positions.entry((total, key)).or_default().push(i);
        }
    }
    let mut barriers = right_keys
        .iter()
        .enumerate()
        .filter_map(|(i, term)| (!term.total).then_some(i))
        .peekable();
    let mut last_left = HashMap::new();
    if barriers.peek().is_some() {
        for (i, term) in left_keys.iter().enumerate() {
            if let Some(key) = term.key {
                last_left.insert(key, i);
            }
        }
    }
    let mut taken = vec![false; right_keys.len()];
    let mut checked = 0;
    let mut matches = Vec::with_capacity(left_keys.len());
    for (k, term) in left_keys.iter().enumerate() {
        let matched = term
            .key
            .and_then(|key| positions.get_mut(&(term.total, key))?.pop());
        // Every fallible conjunct must be shared. Until the next one on the
        // right, leaving a left term behind would move it past that guard.
        if let Some(&limit) = barriers.peek() {
            if matched.is_none_or(|i| i > limit) {
                return None;
            }
            if matched == Some(limit) {
                // Earlier right-hand terms must already be shared or occur
                // later on the left. Each disjoint prefix is checked once.
                if (checked..limit).any(|i| {
                    !taken[i]
                        && right_keys[i]
                            .key
                            .as_ref()
                            .and_then(|key| last_left.get(key))
                            .is_none_or(|&j| j <= k)
                }) {
                    return None;
                }
                checked = limit + 1;
                barriers.next();
            }
        }
        if let Some(i) = matched {
            taken[i] = true;
        } else if !term.total {
            return None;
        }
        matches.push(matched);
    }
    (matches.iter().any(Option::is_some) && barriers.next().is_none()).then_some(matches)
}

#[cfg(test)]
mod tests {
    use goose_ir::ScalarFunc;
    use goose_ir::SetOp;
    use goose_ir::TableScanSpec;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::col_typed;
    use goose_ir::lit;
    use goose_ir::scalar_fn;
    use goose_types::DataType;
    use goose_types::Field;
    use goose_types::Schema;

    use super::*;
    use crate::rules::disjunction::TEST_FOLD_EXPR_NODES;
    use crate::rules::equivalence::CteBlockAnalysis;
    use crate::rules::equivalence::TEST_CROSS_INVALIDATE_STEPS;
    use crate::test_utils::filter;
    use crate::test_utils::join;
    use crate::test_utils::project;
    use crate::test_utils::scan;

    fn push(p: LogicalPlan) -> LogicalPlan {
        crate::assert_converges(&p);
        PredicatePushdown.optimize(p).unwrap().0
    }

    fn qualified_x_scan() -> LogicalPlan {
        LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(
                ["l", "r"]
                    .map(|q| Field::new("x", DataType::Int64, true).with_qualifier(q))
                    .to_vec(),
            ),
        ))
    }

    fn missing_x(q: &str) -> Expr {
        goose_ir::col_with_id(
            goose_types::ColumnId(17),
            Some(q.into()),
            "x",
            DataType::Int64,
        )
    }

    #[test]
    fn mapped_and_stacked_filters_index_each_resolved_slot_once() {
        let input = qualified_x_scan();
        let schema = input.schema();
        let projected = project(
            input,
            vec![missing_x("l").alias("a"), missing_x("r").alias("b")],
        );
        let pred = col("a")
            .eq(lit(1i64))
            .and(col("b").eq(lit(1i64)))
            .and(col("a").eq(lit(1i64)));
        TEST_MAPPED_PARTS.with(|c| c.set(0));
        let (out, changed) = PredicatePushdown.optimize(filter(projected, pred)).unwrap();
        assert!(changed);
        assert_eq!(TEST_MAPPED_PARTS.with(std::cell::Cell::get), 3);
        let LogicalPlan::Project { input, .. } = &out else {
            panic!()
        };
        let again = filter((**input).clone(), missing_x("r").eq(lit(1i64)));
        TEST_SCAN_FILTER_PROBES.with(|c| c.set(0));
        let (merged, _) = PredicatePushdown.optimize(again).unwrap();
        let LogicalPlan::Filter { input, predicate } = &merged else {
            panic!()
        };
        let LogicalPlan::TableScan(scan) = input.as_ref() else {
            panic!()
        };
        for parts in [split_conjunction(predicate.clone()), scan.filters.clone()] {
            let slots: Vec<_> = parts
                .iter()
                .map(|p| super::super::bindings::single_slot(p, |e| slot(e, &schema)))
                .collect();
            assert_eq!(slots, [Some(0), Some(1)]);
        }
        assert_eq!(TEST_SCAN_FILTER_PROBES.with(std::cell::Cell::get), 4);
    }

    #[test]
    fn scan_does_not_redirect_a_missing_id_to_a_hidden_column() {
        let mut input = qualified_x_scan();
        let LogicalPlan::TableScan(scan) = &mut input else {
            panic!()
        };
        scan.schema.fields[0].id = Some(goose_types::ColumnId(17));
        scan.projection = Some(vec![1]);
        let plan = filter(input, missing_x("r").eq(lit(1i64)));
        assert_eq!(
            PredicatePushdown.optimize(plan.clone()).unwrap(),
            (plan, false)
        );
    }

    #[test]
    fn partition_matching_probes_only_resolved_subexpressions() {
        let input = qualified_x_scan();
        let schema = input.schema();
        let partition = goose_ir::is_null(missing_x("l"));
        let keys = vec![PartitionKeys::new(&[partition], &schema)];
        for (q, matches, probes) in [("l", true, 1), ("r", false, 2)] {
            TEST_PARTITION_PROBES.with(|c| c.set(0));
            let candidate = goose_ir::is_null(missing_x(q));
            assert_eq!(
                partition_filter(&candidate, &schema, &schema, &keys, || true),
                matches
            );
            assert_eq!(TEST_PARTITION_PROBES.with(std::cell::Cell::get), probes);
        }
    }

    #[test]
    fn plain_partition_key_mismatch_requires_one_child_proof() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let missing = goose_ir::col_with_id(goose_types::ColumnId(17), None, "k", DataType::Int64);
        let predicate = col("k").eq(lit(1i64));
        for (key, safe, expected, calls) in [
            (col("k"), false, true, 0),
            (missing.clone(), false, false, 1),
            (missing, true, true, 1),
        ] {
            let keys = [PartitionKeys::new(&[key], &schema)];
            let mut proofs = 0;
            let push = partition_filter(&predicate, &schema, &schema, &keys, || {
                proofs += 1;
                safe
            });
            assert_eq!((push, proofs), (expected, calls));
        }
    }

    #[test]
    fn nested_window_predicate_builds_keys_only_for_matching_sizes() {
        const DEPTH: usize = 512;
        let schema = qualified_x_scan().schema();
        let chain = |q, depth| (0..depth).fold(missing_x(q), |e, _| goose_ir::is_null(e));
        let candidate = chain("r", DEPTH);
        for (depth, key_nodes) in [(DEPTH + 1, 0), (DEPTH, DEPTH + 1), (1, 2)] {
            let keys = [PartitionKeys::new(&[chain("l", depth)], &schema)];
            TEST_PARTITION_PROBES.set(0);
            TEST_PARTITION_KEY_NODES.set(0);
            assert!(!partition_filter(
                &candidate,
                &schema,
                &schema,
                &keys,
                || panic!()
            ));
            assert_eq!(TEST_PARTITION_PROBES.get(), DEPTH + 1);
            assert_eq!(TEST_PARTITION_KEY_NODES.get(), key_nodes);
        }
    }

    #[test]
    fn unnest_checks_each_input_key_before_using_the_legacy_exception() {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Variant, false),
        ]);
        let missing = goose_ir::col_with_id(goose_types::ColumnId(17), None, "k", DataType::Int64);
        for (key, arg, push) in [
            (col_ref(schema.field(0)), col_ref(schema.field(1)), true),
            (missing.clone(), col_ref(schema.field(1)), false),
            (missing, lit(ScalarValue::Null(DataType::Variant)), true),
        ] {
            let unnest = LogicalPlan::Unnest {
                input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "t",
                    schema.clone(),
                ))),
                fields: vec![Field::new("item", DataType::Variant, true)],
                exprs: vec![arg],
                outer_on: None,
            };
            TEST_UNNEST_COLUMNS.set(0);
            let (out, _) = PredicatePushdown
                .optimize(filter(unnest, key.eq(lit(1i64))))
                .unwrap();
            assert_eq!(matches!(out, LogicalPlan::Unnest { .. }), push);
            assert_eq!(TEST_UNNEST_COLUMNS.get(), 1);
        }
    }

    #[test]
    fn join_filters_only_use_forwarded_output_positions() {
        let values = |names: &[&str]| LogicalPlan::Values {
            schema: Schema::new(
                names
                    .iter()
                    .map(|n| Field::new(*n, DataType::Boolean, true))
                    .collect(),
            ),
            rows: vec![],
        };
        let left = values(&["k", "m"]);
        let right = values(&["j"]);
        let result = Field::new("m", DataType::Boolean, true).with_id(goose_types::ColumnId(17));
        let mut output = left.schema();
        output.fields.push(result.clone());
        for kind in [JoinType::LeftMark, JoinType::LeftMarkIn, JoinType::Single] {
            let columns = JoinColumns::new(&left, &right, Some((&output, kind)));
            TEST_JOIN_OUTPUT_LOOKUPS.with(|c| c.set(0));
            assert_eq!(columns.side(&col("k")), JoinSide::Left);
            assert_eq!(columns.side(&col_ref(&result)), JoinSide::Unresolved);
            // The scalar output can also happen to match the right input's slot.
            let merged = left.schema().merge(&right.schema());
            let columns = JoinColumns::new(&left, &right, Some((&merged, kind)));
            assert_eq!(columns.side(&col("j")), JoinSide::Unresolved);
            assert_eq!(TEST_JOIN_OUTPUT_LOOKUPS.with(std::cell::Cell::get), 3);
        }
        let probe = left.schema();
        for kind in [JoinType::LeftSemi, JoinType::LeftAnti] {
            let columns = JoinColumns::new(&left, &right, Some((&probe, kind)));
            assert_eq!(columns.side(&col("j")), JoinSide::Unresolved);
        }
        assert_eq!(
            JoinColumns::new(&left, &right, None).side(&col("j")),
            JoinSide::Right
        );
    }

    #[test]
    fn single_join_derives_right_cardinality_once_for_many_conjuncts() {
        const N: i64 = 4096;
        let right = LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("v", DataType::Int64, false)]),
            rows: (0..N).map(|i| vec![ScalarValue::Int64(i)]).collect(),
        };
        let single = join(scan("t", &["k"]), right, JoinType::Single, vec![], None);
        let predicate = (0..N)
            .map(|i| col("k").neq(lit(i)))
            .reduce(Expr::and)
            .unwrap();
        TEST_SINGLE_RIGHT_DERIVATIONS.with(|c| c.set(0));
        let (out, changed) = PredicatePushdown
            .optimize(filter(single, predicate))
            .unwrap();
        assert_eq!(TEST_SINGLE_RIGHT_DERIVATIONS.with(std::cell::Cell::get), 1);
        assert!(!changed);
        let LogicalPlan::Filter { predicate, .. } = &out else {
            panic!()
        };
        assert_eq!(split_conjunction(predicate.clone()).len(), N as usize);
    }

    #[test]
    fn expand_compares_resolved_alternatives_once_per_row() {
        let mut input = Schema::new(
            ["l", "r"]
                .map(|q| Field::new("x", DataType::Int64, false).with_qualifier(q))
                .to_vec(),
        );
        let id = goose_types::ColumnId(17);
        let x = |q: &str| goose_ir::col_with_id(id, Some(q.into()), "x", DataType::Int64);
        let mut rows = vec![vec![x("l")]; 256];
        rows.push(vec![x("r")]);
        TEST_EXPAND_COMPARISONS.with(|c| c.set(0));
        assert!(expand_invariant_slot(&rows, 0, &input).is_none());
        assert_eq!(
            TEST_EXPAND_COMPARISONS.with(std::cell::Cell::get),
            rows.len() - 1
        );
        assert!(expand_invariant_slot(&[vec![x("missing")]], 0, &input).is_none());
        input.fields[0].id = Some(id);
        assert_eq!(expand_invariant_slot(&rows, 0, &input), Some(&x("l")));
    }

    #[test]
    fn total_functions_cross_unnest_join_and_project() {
        let base = LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(vec![
                Field::new("s", DataType::Utf8, true),
                Field::new("d", DataType::Date32, true),
            ]),
        ));
        let trim = scalar_fn(ScalarFunc::Trim, vec![col("s")]);
        let text = scalar_fn(ScalarFunc::Coalesce, vec![trim, lit("")]);
        let year = scalar_fn(ScalarFunc::ExtractYear, vec![col("d")]);
        let p = project(base, vec![text.alias("name"), year.alias("year")]);
        let left = LogicalPlan::Unnest {
            input: Box::new(p),
            outer_on: None,
            exprs: vec![scalar_fn(ScalarFunc::MakeArray, vec![lit(1i64)])],
            fields: vec![Field::new("v", DataType::Variant, true)],
        };
        let pred = scalar_fn(ScalarFunc::Trim, vec![col("name")])
            .eq(lit("a"))
            .and(col("year").eq(lit(2025i32)));
        let out = push(filter(left, pred));
        assert!(
            matches!(&out, LogicalPlan::Unnest { input, .. } if matches!(&**input, LogicalPlan::Project { input, .. } if matches!(&**input,LogicalPlan::Filter { .. })))
        );
        let cond = scalar_fn(ScalarFunc::Coalesce, vec![col("x"), lit(0i64)]).gt(lit(2i64));
        let out = push(join(
            scan("l", &["x"]),
            scan("r", &["y"]),
            JoinType::Inner,
            vec![],
            Some(cond),
        ));
        assert!(matches!(out, LogicalPlan::Join { filter: None, .. }));
    }

    #[test]
    fn affine_inverse_checks_both_operations() {
        let base = scan("t", &["x"]);
        let bounded = filter(base.clone(), col("x").lte(lit(100i64)));
        let plan = |input, n: i64| {
            filter(
                project(input, vec![(col("x") + lit(5i64)).alias("y")]),
                col("y").gt(lit(n)),
            )
        };
        let out = push(plan(bounded.clone(), 10));
        assert!(out.any_expr(&mut |e| e == &col("x").gt(lit(5i64))));
        for p in [plan(base, 10), plan(bounded, i64::MIN)] {
            assert!(matches!(push(p), LogicalPlan::Filter { .. }));
        }
    }

    #[test]
    fn pushdown_preserves_fallible_sibling_evaluation() {
        let t = LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("s", DataType::Utf8, true),
            ]),
        ));
        let cast = goose_ir::cast(col("s"), DataType::Int64);
        let unnest = LogicalPlan::Unnest {
            input: Box::new(t.clone()),
            exprs: vec![scalar_fn(ScalarFunc::MakeArray, vec![cast])],
            fields: vec![Field::new("v", DataType::Variant, true)],
            outer_on: Some(lit(true)),
        };
        assert!(matches!(
            push(filter(unnest, col("x").eq(lit(1i64)))),
            LogicalPlan::Filter { .. }
        ));
        let q = project(
            filter(t, col("x").lte(lit(10i64))),
            vec![
                (col("x") + lit(1i64)).alias("y"),
                goose_ir::cast(col("s"), DataType::Int64).alias("n"),
            ],
        );
        let out = push(filter(q, col("y").gt(lit(1i64))));
        assert!(!out.any_expr(&mut |e| e == &col("x").gt(lit(0i64))));
    }

    #[test]
    fn qualified_projection_checks_siblings_before_substitution() {
        use ScalarValue::Int64;
        use ScalarValue::Utf8;
        let input = LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![Int64(1), Int64(10), Utf8("2".into())],
                vec![Int64(6), Int64(20), Utf8("bad".into())],
            ],
        };
        let plan = |sibling: Expr| {
            filter(
                LogicalPlan::Project {
                    input: Box::new(input.clone()),
                    exprs: vec![col("a").alias("x"), col("b").alias("x"), sibling.alias("n")],
                    schema: Schema::new(vec![
                        Field::new("x", DataType::Int64, false).with_qualifier("l"),
                        Field::new("x", DataType::Int64, false).with_qualifier("r"),
                        Field::new("n", DataType::Int64, true),
                    ]),
                },
                col_typed(Some("l".into()), "x", DataType::Int64).eq(lit(1i64)),
            )
        };
        let fallible = plan(goose_ir::cast(col("s"), DataType::Int64));
        assert_eq!(
            PredicatePushdown.optimize(fallible.clone()).unwrap(),
            (fallible, false)
        );
        let safe = plan(goose_ir::try_cast(col("s"), DataType::Int64));
        assert!(matches!(
            &PredicatePushdown.optimize(safe).unwrap().0,
            LogicalPlan::Project { input, .. } if matches!(input.as_ref(), LogicalPlan::Filter { .. })
        ));
    }

    #[test]
    fn fallible_join_prefix_blocks_new_side_classifications_and_residuals() {
        let field =
            |q: &str, name: &str| Field::new(name, DataType::Int64, false).with_qualifier(q);
        let left = LogicalPlan::Values {
            schema: Schema::new(vec![
                field("l", "k"),
                Field::new("s", DataType::Utf8, false).with_qualifier("l"),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
            ],
        };
        let right = LogicalPlan::TableScan(TableScanSpec::new(
            "u",
            Schema::new(vec![field("r", "k"), field("r", "b")]),
        ));
        let lk = col_typed(Some("l".into()), "k", DataType::Int64);
        let rk = col_typed(Some("r".into()), "k", DataType::Int64);
        let cast = goose_ir::cast(
            col_typed(Some("l".into()), "s", DataType::Utf8),
            DataType::Int64,
        )
        .gt(lit(0i64));
        for (kind, on, later) in [
            // Newly enabled duplicate-name qualified join pushdown stays blocked after fallible
            // prefix.
            (
                JoinType::Left,
                vec![(lk.clone(), rk.clone())],
                lk.clone().eq(lit(1i64)),
            ),
            // Residual non-equijoin predicates also stay above after a fallible prefix.
            (JoinType::Cross, vec![], lk.lt(rk)),
        ] {
            let plan = filter(
                join(left.clone(), right.clone(), kind, on, None),
                cast.clone().and(later),
            );
            assert_eq!(
                PredicatePushdown.optimize(plan.clone()).unwrap(),
                (plan, false)
            );
        }
    }

    #[test]
    fn division_guard_must_exclude_zero_on_the_divisor_slot() {
        let schema = scan("l", &["x", "y"]).schema();
        let case = |guard| Expr::Case {
            operand: None,
            when_then: vec![(
                guard,
                binary(
                    lit(1i64),
                    BinaryOp::Div,
                    col_typed(None, "x", DataType::Int64),
                ),
            )],
            else_expr: Some(Box::new(lit(ScalarValue::Null(DataType::Float64)))),
            data_type: DataType::Float64,
        };
        assert!(expr_is_total_for_filter(
            &case(col("x").gt(lit(0i64))),
            &schema
        ));
        assert!(!expr_is_total_for_filter(
            &case(col("y").gt(lit(0i64))),
            &schema
        ));
        assert!(!expr_is_total_for_filter(
            &case(col("x").gte(lit(0i64))),
            &schema
        ));
    }

    #[test]
    fn positional_join_keys_preserve_qualified_idless_slots() {
        let x = |q: &str| col_typed(Some(q.into()), "x", DataType::Int64);
        let field = |q: &str| Field::new("x", DataType::Int64, false).with_qualifier(q);
        let left = LogicalPlan::TableScan(TableScanSpec::new("l", Schema::new(vec![field("l")])));
        let right = LogicalPlan::TableScan(TableScanSpec::new(
            "r",
            Schema::new(vec![field("r"), field("s")]),
        ));
        let schema = left.schema().merge(&right.schema());
        assert!(!same_physical_expr(
            &positional_key(&x("l"), &schema, 0).unwrap(),
            &positional_key(&x("r"), &schema, 0).unwrap(),
        ));
        let pred = x("r")
            .lt(x("l"))
            .and(x("s").eq(x("l")))
            .and(x("r").eq(x("l")));
        let input = join(
            left,
            right,
            JoinType::Inner,
            vec![(x("l"), x("r"))],
            Some(x("l").lt(x("r"))),
        );
        let (out, changed) = PredicatePushdown.optimize(filter(input, pred)).unwrap();
        assert!(changed);
        let LogicalPlan::Join { on, filter, .. } = &out else {
            panic!()
        };
        assert_eq!(on, &vec![(x("l"), x("r")), (x("l"), x("s"))]);
        assert_eq!(filter, &Some(x("l").lt(x("r")).and(x("r").lt(x("l")))));
    }

    #[test]
    fn cross_equality_invalidation_visits_each_filter_bucket_once() {
        let base = LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(vec![
                Field::new("x", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
        ));
        let mut stack = project(
            base,
            vec![
                col("x"),
                goose_ir::cast(col("s"), DataType::Int64).alias("y"),
            ],
        );
        for i in 0..100i64 {
            stack = filter(stack, col("x").gt(lit(i)));
        }
        let plan = join(stack, scan("r", &["k"]), JoinType::Cross, vec![], None);
        let LogicalPlan::Join { left, .. } = &plan else {
            panic!()
        };
        let mut analysis = CteBlockAnalysis::analyze(&plan);
        let pred = (col("x") + lit(1i64)).eq(col("y"));
        TEST_CROSS_INSIDE_STEPS.with(|c| c.set(0));
        TEST_CROSS_INVALIDATE_STEPS.with(|c| c.set(0));
        for _ in 0..2 {
            assert!(!is_cross_side_in_join(
                &pred,
                left,
                &left.schema_ref(),
                &mut analysis
            ));
        }
        assert_eq!(TEST_CROSS_INSIDE_STEPS.with(std::cell::Cell::get), 101);
        analysis.forget_subtree(left);
        let steps = TEST_CROSS_INVALIDATE_STEPS.with(std::cell::Cell::get);
        assert_eq!(steps, 102);
        let mut node = left.as_ref();
        loop {
            assert_eq!(
                analysis.get_cross_eq(std::ptr::from_ref(node) as usize, &[0, 0, 1, 1]),
                None
            );
            let LogicalPlan::Filter { input, .. } = node else {
                break;
            };
            node = input;
        }
    }

    #[test]
    fn fallible_join_prefix_blocks_residual_promotion() {
        let input = join(
            scan("t", &["a", "c"]),
            scan("u", &["b"]),
            JoinType::Inner,
            vec![],
            None,
        );
        let pred = (lit(1i64) / col("c"))
            .gt(lit(0.0))
            .and(col("a").lt(col("b")))
            .and(col("b").lt(col("a")));
        let plan = filter(input, pred);
        assert_eq!(push(plan.clone()), plan);
    }

    #[test]
    fn unbounded_sum_preserves_rollup_defaults() {
        let input = scan("t", &["k", "v"]);
        let agg = LogicalPlan::Aggregate {
            aggr_exprs: vec![goose_ir::sum(col_ref(input.schema_ref().field(1)))],
            input: Box::new(input),
            group_exprs: vec![col("k")],
            schema: scan("agg", &["k", "total"]).schema(),
            default_groups: vec![vec![ScalarValue::Null(DataType::Int64)]],
        };
        let plan = filter(agg, goose_ir::is_not_null(col("k")));
        assert_eq!(push(plan.clone()), plan);
    }

    #[test]
    fn repeated_projection_substitution_is_bounded() {
        let mut plan = scan("t", &["s"]);
        for _ in 0..20 {
            let s = col_ref(plan.schema_ref().field(0));
            plan = project(
                plan,
                vec![scalar_fn(ScalarFunc::Coalesce, vec![s.clone(), s]).alias("s")],
            );
        }
        let direct = crate::Optimizer::new()
            .optimize(filter(plan.clone(), col("s").eq(lit(1i64))))
            .unwrap();
        let mut node = &direct;
        while let LogicalPlan::Project { input, .. } = node {
            node = input;
        }
        let LogicalPlan::Filter { predicate, .. } = node else {
            panic!("{node}")
        };
        let mut count = 0;
        predicate.any_expr(&mut |_| {
            count += 1;
            false
        });
        assert!((4..=MAX_SUBSTITUTED_PREDICATE_NODES).contains(&count));

        let body = LogicalPlan::CteRef {
            id: 1,
            schema: plan.schema(),
        };
        let cte_plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                materialized: true,
                plan,
            }],
            body: Box::new(filter(body, col("s").eq(lit(1i64)))),
        };
        let out = crate::Optimizer::new().optimize(cte_plan).unwrap();
        let LogicalPlan::WithCtes { ctes, .. } = &out else {
            panic!()
        };
        assert!(existing_filter_nodes(&ctes[0].plan) <= 128);
    }

    #[test]
    fn projection_and_expand_use_output_slots() {
        let values = |names: &[&str], a: i64, b: i64| LogicalPlan::Values {
            schema: scan("t", names).schema(),
            rows: vec![vec![ScalarValue::Int64(a), ScalarValue::Int64(b)]],
        };
        let proj = project(
            values(&["k", "a"], 0, 8),
            vec![col("a").alias("k"), col("k").alias("original")],
        );
        let k = goose_ir::col_with_id(goose_types::ColumnId(17), None, "k", DataType::Int64);
        let expand = LogicalPlan::Expand {
            input: Box::new(values(&["a", "b"], 1, 2)),
            projections: vec![
                vec![col("a"), col("b")],
                vec![lit(ScalarValue::Null(DataType::Int64)); 2],
            ],
            schema: Schema::new(
                ["l", "r"]
                    .map(|q| Field::new("x", DataType::Int64, true).with_qualifier(q))
                    .to_vec(),
            ),
        };
        for (input, key, n) in [
            (proj, k, 8i64),
            (expand, goose_ir::qualified_col("l", "x"), 1),
        ] {
            let out = PredicatePushdown
                .optimize(filter(input, key.eq(lit(n))))
                .unwrap()
                .0;
            assert!(
                matches!(out.children()[0], LogicalPlan::Filter { predicate, .. } if predicate == &col("a").eq(lit(n)))
            );
        }
    }

    #[test]
    fn fallible_expand_and_sort_preserve_input_rows() {
        let t = LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("s", DataType::Utf8, true),
            ]),
        ));
        let cast = goose_ir::cast(col("s"), DataType::Int64);
        let sort = LogicalPlan::Sort {
            input: Box::new(t.clone()),
            exprs: vec![goose_ir::SortExpr::new(cast.clone(), true, false)],
        };
        let expand = LogicalPlan::Expand {
            input: Box::new(t),
            projections: vec![
                vec![col("a"), cast],
                vec![col("a"), lit(ScalarValue::Null(DataType::Int64))],
            ],
            schema: scan("out", &["a", "n"]).schema(),
        };
        let pred = col("a").lt(col("n")).and(col("n").lte(lit(2i64)));
        let inferred = super::super::equivalence::EquivalencePropagation
            .optimize(filter(expand, pred))
            .unwrap()
            .0;
        for plan in [inferred, filter(sort, col("a").eq(lit(1i64)))] {
            let out = push(plan);
            assert!(
                matches!(out.children()[0], LogicalPlan::Sort { input, .. } | LogicalPlan::Expand { input, .. } if matches!(**input, LogicalPlan::TableScan(_)))
            );
        }
    }

    #[test]
    fn outer_unnest_requires_array_or_null() {
        let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
        let variant = |v| lit(ScalarValue::Variant(v));
        use goose_variant::VariantValue;
        assert!(!unnest_arg_is_safe_array(
            &variant(VariantValue::int(1)),
            &schema
        ));
        assert!(unnest_arg_is_safe_array(
            &variant(VariantValue::json_null()),
            &schema
        ));
        assert!(unnest_arg_is_safe_array(
            &scalar_fn(ScalarFunc::MakeArray, vec![lit(1i64)]),
            &schema
        ));
        assert!(!unnest_arg_is_safe_array(
            &scalar_fn(ScalarFunc::MakeArray, vec![col("s"); 512]),
            &schema
        ));
    }

    #[test]
    fn round4_guards_join_columns_single_join_budget_and_or_absorption() {
        // 1. Mixed unbound/bound qualified join columns classify by merged slot.
        let left_schema = Schema::new(vec![
            Field::new("x", DataType::Utf8, true).with_qualifier("l"),
        ]);
        let right_schema = Schema::new(vec![
            Field::new("x", DataType::Utf8, true)
                .with_qualifier("r")
                .with_id(goose_types::ColumnId(1)),
        ]);
        let l_scan = LogicalPlan::TableScan(TableScanSpec::new("l", left_schema));
        let r_scan = LogicalPlan::TableScan(TableScanSpec::new("r", right_schema));
        let residual =
            scalar_fn(ScalarFunc::Trim, vec![goose_ir::qualified_col("r", "x")]).eq(lit("ok"));
        let pushed_join = push(join(
            l_scan,
            r_scan,
            JoinType::Inner,
            vec![],
            Some(residual),
        ));
        let LogicalPlan::Join { left, right, .. } = &pushed_join else {
            panic!("{pushed_join}")
        };
        assert!(matches!(left.as_ref(), LogicalPlan::TableScan(_)));
        assert!(matches!(right.as_ref(), LogicalPlan::Filter { .. }));

        // 2. SingleJoin with unbounded right side does not push left predicates.
        let vals = |name: &str, xs: &[i64]| LogicalPlan::Values {
            schema: Schema::new(vec![Field::new(name, DataType::Int64, false)]),
            rows: xs.iter().map(|&v| vec![ScalarValue::Int64(v)]).collect(),
        };
        let single = join(
            vals("k", &[0, 1]),
            vals("v", &[7, 8]),
            JoinType::Single,
            vec![],
            Some(col("k").eq(lit(0i64))),
        );
        let single_out = push(filter(single, col("k").eq(lit(1i64))));
        assert!(matches!(single_out, LogicalPlan::Filter { .. }));

        // 3. Oversized conjunct does not starve an independent later conjunct's budget.
        let wide_t = scan("t", &["k", "p"]);
        let proj = project(wide_t, vec![col("k").alias("id"), col("p").alias("pk")]);
        let big_in = Expr::InList {
            expr: Box::new(col("id")),
            list: (0..300i64).map(lit).collect(),
            negated: false,
        };
        let budget_out = push(filter(proj, big_in.and(col("pk").eq(lit(7i64)))));
        assert!(matches!(
            &budget_out,
            LogicalPlan::Filter { input, .. }
                if matches!(
                    input.as_ref(),
                    LogicalPlan::Project { input, .. }
                        if matches!(input.as_ref(), LogicalPlan::Filter { .. })
                )
        ));

        // 4. Transparent Distinct/Sort are counted in existing_filter_nodes.
        let base = scan("t", &["a", "b"]);
        let big_filter = filter(
            base,
            Expr::InList {
                expr: Box::new(col("a")),
                list: (0..252i64).map(lit).collect(),
                negated: false,
            },
        );
        let distinct = LogicalPlan::Distinct {
            input: Box::new(big_filter),
        };
        let proj_d = project(
            distinct,
            vec![scalar_fn(ScalarFunc::Coalesce, vec![col("b"), lit(0i64)]).alias("y")],
        );
        let over_d = push(filter(proj_d, col("y").gt(lit(0i64))));
        assert!(matches!(over_d, LogicalPlan::Filter { .. }));

        // 5. OR absorption with fallible remainder must not drop the error.
        let k0 = col("k").eq(lit(0i64));
        let div = (lit(1i64) / col("c")).gt(lit(0.0));
        assert!(
            !factor_common_conjuncts(k0.clone().and(div).or(k0))
                .unwrap()
                .transformed
        );

        // 6. OR-side extraction uses merged-slot classification for mixed column identities.
        let mix_left = Schema::new(vec![
            Field::new("x", DataType::Int64, true).with_qualifier("l"),
            Field::new("y", DataType::Int64, true)
                .with_qualifier("l")
                .with_id(goose_types::ColumnId(1)),
        ]);
        let mix_right = Schema::new(vec![
            Field::new("x", DataType::Int64, true)
                .with_qualifier("r")
                .with_id(goose_types::ColumnId(2)),
        ]);
        let mix_l = LogicalPlan::TableScan(TableScanSpec::new("l", mix_left));
        let mix_r = LogicalPlan::TableScan(TableScanSpec::new("r", mix_right));
        let or_pred = goose_ir::qualified_col("r", "x")
            .eq(lit(1i64))
            .and(goose_ir::qualified_col("l", "y").eq(lit(2i64)))
            .or(goose_ir::qualified_col("r", "x")
                .eq(lit(3i64))
                .and(goose_ir::qualified_col("l", "y").eq(lit(4i64))));
        let mix_out = push(filter(
            join(mix_l, mix_r, JoinType::Left, vec![], None),
            or_pred,
        ));
        let LogicalPlan::Filter { input, .. } = &mix_out else {
            panic!("{mix_out}")
        };
        let LogicalPlan::Join { left, .. } = input.as_ref() else {
            panic!("{mix_out}")
        };
        let LogicalPlan::Filter { predicate, .. } = left.as_ref() else {
            panic!("{left}")
        };
        assert!(
            !predicate.to_string().contains("r.x"),
            "right-side column leaked into left join input: {predicate}"
        );

        // 6b. Fallible prefix blocks OR-side extraction across a LEFT JOIN.
        let fallible_or_left = Schema::new(vec![
            Field::new("s", DataType::Utf8, true).with_qualifier("l"),
            Field::new("y", DataType::Int64, true)
                .with_qualifier("l")
                .with_id(goose_types::ColumnId(1)),
        ]);
        let fallible_or_right = Schema::new(vec![
            Field::new("x", DataType::Int64, true)
                .with_qualifier("r")
                .with_id(goose_types::ColumnId(2)),
        ]);
        let full_outer_l = LogicalPlan::TableScan(TableScanSpec::new("l", fallible_or_left));
        let full_outer_r = LogicalPlan::TableScan(TableScanSpec::new("r", fallible_or_right));
        let full_outer_pred = Expr::Cast {
            expr: Box::new(goose_ir::qualified_col("l", "s")),
            data_type: DataType::Int64,
        }
        .gt(lit(0i64))
        .and(
            goose_ir::qualified_col("l", "y")
                .eq(lit(2i64))
                .and(goose_ir::qualified_col("r", "x").eq(lit(1i64)))
                .or(goose_ir::qualified_col("l", "y")
                    .eq(lit(4i64))
                    .and(goose_ir::qualified_col("r", "x").eq(lit(3i64)))),
        );
        let full_outer_out = push(filter(
            join(full_outer_l, full_outer_r, JoinType::Left, vec![], None),
            full_outer_pred,
        ));
        let LogicalPlan::Filter {
            input: full_outer_in,
            ..
        } = &full_outer_out
        else {
            panic!("{full_outer_out}")
        };
        let LogicalPlan::Join {
            left: full_outer_left,
            ..
        } = full_outer_in.as_ref()
        else {
            panic!("{full_outer_out}")
        };
        assert!(matches!(
            full_outer_left.as_ref(),
            LogicalPlan::TableScan(_)
        ));

        // 6a. Mixed-identity one-sided predicate behind a fallible prefix stays above Left Join.
        let barrier_l = LogicalPlan::TableScan(TableScanSpec::new(
            "l",
            Schema::new(vec![
                Field::new("s", DataType::Utf8, true)
                    .with_qualifier("l")
                    .with_id(goose_types::ColumnId(0)),
                Field::new("y", DataType::Int64, true)
                    .with_qualifier("l")
                    .with_id(goose_types::ColumnId(1)),
            ]),
        ));
        let barrier_r = LogicalPlan::TableScan(TableScanSpec::new(
            "r",
            Schema::new(vec![
                Field::new("x", DataType::Int64, true)
                    .with_qualifier("r")
                    .with_id(goose_types::ColumnId(2)),
            ]),
        ));
        let barrier_pred = Expr::Cast {
            expr: Box::new(goose_ir::qualified_col("l", "s")),
            data_type: DataType::Int64,
        }
        .gt(lit(0i64))
        .and(goose_ir::qualified_col("l", "y").eq(lit(2i64)));
        let barrier_out = push(filter(
            join(
                barrier_l.clone(),
                barrier_r.clone(),
                JoinType::Left,
                vec![],
                None,
            ),
            barrier_pred,
        ));
        let LogicalPlan::Filter {
            input: barrier_in, ..
        } = &barrier_out
        else {
            panic!("{barrier_out}")
        };
        let LogicalPlan::Join {
            left: barrier_left, ..
        } = barrier_in.as_ref()
        else {
            panic!("{barrier_out}")
        };
        assert!(matches!(barrier_left.as_ref(), LogicalPlan::TableScan(_)));

        // Mixed-identity equijoin behind a fallible prefix also stays above Inner Join.
        let eq_barrier_pred = Expr::Cast {
            expr: Box::new(goose_ir::qualified_col("l", "s")),
            data_type: DataType::Int64,
        }
        .gt(lit(0i64))
        .and(goose_ir::qualified_col("l", "y").eq(col_ref(&barrier_r.schema().fields[0])));
        let eq_barrier_out = push(filter(
            join(barrier_l, barrier_r, JoinType::Inner, vec![], None),
            eq_barrier_pred,
        ));
        let LogicalPlan::Filter {
            input: eq_barrier_in,
            ..
        } = &eq_barrier_out
        else {
            panic!("{eq_barrier_out}")
        };
        let LogicalPlan::Join { on, .. } = eq_barrier_in.as_ref() else {
            panic!("{eq_barrier_out}")
        };
        assert!(
            on.is_empty(),
            "mixed-identity equijoin must stay above: {eq_barrier_out}"
        );

        // 6b. Deep identity-project chain pushes in O(N) without inverse re-derivation.
        let mut id_chain = scan("id_t", &["a", "b"]);
        for _ in 0..256 {
            id_chain = project(id_chain, vec![col("a"), col("b")]);
        }
        let (pushed_chain, changed) = PredicatePushdown
            .optimize(filter(id_chain, col("a").eq(lit(7i64))))
            .unwrap();
        assert!(changed);
        assert!(existing_filter_nodes(&pushed_chain) > 0);
        let mut cur = &pushed_chain;
        while let LogicalPlan::Project { input, .. } = cur {
            cur = input;
        }
        assert!(matches!(cur, LogicalPlan::Filter { .. }));

        // 6c. Wide cross join with 500 distinct equality conjuncts deduplicates in O(N).
        let wide_l_cols: Vec<String> = (0..500).map(|i| format!("l{i}")).collect();
        let wide_r_cols: Vec<String> = (0..500).map(|i| format!("r{i}")).collect();
        let wide_l_refs: Vec<&str> = wide_l_cols.iter().map(String::as_str).collect();
        let wide_r_refs: Vec<&str> = wide_r_cols.iter().map(String::as_str).collect();
        let wide_join = join(
            scan("wl", &wide_l_refs),
            scan("wr", &wide_r_refs),
            JoinType::Cross,
            vec![],
            None,
        );
        let wide_eqs = (0..500)
            .map(|i| col(format!("l{i}")).eq(col(format!("r{i}"))))
            .reduce(Expr::and)
            .unwrap();
        let (wide_out, wide_changed) = PredicatePushdown
            .optimize(filter(wide_join, wide_eqs))
            .unwrap();
        assert!(wide_changed);
        let LogicalPlan::Join { on, .. } = &wide_out else {
            panic!("{wide_out}")
        };
        assert_eq!(on.len(), 500);

        // 7. Window counts toward existing_filter_nodes for Project pushdown budget.
        let win_base = scan("t", &["a", "b"]);
        let win_big = filter(
            win_base,
            Expr::InList {
                expr: Box::new(col("a")),
                list: (0..253i64).map(lit).collect(),
                negated: false,
            },
        );
        let win = LogicalPlan::Window {
            input: Box::new(win_big),
            window_exprs: vec![WindowExpr {
                func: WindowFunc::RowNumber,
                args: vec![],
                partition_by: vec![col("b")],
                order_by: vec![],
                frame: None,
                filter: None,
                output_name: "rn".to_owned(),
                data_type: DataType::Int64,
            }],
            partition_limit: None,
            schema: Schema::new(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Int64, true),
                Field::new("rn", DataType::Int64, false),
            ]),
        };
        let win_proj = project(win, vec![col("b").alias("y")]);
        let win_out = push(filter(win_proj, col("y").gt(lit(0i64))));
        assert!(matches!(win_out, LogicalPlan::Filter { .. }));

        // 8. Long left-associated OR starting with a fallible cast finishes in linear time.
        let deep_schema = Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("k", DataType::Int64, true),
        ]);
        let mut deep_or = Expr::Cast {
            expr: Box::new(col("s")),
            data_type: DataType::Int64,
        }
        .gt(lit(0i64));
        for i in 0..800i64 {
            deep_or = deep_or.or(col("k").eq(lit(i)));
        }
        assert!(!expr_is_total_for_filter(&deep_or, &deep_schema));
    }

    #[test]
    fn repeated_boolean_projections_share_a_conjunction_budget() {
        let schema = Schema::new(vec![Field::new("s", DataType::Boolean, true)]);
        let s = col_ref(schema.field(0));
        let non_dedup = s
            .clone()
            .and(scalar_fn(ScalarFunc::Coalesce, vec![s.clone(), lit(true)]));
        for step in [s.clone().and(s.clone()), non_dedup] {
            let mut plan = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
            for _ in 0..20 {
                plan = project(plan, vec![step.clone().alias("s")]);
            }
            let body = LogicalPlan::CteRef {
                id: 1,
                schema: schema.clone(),
            };
            let out = crate::Optimizer::new()
                .optimize(LogicalPlan::WithCtes {
                    ctes: vec![goose_ir::CteDef {
                        id: 1,
                        materialized: true,
                        plan,
                    }],
                    body: Box::new(filter(body, s.clone())),
                })
                .unwrap();
            fn check(plan: &LogicalPlan) {
                if let LogicalPlan::Filter { predicate, .. } = plan {
                    let mut nodes = 0;
                    predicate.any_expr(&mut |_| {
                        nodes += 1;
                        false
                    });
                    assert!(nodes <= MAX_SUBSTITUTED_PREDICATE_NODES);
                }
                for child in plan.children() {
                    check(child);
                }
            }
            check(&out);
        }
    }

    #[test]
    fn incompatible_expand_literals_survive_for_validation() {
        let t = scan("t", &["k"]);
        for v in [
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Null(DataType::Float64),
            ScalarValue::Null(DataType::Null),
        ] {
            let expand = LogicalPlan::Expand {
                schema: t.schema(),
                input: Box::new(t.clone()),
                projections: vec![vec![lit(v)]],
            };
            let p = filter(expand, col("k").eq(lit(1i64)));
            assert_eq!(PredicatePushdown.optimize(p.clone()).unwrap(), (p, false));
        }
    }

    #[test]
    fn nested_set_pushdown_reserves_all_literal_copies_before_distribution() {
        let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
        let mut tree = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
        for _ in 0..11 {
            tree = LogicalPlan::Union {
                all: true,
                inputs: vec![tree.clone(), tree],
                schema: schema.clone(),
            };
        }
        let set = LogicalPlan::SetOperation {
            op: SetOp::Intersect,
            all: false,
            inputs: vec![tree.clone(), tree],
            schema,
        };
        let predicate = col("s").eq(lit("x".repeat(512 * 1024)));
        assert!(2 * predicate_bytes(&predicate) <= MAX_PROJECTED_PREDICATE_BYTES);
        let plan = filter(set, predicate);
        TEST_UNION_COPY_BYTES.set(0);
        let (out, changed) = PredicatePushdown.optimize(plan.clone()).unwrap();
        assert_eq!(TEST_UNION_COPY_BYTES.get(), 0);
        assert!(!changed && out == plan);
    }

    #[test]
    fn set_filters_use_branch_slots_and_preserve_signed_zero() {
        let arm = |name: &str| {
            LogicalPlan::TableScan(TableScanSpec::new(
                name,
                Schema::new(vec![
                    Field::new(name, DataType::Int64, true),
                    Field::new("s", DataType::Utf8, true),
                    Field::new("f", DataType::Float64, true),
                ]),
            ))
        };
        for op in [SetOp::Intersect, SetOp::Except] {
            for all in [false, true] {
                let set = LogicalPlan::SetOperation {
                    op,
                    all,
                    inputs: vec![arm("a"), arm("b")],
                    schema: arm("x").schema(),
                };
                let zero = col("f").eq(lit(-0.0f64));
                let p = filter(
                    set,
                    col("x")
                        .gt(lit(1i64))
                        .and(col("s").eq(lit("foo")))
                        .and(zero.clone()),
                );
                let res = push(p);
                let LogicalPlan::Filter { input, predicate } = &res else {
                    panic!()
                };
                assert_eq!(*predicate, zero);
                for (branch, key) in input.children().into_iter().zip(["a", "b"]) {
                    assert!(branch.any_expr(&mut |e| e == &col(key).gt(lit(1i64))));
                    assert!(branch.any_expr(&mut |e| e == &col("s").eq(lit("foo"))));
                }
            }
        }
    }

    #[test]
    fn rollup_eliminates_only_rejected_defaults_and_alternatives() {
        let t = scan("t", &["k"]);
        let schema = scan("x", &["k", "id"]).schema();
        let null = ScalarValue::Null(DataType::Int64);
        let expand = LogicalPlan::Expand {
            input: Box::new(t),
            schema: schema.clone(),
            projections: vec![
                vec![col("k"), lit(0i64)],
                vec![lit(null.clone()), lit(1i64)],
                vec![lit(null.clone()), lit(2i64)],
            ],
        };
        let agg = LogicalPlan::Aggregate {
            input: Box::new(expand),
            group_exprs: vec![col("k"), col("id")],
            aggr_exprs: vec![],
            schema,
            default_groups: vec![
                vec![null.clone(), ScalarValue::Int64(1)],
                vec![null.clone(), ScalarValue::Int64(2)],
            ],
        };
        let partial = push(filter(agg.clone(), col("id").lt(lit(2i64))));
        let LogicalPlan::Filter { input, .. } = &partial else {
            panic!()
        };
        assert!(
            matches!(input.as_ref(), LogicalPlan::Aggregate { default_groups, .. } if *default_groups == vec![vec![null, ScalarValue::Int64(1)]])
        );
        let out = push(filter(agg, goose_ir::is_not_null(col("k"))));
        let LogicalPlan::Aggregate {
            input,
            default_groups,
            ..
        } = &out
        else {
            panic!()
        };
        assert!(default_groups.is_empty());
        assert!(
            matches!(input.as_ref(), LogicalPlan::Expand { projections, input, .. } if projections.len() == 1 && matches!(input.as_ref(), LogicalPlan::Filter { .. }))
        );

        // Pruning all default groups beneath an identity Project must recompute child filter
        // budget instead of reusing the pre-prune 0 count and exceeding
        // MAX_SUBSTITUTED_PREDICATE_NODES.
        let big_in = Expr::InList {
            expr: Box::new(col("p")),
            list: (0..254i64).map(lit).collect(),
            negated: false,
        };
        let t_big = filter(scan("t_big", &["k", "p"]), big_in);
        let roll_schema = scan("rx", &["k", "id"]).schema();
        let null_i64 = ScalarValue::Null(DataType::Int64);
        let roll_expand = LogicalPlan::Expand {
            input: Box::new(t_big),
            schema: roll_schema.clone(),
            projections: vec![
                vec![col("k"), lit(0i64)],
                vec![lit(null_i64.clone()), lit(1i64)],
            ],
        };
        let roll_agg = LogicalPlan::Aggregate {
            input: Box::new(roll_expand),
            group_exprs: vec![col("k"), col("id")],
            aggr_exprs: vec![],
            schema: roll_schema,
            default_groups: vec![vec![null_i64, ScalarValue::Int64(1)]],
        };
        let roll_proj = project(roll_agg, vec![col("k"), col("id")]);
        let (roll_out, _) = PredicatePushdown
            .optimize(filter(roll_proj, goose_ir::is_not_null(col("k"))))
            .unwrap();
        fn exact_expr_nodes(expr: &Expr) -> usize {
            let mut n = 0usize;
            expr.any_expr(&mut |_| {
                n += 1;
                false
            });
            n
        }
        fn max_filter_nodes(plan: &LogicalPlan) -> usize {
            let mut max_n = 0usize;
            if let LogicalPlan::Filter { predicate, .. } = plan {
                max_n = exact_expr_nodes(predicate);
            }
            for child in plan.children() {
                max_n = max_n.max(max_filter_nodes(child));
            }
            max_n
        }
        assert!(
            max_filter_nodes(&roll_out) <= MAX_SUBSTITUTED_PREDICATE_NODES,
            "pruned ROLLUP filter must not exceed 256 actual nodes: {}",
            max_filter_nodes(&roll_out)
        );
        // `k IS NOT NULL` pushes through the identity Project, prunes default_groups, and stops
        // above Aggregate rather than merging into the 255-node IN filter below Expand.
        assert!(
            matches!(
                &roll_out,
                LogicalPlan::Project { input, .. }
                    if matches!(
                        input.as_ref(),
                        LogicalPlan::Filter { predicate, input: agg, .. }
                            if *predicate == goose_ir::is_not_null(col("k"))
                                && matches!(
                                    agg.as_ref(),
                                    LogicalPlan::Aggregate { default_groups, .. }
                                        if default_groups.is_empty()
                                )
                    )
            ),
            "expected `k IS NOT NULL` to stay directly above pruned ROLLUP Aggregate: {roll_out}"
        );

        // Literal NaN in Expand must NOT be pruned under `IS NOT NULL`.
        let nan_schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        let nan_expand = LogicalPlan::Expand {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "tf",
                nan_schema.clone(),
            ))),
            schema: nan_schema,
            projections: vec![
                vec![lit(ScalarValue::Float64(f64::NAN))],
                vec![lit(ScalarValue::Null(DataType::Float64))],
            ],
        };
        let nan_out = push(filter(nan_expand, goose_ir::is_not_null(col("f"))));
        let LogicalPlan::Filter { input, .. } = &nan_out else {
            panic!("expected filter above nan expand");
        };
        assert!(
            matches!(input.as_ref(), LogicalPlan::Expand { projections, .. } if projections.len() == 1 && projections[0] == vec![lit(ScalarValue::Float64(f64::NAN))])
        );
    }

    #[test]
    fn only_comparisons_move_below_a_float_grouping_key() {
        let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        let f = col_typed(None, "f", DataType::Float64);
        let text = || Expr::Cast {
            expr: Box::new(f.clone()),
            data_type: DataType::Utf8,
        };
        let wide = Expr::Cast {
            expr: Box::new(f.clone()),
            data_type: DataType::Float64,
        };
        // -0.0 and 0.0 compare equal, so comparisons and numeric casts agree on both.
        for kept in [
            f.clone().eq(lit(0.0f64)),
            f.clone().gt(lit(1.0f64)).or(goose_ir::is_null(f.clone())),
            wide.gt(lit(0i64)),
        ] {
            assert!(respects_value_equality(&kept, &schema), "{kept:?}");
        }
        // Text renders the zeros apart and `1 / f` maps them to opposite infinities.
        for split in [
            text().eq(lit("-0")),
            binary(lit(1.0f64), BinaryOp::Div, f.clone()).lt(lit(0.0f64)),
        ] {
            assert!(!respects_value_equality(&split, &schema), "{split:?}");
        }
    }

    #[test]
    fn deep_alternating_disjunctions_visit_linear_expression_nodes() {
        const DEPTH: usize = 4096;
        let schema = Schema::new(
            ["a", "b"]
                .map(|n| Field::new(n, DataType::Boolean, false))
                .to_vec(),
        );
        let mut chain = col_ref(schema.field(0));
        for i in 1..=DEPTH {
            chain = chain.or(col_ref(schema.field(i % 2)));
        }
        for bound in [true, false] {
            TEST_FACTOR_EXPR_NODES.set(0);
            let out = if bound {
                normalize_predicate(chain.clone(), &schema).unwrap()
            } else {
                factor_common_conjuncts(chain.clone()).unwrap()
            };
            assert!(!out.transformed && out.data == chain);
            let visits = TEST_FACTOR_EXPR_NODES.get();
            assert!(
                (2 * DEPTH..=12 * DEPTH).contains(&visits),
                "{visits} node visits"
            );
        }
    }

    #[test]
    fn normalizing_nested_null_tests_visits_linear_expression_nodes() {
        const DEPTH: usize = 4096;
        let schema = Schema::new(
            ["a", "b"]
                .map(|name| Field::new(name, DataType::Boolean, true))
                .to_vec(),
        );
        let mut expr = col_ref(schema.field(1));
        for _ in 0..DEPTH {
            expr = col_ref(schema.field(0)).or(goose_ir::is_null(expr));
        }
        TEST_FACTOR_EXPR_NODES.set(0);
        let out = factor_common_conjuncts(expr.clone()).unwrap();
        assert!(!out.transformed && out.data == expr);
        assert!((3 * DEPTH..=12 * DEPTH).contains(&TEST_FACTOR_EXPR_NODES.get()));

        TEST_FOLD_EXPR_NODES.set(0);
        TEST_FACTOR_EXPR_NODES.set(0);
        let out = normalize_predicate(expr.clone(), &schema).unwrap();
        assert!(!out.transformed && out.data == expr);
        let folds = TEST_FOLD_EXPR_NODES.get();
        let visits = folds + TEST_FACTOR_EXPR_NODES.get();
        assert!(
            (3 * DEPTH..=7 * DEPTH).contains(&folds),
            "{folds} fold visits"
        );
        assert!(visits <= 20 * DEPTH, "{visits} node visits");

        // A fold at every level must reach a fixed point in a single walk.
        let a = col_ref(schema.field(0));
        let pair = a.clone().eq(lit(true)).or(a.eq(lit(false)));
        let mut nested = col_ref(schema.field(1));
        for _ in 0..DEPTH {
            nested = pair.clone().or(goose_ir::is_null(nested));
        }
        TEST_FOLD_EXPR_NODES.set(0);
        TEST_FACTOR_EXPR_NODES.set(0);
        let first = normalize_predicate(nested, &schema).unwrap();
        assert!(first.transformed);
        let mut lists = 0;
        first.data.any_expr(&mut |e| {
            lists += usize::from(matches!(e, Expr::InList { .. }));
            false
        });
        assert_eq!(lists, DEPTH);
        let second = normalize_predicate(first.data.clone(), &schema).unwrap();
        assert!(!second.transformed && second.data == first.data);
        let visits = TEST_FOLD_EXPR_NODES.get() + TEST_FACTOR_EXPR_NODES.get();
        assert!(visits <= 100 * DEPTH, "{visits} node visits");
    }

    #[test]
    fn factoring_does_not_replace_a_missing_id_with_an_exact_key() {
        let schema = scan("t", &["k", "n"]).schema();
        let missing = goose_ir::col_with_id(goose_types::ColumnId(17), None, "k", DataType::Int64);
        let left = missing.eq(lit(1i64)).and(col("n").gt(lit(0i64)));
        let right = col("k").eq(lit(1i64)).and(col("n").lt(lit(0i64)));
        for predicate in [left.clone().or(right.clone()), right.or(left)] {
            TEST_FACTOR_KEYS.set(0);
            let out = normalize_predicate(predicate.clone(), &schema).unwrap();
            assert_eq!(out.data, predicate);
            assert_eq!(TEST_FACTOR_KEYS.get(), 4);
        }
    }

    #[test]
    fn wide_factoring_indexes_each_conjunct_once_in_arm_order() {
        const WIDTH: usize = 256;
        let schema = Schema::new(
            (0..WIDTH)
                .map(|i| Field::new(format!("k{i}"), DataType::Int64, false))
                .collect(),
        );
        let left = schema
            .fields
            .iter()
            .map(|f| col_ref(f).eq(lit(0i64)))
            .reduce(Expr::and)
            .unwrap();
        for value in [0i64, 1] {
            let right = schema
                .fields
                .iter()
                .rev()
                .map(|f| col_ref(f).eq(lit(value)))
                .reduce(Expr::and)
                .unwrap();
            let predicate = left.clone().or(right);
            TEST_FACTOR_KEYS.set(0);
            let out = normalize_predicate(predicate.clone(), &schema).unwrap();
            assert_eq!(TEST_FACTOR_KEYS.get(), 2 * WIDTH);
            assert_eq!(out.transformed, value == 0);
            assert_eq!(out.data, if value == 0 { left.clone() } else { predicate });
        }
    }

    #[test]
    fn factoring_keeps_fallible_conjuncts_behind_their_guards() {
        let a = col_typed(None, "a", DataType::Int64);
        let ratio = binary(lit(1i64), BinaryOp::Div, a.clone()).gt(lit(1.0f64));
        let positive = a.clone().gt(lit(0i64));
        let negative = a.clone().lt(lit(0i64));

        // `(a <> 0 AND 1 / a > 1) OR (a > 0 AND 1 / a > 1)` must not divide by zero.
        let guarded = a
            .clone()
            .neq(lit(0i64))
            .and(ratio.clone())
            .or(positive.clone().and(ratio.clone()));
        let out = factor_common_conjuncts(guarded.clone()).unwrap();
        assert!(!out.transformed);
        assert_eq!(out.data, guarded);

        // A shared conjunct that leads both arms already runs on every row.
        let leading = ratio
            .clone()
            .and(positive.clone())
            .or(ratio.clone().and(negative.clone()));
        let out = factor_common_conjuncts(leading).unwrap();
        assert!(out.transformed);
        assert_eq!(
            out.data,
            ratio.clone().and(positive.clone().or(negative.clone()))
        );

        // A shared total key must not suppress an earlier division in either arm.
        let key = a.clone().eq(lit(7i64));
        let fallible = ratio.and(key.clone());
        let safe = negative.clone().and(key.clone());
        for pred in [fallible.clone().or(safe.clone()), safe.or(fallible)] {
            assert!(!factor_common_conjuncts(pred).unwrap().transformed);
        }
        let trailing = positive
            .clone()
            .and(key.clone())
            .or(negative.clone().and(key.clone()));
        let out = factor_common_conjuncts(trailing).unwrap();
        assert!(out.transformed);
        assert_eq!(out.data, key.and(positive.or(negative)));
    }

    #[test]
    fn window_pushdown_moves_only_infallible_partition_filters() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
        let a = col_typed(None, "a", DataType::Int64);
        let window = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![a.clone()],
            order_by: vec![],
            frame: None,
            filter: None,
            output_name: "rn".into(),
            data_type: DataType::Int64,
        };
        let mut aliased = window.clone();
        aliased.partition_by = vec![a.clone().alias("pk")];
        let by_alias = LogicalPlan::Window {
            schema: WindowExpr::stage_schema(std::slice::from_ref(&aliased), None, &schema)
                .unwrap(),
            input: Box::new(scan.clone()),
            window_exprs: vec![aliased],
            partition_limit: None,
        };
        let out = push(filter(by_alias, a.clone().eq(lit(1i64))));
        assert!(
            matches!(&out, LogicalPlan::Window { input, .. } if matches!(input.as_ref(), LogicalPlan::Filter { .. }))
        );
        let ts = Schema::new(vec![Field::new("ts", DataType::TimestampMicros, false)]);
        let key = goose_ir::cast(col("ts"), DataType::Date32);
        let mut by_date = window.clone();
        by_date.partition_by = vec![key.clone().alias("day")];
        let by_day = LogicalPlan::Window {
            schema: WindowExpr::stage_schema(std::slice::from_ref(&by_date), None, &ts).unwrap(),
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", ts))),
            window_exprs: vec![by_date],
            partition_limit: None,
        };
        let out = push(filter(by_day, key.gte(lit(ScalarValue::Date32(20089)))));
        assert!(
            matches!(&out, LogicalPlan::Window { input, .. } if matches!(input.as_ref(), LogicalPlan::Filter { .. }))
        );
        let window_schema =
            WindowExpr::stage_schema(std::slice::from_ref(&window), None, &schema).unwrap();
        let ratio = binary(lit(1i64), BinaryOp::Div, a.clone()).gt(lit(1.0f64));
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Window {
                input: Box::new(scan),
                window_exprs: vec![window],
                partition_limit: Some(1),
                schema: window_schema,
            }),
            predicate: a.gt(lit(1i64)).and(ratio.clone()),
        };
        let (plan, changed) = PredicatePushdown.optimize(plan).unwrap();
        assert!(changed);
        let LogicalPlan::Filter { input, predicate } = &plan else {
            panic!("{}", plan.display_tree())
        };
        assert_eq!(*predicate, ratio);
        assert!(matches!(input.as_ref(), LogicalPlan::Window { .. }));
    }

    #[test]
    fn project_pushdown_treats_try_as_recovering_its_inner_errors() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
        let ratio = Expr::Try(Box::new(Expr::BinaryExpr {
            left: Box::new(col("a")),
            op: BinaryOp::IntDiv,
            right: Box::new(col("b")),
            data_type: DataType::Int64,
        }));
        let project = LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![ratio.alias("ratio")],
            schema: Schema::new(vec![Field::new("ratio", DataType::Int64, true)]),
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(project),
            predicate: col("ratio").gt(lit(1i64)),
        };
        let (plan, changed) = PredicatePushdown.optimize(filter).unwrap();
        assert!(changed);
        assert!(matches!(plan, LogicalPlan::Project { .. }));
    }

    #[test]
    fn project_pushdown_guards_duplicates_fallible_exprs_and_outer_columns() {
        let base_schema = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", base_schema));

        // 1. Duplicate output field names must not be pushed down.
        let dup_proj = LogicalPlan::Project {
            input: Box::new(scan.clone()),
            exprs: vec![col("a").alias("x"), col("b").alias("x")],
            schema: Schema::new(vec![
                Field::new("x", DataType::Int64, false),
                Field::new("x", DataType::Int64, false),
            ]),
        };
        let dup_filter = LogicalPlan::Filter {
            input: Box::new(dup_proj),
            predicate: col("x").gt(lit(5i64)),
        };
        let out = PredicatePushdown.optimize(dup_filter).unwrap().0;
        assert!(matches!(out, LogicalPlan::Filter { .. }));

        // 2. Fallible computed alias (a / b AS ratio) must not be pushed below Project.
        let div_proj = LogicalPlan::Project {
            input: Box::new(scan.clone()),
            exprs: vec![
                col("b"),
                Expr::BinaryExpr {
                    left: Box::new(col("a")),
                    op: BinaryOp::IntDiv,
                    right: Box::new(col("b")),
                    data_type: DataType::Int64,
                }
                .alias("ratio"),
            ],
            schema: Schema::new(vec![
                Field::new("b", DataType::Int64, false),
                Field::new("ratio", DataType::Int64, false),
            ]),
        };
        let div_filter = LogicalPlan::Filter {
            input: Box::new(div_proj),
            predicate: col("ratio").gt(lit(1i64)),
        };
        let out = PredicatePushdown.optimize(div_filter).unwrap().0;
        assert!(matches!(out, LogicalPlan::Filter { .. }));

        // 3. Clean column rename IS pushed below Project.
        let clean_proj = LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![col("a").alias("renamed_a")],
            schema: Schema::new(vec![Field::new("renamed_a", DataType::Int64, false)]),
        };
        let clean_filter = LogicalPlan::Filter {
            input: Box::new(clean_proj),
            predicate: col("renamed_a").gt(lit(10i64)),
        };
        let out = PredicatePushdown.optimize(clean_filter).unwrap().0;
        assert!(matches!(out, LogicalPlan::Project { .. }));
    }

    #[test]
    fn nested_window_non_partition_filters_skip_eager_child_property_walk() {
        let mut plan = LogicalPlan::TableScan(TableScanSpec::new(
            "w",
            Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        ));
        for i in 0..200 {
            let rn_name = format!("rn_{i}");
            let mut fields = plan.schema().fields;
            fields.push(Field::new(rn_name.clone(), DataType::Int64, false));
            let win = LogicalPlan::Window {
                input: Box::new(plan),
                window_exprs: vec![WindowExpr {
                    func: WindowFunc::RowNumber,
                    args: vec![],
                    partition_by: vec![col("k")],
                    order_by: vec![],
                    frame: None,
                    filter: None,
                    output_name: rn_name.clone(),
                    data_type: DataType::Int64,
                }],
                partition_limit: None,
                schema: Schema::new(fields),
            };
            plan = LogicalPlan::Filter {
                input: Box::new(win),
                predicate: col(&rn_name).eq(lit(1i64)),
            };
        }
        let (out, changed) = PredicatePushdown.optimize(plan).unwrap();
        assert!(!changed);
        assert!(matches!(out, LogicalPlan::Filter { .. }));
    }

    #[test]
    fn nested_window_expr_key_and_sort_chains_and_malformed_agg() {
        // 1. Nested constant-width projections over Window(PARTITION BY TRIM(s)) with WHERE TRIM(s)
        //    = '2' reuse precomputed O(1) child safety without quadratic walks.
        let mut wplan = LogicalPlan::TableScan(TableScanSpec::new(
            "ws",
            Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
        ));
        let trim_s = Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Trim,
            args: vec![col_typed(None, "s", DataType::Utf8)],
            data_type: DataType::Utf8,
        };
        for i in 0..200 {
            let rn_name = format!("rn_{i}");
            let win = LogicalPlan::Window {
                input: Box::new(wplan),
                window_exprs: vec![WindowExpr {
                    func: WindowFunc::RowNumber,
                    args: vec![],
                    partition_by: vec![trim_s.clone()],
                    order_by: vec![],
                    frame: None,
                    filter: None,
                    output_name: rn_name.clone(),
                    data_type: DataType::Int64,
                }],
                partition_limit: None,
                schema: Schema::new(vec![
                    Field::new("s", DataType::Utf8, true),
                    Field::new(rn_name, DataType::Int64, false),
                ]),
            };
            let proj = LogicalPlan::Project {
                input: Box::new(win),
                exprs: vec![col_typed(None, "s", DataType::Utf8)],
                schema: Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
            };
            wplan = LogicalPlan::Filter {
                input: Box::new(proj),
                predicate: trim_s.clone().eq(lit("2")),
            };
        }
        let (_, w_changed) = PredicatePushdown.optimize(wplan).unwrap();
        assert!(w_changed);

        // 2. 500 stacked Sort nodes over one scan avoid quadratic `input.schema()` walks.
        let mut splan = LogicalPlan::TableScan(TableScanSpec::new(
            "sc",
            Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        ));
        for _ in 0..500 {
            splan = LogicalPlan::Sort {
                input: Box::new(splan),
                exprs: vec![goose_ir::SortExpr {
                    expr: col("k"),
                    asc: true,
                    nulls_first: false,
                }],
            };
        }
        let (_, s_changed) = PredicatePushdown.optimize(splan).unwrap();
        assert!(!s_changed);

        // 3. Malformed global COUNT(*) Aggregate with an empty output schema must not panic.
        let malformed_agg = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "ma",
                Schema::new(vec![Field::new("k", DataType::Int64, true)]),
            ))),
            group_exprs: vec![],
            aggr_exprs: vec![goose_ir::count_star()],
            default_groups: vec![],
            schema: Schema::empty(),
        };
        let _ = PredicatePushdown.optimize(malformed_agg).unwrap();

        // 4. Alternating identity Project + Sort chain forwards `known_child_nodes` without
        //    rescanning remaining levels on every Project.
        let mut alt_plan = LogicalPlan::TableScan(TableScanSpec::new(
            "alt",
            Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        ));
        for _ in 0..200 {
            alt_plan = LogicalPlan::Sort {
                input: Box::new(alt_plan),
                exprs: vec![goose_ir::SortExpr {
                    expr: col("k"),
                    asc: true,
                    nulls_first: false,
                }],
            };
            alt_plan = LogicalPlan::Project {
                input: Box::new(alt_plan),
                exprs: vec![col("k")],
                schema: Schema::new(vec![Field::new("k", DataType::Int64, true)]),
            };
        }
        let alt_filter = LogicalPlan::Filter {
            input: Box::new(alt_plan),
            predicate: col("k").gt(lit(0i64)),
        };
        let (_, alt_changed) = PredicatePushdown.optimize(alt_filter).unwrap();
        assert!(alt_changed);

        // 5. CrossJoin with `push_implied` on an Expand over fallible Project must invalidate
        //    replaced subtree addresses and preserve the fallible Expand (never collapse to Empty).
        let mut safe_left = LogicalPlan::TableScan(TableScanSpec::new(
            "sl",
            Schema::new(vec![Field::new("l", DataType::Int64, true)]),
        ));
        for _ in 0..8 {
            safe_left = LogicalPlan::Sort {
                input: Box::new(safe_left),
                exprs: vec![goose_ir::SortExpr {
                    expr: col("l"),
                    asc: true,
                    nulls_first: false,
                }],
            };
        }
        let bad_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "bad",
            Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
        ));
        let bad_proj = LogicalPlan::Project {
            input: Box::new(bad_scan),
            exprs: vec![
                Expr::Cast {
                    expr: Box::new(col_typed(None, "s", DataType::Utf8)),
                    data_type: DataType::Int64,
                }
                .alias("r"),
            ],
            schema: Schema::new(vec![Field::new("r", DataType::Int64, true)]),
        };
        let expand_schema = Schema::new(vec![
            Field::new("r", DataType::Int64, true),
            Field::new("g", DataType::Int64, false),
        ]);
        let bad_expand = LogicalPlan::Expand {
            input: Box::new(bad_proj),
            projections: vec![vec![col_typed(None, "r", DataType::Int64), lit(0i64)]],
            schema: expand_schema.clone(),
        };
        let bad_right = LogicalPlan::Filter {
            input: Box::new(bad_expand),
            predicate: col_typed(None, "g", DataType::Int64).eq(lit(1i64)),
        };
        let cj_schema = safe_left.schema().merge(&expand_schema);
        let cj = LogicalPlan::Join {
            left: Box::new(safe_left),
            right: Box::new(bad_right),
            join_type: JoinType::Cross,
            on: vec![],
            filter: None,
            schema: cj_schema,
        };
        let cj_filter = LogicalPlan::Filter {
            input: Box::new(cj),
            predicate: col("l")
                .eq(lit(1i64))
                .and(col("r").eq(lit(1i64)))
                .or(col("l").eq(lit(2i64)).and(col("r").eq(lit(2i64)))),
        };
        let (cj_out, _) = PredicatePushdown.optimize(cj_filter).unwrap();
        let has_empty = matches!(cj_out, LogicalPlan::EmptyRelation { .. })
            || format!("{cj_out}").contains("EmptyRelation");
        assert!(
            !has_empty,
            "fallible Expand under CrossJoin must never collapse to EmptyRelation: {cj_out}"
        );

        // 5b. Discarded expression subqueries (`TRUE OR EXISTS(<safe Sort chain>)`) must never
        //     leave stale `CteBlockAnalysis::node_safe` addresses that could later collide with a
        //     cloned fallible `Expand` on the left of a CrossJoin.
        let mut safe_sub: LogicalPlan = LogicalPlan::TableScan(TableScanSpec::new(
            "sub_t",
            Schema::new(vec![Field::new("s", DataType::Int64, true)]),
        ));
        for _ in 0..8 {
            safe_sub = LogicalPlan::Sort {
                input: Box::new(safe_sub),
                exprs: vec![goose_ir::SortExpr::new(
                    col_typed(None, "s", DataType::Int64),
                    true,
                    false,
                )],
            };
        }
        let bad_proj_l = LogicalPlan::Project {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "fl_sub",
                Schema::new(vec![Field::new("l", DataType::Int64, true)]),
            ))),
            exprs: vec![
                goose_ir::binary(
                    lit(1i64),
                    BinaryOp::Div,
                    col_typed(None, "l", DataType::Int64),
                )
                .alias("l"),
            ],
            schema: Schema::new(vec![Field::new("l", DataType::Int64, true)]),
        };
        let expand_l_schema = Schema::new(vec![
            Field::new("l", DataType::Int64, true),
            Field::new("g", DataType::Int64, false),
        ]);
        let bad_left_sub = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Expand {
                input: Box::new(bad_proj_l),
                projections: vec![vec![col_typed(None, "l", DataType::Int64), lit(0i64)]],
                schema: expand_l_schema.clone(),
            }),
            predicate: col_typed(None, "g", DataType::Int64).eq(lit(1i64)),
        };
        let safe_right_sub = LogicalPlan::TableScan(TableScanSpec::new(
            "sr_sub",
            Schema::new(vec![Field::new("r", DataType::Int64, true)]),
        ));
        let cj_sub = LogicalPlan::Join {
            schema: expand_l_schema.merge(&safe_right_sub.schema()),
            left: Box::new(bad_left_sub),
            right: Box::new(safe_right_sub),
            join_type: JoinType::Cross,
            on: vec![],
            filter: None,
        };
        let cj_sub_filter = LogicalPlan::Filter {
            input: Box::new(cj_sub),
            predicate: lit(true)
                .or(Expr::Exists {
                    subquery: Box::new(safe_sub),
                    negated: false,
                })
                .and(
                    col("l")
                        .eq(lit(1i64))
                        .and(col("r").eq(lit(1i64)))
                        .or(col("l").eq(lit(2i64)).and(col("r").eq(lit(2i64)))),
                ),
        };
        let (cj_sub_out, _) = PredicatePushdown.optimize(cj_sub_filter).unwrap();
        let has_empty_sub = matches!(cj_sub_out, LogicalPlan::EmptyRelation { .. })
            || format!("{cj_sub_out}").contains("EmptyRelation");
        assert!(
            !has_empty_sub,
            "folded EXISTS subquery must never authorize EmptyRelation on fallible Expand: {cj_sub_out}"
        );

        // 5c. Alternating Project + Distinct chain forwards `known_child_nodes` linearly.
        let mut alt_dist: LogicalPlan = LogicalPlan::TableScan(TableScanSpec::new(
            "ad",
            Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        ));
        for _ in 0..200 {
            alt_dist = LogicalPlan::Distinct {
                input: Box::new(LogicalPlan::Project {
                    input: Box::new(alt_dist),
                    exprs: vec![col_typed(None, "a", DataType::Int64)],
                    schema: Schema::new(vec![Field::new("a", DataType::Int64, true)]),
                }),
            };
        }
        let alt_dist_plan = LogicalPlan::Filter {
            input: Box::new(alt_dist),
            predicate: col_typed(None, "a", DataType::Int64).gt(lit(0i64)),
        };
        let (_, alt_dist_changed) = PredicatePushdown.optimize(alt_dist_plan).unwrap();
        assert!(alt_dist_changed);

        // 6. Right-deep UNION ALL of 300 sparse (`k = i * 2`) references to one materialized CTE
        //    merges consumer lists in O(N log N) and accumulates domain bounds in O(N).
        let cte_def = LogicalPlan::TableScan(TableScanSpec::new(
            "ru",
            Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        ));
        let ru_schema = cte_def.schema();
        let mut union_body = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::CteRef {
                id: 77,
                schema: ru_schema.clone(),
            }),
            predicate: col("k").eq(lit(0i64)),
        };
        for i in 1..300i64 {
            let leaf = LogicalPlan::Filter {
                input: Box::new(LogicalPlan::CteRef {
                    id: 77,
                    schema: ru_schema.clone(),
                }),
                predicate: col("k").eq(lit(i * 2)),
            };
            union_body = LogicalPlan::Union {
                inputs: vec![leaf, union_body],
                all: true,
                schema: ru_schema.clone(),
            };
        }
        let ru_plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 77,
                materialized: true,
                plan: cte_def,
            }],
            body: Box::new(union_body),
        };
        let (ru_out, ru_changed) = crate::rules::cte::SharedCteFilters
            .optimize(ru_plan)
            .unwrap();
        assert!(ru_changed);
        assert!(
            ru_out.any_expr(&mut |e| e == &col_typed(None, "k", DataType::Int64).gte(lit(0i64)))
                && ru_out
                    .any_expr(&mut |e| e == &col_typed(None, "k", DataType::Int64).lte(lit(598i64))),
            "expected hull bounds k >= 0 AND k <= 598 on sparse 300-consumer CTE: {ru_out}"
        );

        // 7. One-sided offset::safe_equality must NOT push into a join input that contains a
        //    fallible projection (e.g. CAST(s AS BIGINT)), or it would drop failing rows.
        let bad_vals = LogicalPlan::Values {
            rows: vec![
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(3),
                    ScalarValue::Utf8("bad".into()),
                ],
                vec![
                    ScalarValue::Int64(3),
                    ScalarValue::Int64(4),
                    ScalarValue::Utf8("7".into()),
                ],
            ],
            schema: Schema::new(vec![
                Field::new("x", DataType::Int64, false),
                Field::new("y", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
        };
        let fallible_left = LogicalPlan::SubqueryAlias {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(bad_vals),
                exprs: vec![
                    col_typed(None, "x", DataType::Int64),
                    col_typed(None, "y", DataType::Int64),
                    Expr::Cast {
                        expr: Box::new(col_typed(None, "s", DataType::Utf8)),
                        data_type: DataType::Int64,
                    }
                    .alias("n"),
                ],
                schema: Schema::new(vec![
                    Field::new("x", DataType::Int64, false),
                    Field::new("y", DataType::Int64, false),
                    Field::new("n", DataType::Int64, true),
                ]),
            }),
            alias: "l".into(),
            schema: Schema::new(vec![
                Field::new("x", DataType::Int64, false).with_qualifier("l"),
                Field::new("y", DataType::Int64, false).with_qualifier("l"),
                Field::new("n", DataType::Int64, true).with_qualifier("l"),
            ]),
        };
        let right_vals = LogicalPlan::SubqueryAlias {
            input: Box::new(LogicalPlan::Values {
                rows: vec![vec![ScalarValue::Int64(5)], vec![ScalarValue::Int64(6)]],
                schema: Schema::new(vec![Field::new("k", DataType::Int64, false)]),
            }),
            alias: "r".into(),
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false).with_qualifier("r"),
            ]),
        };
        let cj_schema = fallible_left.schema().merge(&right_vals.schema());
        let cj_fallible = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(fallible_left),
                right: Box::new(right_vals),
                join_type: JoinType::Cross,
                on: vec![],
                filter: None,
                schema: cj_schema,
            }),
            predicate: goose_ir::binary(
                col_typed(Some("l".to_string()), "x", DataType::Int64),
                BinaryOp::Add,
                lit(1i64),
            )
            .eq(col_typed(Some("l".to_string()), "y", DataType::Int64)),
        };
        let (cj_fallible_out, cj_fallible_changed) =
            PredicatePushdown.optimize(cj_fallible).unwrap();
        assert!(
            !cj_fallible_changed && matches!(cj_fallible_out, LogicalPlan::Filter { .. }),
            "one-sided offset equality must stay above fallible join input: {cj_fallible_out}"
        );

        // 8. 25 stacked `Project(x + x AS x)` under CrossJoin (inside WithCtes so `definitions` is
        //    non-empty and the recursive catalog/bounds path runs) with offset::safe_equality must
        //    memoize column_bounds in O(depth) instead of O(2^depth).
        let mut stacked_x = LogicalPlan::Values {
            rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
            schema: Schema::new(vec![Field::new("x", DataType::Int64, false)]),
        };
        for _ in 0..25 {
            let x_col = col_typed(None, "x", DataType::Int64);
            stacked_x = LogicalPlan::Project {
                input: Box::new(stacked_x),
                exprs: vec![goose_ir::binary(x_col.clone(), BinaryOp::Add, x_col).alias("x")],
                schema: Schema::new(vec![Field::new("x", DataType::Int64, false)]),
            };
        }
        let right_y = LogicalPlan::TableScan(TableScanSpec::new(
            "ry",
            Schema::new(vec![Field::new("y", DataType::Int64, false)]),
        ));
        let stacked_schema = stacked_x.schema().merge(&right_y.schema());
        let stacked_body = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(stacked_x),
                right: Box::new(right_y),
                join_type: JoinType::Cross,
                on: vec![],
                filter: None,
                schema: stacked_schema,
            }),
            predicate: goose_ir::binary(
                col_typed(None, "x", DataType::Int64),
                BinaryOp::Add,
                lit(1i64),
            )
            .eq(col_typed(None, "y", DataType::Int64)),
        };
        let stacked_plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 901,
                materialized: true,
                plan: LogicalPlan::TableScan(TableScanSpec::new(
                    "dummy_cte",
                    Schema::new(vec![Field::new("d", DataType::Int64, false)]),
                )),
            }],
            body: Box::new(stacked_body),
        };
        offset::reset_test_counters();
        let (stacked_out, stacked_changed) = PredicatePushdown.optimize(stacked_plan).unwrap();
        let (stacked_bounds, _, _) = offset::test_counters();
        assert!(
            stacked_changed
                && stacked_bounds <= 60
                && matches!(
                    &stacked_out,
                    LogicalPlan::WithCtes { body, .. }
                        if matches!(
                            body.as_ref(),
                            LogicalPlan::Join {
                                join_type: JoinType::Inner,
                                ..
                            }
                        )
                ),
            "expected memoized 25-deep Project(x + x) in O(N) ({stacked_bounds} computes): {stacked_out}"
        );

        // 9. 25 chained materialized CTEs (`x+y AS x, x-y AS y`) share BoundsCache across CteRef
        //    lookups (O(N) instead of O(2^N)), and mismatched ValueRange::all_discrete_points
        //    returns false without panicking.
        let xy_schema = Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ]);
        let mut cte_chain = vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::Values {
                rows: vec![
                    vec![ScalarValue::Int64(1), ScalarValue::Int64(2)],
                    vec![ScalarValue::Int64(2), ScalarValue::Int64(3)],
                ],
                schema: xy_schema.clone(),
            },
        }];
        for id in 2..=26u64 {
            let prev = LogicalPlan::CteRef {
                id: id - 1,
                schema: xy_schema.clone(),
            };
            let xc = col_typed(None, "x", DataType::Int64);
            let yc = col_typed(None, "y", DataType::Int64);
            cte_chain.push(goose_ir::CteDef {
                id,
                materialized: true,
                plan: LogicalPlan::Project {
                    input: Box::new(prev),
                    exprs: vec![
                        goose_ir::binary(xc.clone(), BinaryOp::Add, yc.clone()).alias("x"),
                        goose_ir::binary(xc, BinaryOp::Sub, yc).alias("y"),
                    ],
                    schema: xy_schema.clone(),
                },
            });
        }
        let rk = LogicalPlan::TableScan(TableScanSpec::new(
            "rk",
            Schema::new(vec![Field::new("k", DataType::Int64, false)]),
        ));
        let c25_ref = LogicalPlan::CteRef {
            id: 26,
            schema: xy_schema,
        };
        let c25_schema = c25_ref.schema().merge(&rk.schema());
        let c25_plan = LogicalPlan::WithCtes {
            ctes: cte_chain,
            body: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Join {
                    left: Box::new(c25_ref),
                    right: Box::new(rk),
                    join_type: JoinType::Cross,
                    on: vec![],
                    filter: None,
                    schema: c25_schema,
                }),
                predicate: goose_ir::binary(
                    col_typed(None, "x", DataType::Int64),
                    BinaryOp::Add,
                    lit(1i64),
                )
                .eq(col_typed(None, "k", DataType::Int64)),
            }),
        };
        offset::reset_test_counters();
        let (c25_out, c25_changed) = PredicatePushdown.optimize(c25_plan).unwrap();
        let (c25_bounds, _, _) = offset::test_counters();
        assert!(
            c25_changed && c25_bounds <= 120,
            "expected shared CTE BoundsCache to resolve 25-level CTE chain in O(N) ({c25_bounds} computes): {c25_out}"
        );
        let utf8_range = goose_ir::domain::ValueRange::closed(
            ScalarValue::Utf8("a".into()),
            ScalarValue::Utf8("b".into()),
        )
        .unwrap();
        assert!(!utf8_range.all_discrete_points(&DataType::Int32, 2, |_| true));

        // 10. 100 stacked Limit/TopN over Values(x=1, payload=<64 KiB string>) with 5 arithmetic
        //     equalities shares one BoundsCache across all 5 conjuncts without retaining
        //     properties.
        let mut deep_topn = LogicalPlan::Values {
            rows: vec![vec![
                ScalarValue::Int64(1),
                ScalarValue::Utf8("p".repeat(64 * 1024)),
            ]],
            schema: Schema::new(vec![
                Field::new("x", DataType::Int64, false),
                Field::new("payload", DataType::Utf8, false),
            ]),
        };
        for i in 0..100 {
            deep_topn = if i % 2 == 0 {
                LogicalPlan::Limit {
                    input: Box::new(deep_topn),
                    skip: 0,
                    fetch: Some(10),
                }
            } else {
                LogicalPlan::TopN {
                    input: Box::new(deep_topn),
                    exprs: vec![goose_ir::SortExpr {
                        expr: col_typed(None, "x", DataType::Int64),
                        asc: true,
                        nulls_first: false,
                    }],
                    fetch: 10,
                }
            };
        }
        let ry5 = LogicalPlan::TableScan(TableScanSpec::new(
            "ry5",
            Schema::new(vec![Field::new("y", DataType::Int64, false)]),
        ));
        let deep_topn_schema = deep_topn.schema().merge(&ry5.schema());
        let five_eqs = combine_conjunction(
            (1..=5i64)
                .map(|k| {
                    goose_ir::binary(col_typed(None, "x", DataType::Int64), BinaryOp::Add, lit(k))
                        .eq(col_typed(None, "y", DataType::Int64))
                })
                .collect(),
        )
        .unwrap();
        let deep_topn_plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(deep_topn),
                right: Box::new(ry5),
                join_type: JoinType::Cross,
                on: vec![],
                filter: None,
                schema: deep_topn_schema,
            }),
            predicate: five_eqs,
        };
        offset::reset_test_counters();
        let (_, topn_changed) = PredicatePushdown.optimize(deep_topn_plan).unwrap();
        let (_, topn_props_nodes, topn_slots) = offset::test_counters();
        assert!(
            topn_changed && topn_props_nodes <= 120 && topn_slots <= 120,
            "5 conjuncts over 100 stacked Limit/TopN must derive properties once ({topn_props_nodes} nodes)"
        );

        // 11. 50-deep left-deep chain of fallible cross joins with `t0.x0 + 1 = t1.x1` must cache
        //     cross_inside in O(N) instead of O(N^3).
        let mk_fallible_leaf = |i: usize| {
            let name = format!("x{i}");
            let vals = LogicalPlan::Values {
                rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Utf8("1".into())]],
                schema: Schema::new(vec![
                    Field::new(&name, DataType::Int64, false),
                    Field::new(format!("s{i}"), DataType::Utf8, false),
                ]),
            };
            LogicalPlan::Project {
                input: Box::new(vals),
                exprs: vec![
                    col_typed(None, &name, DataType::Int64),
                    Expr::Cast {
                        expr: Box::new(col_typed(None, format!("s{i}"), DataType::Utf8)),
                        data_type: DataType::Int64,
                    }
                    .alias(format!("n{i}")),
                ],
                schema: Schema::new(vec![
                    Field::new(&name, DataType::Int64, false),
                    Field::new(format!("n{i}"), DataType::Int64, true),
                ]),
            }
        };
        let mut chain = mk_fallible_leaf(0);
        for i in 1..50 {
            let leaf = mk_fallible_leaf(i);
            let s = chain.schema().merge(&leaf.schema());
            chain = LogicalPlan::Join {
                left: Box::new(chain),
                right: Box::new(leaf),
                join_type: JoinType::Cross,
                on: vec![],
                filter: None,
                schema: s,
            };
        }
        let chain_plan = LogicalPlan::Filter {
            input: Box::new(chain),
            predicate: goose_ir::binary(
                col_typed(None, "x0", DataType::Int64),
                BinaryOp::Add,
                lit(1i64),
            )
            .eq(col_typed(None, "x1", DataType::Int64)),
        };
        TEST_CROSS_INSIDE_STEPS.with(|c| c.set(0));
        offset::reset_test_counters();
        let (_, chain_changed) = PredicatePushdown.optimize(chain_plan).unwrap();
        let (computes, nodes, slots) = offset::test_counters();
        assert!(
            (50..=250).contains(&nodes) && (50..=250).contains(&slots) && computes <= 250,
            "50 joins should follow one column path ({computes} computes, {nodes} nodes, {slots} slots)"
        );
        let chain_steps = TEST_CROSS_INSIDE_STEPS.with(std::cell::Cell::get);
        assert!(
            chain_changed && chain_steps <= 120,
            "50-deep fallible cross-join chain must resolve cross_inside in O(N) ({chain_steps} steps)"
        );
    }

    #[test]
    fn duplicate_key_projection_chain_avoids_quadratic_property_walks() {
        let base_schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("x", DataType::Int64, false).with_qualifier("l"),
            Field::new("x", DataType::Int64, false).with_qualifier("r"),
        ]);
        let lx = goose_ir::qualified_col("l", "x");
        let rx = goose_ir::qualified_col("r", "x");
        let build_stack = || {
            let mut plan = LogicalPlan::Values {
                schema: base_schema.clone(),
                rows: vec![vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                ]],
            };
            for _ in 0..100 {
                plan = LogicalPlan::Project {
                    input: Box::new(plan),
                    exprs: vec![col("k"), lx.clone(), rx.clone()],
                    schema: base_schema.clone(),
                };
            }
            plan
        };

        // 1. Filtering an unrelated unique column `k = 1` over 100 duplicate-key projections must
        //    perform zero LogicalProperties subtree derivations.
        TEST_PROJECT_PROPERTY_WALKS.with(|c| c.set(0));
        let (_, changed_k) = PredicatePushdown
            .optimize(LogicalPlan::Filter {
                input: Box::new(build_stack()),
                predicate: col("k").eq(lit(1i64)),
            })
            .unwrap();
        let walks_k = TEST_PROJECT_PROPERTY_WALKS.with(std::cell::Cell::get);
        assert!(
            changed_k && walks_k == 0,
            "expected 0 property walks for k=1, got {walks_k}"
        );

        // 2. Filtering a qualified duplicate column `l.x = 10` over 100 infallible projections must
        //    also resolve via local infallibility + memoized child safety with 0 property walks.
        TEST_PROJECT_PROPERTY_WALKS.with(|c| c.set(0));
        let (_, changed_lx) = PredicatePushdown
            .optimize(LogicalPlan::Filter {
                input: Box::new(build_stack()),
                predicate: lx.eq(lit(10i64)),
            })
            .unwrap();
        let walks_lx = TEST_PROJECT_PROPERTY_WALKS.with(std::cell::Cell::get);
        assert!(
            changed_lx && walks_lx == 0,
            "expected 0 property walks for l.x=10, got {walks_lx}"
        );
    }

    #[test]
    fn or_replacement_join_chain_keeps_safety_checks_linear() {
        let k_schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let mut chain = LogicalPlan::Values {
            schema: k_schema.clone(),
            rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
        };
        for i in 0..50usize {
            let rhs_name = format!("y{i}");
            let rhs = LogicalPlan::Values {
                schema: Schema::new(vec![Field::new(&rhs_name, DataType::Int64, false)]),
                rows: vec![vec![ScalarValue::Int64(i as i64)]],
            };
            let join = LogicalPlan::Join {
                schema: chain.schema().merge(&rhs.schema()),
                left: Box::new(chain),
                right: Box::new(rhs),
                join_type: JoinType::Cross,
                on: vec![],
                filter: None,
            };
            chain = LogicalPlan::Project {
                input: Box::new(join),
                exprs: vec![col("k")],
                schema: k_schema.clone(),
            };
        }
        let limited = LogicalPlan::Limit {
            input: Box::new(chain),
            skip: 0,
            fetch: Some(10),
        };
        let b_rhs = LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("b", DataType::Int64, false)]),
            rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
        };
        let outer = LogicalPlan::Join {
            schema: limited.schema().merge(&b_rhs.schema()),
            left: Box::new(limited),
            right: Box::new(b_rhs),
            join_type: JoinType::Cross,
            on: vec![],
            filter: None,
        };
        let pred = col("k")
            .eq(lit(1i64))
            .and(col("b").eq(lit(1i64)))
            .or(col("k").eq(lit(2i64)).and(col("b").eq(lit(2i64))));
        super::super::equivalence::TEST_SAFETY_FALLBACK_NODES.with(|c| c.set(0));
        let (_, changed) = PredicatePushdown
            .optimize(LogicalPlan::Filter {
                input: Box::new(outer),
                predicate: pred,
            })
            .unwrap();
        let fallback_nodes =
            super::super::equivalence::TEST_SAFETY_FALLBACK_NODES.with(std::cell::Cell::get);
        assert!(
            changed && fallback_nodes <= 300,
            "OR-derived subtree replacement over 50-join chain must stay O(N), visited {fallback_nodes} nodes"
        );
    }

    #[test]
    fn normalized_or_is_enforced_below_distinct_and_computed_projection() {
        let projection = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Values {
                schema: Schema::new(vec![
                    Field::new("a", DataType::Int64, false),
                    Field::new("c", DataType::Utf8, false),
                ]),
                rows: [0, 10]
                    .map(|v| vec![ScalarValue::Int64(v), ScalarValue::Utf8(v.to_string())])
                    .to_vec(),
            }),
            exprs: vec![
                col_typed(None, "a", DataType::Int64).alias("x"),
                goose_ir::try_cast(col_typed(None, "c", DataType::Utf8), DataType::Int64)
                    .alias("x"),
            ],
            schema: Schema::new(vec![
                Field::new("x", DataType::Int64, false)
                    .with_qualifier("l")
                    .with_id(goose_types::ColumnId(17)),
                Field::new("x", DataType::Int64, true).with_qualifier("r"),
            ]),
        };
        let left = LogicalPlan::Distinct {
            input: Box::new(projection),
        };
        let right = LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("b", DataType::Int64, false)]),
            rows: vec![vec![ScalarValue::Int64(0)], vec![ScalarValue::Int64(10)]],
        };
        let arm = |v: i64| {
            col_typed(Some("r".into()), "x", DataType::Int64)
                .eq(lit(v))
                .and(col_typed(None, "b", DataType::Int64).eq(lit(v)))
        };
        let plan = filter(
            join(left, right, JoinType::Cross, vec![], None),
            arm(0).or(arm(10)),
        );
        TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
        let (pass1, changed1) = PredicatePushdown.optimize(plan).unwrap();
        assert!(changed1);
        assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 2);
        assert!(pass1.any_expr(
            &mut |e| matches!(e, Expr::InList { expr, list, negated: false }
            if matches!(expr.as_ref(), Expr::TryCast { .. }) && list == &[lit(0i64), lit(10i64)])
        ));
        TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
        let (pass2, changed2) = PredicatePushdown.optimize(pass1.clone()).unwrap();
        assert_eq!(pass2, pass1);
        assert!(!changed2);
        assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 0);
    }

    #[test]
    fn substituted_conjunction_is_enforced_across_both_join_inputs() {
        let boolean = |name: &str| col_typed(None, name, DataType::Boolean);
        let source = |table: &str, names: &[&str]| {
            LogicalPlan::TableScan(TableScanSpec::new(
                table,
                Schema::new(
                    names
                        .iter()
                        .map(|n| Field::new(*n, DataType::Boolean, false))
                        .collect(),
                ),
            ))
        };
        let left = LogicalPlan::Project {
            input: Box::new(join(
                source("A", &["p"]),
                source("B", &["q", "r"]),
                JoinType::Cross,
                vec![],
                None,
            )),
            exprs: vec![
                boolean("p").and(boolean("q")).alias("x"),
                boolean("p").and(boolean("r")).alias("x"),
            ],
            schema: Schema::new(vec![
                Field::new("x", DataType::Boolean, false)
                    .with_qualifier("l")
                    .with_id(goose_types::ColumnId(17)),
                Field::new("x", DataType::Boolean, false).with_qualifier("r"),
            ]),
        };
        let l = col_ref(left.schema().field(0));
        let r = col_typed(Some("r".into()), "x", DataType::Boolean);
        let b = col_typed(None, "b", DataType::Int64);
        let predicate = l.and(b.clone().eq(lit(0i64))).or(r.and(b.eq(lit(10i64))));
        let plan = filter(
            join(left, scan("s", &["b"]), JoinType::Cross, vec![], None),
            predicate,
        );
        TEST_IMPLIED_PUSHDOWNS.set(0);
        let (pass1, changed1) = PredicatePushdown.optimize(plan).unwrap();
        assert!(changed1);
        assert_eq!(TEST_IMPLIED_PUSHDOWNS.get(), 2);
        assert!(pass1.any_expr(&mut |e| e == &boolean("q").or(boolean("r"))));
        TEST_IMPLIED_PUSHDOWNS.set(0);
        let (pass2, changed2) = PredicatePushdown.optimize(pass1.clone()).unwrap();
        assert_eq!(pass2, pass1);
        assert!(!changed2);
        assert_eq!(TEST_IMPLIED_PUSHDOWNS.get(), 0);
    }

    #[test]
    fn substituted_double_negation_is_enforced_on_the_second_pass() {
        let boolean = |name: &str| col_typed(None, name, DataType::Boolean);
        let not = |e| goose_ir::unary(goose_ir::UnaryOp::Not, e);
        let left = LogicalPlan::Project {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t",
                Schema::new(vec![
                    Field::new("d", DataType::Boolean, false),
                    Field::new("c", DataType::Boolean, false),
                ]),
            ))),
            exprs: vec![boolean("d").alias("x"), not(boolean("c")).alias("x")],
            schema: Schema::new(vec![
                Field::new("x", DataType::Boolean, false)
                    .with_qualifier("l")
                    .with_id(goose_types::ColumnId(17)),
                Field::new("x", DataType::Boolean, false).with_qualifier("r"),
            ]),
        };
        let l = col_ref(left.schema().field(0));
        let r = col_typed(Some("r".into()), "x", DataType::Boolean);
        let b = col_typed(None, "b", DataType::Int64);
        let pred = not(r)
            .and(b.clone().eq(lit(0i64)))
            .or(l.and(b.eq(lit(10i64))));
        let plan = filter(
            join(left, scan("s", &["b"]), JoinType::Cross, vec![], None),
            pred,
        );
        TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
        let (pass1, changed1) = PredicatePushdown.optimize(plan).unwrap();
        assert!(changed1);
        assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 2);
        assert!(pass1.any_expr(&mut |e| e == &boolean("c").or(boolean("d"))));
        TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
        let (pass2, changed2) = PredicatePushdown.optimize(pass1.clone()).unwrap();
        assert_eq!(pass2, pass1);
        assert!(!changed2);
        assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 0);
    }

    #[test]
    fn mixed_identity_or_extraction_converges_on_second_pass() {
        let proj = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Values {
                schema: Schema::new(vec![
                    Field::new("a", DataType::Int64, false),
                    Field::new("c", DataType::Int64, false),
                ]),
                rows: vec![
                    vec![ScalarValue::Int64(0), ScalarValue::Int64(0)],
                    vec![ScalarValue::Int64(10), ScalarValue::Int64(10)],
                ],
            }),
            exprs: vec![
                col_typed(None, "a", DataType::Int64).alias("x"),
                col_typed(None, "c", DataType::Int64).alias("x"),
            ],
            schema: Schema::new(vec![
                Field::new("x", DataType::Int64, false)
                    .with_qualifier("l")
                    .with_id(goose_types::ColumnId(17)),
                Field::new("x", DataType::Int64, false).with_qualifier("r"),
            ]),
        };
        let rhs = LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("b", DataType::Int64, false)]),
            rows: vec![vec![ScalarValue::Int64(0)], vec![ScalarValue::Int64(10)]],
        };
        let join = LogicalPlan::Join {
            schema: proj.schema().merge(&rhs.schema()),
            left: Box::new(proj),
            right: Box::new(rhs),
            join_type: JoinType::Cross,
            on: vec![],
            filter: None,
        };
        let rx = col_typed(Some("r".into()), "x", DataType::Int64);
        let b = col_typed(None, "b", DataType::Int64);
        let pred = rx
            .clone()
            .lt(lit(1i64))
            .and(b.clone().lt(lit(1i64)))
            .or(rx.gt(lit(5i64)).and(b.gt(lit(5i64))));
        let plan = LogicalPlan::Filter {
            input: Box::new(join),
            predicate: pred,
        };
        let (pass1, changed1) = PredicatePushdown.optimize(plan).unwrap();
        assert!(
            changed1,
            "first pass should extract and push OR side predicate"
        );
        let (pass2, changed2) = PredicatePushdown.optimize(pass1.clone()).unwrap();
        assert!(
            !changed2 && pass2 == pass1,
            "second pass must converge with changed=false"
        );
    }
}
