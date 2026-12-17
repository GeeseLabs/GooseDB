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
use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::direct_slot;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::transform_expr_up_opt;

use super::bindings::slot;
use super::bindings::total;
use super::bindings::unalias;
use crate::OptimizerRule;
use crate::SUBTREE_REDUNDANT_ELIM;

/// Eliminate identity projections, merge safe adjacent projections, and flatten redundant unions.
pub struct RedundantElimination;

fn is_trivial_copy(e: &Expr) -> bool {
    matches!(unalias(e), Expr::Column { .. } | Expr::Literal(_))
}

/// Safely fuse `Project(outer_exprs, Project(inner_exprs, base))` into `Project(merged, base)`.
/// Never duplicates non-trivial or fallible inner expressions, and never drops unused fallible
/// inner expressions or rewrites across nested subqueries.
fn try_merge_projects(
    outer_exprs: &[Expr],
    inner_exprs: &[Expr],
    inner_schema: &Schema,
    base_schema: &Schema,
) -> Option<Vec<Expr>> {
    if inner_exprs.len() != inner_schema.len() {
        return None;
    }
    // Count references from outer expressions into inner_schema; bail if any subquery or
    // unresolved column is present.
    let mut ref_counts = vec![0usize; inner_schema.len()];
    for oe in outer_exprs {
        let mut ok = true;
        oe.any_expr(&mut |e| {
            match e {
                Expr::ScalarSubquery(_)
                | Expr::Exists { .. }
                | Expr::InSubquery { .. }
                | Expr::OuterColumn { .. }
                | Expr::WindowFunction(_) => {
                    ok = false;
                    return true;
                }
                Expr::Column { .. } => {
                    if let Some(idx) = slot(e, inner_schema) {
                        ref_counts[idx] += 1;
                    } else {
                        ok = false;
                        return true;
                    }
                }
                _ => {}
            }
            false
        });
        if !ok {
            return None;
        }
    }

    for (i, inner_e) in inner_exprs.iter().enumerate() {
        let body = unalias(inner_e);
        let count = ref_counts[i];
        if is_trivial_copy(body) {
            continue;
        }
        // Preserve error semantics: never drop or relocate/duplicate a potentially fallible
        // expression, and never duplicate non-trivial computations.
        if !total(body, base_schema) || count > 1 {
            return None;
        }
    }

    let mut merged = Vec::with_capacity(outer_exprs.len());
    for oe in outer_exprs {
        let orig_name = oe.output_name();
        let rewritten = transform_expr_up_opt(oe.clone(), &mut |e| {
            if matches!(e, Expr::Column { .. }) {
                let idx = slot(&e, inner_schema)?;
                Some(Transformed::yes(unalias(&inner_exprs[idx]).clone()))
            } else {
                Some(Transformed::no(e))
            }
        })?
        .data;
        // Refuse merges that change an expression's inferred return type (e.g. inlining a
        // literal scale argument into ROUND(decimal, n)).
        if oe.data_type(inner_schema).ok() != rewritten.data_type(base_schema).ok() {
            return None;
        }
        merged.push(if rewritten.output_name() != orig_name {
            rewritten.alias(orig_name)
        } else {
            rewritten
        });
    }
    Some(merged)
}

fn rebind_columns(expr: &mut Expr, bindings: &HashMap<ColumnId, ColumnId>) {
    *expr = goose_ir::transform_expr_up_infallible(expr.take(), &mut |mut e| {
        if let Expr::Column { id, .. } = &mut e
            && let Some(&new) = bindings.get(id)
        {
            *id = new;
            return Transformed::yes(e);
        }
        Transformed::no(e)
    })
    .data;
}

/// Self-joins can assign fresh IDs to a scan's outputs. Move those bindings
/// down to their producer, keeping both pushed and residual predicates in sync.
#[stacksafe::stacksafe]
fn rebase_scan(
    plan: &mut LogicalPlan,
    source: &Schema,
    bindings: &HashMap<ColumnId, ColumnId>,
) -> bool {
    let rebind = |schema: &mut Schema| {
        for field in &mut schema.fields {
            if let Some(id) = bindings.get(&field.column_id()) {
                field.id = Some(*id);
            }
        }
    };
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            if predicate.contains_subquery() || !rebase_scan(input, source, bindings) {
                return false;
            }
            rebind_columns(predicate, bindings);
        }
        LogicalPlan::TableScan(scan) => {
            if scan.projected_schema() != *source
                || scan.filters.iter().any(Expr::contains_subquery)
                || scan.schema.fields.iter().any(|f| !f.column_id().is_bound())
                || bindings
                    .values()
                    .any(|&id| scan.schema.index_of_id(id).is_some())
            {
                return false;
            }
            rebind(&mut scan.schema);
            for predicate in &mut scan.filters {
                rebind_columns(predicate, bindings);
            }
        }
        // A projection below an alias owns its output IDs independently of its inputs.
        LogicalPlan::Project { schema, .. }
            if schema == source
                && bindings
                    .values()
                    .all(|&id| schema.index_of_id(id).is_none()) =>
        {
            rebind(schema)
        }
        _ => return false,
    }
    true
}

/// Exposing `src.qualifier` on an unqualified output field only affects lookups for
/// `(src.qualifier, dst.name)`. That is safe iff no other output field matches that key.
fn qualifier_compatible(
    src: &goose_ir::Field,
    dst: &goose_ir::Field,
    output: &Schema,
    idx: usize,
) -> bool {
    if dst.qualifier == src.qualifier {
        return true;
    }
    let (None, Some(q)) = (&dst.qualifier, &src.qualifier) else {
        return false;
    };
    !output.fields.iter().enumerate().any(|(j, other)| {
        j != idx
            && ((other.qualifier.as_deref() == Some(q.as_str()) && other.name == dst.name)
                || other
                    .name
                    .strip_prefix(q.as_str())
                    .and_then(|rest| rest.strip_prefix('.'))
                    == Some(dst.name.as_str()))
    })
}

/// Keep a narrowing project until physical pruning knows which predicates
/// the scan can evaluate without returning their columns.
fn rebase_project(
    input: &mut LogicalPlan,
    source: &Schema,
    exprs: &mut [Expr],
    output: &Schema,
) -> bool {
    if exprs.len() != output.len()
        || exprs.len() > source.len()
        || source.fields.iter().any(|f| !f.column_id().is_bound())
    {
        return false;
    }
    let mut bindings = HashMap::new();
    let mut next = 0;
    for (out_idx, (expr, field)) in exprs.iter().zip(&output.fields).enumerate() {
        let Some(i) = direct_slot(expr, source) else {
            return false;
        };
        let src = source.field(i);
        if i < next
            || src.name != field.name
            || src.data_type != field.data_type
            || src.nullable != field.nullable
            || !qualifier_compatible(src, field, output, out_idx)
        {
            return false;
        }
        next = i + 1;
        if src.id != field.id {
            if !src.column_id().is_bound()
                || !field.column_id().is_bound()
                || slot(&col_ref(field), output).is_none()
                || slot(&col_ref(src), source) != Some(i)
            {
                return false;
            }
            bindings.insert(src.column_id(), field.column_id());
        }
    }
    if bindings.is_empty() || !rebase_scan(input, source, &bindings) {
        return false;
    }
    for expr in exprs {
        rebind_columns(expr, &bindings);
    }
    true
}

fn schemas_type_compatible(a: &goose_ir::Schema, b: &goose_ir::Schema) -> bool {
    a.len() == b.len()
        && a.fields
            .iter()
            .zip(&b.fields)
            .all(|(fa, fb)| fa.data_type == fb.data_type && (!fa.nullable || fb.nullable))
}

// With at most one input row per group, its payload can be projected directly.
// Restrict this to bare grouping columns and aggregates with exact singleton results.
fn unique_group_projection(
    facts: &goose_ir::properties::LogicalProperties,
    schema: &Schema,
    groups: &[Expr],
    aggregates: &[Expr],
) -> Option<Vec<Expr>> {
    let slots: Vec<_> = groups
        .iter()
        .map(|e| slot(e, schema))
        .collect::<Option<_>>()?;
    if slots.is_empty()
        || !facts.unique_on(&slots)
        || slots
            .iter()
            .any(|&i| !is_substitutable_eq_type(&schema.field(i).data_type))
    {
        return None;
    }
    let mut exprs = groups.to_vec();
    for agg in aggregates {
        exprs.push(goose_ir::properties::singleton_aggregate_expr(agg, schema)?);
    }
    Some(exprs)
}

// An aggregate with every input column in order implements row distinctness.
fn identity_group(input: &LogicalPlan, groups: &[Expr], schema: &goose_ir::Schema) -> bool {
    let src = input.schema();
    !groups.is_empty() && schemas_type_compatible(&src, schema) && groups.len() == src.len() && groups.iter().enumerate().all(|(i,e)| {
        matches!(e, Expr::Column { id, name, qualifier, .. } if src.resolve_column(*id, qualifier.as_deref(), name) == Some(i))
    })
}

pub(crate) fn is_empty(plan: &LogicalPlan) -> bool {
    plan.is_empty_values()
}

pub(crate) fn empty(schema: Schema) -> LogicalPlan {
    LogicalPlan::empty(schema)
}

// UNION binds columns by position. Keep its output identity even when the
// surviving branch was originally a different input.
fn align(input: &mut LogicalPlan, schema: &Schema) -> Option<LogicalPlan> {
    let source = input.schema();
    if source.len() == schema.len()
        && source
            .fields
            .iter()
            .zip(&schema.fields)
            .all(|(branch, output)| branch == output && branch.qualifier == output.qualifier)
    {
        return Some(input.take());
    }
    if !schemas_type_compatible(&source, schema) {
        return None;
    }
    let exprs = source
        .fields
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let expr = col_ref(field);
            (slot(&expr, &source) == Some(i)).then_some(expr)
        })
        .collect::<Option<_>>()?;
    Some(LogicalPlan::Project {
        input: Box::new(input.take()),
        exprs,
        schema: schema.clone(),
    })
}

fn reduce_empty_join(
    plan: &mut LogicalPlan,
    children: &[Arc<LogicalProperties>],
) -> Option<LogicalPlan> {
    use JoinType::*;
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        schema,
    } = plan
    else {
        return None;
    };
    let (l, r) = (is_empty(left), is_empty(right));
    if !(l || r) {
        return None;
    }
    // Keys may still be evaluated on the nonempty input, even with no matches.
    let (ls, rs) = (left.schema_ref(), right.schema_ref());
    let (on, _) = super::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs);
    if on
        .iter()
        .any(|(a, b)| (!l && !total(a, &ls)) || (!r && !total(b, &rs)))
    {
        return None;
    }
    if *join_type == LeftAnti && r {
        return align(left, schema);
    }
    let empty_result = match join_type {
        Inner | Cross | LeftSemi | RightSemi => true,
        Left | LeftAnti => l,
        Right => r,
        _ => false,
    };
    (empty_result && (l || children[0].infallible) && (r || children[1].infallible))
        .then(|| empty(schema.clone()))
}

#[cfg(feature = "test-utils")]
pub(crate) mod test_counters {
    std::thread_local! {
        pub static TEST_UNION_INPUT_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}
#[cfg(feature = "test-utils")]
use test_counters::*;

fn flatten_union(
    children: &[Arc<LogicalProperties>],
    inputs: Vec<LogicalPlan>,
    outer_distinct: bool,
    schema: goose_ir::Schema,
) -> Transformed<LogicalPlan> {
    // Even an empty input can block pushdown through a union. Keep that
    // boundary if removing or flattening it could hide a sibling's error.
    // Under DISTINCT or grouping the child already summarizes the union.
    let can_prune = children.iter().all(|props| {
        #[cfg(feature = "test-utils")]
        TEST_UNION_INPUT_CHECKS.with(|c| c.set(c.get() + 1));
        props.infallible
    });
    let mut pending: Vec<_> = inputs.into_iter().rev().collect();
    let mut out = Vec::new();
    let mut changed = false;
    while let Some(mut node) = pending.pop() {
        match &mut node {
            LogicalPlan::Union {
                inputs,
                schema: child_schema,
            } if schemas_type_compatible(child_schema, &schema)
                && (can_prune
                    || super::predicate_pushdown::schema_has_unique_legacy_keys(child_schema)) =>
            {
                changed = true;
                pending.extend(std::mem::take(inputs).into_iter().rev());
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema: child_schema,
            } if outer_distinct
                && aggr_exprs.is_empty()
                && grouping_sets.is_empty()
                && default_groups.is_empty()
                && identity_group(input, group_exprs, child_schema) =>
            {
                changed = true;
                pending.push(input.take());
            }
            LogicalPlan::Values { rows, .. } if rows.is_empty() && can_prune => changed = true,
            _ => out.push(node),
        }
    }
    if out.is_empty() {
        return Transformed::yes(empty(schema));
    }
    if can_prune
        && let [only] = out.as_mut_slice()
        && let Some(single) = align(only, &schema)
    {
        return Transformed::yes(single);
    }
    let plan = LogicalPlan::Union {
        inputs: out,
        schema,
    };
    if changed {
        Transformed::yes(plan)
    } else {
        Transformed::no(plan)
    }
}

// A later sort supersedes an earlier sort through cardinality-preserving
// column copies. Stop at LIMIT, windows and other order-sensitive consumers.
fn strip_covered_sort(
    input: &mut LogicalPlan,
    input_props: &LogicalProperties,
    keys: &[goose_ir::SortExpr],
) -> bool {
    let mut candidate = &*input;
    loop {
        candidate = match candidate {
            LogicalPlan::Sort { .. } => break,
            LogicalPlan::Project { input, .. } => input,
            _ => return false,
        };
    }
    if !input_props.ordered_on(keys, &input.schema_ref()) {
        return false;
    }
    #[stacksafe::stacksafe]
    fn strip(child: &mut LogicalPlan, count: usize) -> bool {
        match child {
            LogicalPlan::Project { input, exprs, .. } if exprs.iter().all(is_trivial_copy) => {
                strip(input, count)
            }
            LogicalPlan::Sort { input, exprs }
                if exprs.len() == count && exprs.iter().all(|k| k.expr.is_infallible()) =>
            {
                *child = input.take();
                true
            }
            _ => false,
        }
    }
    strip(input, keys.len())
}

impl OptimizerRule for RedundantElimination {
    fn name(&self) -> &'static str {
        "RedundantElimination"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let mut memo = PlanMemo::new();
        self.optimize_with_memo(plan, None, &mut memo)
    }

    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let (res, _, _) = memo.rewrite_with_properties(
            plan,
            ScopeId::EMPTY,
            Some(SUBTREE_REDUNDANT_ELIM),
            &mut |mut node, children, _memo, _scope| match &mut node {
                LogicalPlan::Filter { input, .. }
                | LogicalPlan::Sort { input, .. }
                | LogicalPlan::Limit { input, .. }
                | LogicalPlan::Window { input, .. }
                | LogicalPlan::Unnest { input, .. }
                    if is_empty(input) =>
                {
                    Ok(Transformed::yes(empty(node.schema())))
                }
                LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    default_groups,
                    ..
                } if is_empty(input) && !group_exprs.is_empty() && default_groups.is_empty() => {
                    Ok(Transformed::yes(empty(node.schema())))
                }
                LogicalPlan::Project { input, exprs, .. }
                    if is_empty(input) && exprs.iter().all(|e| total(e, &input.schema_ref())) =>
                {
                    Ok(Transformed::yes(empty(node.schema())))
                }
                LogicalPlan::Join { .. } => Ok(match reduce_empty_join(&mut node, children) {
                    Some(replacement) => Transformed::yes(replacement),
                    None => Transformed::no(node),
                }),
                LogicalPlan::Limit {
                    input,
                    skip: 0,
                    fetch,
                } if children[0].infallible
                    && fetch.is_none_or(|n| children[0].max_rows.is_some_and(|m| m <= n)) =>
                {
                    Ok(Transformed::yes(input.take()))
                }
                LogicalPlan::Sort { input, exprs }
                    if children[0].ordered_on(exprs, &input.schema()) =>
                {
                    Ok(Transformed::yes(input.take()))
                }
                LogicalPlan::Sort { input, exprs } => {
                    let changed = strip_covered_sort(input, &children[0], exprs);
                    Ok(Transformed {
                        data: node,
                        transformed: changed,
                    })
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                } => {
                    let mut changed = false;
                    let visible = input.schema();
                    if let LogicalPlan::Project {
                        input: inner_input,
                        exprs: inner_exprs,
                        schema: inner_schema,
                    } = input.as_mut()
                        && schemas_type_compatible(inner_schema, &visible)
                    {
                        let base_schema = inner_input.schema();
                        if let Some(merged) =
                            try_merge_projects(exprs, inner_exprs, &visible, &base_schema)
                        {
                            let new_in = inner_input.take();
                            **input = new_in;
                            *exprs = merged;
                            changed = true;
                        }
                    }
                    let mut input_schema = if changed { input.schema() } else { visible };
                    if *schema != input_schema
                        && rebase_project(input, &input_schema, exprs, schema)
                    {
                        input_schema = input.schema();
                        changed = true;
                    }
                    if exprs.len() == input_schema.len()
                        && *schema == input_schema
                        && exprs.iter().enumerate().all(|(i, e)| {
                            qualifier_compatible(input_schema.field(i), schema.field(i), schema, i)
                                && direct_slot(e, &input_schema) == Some(i)
                        })
                    {
                        return Ok(Transformed::yes(input.take()));
                    }
                    Ok(Transformed {
                        data: node,
                        transformed: changed,
                    })
                }
                LogicalPlan::Union { inputs, schema } => Ok(flatten_union(
                    children,
                    std::mem::take(inputs),
                    false,
                    std::mem::replace(schema, goose_ir::Schema::empty()),
                )),
                LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    grouping_sets,
                    aggr_exprs,
                    default_groups,
                    schema,
                } if aggr_exprs.is_empty()
                    && grouping_sets.is_empty()
                    && default_groups.is_empty()
                    && identity_group(input, group_exprs, schema)
                    && matches!(input.as_ref(), LogicalPlan::Union { .. }) =>
                {
                    let LogicalPlan::Union {
                        inputs,
                        schema: union_schema,
                    } = input.as_mut()
                    else {
                        unreachable!()
                    };
                    let result = flatten_union(
                        children,
                        std::mem::take(inputs),
                        true,
                        std::mem::replace(union_schema, goose_ir::Schema::empty()),
                    );
                    let changed = result.transformed;
                    **input = result.data;
                    Ok(Transformed {
                        data: node,
                        transformed: changed,
                    })
                }
                LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    grouping_sets,
                    aggr_exprs,
                    default_groups,
                    schema,
                } if default_groups.is_empty() && grouping_sets.is_empty() => {
                    if let Some(exprs) = unique_group_projection(
                        &children[0],
                        &input.schema(),
                        group_exprs,
                        aggr_exprs,
                    ) {
                        return Ok(Transformed::yes(LogicalPlan::Project {
                            input: Box::new(input.take()),
                            exprs,
                            schema: schema.clone(),
                        }));
                    }
                    Ok(Transformed::no(node))
                }
                _ => Ok(Transformed::no(node)),
            },
        )?;
        Ok((res.data, res.transformed))
    }
}
