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

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::direct_slot;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::properties::rewrite_with_properties;
use goose_ir::transform_expr_up_opt;

use super::bindings::slot;
use super::bindings::total;
use super::bindings::unalias;
use crate::OptimizerRule;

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
        LogicalPlan::SubqueryAlias { input, schema, .. } => {
            if schema != source || !rebase_scan(input, source, bindings) {
                return false;
            }
            rebind(schema);
        }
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

fn is_empty(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::EmptyRelation {
            produce_one_row: false,
            ..
        }
    )
}

fn empty(schema: Schema) -> LogicalPlan {
    LogicalPlan::EmptyRelation {
        produce_one_row: false,
        schema,
    }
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
    children: &[LogicalProperties],
) -> Option<LogicalPlan> {
    use JoinType::*;
    let LogicalPlan::Join {
        left,
        right,
        join_type,
        on,
        schema,
        ..
    } = plan
    else {
        return None;
    };
    let (l, r) = (is_empty(left), is_empty(right));
    if !(l || r) {
        return None;
    }
    // Keys may still be evaluated on the nonempty input, even with no matches.
    if on
        .iter()
        .any(|(a, b)| (!l && !a.is_infallible()) || (!r && !b.is_infallible()))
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

#[cfg(test)]
std::thread_local! {
    static TEST_UNION_INPUT_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn flatten_union(
    children: &[LogicalProperties],
    inputs: Vec<LogicalPlan>,
    all: bool,
    outer_distinct: bool,
    schema: goose_ir::Schema,
) -> Transformed<LogicalPlan> {
    // Even an empty input can block pushdown through a union. Keep that
    // boundary if removing or flattening it could hide a sibling's error.
    // Under DISTINCT or grouping the child already summarizes the union.
    let can_prune = children.iter().all(|props| {
        #[cfg(test)]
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
                all: child_all,
                schema: child_schema,
            } if schemas_type_compatible(child_schema, &schema)
                && (can_prune
                    || super::predicate_pushdown::schema_has_unique_legacy_keys(child_schema))
                && (*child_all || !all || outer_distinct) =>
            {
                changed = true;
                pending.extend(std::mem::take(inputs).into_iter().rev());
            }
            LogicalPlan::Distinct { input } if !all || outer_distinct => {
                changed = true;
                pending.push(input.take());
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                default_groups,
                schema: child_schema,
            } if (!all || outer_distinct)
                && aggr_exprs.is_empty()
                && default_groups.is_empty()
                && identity_group(input, group_exprs, child_schema) =>
            {
                changed = true;
                pending.push(input.take());
            }
            LogicalPlan::EmptyRelation {
                produce_one_row: false,
                ..
            } if can_prune => changed = true,
            _ => out.push(node),
        }
    }
    if out.is_empty() {
        return Transformed::yes(empty(schema));
    }
    if can_prune
        && all
        && let [only] = out.as_mut_slice()
        && let Some(single) = align(only, &schema)
    {
        return Transformed::yes(single);
    }
    let plan = LogicalPlan::Union {
        inputs: out,
        all,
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
fn strip_covered_sort(input: &mut LogicalPlan, keys: &[goose_ir::SortExpr]) -> bool {
    let mut candidate = &*input;
    loop {
        candidate = match candidate {
            LogicalPlan::Sort { .. } => break,
            LogicalPlan::Project { input, .. } | LogicalPlan::SubqueryAlias { input, .. } => input,
            _ => return false,
        };
    }
    if !goose_ir::properties::LogicalProperties::derive(input).ordered_on(keys, &input.schema()) {
        return false;
    }
    #[stacksafe::stacksafe]
    fn strip(child: &mut LogicalPlan, count: usize) -> bool {
        match child {
            LogicalPlan::SubqueryAlias { input, .. } => strip(input, count),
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
        let res = rewrite_with_properties(plan, &mut |mut node, children| match &mut node {
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::TopN { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::SubqueryAlias { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::Unnest { input, .. }
                if is_empty(input) =>
            {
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
            LogicalPlan::Distinct { input }
                if {
                    let schema = input.schema();
                    schema
                        .fields
                        .iter()
                        .all(|f| is_substitutable_eq_type(&f.data_type))
                        && children[0].unique_on(&(0..schema.len()).collect::<Vec<_>>())
                } =>
            {
                Ok(Transformed::yes(input.take()))
            }
            LogicalPlan::TopN { input, exprs, .. } | LogicalPlan::Sort { input, exprs } => {
                let changed = strip_covered_sort(input, exprs);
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
                // Alias layers change bindings but preserve slot order. Resolve
                // the outer expressions in the visible schema before substitution.
                let visible = input.schema();
                let mut child = input.as_mut();
                while let LogicalPlan::SubqueryAlias { input, .. } = child {
                    child = input;
                }
                if let LogicalPlan::Project {
                    input: inner_input,
                    exprs: inner_exprs,
                    schema: inner_schema,
                } = child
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
                if *schema != input_schema && rebase_project(input, &input_schema, exprs, schema) {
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
            LogicalPlan::Union {
                inputs,
                all,
                schema,
            } => Ok(flatten_union(
                children,
                std::mem::take(inputs),
                *all,
                false,
                std::mem::replace(schema, goose_ir::Schema::empty()),
            )),
            LogicalPlan::Distinct { input } => match input.as_mut() {
                LogicalPlan::Union {
                    inputs,
                    all,
                    schema,
                } => {
                    let prev_all = *all;
                    let result = flatten_union(
                        children,
                        std::mem::take(inputs),
                        true,
                        true,
                        std::mem::replace(schema, goose_ir::Schema::empty()),
                    );
                    let changed = !prev_all || result.transformed;
                    **input = result.data;
                    Ok(Transformed {
                        data: node,
                        transformed: changed,
                    })
                }
                _ => Ok(Transformed::no(node)),
            },
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                default_groups,
                schema,
            } if aggr_exprs.is_empty()
                && default_groups.is_empty()
                && identity_group(input, group_exprs, schema)
                && matches!(input.as_ref(), LogicalPlan::Union { .. }) =>
            {
                let LogicalPlan::Union {
                    inputs,
                    all,
                    schema: union_schema,
                } = input.as_mut()
                else {
                    unreachable!()
                };
                let prev_all = *all;
                let result = flatten_union(
                    children,
                    std::mem::take(inputs),
                    true,
                    true,
                    std::mem::replace(union_schema, goose_ir::Schema::empty()),
                );
                let changed = !prev_all || result.transformed;
                **input = result.data;
                Ok(Transformed {
                    data: node,
                    transformed: changed,
                })
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                default_groups,
                schema,
            } if default_groups.is_empty() => {
                if let Some(exprs) =
                    unique_group_projection(&children[0], &input.schema(), group_exprs, aggr_exprs)
                {
                    return Ok(Transformed::yes(LogicalPlan::Project {
                        input: Box::new(input.take()),
                        exprs,
                        schema: schema.clone(),
                    }));
                }
                Ok(Transformed::no(node))
            }
            _ => Ok(Transformed::no(node)),
        })?;
        Ok((res.data, res.transformed))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;

    use super::*;

    #[test]
    fn scan_rebinding_preserves_layout_and_predicates() {
        let raw = crate::test_utils::scan("t", &["unused", "k", "v"])
            .schema()
            .with_global_ids();
        let predicate = col_ref(raw.field(2)).gt(goose_ir::lit(0_i64));
        let mut scan = goose_ir::TableScanSpec::new("t", raw);
        scan.projection = Some(vec![1, 2]);
        scan.filters.push(predicate.clone());
        let input = crate::test_utils::filter(LogicalPlan::TableScan(scan), predicate);
        let source = input.schema();
        let output = source.with_global_ids();
        let project = |schema| LogicalPlan::Project {
            input: Box::new(input.clone()),
            exprs: source.fields.iter().map(col_ref).collect(),
            schema,
        };
        let (plan, changed) = RedundantElimination
            .optimize(project(output.clone()))
            .unwrap();
        assert!(changed);
        assert_eq!(plan.schema(), output);
        let LogicalPlan::Filter { input, predicate } = &plan else {
            panic!("expected filter")
        };
        let LogicalPlan::TableScan(scan) = input.as_ref() else {
            panic!("expected scan")
        };
        assert_eq!(
            *predicate,
            col_ref(output.field(1)).gt(goose_ir::lit(0_i64))
        );
        assert_eq!(scan.filters, std::slice::from_ref(predicate));

        for change in [
            |s: &mut Schema| s.fields.swap(0, 1),
            |s: &mut Schema| s.fields[0].name = "renamed".into(),
            |s: &mut Schema| s.fields[0].nullable = false,
            |s: &mut Schema| s.fields[0].qualifier = Some("other".into()),
            |s: &mut Schema| s.fields[0].data_type = DataType::Int32,
        ] {
            let mut schema = output.clone();
            change(&mut schema);
            let plan = project(schema);
            assert_eq!(
                RedundantElimination.optimize(plan.clone()).unwrap(),
                (plan, false)
            );
        }
    }

    #[test]
    fn qualifier_clearing_project_is_kept_when_it_would_shadow_dotted_column() {
        let raw = Schema::new(vec![
            Field::new("x", DataType::Int64, true).with_qualifier("q"),
            Field::new("q.x", DataType::Int64, true),
        ])
        .with_global_ids();
        let input = LogicalPlan::TableScan(goose_ir::TableScanSpec::new("t", raw.clone()));
        let mut cleared = raw.clone();
        cleared.fields[0].qualifier = None;
        let plan = LogicalPlan::Project {
            input: Box::new(input),
            exprs: raw.fields.iter().map(col_ref).collect(),
            schema: cleared,
        };
        assert_eq!(
            RedundantElimination.optimize(plan.clone()).unwrap(),
            (plan, false)
        );
    }

    #[test]
    fn mixed_bound_and_unbound_schema_is_not_rebased() {
        let mut raw = Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Int64, true).with_id(goose_ir::ColumnId(1)),
        ]);
        let mut scan = goose_ir::TableScanSpec::new("t", raw.clone());
        let pred = Expr::Column {
            id: goose_ir::ColumnId(2),
            qualifier: None,
            name: "x".into(),
            data_type: DataType::Int64,
        }
        .gt(goose_ir::lit(0_i64));
        scan.filters.push(pred.clone());
        let input = crate::test_utils::filter(LogicalPlan::TableScan(scan), pred);
        raw.fields[1].id = Some(goose_ir::ColumnId(2));
        let plan = LogicalPlan::Project {
            input: Box::new(input.clone()),
            exprs: input.schema().fields.iter().map(col_ref).collect(),
            schema: raw,
        };
        assert_eq!(
            RedundantElimination.optimize(plan.clone()).unwrap(),
            (plan, false)
        );
    }

    #[test]
    fn empty_union_inputs_are_retained_around_a_fallible_survivor() {
        let survivor = crate::test_utils::project(
            crate::test_utils::scan("t", &["k"]),
            vec![goose_ir::cast(goose_ir::col("k"), DataType::Int8).alias("n")],
        );
        for count in [0, 1, 256] {
            let schema = survivor.schema();
            let mut inputs = vec![empty(schema.clone()); count];
            inputs.push(survivor.clone());
            let union = LogicalPlan::Union {
                inputs,
                schema,
                all: true,
            };
            TEST_UNION_INPUT_CHECKS.with(|c| c.set(0));
            assert_eq!(
                RedundantElimination.optimize(union.clone()).unwrap(),
                (union, false)
            );
            assert_eq!(
                TEST_UNION_INPUT_CHECKS.with(std::cell::Cell::get),
                count + 1
            );
        }
    }

    #[test]
    fn a_distinct_union_can_flatten_children_that_a_bag_union_must_retain() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
        let leaf = LogicalPlan::Values {
            schema: schema.clone(),
            rows: vec![],
        };
        let union = |inputs, all| LogicalPlan::Union {
            inputs,
            all,
            schema: schema.clone(),
        };
        for (outer, inner, n) in [
            (false, false, 3),
            (false, true, 3),
            (true, true, 3),
            (true, false, 2),
        ] {
            let nested = union(
                vec![union(vec![leaf.clone(), leaf.clone()], inner), leaf.clone()],
                outer,
            );
            let (out, changed) = RedundantElimination.optimize(nested).unwrap();
            let LogicalPlan::Union { inputs, all, .. } = &out else {
                panic!("expected union")
            };
            assert_eq!((inputs.len(), *all, changed), (n, outer, n == 3));
        }
    }

    #[test]
    fn merges_safe_adjacent_projects_and_guards_fallible_or_duplicated_exprs() {
        use goose_ir::BinaryOp;
        use goose_ir::TableScanSpec;
        use goose_ir::col_with_id;
        use goose_ir::lit;
        use goose_ir::next_column_id;

        let a_id = next_column_id();
        let b_id = next_column_id();
        let scan_schema = Schema::new(vec![
            Field::new("a", DataType::Float64, true).with_id(a_id),
            Field::new("b", DataType::Float64, true).with_id(b_id),
        ]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", scan_schema));

        // 1. Safe single-use arithmetic + column rename fuses into a single Project.
        let inner_x = next_column_id();
        let inner_b = next_column_id();
        let inner = LogicalPlan::Project {
            input: Box::new(scan.clone()),
            exprs: vec![
                goose_ir::binary(
                    col_with_id(a_id, None, "a", DataType::Float64),
                    BinaryOp::Add,
                    lit(1.0f64),
                )
                .alias("x"),
                col_with_id(b_id, None, "b", DataType::Float64),
            ],
            schema: Schema::new(vec![
                Field::new("x", DataType::Float64, true).with_id(inner_x),
                Field::new("b", DataType::Float64, true).with_id(inner_b),
            ]),
        };
        let outer_y = next_column_id();
        let outer = LogicalPlan::Project {
            input: Box::new(inner),
            exprs: vec![
                goose_ir::binary(
                    col_with_id(inner_x, None, "x", DataType::Float64),
                    BinaryOp::Mul,
                    lit(2.0f64),
                )
                .alias("y"),
            ],
            schema: Schema::new(vec![
                Field::new("y", DataType::Float64, true).with_id(outer_y),
            ]),
        };
        let (fused, changed) = RedundantElimination.optimize(outer).unwrap();
        assert!(changed);
        let LogicalPlan::Project { input, .. } = &fused else {
            panic!("expected fused Project");
        };
        assert!(matches!(input.as_ref(), LogicalPlan::TableScan(_)));

        // 2. Fallible inner expression (integer division) must NOT fuse/drop.
        let i_id = next_column_id();
        let int_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "ti",
            Schema::new(vec![Field::new("i", DataType::Int64, true).with_id(i_id)]),
        ));
        let div_id = next_column_id();
        let fallible_inner = LogicalPlan::Project {
            input: Box::new(int_scan),
            exprs: vec![
                goose_ir::binary(
                    lit(10i64),
                    BinaryOp::Div,
                    col_with_id(i_id, None, "i", DataType::Int64),
                )
                .alias("q"),
            ],
            schema: Schema::new(vec![Field::new("q", DataType::Int64, true).with_id(div_id)]),
        };
        let fallible_outer = LogicalPlan::Project {
            input: Box::new(fallible_inner),
            exprs: vec![lit(1i64).alias("c")],
            schema: Schema::new(vec![
                Field::new("c", DataType::Int64, false).with_id(next_column_id()),
            ]),
        };
        let (kept, changed) = RedundantElimination.optimize(fallible_outer).unwrap();
        assert!(!changed);
        let LogicalPlan::Project { input, .. } = &kept else {
            panic!("expected Project");
        };
        assert!(matches!(input.as_ref(), LogicalPlan::Project { .. }));
    }

    #[test]
    fn empty_unary_chain_keeps_output_fields_and_one_row_sources() {
        let src = Schema::new(vec![Field::new("x", DataType::Int64, true)]);
        let mut node = LogicalPlan::Filter {
            input: Box::new(empty(src.clone())),
            predicate: goose_ir::lit(true),
        };
        node = LogicalPlan::Project {
            input: Box::new(node),
            exprs: vec![goose_ir::col("x")],
            schema: src.clone(),
        };
        node = LogicalPlan::Sort {
            input: Box::new(node),
            exprs: vec![],
        };
        node = LogicalPlan::TopN {
            input: Box::new(node),
            exprs: vec![],
            fetch: 1,
        };
        node = LogicalPlan::Limit {
            input: Box::new(node),
            skip: 1,
            fetch: None,
        };
        node = LogicalPlan::Distinct {
            input: Box::new(node),
        };
        node = LogicalPlan::Window {
            input: Box::new(node),
            window_exprs: vec![],
            partition_limit: None,
            schema: src.clone(),
        };
        node = LogicalPlan::SubqueryAlias {
            input: Box::new(node),
            alias: "q".into(),
            schema: src,
        };
        node = LogicalPlan::Unnest {
            input: Box::new(node),
            outer_on: None,
            exprs: vec![],
            fields: vec![Field::new("item", DataType::Int32, true)],
        };
        let expected = empty(node.schema());
        assert_eq!(RedundantElimination.optimize(node).unwrap().0, expected);
        let one = LogicalPlan::EmptyRelation {
            produce_one_row: true,
            schema: Schema::empty(),
        };
        assert!(!is_empty(&one));
    }

    #[test]
    fn empty_joins_preserve_errors_and_preserved_rows() {
        use JoinType::*;
        let scan = crate::test_utils::scan("t", &["x"]);
        let zero = empty(Schema::empty());
        let run = |join_type: JoinType, left: LogicalPlan, right: LogicalPlan| {
            let schema = Schema::new(join_type.output_columns(
                left.schema().fields,
                right.schema().fields,
                |f| f.nullable = true,
            ));
            RedundantElimination
                .optimize(LogicalPlan::Join {
                    left: Box::new(left),
                    right: Box::new(right),
                    on: vec![],
                    filter: None,
                    join_type,
                    schema,
                })
                .unwrap()
                .0
        };
        for jt in [Inner, Cross, LeftSemi, RightSemi, Left, Right, LeftAnti] {
            assert_eq!(is_empty(&run(jt, zero.clone(), scan.clone())), jt != Right);
            assert_eq!(
                is_empty(&run(jt, scan.clone(), zero.clone())),
                !matches!(jt, Left | LeftAnti)
            );
        }
        assert_eq!(run(LeftAnti, scan.clone(), zero.clone()), scan);
        let failing = LogicalPlan::Project {
            schema: scan.schema(),
            input: Box::new(scan),
            exprs: vec![goose_ir::lit(1i64) / goose_ir::lit(0i64)],
        };
        assert!(!is_empty(&run(Inner, zero, failing)));
    }

    #[test]
    fn union_alignment_preserves_idless_output_qualifier() {
        let branch = Schema::new(vec![
            Field::new("x", DataType::Int64, true).with_qualifier("b"),
        ]);
        let schema = branch.with_qualifier("u");
        let union = LogicalPlan::Union {
            inputs: vec![
                empty(schema.clone()),
                LogicalPlan::TableScan(goose_ir::TableScanSpec::new("b", branch)),
            ],
            all: true,
            schema,
        };
        let (plan, _) = RedundantElimination.optimize(union).unwrap();
        assert!(matches!(plan, LogicalPlan::Project { .. }));
        assert_eq!(plan.schema().field(0).qualifier.as_deref(), Some("u"));
    }

    #[test]
    fn union_alignment_and_alias_fusion_keep_visible_ids() {
        let scan = crate::test_utils::scan("t", &["x"]);
        let schema = scan.schema().with_global_ids();
        let union = |inputs, all| LogicalPlan::Union {
            inputs,
            all,
            schema: schema.clone(),
        };
        let zero = empty(schema.clone());
        let optimize = |p| RedundantElimination.optimize(p).unwrap().0;
        assert_eq!(
            optimize(union(vec![zero.clone(), zero.clone()], true)),
            zero
        );
        let single = optimize(union(vec![zero.clone(), scan.clone()], true));
        assert_eq!(single.schema(), schema);
        assert!(matches!(single, LogicalPlan::Project { .. }));
        let distinct = optimize(union(vec![zero, scan], false));
        assert!(matches!(distinct, LogicalPlan::Union { all: false, .. }));
        let alias = LogicalPlan::SubqueryAlias {
            input: Box::new(single),
            schema: schema.with_global_ids(),
            alias: "q".into(),
        };
        let output = schema.with_global_ids().with_qualifier("out");
        let result = optimize(LogicalPlan::Project {
            exprs: vec![col_ref(alias.schema().field(0))],
            input: Box::new(alias),
            schema: output.clone(),
        });
        assert_eq!(result.schema(), output);
        assert!(
            matches!(&result,LogicalPlan::Project {input,..} if matches!(input.as_ref(), LogicalPlan::TableScan(_)))
        );
    }
}
