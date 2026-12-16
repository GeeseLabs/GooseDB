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

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::stats::disjunction_arms;
use goose_ir::transform_plan_up;
use stacksafe::stacksafe;

use crate::OptimizerRule;

/// Pushes pure, infallible single-side expressions from a `Project` directly onto the
/// build side (`right`) of an `Inner` join when computing them before the join strictly
/// narrows the build-side payload width (e.g. collapsing multiple wide `Decimal128`
/// inputs into one derived measure before hash-table materialization).
pub(crate) struct NarrowJoinProject;

/// Returns `true` when `plan` is a plain unfiltered `TableScan` (possibly under
/// a pass-through `Project`), meaning the join does not prune
/// probe rows via a pushed scan filter on this side.
#[stacksafe]
fn is_unfiltered_scan(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(spec) => spec.filters.is_empty(),
        LogicalPlan::Project { input, .. } => is_unfiltered_scan(input),
        _ => false,
    }
}

#[stacksafe]
fn contains_join(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join { .. } => true,
        LogicalPlan::Project { input, .. } | LogicalPlan::Filter { input, .. } => {
            contains_join(input)
        }
        _ => false,
    }
}

#[stacksafe]
fn narrow_project_node(node: &mut LogicalPlan) -> bool {
    let LogicalPlan::Project { exprs, input, .. } = node else {
        return false;
    };
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        on,
        filter,
        schema: join_schema,
    } = input.as_mut()
    else {
        return false;
    };
    let mut did_change = false;
    // 1. Always narrow the build side (`right`) when pure single-side expressions strictly reduce
    //    its carried byte width.
    let left_schema = left.schema();
    let right_schema = right.schema();
    if let Some((new_exprs, new_right_exprs, new_right_schema, new_join_schema)) = try_narrow_side(
        exprs,
        &left_schema,
        &right_schema,
        on,
        filter.as_ref(),
        false,
    ) {
        let orig_right = right.take();
        **right = LogicalPlan::Project {
            exprs: new_right_exprs,
            input: Box::new(orig_right),
            schema: new_right_schema,
        };
        *join_schema = new_join_schema;
        *exprs = new_exprs;
        did_change = true;
    }
    // 2. Also narrow a joined `left` subtree when `right` is an unfiltered scan (non-selective
    //    partner): narrows streaming probe batches and enables physical build-side flipping into a
    //    compact hash table.
    if filter.is_none() && contains_join(left) && is_unfiltered_scan(right) {
        let left_schema = left.schema();
        let right_schema = right.schema();
        if let Some((new_exprs, new_left_exprs, new_left_schema, new_join_schema)) = try_narrow_side(
            exprs,
            &right_schema,
            &left_schema,
            on,
            filter.as_ref(),
            true,
        ) {
            let orig_left = left.take();
            **left = LogicalPlan::Project {
                exprs: new_left_exprs,
                input: Box::new(orig_left),
                schema: new_left_schema,
            };
            *join_schema = new_join_schema;
            *exprs = new_exprs;
            did_change = true;
        }
    }
    did_change
}

fn is_expensive_disjunct(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| {
        matches!(
            node,
            Expr::InList { .. }
                | Expr::ScalarFunction { .. }
                | Expr::Case { .. }
                | Expr::Between { .. }
        )
    })
}

type PassthroughProjectMut<'a> = (&'a mut Vec<Expr>, &'a mut Schema);

fn unwrap_passthrough_project(
    plan: &mut LogicalPlan,
) -> Option<(&mut LogicalPlan, Option<PassthroughProjectMut<'_>>)> {
    if matches!(
        plan,
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            ..
        }
    ) {
        return Some((plan, None));
    }
    if let LogicalPlan::Project {
        exprs,
        input,
        schema,
    } = plan
        && matches!(
            input.as_ref(),
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                ..
            }
        )
    {
        let in_schema = input.schema();
        let all_passthrough = exprs.iter().zip(&schema.fields).all(|(e, out_f)| {
            let (inner, _) = unwrap_alias(e);
            let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = inner
            else {
                return false;
            };
            let Some(src_idx) = in_schema.resolve_column(*id, qualifier.as_deref(), name) else {
                return false;
            };
            let src_f = in_schema.field(src_idx);
            src_f.name == out_f.name && src_f.qualifier == out_f.qualifier && src_f.id == out_f.id
        });
        if all_passthrough {
            return Some((input.as_mut(), Some((exprs, schema))));
        }
    }
    None
}

fn has_unique_column_resolution(schema: &Schema) -> bool {
    schema.fields.iter().enumerate().all(|(idx, f)| {
        schema.resolve_column(
            f.id.unwrap_or(goose_ir::ColumnId::UNBOUND),
            f.qualifier.as_deref(),
            &f.name,
        ) == Some(idx)
    })
}

/// Pre-evaluates pure, infallible single-side disjuncts of a `Filter` over an `Inner` join
/// (optionally separated by a pure non-renaming pass-through `Project`) as a single `Boolean`
/// flag on that join input, avoiding re-evaluating multi-arm or expensive predicates on every
/// joined row and letting subsequent projection pruning drop columns only used by those arms.
#[stacksafe]
fn narrow_filter_disjunction(node: &mut LogicalPlan) -> bool {
    let LogicalPlan::Filter { predicate, input } = node else {
        return false;
    };
    let orig_filter_schema = input.schema();
    if !has_unique_column_resolution(&orig_filter_schema) {
        return false;
    }
    let Some((join_node, mut mid_proj)) = unwrap_passthrough_project(input.as_mut()) else {
        return false;
    };
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        schema: join_schema,
        ..
    } = join_node
    else {
        return false;
    };

    let left_schema = left.schema();
    let right_schema = right.schema();
    let can_push_right = has_unique_column_resolution(&right_schema);
    // Avoid pushing expensive disjuncts onto the probe side (`left`) when `right` is a filtered
    // input or sub-join, since unmatched probe rows would otherwise pay the pre-evaluation cost.
    let can_push_left = is_unfiltered_scan(right) && has_unique_column_resolution(&left_schema);
    if !can_push_right && !can_push_left {
        return false;
    }
    let conjuncts = split_conjunction(predicate.clone());

    let mut new_conjuncts = Vec::with_capacity(conjuncts.len());
    let mut pushed_left: Vec<(Field, Expr)> = Vec::new();
    let mut pushed_right: Vec<(Field, Expr)> = Vec::new();
    let mut changed = false;

    for conj in conjuncts {
        let arms = disjunction_arms(&conj);
        if arms.len() < 2 {
            new_conjuncts.push(conj);
            continue;
        }
        let mut right_arms: Vec<Expr> = Vec::new();
        let mut left_arms: Vec<Expr> = Vec::new();
        let mut mixed_arms: Vec<Expr> = Vec::new();
        for arm in arms {
            let mut r_slots = HashSet::new();
            let mut l_slots = HashSet::new();
            if collect_right_only_slots(arm, &left_schema, &right_schema, &mut r_slots)
                && !r_slots.is_empty()
                && goose_function::expr_is_infallible(arm, Some(&right_schema))
            {
                right_arms.push(arm.clone());
            } else if collect_right_only_slots(arm, &right_schema, &left_schema, &mut l_slots)
                && !l_slots.is_empty()
                && goose_function::expr_is_infallible(arm, Some(&left_schema))
            {
                left_arms.push(arm.clone());
            } else {
                mixed_arms.push(arm.clone());
            }
        }
        let push_side = |arms: Vec<Expr>,
                         target_schema: &Schema,
                         pushed: &mut Vec<(Field, Expr)>,
                         has_other: bool|
         -> (Option<Expr>, Vec<Expr>) {
            let worth = has_other
                && !arms.is_empty()
                && (arms.len() >= 2 || arms.iter().any(is_expensive_disjunct));
            if !worth {
                return (None, arms);
            }
            let pred = arms
                .clone()
                .into_iter()
                .reduce(Expr::or)
                .expect("non-empty arms");
            let Ok(out_field) = pred.to_field(target_schema) else {
                return (None, arms);
            };
            if out_field.data_type != DataType::Boolean {
                return (None, arms);
            }
            let id = next_column_id();
            let name = format!("__narrow_or_{}", id.0);
            let field = Field::new(name.clone(), DataType::Boolean, out_field.nullable).with_id(id);
            let flag_col = col_ref(&field);
            pushed.push((
                field,
                Expr::Alias {
                    expr: Box::new(pred),
                    name,
                },
            ));
            (Some(flag_col), Vec::new())
        };

        let has_non_right = !left_arms.is_empty() || !mixed_arms.is_empty();
        let has_non_left = !right_arms.is_empty() || !mixed_arms.is_empty();
        let (r_flag, r_rest) = if can_push_right {
            push_side(right_arms, &right_schema, &mut pushed_right, has_non_right)
        } else {
            (None, right_arms)
        };
        let (l_flag, l_rest) = if can_push_left {
            push_side(left_arms, &left_schema, &mut pushed_left, has_non_left)
        } else {
            (None, left_arms)
        };
        if r_flag.is_none() && l_flag.is_none() {
            new_conjuncts.push(conj);
            continue;
        }
        let rebuilt = r_flag
            .into_iter()
            .chain(l_flag)
            .chain(r_rest)
            .chain(l_rest)
            .chain(mixed_arms)
            .reduce(Expr::or)
            .expect("non-empty rebuilt disjunction");
        new_conjuncts.push(rebuilt);
        changed = true;
    }

    if !changed {
        return false;
    }

    let mut new_left_fields = left_schema.fields.clone();
    if !pushed_left.is_empty() {
        let mut new_left_exprs: Vec<Expr> = left_schema.fields.iter().map(col_ref).collect();
        for (field, aliased_expr) in pushed_left {
            new_left_exprs.push(aliased_expr);
            new_left_fields.push(field.clone());
            if let Some((ref mut proj_exprs, ref mut proj_schema)) = mid_proj {
                proj_exprs.push(col_ref(&field));
                proj_schema.fields.push(field);
            }
        }
        let orig_left = left.take();
        **left = LogicalPlan::Project {
            exprs: new_left_exprs,
            input: Box::new(orig_left),
            schema: Schema::new(new_left_fields.clone()),
        };
    }

    let mut new_right_fields = right_schema.fields.clone();
    if !pushed_right.is_empty() {
        let mut new_right_exprs: Vec<Expr> = right_schema.fields.iter().map(col_ref).collect();
        for (field, aliased_expr) in pushed_right {
            new_right_exprs.push(aliased_expr);
            new_right_fields.push(field.clone());
            if let Some((ref mut proj_exprs, ref mut proj_schema)) = mid_proj {
                proj_exprs.push(col_ref(&field));
                proj_schema.fields.push(field);
            }
        }
        let orig_right = right.take();
        **right = LogicalPlan::Project {
            exprs: new_right_exprs,
            input: Box::new(orig_right),
            schema: Schema::new(new_right_fields.clone()),
        };
    }

    let mut new_join_fields = Vec::with_capacity(new_left_fields.len() + new_right_fields.len());
    new_join_fields.extend(new_left_fields);
    new_join_fields.extend(new_right_fields);
    *join_schema = Schema::new(new_join_fields);
    *predicate = combine_conjunction(new_conjuncts).expect("non-empty conjuncts");

    let wrapped_filter = node.take();
    let preserve_exprs: Vec<Expr> = orig_filter_schema.fields.iter().map(col_ref).collect();
    *node = LogicalPlan::Project {
        exprs: preserve_exprs,
        input: Box::new(wrapped_filter),
        schema: orig_filter_schema,
    };
    true
}

impl OptimizerRule for NarrowJoinProject {
    fn name(&self) -> &'static str {
        "NarrowJoinProject"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let res = transform_plan_up(plan, &mut |mut node| {
            let changed = narrow_project_node(&mut node) || narrow_filter_disjunction(&mut node);
            Ok(if changed {
                Transformed::yes(node)
            } else {
                Transformed::no(node)
            })
        })?;
        Ok((res.data, res.transformed))
    }
}

#[stacksafe]
fn collect_right_only_slots(
    expr: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
    out: &mut HashSet<usize>,
) -> bool {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            if left_schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_some()
            {
                return false;
            }
            let Some(slot) = right_schema.resolve_column(*id, qualifier.as_deref(), name) else {
                return false;
            };
            out.insert(slot);
            true
        }
        Expr::OuterColumn { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. } => false,
        Expr::Literal(_) => true,
        Expr::Alias { expr, .. }
        | Expr::UnaryExpr { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::Cast { expr, .. }
        | Expr::TryCast { expr, .. }
        | Expr::Try(expr) => collect_right_only_slots(expr, left_schema, right_schema, out),
        Expr::BinaryExpr { left, right, .. } => {
            collect_right_only_slots(left, left_schema, right_schema, out)
                && collect_right_only_slots(right, left_schema, right_schema, out)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_right_only_slots(expr, left_schema, right_schema, out)
                && collect_right_only_slots(low, left_schema, right_schema, out)
                && collect_right_only_slots(high, left_schema, right_schema, out)
        }
        Expr::InList { expr, list, .. } => {
            collect_right_only_slots(expr, left_schema, right_schema, out)
                && list
                    .iter()
                    .all(|e| collect_right_only_slots(e, left_schema, right_schema, out))
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            operand
                .as_deref()
                .is_none_or(|e| collect_right_only_slots(e, left_schema, right_schema, out))
                && when_then.iter().all(|(w, t)| {
                    collect_right_only_slots(w, left_schema, right_schema, out)
                        && collect_right_only_slots(t, left_schema, right_schema, out)
                })
                && else_expr
                    .as_deref()
                    .is_none_or(|e| collect_right_only_slots(e, left_schema, right_schema, out))
        }
        Expr::ScalarFunction { args, .. } => args
            .iter()
            .all(|e| collect_right_only_slots(e, left_schema, right_schema, out)),
        _ => false,
    }
}

fn collect_referenced_right_slots(expr: &Expr, right_schema: &Schema, out: &mut HashSet<usize>) {
    let _ = expr.any_expr(&mut |node| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = node
        {
            if let Some(slot) = right_schema.resolve_column(*id, qualifier.as_deref(), name) {
                out.insert(slot);
            } else if !id.is_bound() {
                for (slot, field) in right_schema.fields.iter().enumerate() {
                    if field.name == *name {
                        out.insert(slot);
                    }
                }
            }
        }
        false
    });
}

fn unwrap_alias(expr: &Expr) -> (&Expr, Option<&str>) {
    match expr {
        Expr::Alias { expr, name } => (expr.as_ref(), Some(name.as_str())),
        other => (other, None),
    }
}

struct Candidate {
    inner: Expr,
    out_field: Field,
    right_slots: HashSet<usize>,
    proj_indices: Vec<(usize, Option<String>)>,
}

#[stacksafe]
fn try_narrow_side(
    exprs: &[Expr],
    other_schema: &Schema,
    target_schema: &Schema,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
    target_is_left: bool,
) -> Option<(Vec<Expr>, Vec<Expr>, Schema, Schema)> {
    let mut pinned_slots = HashSet::new();
    for (l, r) in on {
        collect_referenced_right_slots(l, target_schema, &mut pinned_slots);
        collect_referenced_right_slots(r, target_schema, &mut pinned_slots);
    }
    if let Some(flt) = filter {
        collect_referenced_right_slots(flt, target_schema, &mut pinned_slots);
    }

    let mut candidates: Vec<Candidate> = Vec::new();
    let mut by_expr = HashMap::<_, usize>::new();
    for (proj_idx, expr) in exprs.iter().enumerate() {
        let (inner, alias_name) = unwrap_alias(expr);
        let is_non_trivial = !matches!(inner, Expr::Column { .. } | Expr::Literal(_));
        let mut right_slots = HashSet::new();
        let target_only = is_non_trivial
            && collect_right_only_slots(inner, other_schema, target_schema, &mut right_slots)
            && !right_slots.is_empty();
        let infallible = target_only
            && inner.is_infallible_with(
                Some(target_schema),
                false,
                &goose_function::scalar_is_total,
                Some((true, None)),
            );
        let out_field = if infallible {
            inner
                .to_field(target_schema)
                .ok()
                .filter(|f| f.data_type != DataType::Null)
        } else {
            None
        };
        if let Some(out_field) = out_field {
            let key = super::bindings::ExprKey::new(inner, target_schema)?;
            if let Some(&i) = by_expr.get(&key) {
                candidates[i]
                    .proj_indices
                    .push((proj_idx, alias_name.map(str::to_string)));
            } else {
                by_expr.insert(key, candidates.len());
                candidates.push(Candidate {
                    inner: inner.clone(),
                    out_field,
                    right_slots,
                    proj_indices: vec![(proj_idx, alias_name.map(str::to_string))],
                });
            }
        } else {
            collect_referenced_right_slots(expr, target_schema, &mut pinned_slots);
        }
    }

    if candidates.is_empty() {
        return None;
    }

    // Partition candidates into connected components over shared unpinned target slots.
    let mut slot_to_cands: HashMap<usize, Vec<usize>> = HashMap::new();
    for (ci, cand) in candidates.iter().enumerate() {
        for &slot in &cand.right_slots {
            if !pinned_slots.contains(&slot) {
                slot_to_cands.entry(slot).or_default().push(ci);
            }
        }
    }

    let mut visited = vec![false; candidates.len()];
    let mut pushed_cands = Vec::new();
    let mut freed_slots = HashSet::new();
    for start in 0..candidates.len() {
        if visited[start] {
            continue;
        }
        let mut stack = vec![start];
        visited[start] = true;
        let mut comp_cands = Vec::new();
        let mut comp_freed = HashSet::new();
        while let Some(ci) = stack.pop() {
            comp_cands.push(ci);
            for &slot in &candidates[ci].right_slots {
                if !pinned_slots.contains(&slot)
                    && comp_freed.insert(slot)
                    && let Some(neighbors) = slot_to_cands.get(&slot)
                {
                    for &ni in neighbors {
                        if !visited[ni] {
                            visited[ni] = true;
                            stack.push(ni);
                        }
                    }
                }
            }
        }
        if comp_freed.is_empty() {
            continue;
        }
        let saved_bytes: usize = comp_freed
            .iter()
            .map(|&s| target_schema.field(s).data_type.nominal_byte_width())
            .sum();
        let added_bytes: usize = comp_cands
            .iter()
            .map(|&ci| candidates[ci].out_field.data_type.nominal_byte_width())
            .sum();
        if saved_bytes > added_bytes {
            pushed_cands.extend(comp_cands);
            freed_slots.extend(comp_freed);
        }
    }

    if pushed_cands.is_empty() {
        return None;
    }
    pushed_cands.sort_unstable();

    let mut new_target_exprs = Vec::with_capacity(
        target_schema
            .len()
            .saturating_sub(freed_slots.len())
            .saturating_add(pushed_cands.len()),
    );
    let mut new_target_fields = Vec::with_capacity(new_target_exprs.capacity());
    for (slot, field) in target_schema.fields.iter().enumerate() {
        if !freed_slots.contains(&slot) {
            new_target_exprs.push(super::bindings::resolved_col_ref(target_schema, slot)?);
            new_target_fields.push(field.clone());
        }
    }

    let mut new_outer_exprs = exprs.to_vec();
    for ci in pushed_cands {
        let cand = &candidates[ci];
        let id = next_column_id();
        let name = format!("__narrow_{}", id.0);
        let field = Field::new(
            name.clone(),
            cand.out_field.data_type.clone(),
            cand.out_field.nullable,
        )
        .with_id(id);
        new_target_exprs.push(Expr::Alias {
            expr: Box::new(cand.inner.clone()),
            name,
        });
        for &(proj_idx, ref alias_name) in &cand.proj_indices {
            let col = col_ref(&field);
            new_outer_exprs[proj_idx] = match alias_name {
                Some(alias) => Expr::Alias {
                    expr: Box::new(col),
                    name: alias.clone(),
                },
                None => col,
            };
        }
        new_target_fields.push(field);
    }

    let new_target_schema = Schema::new(new_target_fields);
    let mut new_join_fields = Vec::with_capacity(other_schema.len() + new_target_schema.len());
    if target_is_left {
        new_join_fields.extend(new_target_schema.fields.iter().cloned());
        new_join_fields.extend(other_schema.fields.iter().cloned());
    } else {
        new_join_fields.extend(other_schema.fields.iter().cloned());
        new_join_fields.extend(new_target_schema.fields.iter().cloned());
    }
    let new_join_schema = Schema::new(new_join_fields);

    Some((
        new_outer_exprs,
        new_target_exprs,
        new_target_schema,
        new_join_schema,
    ))
}

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::ScalarValue;
    use goose_ir::TableScanSpec;

    use super::*;

    fn dec_field(name: &str, p: u8, s: i8) -> Field {
        Field::new(name, DataType::Decimal(p, s), false).with_id(next_column_id())
    }

    fn i64_field(name: &str) -> Field {
        Field::new(name, DataType::Int64, false).with_id(next_column_id())
    }

    #[test]
    fn pushes_infallible_narrowing_expr_and_skips_fallible_or_widening() {
        let lk = i64_field("lk");
        let rk = i64_field("rk");
        let a = dec_field("a", 15, 2);
        let b = dec_field("b", 15, 2);
        let c = dec_field("c", 15, 2);
        let d = dec_field("d", 15, 2);

        let left_schema = Schema::new(vec![lk.clone()]);
        let right_schema =
            Schema::new(vec![rk.clone(), a.clone(), b.clone(), c.clone(), d.clone()]);
        let mut join_fields = left_schema.fields.clone();
        join_fields.extend(right_schema.fields.clone());
        let join_schema = Schema::new(join_fields);

        let ab = Expr::BinaryExpr {
            left: Box::new(col_ref(&a)),
            op: BinaryOp::Mul,
            right: Box::new(col_ref(&b)),
            data_type: DataType::Decimal(31, 4),
        };
        let cd = Expr::BinaryExpr {
            left: Box::new(col_ref(&c)),
            op: BinaryOp::Mul,
            right: Box::new(col_ref(&d)),
            data_type: DataType::Decimal(31, 4),
        };
        let amount = Expr::BinaryExpr {
            left: Box::new(ab),
            op: BinaryOp::Sub,
            right: Box::new(cd),
            data_type: DataType::Decimal(32, 4),
        };
        let out_schema = Schema::new(vec![
            lk.clone(),
            Field::new("amount", DataType::Decimal(32, 4), false).with_id(next_column_id()),
        ]);

        // 1. Inner join with 4 Decimal128 cols (64B) collapsed to 1 Decimal128 (16B) on right.
        let plan = LogicalPlan::Project {
            exprs: vec![
                col_ref(&lk),
                Expr::Alias {
                    expr: Box::new(amount.clone()),
                    name: "amount".to_string(),
                },
            ],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "l",
                    left_schema.clone(),
                ))),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "r",
                    right_schema.clone(),
                ))),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                on: vec![(col_ref(&lk), col_ref(&rk))],
                filter: None,
                schema: join_schema.clone(),
            }),
            schema: out_schema.clone(),
        };
        let (opt, changed) = NarrowJoinProject.optimize(plan).unwrap();
        assert!(changed);
        let LogicalPlan::Project { input, .. } = &opt else {
            panic!("expected outer Project");
        };
        let LogicalPlan::Join { right, .. } = input.as_ref() else {
            panic!("expected Inner Join");
        };
        // Right side narrowed from 5 cols (rk + a,b,c,d) to 2 cols (rk + __narrow_*).
        assert_eq!(right.schema().len(), 2);

        // 2. Fallible expression (division by column) must NOT be pushed.
        let div = Expr::BinaryExpr {
            left: Box::new(col_ref(&a)),
            op: BinaryOp::Div,
            right: Box::new(col_ref(&b)),
            data_type: DataType::Float64,
        };
        let fallible_plan = LogicalPlan::Project {
            exprs: vec![col_ref(&lk), div],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "l",
                    left_schema.clone(),
                ))),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "r",
                    right_schema.clone(),
                ))),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                on: vec![(col_ref(&lk), col_ref(&rk))],
                filter: None,
                schema: join_schema.clone(),
            }),
            schema: Schema::new(vec![
                lk.clone(),
                Field::new("q", DataType::Float64, true).with_id(next_column_id()),
            ]),
        };
        let (_, changed) = NarrowJoinProject.optimize(fallible_plan).unwrap();
        assert!(!changed);

        // 3. Outer join must NOT push.
        let outer_plan = LogicalPlan::Project {
            exprs: vec![col_ref(&lk), amount.clone()],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "l",
                    left_schema.clone(),
                ))),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "r",
                    right_schema.clone(),
                ))),
                kind: goose_ir::JoinKind::Regular(JoinType::Left),
                on: vec![(col_ref(&lk), col_ref(&rk))],
                filter: None,
                schema: join_schema.clone(),
            }),
            schema: out_schema.clone(),
        };
        let (_, changed) = NarrowJoinProject.optimize(outer_plan).unwrap();
        assert!(!changed);

        // 4. Joined left subtree narrows against unfiltered right scan, but NOT when right is
        //    filtered.
        let inner_join = LogicalPlan::Join {
            left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "r1",
                Schema::new(vec![rk.clone(), a.clone(), b.clone()]),
            ))),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "r2",
                Schema::new(vec![c.clone(), d.clone()]),
            ))),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            on: vec![],
            filter: None,
            schema: right_schema.clone(),
        };
        let mut flipped_join_fields = right_schema.fields.clone();
        flipped_join_fields.extend(left_schema.fields.clone());
        let flipped_join_schema = Schema::new(flipped_join_fields);
        let mut filtered_right = TableScanSpec::new("l", left_schema.clone());
        filtered_right.filters.push(Expr::BinaryExpr {
            left: Box::new(col_ref(&lk)),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(10))),
            data_type: DataType::Boolean,
        });
        let filtered_plan = LogicalPlan::Project {
            exprs: vec![col_ref(&lk), amount.clone()],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(inner_join.clone()),
                right: Box::new(LogicalPlan::TableScan(filtered_right)),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                on: vec![(col_ref(&rk), col_ref(&lk))],
                filter: None,
                schema: flipped_join_schema.clone(),
            }),
            schema: out_schema.clone(),
        };
        assert!(!NarrowJoinProject.optimize(filtered_plan).unwrap().1);

        let unfiltered_plan = LogicalPlan::Project {
            exprs: vec![col_ref(&lk), amount],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(inner_join),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("l", left_schema))),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                on: vec![(col_ref(&rk), col_ref(&lk))],
                filter: None,
                schema: flipped_join_schema,
            }),
            schema: out_schema,
        };
        let (opt_left, changed) = NarrowJoinProject.optimize(unfiltered_plan).unwrap();
        assert!(changed);
        let LogicalPlan::Project { input, .. } = &opt_left else {
            panic!("expected outer Project");
        };
        let LogicalPlan::Join { left, .. } = input.as_ref() else {
            panic!("expected Inner Join");
        };
        assert_eq!(left.schema().len(), 2);
    }

    #[test]
    fn pushes_infallible_disjuncts_through_inner_joins_and_guards_fallible_outer_and_renames() {
        use goose_ir::ScalarFunc;

        let f_cs_k = Field::new("cs_k", DataType::Int32, true).with_id(next_column_id());
        let f_cs_p = Field::new("cs_price", DataType::Int64, true).with_id(next_column_id());
        let f_c_k = Field::new("c_k", DataType::Int32, true).with_id(next_column_id());
        let f_c_a = Field::new("c_addr", DataType::Int32, true).with_id(next_column_id());
        let f_ca_k = Field::new("ca_k", DataType::Int32, true).with_id(next_column_id());
        let f_ca_zip = Field::new("ca_zip", DataType::Utf8, true).with_id(next_column_id());
        let f_ca_state = Field::new("ca_state", DataType::Utf8, true).with_id(next_column_id());

        let cs = LogicalPlan::TableScan(TableScanSpec::new(
            "cs",
            Schema::new(vec![f_cs_k.clone(), f_cs_p.clone()]),
        ));
        let c = LogicalPlan::TableScan(TableScanSpec::new(
            "c",
            Schema::new(vec![f_c_k.clone(), f_c_a.clone()]),
        ));
        let ca = LogicalPlan::TableScan(TableScanSpec::new(
            "ca",
            Schema::new(vec![f_ca_k.clone(), f_ca_zip.clone(), f_ca_state.clone()]),
        ));
        let c_ca = LogicalPlan::Join {
            left: Box::new(c),
            right: Box::new(ca),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            on: vec![(col_ref(&f_c_a), col_ref(&f_ca_k))],
            filter: None,
            schema: Schema::new(vec![
                f_c_k.clone(),
                f_c_a.clone(),
                f_ca_k.clone(),
                f_ca_zip.clone(),
                f_ca_state.clone(),
            ]),
        };
        let join_schema = Schema::new(vec![
            f_cs_k.clone(),
            f_cs_p.clone(),
            f_c_k.clone(),
            f_c_a.clone(),
            f_ca_k.clone(),
            f_ca_zip.clone(),
            f_ca_state.clone(),
        ]);
        let outer_join = LogicalPlan::Join {
            left: Box::new(cs),
            right: Box::new(c_ca),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            on: vec![(col_ref(&f_cs_k), col_ref(&f_c_k))],
            filter: None,
            schema: join_schema.clone(),
        };

        let substr_in = Expr::InList {
            expr: Box::new(Expr::ScalarFunction {
                func: ScalarFunc::Substring,
                args: vec![
                    col_ref(&f_ca_zip),
                    Expr::Literal(ScalarValue::Int64(1)),
                    Expr::Literal(ScalarValue::Int64(5)),
                ],
                data_type: DataType::Utf8,
            }),
            list: vec![
                Expr::Literal(ScalarValue::Utf8("85669".into())),
                Expr::Literal(ScalarValue::Utf8("86197".into())),
            ],
            negated: false,
        };
        let state_in = Expr::InList {
            expr: Box::new(col_ref(&f_ca_state)),
            list: vec![
                Expr::Literal(ScalarValue::Utf8("CA".into())),
                Expr::Literal(ScalarValue::Utf8("WA".into())),
            ],
            negated: false,
        };
        let price_gt = Expr::BinaryExpr {
            left: Box::new(col_ref(&f_cs_p)),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(500))),
            data_type: DataType::Boolean,
        };
        let pred = substr_in.clone().or(state_in.clone()).or(price_gt.clone());

        // 1) Infallible right-side disjuncts push to right, preserve schema, and are idempotent.
        let plan = LogicalPlan::Filter {
            input: Box::new(outer_join.clone()),
            predicate: pred.clone(),
        };
        let (opt1, changed1) = NarrowJoinProject.optimize(plan).unwrap();
        assert!(changed1);
        assert_eq!(opt1.schema(), join_schema);
        let (opt2, changed2) = NarrowJoinProject.optimize(opt1.clone()).unwrap();
        assert!(
            !changed2,
            "rule must be idempotent: {}",
            opt2.display_tree()
        );

        // 2) Full post-layout cascade prunes `ca_state` from both joins and evaluates the flag on
        //    `ca`.
        let top_proj = LogicalPlan::Project {
            exprs: vec![col_ref(&f_ca_zip), col_ref(&f_cs_p)],
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(outer_join.clone()),
                predicate: pred.clone(),
            }),
            schema: Schema::new(vec![f_ca_zip.clone(), f_cs_p.clone()]),
        };
        let full_opt = crate::Optimizer::new().optimize(top_proj).unwrap();
        let tree = full_opt.display_tree();
        assert!(
            tree.contains("__narrow_or_"),
            "expected disjunction flag in plan:\n{tree}"
        );
        // `ca_state` must not survive above the `ca` scan projection.
        let LogicalPlan::Project { input: flt, .. } = &full_opt else {
            panic!("expected outer Project:\n{tree}");
        };
        let LogicalPlan::Filter {
            input: top_join, ..
        } = flt.as_ref()
        else {
            panic!("expected Filter:\n{tree}");
        };
        assert!(
            top_join
                .schema()
                .fields
                .iter()
                .all(|f| f.name != "ca_state"),
            "ca_state should be pruned from outer join:\n{tree}"
        );

        // 3) Outer join must NOT be rewritten.
        let LogicalPlan::Join {
            ref left,
            ref right,
            ref on,
            ref schema,
            ..
        } = outer_join
        else {
            unreachable!()
        };
        let left_join_plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Join {
                left: left.clone(),
                right: right.clone(),
                kind: goose_ir::JoinKind::Regular(JoinType::Left),
                on: on.clone(),
                filter: None,
                schema: schema.clone(),
            }),
            predicate: pred.clone(),
        };
        assert!(!NarrowJoinProject.optimize(left_join_plan).unwrap().1);

        // 4) Fallible right-side arm (e.g. CAST(ca_zip AS INT)) must NOT be pushed.
        let fallible_arm = Expr::BinaryExpr {
            left: Box::new(Expr::Cast {
                expr: Box::new(col_ref(&f_ca_zip)),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int64(1))),
            data_type: DataType::Boolean,
        };
        let fallible_plan = LogicalPlan::Filter {
            input: Box::new(outer_join.clone()),
            predicate: fallible_arm.or(price_gt),
        };
        assert!(!NarrowJoinProject.optimize(fallible_plan).unwrap().1);

        // 5) Renamed pass-through Project between Filter and Join must NOT be unwrapped blindly.
        let renamed_field =
            Field::new("renamed_zip", DataType::Utf8, true).with_id(next_column_id());
        let renamed_plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Project {
                exprs: vec![
                    col_ref(&f_cs_p),
                    Expr::Alias {
                        expr: Box::new(col_ref(&f_ca_zip)),
                        name: "renamed_zip".into(),
                    },
                    col_ref(&f_ca_state),
                ],
                input: Box::new(outer_join),
                schema: Schema::new(vec![f_cs_p, renamed_field, f_ca_state]),
            }),
            predicate: pred,
        };
        assert!(!NarrowJoinProject.optimize(renamed_plan).unwrap().1);
    }

    #[test]
    fn guards_duplicate_unbound_columns_and_selective_right_left_pushdown() {
        use goose_ir::BinaryOp;
        use goose_ir::ScalarFunc;
        use goose_ir::ScalarValue;

        let scan_fields = |name: &str, fields: Vec<Field>| {
            LogicalPlan::TableScan(goose_ir::TableScanSpec {
                table_name: name.into(),
                schema: Schema::new(fields),
                projection: None,
                filters: Vec::new(),
                limit: None,
                key_sets: Vec::new(),
            })
        };

        // 1) Duplicate unbound (qualifier, name) columns in the filter schema or pushed side must
        //    NOT be rewritten, since rebuilding via `col_ref` would alias the second slot to the
        //    first.
        let dup_k1 = Field::new("k", DataType::Int64, false);
        let dup_k2 = Field::new("k", DataType::Int64, false);
        let dup_a = Field::new("a", DataType::Utf8, true);
        let dup_b = Field::new("b", DataType::Int64, true);
        let dup_left = scan_fields("l", vec![dup_k1.clone(), dup_b.clone()]);
        let dup_right = scan_fields("r", vec![dup_k2.clone(), dup_a.clone()]);
        let dup_join = LogicalPlan::Join {
            left: Box::new(dup_left),
            right: Box::new(dup_right),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            on: vec![(col_ref(&dup_k1), col_ref(&dup_k2))],
            filter: None,
            schema: Schema::new(vec![dup_k1, dup_b.clone(), dup_k2, dup_a.clone()]),
        };
        let dup_pred = Expr::InList {
            expr: Box::new(col_ref(&dup_a)),
            list: vec![Expr::Literal(ScalarValue::Utf8("CA".into()))],
            negated: false,
        }
        .or(Expr::BinaryExpr {
            left: Box::new(col_ref(&dup_b)),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(10))),
            data_type: DataType::Boolean,
        });
        let dup_plan = LogicalPlan::Filter {
            input: Box::new(dup_join),
            predicate: dup_pred,
        };
        assert!(!NarrowJoinProject.optimize(dup_plan).unwrap().1);

        // 2) Expensive disjunct on `left` must NOT be pushed when `right` is a filtered scan
        //    (selective partner), whereas the same disjunct DOES push onto `left` when `right` is
        //    an unfiltered scan.
        let f_lk = Field::new("lk", DataType::Int64, false).with_id(next_column_id());
        let f_lzip = Field::new("lzip", DataType::Utf8, true).with_id(next_column_id());
        let f_rk = Field::new("rk", DataType::Int64, false).with_id(next_column_id());
        let f_rval = Field::new("rval", DataType::Int64, true).with_id(next_column_id());

        let left_scan = scan_fields("fact", vec![f_lk.clone(), f_lzip.clone()]);
        let right_unfiltered = scan_fields("dim", vec![f_rk.clone(), f_rval.clone()]);
        let right_filtered = LogicalPlan::TableScan(goose_ir::TableScanSpec {
            table_name: "dim".into(),
            schema: Schema::new(vec![f_rk.clone(), f_rval.clone()]),
            projection: None,
            filters: vec![Expr::BinaryExpr {
                left: Box::new(col_ref(&f_rval)),
                op: BinaryOp::Eq,
                right: Box::new(Expr::Literal(ScalarValue::Int64(42))),
                data_type: DataType::Boolean,
            }],
            limit: None,
            key_sets: Vec::new(),
        });
        let left_expensive = Expr::InList {
            expr: Box::new(Expr::ScalarFunction {
                func: ScalarFunc::Substring,
                args: vec![
                    col_ref(&f_lzip),
                    Expr::Literal(ScalarValue::Int64(1)),
                    Expr::Literal(ScalarValue::Int64(5)),
                ],
                data_type: DataType::Utf8,
            }),
            list: vec![Expr::Literal(ScalarValue::Utf8("85669".into()))],
            negated: false,
        };
        let right_simple = Expr::BinaryExpr {
            left: Box::new(col_ref(&f_rval)),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(100))),
            data_type: DataType::Boolean,
        };
        let cross_pred = left_expensive.or(right_simple);
        let make_plan = |right_plan: LogicalPlan| LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Join {
                left: Box::new(left_scan.clone()),
                right: Box::new(right_plan),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                on: vec![(col_ref(&f_lk), col_ref(&f_rk))],
                filter: None,
                schema: Schema::new(vec![
                    f_lk.clone(),
                    f_lzip.clone(),
                    f_rk.clone(),
                    f_rval.clone(),
                ]),
            }),
            predicate: cross_pred.clone(),
        };

        assert!(
            !NarrowJoinProject
                .optimize(make_plan(right_filtered))
                .unwrap()
                .1,
            "must not push expensive left disjunct when right side is filtered"
        );
        assert!(
            NarrowJoinProject
                .optimize(make_plan(right_unfiltered))
                .unwrap()
                .1,
            "should still push expensive left disjunct when right side is an unfiltered scan"
        );
    }
}
