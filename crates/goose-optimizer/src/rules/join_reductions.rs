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

//! Rewrites that rely on which rows can satisfy an equality join.
use std::collections::HashSet;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::map_plan_children;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::direct_slot;
use goose_ir::split_conjunction;
use goose_ir::transform_plan_down_infallible;

use super::bindings::column_id;
use super::bindings::unalias;
use crate::OptimizerRule;

pub struct JoinReductions;
impl OptimizerRule for JoinReductions {
    fn name(&self) -> &'static str {
        "JoinReductions"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        self.optimize_with_stats(plan, None)
    }

    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let mut memo = PlanMemo::new();
        self.optimize_with_memo(plan, stats, &mut memo)
    }

    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let track_ctes = contains_cross_join_aggregate(&plan);
        let res = reduce_in_scope(plan, stats, memo, ScopeId::EMPTY, track_ctes)?;
        // Visit newly strengthened inner joins before their children so their
        // keys can reject the next null extension in the same traversal.
        let outer = transform_plan_down_infallible(res.data, &mut super::outer::rewrite);
        Ok((outer.data, outer.transformed || res.transformed))
    }
}

#[stacksafe::stacksafe]
fn contains_cross_join_aggregate(plan: &LogicalPlan) -> bool {
    if is_cross_join_aggregate(plan) {
        return true;
    }
    let mut found = false;
    let Ok(()) = plan.try_for_each_child(|child| {
        if !found && contains_cross_join_aggregate(child) {
            found = true;
        }
        Ok::<_, std::convert::Infallible>(())
    });
    found
}

#[stacksafe::stacksafe]
fn reduce_in_scope(
    mut plan: LogicalPlan,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
    memo: &mut PlanMemo,
    scope: ScopeId,
    track_ctes: bool,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    if track_ctes && let LogicalPlan::WithCtes { ctes, body } = &mut plan {
        let mut changed = false;
        let mut cur_scope = scope;
        for cte in ctes.iter_mut() {
            let def_scope = memo.mask_scope(cur_scope, cte.id);
            let out = reduce_in_scope(cte.plan.take(), stats, memo, def_scope, track_ctes)?;
            changed |= out.transformed;
            cte.plan = out.data;
            let def_id = memo.intern(&cte.plan);
            let _ = memo.properties_for_id(&cte.plan, def_id, def_scope);
            cur_scope = memo.extend_scope(cur_scope, cte.id, def_id, def_scope);
        }
        let body_out = reduce_in_scope(body.take(), stats, memo, cur_scope, track_ctes)?;
        **body = body_out.data;
        return Ok(Transformed {
            data: plan,
            transformed: changed || body_out.transformed,
        });
    }
    let children = map_plan_children(plan, |child| {
        reduce_in_scope(child, stats, memo, scope, track_ctes)
    })?;
    let p = children.data;
    if let LogicalPlan::Filter { input, predicate } = &p
        && let Some(q) = reduce(input, predicate)
    {
        return Ok(Transformed::yes(q));
    }
    if is_cross_join_aggregate(&p)
        && let Some(q) = pull_scalar_cross_above_aggregate(&p, memo, scope)
    {
        return Ok(Transformed::yes(q));
    }
    if let Some(q) = super::membership::place(&p, stats) {
        return Ok(Transformed::yes(q));
    }
    if let Some(q) = super::outer_aggregate::place(&p, stats) {
        return Ok(Transformed::yes(q));
    }
    Ok(Transformed {
        data: p,
        transformed: children.transformed,
    })
}

fn is_cross_join_aggregate(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            default_groups,
            ..
        } if !group_exprs.is_empty()
            && grouping_sets.is_empty()
            && default_groups.is_empty()
            && matches!(
                input.as_ref(),
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::Cross),
                    condition: None,
                    ..
                }
            )
    )
}

/// Pull a cross join with an at-most-one-row scalar relation above a grouped `Aggregate`.
///
/// For non-empty `group_exprs` (without `default_groups`), multiplying `main` by 1 row of
/// `scalar` leaves every aggregate over `main` unchanged and makes `MIN(s_expr)` / `MAX(s_expr)`
/// over `scalar` equal to `s_expr`. When `scalar` emits 0 rows, both plans emit 0 rows.
/// Pulling the cross join above `Aggregate` avoids multiplying raw input rows and exposes
/// dimension joins directly to eager partial aggregation.
fn pull_scalar_cross_above_aggregate(
    plan: &LogicalPlan,
    memo: &mut PlanMemo,
    scope: ScopeId,
) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate {
        default_groups,
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        schema,
    } = plan
    else {
        return None;
    };
    if group_exprs.is_empty() || !grouping_sets.is_empty() || !default_groups.is_empty() {
        return None;
    }
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    let left_props = memo.properties(left, scope);
    let right_props = memo.properties(right, scope);
    let left_one = left_props.max_rows.is_some_and(|n| n <= 1);
    let right_one = right_props.max_rows.is_some_and(|n| n <= 1);
    if left_one == right_one {
        return None;
    }
    let (main, scalar) = if right_one {
        (left, right)
    } else {
        (right, left)
    };
    let ms = main.schema();
    let ss = scalar.schema();
    let main_keys: HashSet<ColumnId> = ms
        .fields
        .iter()
        .map(|f| f.column_id())
        .filter(|id| id.is_bound())
        .collect();
    let scalar_keys: HashSet<ColumnId> = ss
        .fields
        .iter()
        .map(|f| f.column_id())
        .filter(|id| id.is_bound())
        .collect();
    if main_keys.len() != ms.len()
        || scalar_keys.len() != ss.len()
        || !main_keys.is_disjoint(&scalar_keys)
    {
        return None;
    }
    let combined = ms.merge(&ss);

    for g in group_exprs {
        let mut refs = HashSet::new();
        g.referenced_ids_in(&combined, &mut refs);
        if refs.iter().any(|k| scalar_keys.contains(k)) {
            return None;
        }
    }

    enum AggPlacement {
        Main,
        LiftedScalar(Expr),
    }

    let mut main_aggrs = Vec::with_capacity(aggr_exprs.len());
    let mut main_aggr_fields = Vec::with_capacity(aggr_exprs.len());
    let mut placements = Vec::with_capacity(aggr_exprs.len());

    for (idx, a) in aggr_exprs.iter().enumerate() {
        let out_field = schema.field(group_exprs.len() + idx);
        let mut refs = HashSet::new();
        a.referenced_ids_in(&combined, &mut refs);
        let touches_main = refs.iter().any(|k| main_keys.contains(k));
        let touches_scalar = refs.iter().any(|k| scalar_keys.contains(k));
        if !touches_scalar {
            main_aggrs.push(a.clone());
            main_aggr_fields.push(out_field.clone());
            placements.push(AggPlacement::Main);
        } else if !touches_main {
            let Expr::Aggregate {
                func: AggFunc::Min | AggFunc::Max,
                filter: None,
                args,
                ..
            } = unalias(a)
            else {
                return None;
            };
            if args.len() != 1 || args[0].contains_aggregate() {
                return None;
            }
            if args[0].data_type(&ss).ok().as_ref() != Some(&out_field.data_type) {
                return None;
            }
            placements.push(AggPlacement::LiftedScalar(args[0].clone()));
        } else {
            return None;
        }
    }

    let main_infallible = if right_one {
        left_props.infallible
    } else {
        right_props.infallible
    };
    if (if right_one {
        right_props.min_rows
    } else {
        left_props.min_rows
    }) == 0
        && !(group_exprs.iter().all(Expr::is_infallible)
            && main_aggrs.iter().all(Expr::is_infallible)
            && main_infallible)
    {
        return None;
    }

    let mut inner_fields = Vec::with_capacity(group_exprs.len() + main_aggr_fields.len());
    inner_fields.extend_from_slice(&schema.fields[..group_exprs.len()]);
    inner_fields.extend(main_aggr_fields);
    let inner_schema = Schema::new(inner_fields);

    let inner_agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: main.clone(),
        group_exprs: group_exprs.clone(),
        grouping_sets: vec![],
        aggr_exprs: main_aggrs,
        schema: inner_schema.clone(),
    };
    let cross_schema = inner_schema.merge(&ss);
    let cross = LogicalPlan::Join {
        left: Box::new(inner_agg),
        right: scalar.clone(),
        kind: goose_ir::JoinKind::Regular(JoinType::Cross),
        condition: None,
        schema: cross_schema,
    };

    let mut proj_exprs = Vec::with_capacity(schema.len());
    for g_field in &schema.fields[..group_exprs.len()] {
        proj_exprs.push(col_ref(g_field));
    }
    for (idx, placement) in placements.into_iter().enumerate() {
        let orig_field = schema.field(group_exprs.len() + idx);
        match placement {
            AggPlacement::Main => proj_exprs.push(col_ref(orig_field)),
            AggPlacement::LiftedScalar(expr) => {
                proj_exprs.push(if expr.output_name() == orig_field.name {
                    expr
                } else {
                    expr.alias(&orig_field.name)
                });
            }
        }
    }

    Some(LogicalPlan::Project {
        input: Box::new(cross),
        exprs: proj_exprs,
        schema: schema.clone(),
    })
}
pub(crate) fn reduce(input: &LogicalPlan, predicate: &Expr) -> Option<LogicalPlan> {
    let (join, slots) = super::outer::projected_join(input)?;
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        schema,
    } = join
    else {
        return None;
    };
    let ls = left.schema();
    let rs = right.schema();
    let (on, None) = super::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs)
    else {
        return None;
    };
    if ls
        .fields
        .iter()
        .chain(&rs.fields)
        .map(|f| f.column_id())
        .collect::<HashSet<_>>()
        .len()
        != ls.len() + rs.len()
    {
        return None;
    }
    let mut predicates = split_conjunction(predicate.clone());
    let replacement = match join_type {
        JoinType::Left if !on.is_empty() && schema.len() == ls.len() + rs.len() => {
            let output = input.schema();
            // Use the right input before this join pads it. JoinType::output_columns
            // has already marked fields extended by nested outer joins nullable.
            let index = predicates.iter().position(|p| {
                let Expr::IsNull(e) = p else { return false };
                direct_slot(e, &output)
                    .and_then(|i| slots[i].checked_sub(ls.len()))
                    .is_some_and(|i| {
                        !rs.field(i).nullable
                            || on.iter().any(|(_, key)| direct_slot(key, &rs) == Some(i))
                    })
            })?;
            if !predicates[..index]
                .iter()
                .all(|p| super::bindings::total(p, &output))
            {
                return None;
            }
            predicates.remove(index);
            let anti = LogicalPlan::Join {
                left: left.clone(),
                right: right.clone(),
                kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
                condition: condition.clone(),
                schema: ls.clone(),
            };
            let exprs = slots
                .iter()
                .zip(&output.fields)
                .map(|(&i, f)| {
                    if i < ls.len() {
                        col_ref(ls.field(i))
                    } else {
                        lit(ScalarValue::Null(f.data_type.clone())).alias(&f.name)
                    }
                })
                .collect();
            LogicalPlan::Project {
                input: Box::new(anti),
                exprs,
                schema: output,
            }
        }
        JoinType::Single
            if matches!(input, LogicalPlan::Join { .. }) && on.is_empty() && rs.len() == 1 =>
        {
            let field = schema.fields.last()?;
            let field_id = field.column_id();
            if !field_id.is_bound() {
                return None;
            }
            let (i, key) = predicates.iter().enumerate().find_map(|(i, p)| {
                let Expr::BinaryExpr {
                    left,
                    op: BinaryOp::Eq,
                    right,
                    ..
                } = p
                else {
                    return None;
                };
                for (a, b) in [(left, right), (right, left)] {
                    if column_id(b) == Some(field_id)
                        && column_id(a).is_some_and(|k| ls.index_of_id(k).is_some())
                        && a.data_type(&ls).ok()? == field.data_type
                    {
                        return Some((i, (**a).clone()));
                    }
                }
                None
            })?;
            predicates.remove(i);
            // Evaluate the scalar exactly once, retaining Single's too-many-rows check.
            let scalar = LogicalPlan::Join {
                left: Box::new(LogicalPlan::one_row()),
                right: right.clone(),
                kind: goose_ir::JoinKind::Regular(JoinType::Single),
                condition: None,
                schema: Schema::new(vec![field.clone()]),
            };
            LogicalPlan::Join {
                left: left.clone(),
                right: Box::new(scalar),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(key.eq(col_ref(field))),
                schema: schema.clone(),
            }
        }
        _ => return None,
    };
    Some(match combine_conjunction(predicates) {
        Some(predicate) => LogicalPlan::Filter {
            input: Box::new(replacement),
            predicate,
        },
        None => replacement,
    })
}
