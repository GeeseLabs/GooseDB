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
use std::collections::HashMap;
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
use goose_ir::properties::direct_slot;
use goose_ir::split_conjunction;
use goose_ir::transform_plan_down_infallible;
use goose_ir::transform_plan_up;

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
        let mut cte_plans = HashMap::new();
        collect_cte_defs(&plan, &mut cte_plans);
        let res = transform_plan_up(plan, &mut |p| {
            if let LogicalPlan::Filter { input, predicate } = &p
                && let Some(q) = reduce(input, predicate)
            {
                return Ok(Transformed::yes(q));
            }
            if let Some(q) = pull_scalar_cross_above_aggregate(&p, &cte_plans) {
                return Ok(Transformed::yes(q));
            }
            if let Some(q) = super::membership::place(&p, stats) {
                return Ok(Transformed::yes(q));
            }
            if let Some(q) = super::outer_aggregate::place(&p, stats) {
                return Ok(Transformed::yes(q));
            }
            Ok(Transformed::no(p))
        })?;
        // Visit newly strengthened inner joins before their children so their
        // keys can reject the next null extension in the same traversal.
        let outer = transform_plan_down_infallible(res.data, &mut super::outer::rewrite);
        Ok((outer.data, outer.transformed || res.transformed))
    }
}

fn collect_cte_defs(plan: &LogicalPlan, out: &mut HashMap<u64, LogicalPlan>) {
    if let LogicalPlan::WithCtes { ctes, body } = plan {
        for cte in ctes {
            collect_cte_defs(&cte.plan, out);
            out.insert(cte.id, cte.plan.clone());
        }
        collect_cte_defs(body, out);
        return;
    }
    for child in plan.children() {
        collect_cte_defs(child, out);
    }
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
    ctes: &HashMap<u64, LogicalPlan>,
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
        on,
        filter: None,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    if !on.is_empty() {
        return None;
    }
    let left_props = goose_ir::properties::LogicalProperties::with_ctes(left, ctes);
    let left_one = left_props.max_rows.is_some_and(|n| n <= 1);
    let right_props = goose_ir::properties::LogicalProperties::with_ctes(right, ctes);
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

    if (if right_one {
        right_props.min_rows
    } else {
        left_props.min_rows
    }) == 0
        && !(group_exprs.iter().all(Expr::is_infallible)
            && main_aggrs.iter().all(Expr::is_infallible)
            && goose_ir::properties::evaluation_is_infallible(main, ctes))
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
        on: vec![],
        filter: None,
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
fn reduce(input: &LogicalPlan, predicate: &Expr) -> Option<LogicalPlan> {
    let (join, slots) = super::outer::projected_join(input)?;
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(join_type),
        on,
        filter: None,
        schema,
    } = join
    else {
        return None;
    };
    let ls = left.schema();
    let rs = right.schema();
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
                on: on.clone(),
                filter: None,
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
                on: vec![],
                filter: None,
                schema: Schema::new(vec![field.clone()]),
            };
            LogicalPlan::Join {
                left: left.clone(),
                right: Box::new(scalar),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                on: vec![(key, col_ref(field))],
                filter: None,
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

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::TableScanSpec;
    use goose_ir::col;

    use super::*;
    #[test]
    fn anti_requires_a_null_rejecting_key_and_restores_the_original_schema() {
        let scan = |fields: &[&str]| {
            LogicalPlan::TableScan(TableScanSpec::new(
                fields[0],
                Schema::new(
                    fields
                        .iter()
                        .map(|n| Field::new(*n, DataType::Int64, true))
                        .collect(),
                ),
            ))
        };
        let left = scan(&["lk"]);
        let right = scan(&["rk", "rv"]);
        let schema = left.schema().merge(&right.schema());
        let join = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            on: vec![(col("lk"), col("rk"))],
            filter: None,
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            schema,
        });
        let schema = join.schema();
        assert!(reduce(&join, &Expr::IsNull(Box::new(col_ref(schema.field(2))))).is_none());
        let anti = reduce(&join, &Expr::IsNull(Box::new(col_ref(schema.field(1))))).unwrap();
        assert_eq!(anti.schema(), schema);
        let LogicalPlan::Project { input, exprs, .. } = &anti else {
            panic!("expected null-extension projection")
        };
        assert!(matches!(
            input.as_ref(),
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
                ..
            }
        ));
        assert!(exprs[1..].iter().all(|v| matches!(
            unalias(v),
            Expr::Literal(ScalarValue::Null(DataType::Int64))
        )));
    }

    #[test]
    fn pulls_single_row_global_aggregate_cross_join_above_grouped_aggregate() {
        let fact = LogicalPlan::TableScan(TableScanSpec::new(
            "sales",
            Schema::new(vec![
                Field::new("cust_sk", DataType::Int32, false),
                Field::new("amt", DataType::Int64, false),
            ]),
        ));
        let scalar = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "limits",
                Schema::new(vec![Field::new("v", DataType::Int64, true)]),
            ))),
            group_exprs: vec![],
            grouping_sets: vec![],
            aggr_exprs: vec![goose_ir::max(col("v"))],
            default_groups: vec![],
            schema: Schema::new(vec![Field::new("cmax", DataType::Int64, true)]),
        };
        let cross = LogicalPlan::Join {
            schema: fact.schema().merge(&scalar.schema()),
            left: Box::new(fact),
            right: Box::new(scalar),
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            on: vec![],
            filter: None,
        };
        let agg = goose_ir::test_support::bind_test_plan(LogicalPlan::Aggregate {
            input: Box::new(cross),
            group_exprs: vec![col("cust_sk")],
            grouping_sets: vec![],
            aggr_exprs: vec![goose_ir::sum(col("amt")), goose_ir::max(col("cmax"))],
            default_groups: vec![],
            schema: Schema::new(vec![
                Field::new("cust_sk", DataType::Int32, false),
                Field::new("SUM(amt)", DataType::Int64, true),
                Field::new("MAX(cmax)", DataType::Int64, true),
            ]),
        });
        let (out, changed) = JoinReductions.optimize(agg).unwrap();
        assert!(changed);
        let LogicalPlan::Project { input, .. } = &out else {
            panic!("expected restoring Project above lifted CrossJoin");
        };
        let LogicalPlan::Join {
            left,
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            ..
        } = input.as_ref()
        else {
            panic!("expected lifted CrossJoin above Aggregate");
        };
        assert!(matches!(left.as_ref(), LogicalPlan::Aggregate { .. }));
    }

    #[test]
    fn anti_join_requires_a_non_null_match_even_inside_an_outer_join() {
        let scan = |name: &str| {
            LogicalPlan::TableScan(TableScanSpec::new(
                name,
                Schema::new(vec![Field::new(name, DataType::Int64, false)]),
            ))
        };
        let left_join = |left: LogicalPlan, right: LogicalPlan, key: &str, other: &str| {
            let schema = Schema::new(JoinType::Left.output_columns(
                left.schema().fields,
                right.schema().fields,
                |f| f.nullable = true,
            ));
            LogicalPlan::Join {
                schema,
                left: Box::new(left),
                right: Box::new(right),
                kind: goose_ir::JoinKind::Regular(JoinType::Left),
                on: vec![(col(key), col(other))],
                filter: None,
            }
        };
        let right = left_join(scan("r"), scan("payload"), "r", "payload");
        let mut join =
            goose_ir::test_support::bind_test_plan(left_join(scan("l"), right, "l", "r"));
        let r_col = col_ref(join.schema().field(1));
        let payload_col = col_ref(join.schema().field(2));
        let check = Expr::IsNull(Box::new(payload_col));
        assert!(reduce(&join, &check).is_none());
        assert!(reduce(&join, &Expr::IsNull(Box::new(r_col.clone()))).is_some());
        if let LogicalPlan::Join { on, .. } = &mut join {
            on.clear();
        }
        assert!(reduce(&join, &Expr::IsNull(Box::new(r_col))).is_none());
    }

    #[test]
    fn one_traversal_propagates_through_deep_chain() {
        let scan = |i| {
            let name = format!("k{i}");
            LogicalPlan::TableScan(TableScanSpec::new(
                &name,
                Schema::new(vec![Field::new(&name, DataType::Int64, true)]),
            ))
        };
        let mut node = scan(0);
        for i in 1..=16 {
            let next = scan(i);
            node = LogicalPlan::Join {
                schema: node.schema().merge(&next.schema()),
                left: Box::new(node),
                right: Box::new(next),
                kind: goose_ir::JoinKind::Regular(JoinType::Left),
                on: vec![(col(format!("k{}", i - 1)), col(format!("k{i}")))],
                filter: None,
            };
        }
        let (out, changed) = JoinReductions
            .optimize(LogicalPlan::Filter {
                input: Box::new(node),
                predicate: col("k16").gt(lit(0i64)),
            })
            .unwrap();
        assert!(changed);
        out.try_visit(&mut |p| {
            if let LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(join_type),
                ..
            } = p
            {
                assert_eq!(*join_type, JoinType::Inner);
            }
            Ok::<_, ()>(())
        })
        .unwrap();
    }
}
