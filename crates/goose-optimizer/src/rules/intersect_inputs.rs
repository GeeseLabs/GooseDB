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

//! Shrink highly repetitive inputs before materializing a null-safe `LeftSemi` intersection.
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
use goose_ir::Transformed;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::split_conjunction;
use goose_ir::stats::cardinality::distinct_tuple_bound;
use goose_ir::stats::cardinality::estimate_cardinality;

use crate::OptimizerRule;

pub(crate) struct IntersectInputs;

fn is_row_distinct_aggregate(plan: &LogicalPlan) -> bool {
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        default_groups,
        schema,
    } = plan
    else {
        return false;
    };
    if !aggr_exprs.is_empty()
        || !grouping_sets.is_empty()
        || !default_groups.is_empty()
        || group_exprs.is_empty()
    {
        return false;
    }
    let input_schema = input.schema_ref();
    if group_exprs.len() != input_schema.len() || schema.len() != input_schema.len() {
        return false;
    }
    group_exprs.iter().enumerate().all(|(i, expr)| {
        let inner = match expr {
            Expr::Alias { expr, .. } => expr.as_ref(),
            other => other,
        };
        matches!(
            inner,
            Expr::Column { id, name, qualifier, .. }
                if input_schema.resolve_column(*id, qualifier.as_deref(), name) == Some(i)
        )
    })
}

fn is_null_safe_intersect_join(plan: &LogicalPlan) -> bool {
    let LogicalPlan::Join {
        kind: JoinKind::Regular(JoinType::LeftSemi),
        on,
        filter: Some(filter),
        ..
    } = plan
    else {
        return false;
    };
    on.is_empty()
        && split_conjunction(filter.clone()).iter().all(|term| {
            matches!(
                term,
                Expr::BinaryExpr {
                    op: BinaryOp::IsNotDistinctFrom,
                    ..
                }
            )
        })
}

fn try_shrink_input(input: &mut LogicalPlan, stats: &dyn StatisticsProvider) -> bool {
    if matches!(
        input,
        LogicalPlan::Aggregate {
            default_groups,
            grouping_sets,
            ..
        } if default_groups.is_empty() && grouping_sets.is_empty()
    ) || matches!(input, LogicalPlan::Window { .. })
        || !input
            .schema_ref()
            .fields
            .iter()
            .all(|f| is_substitutable_eq_type(&f.data_type))
    {
        return false;
    }
    let Some(groups) = distinct_tuple_bound(input, stats) else {
        return false;
    };
    // A separate hash pass must at least halve the rows retained and
    // rehashed by the semi join. Unknown domains keep the old plan.
    if estimate_cardinality(input, Some(stats)).est_rows > 2.0 * groups as f64 {
        *input = LogicalPlan::distinct(input.take());
        true
    } else {
        false
    }
}

impl OptimizerRule for IntersectInputs {
    fn name(&self) -> &'static str {
        "IntersectInputs"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        Ok((plan, false))
    }

    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), IrError> {
        let Some(stats) = stats else {
            return Ok((plan, false));
        };
        let result = goose_ir::transform_plan_up(plan, &mut |mut node| {
            // Case 1: Outer Aggregate(distinct) wrapping a desugared INTERSECT LeftSemi join.
            // If `left` is highly repetitive, deduplicate `left` below the semi join and replace
            // the now-redundant outer Aggregate(distinct) with a passthrough Project.
            if is_row_distinct_aggregate(&node)
                && let LogicalPlan::Aggregate {
                    input,
                    group_exprs,
                    schema,
                    ..
                } = &mut node
                && is_null_safe_intersect_join(input)
            {
                let LogicalPlan::Join { left, right, .. } = input.as_mut() else {
                    unreachable!()
                };
                let right_changed = try_shrink_input(right, stats);
                let left_changed = try_shrink_input(left, stats);
                if left_changed {
                    let exprs = std::mem::take(group_exprs);
                    let out_schema = std::mem::replace(schema, goose_ir::Schema::empty());
                    return Ok(Transformed::yes(LogicalPlan::Project {
                        input: Box::new(input.take()),
                        exprs,
                        schema: out_schema,
                    }));
                }
                return Ok(Transformed {
                    data: node,
                    transformed: right_changed,
                });
            }

            // Case 2: Bare desugared INTERSECT LeftSemi join (e.g. outer INTERSECT in a 3-way
            // chain whose outer Aggregate(distinct) was already elided because `left` is unique).
            // The right build side is existential-only so shrinking repetitive `right` is always
            // exact.
            if is_null_safe_intersect_join(&node)
                && let LogicalPlan::Join { right, .. } = &mut node
            {
                let changed = try_shrink_input(right, stats);
                return Ok(Transformed {
                    data: node,
                    transformed: changed,
                });
            }

            Ok(Transformed::no(node))
        })?;
        Ok((result.data, result.transformed))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::col_ref;

    use super::*;
    use crate::test_utils::MockStats;
    use crate::test_utils::count_nodes;
    use crate::test_utils::inner_join;
    use crate::test_utils::project;
    use crate::test_utils::scan;

    fn intersect_plan(
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        distinct: bool,
    ) -> LogicalPlan {
        let ls = left.schema();
        let rs = right.schema();
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: JoinKind::Regular(join_type),
            on: vec![],
            filter: Some(binary(
                col_ref(ls.field(0)),
                BinaryOp::IsNotDistinctFrom,
                col_ref(rs.field(0)),
            )),
            schema: ls,
        };
        if distinct {
            LogicalPlan::distinct(join)
        } else {
            join
        }
    }

    #[test]
    fn unknown_tuple_domain_keeps_the_original_input() {
        // Catalog statistics exist for the fact but not the projected dimension.
        let stats = MockStats::rows([("sales", 40_000)]);
        let projected = project(
            inner_join(
                scan("sales", &["sku"]),
                scan("items", &["id", "tag"]),
                vec![(col("sku"), col("id"))],
            ),
            vec![col("tag")],
        );
        let plan = intersect_plan(projected.clone(), projected, JoinType::LeftSemi, true);
        let (optimized, changed) = IntersectInputs
            .optimize_with_stats(plan.clone(), Some(&stats))
            .unwrap();
        assert!(!changed);
        assert_eq!(optimized, plan);
    }

    #[test]
    fn only_shrinks_repetitive_inputs_of_distinct_intersections() {
        let stats = MockStats::rows([("sales", 40_000), ("items", 100)])
            .with_ndvs([("sales", "sku", 100), ("items", "id", 100)]);
        let sale_tags = project(
            inner_join(
                scan("sales", &["sku"]),
                scan("items", &["id", "tag"]),
                vec![(col("sku"), col("id"))],
            ),
            vec![col("tag")],
        );
        let domain = scan("items", &["tag"]);
        // Distinct INTERSECT (LeftSemi under Aggregate(distinct)): shrinks repetitive left & drops
        // outer distinct.
        let intersect_distinct =
            intersect_plan(sale_tags.clone(), domain.clone(), JoinType::LeftSemi, true);
        assert_eq!(
            IntersectInputs
                .optimize_with_stats(intersect_distinct.clone(), None)
                .unwrap()
                .0,
            intersect_distinct
        );
        let (opt, changed) = IntersectInputs
            .optimize_with_stats(intersect_distinct, Some(&stats))
            .unwrap();
        assert!(changed);
        assert_eq!(count_nodes(&opt, LogicalPlan::is_distinct_aggregate), 1);
        assert!(matches!(opt, LogicalPlan::Project { .. }));
        assert!(
            !IntersectInputs
                .optimize_with_stats(opt, Some(&stats))
                .unwrap()
                .1
        );

        // EXCEPT (LeftAnti): left is NOT shrunk by IntersectInputs.
        let except_distinct = intersect_plan(sale_tags, domain, JoinType::LeftAnti, true);
        let (opt_except, changed_except) = IntersectInputs
            .optimize_with_stats(except_distinct.clone(), Some(&stats))
            .unwrap();
        assert!(!changed_except);
        assert_eq!(opt_except, except_distinct);
    }
}
