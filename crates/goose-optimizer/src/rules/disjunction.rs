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

use goose_ir::BinaryOp;
use goose_ir::ColumnKey;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::combine_conjunction;
use goose_ir::split_conjunction;
use goose_ir::stats::disjunction_arms;
pub(crate) use goose_ir::stats::scan_bounds;

use super::bindings::total;

pub(super) fn side_predicate(
    expr: &Expr,
    side: &HashSet<ColumnKey>,
    other: &HashSet<ColumnKey>,
    schema: Option<&Schema>,
) -> Option<Expr> {
    let branches = disjunction_arms(expr);
    let mut projected = Vec::new();
    for arm in branches {
        let conjuncts = split_conjunction(arm.clone())
            .into_iter()
            .filter(|c| {
                let mut refs = HashSet::new();
                c.referenced_column_keys(&mut refs);
                goose_function::expr_is_infallible(c, schema)
                    && !refs.is_empty()
                    && refs.is_subset(side)
                    && refs.is_disjoint(other)
            })
            .collect();
        let projection = combine_conjunction(conjuncts)?;
        if !projected.contains(&projection) {
            projected.push(projection);
        }
    }
    projected.into_iter().reduce(Expr::or)
}

fn equality_terms<'a>(arm: &'a Expr, schema: &Schema) -> Option<(&'a Expr, &'a [Expr])> {
    let (key, values) = match arm {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => match (left.as_ref(), right.as_ref()) {
            (key @ Expr::Column { .. }, value @ Expr::Literal(_))
            | (value @ Expr::Literal(_), key @ Expr::Column { .. }) => {
                (key, std::slice::from_ref(value))
            }
            _ => return None,
        },
        Expr::InList {
            expr,
            list,
            negated: false,
        } if !list.is_empty() && matches!(expr.as_ref(), Expr::Column { .. }) => {
            (expr.as_ref(), list.as_slice())
        }
        _ => return None,
    };
    let target = key.data_type(schema).ok()?;
    let compatible = values.iter().all(|item| {
        let Expr::Literal(v) = item else { return false };
        let ty = v.data_type();
        v.is_null()
            || ty == target
            || (ty.is_integer() && target.is_integer())
            || (matches!(ty, DataType::Decimal(..)) && matches!(target, DataType::Decimal(..)))
    });
    compatible.then_some((key, values))
}

pub(super) fn fold_equalities(left: &Expr, right: &Expr, schema: &Schema) -> Option<Expr> {
    let mut arms = disjunction_arms(left);
    arms.extend(disjunction_arms(right));
    let mut first = HashMap::new();
    let mut lists = HashMap::new();
    let mut output = Vec::with_capacity(arms.len());
    for arm in arms {
        if let Some((key, values)) = equality_terms(arm, schema) {
            let (i, initial) = *first.entry(key).or_insert((output.len(), values));
            if i < output.len() {
                let (_, list) = lists.entry(i).or_insert_with(|| (key, initial.to_vec()));
                for value in values {
                    if !list.contains(value) {
                        list.push(value.clone());
                    }
                }
                continue;
            }
        } else if !total(arm, schema) {
            // A later TRUE cannot move ahead of an expression that might fail.
            first.clear();
        }
        output.push(arm);
    }
    if lists.is_empty() {
        return None;
    }
    output
        .into_iter()
        .enumerate()
        .map(|(i, arm)| match lists.remove(&i) {
            Some((key, list)) => Expr::InList {
                expr: Box::new(key.clone()),
                list,
                negated: false,
            },
            None => arm.clone(),
        })
        .reduce(Expr::or)
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::LogicalPlan;
    use goose_ir::ScalarValue;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::lit;

    use super::*;
    use crate::OptimizerRule;
    use crate::PredicatePushdown;

    #[test]
    fn projected_or_is_idempotent_and_respects_outer_joins() {
        let a = col("a");
        let b = col("b");
        let pred = a
            .clone()
            .eq(lit(2i64))
            .and(b.clone().eq(lit(3i64)))
            .or(a.eq(lit(5i64)).and(b.eq(lit(7i64))));
        let scan = |key: &str| {
            LogicalPlan::TableScan(TableScanSpec::new(
                key,
                Schema::new(vec![Field::new(key, DataType::Int32, true)]),
            ))
        };
        for (jt, expected) in [
            (JoinType::Inner, [true, true]),
            (JoinType::Cross, [true, true]),
            (JoinType::Left, [true, false]),
            (JoinType::Right, [false, true]),
            (JoinType::Full, [false, false]),
        ] {
            let l = scan("a");
            let r = scan("b");
            let schema = l.schema().merge(&r.schema());
            let join = LogicalPlan::Join {
                left: Box::new(l),
                right: Box::new(r),
                join_type: jt,
                on: vec![],
                filter: None,
                schema,
            };
            let (plan, _) = PredicatePushdown
                .optimize(LogicalPlan::Filter {
                    input: Box::new(join),
                    predicate: pred.clone(),
                })
                .unwrap();
            let (again, changed) = PredicatePushdown.optimize(plan.clone()).unwrap();
            assert!(!changed && again == plan, "{jt:?} {}", plan.display_tree());
            let LogicalPlan::Filter { input, predicate } = &plan else {
                panic!()
            };
            assert_eq!(*predicate, pred);
            let LogicalPlan::Join { left, right, .. } = input.as_ref() else {
                panic!()
            };
            for (child, want) in [left.as_ref(), right.as_ref()].into_iter().zip(expected) {
                if !want {
                    assert!(matches!(child, LogicalPlan::TableScan(s) if s.filters.is_empty()));
                    continue;
                }
                let LogicalPlan::Filter {
                    input,
                    predicate: Expr::InList { .. },
                } = child
                else {
                    panic!()
                };
                let LogicalPlan::TableScan(spec) = input.as_ref() else {
                    panic!()
                };
                assert_eq!(spec.filters.len(), 3);
                assert!(
                    matches!(spec.filters[1], Expr::BinaryExpr{op:BinaryOp::GtEq,ref right,..} if matches!(**right,Expr::Literal(ScalarValue::Int32(_))))
                );
            }
        }
    }

    #[test]
    fn bounding_boxes_require_every_arm_and_lossless_coercions() {
        let schema = Schema::new(vec![
            Field::new("v", DataType::Decimal(7, 2), true),
            Field::new("i", DataType::Int32, true),
        ]);
        let dec = |v, p, s| Expr::Literal(ScalarValue::Decimal128(v, p, s));
        let in_list = |values| Expr::InList {
            expr: Box::new(col("v")),
            list: values,
            negated: false,
        };
        let pred = in_list(vec![
            dec(10000, 5, 2),
            lit(150i64),
            Expr::Literal(ScalarValue::Null(DataType::Null)),
        ]);
        let bounds = scan_bounds(&pred, &schema);
        assert_eq!(
            bounds,
            vec![
                col("v").gte(dec(10000, 7, 2)),
                col("v").lte(dec(15000, 7, 2))
            ]
        );
        assert!(scan_bounds(&in_list(vec![dec(10001, 6, 3), lit(8i64)]), &schema).is_empty());
        assert!(
            scan_bounds(&col("i").lt(lit(4i64)).or(col("v").gt(lit(3i64))), &schema).is_empty()
        );
        assert!(
            scan_bounds(
                &col("i").lt(lit(i64::MAX)).or(col("i").lt(lit(3i64))),
                &schema
            )
            .is_empty()
        );
        assert_eq!(
            scan_bounds(&col("i").lt(lit(4i64)).or(lit(7i64).gt(col("i"))), &schema),
            vec![col("i").lte(lit(7i32))]
        );
    }

    #[test]
    fn fold_separated_equalities_once_without_crossing_errors() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]);
        let first = col("a").eq(lit(1i64));
        let last = lit(2i64).eq(col("a"));
        let other = col("b").eq(lit(3i64));
        let result = fold_equalities(&first.clone().or(other.clone()), &last, &schema).unwrap();
        let list = Expr::InList {
            expr: Box::new(col("a")),
            list: vec![lit(1i64), lit(2i64)],
            negated: false,
        };
        assert_eq!(result, list.clone().or(other.clone()));
        assert!(fold_equalities(&list, &other, &schema).is_none());
        let fallible = goose_ir::cast(col("b"), DataType::Int8).eq(lit(1i64));
        assert!(fold_equalities(&first.clone().or(fallible.clone()), &last, &schema).is_none());
        assert_eq!(
            fold_equalities(
                &fallible.clone(),
                &first.or(other.clone()).or(last),
                &schema
            )
            .unwrap(),
            fallible.or(list).or(other)
        );
    }
}
