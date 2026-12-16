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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::expr_proven_numeric_bound;

use super::super::bindings::slot;
use super::JoinColumns;
use super::JoinSide;
use super::unalias;
pub(in crate::rules) use crate::algebra::BoundsCache;
#[cfg(test)]
use crate::algebra::IntBound;
#[cfg(test)]
pub(in crate::rules) use crate::algebra::bounds_test_counters as test_counters;
#[cfg(test)]
use crate::algebra::column_bounds;
use crate::algebra::expr_bounds;
#[cfg(test)]
pub(in crate::rules) use crate::algebra::filter_bounds_test_counters as filter_test_counters;
#[cfg(test)]
pub(in crate::rules) use crate::algebra::reset_bounds_test_counters as reset_test_counters;

pub(super) fn safe_equality(
    predicate: &Expr,
    left: &LogicalPlan,
    right: &LogicalPlan,
    columns: &JoinColumns,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
    cache: &mut BoundsCache,
) -> bool {
    let Expr::BinaryExpr {
        left: a,
        op: BinaryOp::Eq,
        right: b,
        ..
    } = predicate
    else {
        return false;
    };
    if a.get_type() != b.get_type() || !a.get_type().is_integer() {
        return false;
    }
    [a, b].into_iter().all(|expr| {
        let input = match columns.side(expr) {
            JoinSide::Left => left,
            JoinSide::Right => right,
            _ => return false,
        };
        matches!(expr.as_ref(), Expr::Column { .. })
            || expr_bounds(expr, input, definitions, stats, cache).is_some()
    })
}

pub(in crate::rules) fn may_invert(predicate: &Expr, schema: &Schema, exprs: &[Expr]) -> bool {
    let output = match predicate {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() => {
            if matches!(**right, Expr::Literal(_)) {
                left
            } else {
                right
            }
        }
        Expr::Between { expr, .. } => expr,
        _ => return false,
    };
    let Some(i) = slot(output, schema) else {
        return false;
    };
    let dt = &schema.field(i).data_type;
    let Some(expr) = exprs.get(i).map(unalias) else {
        return false;
    };
    match expr {
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            ..
        } if dt.is_integer() => {
            matches!((&**left, &**right), (_, Expr::Literal(_)))
                || (*op == BinaryOp::Add && matches!((&**left, &**right), (Expr::Literal(_), _)))
        }
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::DateAdd,
            args,
            data_type: DataType::Date32,
        } if *dt == DataType::Date32 => matches!(
            args.as_slice(),
            [
                Expr::Literal(ScalarValue::Utf8(unit)),
                Expr::Literal(ScalarValue::Int64(_)),
                _,
            ] if unit == "day"
        ),
        _ => false,
    }
}

pub(in crate::rules) fn inverse(
    predicate: &Expr,
    schema: &Schema,
    exprs: &[Expr],
    input: &LogicalPlan,
    props: &LogicalProperties,
) -> Option<Expr> {
    let output = match predicate {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() => {
            if matches!(**right, Expr::Literal(_)) {
                left
            } else {
                right
            }
        }
        Expr::Between { expr, .. } => expr,
        _ => return None,
    };
    let i = slot(output, schema)?;
    let dt = &schema.field(i).data_type;
    let expr = unalias(exprs.get(i)?);
    let source = input.schema_ref();
    let (column, delta) = match expr {
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            ..
        } if dt.is_integer() => {
            let (column, v) = match (&**left, &**right) {
                (col, Expr::Literal(v)) => (col, v),
                (Expr::Literal(v), col) if *op == BinaryOp::Add => (col, v),
                _ => return None,
            };
            if expr.data_type(&source).ok()? != *dt
                || v.data_type() != *dt
                || expr_proven_numeric_bound(expr, &source, props, false).is_none()
            {
                return None;
            }
            let n = v.as_integer()?;
            (
                column,
                if *op == BinaryOp::Sub {
                    n.checked_neg()?
                } else {
                    n
                },
            )
        }
        _ if *dt == DataType::Date32 => date_offset(expr, &source, props)?,
        _ => return None,
    };
    if source.field(slot(column, &source)?).data_type != *dt {
        return None;
    }
    let invert = |e: &Expr| {
        let Expr::Literal(v) = e else { return None };
        if v.data_type() != *dt {
            return None;
        }
        Some(Expr::Literal(match v {
            ScalarValue::Date32(d) => {
                ScalarValue::Date32(i32::try_from(i128::from(*d) - delta).ok()?)
            }
            _ => ScalarValue::from_integer(v.as_integer()?.checked_sub(delta)?, dt).ok()?,
        }))
    };
    Some(match predicate {
        Expr::BinaryExpr { left, op, .. } if matches!(**left, Expr::Literal(_)) => {
            goose_ir::binary(column.clone(), op.flip_comparison()?, invert(left)?)
        }
        Expr::BinaryExpr { op, right, .. } => goose_ir::binary(column.clone(), *op, invert(right)?),
        Expr::Between {
            low, high, negated, ..
        } => Expr::Between {
            expr: Box::new(column.clone()),
            low: Box::new(invert(low)?),
            high: Box::new(invert(high)?),
            negated: *negated,
        },
        _ => return None,
    })
}

pub(super) fn date_offset<'a>(
    expr: &'a Expr,
    source: &Schema,
    props: &LogicalProperties,
) -> Option<(&'a Expr, i128)> {
    // The binder lowers date +/- integer to a day offset.
    let Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::DateAdd,
        args,
        data_type: DataType::Date32,
    } = expr
    else {
        return None;
    };
    let [
        Expr::Literal(ScalarValue::Utf8(unit)),
        Expr::Literal(ScalarValue::Int64(n)),
        col,
    ] = args.as_slice()
    else {
        return None;
    };
    if unit != "day" {
        return None;
    }
    let delta = i128::from(*n);
    let ranges = props.domain(slot(col, source)?)?.ranges();
    use goose_ir::domain::DomainCut::After;
    use goose_ir::domain::DomainCut::Before;
    let (Before(ScalarValue::Date32(lo)), After(ScalarValue::Date32(hi))) =
        (ranges.first()?.start(), ranges.last()?.end())
    else {
        return None;
    };
    for day in [lo, hi] {
        i32::try_from(i128::from(*day) + delta).ok()?;
    }
    Some((col, delta))
}

#[cfg(test)]
mod tests {
    use goose_ir::CteDef;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::col_ref;
    use goose_ir::lit;
    use goose_ir::properties::SchemaSlotIndex;

    use super::*;
    use crate::OptimizerRule;
    use crate::PredicatePushdown;
    use crate::test_utils::filter;
    use crate::test_utils::join;
    use crate::test_utils::project;
    use crate::test_utils::scan;

    fn values(lo: i64, hi: i64) -> LogicalPlan {
        LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("x", DataType::Int64, true)]),
            rows: vec![
                vec![ScalarValue::Int64(lo)],
                vec![ScalarValue::Null(DataType::Int64)],
                vec![ScalarValue::Int64(hi)],
            ],
        }
    }

    fn range(plan: &LogicalPlan, index: usize) -> Option<IntBound> {
        column_bounds(
            plan,
            index,
            &HashMap::new(),
            None,
            &mut BoundsCache::default(),
        )
    }

    #[test]
    fn follows_only_the_requested_non_null_join_values() {
        for kind in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
        ] {
            let input = join(scan("l", &["k"]), values(-3, 8), kind, vec![], None);
            reset_test_counters();
            assert_eq!(range(&input, 1), Some((-3, 8)));
            assert_eq!(test_counters(), (2, 2, 2));
        }
        let right = values(-3, 8);
        let semi = LogicalPlan::Join {
            schema: right.schema(),
            left: Box::new(scan("l", &["k"])),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::RightSemi),
            condition: None,
        };
        assert_eq!(range(&semi, 0), Some((-3, 8)));

        let mut spec = TableScanSpec::new("t", values(1, 2).schema());
        spec.filters.push(col("x").lte(lit(1i64)));
        let scan = LogicalPlan::TableScan(spec);
        assert_eq!(range(&scan, 0), None);
        let restricted = filter(scan, col("x").gte(lit(-3i64)).and(col("x").lte(lit(8i64))));
        let projected = project(restricted, vec![(col("x") + lit(1i64)).alias("y")]);
        assert_eq!(range(&projected, 0), Some((-2, 9)));
    }

    #[test]
    fn reordered_cte_offset_uses_the_replayed_column_before_adding_a_join_key() {
        let pair = |names: [&str; 2], values: [i64; 2]| LogicalPlan::Values {
            schema: Schema::new(
                names
                    .map(|n| Field::new(n, DataType::Int64, false))
                    .to_vec(),
            ),
            rows: vec![values.map(ScalarValue::Int64).to_vec()],
        };
        for (k, n, safe) in [(0, i64::MAX, false), (i64::MAX, 10, true)] {
            let producer = pair(["k", "n"], [k, n]);
            let right = LogicalPlan::CteRef {
                id: 1,
                schema: producer.schema().project(&[1, 0]).unwrap(),
            };
            let bounds = column_bounds(
                &right,
                0,
                &HashMap::from([(1, &producer)]),
                None,
                &mut BoundsCache::default(),
            );
            assert_eq!(bounds, Some((i128::from(n), i128::from(n))));

            let left = pair(["q", "b"], [1, 0]);
            let schema = left.schema().merge(&right.schema());
            let column = |i| col_ref(schema.field(i));
            let key = (column(0), column(3));
            let offset = (column(1), column(2) + lit(1i64));
            let predicate = offset.0.clone().eq(offset.1.clone());
            let joined = join(left, right, JoinType::Inner, vec![key.clone()], None);
            let plan = LogicalPlan::WithCtes {
                ctes: vec![CteDef {
                    id: 1,
                    plan: producer,
                    materialized: true,
                }],
                body: Box::new(filter(joined, predicate.clone())),
            };
            let (out, _) = PredicatePushdown.optimize(plan).unwrap();
            let LogicalPlan::WithCtes { body, .. } = &out else {
                panic!("{out}")
            };
            if safe {
                assert!(
                    matches!(
                        &**body,
                        LogicalPlan::Join {
                            condition: Some(c),
                            ..
                        } if goose_ir::split_conjunction(c.clone())
                            == [key.0.clone().eq(key.1.clone()), predicate.clone()]
                    ),
                    "{out}"
                );
            } else {
                let LogicalPlan::Filter {
                    input,
                    predicate: kept,
                } = &**body
                else {
                    panic!("{out}")
                };
                assert_eq!(kept, &predicate);
                assert!(
                    matches!(
                        &**input,
                        LogicalPlan::Join {
                            condition: Some(c),
                            ..
                        } if *c == key.0.clone().eq(key.1.clone())
                    ),
                    "{out}"
                );
            }
        }
    }

    #[test]
    fn set_and_cte_bounds_preserve_input_ownership() {
        let inputs = vec![values(1, 4), values(4, 9)];
        let schema = inputs[0].schema();
        for (join_type, expected) in [(JoinType::LeftAnti, (1, 4)), (JoinType::LeftSemi, (4, 4))] {
            let plan = LogicalPlan::Join {
                left: Box::new(inputs[0].clone()),
                right: Box::new(inputs[1].clone()),
                kind: goose_ir::JoinKind::Regular(join_type),
                condition: Some(goose_ir::binary(
                    col_ref(schema.field(0)),
                    BinaryOp::IsNotDistinctFrom,
                    col_ref(schema.field(0)),
                )),
                schema: schema.clone(),
            };
            assert_eq!(range(&plan, 0), Some(expected));
        }
        let union = LogicalPlan::Union {
            inputs,
            schema: schema.clone(),
        };
        let cte = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                plan: union,
                materialized: true,
            }],
            body: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: schema.clone(),
            }),
        };
        let sorted = LogicalPlan::Sort {
            input: Box::new(cte),
            exprs: vec![],
        };
        let distinct = LogicalPlan::distinct(sorted);
        assert_eq!(range(&distinct, 0), Some((1, 9)));
    }

    #[test]
    fn invalidating_a_replaced_node_drops_only_its_bounds() {
        let mut a = values(1, 2);
        let b = values(3, 4);
        let mut cache = BoundsCache::default();
        let lookup = |node: &LogicalPlan, cache: &mut BoundsCache| {
            column_bounds(node, 0, &HashMap::new(), None, cache)
        };
        reset_test_counters();
        assert_eq!(lookup(&a, &mut cache), Some((1, 2)));
        assert_eq!(lookup(&b, &mut cache), Some((3, 4)));
        cache.forget_node(std::ptr::from_ref(&a) as usize);
        a = values(5, 6);
        assert_eq!(lookup(&a, &mut cache), Some((5, 6)));
        assert_eq!(lookup(&b, &mut cache), Some((3, 4)));
        assert_eq!(test_counters(), (3, 3, 3));
    }

    #[test]
    fn wide_index_requires_the_same_unique_slot_for_every_reference() {
        let mut schema = Schema::new(
            ["l", "r"]
                .map(|q| Field::new("x", DataType::Int64, true).with_qualifier(q))
                .to_vec(),
        );
        let missing = |q: &str| {
            goose_ir::col_with_id(goose_ir::ColumnId(17), Some(q.into()), "x", DataType::Int64)
        };
        let left = missing("l");
        let right = missing("r");
        for extra in [None, Some("r.x")] {
            if let Some(name) = extra {
                schema.fields.push(Field::new(name, DataType::Int64, true));
            }
            let index = SchemaSlotIndex::new(&schema);
            let resolve = |e: &Expr| index.unique_slot(e);
            for c in [&left, &right, &col("x")] {
                assert_eq!(resolve(c), goose_ir::properties::column_slot(c, &schema));
            }
            assert_eq!(
                crate::rules::bindings::single_slot(&left.clone().eq(right.clone()), resolve),
                None
            );
        }
    }

    #[test]
    fn wide_filter_and_many_exclusions_index_each_conjunct_once() {
        let n = 64usize;
        let fields: Vec<Field> = (0..n)
            .map(|i| Field::new(format!("x{i}"), DataType::Int64, false))
            .collect();
        let base = LogicalPlan::TableScan(TableScanSpec::new("t", Schema::new(fields)));
        let pred = (0..n)
            .map(|i| {
                let c = goose_ir::col_typed(None, format!("x{i}"), DataType::Int64);
                c.clone().gte(lit(0i64)).and(c.lte(lit(10i64)))
            })
            .reduce(Expr::and)
            .unwrap();
        let filtered = filter(base, pred);
        let mut cache = BoundsCache::default();
        reset_test_counters();
        for i in 0..n {
            assert_eq!(
                column_bounds(&filtered, i, &HashMap::new(), None, &mut cache),
                Some((0, 10))
            );
        }
        let (examined, range_work, schema_loads) = filter_test_counters();
        assert_eq!(examined, n * 2);
        assert_eq!(range_work, n * 2);
        assert_eq!(schema_loads, 1);

        // Repeated exclusions on one slot stay O(M) with compact integer hulls.
        let single = LogicalPlan::TableScan(TableScanSpec::new(
            "u",
            Schema::new(vec![Field::new("x", DataType::Int64, false)]),
        ));
        let mut excl_pred = col("x").gte(lit(0i64)).and(col("x").lte(lit(1000i64)));
        for k in (2..=512i64).step_by(2) {
            excl_pred = excl_pred.and(col("x").neq(lit(k)));
        }
        let excl_filter = filter(single, excl_pred);
        let mut excl_cache = BoundsCache::default();
        reset_test_counters();
        assert_eq!(
            column_bounds(&excl_filter, 0, &HashMap::new(), None, &mut excl_cache),
            Some((0, 1000))
        );
        let (examined2, range_work2, schema_loads2) = filter_test_counters();
        assert_eq!(examined2, 258);
        assert_eq!(range_work2, 258);
        assert_eq!(schema_loads2, 1);
    }
}
