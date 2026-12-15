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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::Transformed;
use goose_ir::combine_conjunction;
use goose_ir::split_conjunction;
use goose_ir::stats::disjunction_arms;
pub(crate) use goose_ir::stats::scan_bounds;
use goose_types::DataType;
use goose_types::Schema;

use super::bindings::ExprKey;
use super::bindings::column_key;
use super::bindings::slot;
use super::bindings::total;

#[cfg(test)]
std::thread_local! {
    pub(super) static TEST_FOLD_EXPR_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_EQUALITY_KEYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn side_predicate_by(
    expr: &Expr,
    schema: &Schema,
    mut on_side: impl FnMut(&Expr) -> bool,
) -> Option<Expr> {
    let branches = disjunction_arms(expr);
    let mut projected = Vec::new();
    let mut seen = HashSet::new();
    for arm in branches {
        let conjuncts = split_conjunction(arm.clone())
            .into_iter()
            .filter(|c| total(c, schema) && on_side(c))
            .collect();
        let projection = combine_conjunction(conjuncts)?;
        if seen.insert(ExprKey::new(&projection, schema)?) {
            projected.push(projection);
        }
    }
    projected.into_iter().reduce(Expr::or)
}

/// Projects single-column restrictions present in every arm of `expr` in one pass,
/// stopping if total scanned conjuncts exceed `max_work`.
pub(super) fn column_side_predicates(
    expr: &Expr,
    schema: &Schema,
    use_types: bool,
    max_work: usize,
) -> Vec<Expr> {
    let branches = disjunction_arms(expr);
    if branches.is_empty() {
        return Vec::new();
    }
    let mut work = 0usize;
    let mut candidates: BTreeMap<usize, Vec<Expr>> = BTreeMap::new();
    for (arm_idx, arm) in branches.into_iter().enumerate() {
        let conjuncts = split_conjunction(arm.clone());
        work += conjuncts.len();
        if work > max_work {
            return Vec::new();
        }
        let mut per_key: BTreeMap<usize, Vec<Expr>> = BTreeMap::new();
        for c in conjuncts {
            let Some(key) = super::bindings::single_slot(&c, |e| slot(e, schema)) else {
                continue;
            };
            if arm_idx > 0 && !candidates.contains_key(&key) {
                continue;
            }
            if goose_function::expr_is_infallible(&c, use_types.then_some(schema)) {
                per_key.entry(key).or_default().push(c);
            }
        }
        if arm_idx == 0 {
            for (key, list) in per_key {
                if let Some(proj) = combine_conjunction(list) {
                    candidates.insert(key, vec![proj]);
                }
            }
        } else {
            candidates.retain(|key, arms| {
                let Some(proj) = per_key.remove(key).and_then(combine_conjunction) else {
                    return false;
                };
                if !arms
                    .iter()
                    .any(|p| super::bindings::same_in_schema(p, &proj, schema))
                {
                    arms.push(proj);
                }
                true
            });
        }
        if candidates.is_empty() {
            return Vec::new();
        }
    }
    candidates
        .into_values()
        .filter_map(|arms| arms.into_iter().reduce(Expr::or))
        .collect()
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

pub(super) fn fold_equalities(expr: Expr, schema: &Schema) -> Transformed<Expr> {
    #[stacksafe::stacksafe]
    fn visit(expr: Expr, schema: &Schema, parent_or: bool) -> (Transformed<Expr>, bool) {
        let is_or = matches!(
            expr,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        );
        let mut children_total = true;
        let mut leaves = true;
        let mut result = goose_ir::map_expr_children_infallible(expr, |child| {
            let (child, safe) = visit(child, schema, is_or);
            children_total &= safe;
            leaves &= matches!(child.data, Expr::Column { .. } | Expr::Literal(_));
            child
        });
        #[cfg(test)]
        TEST_FOLD_EXPR_NODES.set(TEST_FOLD_EXPR_NODES.get() + 1);
        let safe = children_total
            && match &result.data {
                Expr::Column { .. }
                | Expr::Literal(_)
                | Expr::Alias { .. }
                | Expr::IsNull(_)
                | Expr::IsNotNull(_)
                | Expr::TryCast { .. }
                | Expr::Try(_) => true,
                Expr::BinaryExpr {
                    left, op, right, ..
                } if op.is_logical() => {
                    let boolean = |e: &Expr| {
                        matches!(
                            e,
                            Expr::Literal(goose_value::ScalarValue::Null(DataType::Null))
                        ) || if matches!(e, Expr::Column { .. }) {
                            matches!(e.data_type(schema), Ok(DataType::Boolean))
                        } else {
                            e.get_type() == DataType::Boolean
                        }
                    };
                    boolean(left) && boolean(right)
                }
                _ if leaves => total(&result.data, schema),
                _ => operator_total(&mut result.data, schema),
            };
        if is_or
            && !parent_or
            && safe
            && let Some(folded) = fold_chain(&mut result.data, schema)
        {
            return (Transformed::yes(folded), true);
        }
        (result, safe)
    }
    visit(expr, schema, false).0
}

// The children have already been proved total. Check only the operator with
// typed inputs, preserving actual literals for value-dependent proofs (e.g.
// division by a nonzero constant). Never revisit a nested disjunction.
fn operator_total(expr: &mut Expr, schema: &Schema) -> bool {
    let mut inputs = Vec::new();
    let mut known = true;
    let shallow = goose_ir::map_expr_children_infallible(expr.take(), |child| {
        if matches!(child, Expr::Literal(_)) {
            return Transformed::no(child);
        }
        let ty = if matches!(child, Expr::Column { .. }) {
            child.data_type(schema).unwrap_or(DataType::Null)
        } else {
            child.get_type()
        };
        known &= ty != DataType::Null;
        inputs.push(child);
        Transformed::no(goose_ir::col_typed(None, "", ty))
    })
    .data;
    let safe = known && goose_function::expr_is_infallible(&shallow, None);
    let mut inputs = inputs.into_iter();
    *expr = goose_ir::map_expr_children_infallible(shallow, |child| {
        Transformed::no(if matches!(child, Expr::Literal(_)) {
            child
        } else {
            inputs.next().expect("one input per typed column")
        })
    })
    .data;
    safe
}

fn fold_chain(expr: &mut Expr, schema: &Schema) -> Option<Expr> {
    // Borrow each arm until every candidate passes type checking. On success
    // move the untouched arms, which may own arbitrarily deep subtrees.
    #[stacksafe::stacksafe]
    fn collect<'a>(expr: &'a mut Expr, arms: &mut Vec<&'a mut Expr>) {
        if let Expr::BinaryExpr {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } = expr
        {
            collect(left, arms);
            collect(right, arms);
        } else {
            arms.push(expr);
        }
    }
    let mut arms = Vec::new();
    collect(expr, &mut arms);
    #[cfg(test)]
    TEST_FOLD_EXPR_NODES.set(TEST_FOLD_EXPR_NODES.get() + 2 * arms.len() - 1);
    let mut first = HashMap::new();
    let mut lists = HashMap::new();
    let mut output = Vec::with_capacity(arms.len());
    for (position, arm) in arms.iter().enumerate() {
        if let Some((key, values)) = equality_terms(arm, schema) {
            #[cfg(test)]
            TEST_EQUALITY_KEYS.with(|c| c.set(c.get() + 1));
            // Matching by slot alone could replace a missing ID with a bare
            // name and make the folded predicate eligible for pushdown.
            let (i, initial) = *first
                .entry((slot(key, schema)?, column_key(key)?))
                .or_insert((position, values));
            if i != position {
                let (_, list) = lists
                    .entry(i)
                    .or_insert_with(|| (key, initial.iter().collect::<Vec<_>>()));
                list.extend(values);
                continue;
            }
        }
        output.push(position);
    }
    if lists.is_empty() {
        return None;
    }
    // Individual comparisons can be exact even when the combined IN
    // would require more than 38 decimal digits. Keep all arms on failure.
    let mut replacements = HashMap::new();
    for (i, (key, list)) in lists {
        let mut seen = HashSet::new();
        let list = list
            .into_iter()
            .filter(|v| seen.insert(*v))
            .cloned()
            .collect();
        let candidate = Expr::InList {
            expr: Box::new(key.clone()),
            list,
            negated: false,
        };
        goose_function::type_check_expr(candidate.clone(), schema).ok()?;
        replacements.insert(i, candidate);
    }
    output
        .into_iter()
        .map(|i| replacements.remove(&i).unwrap_or_else(|| arms[i].take()))
        .reduce(Expr::or)
}

#[cfg(test)]
mod tests {
    use goose_ir::JoinType;
    use goose_ir::LogicalPlan;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_types::DataType;
    use goose_types::Field;
    use goose_value::ScalarValue;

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

    fn fold_chain(left: &Expr, right: &Expr, schema: &Schema) -> Option<Expr> {
        let result = fold_equalities(left.clone().or(right.clone()), schema);
        result.transformed.then_some(result.data)
    }

    #[test]
    fn equality_folding_visits_each_qualified_arm_once() {
        let schema = Schema::new(
            ["l", "r"]
                .map(|q| Field::new("x", DataType::Int64, false).with_qualifier(q))
                .to_vec(),
        );
        let term = |q: &str, v: i64| {
            goose_ir::col_with_id(
                goose_types::ColumnId(17),
                Some(q.into()),
                "x",
                DataType::Int64,
            )
            .eq(lit(v))
        };
        let pred = term("l", 1)
            .or(term("r", 2))
            .or(term("l", 3))
            .or(term("r", 4));
        TEST_EQUALITY_KEYS.with(|c| c.set(0));
        let folded = fold_equalities(pred, &schema);
        assert!(folded.transformed);
        assert_eq!(TEST_EQUALITY_KEYS.with(std::cell::Cell::get), 4);
        let arms = disjunction_arms(&folded.data);
        assert_eq!(arms.len(), 2);
        for (i, arm) in arms.iter().enumerate() {
            let Expr::InList { expr, list, .. } = arm else {
                panic!()
            };
            assert_eq!(slot(expr, &schema), Some(i));
            assert_eq!(list, &[lit(i as i64 + 1), lit(i as i64 + 3)]);
        }
        let ambiguous = Schema::new(vec![schema.field(0).clone(); 2]);
        assert!(fold_chain(&term("l", 1), &term("l", 2), &ambiguous).is_none());
    }

    #[test]
    fn equality_folding_preserves_missing_id_eligibility() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let missing = goose_ir::col_with_id(goose_types::ColumnId(17), None, "k", DataType::Int64);
        let a = missing.eq(lit(1i64));
        let b = col("k").eq(lit(3i64));
        TEST_EQUALITY_KEYS.set(0);
        assert!(fold_chain(&a, &b, &schema).is_none());
        assert!(fold_chain(&b, &a, &schema).is_none());
        assert_eq!(TEST_EQUALITY_KEYS.get(), 4);
    }

    #[test]
    fn unrelated_or_chain_stays_intact() {
        let schema = Schema::new(
            (0..1024)
                .map(|i| Field::new(format!("k{i}"), DataType::Int64, false))
                .collect(),
        );
        let chain = schema
            .fields
            .iter()
            .map(|f| goose_ir::col_ref(f).eq(lit(1i64)))
            .reduce(Expr::or)
            .unwrap();
        let result = fold_equalities(chain, &schema);
        assert!(!result.transformed);
        assert_eq!(disjunction_arms(&result.data).len(), schema.len());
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
        let result = fold_chain(&first.clone().or(other.clone()), &last, &schema).unwrap();
        let list = Expr::InList {
            expr: Box::new(col("a")),
            list: vec![lit(1i64), lit(2i64)],
            negated: false,
        };
        assert_eq!(result, list.clone().or(other.clone()));
        assert!(fold_chain(&list, &other, &schema).is_none());
        let fallible = goose_ir::cast(col("b"), DataType::Int8).eq(lit(1i64));
        assert!(fold_chain(&first.clone().or(fallible.clone()), &last, &schema).is_none());
        assert!(
            fold_chain(
                &fallible,
                &first.clone().or(other).or(last.clone()),
                &schema
            )
            .is_none()
        );
        assert!(fold_chain(&first.clone().or(last.clone()), &fallible, &schema).is_none());
        assert_eq!(
            fold_chain(&first, &last.or(first.clone()), &schema),
            Some(list)
        );
    }
}
