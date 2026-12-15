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

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::NumericBound;
use goose_ir::split_conjunction;
use goose_ir::transform_plan_up;
use goose_types::Schema;

use crate::OptimizerRule;

pub struct WindowTopNPushdown;
impl OptimizerRule for WindowTopNPushdown {
    fn name(&self) -> &'static str {
        "WindowTopNPushdown"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_common::IrError> {
        let result = transform_plan_up(plan, &mut |mut node| {
            let mut changed = false;
            if let LogicalPlan::Filter { input, predicate } = &mut node {
                let mut input = input.as_mut();
                let mut predicates = split_conjunction(predicate.clone());
                let conjuncts = predicates.len();
                let filter_safe =
                    goose_function::expr_is_infallible(predicate, Some(&input.schema_ref()));
                loop {
                    match input {
                        LogicalPlan::Project {
                            input: child,
                            exprs,
                            schema,
                        } => {
                            let source = child.schema_ref();
                            if !exprs
                                .iter()
                                .all(|e| goose_function::expr_is_infallible(e, Some(&source)))
                            {
                                return Ok(Transformed::no(node));
                            }
                            predicates = predicates
                                .iter()
                                .filter_map(|p| {
                                    super::bindings::map_columns(p, |column| {
                                        let expr = super::bindings::unalias(
                                            exprs.get(super::bindings::slot(column, schema)?)?,
                                        );
                                        matches!(expr, Expr::Column { .. }).then(|| expr.clone())
                                    })
                                })
                                .collect();
                            input = child;
                        }
                        LogicalPlan::SubqueryAlias {
                            input: child,
                            alias,
                            schema,
                        } => {
                            let output = schema.with_qualifier(alias.as_str());
                            let inner = child.schema();
                            predicates = predicates
                                .iter()
                                .filter_map(|p| {
                                    super::bindings::map_columns(p, |column| {
                                        let index = super::bindings::slot(column, &output)?;
                                        inner.fields.get(index).map(goose_ir::col_ref)
                                    })
                                })
                                .collect();
                            input = child;
                        }
                        _ => break,
                    }
                }
                if let LogicalPlan::Window {
                    window_exprs,
                    partition_limit,
                    schema,
                    input: source,
                } = input
                    && WindowExpr::supports_prefix(window_exprs)
                {
                    let input_schema = source.schema_ref();
                    if !window_exprs.iter().all(|w| prefix_safe(w, &input_schema)) {
                        return Ok(Transformed::no(node));
                    }
                    // An empty prefix bypasses even partitioning and sorting.
                    let keys_safe = std::cell::LazyCell::new(|| {
                        window_exprs.iter().all(|w| {
                            w.partition_by
                                .iter()
                                .chain(w.order_by.iter().map(|s| &s.expr))
                                .all(|e| goose_function::expr_is_infallible(e, Some(&input_schema)))
                        })
                    });
                    let base_len = schema.len().saturating_sub(window_exprs.len());
                    let predicates = predicates
                        .iter()
                        .filter_map(|p| {
                            super::bindings::map_columns(p, |c| {
                                Some(goose_ir::col_ref(
                                    schema.fields.get(super::bindings::slot(c, schema)?)?,
                                ))
                            })
                        })
                        .collect::<Vec<_>>();
                    // Dropping rows must not hide an error in another arm of the
                    // filter. A narrow integer cast needs a proof for every rank,
                    // including those beyond the requested prefix.
                    if !filter_safe {
                        let max_rows = std::cell::LazyCell::new(|| {
                            LogicalProperties::derive(source)
                                .max_rows
                                .unwrap_or(usize::MAX) as i128
                        });
                        let bounds = |slot: usize| {
                            let idx = slot.checked_sub(base_len)?;
                            window_exprs.get(idx)?.func.is_rank().then(|| {
                                NumericBound::Integer(1, (*max_rows).min(i64::MAX as i128))
                            })
                        };
                        if predicates.len() != conjuncts
                            || !predicates.iter().all(|p| {
                                p.is_infallible_with(
                                    Some(schema),
                                    false,
                                    &goose_function::scalar_is_total,
                                    Some((false, Some(&bounds))),
                                )
                            })
                        {
                            return Ok(Transformed::no(node));
                        }
                    }
                    for (idx, w) in window_exprs.iter().enumerate() {
                        if !w.func.is_rank() {
                            continue;
                        }
                        let rank_key = schema
                            .fields
                            .get(base_len + idx)
                            .map(goose_types::Field::key)
                            .unwrap_or_else(|| goose_types::ColumnKey::Name(w.output_name.clone()));
                        for e in &predicates {
                            if let Some(k) = rank_limit(e, &rank_key)
                                && partition_limit.is_none_or(|old| k < old)
                                && (k != 0 || *keys_safe)
                            {
                                *partition_limit = Some(k);
                                changed = true;
                            }
                        }
                    }
                }
            }
            Ok(Transformed {
                data: node,
                transformed: changed,
            })
        })?;
        Ok((result.data, result.transformed))
    }
}

fn prefix_safe(window: &WindowExpr, input: &Schema) -> bool {
    use WindowFunc::*;
    // Integer and decimal SUM check the result on every row. AVG converts
    // the wide accumulator directly to Float64, including for decimal inputs.
    let safe = match window.func {
        Sum => {
            matches!(window.args.as_slice(), [arg] if arg.data_type(input).is_ok_and(|ty| ty.is_float()))
        }
        Count | Min | Max | Avg | RowNumber | Rank | DenseRank | Lag | FirstValue => true,
        Lead | LastValue => false,
    };
    safe && window
        .args
        .iter()
        .chain(window.filter.as_deref())
        .all(|e| goose_function::expr_is_infallible(e, Some(input)))
}

#[stacksafe::stacksafe]
fn rank_limit(expr: &Expr, rank: &goose_types::ColumnKey) -> Option<usize> {
    fn positive(e: &Expr) -> Option<usize> {
        let Expr::Literal(value) = e else { return None };
        usize::try_from(value.as_integer()?).ok()
    }
    let is_rank = |mut e: &Expr| {
        // The caller has proved these integer conversions cannot overflow.
        while let Expr::Cast { expr, data_type } = e {
            if !data_type.is_integer() {
                return false;
            }
            e = expr;
        }
        super::bindings::column_key(e).as_ref() == Some(rank)
    };
    let (expr, negated) = match expr {
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        } => (expr.as_ref(), true),
        _ => (expr, false),
    };
    match expr {
        Expr::Between {
            expr,
            high,
            negated: false,
            ..
        } if !negated && is_rank(expr) => positive(high),
        Expr::InList {
            expr,
            list,
            negated: false,
        } if !negated && is_rank(expr) && !list.is_empty() => {
            list.iter().try_fold(0, |k, v| Some(k.max(positive(v)?)))
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if !negated && op.is_logical() => {
            let left = rank_limit(left, rank);
            let right = rank_limit(right, rank);
            if *op == BinaryOp::Or {
                Some(left?.max(right?))
            } else {
                left.into_iter().chain(right).min()
            }
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } => {
            let (op, k) = if is_rank(left) {
                (*op, positive(right)?)
            } else if is_rank(right) {
                (op.flip_comparison()?, positive(left)?)
            } else {
                return None;
            };
            match (negated, op) {
                (false, BinaryOp::LtEq | BinaryOp::Eq) | (true, BinaryOp::Gt) => Some(k),
                (false, BinaryOp::Lt) | (true, BinaryOp::GtEq) => Some(k.saturating_sub(1)),
                _ => None,
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::TableScanSpec;
    use goose_ir::binary;
    use goose_ir::cast;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::unary;
    use goose_types::ColumnKey;
    use goose_types::DataType;
    use goose_types::Field;

    use super::*;

    #[test]
    fn disjunctions_require_every_arm_and_negation_flips_strictness() {
        use BinaryOp::*;
        let rank = ColumnKey::Name("r".into());
        let limit = |expr| rank_limit(&expr, &rank);
        let a = binary(col("r"), Eq, lit(1_i64));
        let b = binary(col("r"), LtEq, lit(3_i64));
        assert_eq!(limit(binary(a.clone(), Or, b)), Some(3));
        assert_eq!(limit(binary(a, Or, col("other"))), None);
        for (op, k, expected) in [(Lt, 2, 2), (LtEq, 3, 2), (LtEq, 1, 0), (LtEq, 0, 0)] {
            assert_eq!(
                limit(unary(UnaryOp::Not, binary(lit(k as i64), op, col("r")))),
                Some(expected)
            );
        }
    }

    #[test]
    fn narrowing_rank_cast_needs_a_proven_bound() {
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
        for bounded in [false, true] {
            let input = if bounded {
                LogicalPlan::Limit {
                    input: Box::new(scan.clone()),
                    skip: 0,
                    fetch: Some(5),
                }
            } else {
                scan.clone()
            };
            let window_exprs = vec![WindowExpr {
                func: WindowFunc::RowNumber,
                args: vec![],
                partition_by: vec![],
                order_by: vec![],
                frame: None,
                filter: None,
                output_name: "r".into(),
                data_type: DataType::Int64,
            }];
            let schema = WindowExpr::stage_schema(&window_exprs, None, &input.schema()).unwrap();
            let window = LogicalPlan::Window {
                input: Box::new(input),
                window_exprs,
                partition_limit: None,
                schema,
            };
            for ty in [DataType::Int64, DataType::Int32] {
                let plan = LogicalPlan::Filter {
                    input: Box::new(window.clone()),
                    predicate: binary(cast(col("r"), ty.clone()), BinaryOp::Eq, lit(1_i64)),
                };
                assert_eq!(
                    WindowTopNPushdown.optimize(plan).unwrap().1,
                    bounded || ty == DataType::Int64
                );
            }
        }
    }
}
