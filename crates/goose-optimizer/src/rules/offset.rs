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

use super::bindings::slot;
use super::bindings::unalias;
use super::predicate_pushdown::JoinColumns;
use super::predicate_pushdown::JoinSide;
use crate::algebra::BoundsCache;
use crate::algebra::expr_bounds;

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
