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

//! Propagate column ranges through typed expressions using registered operators.

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::UnaryOp;
use goose_types::DataType;
use goose_types::Schema;
use goose_vector::DataRange;
use goose_vector::NullRange;
use stacksafe::stacksafe;

use crate::interval::eval_range_and;
use crate::interval::eval_range_distinct;
use crate::interval::eval_range_or;
use crate::registry::FuncRegistry;

/// Sound range propagation for an arbitrary filter/value expression over per-column [`DataRange`]s.
///
/// Returns `Some(DataRange)` when a sound conservative bound can be derived, or `None` when
/// unknown. Callers checking zone-map pruning test `range.is_always_false_or_null()`.
pub fn eval_expr_range(
    expr: &Expr,
    schema: &Schema,
    col_ranges: &[Option<DataRange>],
) -> Option<DataRange> {
    eval_expr_range_with(expr, schema, &|index| col_ranges.get(index)?.clone())
}

/// Evaluates bounds on demand when a storage format supplies per-column statistics.
#[stacksafe]
pub fn eval_expr_range_with(
    expr: &Expr,
    schema: &Schema,
    column_range: &dyn Fn(usize) -> Option<DataRange>,
) -> Option<DataRange> {
    let reg = FuncRegistry::get();
    match expr {
        Expr::Literal(v) => Some(DataRange::from_scalar(v)),
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            let idx = schema.resolve_column(*id, qualifier.as_deref(), name)?;
            column_range(idx)
        }
        Expr::Alias { expr, .. } => eval_expr_range_with(expr, schema, column_range),
        Expr::Cast { expr, data_type } | Expr::TryCast { expr, data_type } => {
            // Only monotone casts with two successfully converted endpoints produce bounds.
            let inner = eval_expr_range_with(expr, schema, column_range)?;
            reg.eval_range_cast(&inner, data_type)
        }
        Expr::UnaryExpr {
            op,
            expr,
            data_type,
        } => {
            let inner = eval_expr_range_with(expr, schema, column_range)?;
            reg.eval_range_unary(*op, &inner, data_type)
        }
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            let lr = eval_expr_range_with(left, schema, column_range);
            let rr = eval_expr_range_with(right, schema, column_range);
            eval_range_and(lr.as_ref(), rr.as_ref())
        }
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } => {
            let lr = eval_expr_range_with(left, schema, column_range);
            let rr = eval_expr_range_with(right, schema, column_range);
            eval_range_or(lr.as_ref(), rr.as_ref())
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let lr = eval_expr_range_with(left, schema, column_range)?;
            let rr = eval_expr_range_with(right, schema, column_range)?;
            if op.is_distinct_comparison() {
                eval_range_distinct(*op, &lr, &rr)
            } else {
                reg.eval_range_binary(*op, &lr, &rr, data_type)
            }
        }
        Expr::IsNull(inner) => {
            let r = eval_expr_range_with(inner, schema, column_range)?;
            let (lo, hi, contains_null) = r.to_min_max();
            let has_non_null = lo.is_some() && hi.is_some();
            Some(DataRange::Boolean(NullRange::non_null((
                !has_non_null,
                contains_null,
            ))))
        }
        Expr::IsNotNull(inner) => {
            let r = eval_expr_range_with(inner, schema, column_range)?;
            let (lo, hi, contains_null) = r.to_min_max();
            let has_non_null = lo.is_some() && hi.is_some();
            Some(DataRange::Boolean(NullRange::non_null((
                !contains_null,
                has_non_null,
            ))))
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let vr = eval_expr_range_with(expr, schema, column_range)?;
            let lr = eval_expr_range_with(low, schema, column_range)?;
            let hr = eval_expr_range_with(high, schema, column_range)?;
            let ge = reg.eval_range_binary(BinaryOp::GtEq, &vr, &lr, &DataType::Boolean);
            let le = reg.eval_range_binary(BinaryOp::LtEq, &vr, &hr, &DataType::Boolean);
            let combined = eval_range_and(ge.as_ref(), le.as_ref())?;
            if *negated {
                reg.eval_range_unary(UnaryOp::Not, &combined, &DataType::Boolean)
            } else {
                Some(combined)
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            // Pruning skips evaluation of the probe and every list item.
            let safe = |e: &Expr| crate::expr_is_infallible(e, Some(schema));
            if !safe(expr) || !list.iter().all(safe) {
                return None;
            }
            let vr = eval_expr_range_with(expr, schema, column_range);
            if list.is_empty() {
                // The matcher propagates a NULL probe before testing membership.
                return Some(DataRange::Boolean(NullRange::new(
                    (*negated, *negated),
                    vr.as_ref().is_none_or(DataRange::contains_null),
                )));
            }
            // IN with a NULL arm can be true or unknown, never false. Keep
            // both outcomes even when the probe has no usable statistics.
            if vr.is_none()
                && list
                    .iter()
                    .any(|item| matches!(item, Expr::Literal(v) if v.is_null()))
            {
                return Some(DataRange::Boolean(NullRange::new(
                    (!*negated, !*negated),
                    true,
                )));
            }
            let vr = vr?;
            if vr.data_type().is_integer() && covers_integer_interval(&vr, list) {
                return Some(DataRange::Boolean(NullRange::new(
                    (!*negated, !*negated),
                    vr.contains_null(),
                )));
            }
            let mut acc: Option<DataRange> = None;
            for item in list {
                let ir = eval_expr_range_with(item, schema, column_range)?;
                let eq = reg.eval_range_binary(BinaryOp::Eq, &vr, &ir, &DataType::Boolean)?;
                acc = match acc {
                    None => Some(eq),
                    Some(prev) => eval_range_or(Some(&prev), Some(&eq)),
                };
            }
            if *negated {
                reg.eval_range_unary(UnaryOp::Not, &acc?, &DataType::Boolean)
            } else {
                acc
            }
        }
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            let mut arg_ranges = Vec::with_capacity(args.len());
            for a in args {
                arg_ranges.push(eval_expr_range_with(a, schema, column_range)?);
            }
            let refs: Vec<&DataRange> = arg_ranges.iter().collect();
            reg.eval_range_scalar(*func, &refs, data_type)
        }
        _ => None,
    }
}

/// Count distinct keys inside the interval, without enumerating its domain.
fn covers_integer_interval(range: &DataRange, list: &[Expr]) -> bool {
    let (Some(lo), Some(hi), _) = range.to_min_max() else {
        return false;
    };
    let (Some(lo), Some(hi)) = (lo.as_integer(), hi.as_integer()) else {
        return false;
    };
    if hi <= lo || hi - lo >= list.len() as i128 {
        return false;
    }
    let keys = list
        .iter()
        .filter_map(|item| match item {
            Expr::Literal(v) => v.as_integer().filter(|n| (lo..=hi).contains(n)),
            _ => None,
        })
        .collect::<std::collections::HashSet<_>>();
    keys.len() as i128 == hi - lo + 1
}

#[cfg(test)]
mod tests {
    use goose_ir::ScalarFunc;
    use goose_ir::cast;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::scalar_fn;
    use goose_ir::try_cast;
    use goose_ir::unary;
    use goose_types::Field;
    use goose_value::ScalarValue;

    use super::*;

    fn rejects(expr: &Expr, range: DataRange) -> bool {
        let schema = Schema::new(vec![Field::new("k", range.data_type(), true)]);
        eval_expr_range(expr, &schema, &[Some(range)]).is_some_and(|r| r.is_always_false_or_null())
    }

    #[test]
    fn try_cast_propagates_only_bounded_conversions() {
        let range = DataRange::Int32(NullRange::new((1, 300), true));
        assert!(rejects(
            &try_cast(col("k"), DataType::Int64).gt(lit(300i64)),
            range.clone()
        ));
        assert!(!rejects(
            &Expr::IsNull(Box::new(try_cast(col("k"), DataType::Int8))),
            range
        ));
        let dates = DataRange::TimestampMicros(NullRange::non_null((-86_400_000_000, -1)));
        assert!(rejects(
            &try_cast(col("k"), DataType::Date32).gte(lit(ScalarValue::Date32(0))),
            dates
        ));
    }

    #[test]
    fn membership_pruning_preserves_cast_errors() {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("s", DataType::Utf8, false),
        ]);
        let ranges = [Some(DataRange::Int32(NullRange::non_null((1, 2)))), None];
        let bad_cast = cast(col("s"), DataType::Int32);
        for negated in [true, false] {
            let membership = |probe, list| Expr::InList {
                expr: Box::new(probe),
                list,
                negated,
            };
            let null = lit(ScalarValue::Null(DataType::Int32));
            let probe = membership(bad_cast.clone(), vec![lit(1), null]);
            let item = membership(col("k"), vec![lit(1), lit(2), bad_cast.clone()]);
            assert!(eval_expr_range(&probe, &schema, &ranges).is_none());
            assert!(eval_expr_range(&item, &schema, &ranges).is_none());
        }
    }

    #[test]
    fn empty_membership_preserves_null_probes() {
        for negated in [false, true] {
            let membership = Expr::InList {
                expr: Box::new(col("k")),
                list: vec![],
                negated,
            };
            let distinct = goose_ir::binary(membership, BinaryOp::IsDistinctFrom, lit(negated));
            let interval = |nullable| DataRange::Int32(NullRange::new((1, 3), nullable));
            assert!(!rejects(&distinct, interval(true)));
            assert!(rejects(&distinct, interval(false)));
        }
    }

    #[test]
    fn membership_preserves_unknown_and_checks_every_distinct_integer() {
        let membership = |list, negated| Expr::InList {
            expr: Box::new(col("k")),
            list,
            negated,
        };
        let interval = DataRange::Int32(NullRange::new((2, 4), true));
        let all = vec![lit(4i32), lit(2i32), lit(3i32)];
        assert!(rejects(&membership(all.clone(), true), interval.clone()));
        assert!(rejects(
            &unary(UnaryOp::Not, membership(all, false)),
            interval.clone()
        ));
        assert!(!rejects(
            &membership(vec![lit(2i32), lit(4i32), lit(4i32)], true),
            interval.clone()
        ));
        let with_null = vec![lit(2i32), lit(ScalarValue::Null(DataType::Int32))];
        assert!(rejects(
            &membership(with_null.clone(), true),
            interval.clone()
        ));
        assert!(!rejects(&membership(with_null.clone(), false), interval));
        assert!(rejects(
            &unary(UnaryOp::Not, membership(with_null, false)),
            DataRange::from_scalar(&ScalarValue::Int32(1))
        ));
        assert!(rejects(
            &membership(vec![lit(2i32)], true),
            DataRange::from_scalar(&ScalarValue::Int32(2))
        ));
    }

    #[test]
    fn null_safe_comparisons_cover_nullable_singletons() {
        let value = |nullable| DataRange::Int32(NullRange::new((7, 7), nullable));
        let distinct = goose_ir::binary(col("k"), BinaryOp::IsDistinctFrom, lit(7i32));
        assert!(rejects(&distinct, value(false)));
        assert!(!rejects(&distinct, value(true)));
        let eq = goose_ir::binary(col("k"), BinaryOp::IsNotDistinctFrom, lit(8i32));
        assert!(rejects(&eq, value(true)));
        let null = goose_ir::binary(
            col("k"),
            BinaryOp::IsNotDistinctFrom,
            lit(ScalarValue::Null(DataType::Int32)),
        );
        assert!(rejects(&null, value(false)));
        assert!(!rejects(&null, value(true)));
    }

    #[test]
    fn prefix_ranges_and_float_negation_keep_possible_matches() {
        let starts = scalar_fn(ScalarFunc::StartsWith, vec![col("k"), lit("É")]);
        let text = |a: &str, b: &str| DataRange::Utf8(NullRange::new((a.into(), b.into()), true));
        assert!(rejects(&starts, text("a", "z")));
        assert!(!rejects(&starts, text("Éclair", "ê")));
        assert!(rejects(&unary(UnaryOp::Not, starts), text("É", "Éz")));
        let floats = DataRange::from_scalar(&ScalarValue::Float64(2.0));
        for expr in [
            col("k").gt(lit(1.0_f64)),
            col("k").eq(lit(2.0_f64)),
            col("k").lt(lit(5.0_f64)),
        ] {
            assert!(!rejects(&unary(UnaryOp::Not, expr), floats.clone()));
        }
    }
}
