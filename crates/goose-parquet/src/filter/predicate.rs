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

//! Recognize one filter conjunct. Resolve negation before applying WHERE's
//! treatment of UNKNOWN. The decoder can enforce conjunctions on one column.

use goose_function::registry::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::UnaryOp;
use goose_types::DataType;
use goose_types::Schema;
use goose_value::ScalarValue;
use goose_vector::IoError;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::scalar_compatible_with_col;
use crate::decoder::EarlyPredicate;
use crate::decoder::eval_early_predicates;

#[derive(Debug)]
pub enum ColumnPredicate {
    Early(EarlyPredicate),
    NotIn(Vec<ScalarValue>),
    NotBetween(ScalarValue, ScalarValue),
    Distinct(ScalarValue),
    StringMatch {
        func: ScalarFunc,
        literal: ScalarValue,
        lower: bool,
        negated: bool,
    },
}

impl ColumnPredicate {
    pub fn is_early(&self) -> bool {
        matches!(self, Self::Early(_) | Self::NotIn(_))
    }

    pub(super) fn for_each_early(self, mut emit: impl FnMut(EarlyPredicate)) {
        match self {
            Self::Early(pred) => emit(pred),
            Self::NotIn(values) => {
                for lit in values {
                    emit(EarlyPredicate::Cmp {
                        op: BinaryOp::NotEq,
                        lit,
                    });
                }
            }
            _ => {}
        }
    }

    /// Evaluate a file constant or a decoded column after schema alignment.
    pub fn select(
        &self,
        input: &Vector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, IoError> {
        let len = input.len();
        let from_function = |err: exn::Exn<goose_function::FunctionError>| {
            let cause = IoError::new(err.code, err.message.clone());
            err.raise(cause)
        };
        let complement = |hits| {
            let valid = eval_early_predicates(&[EarlyPredicate::IsNotNull], input, active)?;
            Ok(valid.difference(&hits))
        };
        match self {
            Self::Early(pred) => eval_early_predicates(std::slice::from_ref(pred), input, active),
            Self::NotIn(values) => complement(eval_early_predicates(
                &[EarlyPredicate::InSet(values.clone())],
                input,
                active,
            )?),
            Self::NotBetween(low, high) => complement(
                goose_vector::eval_between_selection(input, low, high, active)
                    .map_err(IoError::from_vector)?,
            ),
            Self::Distinct(lit) => goose_function::cmp::eval_distinct_selection(
                BinaryOp::IsDistinctFrom,
                input,
                &Vector::new_constant(lit.clone(), len),
                active,
            )
            .map_err(from_function),
            Self::StringMatch {
                func,
                literal,
                lower,
                negated,
            } => {
                let reg = FuncRegistry::get();
                let lowered;
                let value = if *lower {
                    lowered = reg
                        .eval_scalar(ScalarFunc::Lower, &[input], active, &DataType::Utf8, len)
                        .map_err(from_function)?;
                    &lowered
                } else {
                    input
                };
                let pattern = Vector::new_constant(literal.clone(), len);
                let matches = reg
                    .eval_scalar(*func, &[value, &pattern], active, &DataType::Boolean, len)
                    .map_err(from_function)?;
                goose_vector::eval_cmp_selection_with_active(
                    &matches,
                    BinaryOp::Eq,
                    &Vector::new_constant(ScalarValue::Boolean(!negated), len),
                    active,
                )
                .map_err(IoError::from_vector)
            }
        }
    }
}

fn slot(schema: &Schema, expr: &Expr) -> Option<usize> {
    let Expr::Column { name, .. } = expr else {
        return None;
    };
    schema.index_of(name)
}

fn literal(value: &ScalarValue, dt: &DataType) -> Option<ScalarValue> {
    if value.is_null() {
        return None;
    }
    if dt.is_integer()
        && value.data_type() != *dt
        && let Some(n) = value.as_integer()
        && let Ok(narrowed) = ScalarValue::from_integer(n, dt)
    {
        return Some(narrowed);
    }
    scalar_compatible_with_col(value, dt).then(|| value.clone())
}

fn comparison<'a>(schema: &Schema, expr: &'a Expr) -> Option<(usize, BinaryOp, &'a ScalarValue)> {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = expr
    else {
        return None;
    };
    if !op.is_comparison() && !op.is_distinct_comparison() {
        return None;
    }
    match (left.as_ref(), right.as_ref()) {
        (col, Expr::Literal(v)) => Some((slot(schema, col)?, *op, v)),
        (Expr::Literal(v), col) => {
            Some((slot(schema, col)?, op.flip_comparison().unwrap_or(*op), v))
        }
        _ => None,
    }
}

fn inverse(op: BinaryOp, dt: &DataType) -> Option<BinaryOp> {
    use BinaryOp::*;
    Some(match op {
        Eq => NotEq,
        NotEq => Eq,
        IsDistinctFrom => IsNotDistinctFrom,
        IsNotDistinctFrom => IsDistinctFrom,
        _ if dt.is_float() => return None,
        Lt => GtEq,
        LtEq => Gt,
        Gt => LtEq,
        GtEq => Lt,
        _ => return None,
    })
}

pub fn column_predicate(schema: &Schema, mut expr: &Expr) -> Option<(usize, ColumnPredicate)> {
    use ColumnPredicate::Early;
    let mut not = false;
    while let Expr::UnaryExpr {
        op: UnaryOp::Not,
        expr: inner,
        ..
    } = expr
    {
        not = !not;
        expr = inner;
    }
    match expr {
        Expr::BinaryExpr {
            op: BinaryOp::Or, ..
        } if !not => {
            let mut column = None;
            let mut values = Vec::new();
            for arm in goose_ir::stats::disjunction_arms(expr) {
                let (idx, op, lit) = comparison(schema, arm)?;
                if op != BinaryOp::Eq || column.is_some_and(|prev| prev != idx) {
                    return None;
                }
                column = Some(idx);
                values.push(literal(lit, &schema.field(idx).data_type)?);
            }
            Some((column?, Early(EarlyPredicate::InSet(values))))
        }
        Expr::BinaryExpr { .. } => {
            let (idx, op, lit) = comparison(schema, expr)?;
            let dt = &schema.field(idx).data_type;
            let op = if not { inverse(op, dt)? } else { op };
            if op.is_distinct_comparison() && lit.is_null() {
                return Some((
                    idx,
                    Early(if op == BinaryOp::IsDistinctFrom {
                        EarlyPredicate::IsNotNull
                    } else {
                        EarlyPredicate::IsNull
                    }),
                ));
            }
            let lit = literal(lit, dt)?;
            if op == BinaryOp::IsDistinctFrom {
                return Some((idx, ColumnPredicate::Distinct(lit)));
            }
            let op = if op == BinaryOp::IsNotDistinctFrom {
                BinaryOp::Eq
            } else {
                op
            };
            Some((idx, Early(EarlyPredicate::Cmp { op, lit })))
        }
        Expr::IsNull(value) | Expr::IsNotNull(value) => {
            let is_null = matches!(expr, Expr::IsNull(_)) ^ not;
            Some((
                slot(schema, value)?,
                Early(if is_null {
                    EarlyPredicate::IsNull
                } else {
                    EarlyPredicate::IsNotNull
                }),
            ))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let idx = slot(schema, expr)?;
            let dt = &schema.field(idx).data_type;
            let (Expr::Literal(low), Expr::Literal(high)) = (low.as_ref(), high.as_ref()) else {
                return None;
            };
            let (low, high) = (literal(low, dt)?, literal(high, dt)?);
            Some((
                idx,
                if *negated ^ not {
                    ColumnPredicate::NotBetween(low, high)
                } else {
                    Early(EarlyPredicate::Between { low, high })
                },
            ))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } if !list.is_empty() => {
            let idx = slot(schema, expr)?;
            let dt = &schema.field(idx).data_type;
            // Each distinct exclusion costs one comparison per row. Leave larger
            // sets to the executor's compiled membership matcher.
            const MAX_NOT_IN_VALUES: usize = 8;
            let exclude = *negated ^ not;
            let mut values = Vec::with_capacity(if exclude {
                list.len().min(MAX_NOT_IN_VALUES)
            } else {
                list.len()
            });
            let mut has_null = false;
            for item in list {
                let Expr::Literal(v) = item else { return None };
                if v.is_null() {
                    has_null = true;
                } else {
                    let value = literal(v, dt)?;
                    if exclude {
                        if values.contains(&value) {
                            continue;
                        }
                        if values.len() == MAX_NOT_IN_VALUES {
                            return None;
                        }
                    }
                    values.push(value);
                }
            }
            let pred = if exclude {
                if has_null {
                    Early(EarlyPredicate::InSet(Vec::new()))
                } else {
                    ColumnPredicate::NotIn(values)
                }
            } else {
                Early(EarlyPredicate::InSet(values))
            };
            Some((idx, pred))
        }
        Expr::ScalarFunction { func, args, .. } => string_predicate(schema, *func, args, not),
        _ => None,
    }
}

fn string_predicate(
    schema: &Schema,
    func: ScalarFunc,
    args: &[Expr],
    negated: bool,
) -> Option<(usize, ColumnPredicate)> {
    use ScalarFunc::Contains;
    use ScalarFunc::EndsWith;
    use ScalarFunc::Like;
    use ScalarFunc::Lower;
    use ScalarFunc::StartsWith;
    if !matches!(func, Like | StartsWith | EndsWith | Contains) {
        return None;
    }
    let [input, pattern] = args else { return None };
    // The binder lowers ILIKE to LIKE(LOWER(input), LOWER(pattern)).
    let (input, lower) = match input {
        Expr::ScalarFunction {
            func: Lower, args, ..
        } if args.len() == 1 => (&args[0], true),
        _ => (input, false),
    };
    let idx = slot(schema, input)?;
    if schema.field(idx).data_type != DataType::Utf8 {
        return None;
    }
    let literal = match pattern {
        Expr::Literal(v) => v.clone(),
        Expr::ScalarFunction {
            func: Lower, args, ..
        } if matches!(args.as_slice(), [Expr::Literal(ScalarValue::Utf8(_))]) => {
            FuncRegistry::get().eval_constant_expr(pattern)?
        }
        _ => return None,
    };
    let ScalarValue::Utf8(s) = &literal else {
        return None;
    };
    // A literal substring may itself contain LIKE metacharacters.
    if lower || (func != Like && s.contains(['%', '_'])) {
        return Some((
            idx,
            ColumnPredicate::StringMatch {
                func,
                literal,
                lower,
                negated,
            },
        ));
    }
    let pattern = match func {
        StartsWith => format!("{s}%"),
        EndsWith => format!("%{s}"),
        Contains => format!("%{s}%"),
        _ => s.clone(),
    };
    Some((
        idx,
        ColumnPredicate::Early(if negated {
            EarlyPredicate::NotLike(pattern)
        } else {
            EarlyPredicate::Like(pattern)
        }),
    ))
}

#[cfg(test)]
mod tests {
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::unary;
    use goose_types::Field;

    use super::*;
    use crate::filter::collect_table_early_predicates;

    #[test]
    fn not_in_expands_only_small_distinct_sets() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
        let exclude = |list| Expr::InList {
            expr: Box::new(col("k")),
            list,
            negated: true,
        };
        let small = exclude(vec![lit(1), lit(2)]);
        let tests = collect_table_early_predicates(&schema, &[], &[small]);
        assert_eq!(tests[0].1.len(), 2);
        assert!(tests[0].1.iter().all(|p| matches!(
            p,
            EarlyPredicate::Cmp {
                op: BinaryOp::NotEq,
                ..
            }
        )));
        let repeated = exclude((0..32).map(|i| lit(i % 8)).collect());
        let tests = collect_table_early_predicates(&schema, &[], &[repeated]);
        assert_eq!(tests[0].1.len(), 8);
        let large = exclude((1..=32).map(lit).collect());
        assert!(column_predicate(&schema, &large).is_none());
    }

    #[test]
    fn exact_narrow_literals_are_stored_in_the_column_domain() {
        for (dt, min, max) in [
            (DataType::Int8, -128, 127),
            (DataType::Int16, -32768, 32767),
            (DataType::UInt8, 0, 255),
            (DataType::UInt16, 0, 65535),
            (DataType::UInt32, 0, 4294967295i64),
        ] {
            let schema = Schema::new(vec![Field::new("k", dt.clone(), true)]);
            for value in [
                ScalarValue::Int32(min),
                ScalarValue::Int64(max),
                ScalarValue::UInt64(max as u64),
            ] {
                let expr = binary(lit(value.clone()), BinaryOp::IsNotDistinctFrom, col("k"));
                let tests = collect_table_early_predicates(&schema, &[], &[expr]);
                let EarlyPredicate::Cmp {
                    op: BinaryOp::Eq,
                    lit,
                } = &tests[0].1[0]
                else {
                    panic!()
                };
                assert_eq!(lit.data_type(), dt);
                assert_eq!(lit.as_integer(), value.as_integer());
            }
            for value in [i64::from(min) - 1, max + 1] {
                assert!(column_predicate(&schema, &col("k").eq(lit(value))).is_none());
            }
        }
    }

    #[test]
    fn negation_preserves_membership_nulls_and_float_nan() {
        let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        let values = Vector::from_scalars(
            &DataType::Float64,
            &[
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Float64(3.0),
                ScalarValue::Null(DataType::Float64),
            ],
        )
        .unwrap();
        let select = |expr: &Expr| {
            column_predicate(&schema, expr)
                .unwrap()
                .1
                .select(&values, None)
                .unwrap()
                .iter_selected()
                .collect::<Vec<_>>()
        };
        let not = |e| unary(UnaryOp::Not, e);
        for op in [BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq] {
            assert!(column_predicate(&schema, &not(binary(col("f"), op, lit(5.0_f64)))).is_none());
        }
        assert_eq!(select(&not(col("f").eq(lit(0.0_f64)))), [1, 2]);
        assert_eq!(
            select(&not(Expr::Between {
                expr: Box::new(col("f")),
                low: Box::new(lit(1.0_f64)),
                high: Box::new(lit(5.0_f64)),
                negated: false
            })),
            [0, 1]
        );
        let list = Expr::InList {
            expr: Box::new(col("f")),
            list: vec![lit(0.0_f64), lit(ScalarValue::Null(DataType::Float64))],
            negated: false,
        };
        assert_eq!(select(&list), [0]);
        assert!(select(&not(list.clone())).is_empty());
        assert_eq!(select(&not(not(list))), [0]);
    }
}
