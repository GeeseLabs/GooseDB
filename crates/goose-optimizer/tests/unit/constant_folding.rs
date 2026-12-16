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
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::col;
use goose_optimizer::test_utils::constant_folding::*;

fn lit_str(s: &str) -> Expr {
    Expr::Literal(ScalarValue::Utf8(s.into()))
}

fn lit_i32(v: i32) -> Expr {
    Expr::Literal(ScalarValue::Int32(v))
}

fn fold(expr: Expr, schema: &Schema) -> Expr {
    simplify(expr, schema, true).unwrap().data
}

#[test]
fn folding_preserves_short_circuit_errors_and_signed_zero() {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("x", DataType::Float64, true),
    ]);
    let a = goose_ir::col_typed(None, "a", DataType::Int64);
    let x = goose_ir::col_typed(None, "x", DataType::Float64);
    let falsy = || Expr::Literal(ScalarValue::Boolean(false));
    let truthy = || Expr::Literal(ScalarValue::Boolean(true));

    // `1 / a > 1` runs before the FALSE on its right, so its error must remain.
    let ratio = goose_ir::binary(lit_i32(1), BinaryOp::Div, a.clone()).gt(lit_i32(1));
    for kept in [ratio.clone().and(falsy()), ratio.clone().or(truthy())] {
        assert_eq!(fold(kept.clone(), &schema), kept);
    }
    assert_eq!(fold(falsy().and(ratio.clone()), &schema), falsy());
    assert_eq!(fold(truthy().or(ratio), &schema), truthy());
    assert_eq!(
        fold(a.clone().gt(lit_i32(0)).and(falsy()), &schema),
        falsy()
    );

    // `-0.0 + 0` is `+0.0`; subtraction and multiplication keep the operand.
    let zero = Expr::Literal(ScalarValue::Int64(0));
    let one = Expr::Literal(ScalarValue::Int64(1));
    for sum in [x.clone() + zero.clone(), zero.clone() + x.clone()] {
        assert_eq!(fold(sum.clone(), &schema), sum);
    }
    assert_eq!(fold(x.clone() - zero, &schema), x);
    assert_eq!(fold(x.clone() * one, &schema), x);
    assert_eq!(
        fold(a.clone() + Expr::Literal(ScalarValue::Int64(0)), &schema),
        a
    );
}

#[test]
fn folds_literal_in_list_with_three_valued_null_semantics() {
    let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
    let null_str = Expr::Literal(ScalarValue::Null(DataType::Utf8));
    let null_i32 = Expr::Literal(ScalarValue::Null(DataType::Int32));

    // 1. Literal hit & miss (IN / NOT IN).
    assert_eq!(
        fold(
            Expr::InList {
                expr: Box::new(lit_str("s")),
                list: vec![lit_str("s"), lit_str("w")],
                negated: false,
            },
            &schema,
        ),
        Expr::Literal(ScalarValue::Boolean(true))
    );
    assert_eq!(
        fold(
            Expr::InList {
                expr: Box::new(lit_str("x")),
                list: vec![lit_str("s"), lit_str("w")],
                negated: false,
            },
            &schema,
        ),
        Expr::Literal(ScalarValue::Boolean(false))
    );
    assert_eq!(
        fold(
            Expr::InList {
                expr: Box::new(lit_str("s")),
                list: vec![lit_str("s"), lit_str("w")],
                negated: true,
            },
            &schema,
        ),
        Expr::Literal(ScalarValue::Boolean(false))
    );
    assert_eq!(
        fold(
            Expr::InList {
                expr: Box::new(lit_str("x")),
                list: vec![lit_str("s"), lit_str("w")],
                negated: true,
            },
            &schema,
        ),
        Expr::Literal(ScalarValue::Boolean(true))
    );

    // 2. NULL lhs -> NULL for both IN and NOT IN.
    for negated in [false, true] {
        assert_eq!(
            fold(
                Expr::InList {
                    expr: Box::new(null_str.clone()),
                    list: vec![lit_str("s"), lit_str("w")],
                    negated,
                },
                &schema,
            ),
            Expr::Literal(ScalarValue::Null(DataType::Boolean))
        );
    }

    // 3. List containing NULL: miss -> NULL (for both IN and NOT IN); hit -> true/false.
    for negated in [false, true] {
        assert_eq!(
            fold(
                Expr::InList {
                    expr: Box::new(lit_i32(3)),
                    list: vec![lit_i32(1), null_i32.clone()],
                    negated,
                },
                &schema,
            ),
            Expr::Literal(ScalarValue::Null(DataType::Boolean))
        );
    }
    assert_eq!(
        fold(
            Expr::InList {
                expr: Box::new(lit_i32(1)),
                list: vec![lit_i32(1), null_i32.clone()],
                negated: false,
            },
            &schema,
        ),
        Expr::Literal(ScalarValue::Boolean(true))
    );
    assert_eq!(
        fold(
            Expr::InList {
                expr: Box::new(lit_i32(1)),
                list: vec![lit_i32(1), null_i32],
                negated: true,
            },
            &schema,
        ),
        Expr::Literal(ScalarValue::Boolean(false))
    );

    // 4. Composes with boolean identity (`x > 0 AND ('s' IN ('s', 'w'))` -> `x > 0`), while
    //    non-literal lhs is left untouched.
    let pred = col("x").gt(lit_i32(0)).and(Expr::InList {
        expr: Box::new(lit_str("s")),
        list: vec![lit_str("s"), lit_str("w")],
        negated: false,
    });
    assert_eq!(fold(pred, &schema), col("x").gt(lit_i32(0)));

    let col_in = Expr::InList {
        expr: Box::new(col("x")),
        list: vec![lit_i32(1), lit_i32(2)],
        negated: false,
    };
    assert_eq!(fold(col_in.clone(), &schema), col_in);
}

#[test]
fn invert_predicates_including_ordered_floats() {
    let schema = Schema::new(vec![
        Field::new("x", DataType::Int32, true),
        Field::new("f", DataType::Float64, true),
    ]);
    let not = |e| goose_ir::unary(UnaryOp::Not, e);
    let x = col("x");
    let a = x.clone().gt(lit_i32(3));
    let b = Expr::IsNull(Box::new(x.clone()));
    let na = x.clone().lte(lit_i32(3));
    let nb = Expr::IsNotNull(Box::new(x.clone()));
    assert_eq!(
        fold(not(a.clone().or(b.clone())), &schema),
        na.clone().and(nb.clone())
    );
    assert_eq!(fold(not(a.and(b.clone())), &schema), na.or(nb.clone()));
    assert_eq!(fold(not(nb), &schema), b);
    for (op, inv) in [
        (BinaryOp::Eq, BinaryOp::NotEq),
        (BinaryOp::IsDistinctFrom, BinaryOp::IsNotDistinctFrom),
        (BinaryOp::Lt, BinaryOp::GtEq),
    ] {
        let make = |op| goose_ir::binary(x.clone(), op, lit_i32(3));
        assert_eq!(fold(not(make(op)), &schema), make(inv));
        assert_eq!(fold(not(make(inv)), &schema), make(op));
    }
    let ordered = not(col("f").gt(goose_ir::lit(5.0)));
    assert_eq!(fold(ordered, &schema), col("f").lte(goose_ir::lit(5.0)));
    let membership = |negated| Expr::InList {
        expr: Box::new(x.clone()),
        list: vec![lit_i32(1)],
        negated,
    };
    let between = |negated| Expr::Between {
        expr: Box::new(x.clone()),
        low: Box::new(lit_i32(1)),
        high: Box::new(lit_i32(3)),
        negated,
    };
    assert_eq!(fold(not(membership(true)), &schema), membership(false));
    assert_eq!(fold(not(between(false)), &schema), between(true));
}

#[test]
fn unreachable_arms_preserve_result_type_and_earlier_guards() {
    let schema = Schema::new(vec![Field::new("x", DataType::Int32, true)]);
    let null = Expr::Literal(ScalarValue::Null(DataType::Int32));
    let case = |when_then, else_expr| Expr::Case {
        operand: None,
        when_then,
        else_expr,
        data_type: DataType::Int32,
    };
    let false_arm = (goose_ir::lit(false), lit_i32(9));
    let true_arm = (goose_ir::lit(true), col("x"));
    let unknown = (
        Expr::Literal(ScalarValue::Null(DataType::Boolean)),
        lit_i32(2),
    );
    assert_eq!(
        fold(case(vec![false_arm.clone(), unknown], None), &schema),
        null
    );
    assert_eq!(
        fold(case(vec![false_arm, true_arm.clone()], None), &schema),
        col("x")
    );
    let guard = (col("x").eq(lit_i32(1)), lit_i32(3));
    assert_eq!(
        fold(
            case(vec![guard.clone(), true_arm], Some(Box::new(lit_i32(4)))),
            &schema
        ),
        case(vec![guard], Some(Box::new(col("x"))))
    );
    let coalesce = |args| Expr::ScalarFunction {
        func: ScalarFunc::Coalesce,
        args,
        data_type: DataType::Int32,
    };
    assert_eq!(
        fold(coalesce(vec![null.clone(), col("x")]), &schema),
        col("x")
    );
    assert_eq!(
        fold(
            coalesce(vec![null, col("x"), lit_i32(8), lit_i32(1) / col("x")]),
            &schema
        ),
        coalesce(vec![col("x"), lit_i32(8)])
    );
}
