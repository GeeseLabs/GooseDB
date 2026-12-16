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

use goose_function::FuncRegistry;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::col_ref;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::transform_expr_up;
use goose_ir::unary;
use goose_optimizer::OptimizerRule;
use goose_optimizer::test_utils::filter_merge::*;
use goose_optimizer::test_utils::project;
use goose_optimizer::test_utils::scan;

#[test]
fn singleton_range_keeps_its_qualified_slot() {
    let field = |q: &str| goose_ir::Field::new("x", DataType::Int64, false).with_qualifier(q);
    let x = goose_ir::qualified_col("r", "x");
    let pred = x.clone().gte(lit(3i64)).and(x.clone().lte(lit(3i64)));
    let schema = Schema::new(vec![field("l"), field("r")]);
    assert_eq!(simplify(&pred, &schema), Some(x.eq(lit(3i64))));
    let ambiguous = Schema::new(vec![field("r"), field("r")]);
    assert_eq!(simplify(&pred, &ambiguous), None);
}

#[test]
fn filter_truth_sets() {
    let input = scan("t", &["x"]);
    let schema = input.schema();
    let x = col_ref(schema.field(0));
    let five = lit(5i64);
    let gt = x.clone().gt(five.clone());
    let list = |n| Expr::InList {
        expr: Box::new(x.clone()),
        list: (1i64..=n).map(lit).collect(),
        negated: false,
    };
    let contradiction = gt.clone().and(x.clone().lt(lit(3i64)));
    for pred in [
        contradiction.clone(),
        x.clone().eq(five.clone()).and(x.clone().eq(lit(2i64))),
        is_null(x.clone()).and(gt.clone()),
    ] {
        let filter = LogicalPlan::Filter {
            input: Box::new(input.clone()),
            predicate: pred,
        };
        assert!(FilterMerge.optimize(filter).unwrap().0.is_empty_values());
    }
    let eq = x.clone().eq(five.clone());
    let weaker = x.clone().gt(lit(2i64));
    for (pred, expected) in [
        (
            x.clone().gte(five.clone()).and(x.clone().lte(five)),
            eq.clone(),
        ),
        (x.clone().gt(lit(4i64)).and(x.clone().lt(lit(6i64))), eq),
        (list(3).and(weaker.clone()), x.clone().eq(lit(3i64))),
        (list(2).and(x.clone().lt(lit(10i64))), list(2)),
        (gt.clone().and(weaker.clone()), gt.clone()),
        (gt.or(weaker.clone()), weaker),
    ] {
        assert_eq!(simplify(&pred, &schema), Some(expected));
    }
    let neg = unary(UnaryOp::Not, contradiction.clone());
    assert!(simplify(&neg, &schema).is_none());
    let on_null = transform_expr_up(neg.clone(), &mut |e| {
        Ok(if matches!(e, Expr::Column { .. }) {
            Transformed::yes(Expr::Literal(ScalarValue::Null(DataType::Int64)))
        } else {
            Transformed::no(e)
        })
    })
    .unwrap();
    assert_eq!(
        FuncRegistry::get().eval_constant_expr(&on_null.data),
        Some(ScalarValue::Null(DataType::Boolean))
    );
    let case = Expr::Case {
        operand: None,
        when_then: vec![(neg.clone(), lit(true))],
        else_expr: Some(Box::new(lit(false))),
        data_type: DataType::Boolean,
    };
    let plan = project(input, vec![contradiction, neg, case]);
    assert!(!FilterMerge.optimize(plan).unwrap().1);
}

#[test]
fn signed_zero_and_nan() {
    let schema = Schema::new(vec![goose_ir::Field::new("x", DataType::Float64, true)]);
    let x = col_ref(schema.field(0));
    let zero = x.clone().gte(lit(-0.0f64)).and(x.clone().lte(lit(0.0f64)));
    assert!(simplify(&zero, &schema).is_none());
    let nan = x.clone().gt(lit(f64::INFINITY)).and(x.eq(lit(f64::NAN)));
    assert_ne!(simplify(&nan, &schema), Some(lit(false)));
}
