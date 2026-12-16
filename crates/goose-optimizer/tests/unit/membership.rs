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

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_optimizer::test_utils::membership::*;
#[test]
fn selective_inner_moves_below_membership_and_preserves_column_order() {
    let scan = |key: &str| {
        LogicalPlan::TableScan(TableScanSpec::new(
            key,
            Schema::new(vec![Field::new(key, DataType::Int64, true)]),
        ))
    };
    for ty in [JoinType::LeftSemi, JoinType::LeftAnti] {
        let left = scan("ak");
        let preserved = left.schema();
        let member = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(if ty == JoinType::LeftAnti {
                LogicalPlan::Filter {
                    input: Box::new(scan("bk")),
                    predicate: col("bk").eq(lit(1i64)),
                }
            } else {
                scan("bk")
            }),
            condition: Some(col("ak").eq(col("bk"))),
            kind: goose_ir::JoinKind::Regular(ty),
            schema: preserved,
        };
        let dim = LogicalPlan::Filter {
            input: Box::new(scan("ck")),
            predicate: col("ck").eq(lit(1i64)),
        };
        let schema = dim.schema().merge(&member.schema());
        let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
            left: Box::new(dim),
            right: Box::new(member),
            condition: Some(col("ck").eq(col("ak"))),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            schema: schema.clone(),
        });
        let commuted = commute(&plan, None).unwrap();
        let LogicalPlan::Project { input, exprs, .. } = &commuted else {
            panic!("expected original output order")
        };
        assert_eq!(
            exprs.iter().map(ToString::to_string).collect::<Vec<_>>(),
            vec!["ck", "ak"]
        );
        let LogicalPlan::Join {
            left,
            right: member_right,
            condition,
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } = input.as_ref()
        else {
            panic!("expected membership join")
        };
        assert!(
            place(
                &LogicalPlan::Join {
                    left: left.clone(),
                    right: member_right.clone(),
                    kind: goose_ir::JoinKind::Regular(ty),
                    condition: condition.clone(),
                    schema: left.schema()
                },
                None
            )
            .is_none()
        );
        assert_eq!(*join_type, ty);
        let (on, _) = goose_optimizer::test_utils::bindings::split_join_condition_infallible(
            condition.as_ref(),
            &left.schema_ref(),
            &member_right.schema_ref(),
        );
        assert_eq!(on.len(), 1);
        assert_eq!(on[0].0.to_string(), "ak");
        assert_eq!(on[0].1.to_string(), "bk");
        assert!(matches!(
            left.as_ref(),
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                ..
            }
        ));
    }
}

#[test]
fn adjacent_membership_orders_more_selective_first_without_oscillating() {
    use goose_ir::BinaryOp;

    let stats = goose_optimizer::test_utils::MockStats::rows([
        ("probe", 10_000),
        ("wide", 10_000),
        ("narrow", 500),
    ])
    .with_ndvs([
        ("probe", "k", 10_000),
        ("wide", "k", 10_000),
        ("narrow", "k", 500),
    ]);
    let probe = goose_optimizer::test_utils::scan("probe", &["k", "px"]);
    let wide = goose_optimizer::test_utils::scan("wide", &["k", "wx"]);
    let narrow = goose_optimizer::test_utils::scan("narrow", &["k", "nx"]);
    let neq = |col_name: &str| {
        Some(Expr::BinaryExpr {
            left: Box::new(col(col_name)),
            op: BinaryOp::NotEq,
            right: Box::new(col("px")),
            data_type: DataType::Boolean,
        })
    };
    let plan = LogicalPlan::Join {
        left: Box::new(LogicalPlan::Join {
            left: Box::new(probe.clone()),
            right: Box::new(wide.clone()),
            condition: goose_ir::join_condition(
                vec![(
                    col_ref(probe.schema().field(0)),
                    col_ref(wide.schema().field(0)),
                )],
                neq("wx"),
            ),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
            schema: probe.schema(),
        }),
        right: Box::new(narrow.clone()),
        condition: goose_ir::join_condition(
            vec![(
                col_ref(probe.schema().field(0)),
                col_ref(narrow.schema().field(0)),
            )],
            neq("nx"),
        ),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        schema: probe.schema(),
    };
    let ordered = place(&plan, Some(&stats)).unwrap();
    let LogicalPlan::Join { left, .. } = &ordered else {
        panic!("expected outer join");
    };
    let LogicalPlan::Join { right, .. } = left.as_ref() else {
        panic!("expected inner join");
    };
    assert!(matches!(right.as_ref(), LogicalPlan::TableScan(s) if s.table_name == "narrow"));
    assert!(place(&ordered, Some(&stats)).is_none());

    // Mixed or unfiltered adjacent membership joins stay in place.
    let mixed = LogicalPlan::Join {
        left: Box::new(LogicalPlan::Join {
            left: Box::new(probe.clone()),
            right: Box::new(wide.clone()),
            condition: goose_ir::join_condition(
                vec![(
                    col_ref(probe.schema().field(0)),
                    col_ref(wide.schema().field(0)),
                )],
                neq("wx"),
            ),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
            schema: probe.schema(),
        }),
        right: Box::new(narrow.clone()),
        condition: Some(col_ref(probe.schema().field(0)).eq(col_ref(narrow.schema().field(0)))),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        schema: probe.schema(),
    };
    assert!(place(&mixed, Some(&stats)).is_none());
    let unfiltered = LogicalPlan::Join {
        left: Box::new(LogicalPlan::Join {
            left: Box::new(probe.clone()),
            right: Box::new(wide.clone()),
            condition: Some(col_ref(probe.schema().field(0)).eq(col_ref(wide.schema().field(0)))),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
            schema: probe.schema(),
        }),
        right: Box::new(narrow.clone()),
        condition: Some(col_ref(probe.schema().field(0)).eq(col_ref(narrow.schema().field(0)))),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        schema: probe.schema(),
    };
    assert!(place(&unfiltered, Some(&stats)).is_none());

    // Fallible residual filter blocks reordering.
    let div_filter = Some(Expr::BinaryExpr {
        left: Box::new(Expr::BinaryExpr {
            left: Box::new(col("nx")),
            op: BinaryOp::Div,
            right: Box::new(col("px")),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Gt,
        right: Box::new(lit(0i64)),
        data_type: DataType::Boolean,
    });
    let fallible = LogicalPlan::Join {
        left: Box::new(LogicalPlan::Join {
            left: Box::new(probe.clone()),
            right: Box::new(wide.clone()),
            condition: goose_ir::join_condition(
                vec![(
                    col_ref(probe.schema().field(0)),
                    col_ref(wide.schema().field(0)),
                )],
                neq("wx"),
            ),
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
            schema: probe.schema(),
        }),
        right: Box::new(narrow.clone()),
        condition: goose_ir::join_condition(
            vec![(
                col_ref(probe.schema().field(0)),
                col_ref(narrow.schema().field(0)),
            )],
            div_filter,
        ),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        schema: probe.schema(),
    };
    assert!(place(&fallible, Some(&stats)).is_none());
}
