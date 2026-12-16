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
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::binary;
use goose_ir::lit;
use goose_ir::split_conjunction;
use goose_optimizer::test_utils::join;
use goose_optimizer::test_utils::scan;
use goose_optimizer::test_utils::subquery::eliminate_dependent_join;

#[test]
fn binding_equalities_guard_the_original_join_condition() {
    let outer = Expr::OuterColumn {
        id: ColumnId::UNBOUND,
        qualifier: None,
        name: "o".into(),
        data_type: DataType::Int64,
        nullable: true,
        depth: 1,
    };
    // A row from another binding may have o = 0, so the division must wait
    // until the pair is known to share a binding.
    let condition = binary(goose_ir::col("x"), BinaryOp::Div, outer).gt(lit(1i64));
    let inner = join(
        scan("l", &["x"]),
        scan("r", &["y"]),
        JoinType::Left,
        vec![],
        Some(condition),
    );
    let plan = eliminate_dependent_join(scan("outer", &["o"]), inner).unwrap();
    let mut node = &plan;
    while let LogicalPlan::Project { input, .. } = node {
        node = input;
    }
    let LogicalPlan::Join {
        condition: Some(filter),
        ..
    } = node
    else {
        panic!("{}", plan.display_tree())
    };
    let conjuncts = split_conjunction(filter.clone());
    assert_eq!(conjuncts.len(), 2, "{filter}");
    assert!(matches!(
        &conjuncts[0],
        Expr::BinaryExpr {
            op: BinaryOp::IsNotDistinctFrom,
            ..
        }
    ));
    assert!(matches!(
        &conjuncts[1],
        Expr::BinaryExpr {
            op: BinaryOp::Gt,
            ..
        }
    ));
}
