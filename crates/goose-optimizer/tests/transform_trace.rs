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

//! Positive and negative transform-trace snapshot tests, `why-not` diagnostics,
//! per-pass verification linkage, and `WithCtes` algebraic facts rendering.

use goose_ir::ColumnId;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_with_id;
use goose_ir::lit;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::TraceOptions;
use goose_optimizer::VerifyStatus;
use goose_optimizer::trace::display_tree_with_facts;

fn bound_scan(table: &str, cols: &[(u32, &str, DataType, bool)]) -> LogicalPlan {
    let fields = cols
        .iter()
        .map(|(id, name, dt, nullable)| {
            Field::new(*name, dt.clone(), *nullable).with_id(ColumnId(*id))
        })
        .collect();
    LogicalPlan::TableScan(TableScanSpec::new(table, Schema::new(fields)))
}

#[test]
fn positive_equivalence_and_pushdown_trace_snapshot() {
    let left = bound_scan(
        "orders",
        &[
            (1, "o_id", DataType::Int64, false),
            (2, "o_cust", DataType::Int64, true),
            (3, "o_extra", DataType::Utf8, true),
        ],
    );
    let right = bound_scan(
        "customers",
        &[
            (4, "c_id", DataType::Int64, false),
            (5, "c_tier", DataType::Int64, true),
        ],
    );
    let o_cust = col_with_id(ColumnId(2), None, "o_cust", DataType::Int64);
    let c_id = col_with_id(ColumnId(4), None, "c_id", DataType::Int64);
    let c_tier = col_with_id(ColumnId(5), None, "c_tier", DataType::Int64);

    let join_schema = left.schema().merge(&right.schema());
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        join_type: JoinType::Inner,
        on: vec![(o_cust.clone(), c_id.clone())],
        filter: None,
        schema: join_schema,
    };
    let filtered = LogicalPlan::Filter {
        input: Box::new(join),
        predicate: o_cust
            .clone()
            .eq(lit(42_i64))
            .and(c_tier.clone().gt(lit(5_i64))),
    };
    let projected = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![
            col_with_id(ColumnId(1), None, "o_id", DataType::Int64),
            c_id,
        ],
        schema: Schema::new(vec![
            Field::new("o_id", DataType::Int64, false).with_id(ColumnId(1)),
            Field::new("c_id", DataType::Int64, false).with_id(ColumnId(4)),
        ]),
    };

    let options = TraceOptions::default().with_facts(true).with_verify(true);
    let result = Optimizer::new()
        .optimize_with_trace_options(projected, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors(), "unexpected verify failure");
    assert_eq!(result.initial_verify, VerifyStatus::Ok);
    assert_eq!(result.final_verify, VerifyStatus::Ok);

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("== Initial Logical Plan == [verify: ok]"));
    assert!(rendered.contains("EquivalencePropagation (APPLIED) [verify: ok]"));
    assert!(rendered.contains("PredicatePushdown (APPLIED) [verify: ok]"));
    assert!(rendered.contains("facts:"));
    assert!(rendered.contains("== Final Logical Plan == [verify: ok]"));

    insta::assert_snapshot!("positive_equivalence_and_pushdown", rendered);
}

#[test]
fn negative_guard_why_not_left_join_without_unique_key_snapshot() {
    let left = bound_scan("l", &[(1, "k", DataType::Int64, false)]);
    let right = bound_scan(
        "r",
        &[
            (2, "rk", DataType::Int64, true),
            (3, "rv", DataType::Int64, true),
        ],
    );
    let k = col_with_id(ColumnId(1), None, "k", DataType::Int64);
    let rk = col_with_id(ColumnId(2), None, "rk", DataType::Int64);
    let join_schema = left.schema().merge(&right.schema());
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        join_type: JoinType::Left,
        on: vec![(k.clone(), rk)],
        filter: None,
        schema: join_schema,
    };
    let projected = LogicalPlan::Project {
        input: Box::new(join),
        exprs: vec![k],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
        ]),
    };

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("JoinReductions");
    let result = Optimizer::new()
        .optimize_with_trace_options(projected, None, &options)
        .unwrap();
    assert!(!result.has_verify_errors());
    assert!(
        result
            .trace
            .iter()
            .filter(|e| e.rule_name == "JoinReductions")
            .all(|e| !e.changed),
        "JoinReductions must not eliminate a LEFT JOIN without proven uniqueness on right key"
    );

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("JoinReductions (unchanged) -- why-not:"));
    assert!(rendered.contains("no unique keys proven"));

    insta::assert_snapshot!("negative_guard_join_reductions_why_not", rendered);
}

#[test]
fn skipped_rule_is_recorded_with_why_not_and_all_passes() {
    let scan = bound_scan("t", &[(1, "a", DataType::Int64, false)]);
    let a = col_with_id(ColumnId(1), None, "a", DataType::Int64);
    let filtered = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: a.gt(lit(10_i64)),
    };

    let options = TraceOptions::default()
        .with_all_passes(true)
        .with_why_not("PredicatePushdown");
    let result = Optimizer::new()
        .without_rule("PredicatePushdown")
        .optimize_with_trace_options(filtered, None, &options)
        .unwrap();

    let rendered = result.render_trace(&options);
    assert!(
        rendered.contains("PredicatePushdown (skipped) -- why-not: skipped via --without-rule"),
        "expected skipped why-not line:\n{rendered}"
    );
    // Filter remains above TableScan because PredicatePushdown was skipped.
    assert!(matches!(result.plan, LogicalPlan::Filter { .. }));
}

struct CorruptTypeRule;

impl OptimizerRule for CorruptTypeRule {
    fn name(&self) -> &'static str {
        "CorruptTypeRule"
    }

    fn optimize(&self, mut plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let LogicalPlan::Filter { predicate, .. } = &mut plan else {
            return Ok((plan, false));
        };
        // Deliberately write a mismatched stored column type (Utf8 vs Int64) to trigger verifier.
        let bad_col = Expr::Column {
            id: ColumnId(1),
            qualifier: None,
            name: "a".to_owned(),
            data_type: DataType::Utf8,
        };
        *predicate = bad_col.eq(lit(1_i64));
        Ok((plan, true))
    }
}

struct NeverReachedRule;

impl OptimizerRule for NeverReachedRule {
    fn name(&self) -> &'static str {
        "NeverReachedRule"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        Ok((plan, false))
    }
}

#[test]
fn per_pass_verifier_attributes_failure_and_halts_on_first_error() {
    let scan = bound_scan("t", &[(1, "a", DataType::Int64, false)]);
    let a = col_with_id(ColumnId(1), None, "a", DataType::Int64);
    let filtered = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: a.eq(lit(1_i64)),
    };

    let optimizer = Optimizer::with_rules(
        vec![Box::new(CorruptTypeRule), Box::new(NeverReachedRule)],
        2,
    );
    let options = TraceOptions::default()
        .with_all_passes(true)
        .with_verify(true)
        .with_stop_on_verify_error(true);
    let result = optimizer
        .optimize_with_trace_options(filtered, None, &options)
        .unwrap();

    assert!(result.has_verify_errors());
    let (offending, msg) = result.first_verify_error().expect("verify error expected");
    assert_eq!(offending, "CorruptTypeRule");
    assert!(!msg.is_empty());
    assert_eq!(
        result.trace.len(),
        1,
        "stop_on_verify_error must halt before NeverReachedRule"
    );

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("CorruptTypeRule (APPLIED) [verify: ERROR:"));
    assert!(!rendered.contains("NeverReachedRule"));
}

#[test]
fn with_ctes_facts_tree_renders_and_propagates_cte_properties() {
    let scan = bound_scan("t", &[(1, "x", DataType::Int64, true)]);
    let x = col_with_id(ColumnId(1), None, "x", DataType::Int64);
    let cte_plan = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: x.eq(lit(7_i64)),
    };
    let consumer_schema = Schema::new(vec![
        Field::new("x", DataType::Int64, true).with_id(ColumnId(2)),
    ]);
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 99,
            plan: cte_plan,
            materialized: false,
        }],
        body: Box::new(LogicalPlan::CteRef {
            id: 99,
            schema: consumer_schema,
        }),
    };

    let tree = display_tree_with_facts(&plan);
    assert!(tree.contains("WithCtes"), "{tree}");
    assert!(tree.contains("├─ CTE 1:"), "{tree}");
    assert!(tree.contains("└─ Body:"), "{tree}");
    assert!(tree.contains("const={x=7}"), "{tree}");
    assert!(tree.contains("not_null=[x]"), "{tree}");
}
