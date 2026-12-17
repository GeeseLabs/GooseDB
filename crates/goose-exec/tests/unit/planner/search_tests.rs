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

//! Unit and execution-parity tests for the `PHY-6b` `PlanMemo`-backed physical
//! search engine (`search.rs`), `OrderReq` elision, `Union` branch coordination,
//! zero-stacking enforcers, and structured `PhysicalPlannerTrace`.

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::Coordinator;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_exec::planner::PhysicalSearchEngine;
use goose_exec::planner::RequiredProps;
use goose_exec::planner::prop_model::DeliveredDist;
use goose_exec::planner::prop_model::derive_delivered;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::memo::PlanMemo;
use goose_ir::next_column_id;
use goose_ir::test_support::bind_test_plan;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::size::PlanSizer;

fn bound_field(name: &str, dt: DataType) -> (Field, ColumnId) {
    let id = next_column_id();
    (Field::new(name, dt, true).with_id(id), id)
}

fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
        .collect()
}

fn mem_table(
    name: &str,
    col_names: &[&str],
    cols: Vec<Vec<i64>>,
) -> (Schema, Arc<dyn TableSource>) {
    let fields: Vec<Field> = col_names
        .iter()
        .map(|n| Field::new(*n, DataType::Int64, false).with_id(next_column_id()))
        .collect();
    let schema = Schema::new(fields);
    let vectors: Vec<Vector> = cols
        .into_iter()
        .map(|vals| {
            let scalars: Vec<ScalarValue> = vals.into_iter().map(ScalarValue::Int64).collect();
            Vector::from_scalars(&DataType::Int64, &scalars).unwrap()
        })
        .collect();
    let batch = RowVector::new(Arc::new(schema.clone()), vectors).unwrap();
    let src = Arc::new(MemoryTableSource::new(name, schema.clone(), vec![batch]));
    (schema, src)
}

#[test]
fn memo_caches_large_inline_values_and_deep_trees_without_cloning() {
    let cfg = ExecutionConfig::default();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // 1. Large inline Values (> 64 KiB payload) are cached by O(1) PlanId without copying.
    let (f_v, _) = bound_field("v", DataType::Utf8);
    let big_schema = Schema::new(vec![f_v]);
    let big_values = LogicalPlan::Values {
        schema: big_schema.clone(),
        rows: vec![vec![ScalarValue::Utf8("x".repeat(70_000))]],
    };
    let dup_union = LogicalPlan::Union {
        inputs: vec![big_values.clone(), big_values],
        schema: big_schema,
    };
    let mut memo = PlanMemo::new();
    let (_, trace) = planner
        .plan_with_memo_and_trace(&dup_union, &mut memo, 1)
        .unwrap();
    assert!(
        trace.cache_hits >= 1,
        "expected O(1) PlanId cache hit on duplicate 70 KiB Values branch:\n{trace}"
    );

    // 2. Large > 128-node subtree is also cached by PlanId (no 128-node cloning cutoff).
    let (f_k, _) = bound_field("k", DataType::Int64);
    let k_schema = Schema::new(vec![f_k.clone()]);
    let make_leaf = |n: i64| LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Values {
            schema: k_schema.clone(),
            rows: vec![vec![ScalarValue::Int64(n)]],
        }),
        predicate: binary(col_ref(&f_k), BinaryOp::GtEq, lit(0i64)),
    };
    let large_subtree = LogicalPlan::Union {
        inputs: (0..70).map(make_leaf).collect(), // 141 nodes (> 128-node legacy cutoff)
        schema: k_schema.clone(),
    };
    let dup_large = LogicalPlan::Union {
        inputs: vec![large_subtree.clone(), large_subtree],
        schema: k_schema,
    };
    let (_, large_trace) = planner.plan_with_trace(&dup_large, 1).unwrap();
    assert!(
        large_trace.cache_hits >= 1,
        "expected PlanId cache hit on duplicate 141-node subtree:\n{large_trace}"
    );
}

#[test]
fn search_budget_falls_back_deterministically_and_records_trace() {
    let cfg = ExecutionConfig::default();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    let (f_k, _) = bound_field("k", DataType::Int64);
    let schema = Schema::new(vec![f_k.clone()]);
    let branch = |n: usize| LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(LogicalPlan::Values {
                schema: schema.clone(),
                rows: vec![
                    vec![ScalarValue::Int64(30)],
                    vec![ScalarValue::Int64(10)],
                    vec![ScalarValue::Int64(20)],
                ],
            }),
            exprs: vec![SortExpr::new(col_ref(&f_k), true, false)],
        }),
        skip: 0,
        fetch: Some(n),
    };
    let query = LogicalPlan::Union {
        inputs: vec![branch(1), branch(2), branch(3), branch(2)],
        schema,
    };

    let run_budgeted = |budget: usize| {
        let mut memo = PlanMemo::new();
        let mut sizes = PlanSizer::new(&catalog);
        let mut engine = PhysicalSearchEngine::new(&planner, &mut memo, &mut sizes, 1, true)
            .with_max_states(budget);
        let winner = engine
            .optimize_root(&query, &RequiredProps::any(1))
            .unwrap();
        let stats = engine.stats();
        let trace = engine.into_trace().unwrap();
        ((*winner.plan).clone(), stats, trace)
    };

    let (plan1, stats1, trace1) = run_budgeted(2);
    let (plan2, stats2, trace2) = run_budgeted(2);
    assert_eq!(plan1.display_tree(), plan2.display_tree());
    assert_eq!(trace1.to_string(), trace2.to_string());
    assert_eq!(stats1, stats2);
    assert!(
        stats1.budget_fallbacks >= 1,
        "expected budget fallback when max_states=2"
    );
    assert!(
        trace1.to_string().contains("GreedyFallback"),
        "expected GreedyFallback in trace:\n{trace1}"
    );
    let (batches, _) = Coordinator::execute(&plan1, &cfg, &catalog).unwrap();
    let rows = collect_rows(&batches);
    assert_eq!(rows.len(), 1 + 2 + 3 + 2);
}

#[test]
fn order_req_elides_redundant_sort_over_unpartitioned_window_and_project_filter() {
    let (t_schema, t_src) = mem_table(
        "t",
        &["a", "b"],
        vec![vec![30, 10, 20, 10], vec![1, 2, 3, 4]],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([("t".into(), t_src)]);
    let f_a = t_schema.field(0).clone();
    let f_b = t_schema.field(1).clone();
    let (f_rn, _) = bound_field("rn", DataType::Int64);
    let win_schema = Schema::new(vec![f_a.clone(), f_b.clone(), f_rn.clone()]);
    let window_expr = WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![],
        order_by: vec![SortExpr::new(col_ref(&f_a), true, false)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
    };

    // Window(ORDER BY a ASC) -> Filter(b > 1) -> Project(a AS x, rn) -> Sort(x ASC)
    let (f_x, _) = bound_field("x", DataType::Int64);
    let (f_out_rn, _) = bound_field("out_rn", DataType::Int64);
    let proj_schema = Schema::new(vec![f_x.clone(), f_out_rn.clone()]);
    let logical = LogicalPlan::Sort {
        input: Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Window {
                    input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", t_schema))),
                    window_exprs: vec![window_expr],
                    partition_limit: None,
                    schema: win_schema,
                }),
                predicate: binary(col_ref(&f_b), BinaryOp::Gt, lit(1i64)),
            }),
            exprs: vec![col_ref(&f_a), col_ref(&f_rn)],
            schema: proj_schema,
        }),
        exprs: vec![SortExpr::new(col_ref(&f_x), true, false)],
    };

    for workers in [1usize, 4] {
        let cfg = if workers == 1 {
            ExecutionConfig::default()
        } else {
            ExecutionConfig::default().with_execution_mode(ExecutionMode::DistributedInProcess {
                num_workers: workers,
            })
        };
        let planner = PhysicalPlanner::new(&cfg, &catalog);
        let (plan, trace) = planner.plan_with_trace(&logical, workers).unwrap();
        let tree = plan.display_tree();
        assert!(
            !tree.contains("SortExec"),
            "workers={workers} should elide redundant SortExec above unpartitioned Window:\n{tree}\n{trace}"
        );
        assert!(
            trace.to_string().contains("Sort(Elided)"),
            "expected Sort(Elided) in trace:\n{trace}"
        );
        plan.verify_for_workers(workers).unwrap();

        let (batches, _) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
        let rows = collect_rows(&batches);
        assert_eq!(rows.len(), 3);
        let a_vals: Vec<i64> = rows
            .iter()
            .map(|r| match r[0] {
                ScalarValue::Int64(v) => v,
                _ => panic!("expected Int64"),
            })
            .collect();
        assert_eq!(a_vals, vec![10, 10, 20]);
    }
}

#[test]
fn order_req_elides_sort_for_single_row_infallible_but_preserves_fallible_error() {
    let cfg = ExecutionConfig::default();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    let (f_x, _) = bound_field("x", DataType::Int64);
    let schema = Schema::new(vec![f_x.clone()]);
    let one_zero = LogicalPlan::Values {
        schema: schema.clone(),
        rows: vec![vec![ScalarValue::Int64(0)]],
    };

    // Infallible sort key over 1-row Values -> SortExec is elided.
    let infallible_sort = LogicalPlan::Sort {
        input: Box::new(one_zero.clone()),
        exprs: vec![SortExpr::new(col_ref(&f_x), true, false)],
    };
    let plan_ok = planner.plan(&infallible_sort).unwrap();
    assert!(
        !plan_ok.display_tree().contains("SortExec"),
        "expected SortExec elided on 1-row Values:\n{}",
        plan_ok.display_tree()
    );

    // Fallible sort key `1 / x` over 1-row Values with x=0 -> MUST keep SortExec so
    // division by zero is still raised at runtime.
    let fallible_sort = LogicalPlan::Sort {
        input: Box::new(one_zero),
        exprs: vec![SortExpr::new(
            binary(lit(1i64), BinaryOp::IntDiv, col_ref(&f_x)),
            true,
            false,
        )],
    };
    let plan_err = planner.plan(&fallible_sort).unwrap();
    assert!(
        plan_err.display_tree().contains("SortExec"),
        "expected SortExec retained for fallible key on 1-row Values:\n{}",
        plan_err.display_tree()
    );
    assert!(Coordinator::execute(&plan_err, &cfg, &catalog).is_err());
}

#[test]
fn union_branch_coordination_compares_aligned_branches_vs_post_union_exchange() {
    // Branch 1: large grouped table (1000 rows) naturally hash-partitioned on k1 when
    // requested; Branch 2: tiny table (2 rows). Under Window(PARTITION BY k),
    // AlignedBranches aligns only the tiny branch (avoiding shuffling the large branch),
    // whereas two plain scans pick LocalOptimal (1 post-union exchange instead of 2).
    let big_k: Vec<i64> = (0..1000).collect();
    let big_v: Vec<i64> = (0..1000).map(|i| i * 2).collect();
    let (big_schema, big_src) = mem_table("big", &["k", "v"], vec![big_k, big_v]);
    let (tiny_schema, tiny_src) = mem_table("tiny", &["k", "v"], vec![vec![1, 2], vec![10, 20]]);
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("big".into(), big_src), ("tiny".into(), tiny_src)]);

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // Case A: Union of two plain scans under Window(PARTITION BY k) -> LocalOptimal wins
    // (1 single ShuffleExchangeExec above Union instead of 2 below Union).
    let (u_k, _) = bound_field("k", DataType::Int64);
    let (u_v, _) = bound_field("v", DataType::Int64);
    let u_schema = Schema::new(vec![u_k.clone(), u_v.clone()]);
    let (f_rn, _) = bound_field("rn", DataType::Int64);
    let win_schema = Schema::new(vec![u_k.clone(), u_v.clone(), f_rn]);
    let scan_union_win = bind_test_plan(LogicalPlan::Window {
        input: Box::new(LogicalPlan::Union {
            inputs: vec![
                LogicalPlan::TableScan(TableScanSpec::new("big", big_schema.clone())),
                LogicalPlan::TableScan(TableScanSpec::new("tiny", tiny_schema.clone())),
            ],
            schema: u_schema.clone(),
        }),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col_ref(&u_k)],
            order_by: vec![SortExpr::new(col_ref(&u_v), true, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
        }],
        partition_limit: None,
        schema: win_schema.clone(),
    });
    let (scan_plan, scan_trace) = planner.plan_with_trace(&scan_union_win, 4).unwrap();
    let scan_tree = scan_plan.display_tree();
    assert_eq!(
        scan_tree.matches("ShuffleExchangeExec: Hash").count(),
        1,
        "two plain scans under Union should emit 1 post-union shuffle:\n{scan_tree}\n{scan_trace}"
    );
    scan_plan.verify_for_workers(4).unwrap();

    // Case B: Branch 1 is already Hash-partitioned by Aggregate(GROUP BY k, v) (which
    // naturally aligns on k when requested) and Branch 2 is a tiny scan.
    let big_agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "big",
            big_schema.clone(),
        ))),
        group_exprs: vec![col_ref(big_schema.field(0)), col_ref(big_schema.field(1))],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: big_schema.clone(),
    };
    let asym_union_win = bind_test_plan(LogicalPlan::Window {
        input: Box::new(LogicalPlan::Union {
            inputs: vec![
                big_agg,
                LogicalPlan::TableScan(TableScanSpec::new("tiny", tiny_schema)),
            ],
            schema: u_schema,
        }),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col_ref(&u_k)],
            order_by: vec![SortExpr::new(col_ref(&u_v), true, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
        }],
        partition_limit: None,
        schema: win_schema,
    });
    let (asym_plan, asym_trace) = planner.plan_with_trace(&asym_union_win, 4).unwrap();
    asym_plan.verify_for_workers(4).unwrap();
    assert!(
        asym_trace.to_string().contains("Union(AlignedBranches)"),
        "expected Union(AlignedBranches) evaluated in trace:\n{asym_trace}"
    );

    // Execute both local (1w) and distributed (4w) and verify exact row parity.
    let local_cfg = ExecutionConfig::default();
    let local_plan = PhysicalPlanner::new(&local_cfg, &catalog)
        .plan(&asym_union_win)
        .unwrap();
    let mut local_rows = collect_rows(
        &Coordinator::execute(&local_plan, &local_cfg, &catalog)
            .unwrap()
            .0,
    );
    let mut dist_rows = collect_rows(&Coordinator::execute(&asym_plan, &cfg, &catalog).unwrap().0);
    local_rows.sort();
    dist_rows.sort();
    assert_eq!(local_rows, dist_rows);
    assert_eq!(dist_rows.len(), 1002);
}

#[test]
fn plan_with_memo_reuses_caller_memo_and_never_stacks_hash_exchanges() {
    let (schema, src) = mem_table(
        "t",
        &["a", "b"],
        vec![vec![1, 2, 3, 4], vec![10, 20, 30, 40]],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([("t".into(), src)]);
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    let (f_rn, _) = bound_field("rn", DataType::Int64);
    let win_schema = Schema::new(vec![schema.field(0).clone(), schema.field(1).clone(), f_rn]);
    let logical = LogicalPlan::Window {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            schema.clone(),
        ))),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col_ref(schema.field(0))],
            order_by: vec![SortExpr::new(col_ref(schema.field(1)), true, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
        }],
        partition_limit: None,
        schema: win_schema,
    };

    let mut memo = PlanMemo::new();
    let pre_id = memo.intern(&logical);
    let (plan, trace) = planner
        .plan_with_memo_and_trace(&logical, &mut memo, 4)
        .unwrap();
    assert_eq!(memo.intern(&logical), pre_id);
    let rendered = trace.to_string();
    assert!(
        rendered.contains(&format!("plan#{}", pre_id.as_u32())) && rendered.contains("* [WINNER]"),
        "expected caller PlanId and winner marker in structured trace:\n{rendered}"
    );
    let delivered = derive_delivered(&plan, 4, &Default::default(), None);
    assert!(matches!(
        delivered.dist,
        DeliveredDist::Hash { workers: 4, .. }
    ));

    // Assert zero stacked Exchange nodes anywhere in the planned tree.
    let mut stacked = false;
    plan.visit(&mut |node| {
        if let PhysicalPlan::Exchange { input, .. } = node {
            let mut cur = input.as_ref();
            while let PhysicalPlan::Project { input: inner, .. } = cur {
                cur = inner.as_ref();
            }
            if matches!(cur, PhysicalPlan::Exchange { .. }) {
                stacked = true;
            }
        }
    });
    assert!(!stacked, "found stacked Exchange:\n{}", plan.display_tree());
}
