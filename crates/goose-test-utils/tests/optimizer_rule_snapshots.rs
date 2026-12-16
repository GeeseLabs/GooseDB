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

//! Per-rule optimizer shape snapshots with inline SQL, positive/negative fire
//! assertions, idempotence checks, IR plan verification, and exact three-way
//! semantic parity (`eval_oracle`, rule ON, and `Optimizer::without_rule`).

use std::fmt::Write as _;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::PhysicalPlanner;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_optimizer::Optimizer;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_vector::RowVector;
use goose_vector::Vector;

type Outcome = Result<Vec<Vec<ScalarValue>>, ErrorCode>;

struct RuleCase {
    name: &'static str,
    sql: &'static str,
    expect_fired: bool,
}

fn make_batch(schema: &Schema, cols: Vec<Vec<ScalarValue>>) -> RowVector {
    let vectors = schema
        .fields
        .iter()
        .zip(cols)
        .map(|(f, vals)| Vector::from_scalars(&f.data_type, &vals).unwrap())
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

/// Deterministic multi-table fixture exercising duplicate keys, unmatched keys,
/// NULLs, zero denominators, negative/special floats, empty sets, and NULL-only sets.
fn rule_fixture_ctx() -> SessionContext {
    let mut ctx = SessionContext::new();

    // `dim`: duplicate id=1, unmatched id=99, NULL region, NULL id, -0.0/+0.0/NaN fkey.
    let dim_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("region", DataType::Utf8, true),
        Field::new("tag", DataType::Int32, true),
        Field::new("fkey", DataType::Float64, true),
    ]);
    let dim_batch = make_batch(
        &dim_schema,
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Int32(99),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Utf8("north".into()),
                ScalarValue::Utf8("north".into()),
                ScalarValue::Utf8("south".into()),
                ScalarValue::Utf8("north".into()),
                ScalarValue::Utf8("west".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
            vec![
                ScalarValue::Int32(10),
                ScalarValue::Int32(20),
                ScalarValue::Int32(10),
                ScalarValue::Int32(30),
                ScalarValue::Int32(40),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(1.5),
                ScalarValue::Float64(2.5),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Null(DataType::Float64),
            ],
        ],
    );
    ctx.register_memory("dim", dim_schema, vec![dim_batch]);

    // `fact`: multiple rows per key, NULL qty/amt/k/flag, qty=0 for fallible division guards.
    let fact_schema = Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("k2", DataType::Int32, true),
        Field::new("qty", DataType::Int64, true),
        Field::new("amt", DataType::Decimal(12, 2), true),
        Field::new("flag", DataType::Int32, true),
        Field::new("fkey", DataType::Float64, true),
    ]);
    let fact_batch = make_batch(
        &fact_schema,
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Int32(88),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Int32(10),
                ScalarValue::Int32(10),
                ScalarValue::Int32(20),
                ScalarValue::Int32(10),
                ScalarValue::Int32(10),
                ScalarValue::Int32(30),
                ScalarValue::Int32(10),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Int64(5),
                ScalarValue::Int64(8),
                ScalarValue::Int64(0),
                ScalarValue::Int64(3),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(12),
                ScalarValue::Int64(20),
                ScalarValue::Int64(4),
            ],
            vec![
                ScalarValue::Decimal128(500, 12, 2),
                ScalarValue::Decimal128(800, 12, 2),
                ScalarValue::Decimal128(100, 12, 2),
                ScalarValue::Decimal128(300, 12, 2),
                ScalarValue::Null(DataType::Decimal(12, 2)),
                ScalarValue::Decimal128(1200, 12, 2),
                ScalarValue::Decimal128(2000, 12, 2),
                ScalarValue::Decimal128(400, 12, 2),
            ],
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(0),
                ScalarValue::Int32(1),
                ScalarValue::Null(DataType::Int32),
                ScalarValue::Int32(1),
                ScalarValue::Int32(0),
                ScalarValue::Int32(1),
            ],
            vec![
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(1.5),
                ScalarValue::Float64(1.5),
                ScalarValue::Float64(2.5),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Null(DataType::Float64),
            ],
        ],
    );
    ctx.register_memory("fact", fact_schema, vec![fact_batch]);

    // `metrics`: grouped values with NULLs and duplicates for scalar/window/quantified subqueries.
    let metrics_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("grp", DataType::Int32, true),
        Field::new("val", DataType::Int64, true),
        Field::new("flag", DataType::Int32, true),
    ]);
    let metrics_batch = make_batch(
        &metrics_schema,
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Int32(4),
                ScalarValue::Int32(5),
                ScalarValue::Int32(6),
                ScalarValue::Int32(7),
            ],
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Int32(2),
                ScalarValue::Int32(2),
                ScalarValue::Int32(3),
                ScalarValue::Null(DataType::Int32),
            ],
            vec![
                ScalarValue::Int64(10),
                ScalarValue::Int64(30),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(20),
                ScalarValue::Int64(40),
                ScalarValue::Int64(5),
                ScalarValue::Int64(15),
            ],
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int32(0),
                ScalarValue::Int32(1),
                ScalarValue::Int32(1),
                ScalarValue::Null(DataType::Int32),
                ScalarValue::Int32(0),
                ScalarValue::Int32(1),
            ],
        ],
    );
    ctx.register_memory("metrics", metrics_schema, vec![metrics_batch]);

    // `empty_tbl`: 0 rows for empty-subquery boundary cases.
    let empty_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int64, true),
    ]);
    ctx.register_memory("empty_tbl", empty_schema, vec![]);

    // `null_only`: contains only NULL `val` for three-valued NOT IN / ANY / ALL guards.
    let null_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int64, true),
    ]);
    let null_batch = make_batch(
        &null_schema,
        vec![
            vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Null(DataType::Int64),
            ],
        ],
    );
    ctx.register_memory("null_only", null_schema, vec![null_batch]);

    ctx
}

fn has_outer_order(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort { .. } => true,
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::WithCtes { body: input, .. } => has_outer_order(input),
        _ => false,
    }
}

fn execute_plan(ctx: &SessionContext, plan: &LogicalPlan) -> Outcome {
    let catalog = ctx
        .catalog_for_plan_tables(&plan.referenced_tables(), false)
        .unwrap();
    let planner = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(ctx));
    let physical = planner.plan(plan).map_err(|e| e.code)?;
    let (batches, _) = ctx
        .execute_physical(goose_dataframe::context::StatementPlan::standalone(
            &physical,
        ))
        .map_err(|e| e.code)?;
    Ok(concat_batches_to_rows(Arc::new(plan.schema()), &batches).unwrap())
}

fn normalize(outcome: Outcome, ordered: bool) -> Outcome {
    outcome.map(|mut rows| {
        if !ordered {
            rows.sort();
        }
        rows
    })
}

fn run_rule_suite(
    ctx: &SessionContext,
    rule_name: &'static str,
    snapshot_name: &'static str,
    cases: &[RuleCase],
) {
    let mut rendered = String::new();

    for case in cases {
        let query = ctx
            .fixture_query(case.sql)
            .unwrap_or_else(|e| panic!("[{snapshot_name}::{}] bind failed: {e:?}", case.name));
        let bound = query.logical_plan().clone();
        verify_plan(&bound, Phase::Bound).unwrap_or_else(|e| {
            panic!("[{snapshot_name}::{}] bound verify failed: {e}", case.name)
        });

        let ordered = has_outer_order(&bound);
        let oracle_outcome = normalize(eval_oracle(&bound, ctx).map_err(|e| e.code), ordered);

        // 1. Optimize with rule ON and verify fire expectation + plan validity.
        let opt_on = Optimizer::new()
            .optimize_with_trace_and_stats(bound.clone(), Some(ctx))
            .unwrap_or_else(|e| panic!("[{snapshot_name}::{}] optimize ON failed: {e}", case.name));
        verify_plan(&opt_on.plan, Phase::Optimized).unwrap_or_else(|e| {
            panic!(
                "[{snapshot_name}::{}] optimized ON verify failed: {e}\n{}",
                case.name,
                opt_on.plan.display_tree()
            )
        });
        let fired = opt_on
            .trace
            .iter()
            .any(|step| step.rule_name == rule_name && step.changed);
        assert_eq!(
            fired,
            case.expect_fired,
            "[{snapshot_name}::{}] expected rule `{rule_name}` fired={}, got {}\nSQL:\n{}\nPlan:\n{}",
            case.name,
            case.expect_fired,
            fired,
            case.sql,
            opt_on.plan.display_tree()
        );

        // 2. Idempotence: re-optimizing the optimized plan must keep the exact same tree.
        let second = Optimizer::new()
            .optimize_with_stats(opt_on.plan.clone(), Some(ctx))
            .unwrap_or_else(|e| panic!("[{snapshot_name}::{}] re-optimize failed: {e}", case.name));
        verify_plan(&second, Phase::Optimized).unwrap_or_else(|e| {
            panic!(
                "[{snapshot_name}::{}] second-pass verify failed: {e}\n{}",
                case.name,
                second.display_tree()
            )
        });
        assert_eq!(
            second.display_tree(),
            opt_on.plan.display_tree(),
            "[{snapshot_name}::{}] optimizer is not idempotent for `{rule_name}`",
            case.name
        );

        // 3. Exact semantic parity: rule ON vs direct oracle AND vs rule OFF (`without_rule`).
        let outcome_on = normalize(execute_plan(ctx, &opt_on.plan), ordered);
        assert_eq!(
            outcome_on,
            oracle_outcome,
            "[{snapshot_name}::{}] rule ON diverged from eval_oracle\nSQL:\n{}\nPlan:\n{}",
            case.name,
            case.sql,
            opt_on.plan.display_tree()
        );

        let opt_off = Optimizer::new()
            .without_rule(rule_name)
            .optimize_with_stats(bound, Some(ctx))
            .unwrap_or_else(|e| {
                panic!("[{snapshot_name}::{}] optimize OFF failed: {e}", case.name)
            });
        let opt_off_phase = if rule_name == "SubqueryDecorrelation"
            && opt_off.any_expr(&mut Expr::contains_subquery)
        {
            Phase::Bound
        } else {
            Phase::Optimized
        };
        verify_plan(&opt_off, opt_off_phase).unwrap_or_else(|e| {
            panic!(
                "[{snapshot_name}::{}] optimized OFF verify failed: {e}\n{}",
                case.name,
                opt_off.display_tree()
            )
        });
        let outcome_off = if rule_name == "SubqueryDecorrelation"
            && opt_off.any_expr(&mut Expr::contains_subquery)
        {
            normalize(eval_oracle(&opt_off, ctx).map_err(|e| e.code), ordered)
        } else {
            normalize(execute_plan(ctx, &opt_off), ordered)
        };
        assert_eq!(
            outcome_on,
            outcome_off,
            "[{snapshot_name}::{}] rule ON vs OFF (`without_rule({rule_name})`) diverged\nSQL:\n{}\nON:\n{}\nOFF:\n{}",
            case.name,
            case.sql,
            opt_on.plan.display_tree(),
            opt_off.display_tree()
        );

        // 4. Append merged SQL + optimized plan section for snapshot review.
        writeln!(
            rendered,
            "== {}\n{}\n---- optimized\n{}\n",
            case.name,
            case.sql.trim(),
            opt_on.plan.display_tree()
        )
        .unwrap();
    }

    insta::with_settings!({
        snapshot_path => "../../../tests/optimizer/rules",
        prepend_module_to_snapshot => false,
        omit_expression => true,
    }, {
        insta::assert_snapshot!(snapshot_name, rendered);
    });
}

#[test]
fn rule_grouped_membership() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "GroupedMembership",
        "grouped_membership",
        &[
            RuleCase {
                name: "positive_sum_reused_across_coarse_group_and_duplicate_dim",
                sql: "SELECT d.region, SUM(f.qty) AS total_qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id IN (SELECT k FROM fact GROUP BY k HAVING SUM(qty) > 5)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_count_star_reused_from_having",
                sql: "SELECT d.region, COUNT(*) AS row_cnt
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id IN (SELECT k FROM fact GROUP BY k HAVING COUNT(*) >= 2)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_composite_key_sum_reused",
                sql: "SELECT d.region, SUM(f.qty) AS total_qty
FROM dim d
JOIN fact f ON d.id = f.k AND d.tag = f.k2
WHERE EXISTS (
  SELECT 1
  FROM (SELECT k, k2 FROM fact GROUP BY k, k2 HAVING SUM(qty) > 5) m
  WHERE m.k = d.id AND m.k2 = d.tag
)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_measure_not_demanded_by_having",
                sql: "SELECT d.region, SUM(f.amt) AS total_amt
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id IN (SELECT k FROM fact GROUP BY k HAVING COUNT(*) >= 2)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_float_join_key",
                sql: "SELECT d.region, SUM(f.qty) AS total_qty
FROM dim d
JOIN fact f ON d.fkey = f.fkey
WHERE d.fkey IN (SELECT fkey FROM fact GROUP BY fkey HAVING SUM(qty) > 5)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_filtered_outer_fact_scan",
                sql: "SELECT d.region, SUM(f.qty) AS total_qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE f.flag = 1
  AND d.id IN (SELECT k FROM fact GROUP BY k HAVING SUM(qty) > 5)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_avg_aggregate_not_reusable",
                sql: "SELECT d.region, AVG(f.qty) AS avg_qty
FROM dim d
JOIN fact f ON d.id = f.k
WHERE d.id IN (SELECT k FROM fact GROUP BY k HAVING SUM(qty) > 5)
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_outer_aggregate() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "JoinReductions",
        "outer_aggregate",
        &[
            RuleCase {
                name: "positive_left_join_count_star_count_col_and_sum",
                sql: "SELECT d.id, COUNT(*) AS all_rows, COUNT(f.amt) AS non_null_amt, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_right_join_sum_and_count",
                sql: "SELECT d.id, COUNT(f.amt) AS non_null_amt, SUM(f.amt) AS total_amt
FROM fact f
RIGHT JOIN dim d ON f.k = d.id
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_inner_join_unique_dim_collapses_outer_aggregate",
                sql: "SELECT u.id, COUNT(*) AS row_cnt, SUM(f.amt) AS total_amt, MIN(f.qty) AS min_qty, MAX(f.qty) AS max_qty
FROM (SELECT DISTINCT id FROM dim) u
JOIN fact f ON u.id = f.k
GROUP BY u.id
ORDER BY u.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_left_join_coarse_group_by_region",
                sql: "SELECT d.region, COUNT(*) AS all_rows, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.region
ORDER BY d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_left_join_unbounded_int64_sum_overflow_guard",
                sql: "SELECT d.id, SUM(f.qty) AS total_qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_min_max_not_pushed",
                sql: "SELECT d.id, MIN(f.qty) AS min_qty, MAX(f.qty) AS max_qty
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_avg_not_pushed",
                sql: "SELECT d.id, AVG(f.amt) AS avg_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_non_equi_condition",
                sql: "SELECT d.id, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k AND d.tag < f.k2
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_float_join_key",
                sql: "SELECT d.id, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.fkey = f.fkey
GROUP BY d.id
ORDER BY d.id NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_left_join_group_by_fact_column",
                sql: "SELECT d.id, f.flag, SUM(f.amt) AS total_amt
FROM dim d
LEFT JOIN fact f ON d.id = f.k
GROUP BY d.id, f.flag
ORDER BY d.id NULLS LAST, f.flag NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_merge_same_table_aggregates() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "MergeSameTableAggregates",
        "merge_same_table_aggregates",
        &[
            RuleCase {
                name: "positive_disjoint_scalar_subqueries_in_select",
                sql: "SELECT
  (SELECT COUNT(*) FROM fact WHERE flag = 1) AS active_cnt,
  (SELECT SUM(qty) FROM fact WHERE flag = 0) AS inactive_qty,
  (SELECT AVG(qty) FROM fact WHERE qty > 0) AS pos_avg",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_cross_joined_overlapping_predicates_with_nulls",
                sql: "SELECT a.c1, b.s2, c.s3
FROM (SELECT COUNT(*) AS c1 FROM metrics WHERE flag = 1) a
CROSS JOIN (SELECT SUM(val) AS s2 FROM metrics WHERE grp = 1) b
CROSS JOIN (SELECT SUM(val) AS s3 FROM metrics WHERE flag = 1 AND val > 10) c",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_distinct_and_min_max_scalar_branches",
                sql: "SELECT a.d_cnt, b.lo, c.hi
FROM (SELECT COUNT(DISTINCT grp) AS d_cnt FROM metrics WHERE flag = 1) a
CROSS JOIN (SELECT MIN(val) AS lo FROM metrics WHERE grp = 1) b
CROSS JOIN (SELECT MAX(val) AS hi FROM metrics WHERE grp = 2) c",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_different_tables_not_fused",
                sql: "SELECT
  (SELECT COUNT(*) FROM fact WHERE flag = 1) AS f_cnt,
  (SELECT COUNT(*) FROM metrics WHERE flag = 1) AS m_cnt",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_grouped_branch_not_fused",
                sql: "SELECT a.grp, a.s1, b.s2
FROM (SELECT grp, SUM(val) AS s1 FROM metrics GROUP BY grp) a
CROSS JOIN (SELECT SUM(val) AS s2 FROM metrics WHERE flag = 1) b
ORDER BY a.grp NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_fallible_predicate_not_fused",
                sql: "SELECT
  (SELECT COUNT(*) FROM fact WHERE CASE WHEN qty > 0 THEN 100 / qty > 1 ELSE false END) AS safe_div,
  (SELECT SUM(qty) FROM fact WHERE k = 2) AS other_sum",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_limited_scan_branch_not_fused",
                sql: "SELECT a.s1, b.s2
FROM (SELECT SUM(val) AS s1 FROM (SELECT val FROM metrics ORDER BY id LIMIT 3) t) a
CROSS JOIN (SELECT SUM(val) AS s2 FROM metrics WHERE flag = 1) b",
                expect_fired: false,
            },
        ],
    );
}

#[test]
fn rule_subquery_decorrelation() {
    let ctx = rule_fixture_ctx();
    run_rule_suite(
        &ctx,
        "SubqueryDecorrelation",
        "subquery_decorrelation",
        &[
            RuleCase {
                name: "positive_correlated_scalar_sum_with_empty_group",
                sql: "SELECT d.id,
  (SELECT SUM(f.qty) FROM fact f WHERE f.k = d.id) AS total_qty
FROM dim d
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_scalar_count_zero_on_empty_group",
                sql: "SELECT d.id,
  (SELECT COUNT(*) FROM fact f WHERE f.k = d.id) AS match_cnt
FROM dim d
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_scalar_having_distinguishes_rejected_vs_empty",
                sql: "SELECT d.id,
  (SELECT COUNT(*) FROM fact f WHERE f.k = d.id HAVING COUNT(*) >= 2) AS big_cnt
FROM dim d
ORDER BY d.id NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_exists_and_not_exists",
                sql: "SELECT d.id, d.region
FROM dim d
WHERE EXISTS (SELECT 1 FROM fact f WHERE f.k = d.id AND f.flag = 1)
  AND NOT EXISTS (SELECT 1 FROM fact f2 WHERE f2.k = d.id AND f2.qty = 0)
ORDER BY d.id NULLS LAST, d.region NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_in_and_not_in_with_nulls",
                sql: "SELECT m.id, m.val
FROM metrics m
WHERE m.grp IN (SELECT k FROM fact WHERE flag = 1)
  AND m.val NOT IN (SELECT qty FROM fact WHERE k = 1 AND qty IS NOT NULL)
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_not_in_empty_and_null_only_subqueries",
                sql: "SELECT m.id,
  m.val NOT IN (SELECT val FROM empty_tbl) AS not_in_empty,
  m.val NOT IN (SELECT val FROM null_only) AS not_in_nulls
FROM metrics m
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_quantified_any_all_with_nulls_and_empty",
                sql: "SELECT m.id,
  m.val > ANY (SELECT val FROM metrics WHERE grp = 1) AS gt_any_g1,
  m.val > ALL (SELECT val FROM empty_tbl) AS gt_all_empty,
  m.val > ALL (SELECT val FROM null_only) AS gt_all_nulls,
  m.val <= ALL (SELECT val FROM metrics WHERE grp = 2) AS le_all_g2
FROM metrics m
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_scalar_window_sharing",
                sql: "SELECT f.k, f.amt
FROM fact f
WHERE f.amt > (SELECT AVG(f2.amt) FROM fact f2 WHERE f2.k = f.k)
ORDER BY f.k, f.amt",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_having_global_scalar_window_sharing",
                sql: "SELECT k, SUM(amt) AS grp_amt
FROM fact
GROUP BY k
HAVING SUM(amt) > (SELECT SUM(amt) / 4 FROM fact)
ORDER BY k NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_subquery_in_left_join_on_preserves_unmatched_rows",
                sql: "SELECT d.id, f.qty
FROM dim d
LEFT JOIN fact f
  ON d.id = f.k
 AND EXISTS (SELECT 1 FROM metrics m WHERE m.grp = f.k AND m.flag = 1)
ORDER BY d.id NULLS LAST, f.qty NULLS LAST",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_correlated_subquery_inside_case_guard",
                sql: "SELECT m.id,
  CASE WHEN m.flag = 1
       THEN (SELECT MAX(f.qty) FROM fact f WHERE f.k = m.grp)
       ELSE -1
  END AS guarded_max
FROM metrics m
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_subquery_referencing_outer_cte",
                sql: "WITH active_m AS (
  SELECT id, grp, val FROM metrics WHERE flag = 1
)
SELECT a.id, a.val
FROM active_m a
WHERE EXISTS (
  SELECT 1 FROM active_m b WHERE b.grp = a.grp AND b.val > a.val
)
ORDER BY a.id",
                expect_fired: true,
            },
            RuleCase {
                name: "positive_disjunctive_exists_in_or_predicate",
                sql: "SELECT m.id, m.grp
FROM metrics m
WHERE m.flag = 1
   OR EXISTS (SELECT 1 FROM fact f WHERE f.k = m.grp AND f.qty >= 10)
ORDER BY m.id",
                expect_fired: true,
            },
            RuleCase {
                name: "negative_plain_join_without_subquery_unchanged",
                sql: "SELECT d.id, f.qty
FROM dim d
JOIN fact f ON d.id = f.k
ORDER BY d.id, f.qty NULLS LAST",
                expect_fired: false,
            },
            RuleCase {
                name: "negative_uncorrelated_derived_table_in_from_unchanged",
                sql: "SELECT t.grp, t.total_val
FROM (SELECT grp, SUM(val) AS total_val FROM metrics GROUP BY grp) t
ORDER BY t.grp NULLS LAST",
                expect_fired: false,
            },
        ],
    );
}
