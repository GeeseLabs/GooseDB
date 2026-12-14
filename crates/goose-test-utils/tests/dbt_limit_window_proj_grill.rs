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

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlan;
use goose_exec::distributed::verify_plan_layouts;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::row_batch;

fn fixture(workers: usize) -> SessionContext {
    let mut config = ExecutionConfig::default().with_num_drivers(if workers == 1 { 1 } else { 4 });
    if workers > 1 {
        config = config.with_execution_mode(ExecutionMode::DistributedInProcess {
            num_workers: workers,
        });
    }
    let mut ctx = SessionContext::with_config(config);
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int32, false),
        Field::new("ts", DataType::TimestampMicros, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("amount", DataType::Int64, false),
    ];
    fields.extend((0..95).map(|i| Field::new(format!("payload{i}"), DataType::Int64, false)));
    let schema = Schema::new(fields);
    for (table, base) in [("wide", 0), ("wide_b", 1)] {
        let columns = (0..schema.len())
            .map(|c| {
                (0_i64..40)
                    .map(|row| {
                        let id = row * 2 + base;
                        match c {
                            0 => ScalarValue::Int64(id),
                            1 => ScalarValue::Int32((row % 4) as i32),
                            2 => ScalarValue::TimestampMicros((id - 20) * 86_400_000_000),
                            3 => match row % 3 {
                                0 => ScalarValue::Null(DataType::Utf8),
                                1 => ScalarValue::Utf8("click".into()),
                                _ => ScalarValue::Utf8("view".into()),
                            },
                            _ => ScalarValue::Int64(id + c as i64),
                        }
                    })
                    .collect()
            })
            .collect::<Vec<_>>();
        ctx.register_memory(table, schema.clone(), vec![row_batch(&schema, &columns)]);
    }
    ctx
}

fn check(ctx: &SessionContext, sql: &str) -> LogicalPlan {
    let bound = ctx
        .query_logical_plan(sql)
        .unwrap_or_else(|e| panic!("{sql} {e:?}"));
    let expected = eval_oracle(&bound, ctx).unwrap_or_else(|e| panic!("{sql} {e:?}"));
    let optimized = ctx.optimize_logical(&bound).unwrap();
    let physical = ctx.physical_query_plan(&bound).unwrap();
    let workers = ctx.config().planning_workers(1);
    if workers > 1 {
        verify_plan_layouts(&physical, workers, ctx.catalog()).unwrap();
    }
    let (batches, _) = ctx
        .execute_physical(&physical)
        .unwrap_or_else(|e| panic!("{sql} {e:?}\n{}", physical.display_tree()));
    let rows = concat_batches_to_rows(Arc::new(physical.schema()), &batches).unwrap();
    assert_eq!(rows, expected, "{sql}\n{}", physical.display_tree());
    optimized
}

fn nodes(plan: &LogicalPlan) -> Vec<&LogicalPlan> {
    let mut nodes = Vec::new();
    plan.try_visit(&mut |p| {
        nodes.push(p);
        Ok::<_, ()>(())
    })
    .unwrap();
    nodes
}

#[test]
fn aliases_and_total_projections_preserve_scan_and_sort_bounds() {
    let ctx = fixture(1);
    let plan = check(&ctx, "SELECT id AS order_id, amount FROM wide LIMIT 10");
    assert!(
        nodes(&plan)
            .iter()
            .any(|p| matches!(p, LogicalPlan::TableScan(s) if s.limit == Some(10)))
    );
    for sql in [
        "SELECT * FROM (SELECT * FROM wide ORDER BY id DESC) sub LIMIT 10",
        "SELECT id, COALESCE(region, 'x') FROM wide ORDER BY id DESC LIMIT 10",
        "SELECT CAST(ts AS DATE) AS ds FROM (SELECT * FROM wide ORDER BY id DESC) sub LIMIT 10",
    ] {
        let plan = check(&ctx, sql);
        assert!(
            nodes(&plan)
                .iter()
                .any(|p| matches!(p, LogicalPlan::TopN { fetch: 10, .. })),
            "{sql} {plan:?}"
        );
        let physical = ctx
            .physical_query_plan(&ctx.query_logical_plan(sql).unwrap())
            .unwrap();
        let mut heap = false;
        physical.visit(&mut |p| heap |= matches!(p, PhysicalPlan::TopN { fetch: 10, .. }));
        assert!(heap);
    }
}

#[test]
fn union_pages_have_branch_and_global_bounds() {
    let ctx = fixture(1);
    let plan = check(
        &ctx,
        "SELECT id AS order_id FROM (SELECT id FROM wide UNION ALL SELECT id AS other_id FROM wide_b) u LIMIT 10 OFFSET 5",
    );
    let all = nodes(&plan);
    assert_eq!(
        all.iter()
            .filter(|p| matches!(
                p,
                LogicalPlan::Limit {
                    skip: 0,
                    fetch: Some(15),
                    ..
                }
            ))
            .count(),
        2
    );
    assert!(all.iter().any(|p| matches!(
        p,
        LogicalPlan::Limit {
            skip: 5,
            fetch: Some(10),
            ..
        }
    )));
    for workers in [1, 3] {
        let ctx = fixture(workers);
        let plan = check(
            &ctx,
            "SELECT id, ts FROM wide UNION ALL SELECT id AS other_id, ts AS other_ts FROM wide_b ORDER BY ts DESC LIMIT 10",
        );
        assert_eq!(
            nodes(&plan)
                .iter()
                .filter(|p| matches!(p, LogicalPlan::TopN { fetch: 10, .. }))
                .count(),
            3,
            "{plan:?}"
        );
    }
}

fn prefix(plan: &LogicalPlan) -> Vec<usize> {
    nodes(plan)
        .into_iter()
        .filter_map(|p| {
            if let LogicalPlan::Window {
                partition_limit, ..
            } = p
            {
                *partition_limit
            } else {
                None
            }
        })
        .collect()
}

#[test]
fn qualify_keeps_backward_values_and_combines_rank_bounds() {
    let over = "OVER (PARTITION BY k ORDER BY ts DESC)";
    for workers in [1, 3] {
        let ctx = fixture(workers);
        for (predicate, bound) in [
            ("rn = 1", 1),
            (
                "(region = 'click' AND rn = 1) OR (region = 'view' AND rn <= 3)",
                3,
            ),
            ("NOT (rn > 2)", 2),
            ("CAST(rn AS BIGINT) = 1", 1),
        ] {
            let sql = format!(
                "SELECT id, LAG(region) {over} AS prev, FIRST_VALUE(region) {over} AS first_region,
                ROW_NUMBER() {over} AS rn FROM wide QUALIFY {predicate} ORDER BY id"
            );
            let plan = check(&ctx, &sql);
            assert_eq!(prefix(&plan), vec![bound], "{sql} {plan:?}");
        }
    }
}

#[test]
fn qualify_never_crosses_a_dependent_window_or_uses_a_value_as_rank() {
    let ctx = fixture(1);
    let over = "OVER (PARTITION BY k ORDER BY ts DESC)";
    for (value, predicate) in [
        (format!("LEAD(amount) {over}"), "rn = 1"),
        (
            "SUM(amount) OVER (PARTITION BY region)".to_owned(),
            "rn = 1",
        ),
        (format!("LAG(amount) {over}"), "v <= 10"),
        (
            format!("FIRST_VALUE(amount) {over}"),
            "rn = 1 OR amount > 20",
        ),
    ] {
        let sql = format!(
            "SELECT id, ROW_NUMBER() {over} AS rn, {value} AS v FROM wide QUALIFY {predicate} ORDER BY id"
        );
        let plan = check(&ctx, &sql);
        assert!(prefix(&plan).is_empty(), "{sql} {plan:?}");
    }
}

#[test]
fn counts_and_unused_total_expressions_drop_wide_payloads() {
    let ctx = fixture(1);
    for sql in [
        "SELECT COUNT(*) FROM (SELECT * FROM wide UNION ALL SELECT * FROM wide_b) u",
        "WITH stg AS MATERIALIZED (SELECT * FROM wide) SELECT COUNT(*) FROM stg UNION ALL SELECT COUNT(*) FROM stg",
        "WITH stg AS (SELECT *, CAST(ts AS DATE) AS ds, CAST(id AS VARCHAR) AS id_s FROM wide) SELECT k FROM stg ORDER BY k",
        "WITH stg AS (SELECT k, id IN (1, 2, NULL) AS hit, DATE_PART('year', CAST(ts AS DATE)) AS yr, DATE_TRUNC('month', CAST(ts AS DATE)) AS m FROM wide) SELECT k FROM stg ORDER BY k",
    ] {
        let plan = check(&ctx, sql);
        let scans = nodes(&plan)
            .into_iter()
            .filter_map(|p| match p {
                LogicalPlan::TableScan(s) => Some(s),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(scans.len(), if sql.contains("wide_b") { 2 } else { 1 });
        for s in scans {
            assert!(s.projected_schema().len() <= 1, "{sql} {:?}", s.projection);
        }
    }
}

#[test]
fn right_join_prunes_only_the_unique_unused_side() {
    let ctx = fixture(1);
    for (left, keep) in [
        ("SELECT DISTINCT k FROM wide_b", false),
        ("SELECT k FROM wide_b", true),
    ] {
        let sql =
            format!("SELECT w.id FROM ({left}) l RIGHT JOIN wide w ON l.k = w.k ORDER BY w.id");
        let plan = check(&ctx, &sql);
        assert_eq!(
            nodes(&plan)
                .iter()
                .any(|p| matches!(p, LogicalPlan::Join { .. })),
            keep
        );
    }
}

#[test]
fn rank_peers_and_explicit_backward_frames_survive_the_cutoff() {
    let ctx = fixture(1);
    for rank in ["RANK", "DENSE_RANK"] {
        let sql = format!(
            "SELECT id, {rank}() OVER (PARTITION BY k ORDER BY region) AS rn,
                FIRST_VALUE(region) OVER (PARTITION BY k ORDER BY region
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS v
             FROM wide QUALIFY rn <= 2 ORDER BY id"
        );
        let plan = check(&ctx, &sql);
        assert_eq!(prefix(&plan), vec![2]);
    }
}

#[test]
fn total_casts_membership_and_variant_paths_can_be_discarded() {
    let mut ctx = SessionContext::new();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("n", DataType::Int32, false),
        Field::new("flag", DataType::Boolean, false),
        Field::new("doc", DataType::Variant, false),
    ]);
    let batch = row_batch(
        &schema,
        &[
            vec![ScalarValue::Int64(i64::MIN), ScalarValue::Int64(i64::MAX)],
            vec![ScalarValue::Int32(1), ScalarValue::Int32(3)],
            vec![ScalarValue::Boolean(true), ScalarValue::Boolean(false)],
            vec![ScalarValue::Variant(goose_ir::VariantValue::int(7)); 2],
        ],
    );
    ctx.register_memory("typed", schema, vec![batch]);
    let sql = "SELECT id FROM (
        SELECT id, CAST(CAST(n AS DATE) AS INT) AS d,
               CAST(CAST(id AS TIMESTAMP) AS BIGINT) AS t,
               CAST(flag AS DOUBLE) AS f, CAST(flag AS VARCHAR) AS txt,
               JSON_EXTRACT_SCALAR(doc, '$') AS scalar_value,
               n IN (CAST(1 AS BIGINT), CAST(2 AS BIGINT), NULL) AS hit
        FROM typed
    ) s ORDER BY id";
    let plan = check(&ctx, sql);
    assert!(
        nodes(&plan)
            .iter()
            .any(|p| matches!(p, LogicalPlan::TableScan(s)
        if s.projection.as_deref() == Some(&[0])))
    );

    // A malformed path can fail even on a pre-parsed Variant.
    let invalid = sql.replace("'$'", "'bad'");
    let bound = ctx.query_logical_plan(&invalid).unwrap();
    assert!(eval_oracle(&bound, &ctx).is_err());
    assert!(ctx.execute_logical_plan(bound).is_err());
}

#[test]
fn shared_consumers_keep_disjoint_columns_and_row_counts() {
    for workers in [1, 3] {
        let ctx = fixture(workers);
        check(
            &ctx,
            "WITH stg AS MATERIALIZED (SELECT * FROM wide)
            SELECT id AS v FROM stg UNION ALL SELECT amount FROM stg
            UNION ALL SELECT COUNT(*) FROM stg ORDER BY v",
        );
    }
}
