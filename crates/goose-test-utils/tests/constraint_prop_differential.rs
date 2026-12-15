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

//! Execute the same bound IR before and after the complete optimizer.
use std::collections::HashMap;
use std::sync::Arc;

use goose_common::ErrorCode;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlanner;
use goose_exec::execute_physical_plan;
use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::lit;
use goose_ir::properties::LogicalProperties;
use goose_ir::qualified_col;
use goose_ir::scalar_fn;
use goose_ir::try_cast;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::SubqueryDecorrelation;
use goose_optimizer::rules::common_subplans::CommonSubplans;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;
use goose_types::ColumnId;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;
use goose_variant::VariantValue;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

#[derive(Default)]
struct Catalog(HashMap<String, Arc<dyn TableSource>>);

impl SchemaProvider for Catalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        Some(self.0.get(name)?.schema().clone())
    }
}

fn context() -> Catalog {
    use ScalarValue::*;
    let mut ctx = Catalog::default();
    let mut register = |table: &str, cols: &[(&str, Vec<ScalarValue>)]| {
        let schema = Schema::new(
            cols.iter()
                .map(|(name, v)| Field::new(*name, v[0].data_type(), true))
                .collect(),
        );
        let vectors = cols
            .iter()
            .map(|(_, v)| Arc::new(Vector::from_scalars(&v[0].data_type(), v).unwrap()))
            .collect();
        let batch = RowVector::new(Arc::new(schema.clone()), vectors).unwrap();
        ctx.0.insert(
            table.into(),
            Arc::new(MemoryTableSource::new(table, schema, vec![batch])),
        );
    };
    register(
        "t",
        &[
            (
                "k",
                vec![Int64(0), Int64(1), Null(DataType::Int64), Int64(6)],
            ),
            (
                "s",
                ["bad", "1", "bad", "2"].map(|s| Utf8(s.into())).to_vec(),
            ),
            (
                "f",
                vec![
                    Float64(0.0),
                    Float64(-0.0),
                    Null(DataType::Float64),
                    Float64(f64::NAN),
                ],
            ),
            ("c", vec![Int64(0), Int64(1), Int64(1), Int64(1)]),
            ("a", vec![Int64(8), Int64(1), Int64(3), Int64(7)]),
            ("d", vec![Date32(0), Date32(1), Date32(2), Date32(3)]),
            ("end_d", vec![Date32(3), Date32(2), Date32(4), Date32(0)]),
            (
                "ts",
                vec![
                    TimestampMicros(0),
                    TimestampMicros(1),
                    TimestampMicros(86_400_000_000),
                    TimestampMicros(-1),
                ],
            ),
        ],
    );
    register(
        "t_hi",
        &[
            ("k", vec![Int64(1), Int64(6)]),
            ("s", ["2", "bad"].map(|s| Utf8(s.into())).to_vec()),
        ],
    );
    register(
        "u",
        &[
            ("k", vec![Int64(0), Int64(1), Int64(6)]),
            ("b", vec![Int64(3), Int64(2), Int64(100)]),
        ],
    );
    register(
        "totals",
        &[
            ("k", vec![Int64(1), Int64(2)]),
            ("v", vec![Int64(i64::MAX), Int64(1)]),
        ],
    );
    register(
        "variants",
        &[(
            "v",
            vec![
                Variant(VariantValue::int(900_719_925_474_098)),
                Variant(VariantValue::decimal128(90_071_992_547_409_800, 2)),
            ],
        )],
    );
    ctx
}

fn execute(ctx: &Catalog, plan: &LogicalPlan) -> Result<Vec<Vec<String>>, ErrorCode> {
    let config = ExecutionConfig::default().with_num_drivers(1);
    let physical = PhysicalPlanner::new(&config, &ctx.0)
        .plan(plan)
        .map_err(|e| e.code)?;
    let (batches, _) = execute_physical_plan(&physical, &ExecutionContext::local(&config, &ctx.0))
        .map_err(|e| e.code)?;
    let mut rows: Vec<Vec<_>> = batches
        .into_iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            (0..batch.num_rows).map(move |i| batch.get_row(i))
        })
        .map(|row| {
            row.into_iter()
                .map(|v| match v {
                    ScalarValue::Float32(f) => format!("f32:{:x}", f.to_bits()),
                    ScalarValue::Float64(f) => format!("f64:{:x}", f.to_bits()),
                    ScalarValue::Variant(v) => format!("variant:{:?}", v.as_bytes()),
                    v => format!("{v:?}"),
                })
                .collect()
        })
        .collect();
    rows.sort();
    Ok(rows)
}

fn compare(ctx: &Catalog, plan: LogicalPlan, error: bool) {
    let expected = execute(ctx, &plan);
    assert_eq!(expected.is_err(), error, "{plan}\n{expected:?}");
    let optimized = Optimizer::default()
        .optimize_with_observer(plan, None, |round, rule, changed, plan| {
            if (rule == "EquivalencePropagation" || rule == "SharedCteFilters") && round == 7 {
                assert!(!changed, "{rule} failed to converge: {plan}");
            }
        })
        .unwrap();
    assert_eq!(execute(ctx, &optimized), expected, "{optimized}");
}

fn check(ctx: &Catalog, sql: &str, error: bool) {
    let SqlStatement::Query(plan) =
        sql_to_plan(sql, ctx).unwrap_or_else(|e| panic!("{sql}\n{e:?}"))
    else {
        panic!("{sql}")
    };
    compare(ctx, plan, error);
}

#[test]
fn equal_keys_with_distinct_representations() {
    let ctx = context();
    for sql in [
        "SELECT f, n FROM (SELECT f, COUNT(*) OVER (PARTITION BY
           TRY_CAST(COALESCE(f, CAST('-0' AS DOUBLE)) AS VARCHAR)) n FROM t) q
           WHERE TRY_CAST(COALESCE(f, CAST('0' AS DOUBLE)) AS VARCHAR) = '-0'",
        "SELECT v, n FROM (SELECT v, COUNT(*) OVER (PARTITION BY COALESCE(v,v)) n FROM variants) q
           WHERE TRY_CAST(COALESCE(v,v) AS DOUBLE) = CAST(900719925474098 AS DOUBLE)",
        "SELECT v, COUNT(*) FROM variants GROUP BY v HAVING TRY_CAST(v AS DOUBLE) = CAST(900719925474098 AS DOUBLE)",
        "SELECT f FROM (SELECT f FROM t UNION DISTINCT SELECT f FROM t WHERE FALSE) q
           WHERE TRY_CAST(f AS VARCHAR) = '-0'",
        "WITH c AS MATERIALIZED (SELECT f FROM t)
           SELECT f, u.k FROM c CROSS JOIN u
           WHERE (TRY_CAST(COALESCE(f, CAST('0' AS DOUBLE)) AS VARCHAR) = '-0' AND u.k = 0)
              OR (TRY_CAST(COALESCE(f, CAST('-0' AS DOUBLE)) AS VARCHAR) = '-0' AND u.k = 1)",
        "WITH c AS MATERIALIZED (SELECT f FROM t)
           SELECT f FROM c WHERE TRY_CAST(COALESCE(f, CAST('0' AS DOUBLE)) AS VARCHAR) = '-0'
           UNION ALL SELECT f FROM c WHERE TRY_CAST(COALESCE(f, CAST('-0' AS DOUBLE)) AS VARCHAR) = '-0'",
    ] {
        check(&ctx, sql, false);
    }
}

#[test]
fn preserve_evaluation_errors() {
    let ctx = context();
    let big_list = (1..=260)
        .map(|n| n.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let cte_budget_sql = format!(
        "WITH c AS MATERIALIZED (SELECT k, s FROM t)
           SELECT x FROM (SELECT k AS x FROM c WHERE CAST(s AS BIGINT) IN ({big_list})) q
           WHERE x = 1"
    );
    for sql in [
        cte_budget_sql.as_str(),
        "WITH c AS (SELECT k, MAX(CAST(s AS BIGINT)) AS n FROM t_hi GROUP BY k)
           SELECT n FROM c WHERE k < 4 AND 10 / n > 0
           UNION ALL
           SELECT n FROM c WHERE k < 5 AND 20 / n > 0",
        "WITH c AS (SELECT k, MAX(CAST(s AS BIGINT)) AS n FROM t_hi GROUP BY k)
           SELECT 10 / n FROM c WHERE k < 4
           UNION ALL
           SELECT 20 / n FROM c WHERE k < 5",
        "SELECT l.x, r.n
         FROM (
           SELECT k AS x FROM (SELECT k FROM t_hi WHERE k = 1 LIMIT 1) z WHERE k >= 1
         ) l
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.x = r.k",
        "SELECT l.x, l.b, r.n
         FROM (
           SELECT h.k AS x, u.b
           FROM (SELECT k FROM t_hi WHERE k = 1) h CROSS JOIN u
         ) l
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.x = r.k",
        "SELECT a.k, r.n
         FROM t a
         JOIN (SELECT k + 1 AS y FROM u WHERE k BETWEEN 0 AND 10) b
           ON a.a = b.y AND a.k <= 3
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON a.k = r.k",
        "SELECT a.k, r.n
         FROM t_hi a
         JOIN (SELECT TRIM(s) AS y FROM t_hi) b
           ON a.s = b.y AND a.k <= 3
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON a.k = r.k",
        "WITH c AS (SELECT k, TRIM(s) AS z FROM t_hi WHERE k <= 3)
         SELECT l.z, r.n
         FROM c l
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k
         UNION ALL
         SELECT z, k FROM c",
        "WITH c AS (SELECT f, MAX(CAST(s AS BIGINT)) AS n FROM t GROUP BY f)
           SELECT n FROM (SELECT DISTINCT c.f, c.n, u.k FROM c CROSS JOIN u) d
           WHERE f > CAST(1 AS DOUBLE) AND TRY_CAST(f AS VARCHAR) <> '3'
           UNION ALL
           SELECT n FROM (SELECT DISTINCT c.f, c.n, u.k FROM c CROSS JOIN u) e
           WHERE f < CAST(-1 AS DOUBLE) AND TRY_CAST(f AS VARCHAR) <> '4'",
        "SELECT l.k, r.n
         FROM (
           SELECT k FROM t_hi WHERE k <= 3
           UNION ALL
           SELECT k FROM (SELECT k FROM t_hi WHERE k <= 3 LIMIT 1) z WHERE k > 4
         ) l
         LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k",
        "WITH c AS (SELECT f, MAX(CAST(s AS BIGINT)) AS n FROM t GROUP BY f)
           SELECT n FROM (SELECT DISTINCT f, n FROM c) d
           WHERE f > CAST(1 AS DOUBLE) AND TRY_CAST(f AS VARCHAR) <> '3'
           UNION ALL
           SELECT n FROM (SELECT DISTINCT f, n FROM c) e
           WHERE f < CAST(-1 AS DOUBLE) AND TRY_CAST(f AS VARCHAR) <> '4'",
        "WITH c AS (SELECT p.s, p.n, u.v
                    FROM (SELECT k, s, CAST(s AS BIGINT) AS n FROM t_hi) p
                    CROSS JOIN UNNEST([p.k]) u(v))
           SELECT s, MAX(n), COUNT(v) FROM c GROUP BY s
           HAVING s < '4' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '3'
           UNION ALL
           SELECT s, MAX(n), COUNT(v) FROM c GROUP BY s
           HAVING s < '5' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '1'",
        "SELECT t.s, u.v FROM t_hi t CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) u(v)
           WHERE TRIM(t.s) < '4'",
        "WITH c AS (SELECT t.s, u.v FROM t_hi t CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) u(v))
           SELECT v FROM (SELECT DISTINCT s, v FROM c) d
           WHERE s < '4' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '3'
           UNION ALL
           SELECT v FROM (SELECT DISTINCT s, v FROM c) e
           WHERE s < '5' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '1'",
        "SELECT k FROM t WHERE (k = 0 AND 1 / c > 0) OR k = 0",
        "SELECT t.s, u.v FROM t LEFT JOIN LATERAL UNNEST(TRY_PARSE_JSON(t.s)) u(v)
           ON TRUE WHERE TRIM(t.s) = 'bad'",
        "SELECT * FROM ((SELECT k, s FROM t ORDER BY CAST(s AS BIGINT))
           EXCEPT SELECT k, s FROM t WHERE k = 6) q WHERE k = 1",
        "SELECT t.k FROM t JOIN u ON t.k = u.k
           WHERE (1 / t.c > 0 AND t.k = 1) OR (u.b = 3 AND t.k = 1)",
        "SELECT k, SUM(v) FROM totals GROUP BY ROLLUP(k) HAVING k IS NOT NULL",
        "SELECT * FROM (SELECT k, CAST(s AS BIGINT) AS n FROM t EXCEPT SELECT k, b FROM u) q WHERE k = 1",
        "SELECT t.k FROM t JOIN u ON t.k = u.k WHERE 1 / t.c > 0 AND t.a < u.b AND u.b < t.a",
        "SELECT t.s, u.v FROM t LEFT JOIN LATERAL UNNEST([CAST(t.s AS BIGINT)]) u(v)
           ON TRUE WHERE TRIM(t.s) = '1'",
        "SELECT k FROM (SELECT k FROM t INTERSECT SELECT k FROM u) q WHERE 10 / k > 0 AND k <> 0",
        "SELECT k, COUNT(*) FROM t GROUP BY k HAVING 10 / k > 0 AND k <> 0",
        "SELECT k FROM (SELECT DISTINCT k FROM t) q WHERE 10 / k > 0 AND k <> 0",
        "SELECT k, v FROM t LEFT JOIN LATERAL UNNEST([1]) u(v) ON TRUE WHERE 10 / k > 0 AND k <> 0",
        "SELECT y FROM (SELECT k + 1 AS y FROM t WHERE k <= 10) q WHERE 10 / (y - 1) > 0 AND y > 1",
        "SELECT n FROM (SELECT k + 1 AS y, CAST(s AS BIGINT) AS n FROM t WHERE k <= 10) q WHERE y > 1",
        "WITH c AS MATERIALIZED (SELECT k, CAST(s AS BIGINT) AS n FROM t) SELECT n FROM c WHERE k = 1",
        "SELECT n FROM (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) q WHERE k < n AND n <= 5",
        "SELECT k, COUNT(*), SUM(CAST(s AS BIGINT)) FROM t_hi GROUP BY k HAVING k < COUNT(*) AND COUNT(*) <= 5",
        "SELECT l.k, r.n FROM (VALUES (CAST(1 AS BIGINT)), (CAST(6 AS BIGINT))) l(k)
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t) r ON l.k = r.k",
        "SELECT l.b, r.n FROM (SELECT b FROM u WHERE k < b AND k >= 0) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t) r ON l.b = r.k",
        "SELECT n FROM (SELECT k + 1 AS y, n FROM (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi WHERE k <= 10) p) q WHERE y = 2",
        "SELECT n, rn FROM (SELECT k, n, ROW_NUMBER() OVER (PARTITION BY (k = 1)) rn
           FROM (SELECT k, SUM(CAST(s AS BIGINT)) n FROM t_hi GROUP BY k) p) q WHERE k = 1",
        "WITH c AS (SELECT k, CAST(s AS BIGINT) n FROM t_hi)
           SELECT n FROM (SELECT k + 1 y, n FROM c WHERE k <= 10) a WHERE y = 2
           UNION ALL
           SELECT n FROM (SELECT k + 1 y, n FROM c WHERE k <= 10) b WHERE y = 3",
        "SELECT l.k, r.b FROM (SELECT k, a, s FROM t WHERE a BETWEEN 1 AND 9) l
           CROSS JOIN u r WHERE CAST(l.s AS BIGINT) > 0 AND l.a + 1 = r.b",
        "WITH c AS MATERIALIZED (SELECT k, a FROM t WHERE a <= 5)
           SELECT l.k, r.n FROM (SELECT k FROM c WHERE k = a) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k",
        "SELECT l.k, r.n
           FROM (SELECT k, b FROM (SELECT k, b, k + 1 AS y FROM u WHERE k <= 10) p WHERE y = 2) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k
           WHERE (l.b = 2 AND r.n IS NULL) OR (l.b = 3 AND r.n = 1)",
        "SELECT l.k, r.b FROM t_hi l CROSS JOIN u r
           WHERE CAST(l.s AS BIGINT) > 0 AND l.k < r.b AND r.b <= 5",
        "WITH src AS MATERIALIZED (SELECT k, a FROM t)
           SELECT l.k, r.n FROM (SELECT k FROM src WHERE k = a AND (a <= 2 OR a = 4)) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k",
        "SELECT l.k, r.n
           FROM (SELECT k FROM (SELECT k, TRY_CAST(a AS INTEGER) AS i FROM t) p
             WHERE CAST(i AS BIGINT) = k AND i <= CAST(5 AS INTEGER)) l
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r ON l.k = r.k",
        "SELECT l.k, r.b FROM t_hi l LEFT JOIN u r ON l.k = r.k
           WHERE CAST(l.s AS BIGINT) > 0 AND ((l.k = 1 AND r.b = 1) OR (l.k = 2 AND r.b = 3))",
        "SELECT t.k FROM t JOIN u
           ON t.k = u.k AND 1 / t.c > 0 AND t.a < u.b WHERE u.b <= 3",
        "SELECT n FROM (SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY CAST(s AS BIGINT)) n FROM t) q WHERE k = 1",
        "SELECT k, SUM(CAST(s AS BIGINT)) FROM t WHERE k IS NULL OR k = 1 GROUP BY ROLLUP(k) HAVING k IS NOT NULL",
        "SELECT k, MAX(n) FROM (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) p GROUP BY ROLLUP(k) HAVING k = 1",
        "SELECT t.s, u.v FROM (SELECT k AS d, s FROM t) t LEFT JOIN LATERAL UNNEST([1]) u(v)
            ON 1 / t.d > 0 WHERE TRIM(t.s) = 'keep'",
        "SELECT t.s, u.v FROM t_hi t CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) AS u(v)
            WHERE TRIM(t.s) = '2'",
        "SELECT p.n, u.v
            FROM (SELECT k, s, CAST(s AS BIGINT) AS n FROM t_hi) p
            CROSS JOIN UNNEST([p.k]) u(v)
            WHERE TRIM(p.s) = '2'",
        "SELECT p.s, p.n, u.v
            FROM (SELECT k, s, MAX(CAST(s AS BIGINT)) AS n FROM t_hi GROUP BY k, s) p
            CROSS JOIN UNNEST([p.k]) u(v)
            WHERE TRIM(p.s) = '2'",
        "WITH c AS (
            SELECT t.s, u.v FROM t_hi t
            CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) u(v)
        )
        SELECT v FROM c WHERE s < '4' AND TRIM(s) <> '3'
        UNION ALL
        SELECT v FROM c WHERE s < '5' AND TRIM(s) <> '1'",
        "WITH c AS (
            SELECT t.s, u.v FROM t_hi t
            CROSS JOIN UNNEST([CAST(t.s AS BIGINT)]) u(v)
        )
        SELECT v FROM c WHERE s < '4' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '3'
        UNION ALL
        SELECT v FROM c WHERE s < '5' AND CAST(s AS BIGINT) > 0 AND TRIM(s) <> '1'",
        "SELECT a FROM t WHERE 1 / k > 0 AND a <= 100 AND k <= 100 AND a < k AND k < a",
        "SELECT a.k, r.n FROM t_hi a
           JOIN (SELECT s AS y FROM t_hi UNION ALL SELECT s FROM t) b
             ON a.s = b.y AND a.k <= 3
           LEFT JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r
             ON a.k = r.k",
        "WITH c AS (SELECT k, TRIM(s) AS z FROM t_hi WHERE k <= 3)
           SELECT l.z, r.n FROM c l
           FULL JOIN (SELECT k, CAST(s AS BIGINT) AS n FROM t_hi) r
             ON l.k = r.k
           WHERE l.z IS NOT NULL
           UNION ALL SELECT z, k FROM c",
    ] {
        check(&ctx, sql, true);
    }
}

#[test]
fn safe_rewrites() {
    let ctx = context();
    for sql in [
        "SELECT t.k FROM t JOIN u ON t.a < u.b AND u.b < t.a WHERE 1 / t.c > 0",
        "SELECT x, b FROM (SELECT DATE_ADD('day', 1, d) AS x, end_d AS b FROM t
           WHERE d <= DATE '2021-01-01' AND end_d <= DATE '2020-06-01') q WHERE x < b",
        "SELECT q.x, u.b FROM (SELECT TRY_CAST(s AS BIGINT) x FROM t) q JOIN u ON q.x < u.b WHERE u.b <= 5",
        "SELECT q.x, u.b FROM (SELECT DISTINCT TRY_CAST(s AS BIGINT) x FROM t) q JOIN u ON q.x < u.b WHERE u.b <= 5",
        "SELECT x, n FROM (SELECT TRY_CAST(s AS BIGINT) AS x, COUNT(*) AS n FROM t GROUP BY TRY_CAST(s AS BIGINT)) q WHERE x < n AND n <= 5",
        "SELECT f FROM t WHERE a < 100",
        "SELECT f FROM (SELECT DISTINCT f FROM t) q WHERE f > 0",
        "SELECT a FROM t WHERE a <= 100 AND k <= 100 AND a < k AND k < a",
        "SELECT y FROM (SELECT a + 5 AS y FROM t WHERE a <= 100) q WHERE y > 10",
        "SELECT y FROM (SELECT DATE_ADD('day', 7, d) AS y FROM t WHERE d <= DATE '2000-01-01') q WHERE y >= DATE '1970-01-09'",
        "SELECT k FROM (SELECT k FROM t INTERSECT SELECT k FROM u) q WHERE k > 0",
        "SELECT k FROM (SELECT k FROM t EXCEPT SELECT k FROM u) q WHERE k > 0",
        "SELECT ts, n FROM (SELECT ts, COUNT(*) OVER (PARTITION BY CAST(ts AS DATE)) n FROM t) q WHERE CAST(ts AS DATE) >= DATE '1970-01-01'",
        "SELECT k, COUNT(*) FROM t GROUP BY ROLLUP(k) HAVING k IS NOT NULL",
        "WITH c AS MATERIALIZED (SELECT DATE_ADD('day', 1, d) AS x FROM t WHERE d <= DATE '2021-01-01')
           SELECT x FROM c WHERE x <= DATE '2020-06-01'",
        "WITH c AS MATERIALIZED (SELECT d, end_d FROM t WHERE d <= DATE '2021-01-01' AND end_d >= DATE '1970-01-01')
           SELECT x, b FROM (SELECT DATE_ADD('day', 1, d) AS x, end_d AS b FROM c) q WHERE x > b",
        "WITH c AS MATERIALIZED (SELECT k FROM t), d AS MATERIALIZED (SELECT k FROM c UNION ALL SELECT k FROM c)
           SELECT k FROM d WHERE k BETWEEN 1 AND 2 UNION ALL SELECT k FROM d WHERE k = 0",
    ] {
        check(&ctx, sql, false);
    }
    for op in ["UNION ALL", "INTERSECT", "EXCEPT"] {
        check(
            &ctx,
            &format!(
                "SELECT q.x, u.b FROM (SELECT TRY_CAST(s AS BIGINT) AS x FROM t
            {op} SELECT TRY_CAST(s AS BIGINT) AS y FROM t) q JOIN u ON q.x < u.b WHERE u.b <= 5"
            ),
            false,
        );
    }
}

#[test]
fn asymmetric_materialized_diamonds() {
    let build = |depth: usize| {
        let mut sql = String::from("WITH c0 AS MATERIALIZED (SELECT s FROM t)");
        for i in 0..depth {
            // UNION keeps the number of executed rows bounded independently of depth.
            sql.push_str(&format!(
                ", c{} AS MATERIALIZED (SELECT LTRIM(s) AS s FROM c{i}
                 UNION SELECT RTRIM(s) AS s FROM c{i})",
                i + 1
            ));
        }
        format!("{sql} SELECT s FROM c{depth} WHERE s = '1'")
    };
    let ctx = context();
    // 20-level asymmetric diamond must optimize cleanly without exponential blowup.
    let SqlStatement::Query(deep_plan) = sql_to_plan(&build(20), &ctx).unwrap() else {
        panic!("expected query")
    };
    let optimized = Optimizer::new().optimize(deep_plan).unwrap();
    let mut filter_nodes = 0usize;
    optimized.any_expr(&mut |_| {
        filter_nodes += 1;
        false
    });
    assert!(
        filter_nodes < 5_000,
        "unexpected expression growth: {filter_nodes}"
    );
    // Execute differential parity on a 6-level asymmetric diamond (2^6 paths, safe on 2 MiB debug
    // stack).
    check(&ctx, &build(6), false);
}

fn filter(input: LogicalPlan, predicate: Expr) -> LogicalPlan {
    LogicalPlan::Filter {
        input: Box::new(input),
        predicate,
    }
}

#[test]
fn advisory_filters_and_malformed_expand() {
    let ctx = context();
    let mut scan = TableScanSpec::new("t", ctx.table_schema("t").unwrap());
    scan.filters.push(col("a").lte(lit(3i64)));
    compare(
        &ctx,
        filter(LogicalPlan::TableScan(scan), col("k").lt(col("a"))),
        false,
    );
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let schema2 = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("a", DataType::Int64, true),
    ]);
    for v in [
        ScalarValue::Float64(f64::NAN),
        ScalarValue::Null(DataType::Null),
    ] {
        let expand = LogicalPlan::Expand {
            input: Box::new(LogicalPlan::EmptyRelation {
                produce_one_row: true,
                schema: Schema::empty(),
            }),
            projections: vec![vec![lit(v.clone())]],
            schema: schema.clone(),
        };
        compare(&ctx, filter(expand, col("k").eq(lit(1i64))), true);
        // Contradiction detected only by EquivalencePropagation must not collapse malformed Expand.
        let malformed_cycle = LogicalPlan::Expand {
            input: Box::new(LogicalPlan::EmptyRelation {
                produce_one_row: true,
                schema: Schema::empty(),
            }),
            projections: vec![vec![lit(v), lit(1i64)]],
            schema: schema2.clone(),
        };
        compare(
            &ctx,
            filter(
                malformed_cycle,
                col("k").lt(col("a")).and(col("a").lt(col("k"))),
            ),
            true,
        );
    }
}

#[test]
fn common_expand_preserves_signed_zero_in_values_and_project_literals() {
    let ctx = Catalog::default();
    let schema = Schema::new(vec![Field::new("x", DataType::Float64, false)]);
    for projected in [false, true] {
        let expand = |v: f64| {
            let input = if projected {
                LogicalPlan::Project {
                    input: Box::new(LogicalPlan::EmptyRelation {
                        produce_one_row: true,
                        schema: Schema::empty(),
                    }),
                    exprs: vec![lit(v)],
                    schema: schema.clone(),
                }
            } else {
                LogicalPlan::Values {
                    rows: vec![vec![ScalarValue::Float64(v)]],
                    schema: schema.clone(),
                }
            };
            LogicalPlan::Expand {
                input: Box::new(input),
                projections: vec![vec![col_ref(schema.field(0))]],
                schema: schema.clone(),
            }
        };
        let plan = LogicalPlan::Union {
            inputs: vec![expand(-0.0), expand(0.0)],
            all: true,
            schema: schema.clone(),
        };
        let shared = CommonSubplans.optimize(plan.clone()).unwrap().0;
        assert_eq!(
            execute(&ctx, &shared).unwrap(),
            [["f64:0"], ["f64:8000000000000000"]]
        );
        compare(&ctx, plan, false);
    }
}

#[test]
fn expand_preserves_signed_zero_after_tag_pruning() {
    let ctx = context();
    let scan = TableScanSpec::new("t", ctx.table_schema("t").unwrap());
    let f = col_ref(scan.schema.field(2));
    let fill = |v: f64| scalar_fn(ScalarFunc::Coalesce, vec![f.clone(), lit(v)]);
    let expand = LogicalPlan::Expand {
        input: Box::new(LogicalPlan::TableScan(scan)),
        projections: vec![
            vec![fill(0.0), lit(0i64)],
            vec![fill(-0.0), lit(1i64)],
            vec![lit(ScalarValue::Null(DataType::Float64)), lit(2i64)],
        ],
        schema: Schema::new(vec![
            Field::new("x", DataType::Float64, true),
            Field::new("tag", DataType::Int64, false),
        ]),
    };
    let predicate = col("tag")
        .lt(lit(2i64))
        .and(try_cast(col("x"), DataType::Utf8).eq(lit("-0")));
    let plan = filter(expand, predicate);
    assert_eq!(execute(&ctx, &plan).unwrap().len(), 3);
    compare(&ctx, plan, false);
}

#[test]
fn expand_preserves_sibling_cast_errors() {
    let ctx = context();
    let scan = TableScanSpec::new("t", ctx.table_schema("t").unwrap());
    let expand = |input| LogicalPlan::Expand {
        input: Box::new(input),
        projections: vec![
            vec![col("a"), goose_ir::cast(col("s"), DataType::Int64)],
            vec![col("a"), lit(ScalarValue::Null(DataType::Int64))],
        ],
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let source = LogicalPlan::TableScan(scan);
    let pred = col("a").lt(col("n")).and(col("n").lte(lit(2i64)));
    compare(&ctx, filter(expand(source.clone()), pred), true);
    let projected = |input| LogicalPlan::Project {
        schema: Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        input: Box::new(filter(expand(input), col("a").eq(lit(1i64)))),
        exprs: vec![col("a")],
    };
    compare(&ctx, projected(source.clone()), true);
    // Consumer demand must retain s for the same fallible alternative.
    let consumer = LogicalPlan::CteRef {
        id: 1,
        schema: source.schema(),
    };
    compare(&ctx, materialized(source, projected(consumer)), true);
}

#[test]
fn repeated_projections_and_join_chains() {
    let ctx = context();
    let mut body = "SELECT s FROM t".to_string();
    for _ in 0..20 {
        body = format!("SELECT COALESCE(s,s) AS s FROM ({body}) q");
    }
    check(
        &ctx,
        &format!("WITH c AS MATERIALIZED ({body}) SELECT s FROM c WHERE s = '1'"),
        false,
    );
    // 20-level constant-folding chain (k = 1 -> true AND true) legitimately folds
    // one projection per round across 20 layers, so verify parity + size budget directly.
    let mut body = "SELECT k = 1 AS s FROM t".to_string();
    for _ in 0..20 {
        body = format!("SELECT (s AND s) AS s FROM ({body}) q");
    }
    let sql = format!("WITH c AS MATERIALIZED ({body}) SELECT s FROM c WHERE s");
    let SqlStatement::Query(plan) = sql_to_plan(&sql, &ctx).unwrap() else {
        panic!("{sql}")
    };
    let expected = execute(&ctx, &plan).unwrap();
    let optimized = Optimizer::new().optimize(plan).unwrap();
    assert_eq!(execute(&ctx, &optimized).unwrap(), expected, "{optimized}");

    // Non-deduplicatable 20-level conjunction hits the cumulative 256-node budget and converges.
    let build_non_dedup = |depth: usize| {
        let mut body = "SELECT a > 0 AS s FROM t".to_string();
        for _ in 0..depth {
            body = format!("SELECT (s AND COALESCE(s, TRUE)) AS s FROM ({body}) q");
        }
        format!("WITH c AS MATERIALIZED ({body}) SELECT s FROM c WHERE s")
    };
    let deep_sql = build_non_dedup(20);
    let SqlStatement::Query(deep_plan) = sql_to_plan(&deep_sql, &ctx).unwrap() else {
        panic!("{deep_sql}")
    };
    let deep_opt = Optimizer::new()
        .optimize_with_observer(deep_plan, None, |round, rule, changed, plan| {
            if rule == "EquivalencePropagation" && round == 7 {
                assert!(!changed, "inference failed to converge: {plan}");
            }
        })
        .unwrap();
    fn check_filter_budget(plan: &LogicalPlan) {
        if let LogicalPlan::Filter { predicate, .. } = plan {
            let mut nodes = 0usize;
            predicate.any_expr(&mut |_| {
                nodes += 1;
                false
            });
            assert!(nodes <= 256, "filter exceeded budget: {nodes} in {plan}");
        }
        for child in plan.children() {
            check_filter_budget(child);
        }
    }
    check_filter_budget(&deep_opt);
    check(&ctx, &build_non_dedup(8), false);
    let mut sql = String::from("SELECT t0.k FROM t t0");
    for i in 1..12 {
        sql.push_str(&format!(" JOIN t t{i} ON t{}.k = t{i}.k", i - 1));
    }
    check(&ctx, &sql, false);
}

#[test]
fn mixed_column_identities() {
    let ctx = context();
    let field = |q: &str, name: &str| Field::new(name, DataType::Int64, false).with_qualifier(q);
    let l = Schema::new(vec![
        field("l", "x").with_id(ColumnId(1)),
        field("l", "y").with_id(ColumnId(2)),
    ]);
    let r = Schema::new(vec![field("r", "x")]);
    let schema = l.merge(&r);
    let predicate = qualified_col("r", "x")
        .lt(col_ref(l.field(1)))
        .and(col_ref(l.field(1)).lte(lit(3i64)));
    let values = |schema, row: Vec<i64>| LogicalPlan::Values {
        schema,
        rows: vec![row.into_iter().map(ScalarValue::Int64).collect()],
    };
    let pair = |a: &str, b: &str| {
        Schema::new(vec![
            Field::new(a, DataType::Int64, false),
            Field::new(b, DataType::Int64, false),
        ])
    };
    let project = LogicalPlan::Project {
        input: Box::new(values(pair("k", "a"), vec![0, 8])),
        exprs: vec![col("a").alias("k"), col("k").alias("original")],
        schema: pair("k", "original"),
    };
    let k = col_with_id(ColumnId(17), None, "k", DataType::Int64);
    compare(&ctx, filter(project, k.eq(lit(8i64))), false);
    let expand = LogicalPlan::Expand {
        input: Box::new(values(pair("a", "b"), vec![1, 2])),
        projections: vec![
            vec![col("a"), col("b")],
            vec![lit(ScalarValue::Null(DataType::Int64)); 2],
        ],
        schema: Schema::new(
            ["l", "r"]
                .map(|q| Field::new("x", DataType::Int64, true).with_qualifier(q))
                .to_vec(),
        ),
    };
    compare(
        &ctx,
        filter(expand, qualified_col("l", "x").eq(lit(1i64))),
        false,
    );
    let join = LogicalPlan::Join {
        left: Box::new(values(l, vec![99, 2])),
        right: Box::new(values(r, vec![1])),
        join_type: JoinType::Cross,
        on: vec![],
        filter: None,
        schema: schema.clone(),
    };
    compare(&ctx, filter(join, predicate), false);
    let branch = values(
        Schema::new(["a", "b", "c"].map(|name| field("t", name)).to_vec()),
        vec![99, 2, 1],
    );
    let union = LogicalPlan::Union {
        schema,
        all: true,
        inputs: vec![branch.clone(), branch],
    };
    compare(
        &ctx,
        filter(union, qualified_col("r", "x").lt(lit(3i64))),
        false,
    );
    // One-sided offset::safe_equality must not push below a fallible projection and drop failing
    // rows.
    check(
        &ctx,
        "SELECT l.n, r.k FROM (SELECT x, y, CAST(s AS BIGINT) AS n FROM (VALUES (1,3,'bad'),(3,4,'7')) t(x,y,s)) l CROSS JOIN (VALUES (5),(6)) r(k) WHERE l.x + 1 = l.y",
        true,
    );
}

fn qualified_int(q: &str, name: &str) -> Expr {
    goose_ir::col_typed(Some(q.into()), name, DataType::Int64)
}

#[test]
fn mark_and_scalar_filters_read_the_appended_boolean() {
    let ctx = context();
    for join_type in [JoinType::LeftMark, JoinType::LeftMarkIn, JoinType::Single] {
        let left = LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("m", DataType::Boolean, false),
            ]),
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Boolean(false)]],
        };
        let (right, on) = if join_type == JoinType::Single {
            (
                LogicalPlan::Values {
                    schema: Schema::new(vec![Field::new("v", DataType::Boolean, false)]),
                    rows: vec![vec![ScalarValue::Boolean(true)]],
                },
                vec![],
            )
        } else {
            let right = LogicalPlan::Values {
                schema: Schema::new(vec![Field::new("j", DataType::Int64, false)]),
                rows: vec![vec![ScalarValue::Int64(1)]],
            };
            let keys = (
                col_ref(left.schema().field(0)),
                col_ref(right.schema().field(0)),
            );
            (right, vec![keys])
        };
        let result = Field::new("m", DataType::Boolean, join_type != JoinType::LeftMark)
            .with_id(ColumnId(17));
        let mut schema = left.schema();
        schema.fields.push(result.clone());
        let join = LogicalPlan::Join {
            on,
            left: Box::new(left),
            right: Box::new(right),
            join_type,
            filter: None,
            schema,
        };
        let plan = filter(join, col_ref(&result));
        assert_eq!(
            execute(&ctx, &plan).unwrap(),
            [["Int64(1)", "Boolean(false)", "Boolean(true)"]]
        );
        compare(&ctx, plan, false);
    }
}

fn qualified_pair(first: &str, second: &str) -> Schema {
    Schema::new(
        [first, second]
            .map(|q| Field::new("x", DataType::Int64, false).with_qualifier(q))
            .to_vec(),
    )
}

fn compare_scalar_expand(exprs: [Expr; 2], data_type: DataType, expected: [&str; 2]) {
    let ctx = Catalog::default();
    let input = Box::new(LogicalPlan::EmptyRelation {
        produce_one_row: true,
        schema: Schema::empty(),
    });
    let schema = Schema::new(
        ["a", "b"]
            .map(|name| Field::new(name, data_type.clone(), true))
            .to_vec(),
    );
    // Physical planning requires decorrelation. Project lifts each scalar
    // independently, giving a control without Expand's shared cache.
    let control = LogicalPlan::Project {
        input: input.clone(),
        exprs: exprs.to_vec(),
        schema: schema.clone(),
    };
    let control = SubqueryDecorrelation.optimize(control).unwrap().0;
    let rows = execute(&ctx, &control).unwrap();
    assert_eq!(rows, [expected]);
    let expand = LogicalPlan::Expand {
        input,
        projections: vec![exprs.to_vec()],
        schema,
    };
    let lifted = SubqueryDecorrelation.optimize(expand.clone()).unwrap().0;
    assert_eq!(execute(&ctx, &lifted).unwrap(), rows);
    let optimized = Optimizer::default().optimize(expand).unwrap();
    assert_eq!(execute(&ctx, &optimized).unwrap(), rows);
}

#[test]
fn expanded_scalar_subqueries_resolve_their_own_input_qualifiers() {
    let scalar = |schema| {
        Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Values {
                schema,
                rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]],
            }),
            exprs: vec![missing_id("l")],
            schema: Schema::new(vec![Field::new("x", DataType::Int64, false)]),
        }))
    };
    compare_scalar_expand(
        [
            scalar(qualified_pair("l", "r")),
            scalar(qualified_pair("r", "l")),
        ],
        DataType::Int64,
        ["Int64(1)", "Int64(2)"],
    );
}

#[test]
fn expanded_scalar_values_preserve_signed_zero() {
    let scalar = |v| {
        Expr::ScalarSubquery(Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("x", DataType::Float64, false)]),
            rows: vec![vec![ScalarValue::Float64(v)]],
        }))
    };
    compare_scalar_expand(
        [scalar(-0.0), scalar(0.0)],
        DataType::Float64,
        ["f64:8000000000000000", "f64:0"],
    );
}

#[test]
fn expanded_scalar_default_groups_preserve_signed_zero() {
    let scalar = |v| {
        let schema = Schema::new(vec![Field::new("x", DataType::Float64, false)]);
        Expr::ScalarSubquery(Box::new(LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Values {
                schema: schema.clone(),
                rows: vec![],
            }),
            group_exprs: vec![col_ref(schema.field(0))],
            aggr_exprs: vec![],
            default_groups: vec![vec![ScalarValue::Float64(v)]],
            schema,
        }))
    };
    compare_scalar_expand(
        [scalar(-0.0), scalar(0.0)],
        DataType::Float64,
        ["f64:8000000000000000", "f64:0"],
    );
}

fn assert_decorrelated_row<const N: usize>(plan: LogicalPlan, row: [&str; N]) {
    let ctx = Catalog::default();
    let lifted = SubqueryDecorrelation.optimize(plan.clone()).unwrap().0;
    assert_eq!(execute(&ctx, &lifted).unwrap(), [row]);
    let optimized = Optimizer::default().optimize(plan).unwrap();
    assert_eq!(execute(&ctx, &optimized), execute(&ctx, &lifted));
}

fn outer_pair(right: i64) -> LogicalPlan {
    LogicalPlan::Values {
        schema: Schema::new(
            ["l", "r"]
                .map(|q| Field::new("o", DataType::Int64, false).with_qualifier(q))
                .to_vec(),
        ),
        rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(right)]],
    }
}

fn outer_o(id: ColumnId, qualifier: Option<&str>) -> Expr {
    Expr::OuterColumn {
        id,
        qualifier: qualifier.map(str::to_owned),
        name: "o".into(),
        data_type: DataType::Int64,
        nullable: false,
        depth: 1,
    }
}

fn single_value(field: Field, value: i64) -> LogicalPlan {
    LogicalPlan::Values {
        schema: Schema::new(vec![field]),
        rows: vec![vec![ScalarValue::Int64(value)]],
    }
}

#[test]
fn exists_ignores_duplicate_unused_input_names() {
    let inner = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("x", DataType::Int64, false); 2]),
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]],
        }),
        exprs: vec![lit(1i64)],
        schema: Schema::new(vec![Field::new("one", DataType::Int64, false)]),
    };
    let plan = LogicalPlan::Project {
        input: Box::new(LogicalPlan::EmptyRelation {
            produce_one_row: true,
            schema: Schema::empty(),
        }),
        exprs: vec![Expr::Exists {
            subquery: Box::new(inner),
            negated: false,
        }],
        schema: Schema::new(vec![Field::new("v", DataType::Boolean, false)]),
    };
    assert_decorrelated_row(plan, ["Boolean(true)"]);
}

#[test]
fn exists_private_join_key_ignores_unused_duplicate_payloads() {
    let x = Field::new("x", DataType::Int64, false);
    let y = Field::new("y", DataType::Int64, false);
    let left = single_value(x.clone(), 1);
    let right = filter(
        LogicalPlan::Values {
            schema: Schema::new(vec![x, y.clone(), y]),
            rows: vec![vec![
                ScalarValue::Int64(9),
                ScalarValue::Int64(2),
                ScalarValue::Int64(3),
            ]],
        },
        outer_o(ColumnId::UNBOUND, None).eq(col("x")),
    );
    let inner = LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        join_type: JoinType::Cross,
        on: vec![],
        filter: None,
    };
    let plan = LogicalPlan::Project {
        input: Box::new(single_value(Field::new("o", DataType::Int64, false), 9)),
        exprs: vec![Expr::Exists {
            subquery: Box::new(inner),
            negated: false,
        }],
        schema: Schema::new(vec![Field::new("v", DataType::Boolean, false)]),
    };
    assert_decorrelated_row(plan, ["Boolean(true)"]);
}

#[test]
fn private_join_projection_retains_consumers_and_unaliased_keys() {
    let int = |name| Field::new(name, DataType::Int64, false);
    let left = single_value(int("x"), 1);
    let outer = outer_o(ColumnId::UNBOUND, None);
    let right = filter(
        LogicalPlan::Values {
            schema: Schema::new(["x", "z", "k", "f", "v", "y", "y"].map(int).to_vec()),
            rows: vec![[9, 9, 1, 4, 7, 2, 3].map(ScalarValue::Int64).to_vec()],
        },
        outer.clone().eq(col("x")).and(outer.eq(col("z"))),
    );
    let joined = LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        join_type: JoinType::Inner,
        on: vec![(col("x"), col("k"))],
        filter: Some(col("f").eq(lit(4i64))),
    };
    let output = Schema::new(vec![int("v")]);
    let plan = LogicalPlan::Project {
        input: Box::new(single_value(int("o"), 9)),
        exprs: vec![Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
            input: Box::new(joined),
            exprs: vec![col("v")],
            schema: output.clone(),
        }))],
        schema: output,
    };
    assert_decorrelated_row(plan, ["Int64(7)"]);
}

#[test]
fn lifted_correlation_keeps_the_right_child_slot() {
    let x = Field::new("x", DataType::Int64, false);
    for (l, r) in [
        (x.clone().with_qualifier("l"), x.clone().with_qualifier("r")),
        (x.clone(), x),
    ] {
        let left = single_value(l, 1);
        let right = filter(
            single_value(r, 9),
            outer_o(ColumnId::UNBOUND, None).eq(col_with_id(
                ColumnId(17),
                None,
                "x",
                DataType::Int64,
            )),
        );
        let joined = LogicalPlan::Join {
            schema: left.schema().merge(&right.schema()),
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Cross,
            on: vec![],
            filter: None,
        };
        let output = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let plan = LogicalPlan::Project {
            input: Box::new(single_value(Field::new("o", DataType::Int64, false), 9)),
            exprs: vec![Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
                input: Box::new(joined),
                exprs: vec![lit(7i64).alias("v")],
                schema: output.clone(),
            }))],
            schema: output,
        };
        assert_decorrelated_row(plan, ["Int64(7)"]);
    }
}

#[test]
fn lateral_filter_binds_the_local_operand_before_merging_inputs() {
    let o = Field::new("o", DataType::Int64, false);
    let left = single_value(o.clone().with_qualifier("l"), 5);
    let right = filter(
        single_value(o.with_qualifier("r"), 7),
        col("o").gt(outer_o(ColumnId(17), Some("l"))),
    );
    let plan = LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        join_type: JoinType::Cross,
        on: vec![],
        filter: None,
    };
    assert_decorrelated_row(plan, ["Int64(5)", "Int64(7)"]);
}

#[test]
fn lateral_empty_group_defaults_follow_qualified_output_slots() {
    let left = single_value(Field::new("o", DataType::Int64, false), 0);
    let inner = single_value(Field::new("j", DataType::Int64, false), 1);
    let schema = Schema::new(vec![
        Field::new("v", DataType::Int64, false).with_qualifier("a"),
        Field::new("v", DataType::Int64, true).with_qualifier("b"),
    ]);
    let aggregate = LogicalPlan::Aggregate {
        aggr_exprs: vec![
            goose_ir::count_star().alias("v"),
            goose_ir::max(col_ref(inner.schema().field(0))).alias("v"),
        ],
        input: Box::new(filter(inner, outer_o(ColumnId::UNBOUND, None).eq(col("j")))),
        group_exprs: vec![],
        default_groups: vec![],
        schema: schema.clone(),
    };
    let join = |right: LogicalPlan, join_type, on| LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left.clone()),
        right: Box::new(right),
        join_type,
        on,
        filter: None,
    };
    let row = ["Int64(0)", "Int64(0)", "Null(Int64)"];
    assert_decorrelated_row(join(aggregate.clone(), JoinType::Cross, vec![]), row);
    let distinct = LogicalPlan::Distinct {
        input: Box::new(aggregate.clone()),
    };
    assert_decorrelated_row(join(distinct, JoinType::Cross, vec![]), row);
    let plan = join(
        aggregate.clone(),
        JoinType::Inner,
        vec![(col("o"), qualified_int("b", "v"))],
    );
    let ctx = Catalog::default();
    let lifted = SubqueryDecorrelation.optimize(plan.clone()).unwrap().0;
    assert!(execute(&ctx, &lifted).unwrap().is_empty(), "{lifted}");
    let optimized = Optimizer::default().optimize(plan).unwrap();
    assert!(execute(&ctx, &optimized).unwrap().is_empty(), "{optimized}");

    // HAVING and a projection above the aggregate must use the same slots.
    let having = filter(aggregate, goose_ir::is_null(qualified_int("b", "v")));
    let projected = LogicalPlan::Project {
        input: Box::new(having),
        exprs: vec![qualified_int("a", "v"), qualified_int("b", "v")],
        schema,
    };
    assert_decorrelated_row(join(projected, JoinType::Cross, vec![]), row);
}

#[test]
fn lateral_projection_resolves_local_and_outer_columns_separately() {
    let o = Field::new("o", DataType::Int64, false);
    for qualified in [true, false] {
        let field = |q| {
            if qualified {
                o.clone().with_qualifier(q)
            } else {
                o.clone()
            }
        };
        let left = single_value(field("l"), 5);
        let value = if qualified {
            binary(outer_o(ColumnId(17), Some("l")), BinaryOp::Add, col("o"))
        } else {
            outer_o(ColumnId::UNBOUND, None)
        };
        let right = LogicalPlan::Project {
            input: Box::new(single_value(field("r"), 7)),
            exprs: vec![value.alias("v")],
            schema: Schema::new(vec![Field::new("v", DataType::Int64, false)]),
        };
        let plan = LogicalPlan::Join {
            schema: left.schema().merge(&right.schema()),
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Cross,
            on: vec![],
            filter: None,
        };
        assert_decorrelated_row(
            plan,
            ["Int64(5)", if qualified { "Int64(12)" } else { "Int64(5)" }],
        );
    }
}

#[test]
fn lateral_on_preserves_both_operands_with_and_without_empty_defaults() {
    let ctx = Catalog::default();
    let o = Field::new("o", DataType::Int64, false);
    let left = single_value(o.clone().with_qualifier("l"), 5);
    let input = single_value(Field::new("j", DataType::Int64, false), 6);
    let outer = outer_o(ColumnId(17), Some("l"));
    let aggregate = LogicalPlan::Aggregate {
        input: Box::new(filter(input.clone(), outer.clone().eq(lit(5i64)))),
        group_exprs: vec![],
        aggr_exprs: vec![goose_ir::max(col_ref(input.schema().field(0))).alias("j")],
        default_groups: vec![],
        schema: input.schema(),
    };
    // The empty aggregate still emits one row with j = 6 for the absent key.
    let missing = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Aggregate {
            input: Box::new(filter(input.clone(), outer.clone().eq(col("j")))),
            group_exprs: vec![],
            aggr_exprs: vec![goose_ir::count_star().alias("n")],
            default_groups: vec![],
            schema: Schema::new(vec![Field::new("n", DataType::Int64, false)]),
        }),
        exprs: vec![lit(6i64).alias("j")],
        schema: input.schema(),
    };
    for input in [input, aggregate, missing] {
        let right = LogicalPlan::Project {
            input: Box::new(input),
            exprs: vec![col("j").alias("o"), outer.clone().alias("v")],
            schema: Schema::new(vec![
                o.clone().with_qualifier("r"),
                Field::new("v", DataType::Int64, false),
            ]),
        };
        for residual in [false, true] {
            let l = qualified_int("l", "o");
            let r = qualified_int("r", "o");
            let plan = LogicalPlan::Join {
                schema: left.schema().merge(&right.schema()),
                left: Box::new(left.clone()),
                right: Box::new(right.clone()),
                join_type: JoinType::Inner,
                on: if residual {
                    vec![]
                } else {
                    vec![(l.clone(), r.clone())]
                },
                filter: residual.then(|| l.eq(r)),
            };
            let lifted = SubqueryDecorrelation.optimize(plan.clone()).unwrap().0;
            assert!(execute(&ctx, &lifted).unwrap().is_empty(), "{lifted}");
            let optimized = Optimizer::default().optimize(plan).unwrap();
            assert!(execute(&ctx, &optimized).unwrap().is_empty(), "{optimized}");
        }
    }
}

#[test]
fn correlated_predicate_preserves_the_inner_fallback_slot() {
    let mut schema = qualified_pair("l", "r");
    schema.fields[0].id = Some(ColumnId(42));
    let inner = filter(
        LogicalPlan::Values {
            schema,
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(9)]],
        },
        outer_o(ColumnId::UNBOUND, Some("r")).eq(missing_id("r")),
    );
    let output = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    let scalar = LogicalPlan::Project {
        input: Box::new(outer_pair(9)),
        exprs: vec![Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
            input: Box::new(inner.clone()),
            exprs: vec![lit(7i64).alias("v")],
            schema: output.clone(),
        }))],
        schema: output,
    };
    assert_decorrelated_row(scalar, ["Int64(7)"]);
    // EXISTS renames the original input directly, without a pulled projection.
    let exists = LogicalPlan::Project {
        input: Box::new(outer_pair(9)),
        exprs: vec![Expr::Exists {
            subquery: Box::new(inner),
            negated: false,
        }],
        schema: Schema::new(vec![Field::new("v", DataType::Boolean, false)]),
    };
    assert_decorrelated_row(exists, ["Boolean(true)"]);
}

#[test]
fn lateral_correlation_preserves_the_outer_fallback_slot() {
    let left = outer_pair(5);
    let input = LogicalPlan::Values {
        schema: Schema::new(vec![Field::new("j", DataType::Int64, false)]),
        rows: vec![vec![ScalarValue::Int64(5)]],
    };
    let outer = outer_o(ColumnId(17), Some("r"));
    let join = |right: LogicalPlan| LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left.clone()),
        right: Box::new(right),
        join_type: JoinType::Cross,
        on: vec![],
        filter: None,
    };
    let row = ["Int64(1)", "Int64(5)", "Int64(5)"];
    assert_decorrelated_row(join(filter(input.clone(), outer.clone().eq(col("j")))), row);
    let projection = LogicalPlan::Project {
        input: Box::new(input),
        exprs: vec![outer.alias("v")],
        schema: Schema::new(vec![Field::new("v", DataType::Int64, false)]),
    };
    assert_decorrelated_row(join(projection), row);
}

fn check_correlated_scalar_project(
    input: LogicalPlan,
    qualifier: Option<&str>,
    schema: Schema,
    x: Expr,
) {
    let inner = LogicalPlan::Values {
        schema,
        rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(9)]],
    };
    let outer = outer_o(ColumnId::UNBOUND, qualifier);
    let output = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
    let plan = LogicalPlan::Project {
        input: Box::new(input),
        exprs: vec![Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
            input: Box::new(inner),
            exprs: vec![binary(outer, BinaryOp::Add, x)],
            schema: output.clone(),
        }))],
        schema: output,
    };
    assert_decorrelated_row(plan, ["Int64(14)"]);
}

#[test]
fn correlated_scalar_project_preserves_qualified_fallback_slot() {
    let input = LogicalPlan::Values {
        schema: Schema::new(vec![Field::new("o", DataType::Int64, false)]),
        rows: vec![vec![ScalarValue::Int64(5)]],
    };
    let mut schema = qualified_pair("l", "r");
    schema.fields[0].id = Some(ColumnId(42));
    check_correlated_scalar_project(input.clone(), None, schema.clone(), missing_id("r"));
    schema.fields[1].id = Some(ColumnId::UNBOUND);
    check_correlated_scalar_project(input, None, schema, qualified_int("r", "x"));
}

#[test]
fn correlated_scalar_project_preserves_the_outer_qualifier() {
    check_correlated_scalar_project(
        outer_pair(5),
        Some("r"),
        qualified_pair("l", "r"),
        qualified_int("r", "x"),
    );
}

#[test]
fn materialized_cte_replays_renamed_columns_by_position() {
    let ctx = context();
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::Values {
                schema: qualified_pair("l", "r"),
                rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(99)]],
            },
        }],
        body: Box::new(filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: qualified_pair("r", "l"),
            },
            qualified_int("r", "x").eq(lit(1i64)),
        )),
    };
    assert_eq!(execute(&ctx, &plan).unwrap(), [["Int64(1)", "Int64(99)"]]);
    compare(&ctx, plan, false);
}

fn materialized(producer: LogicalPlan, body: LogicalPlan) -> LogicalPlan {
    LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: producer,
        }],
        body: Box::new(body),
    }
}

#[test]
fn reordered_cte_consumer_replays_by_key() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
    ]);
    let consumer = LogicalPlan::CteRef {
        id: 1,
        schema: schema.project(&[1, 0]).unwrap(),
    };
    let producer = LogicalPlan::Values {
        schema,
        rows: [[7, 99], [2, 1]]
            .map(|r| r.map(ScalarValue::Int64).to_vec())
            .to_vec(),
    };
    let scope = HashMap::from([(1, LogicalProperties::derive(&producer))]);
    let props = LogicalProperties::in_scope(&consumer, &scope);
    assert!(props.infallible);
    assert_eq!(props.domain(0), scope[&1].domain(1));
    assert_eq!(props.domain(1), scope[&1].domain(0));
    let body = filter(consumer, col("n").eq(lit(1i64)));
    let scoped = LogicalProperties::in_scope(&body, &scope);
    let plan = materialized(producer, body);
    for p in [scoped, LogicalProperties::derive(&plan)] {
        assert!(!p.is_contradictory());
        assert_eq!(p.constants.get(&0), Some(&ScalarValue::Int64(1)));
    }
    let ctx = context();
    assert_eq!(execute(&ctx, &plan).unwrap(), [["Int64(1)", "Int64(2)"]]);
    compare(&ctx, plan, false);
}

#[test]
fn reordered_cte_offset_cannot_overflow_on_unmatched_rows() {
    let values = |names: [&str; 2], row: [i64; 2]| LogicalPlan::Values {
        schema: Schema::new(
            names
                .map(|n| Field::new(n, DataType::Int64, false))
                .to_vec(),
        ),
        rows: vec![row.map(ScalarValue::Int64).to_vec()],
    };
    let left = values(["q", "b"], [1, 0]);
    let producer = values(["k", "n"], [0, i64::MAX]);
    let right = LogicalPlan::CteRef {
        id: 1,
        schema: producer.schema().project(&[1, 0]).unwrap(),
    };
    let schema = left.schema().merge(&right.schema());
    let refs = |i| col_ref(schema.field(i));
    let on = vec![(refs(0), refs(3))];
    let predicate = refs(1).eq(binary(refs(2), BinaryOp::Add, lit(1i64)));
    let joined = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        join_type: JoinType::Inner,
        on,
        filter: None,
        schema,
    };
    let plan = materialized(producer, filter(joined, predicate));
    let ctx = Catalog::default();
    assert!(execute(&ctx, &plan).unwrap().is_empty());
    compare(&ctx, plan, false);
}

fn count_over(input: LogicalPlan, key: Expr) -> LogicalPlan {
    let window_exprs = vec![WindowExpr {
        func: WindowFunc::Count,
        args: vec![],
        partition_by: vec![key],
        order_by: vec![],
        frame: None,
        filter: None,
        output_name: "cnt".into(),
        data_type: DataType::Int64,
    }];
    LogicalPlan::Window {
        schema: WindowExpr::stage_schema(&window_exprs, None, &input.schema()).unwrap(),
        input: Box::new(input),
        window_exprs,
        partition_limit: None,
    }
}

#[test]
fn narrowed_cte_preserves_the_qualified_idless_slot() {
    let mut schema = qualified_pair("l", "r");
    schema.fields[0].id = Some(ColumnId(17));
    let producer = LogicalPlan::Values {
        schema: schema.clone(),
        rows: [[1, 9], [2, 8]]
            .map(|r| r.map(ScalarValue::Int64).to_vec())
            .to_vec(),
    };
    // The unused window keeps both slots live for physical replay before pruning.
    let window = count_over(LogicalPlan::CteRef { id: 1, schema }, missing_id("l"));
    let body = LogicalPlan::Project {
        input: Box::new(window),
        exprs: vec![qualified_int("r", "x").alias("v")],
        schema: Schema::new(vec![Field::new("v", DataType::Int64, false)]),
    };
    let plan = materialized(producer, body);
    let ctx = context();
    assert_eq!(execute(&ctx, &plan).unwrap(), [["Int64(8)"], ["Int64(9)"]]);
    compare(&ctx, plan, false);
}

fn missing_k() -> Expr {
    col_with_id(ColumnId(17), None, "k", DataType::Int64)
}

#[test]
fn advisory_filter_cannot_expose_a_hidden_scan_id() {
    let mut ctx = Catalog::default();
    let schema = Schema::new(vec![
        Field::new("hidden", DataType::Int64, false).with_id(ColumnId(17)),
        Field::new("k", DataType::Int64, false),
    ]);
    let columns = [99, 1].map(|v| Arc::new(Vector::new_constant(ScalarValue::Int64(v), 1)));
    let row = RowVector::new(Arc::new(schema.clone()), columns.to_vec()).unwrap();
    ctx.0.insert(
        "s".into(),
        Arc::new(MemoryTableSource::new("s", schema.clone(), vec![row])),
    );
    let mut scan = TableScanSpec::new("s", schema);
    scan.projection = Some(vec![1]);
    scan.filters
        .push(col_ref(scan.schema.field(0)).gt(lit(0i64)));
    let plan = LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(scan)),
        exprs: vec![missing_k().alias("v")],
        schema: Schema::new(vec![Field::new("v", DataType::Int64, false)]),
    };
    assert_eq!(execute(&ctx, &plan).unwrap(), [["Int64(1)"]]);
    compare(&ctx, plan, false);
}

fn cast_project() -> LogicalPlan {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int64, true),
    ]);
    LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
            ],
        }),
        exprs: vec![
            col("k"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema,
    }
}

#[test]
fn mixed_identity_or_preserves_sibling_cast_errors() {
    let ctx = context();
    for predicate in [
        missing_k().eq(lit(1i64)).or(col("k").eq(lit(3i64))),
        missing_k()
            .gte(lit(0i64))
            .and(missing_k().lte(lit(2i64)))
            .or(col("k").gte(lit(1i64)).and(col("k").lte(lit(3i64)))),
        missing_k()
            .eq(lit(1i64))
            .and(col("n").gt(lit(0i64)))
            .or(col("k").eq(lit(1i64)).and(col("n").lt(lit(0i64)))),
    ] {
        let plan = filter(cast_project(), predicate);
        assert_eq!(execute(&ctx, &plan), Err(ErrorCode::TypeMismatch));
        compare(&ctx, plan, true);
    }
}

#[test]
fn window_partition_fallback_preserves_sibling_cast_errors() {
    let ctx = context();
    for (partition, predicate) in [
        (missing_k(), col("k")),
        (col("k").alias("pk"), col("k")),
        (col("k"), col("k").alias("fk")),
    ] {
        let plan = filter(
            count_over(cast_project(), partition),
            predicate.eq(lit(1i64)),
        );
        assert_eq!(execute(&ctx, &plan), Err(ErrorCode::TypeMismatch));
        compare(&ctx, plan, true);
    }
}

#[test]
fn unnest_fallback_preserves_non_array_errors() {
    let ctx = context();
    let input = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Variant, false),
        ]),
        rows: [(1, "[1]"), (6, "42")]
            .map(|(k, v)| {
                vec![
                    ScalarValue::Int64(k),
                    ScalarValue::Variant(goose_variant::parse_json(v).unwrap()),
                ]
            })
            .to_vec(),
    };
    let unnest = LogicalPlan::Unnest {
        exprs: vec![col_ref(input.schema().field(1))],
        input: Box::new(input),
        fields: vec![Field::new("item", DataType::Variant, true)],
        outer_on: None,
    };
    let plan = filter(unnest, missing_k().eq(lit(1i64)));
    assert_eq!(execute(&ctx, &plan), Err(ErrorCode::TypeMismatch));
    compare(&ctx, plan, true);
}

#[test]
fn renamed_shared_consumers_preserve_producer_cast_error() {
    let schema = Schema::new(vec![
        Field::new("q", DataType::Int64, false),
        Field::new("n", DataType::Int64, true),
    ]);
    let consumer = filter(
        LogicalPlan::CteRef {
            id: 1,
            schema: schema.clone(),
        },
        col("q").eq(lit(1i64)),
    );
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: false,
            plan: cast_project(),
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![consumer.clone(), consumer],
            all: true,
            schema,
        }),
    };
    let ctx = context();
    assert_eq!(execute(&ctx, &plan), Err(ErrorCode::TypeMismatch));
    compare(&ctx, plan, true);
}

#[test]
fn empty_union_branch_preserves_sibling_cast_error() {
    let ctx = context();
    let values = |rows| LogicalPlan::Values {
        schema: qualified_pair("l", "r"),
        rows,
    };
    for empty in [
        values(vec![]),
        filter(
            values(vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]]),
            qualified_int("l", "x").eq(lit(9i64)),
        ),
    ] {
        let project = cast_project();
        let union = LogicalPlan::Union {
            schema: project.schema(),
            inputs: vec![project, empty],
            all: true,
        };
        let plan = filter(union, col("k").eq(lit(1i64)));
        assert_eq!(execute(&ctx, &plan), Err(ErrorCode::TypeMismatch));
        compare(&ctx, plan.clone(), true);
        // Narrowing a union to the first output must not hide the same error.
        let narrowed = LogicalPlan::Project {
            schema: plan.schema().project(&[0]).unwrap(),
            exprs: vec![col("k")],
            input: Box::new(plan),
        };
        compare(&ctx, narrowed, true);
    }
}

fn missing_id(q: &str) -> Expr {
    col_with_id(ColumnId(17), Some(q.into()), "x", DataType::Int64)
}

#[test]
fn pruning_keeps_the_scan_column_reached_by_a_missing_id() {
    let ctx = context();
    let plan = LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "t_hi",
            ctx.table_schema("t_hi").unwrap(),
        ))),
        exprs: vec![col_with_id(ColumnId(17), None, "k", DataType::Int64).alias("a")],
        schema: Schema::new(vec![Field::new("a", DataType::Int64, true)]),
    };
    assert_eq!(execute(&ctx, &plan).unwrap(), [["Int64(1)"], ["Int64(6)"]]);
    compare(&ctx, plan, false);
}

fn missing_id_project(rows: [[i64; 2]; 2], schema: Schema) -> LogicalPlan {
    LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: qualified_pair("l", "r"),
            rows: rows
                .map(|row| row.map(ScalarValue::Int64).to_vec())
                .to_vec(),
        }),
        exprs: vec![
            missing_id("l").alias(&schema.field(0).name),
            missing_id("r").alias(&schema.field(1).name),
        ],
        schema,
    }
}

#[test]
fn mapped_conjuncts_resolve_missing_ids_by_qualifier() {
    let ctx = context();
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]);
    let plan = filter(
        missing_id_project([[1, 2], [2, 1]], schema),
        col("a").eq(lit(1i64)).and(col("b").eq(lit(1i64))),
    );
    assert!(execute(&ctx, &plan).unwrap().is_empty());
    compare(&ctx, plan, false);
}

#[test]
fn window_partition_resolves_missing_ids_by_qualifier() {
    let ctx = context();
    let mut schema = qualified_pair("l", "r");
    schema.fields[1].nullable = true;
    let window_exprs = vec![WindowExpr {
        func: WindowFunc::Count,
        args: vec![],
        partition_by: vec![goose_ir::is_null(missing_id("l"))],
        order_by: vec![],
        frame: None,
        filter: None,
        output_name: "n".into(),
        data_type: DataType::Int64,
    }];
    let window = LogicalPlan::Window {
        schema: WindowExpr::stage_schema(&window_exprs, None, &schema).unwrap(),
        input: Box::new(LogicalPlan::Values {
            schema,
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Null(DataType::Int64)],
                vec![ScalarValue::Int64(2), ScalarValue::Int64(7)],
            ],
        }),
        window_exprs,
        partition_limit: None,
    };
    let plan = filter(window, goose_ir::is_null(missing_id("r")));
    assert_eq!(
        execute(&ctx, &plan).unwrap(),
        [["Int64(1)", "Null(Int64)", "Int64(2)"]]
    );
    compare(&ctx, plan, false);
}

#[test]
fn merged_ranges_preserve_the_slot_shadowed_by_a_dotted_name() {
    let ctx = Catalog::default();
    let input = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("q.x", DataType::Int64, false),
            Field::new("x", DataType::Int64, false).with_qualifier("q"),
        ]),
        rows: vec![vec![ScalarValue::Int64(99), ScalarValue::Int64(2)]],
    };
    let between = |expr, low: i64, high: i64| Expr::Between {
        expr: Box::new(expr),
        low: Box::new(lit(low)),
        high: Box::new(lit(high)),
        negated: false,
    };
    let ranges = |a, b| between(a, 1, 3).or(between(b, 2, 4));
    let direct = filter(input.clone(), ranges(col("x"), col("x")));
    let project = LogicalPlan::Project {
        input: Box::new(input),
        exprs: vec![col("x").alias("a"), col("x").alias("b")],
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]),
    };
    let a = col_with_id(ColumnId(17), None, "a", DataType::Int64);
    let b = col_with_id(ColumnId(18), None, "b", DataType::Int64);
    for plan in [direct, filter(project, ranges(a, b))] {
        assert_eq!(execute(&ctx, &plan).unwrap().len(), 1);
        compare(&ctx, plan, false);
    }
}

#[test]
fn projected_or_resolves_missing_ids_by_qualifier() {
    let ctx = context();
    let schema = Schema::new(
        ["u", "v"]
            .map(|q| Field::new("a", DataType::Int64, false).with_qualifier(q))
            .to_vec(),
    );
    let plan = filter(
        missing_id_project([[1, 3], [9, 2]], schema),
        qualified_int("u", "a")
            .eq(lit(1i64))
            .or(qualified_int("v", "a").eq(lit(2i64))),
    );
    assert_eq!(
        execute(&ctx, &plan).unwrap(),
        [["Int64(1)", "Int64(3)"], ["Int64(9)", "Int64(2)"]]
    );
    compare(&ctx, plan, false);
}

#[test]
fn expand_resolves_missing_ids_by_qualifier_after_tag_pruning() {
    let ctx = context();
    let expand = LogicalPlan::Expand {
        input: Box::new(LogicalPlan::Values {
            schema: qualified_pair("l", "r"),
            rows: vec![vec![ScalarValue::Int64(0), ScalarValue::Int64(1)]],
        }),
        projections: vec![
            vec![missing_id("l"), lit(0i64)],
            vec![missing_id("r"), lit(0i64)],
            vec![lit(ScalarValue::Null(DataType::Int64)), lit(1i64)],
        ],
        schema: Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("tag", DataType::Int64, false),
        ]),
    };
    let plan = filter(expand, col("tag").eq(lit(0i64)).and(col("v").eq(lit(1i64))));
    assert_eq!(execute(&ctx, &plan).unwrap(), [["Int64(1)", "Int64(0)"]]);
    compare(&ctx, plan, false);
}

#[test]
fn qualified_idless_join_conditions() {
    let ctx = context();
    let field = |q: &str, name: &str| Field::new(name, DataType::Int64, false).with_qualifier(q);
    let left = LogicalPlan::Values {
        schema: Schema::new(vec![field("l", "x")]),
        rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
    };
    let right = LogicalPlan::Values {
        schema: Schema::new(vec![field("r", "x"), field("r", "y"), field("s", "x")]),
        rows: vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Int64(2),
            ],
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Int64(2),
                ScalarValue::Int64(2),
            ],
        ],
    };
    let join = |on, residual| LogicalPlan::Join {
        left: Box::new(left.clone()),
        right: Box::new(right.clone()),
        schema: left.schema().merge(&right.schema()),
        join_type: JoinType::Inner,
        on,
        filter: residual,
    };
    let l = qualified_int("l", "x");
    let r = qualified_int("r", "x");
    let opposite = filter(
        join(vec![], Some(l.clone().lt(r.clone()))),
        r.clone().lt(l.clone()),
    );
    assert!(execute(&ctx, &opposite).unwrap().is_empty());
    compare(&ctx, opposite, false);

    // The right input also has two distinct slots with the same bare name.
    for other in [qualified_int("r", "y"), qualified_int("s", "x")] {
        let plan = filter(
            join(vec![(l.clone(), r.clone())], None),
            r.clone().eq(l.clone()).and(other.eq(l.clone())),
        );
        assert_eq!(execute(&ctx, &plan).unwrap().len(), 1);
        compare(&ctx, plan, false);
    }
}

#[test]
fn shared_idless_cte_filters_the_second_slot() {
    let ctx = context();
    let schema = Schema::new(
        ["l", "r"]
            .map(|q| Field::new("x", DataType::Int64, false).with_qualifier(q))
            .to_vec(),
    );
    let producer = LogicalPlan::Values {
        schema: schema.clone(),
        rows: [1, 3]
            .map(|n| vec![ScalarValue::Int64(99), ScalarValue::Int64(n)])
            .to_vec(),
    };
    let consumer = |n: i64| {
        filter(
            LogicalPlan::CteRef {
                id: 1,
                schema: schema.clone(),
            },
            qualified_int("r", "x").eq(lit(n)),
        )
    };
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: producer,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![consumer(1), consumer(3)],
            all: true,
            schema,
        }),
    };
    assert_eq!(
        execute(&ctx, &plan).unwrap(),
        vec![vec!["Int64(99)", "Int64(1)"], vec!["Int64(99)", "Int64(3)"],]
    );
    compare(&ctx, plan, false);
}

#[test]
fn qualified_projection_preserves_sibling_cast_error() {
    let values = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ]),
        rows: vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(10),
                ScalarValue::Utf8("2".into()),
            ],
            vec![
                ScalarValue::Int64(6),
                ScalarValue::Int64(20),
                ScalarValue::Utf8("bad".into()),
            ],
        ],
    };
    let project = LogicalPlan::Project {
        input: Box::new(values),
        exprs: vec![
            col("a").alias("x"),
            col("b").alias("x"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, false).with_qualifier("l"),
            Field::new("x", DataType::Int64, false).with_qualifier("r"),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    compare(
        &context(),
        filter(project, qualified_int("l", "x").eq(lit(1i64))),
        true,
    );

    // Mixed-identity filter (ID-bearing ref onto ID-less output) also preserves sibling cast error.
    let mixed_values = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ]),
        rows: vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
            vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
        ],
    };
    let mixed_project = LogicalPlan::Project {
        input: Box::new(mixed_values),
        exprs: vec![
            col("a").alias("k"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let k17 = col_with_id(ColumnId(17), None, "k", DataType::Int64);
    compare(&context(), filter(mixed_project, k17.eq(lit(1i64))), true);

    // Qualified duplicate-slot outer-join key constraint must not push into a fallible right side.
    let left_dup = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("a", DataType::Int64, false)]),
            rows: vec![vec![ScalarValue::Int64(99)]],
        }),
        exprs: vec![col("a").alias("x"), lit(1i64).alias("x")],
        schema: Schema::new(vec![
            Field::new("x", DataType::Int64, false).with_qualifier("l"),
            Field::new("x", DataType::Int64, false).with_qualifier("r"),
        ]),
    };
    let right_fallible = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
            ],
        }),
        exprs: vec![
            col("k"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let left_join_dup = LogicalPlan::Join {
        schema: left_dup.schema().merge(&right_fallible.schema()),
        left: Box::new(left_dup),
        right: Box::new(right_fallible),
        join_type: JoinType::Left,
        on: vec![(qualified_int("r", "x"), col("k"))],
        filter: None,
    };
    compare(&context(), left_join_dup, true);

    // Newly classified one-sided WHERE filter on qualified ID-less join columns must not push
    // into a fallible left projection.
    let left_qual_fallible = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
            ],
        }),
        exprs: vec![
            col("k").alias("k"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_qualifier("l"),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let right_qual = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_qualifier("r"),
        ]),
        rows: vec![vec![ScalarValue::Int64(1)]],
    };
    let left_join_qual = LogicalPlan::Join {
        schema: left_qual_fallible.schema().merge(&right_qual.schema()),
        left: Box::new(left_qual_fallible),
        right: Box::new(right_qual),
        join_type: JoinType::Left,
        on: vec![(qualified_int("l", "k"), qualified_int("r", "k"))],
        filter: None,
    };
    compare(
        &context(),
        filter(
            left_join_qual.clone(),
            qualified_int("l", "k").eq(lit(1i64)),
        ),
        true,
    );

    // 1. OR-derived side predicates on qualified ID-less join columns must not push into a fallible
    //    left projection.
    let or_pred = qualified_int("l", "k")
        .eq(lit(1i64))
        .and(qualified_int("r", "k").eq(lit(1i64)))
        .or(qualified_int("l", "k")
            .eq(lit(2i64))
            .and(qualified_int("r", "k").eq(lit(2i64))));
    compare(&context(), filter(left_join_qual, or_pred), true);

    // 2. Newly classified preserved-side filter must not push when the opposite join side is
    //    fallible (preventing cross-iteration equivalence propagation into the fallible side).
    let left_qual_safe = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_qualifier("l"),
        ]),
        rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(6)]],
    };
    let right_qual_fallible = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
            ],
        }),
        exprs: vec![
            col("k").alias("k"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_qualifier("r"),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let left_join_fallible_right = LogicalPlan::Join {
        schema: left_qual_safe.schema().merge(&right_qual_fallible.schema()),
        left: Box::new(left_qual_safe),
        right: Box::new(right_qual_fallible),
        join_type: JoinType::Left,
        on: vec![(qualified_int("l", "k"), qualified_int("r", "k"))],
        filter: None,
    };
    compare(
        &context(),
        filter(
            left_join_fallible_right,
            qualified_int("l", "k").eq(lit(1i64)),
        ),
        true,
    );

    // 3. A safe intermediate projection must not substitute a mixed-identity column ref (`k#17` ->
    //    `a`) when its child projection is fallible.
    let lower_fallible_proj = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
            ],
        }),
        exprs: vec![
            col("a"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let upper_safe_proj = LogicalPlan::Project {
        input: Box::new(lower_fallible_proj),
        exprs: vec![col("a").alias("k"), col("n")],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let k17_proj = col_with_id(ColumnId(17), None, "k", DataType::Int64);
    let nested_proj_plan = filter(upper_safe_proj, k17_proj.eq(lit(1i64)));
    let (_, changed) = goose_optimizer::OptimizerRule::optimize(
        &goose_optimizer::rules::PredicatePushdown,
        nested_proj_plan.clone(),
    )
    .unwrap();
    assert!(
        !changed,
        "PredicatePushdown must not substitute mixed-identity ref through safe intermediate projection above fallible child"
    );
    compare(&context(), nested_proj_plan, true);

    // 4. Aggregate group-key substitution must not suppress fallible aggregate input errors through
    //    a mixed-identity column reference.
    let agg_fallible = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
            ],
        }),
        group_exprs: vec![col("a")],
        aggr_exprs: vec![goose_ir::max(goose_ir::cast(col("s"), DataType::Int64))],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]),
        default_groups: vec![],
    };
    let k17_agg = col_with_id(ColumnId(17), None, "k", DataType::Int64);
    compare(
        &context(),
        filter(agg_fallible, k17_agg.eq(lit(1i64))),
        true,
    );

    // 5. Newly classified qualified ID-less LEFT ASOF join predicate must not push into a fallible
    //    left projection.
    let asof_left_fallible = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(10),
                    ScalarValue::Utf8("2".into()),
                ],
                vec![
                    ScalarValue::Int64(6),
                    ScalarValue::Int64(20),
                    ScalarValue::Utf8("bad".into()),
                ],
            ],
        }),
        exprs: vec![
            col("k").alias("k"),
            col("ts").alias("ts"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_qualifier("l"),
            Field::new("ts", DataType::Int64, false).with_qualifier("l"),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let asof_right = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_qualifier("r"),
            Field::new("ts", DataType::Int64, false).with_qualifier("r"),
        ]),
        rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(5)]],
    };
    let asof_join = LogicalPlan::AsofJoin {
        schema: asof_left_fallible.schema().merge(&asof_right.schema()),
        left: Box::new(asof_left_fallible),
        right: Box::new(asof_right),
        join_type: AsofJoinType::Left,
        on: vec![(qualified_int("l", "k"), qualified_int("r", "k"))],
        left_time: qualified_int("l", "ts"),
        right_time: qualified_int("r", "ts"),
        match_op: AsofMatchOp::GtEq,
    };
    compare(
        &context(),
        filter(asof_join, qualified_int("l", "k").eq(lit(1i64))),
        true,
    );

    // 6. UNION ALL pushdown must reject fallible branches that have duplicate keys in a branch
    //    schema.
    let union_branch_1 = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]),
        rows: vec![vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
            ScalarValue::Int64(2),
        ]],
    };
    let union_branch_2 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Utf8("2".into()),
                ],
                vec![
                    ScalarValue::Int64(6),
                    ScalarValue::Int64(30),
                    ScalarValue::Int64(40),
                    ScalarValue::Utf8("bad".into()),
                ],
            ],
        }),
        exprs: vec![
            col("k"),
            col("a").alias("x"),
            col("b").alias("x"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("x", DataType::Int64, false).with_qualifier("l"),
            Field::new("x", DataType::Int64, false).with_qualifier("r"),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let union_all = LogicalPlan::Union {
        schema: union_branch_1.schema(),
        inputs: vec![union_branch_1, union_branch_2],
        all: true,
    };
    compare(&context(), filter(union_all, col("k").eq(lit(1i64))), true);

    // 7. Projection duplicate-key substitution inside the preserved side of a LEFT JOIN (and INNER
    //    JOIN) must respect the enclosing join's opposite-side fallibility (`allow_inverse`) so
    //    EquivalencePropagation cannot subsequently forward a newly exposed `k = 1` into a fallible
    //    right projection.
    let make_flag_join = |join_type: JoinType| {
        let left_proj = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Values {
                schema: Schema::new(vec![Field::new("a", DataType::Int64, false)]),
                rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(6)]],
            }),
            exprs: vec![
                col("a").alias("k"),
                col("a").eq(lit(1i64)).alias("flag"),
                col("a").eq(lit(6i64)).alias("flag"),
            ],
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("flag", DataType::Boolean, false).with_qualifier("l"),
                Field::new("flag", DataType::Boolean, false).with_qualifier("r"),
            ]),
        };
        let left_filtered = filter(left_proj, qualified_col("l", "flag"));
        let right_proj = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Values {
                schema: Schema::new(vec![
                    Field::new("rk", DataType::Int64, false),
                    Field::new("s", DataType::Utf8, false),
                ]),
                rows: vec![
                    vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                    vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
                ],
            }),
            exprs: vec![
                col("rk"),
                goose_ir::cast(col("s"), DataType::Int64).alias("n"),
            ],
            schema: Schema::new(vec![
                Field::new("rk", DataType::Int64, false),
                Field::new("n", DataType::Int64, true),
            ]),
        };
        LogicalPlan::Join {
            schema: left_filtered.schema().merge(&right_proj.schema()),
            left: Box::new(left_filtered),
            right: Box::new(right_proj),
            join_type,
            on: vec![(col("k"), col("rk"))],
            filter: None,
        }
    };
    compare(&context(), make_flag_join(JoinType::Left), true);
    compare(&context(), make_flag_join(JoinType::Inner), true);

    // 8. UNION ALL legacy eligibility must also detect mixed-identity collisions (`l.x#17` followed
    //    by ID-less `r.x`) when a branch is fallible.
    let union_mixed_branch_2 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Utf8("2".into()),
                ],
                vec![
                    ScalarValue::Int64(6),
                    ScalarValue::Int64(30),
                    ScalarValue::Int64(40),
                    ScalarValue::Utf8("bad".into()),
                ],
            ],
        }),
        exprs: vec![
            col("k"),
            col("a").alias("x"),
            col("b").alias("x"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("x", DataType::Int64, false)
                .with_qualifier("l")
                .with_id(ColumnId(17)),
            Field::new("x", DataType::Int64, false).with_qualifier("r"),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let union_mixed_all = LogicalPlan::Union {
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]),
        inputs: vec![
            LogicalPlan::Values {
                schema: Schema::new(vec![
                    Field::new("k", DataType::Int64, false),
                    Field::new("a", DataType::Int64, false),
                    Field::new("b", DataType::Int64, false),
                    Field::new("n", DataType::Int64, true),
                ]),
                rows: vec![vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Int64(2),
                ]],
            },
            union_mixed_branch_2,
        ],
        all: true,
    };
    compare(
        &context(),
        filter(union_mixed_all, col("k").eq(lit(1i64))),
        true,
    );

    // 8b. Explicitly unbound `Some(ColumnId::UNBOUND)` field must be treated identically to
    //     `None` by UNION legacy eligibility.
    let mut rx_unbound = Field::new("x", DataType::Int64, false).with_qualifier("r");
    rx_unbound.id = Some(ColumnId::UNBOUND);
    let union_unbound_branch_2 = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Utf8("2".into()),
                ],
                vec![
                    ScalarValue::Int64(6),
                    ScalarValue::Int64(30),
                    ScalarValue::Int64(40),
                    ScalarValue::Utf8("bad".into()),
                ],
            ],
        }),
        exprs: vec![
            col("k"),
            col("a").alias("x"),
            col("b").alias("x"),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("x", DataType::Int64, false).with_qualifier("l"),
            rx_unbound,
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let union_unbound_all = LogicalPlan::Union {
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]),
        inputs: vec![
            LogicalPlan::Values {
                schema: Schema::new(vec![
                    Field::new("k", DataType::Int64, false),
                    Field::new("a", DataType::Int64, false),
                    Field::new("b", DataType::Int64, false),
                    Field::new("n", DataType::Int64, true),
                ]),
                rows: vec![vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Int64(2),
                ]],
            },
            union_unbound_branch_2,
        ],
        all: true,
    };
    compare(
        &context(),
        filter(union_unbound_all, col("k").eq(lit(1i64))),
        true,
    );

    // 9. Nested ON-residual pushdown inside the preserved side of a LEFT JOIN with a fallible right
    //    side must require legacy classification so qualified duplicate `l.flag` does not push into
    //    the projection and expose `a = 1` for cross-iteration propagation.
    let nested_left_proj = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("a", DataType::Int64, false)]),
            rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(6)]],
        }),
        exprs: vec![
            goose_ir::col_typed(None, "a", DataType::Int64).alias("k"),
            goose_ir::col_typed(None, "a", DataType::Int64)
                .eq(lit(1i64))
                .alias("flag"),
        ],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("flag", DataType::Boolean, false).with_qualifier("l"),
        ]),
    };
    let nested_inner_rhs = LogicalPlan::Values {
        schema: Schema::new(vec![
            Field::new("j", DataType::Int64, false),
            Field::new("flag", DataType::Boolean, false).with_qualifier("r"),
        ]),
        rows: vec![
            vec![ScalarValue::Int64(1), ScalarValue::Boolean(true)],
            vec![ScalarValue::Int64(6), ScalarValue::Boolean(true)],
        ],
    };
    let nested_inner_join = LogicalPlan::Join {
        schema: nested_left_proj.schema().merge(&nested_inner_rhs.schema()),
        left: Box::new(nested_left_proj),
        right: Box::new(nested_inner_rhs),
        join_type: JoinType::Inner,
        on: vec![(
            goose_ir::col_typed(None, "k", DataType::Int64),
            goose_ir::col_typed(None, "j", DataType::Int64),
        )],
        filter: Some(goose_ir::col_typed(
            Some("l".into()),
            "flag",
            DataType::Boolean,
        )),
    };
    // Verify the inner join alone passes structural eligibility and pushes `l.flag` when
    // `allow_inverse` is true, ensuring the outer LEFT JOIN test actually exercises `legacy_ok`.
    let (inner_only, inner_changed) = goose_optimizer::OptimizerRule::optimize(
        &goose_optimizer::rules::PredicatePushdown,
        nested_inner_join.clone(),
    )
    .unwrap();
    assert!(
        inner_changed && matches!(inner_only, LogicalPlan::Join { filter: None, .. }),
        "inner join alone must pass structural eligibility and push l.flag"
    );
    let nested_outer_rhs = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new("rk", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
            ]),
            rows: vec![
                vec![ScalarValue::Int64(1), ScalarValue::Utf8("2".into())],
                vec![ScalarValue::Int64(6), ScalarValue::Utf8("bad".into())],
            ],
        }),
        exprs: vec![
            goose_ir::col_typed(None, "rk", DataType::Int64),
            goose_ir::cast(col("s"), DataType::Int64).alias("n"),
        ],
        schema: Schema::new(vec![
            Field::new("rk", DataType::Int64, false),
            Field::new("n", DataType::Int64, true),
        ]),
    };
    let nested_outer_join = LogicalPlan::Join {
        schema: nested_inner_join.schema().merge(&nested_outer_rhs.schema()),
        left: Box::new(nested_inner_join.clone()),
        right: Box::new(nested_outer_rhs.clone()),
        join_type: JoinType::Left,
        on: vec![(
            goose_ir::col_typed(None, "k", DataType::Int64),
            goose_ir::col_typed(None, "rk", DataType::Int64),
        )],
        filter: None,
    };
    // Control check: replacing only the residual with a legacy-unambiguous `k = 1` on the exact
    // same blocked LEFT JOIN MUST push out of the inner join's `filter`, proving structural
    // eligibility passes on `!allow_inverse` and only `legacy_ok` blocks `l.flag`.
    let mut control_inner = nested_inner_join.clone();
    if let LogicalPlan::Join { filter, .. } = &mut control_inner {
        *filter = Some(goose_ir::col_typed(None, "k", DataType::Int64).eq(lit(1i64)));
    }
    let control_outer = LogicalPlan::Join {
        schema: nested_outer_join.schema(),
        left: Box::new(control_inner),
        right: Box::new(nested_outer_rhs.clone()),
        join_type: JoinType::Left,
        on: vec![(
            goose_ir::col_typed(None, "k", DataType::Int64),
            goose_ir::col_typed(None, "rk", DataType::Int64),
        )],
        filter: None,
    };
    let (control_after_pd, control_changed) = goose_optimizer::OptimizerRule::optimize(
        &goose_optimizer::rules::PredicatePushdown,
        control_outer,
    )
    .unwrap();
    assert!(
        control_changed
            && matches!(
                &control_after_pd,
                LogicalPlan::Join { left, .. }
                    if matches!(left.as_ref(), LogicalPlan::Join { filter: None, .. })
            ),
        "structural eligibility on !allow_inverse must pass for nested inner join"
    );
    let (outer_after_pd, _) = goose_optimizer::OptimizerRule::optimize(
        &goose_optimizer::rules::PredicatePushdown,
        nested_outer_join.clone(),
    )
    .unwrap();
    assert!(
        matches!(
            &outer_after_pd,
            LogicalPlan::Join { left, .. }
                if matches!(left.as_ref(), LogicalPlan::Join { filter: Some(_), .. })
        ),
        "blocked LEFT JOIN must keep nested ON residual l.flag via legacy_ok guard"
    );
    compare(&context(), nested_outer_join, true);
}
