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

use goose_dataframe::SessionContext;
use goose_io::IcebergTableWriter;
use goose_io::MemoryTableSource;
use goose_ir::ErrorCode;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::collect_formatted;
use goose_test_utils::fixtures::normalize_rows;
use goose_test_utils::sql_fixture::SqlFixture;

const Q09: &str = "SELECT n_name, EXTRACT(YEAR FROM o_entry_d) AS l_year, SUM(ol_amount)
FROM item, stock, supplier, order_line, orders, nation
WHERE ol_i_id = s_i_id AND ol_supply_w_id = s_w_id
  AND ((s_w_id * s_i_id) % 500) + 1 = su_suppkey
  AND ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id
  AND ol_i_id = i_id
  AND su_nationkey = n_nationkey AND i_data LIKE '%PR'
GROUP BY n_name, EXTRACT(YEAR FROM o_entry_d)";

fn tables() -> SessionContext {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(
        "
        CREATE TEMP TABLE item AS SELECT * FROM (VALUES
            (2, 'aPR'), (3, 'bPR'), (4, 'other')) t(i_id, i_data);
        CREATE TEMP TABLE stock AS SELECT * FROM (VALUES
            (2, 1), (3, 200), (4, 1), (2, 200)) t(s_i_id, s_w_id);
        CREATE TEMP TABLE supplier AS SELECT * FROM (VALUES
            (3, 8), (101, 9), (5, 8)) t(su_suppkey, su_nationkey);
        CREATE TEMP TABLE order_line AS SELECT * FROM (VALUES
            (2, 1, 1, 1, 7, 10), (2, 1, 1, 1, 7, 20), (3, 200, 1, 2, 7, 40),
            (4, 1, 1, 1, 7, 50), (2, 1, 2, 1, 7, 90))
            t(ol_i_id, ol_supply_w_id, ol_w_id, ol_d_id, ol_o_id, ol_amount);
        CREATE TEMP TABLE orders AS SELECT * FROM (VALUES
            (1, 1, 7, DATE '2024-01-01', 11), (1, 2, 7, DATE '2025-03-01', 12))
            t(o_w_id, o_d_id, o_id, o_entry_d, o_c_id);
        CREATE TEMP TABLE nation AS SELECT * FROM (VALUES
            (8, 'A', 1), (9, 'B', 2)) t(n_nationkey, n_name, n_regionkey);
    ",
    )
    .unwrap();
    ctx
}

fn connected(ctx: &SessionContext, sql: &str, expected: &[&[&str]]) {
    let query = ctx.fixture_query(sql).unwrap();
    let plan = query.explain().unwrap();
    let (logical, physical) = plan.split_once("== Physical Plan ==").unwrap();
    for section in [logical, physical] {
        assert!(
            section.lines().any(|line| line.contains("(Inner): on=")
                && line.contains("s_w_id * s_i_id")
                && line.contains("su_suppkey")),
            "{plan}"
        );
    }
    assert!(!plan.contains("Cross"), "{plan}");
    let mut rows = collect_formatted(ctx, sql);
    rows.sort();
    assert_eq!(rows, expected, "{plan}");
    assert_eq!(
        rows,
        normalize_rows(eval_oracle(query.logical_plan(), ctx).unwrap())
    );
}

#[test]
fn q09_temp_tables() {
    let ctx = tables();
    connected(&ctx, Q09, &[&["A", "2024", "30"], &["B", "2025", "40"]]);
}

#[test]
fn q09_iceberg_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut iceberg = SessionContext::new();
    let memory = tables();
    for (name, source) in memory.catalog() {
        let path = dir.path().join(name);
        let table = source.as_any().downcast_ref::<MemoryTableSource>().unwrap();
        IcebergTableWriter::write_table(&path, source.schema(), table.batches(), None, 2, &[])
            .unwrap();
        iceberg.register_iceberg(name, &path, None).unwrap();
    }
    connected(&iceberg, Q09, &[&["A", "2024", "30"], &["B", "2025", "40"]]);
}

#[test]
fn q05_and_q07_comma_joins() {
    let mut ctx = tables();
    ctx.execute_etl_sql(
        "
        CREATE TEMP TABLE customer AS SELECT * FROM (VALUES (11, 8), (12, 8)) t(c_id, c_nationkey);
        CREATE TEMP TABLE region AS SELECT 1 AS r_regionkey, 'west' AS r_name;
    ",
    )
    .unwrap();
    connected(
        &ctx,
        "SELECT n_name, SUM(ol_amount)
        FROM customer, orders, order_line, stock, supplier, nation, region
        WHERE c_id = o_c_id AND ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id
          AND ol_i_id = s_i_id AND ol_supply_w_id = s_w_id
          AND ((s_w_id * s_i_id) % 500) + 1 = su_suppkey
          AND c_nationkey = su_nationkey AND su_nationkey = n_nationkey
          AND n_regionkey = r_regionkey AND r_name = 'west'
        GROUP BY n_name",
        &[&["A", "80"]],
    );
    connected(
        &ctx,
        "SELECT s.n_name, c.n_name, EXTRACT(YEAR FROM o_entry_d), SUM(ol_amount)
        FROM supplier, stock, order_line, orders, customer, nation s, nation c
        WHERE ((s_w_id * s_i_id) % 500) + 1 = su_suppkey
          AND ol_i_id = s_i_id AND ol_supply_w_id = s_w_id
          AND ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id
          AND c_id = o_c_id AND su_nationkey = s.n_nationkey AND c_nationkey = c.n_nationkey
          AND s.n_name <> c.n_name
        GROUP BY s.n_name, c.n_name, EXTRACT(YEAR FROM o_entry_d)",
        &[&["B", "A", "2025", "40"]],
    );
}

#[test]
fn fallible_bridge_keeps_connected_joins() {
    let ctx = tables();
    let sql = Q09.replace(
        "((s_w_id * s_i_id) % 500) + 1 = su_suppkey",
        "1 / (s_i_id - su_suppkey) = 1",
    );
    let query = ctx.fixture_query(&sql).unwrap();
    let plan = query.explain().unwrap();
    let (logical, _) = plan.split_once("== Physical Plan ==").unwrap();
    assert_eq!(logical.matches("Join (Cross)").count(), 1, "{plan}");
    assert_eq!(logical.matches("Join (Inner)").count(), 4, "{plan}");
    assert_eq!(query.collect().unwrap_err().code, ErrorCode::DivisionByZero);
}

#[test]
fn fallible_keys_are_never_evaluated_on_an_empty_product() {
    for (a, c, code) in [
        (i64::MAX, 500, ErrorCode::Overflow),
        (3, 0, ErrorCode::DivisionByZero),
    ] {
        let mut ctx = SessionContext::new();
        ctx.execute_etl_sql(&format!(
            "CREATE TEMP TABLE stock (a BIGINT, b BIGINT, c BIGINT);
             INSERT INTO stock VALUES ({a}, 2, {c});
             CREATE TEMP TABLE supplier (d BIGINT)"
        ))
        .unwrap();
        let sql = "SELECT d FROM stock, supplier WHERE ((a * b) % c) + 1 = d";
        assert!(collect_formatted(&ctx, sql).is_empty());
        ctx.execute_etl_sql("INSERT INTO supplier VALUES (1)")
            .unwrap();
        let query = ctx.fixture_query(sql).unwrap();
        assert_eq!(query.collect().unwrap_err().code, code);
    }
}

#[test]
fn overflow_requires_a_matching_order_line() {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(
        "
        CREATE TEMP TABLE item AS SELECT 2 AS i_id;
        CREATE TEMP TABLE stock (s_i_id BIGINT, s_w_id BIGINT);
        INSERT INTO stock VALUES (2, 9223372036854775807);
        CREATE TEMP TABLE supplier AS SELECT 3 AS su_suppkey;
        CREATE TEMP TABLE order_line (ol_i_id BIGINT, ol_o_id BIGINT);
        INSERT INTO order_line VALUES (1, 7);
        CREATE TEMP TABLE orders AS SELECT 7 AS o_id;
    ",
    )
    .unwrap();
    let sql = "SELECT i_id FROM item, stock, supplier, order_line, orders
        WHERE ol_i_id = s_i_id AND ol_i_id = i_id AND ol_o_id = o_id
          AND ((s_w_id * s_i_id) % 500) + 1 = su_suppkey";
    let plan = ctx.fixture_query(sql).unwrap().explain().unwrap();
    assert_eq!(plan.matches("Join (Cross)").count(), 1, "{plan}");
    assert_eq!(plan.matches("Join (Inner)").count(), 3, "{plan}");
    assert!(collect_formatted(&ctx, sql).is_empty());
    ctx.execute_etl_sql("INSERT INTO order_line VALUES (2, 7)")
        .unwrap();
    let err = ctx.fixture_query(sql).unwrap().collect().unwrap_err();
    assert_eq!(err.code, ErrorCode::Overflow);
}
