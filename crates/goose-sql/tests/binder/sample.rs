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

use std::cell::RefCell;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_sql::ResolvedTableSource;
use goose_sql::SampleCatalogKind;
use goose_sql::SchemaProvider;
use goose_sql::SqlError;
use goose_sql::SqlStatement;
use goose_sql::TableFunctionSpec;
use goose_sql::mutates_temp_tables;
use goose_sql::sql_to_plan;
use goose_sql::validate_read_only_sql;
use goose_sql::validate_sql_syntax;

#[derive(Default)]
struct SampleCatalog {
    seen_specs: RefCell<Vec<TableFunctionSpec>>,
}

impl SchemaProvider for SampleCatalog {
    fn table_schema(&self, _name: &str) -> Option<Schema> {
        None
    }

    fn resolve_table_function(
        &self,
        spec: &TableFunctionSpec,
    ) -> exn::Result<Option<ResolvedTableSource>, SqlError> {
        self.seen_specs.borrow_mut().push(spec.clone());
        let key = match spec {
            TableFunctionSpec::Sample {
                dataset,
                table,
                scale_factor,
                seed,
            } => format!("sample:{dataset}:{table}:{scale_factor:?}:{seed:?}"),
            TableFunctionSpec::SampleCatalog(kind) => format!("catalog:{kind:?}"),
            _ => return Ok(None),
        };
        Ok(Some(ResolvedTableSource::new(
            key,
            Schema::new(vec![Field::new("sample_column", DataType::Int32, false)]),
        )))
    }

    fn resolve_sample_fallback_table(
        &self,
        dataset: &str,
        table: &str,
    ) -> exn::Result<Option<ResolvedTableSource>, SqlError> {
        if self
            .sample_dataset_tables(dataset)?
            .is_some_and(|tables| tables.contains(&table))
        {
            return Ok(Some(ResolvedTableSource::new(
                format!("fallback:{dataset}.{table}"),
                Schema::new(vec![Field::new("sample_value", DataType::Int32, false)]),
            )));
        }
        Ok(None)
    }

    fn sample_query(&self, dataset: &str, nr: i32) -> exn::Result<&'static str, SqlError> {
        match (dataset, nr) {
            ("tpch", 6) | ("telemetry", 1) => Ok("SELECT 7 AS sample_value"),
            ("tpch", 7) => Ok("SELECT sample_value FROM orders"),
            _ => exn::bail!(SqlError::invalid_sql("Unknown sample query")),
        }
    }

    fn sample_dataset_tables(
        &self,
        dataset: &str,
    ) -> exn::Result<Option<&'static [&'static str]>, SqlError> {
        match dataset {
            "tpch" => Ok(Some(&["lineitem", "orders"])),
            "telemetry" => Ok(Some(&["events", "sessions", "users"])),
            _ => exn::bail!(SqlError::invalid_sql("Unknown sample dataset")),
        }
    }

    fn has_custom_format(&self, name: &str) -> bool {
        name == "sample_test"
    }
}

#[test]
fn sample_load_parses_keyword_options_and_aliases() {
    let catalog = SampleCatalog::default();
    let sql = "/* setup */ CaLl load_sample('Telemetry', .02, seed => 18446744073709551615,
        database = Demo, schema => Reporting, tables = ['events', 'users'],
        format = 'sample_test', location = '/data/samples',
        prefix = 'test_', suffix = '_v2', overwrite = TRUE);";
    validate_sql_syntax(sql).unwrap();
    let SqlStatement::LoadSample(spec) = sql_to_plan(sql, &catalog).unwrap() else {
        panic!("Expected a sample load");
    };
    assert_eq!(spec.dataset, "telemetry");
    assert_eq!(spec.scale_factor, Some(0.02));
    assert_eq!(spec.seed, Some(u64::MAX));
    assert_eq!(spec.catalog.as_deref(), Some("demo"));
    assert_eq!(spec.schema.as_deref(), Some("reporting"));
    assert_eq!(
        spec.tables.as_deref(),
        Some(&["events".to_owned(), "users".to_owned()][..])
    );
    assert_eq!(spec.format.unwrap().as_str(), "sample_test");
    assert_eq!(spec.location.as_deref(), Some("/data/samples"));
    assert_eq!(spec.prefix.as_deref(), Some("test_"));
    assert_eq!(spec.suffix.as_deref(), Some("_v2"));
    assert!(spec.overwrite);
    assert!(!spec.if_not_exists);
    assert!(!spec.temporary);
    assert!(!mutates_temp_tables(sql));

    let SqlStatement::LoadSample(spec) = sql_to_plan(
        r#"CALL dbgen(scale_factor = -0.0, table = 'orders', temporary => true,
            if_not_exists = true, catalog = "Demo", schema = 'Reporting')"#,
        &catalog,
    )
    .unwrap() else {
        panic!("Expected a sample load");
    };
    assert_eq!(spec.dataset, "tpch");
    assert_eq!(spec.scale_factor.map(f64::to_bits), Some(0.0_f64.to_bits()));
    assert_eq!(spec.catalog.as_deref(), Some("Demo"));
    assert_eq!(spec.schema.as_deref(), Some("Reporting"));
    assert_eq!(spec.tables.unwrap(), ["orders"]);
    assert!(spec.if_not_exists);
    assert!(spec.temporary);
    assert!(mutates_temp_tables("CALL dbgen(temp = true)"));
    assert!(mutates_temp_tables("CALL dbgen(format = 'temp')"));
    assert!(mutates_temp_tables("CALL dbgen(format => 'memory')"));
    assert!(mutates_temp_tables(
        "CALL dbgen(temp = true, format = 'memory')"
    ));
    assert!(!mutates_temp_tables(
        "CALL dbgen(temporary = false, format = 'temp')"
    ));
    assert!(!mutates_temp_tables("CALL dbgen()"));
}

#[test]
fn sample_calls_enforce_syntax_and_read_only_routes() {
    let catalog = SampleCatalog::default();
    for sql in [
        "CALL dbgen()",
        "CALL DBGEN(sf = 1000)",
        "CALL dbgen(temp = false, format = 'goose')",
        "CALL load_sample('unknown', sf = 0.25)",
    ] {
        assert!(validate_sql_syntax(sql).is_ok(), "{sql}");
        assert!(validate_read_only_sql(sql).is_err(), "{sql}");
    }
    for sql in [
        "EXPLAIN CALL dbgen()",
        "EXPLAIN ANALYZE CALL load_sample('market')",
        "CALL dbgen(sf = -1)",
        "CALL dbgen(sf = 1001)",
        "CALL dbgen(sf = 1e1000)",
        "CALL dbgen(sf = NaN)",
        "CALL dbgen(seed = -1)",
        "CALL dbgen(seed = 18446744073709551616)",
        "CALL dbgen(overwrite = true, if_not_exists = true)",
        "CALL dbgen(temp = true, format = 'goose')",
        "CALL dbgen(temp = false, format = 'memory')",
        "CALL dbgen(format = 'temp', temporary = false)",
        "CALL dbgen(temp = true, location = 'test.goose')",
        "CALL dbgen(format = 'memory', location = 'test.goose')",
        "CALL dbgen(format = 'csv')",
        "CALL dbgen(0.01, scale_factor = 0.02)",
        "CALL dbgen(table = 'orders', tables = 'lineitem')",
        "CALL dbgen(catalog = t, database = t)",
        "CALL dbgen(sf = 0.01, trailing = true)",
        "CALL dbgen(tables = [])",
        "CALL tpch(0)",
        "CALL tpch(1.2)",
        "CALL load_sample('dataset?seed=3')",
    ] {
        validate_sql_syntax(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(sql_to_plan(sql, &catalog).is_err(), "{sql}");
        assert!(validate_read_only_sql(sql).is_err(), "{sql}");
    }
    for sql in [
        "CALL something_else(1)",
        "CALL dbgen(sf = 0.01,)",
        "CALL dbgen(tables = ['lineitem', 'orders'))",
        "CALL dbgen(); SELECT 1",
        "CALL dbgen() nonsense",
        "EXPLAIN VERBOSE VERBOSE CALL tpch(6)",
    ] {
        assert!(validate_sql_syntax(sql).is_err(), "{sql}");
        assert!(validate_read_only_sql(sql).is_err(), "{sql}");
    }
    for sql in [
        "CALL load_sample('unknown')",
        "CALL dbgen(table = 'not_tpch')",
        "CALL dbgen(format = 'not_registered')",
        "CALL tpch(99)",
    ] {
        validate_sql_syntax(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(sql_to_plan(sql, &catalog).is_err(), "{sql}");
    }
    for sql in [
        "CALL tpch(6)",
        "CALL sample_query('Telemetry', 1)",
        "EXPLAIN VERBOSE ANALYZE CALL tpch(6)",
        "EXPLAIN ANALYZE VERBOSE CALL sample_query('telemetry', 1);",
    ] {
        validate_sql_syntax(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        validate_read_only_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let plan = match sql_to_plan(sql, &catalog).unwrap_or_else(|e| panic!("{sql}: {e}")) {
            SqlStatement::Query(plan) => {
                assert!(sql.starts_with("CALL"));
                plan
            }
            SqlStatement::Explain {
                plan,
                analyze: true,
                verbose: true,
                ..
            } => {
                assert!(sql.starts_with("EXPLAIN"));
                plan
            }
            _ => panic!("Expected a query or explain plan for {sql}"),
        };
        assert_eq!(plan.schema().field(0).name, "sample_value", "{sql}");
    }
    // Unqualified tables inside a built-in sample query resolve through provider fallback.
    let SqlStatement::Query(fallback_plan) = sql_to_plan("CALL tpch(7)", &catalog).unwrap() else {
        panic!("Expected fallback sample query plan");
    };
    assert_eq!(fallback_plan.referenced_tables(), ["fallback:tpch.orders"]);
}

#[test]
fn sample_table_functions_pass_structured_specs_to_provider() {
    let catalog = SampleCatalog::default();
    for (function, expected) in [
        (
            "tpch_queries()",
            TableFunctionSpec::SampleCatalog(SampleCatalogKind::TpchQueries),
        ),
        (
            "sample_datasets()",
            TableFunctionSpec::SampleCatalog(SampleCatalogKind::SampleDatasets),
        ),
        (
            "sample_queries()",
            TableFunctionSpec::SampleCatalog(SampleCatalogKind::SampleQueries { dataset: None }),
        ),
        (
            "sample_queries('Market')",
            TableFunctionSpec::SampleCatalog(SampleCatalogKind::SampleQueries {
                dataset: Some("market".into()),
            }),
        ),
        (
            "tpch('Orders')",
            TableFunctionSpec::Sample {
                dataset: "tpch".into(),
                table: "orders".into(),
                scale_factor: None,
                seed: None,
            },
        ),
        (
            "tpch('orders', 0.02, 42)",
            TableFunctionSpec::Sample {
                dataset: "tpch".into(),
                table: "orders".into(),
                scale_factor: Some(0.02),
                seed: Some(42),
            },
        ),
        (
            "tpch('orders', 0.02, seed => 42)",
            TableFunctionSpec::Sample {
                dataset: "tpch".into(),
                table: "orders".into(),
                scale_factor: Some(0.02),
                seed: Some(42),
            },
        ),
        (
            "tpch('lineitem', sf = 0.1, seed => 18446744073709551615)",
            TableFunctionSpec::Sample {
                dataset: "tpch".into(),
                table: "lineitem".into(),
                scale_factor: Some(0.1),
                seed: Some(u64::MAX),
            },
        ),
        (
            "sample('telemetry', 'events', seed = 7, scale_factor => -0.0)",
            TableFunctionSpec::Sample {
                dataset: "telemetry".into(),
                table: "events".into(),
                scale_factor: Some(0.0),
                seed: Some(7),
            },
        ),
    ] {
        catalog.seen_specs.borrow_mut().clear();
        let sql = format!("SELECT * FROM {function}");
        let SqlStatement::Query(_) =
            sql_to_plan(&sql, &catalog).unwrap_or_else(|e| panic!("{sql}: {e}"))
        else {
            panic!("Expected a query plan for {sql}");
        };
        assert_eq!(catalog.seen_specs.borrow().as_slice(), &[expected], "{sql}");
    }
    for func in [
        "sample_datasets('telemetry')",
        "sample()",
        "sample('telemetry?/seed', 'users')",
        "tpch('orders', sf => -1)",
        "tpch('orders', sf = 1e1000)",
        "tpch('orders', 0.2, sf = 0.1)",
        "tpch('orders', sf => 0.2, scale_factor = 0.1)",
        "tpch('orders', seed => -1)",
        "tpch('orders', seed => 42, 0.02)",
        "sample('telemetry', 'events', seed = 7, 0.05)",
        "tpch('orders', seed := 1)",
        "tpch('orders', unknown => 1)",
    ] {
        let sql = format!("SELECT * FROM {func}");
        assert!(sql_to_plan(&sql, &catalog).is_err(), "{sql}");
    }
    let SqlStatement::Query(plan) =
        sql_to_plan("SELECT sample_column FROM tpch('orders') AS s", &catalog).unwrap()
    else {
        panic!("Expected a projected query plan");
    };
    assert_eq!(plan.schema().field(0).name, "sample_column");
    assert!(matches!(plan, LogicalPlan::Project { .. }));
}
