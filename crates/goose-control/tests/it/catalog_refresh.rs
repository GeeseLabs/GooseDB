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

use std::fs;
use std::path::Path;
use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_dataframe::SessionContext;
use goose_io::IcebergTableMetadata;
use goose_io::IcebergTableSource;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;

fn parquet(path: &Path, n: i64) {
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let values = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(n)]).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![Arc::new(values)]).unwrap();
    write_parquet_file(path, &schema, &[batch], 1024).unwrap();
}
#[test]
fn replacing_parquet_and_external_iceberg_commit_refresh_executable_inputs() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    fs::create_dir(&root).unwrap();
    let file = root.join("t.parquet");
    parquet(&file, 10);
    let plane = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    plane
        .catalog
        .register_parquet("t", vec![file.clone()])
        .unwrap();
    let q = "SELECT v FROM t";
    let hit = plane.execute_sql(" SELECT  v FROM t ; ", Some(1)).unwrap();

    assert_eq!(hit.rows, vec![vec![json!(10)]]);
    let replacement = root.join("next.parquet");
    parquet(&replacement, 25);
    fs::rename(replacement, &file).unwrap();
    let fresh = plane.execute_sql(q, Some(1)).unwrap();
    assert_eq!(fresh.rows, vec![vec![json!(25)]]);
    let ice = root.join("ice");
    let ddl = format!(
        "CREATE TABLE ice LOCATION '{}' USING ICEBERG AS SELECT v FROM t",
        ice.display()
    );
    let create = plane.execute_sql(&ddl, None).unwrap();
    let pin = create.sink_summary.unwrap().snapshot_id.unwrap();
    plane
        .catalog
        .register_iceberg("past", &ice, Some(pin))
        .unwrap();
    let sum = "SELECT SUM(v) FROM ice";
    // A second coordinator commits without touching the first one's catalog.
    let other = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    other.catalog.register_iceberg("ice", &ice, None).unwrap();
    other
        .execute_sql("INSERT INTO ice SELECT 7 AS v", None)
        .unwrap();
    let next = plane.execute_sql(sum, Some(1)).unwrap();
    assert_eq!(next.rows, vec![vec![json!(32)]]);
    assert_eq!(
        plane
            .execute_sql("SELECT SUM(v) FROM past", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(25)]]
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn iceberg_refresh_replaces_inherited_identity_columns_with_the_active_layout() {
    let root = tempfile::tempdir().unwrap();
    for (name, layout) in [
        ("bucketed", "PARTITIONED BY (bucket(4, id))"),
        ("plain", ""),
    ] {
        let table = root.path().join(name);
        let mut writer = SessionContext::new();
        writer.execute_etl_sql(&format!(
            "CREATE TABLE {name} (id INT) USING ICEBERG LOCATION '{}' PARTITIONED BY (id) AS SELECT 1 AS id",
            table.display()
        )).unwrap();
        let plane = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        });
        let initial = plane.catalog.register_iceberg(name, &table, None).unwrap();
        assert_eq!(initial.partition_by, ["id"]);
        writer.execute_etl_sql(&format!(
            "CREATE OR REPLACE TABLE {name} (id INT) USING ICEBERG LOCATION '{}' {layout} AS SELECT 2 AS id",
            table.display()
        )).unwrap();
        let query = format!("SELECT id FROM {name} ORDER BY id");
        assert_eq!(
            plane.execute_sql(&query, Some(10)).unwrap().rows,
            [vec![json!(2)]]
        );
        assert!(
            plane
                .catalog
                .get_table(name)
                .unwrap()
                .partition_by
                .is_empty()
        );
        for (mode, value) in [("OVERWRITE", 3), ("INTO", 4)] {
            plane
                .execute_sql(&format!("INSERT {mode} {name} SELECT {value} AS id"), None)
                .unwrap();
            let metadata = IcebergTableMetadata::load_from_table_dir(&table).unwrap();
            assert_eq!(metadata.default_spec_id, 1);
            let source = IcebergTableSource::open(name, &table, None).unwrap();
            for file in source.try_data_files().unwrap() {
                if layout.is_empty() {
                    assert!(file.partition.is_empty());
                } else {
                    assert!(matches!(
                        file.partition["id_bucket_4"],
                        Some(ScalarValue::Int32(0..=3))
                    ));
                }
            }
        }
        assert_eq!(
            plane.execute_sql(&query, Some(10)).unwrap().rows,
            [vec![json!(3)], vec![json!(4)]]
        );
    }
}

#[test]
fn refresh_only_probes_referenced_tables() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    fs::create_dir(&root).unwrap();
    let file = root.join("a.parquet");
    let unused = root.join("b.parquet");
    parquet(&file, 1);
    parquet(&unused, 2);
    let plane = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    plane.catalog.register_parquet("a", vec![file]).unwrap();
    plane
        .catalog
        .register_parquet("b", vec![unused.clone()])
        .unwrap();
    let sql = "SELECT v FROM a";
    plane.execute_sql(sql, None).unwrap();
    fs::remove_file(&unused).unwrap();
    assert_eq!(
        plane.execute_sql(sql, Some(1)).unwrap().rows,
        vec![vec![json!(1)]]
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn registered_directories_and_globs_observe_new_files_and_subquery_dependencies() {
    for location in [".", "*.parquet"] {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        fs::create_dir(&root).unwrap();
        parquet(&root.join("one.parquet"), 1);
        let plane = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        });
        plane
            .catalog
            .register_parquet_locations(
                "items",
                vec![root.join(location).to_string_lossy().into_owned()],
                Default::default(),
            )
            .unwrap();
        let sql = "SELECT (SELECT SUM(v) FROM items) AS amount";
        assert_eq!(
            plane.execute_sql(sql, Some(1)).unwrap().rows,
            vec![vec![json!(1)]]
        );
        parquet(&root.join("two.parquet"), 2);
        let q = plane.execute_sql(sql, Some(1)).unwrap();
        assert_eq!(q.rows, vec![vec![json!(3)]]);

        parquet(&root.join("three.parquet"), 4);
        let q2 = plane.execute_sql(sql, Some(1)).unwrap();
        assert_eq!(q2.rows, vec![vec![json!(7)]]);
        fs::remove_dir_all(root).unwrap();
    }
}
