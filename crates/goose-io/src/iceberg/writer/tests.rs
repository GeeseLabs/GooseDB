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

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::Barrier;

use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::CommitArtifacts;
use super::IcebergCommitMode;
use super::IcebergStagedFile;
use super::IcebergTableWriter;
use super::allocate_snapshot_id_with;
use super::compute_partition_summaries;
use super::load_existing_metadata_version;
use super::prepare::new_empty_metadata;
use super::schema::resolve_iceberg_write_field_ids;
use super::write_metadata_and_hint;
use crate::credentials::StorageCredentials;
use crate::iceberg::compact::rewrite_manifests_location;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionField;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::path_to_file_uri;
use crate::parquet_writer::write_parquet_file_with_field_ids;
use crate::sink::SinkWriteMode;

#[test]
fn snapshot_id_rechecks_history_on_retry() {
    let mut meta: IcebergTableMetadata = serde_json::from_value(serde_json::json!({
        "format-version": 2, "table-uuid": "test", "location": "table",
        "last-updated-ms": 0, "last-column-id": 0, "current-schema-id": 0, "schemas": [],
        "snapshots": [{"snapshot-id": 7, "timestamp-ms": 0, "manifest-list": "list"}],
        "snapshot-log": [{"snapshot-id": 8, "timestamp-ms": 0}]
    }))
    .unwrap();
    let mut draws = [7, 8, 0, i64::MAX].into_iter();
    let id = allocate_snapshot_id_with(Some(&meta), None, || Ok(draws.next().unwrap())).unwrap();
    assert_eq!(id, i64::MAX);
    let retry = |meta: &IcebergTableMetadata| {
        allocate_snapshot_id_with(Some(meta), Some(id), || Ok(1)).unwrap()
    };
    assert_eq!(retry(&meta), id);
    meta.extra.get_mut("snapshot-log").unwrap()[0]["snapshot-id"] = id.into();
    assert_eq!(retry(&meta), 1);

    // Exhausting bounded draws on repeated collisions or non-positive IDs must error cleanly.
    let err = allocate_snapshot_id_with(Some(&meta), None, || Ok(7)).unwrap_err();
    assert!(
        err.to_string()
            .contains("unique positive Iceberg snapshot ID")
    );
    let err_zero = allocate_snapshot_id_with(None, None, || Ok(0)).unwrap_err();
    assert!(
        err_zero
            .to_string()
            .contains("unique positive Iceberg snapshot ID")
    );
}

fn check_concurrent_snapshots(location: &str, dir: &Path, creds: &StorageCredentials) {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let commit = |files: &[IcebergStagedFile], mode| {
        IcebergTableWriter::commit_parquet_files_location(
            location,
            &schema,
            &[],
            files,
            mode,
            3,
            creds,
        )
    };
    let race = |mode| {
        let stage = tempfile::tempdir().unwrap();
        let [a, b] = ["a.parquet", "b.parquet"].map(|name| {
            let staged_path = stage.path().join(name);
            write_parquet_file_with_field_ids(&staged_path, &schema, &[1], &[], 1024).unwrap();
            IcebergStagedFile {
                staged_path,
                relative_name: name.into(),
                partition_values: HashMap::new(),
                rows_written: 0,
                bytes_written: 0,
                remote_uri: None,
                precomputed_stats: None,
            }
        });
        let barrier = Barrier::new(2);
        let write = |file| {
            let files = [file];
            barrier.wait();
            match commit(&files, mode) {
                Ok(result) => result,
                Err(e) => {
                    assert_eq!(mode, SinkWriteMode::ErrorIfExists);
                    assert_eq!(e.code, goose_common::ErrorCode::CasConflict);
                    commit(&files, SinkWriteMode::Append).unwrap()
                }
            }
        };
        let mut commits = std::thread::scope(|s| {
            let first = s.spawn(|| write(a));
            let second = write(b);
            [first.join().unwrap(), second]
        });
        commits.sort_by_key(|c| c.metadata_version);
        commits.map(|c| c.snapshot_id)
    };
    // The losing creator must retry as an append. Concurrent appends retry internally.
    let [first, retry] = race(SinkWriteMode::ErrorIfExists);
    let [third, fourth] = race(SinkWriteMode::Append);
    let rewrite = rewrite_manifests_location(location, 1 << 20, creds).unwrap();
    assert!(rewrite.committed);
    let overwrite = commit(&[], SinkWriteMode::Overwrite).unwrap();
    let ids = [
        first,
        retry,
        third,
        fourth,
        rewrite.new_snapshot_id.unwrap(),
        overwrite.snapshot_id,
    ];
    assert!(ids.iter().all(|&id| id > 0));
    assert_ne!(ids, [1, 2, 3, 4, 5, 6]);
    assert_eq!(HashSet::from(ids).len(), ids.len());
    for version in 1..=ids.len() {
        let path = dir.join(format!("metadata/v{version}.metadata.json"));
        let meta = IcebergTableMetadata::load_from_file(&path).unwrap();
        assert_eq!(meta.current_snapshot_id, Some(ids[version - 1]));
        assert_eq!(meta.snapshots.len(), version);
        let mut parent = None;
        for (i, snap) in meta.snapshots.iter().enumerate() {
            assert_eq!(snap.snapshot_id, ids[i]);
            assert_eq!(snap.parent_snapshot_id, parent);
            assert_eq!(meta.extra["snapshot-log"][i]["snapshot-id"], ids[i]);
            parent = Some(ids[i]);
        }
    }
}

#[test]
fn concurrent_local_appends_preserve_snapshot_ids() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("table");
    check_concurrent_snapshots(dir.to_str().unwrap(), &dir, &StorageCredentials::default());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_object_store_appends_preserve_snapshot_ids() {
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let config = s1::Config {
        bucket: "fixture-bucket".into(),
        root: root.path().to_owned(),
        min_part_size: s1::DEFAULT_MIN_PART_SIZE,
        faults: Default::default(),
    };
    let server = tokio::spawn(s1::serve(config, listener, Arc::new(s1::Stats::new())));
    let uri = "s3://fixture-bucket/table";
    let creds = StorageCredentials::from_properties(
        uri,
        HashMap::from([
            ("s3.endpoint".into(), endpoint),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.access-key-id".into(), "fixture".into()),
            ("s3.secret-access-key".into(), "fixture".into()),
        ]),
    )
    .unwrap();
    tokio::task::spawn_blocking(move || {
        check_concurrent_snapshots(uri, &root.path().join("table"), &creds);
    })
    .await
    .unwrap();
    server.abort();
}

#[test]
fn commit_artifacts_sync_walks_new_directories_up_to_the_table() {
    let root = std::env::temp_dir().join(crate::new_run_id());
    let table_dir = root.join("table");
    let nested = table_dir.join("data").join("snap-1-c").join("k=1");
    std::fs::create_dir_all(&nested).unwrap();
    let mut artifacts = CommitArtifacts::default();
    for path in [
        nested.join("part-0.parquet"),
        nested.join("part-1.parquet"),
        table_dir
            .join("data")
            .join("snap-1-c")
            .join("part-2.parquet"),
        table_dir.join("metadata-snap.avro"),
    ] {
        std::fs::write(&path, b"x").unwrap();
        artifacts.paths.push(path);
    }
    // An artifact outside the table directory syncs only its own parent.
    let outside = root.join("outside.tmp");
    std::fs::write(&outside, b"y").unwrap();
    artifacts.paths.push(outside);
    artifacts.sync(&table_dir).unwrap();
    // A missing artifact is reported instead of being treated as durable.
    artifacts.paths.push(nested.join("missing.parquet"));
    assert!(artifacts.sync(&table_dir).is_err());
    // Dropping uncommitted artifacts removes them.
    drop(artifacts);
    assert!(!nested.join("part-0.parquet").exists());
    std::fs::remove_dir_all(root).unwrap();
}

fn data_entry(partition: &[(&str, Option<ScalarValue>)]) -> ManifestEntry {
    ManifestEntry {
        status: 1,
        snapshot_id: Some(1),
        sequence_number: None,
        file_sequence_number: None,
        first_row_id: None,
        data_file: DataFileEntry {
            content: 0,
            file_path: "file:///table/data/part.parquet".into(),
            file_format: "PARQUET".into(),
            partition: partition
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect(),
            record_count: 1,
            file_size_in_bytes: 1,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

#[test]
fn partition_summaries_report_nan_outside_bounds() {
    let spec = PartitionSpec {
        spec_id: 0,
        fields: ["reading", "station"]
            .iter()
            .zip(1..)
            .map(|(name, id)| PartitionField {
                source_id: id,
                field_id: 1000 + id,
                name: (*name).to_owned(),
                transform: "identity".into(),
            })
            .collect(),
    };
    let entries = [
        (Some(ScalarValue::Float64(1.5)), 3),
        (Some(ScalarValue::Float64(f64::NAN)), 7),
        (Some(ScalarValue::Float64(-2.0)), 5),
        (None, 4),
    ]
    .map(|(reading, station)| {
        data_entry(&[
            ("reading", reading),
            ("station", Some(ScalarValue::Int64(station))),
        ])
    });
    let summaries = compute_partition_summaries(Some(&spec), &entries).unwrap();
    let reading = &summaries[0];
    assert!(reading.contains_null);
    assert_eq!(reading.contains_nan, Some(true));
    assert_eq!(reading.lower_bound, Some((-2.0f64).to_le_bytes().to_vec()));
    assert_eq!(reading.upper_bound, Some(1.5f64.to_le_bytes().to_vec()));
    let station = &summaries[1];
    assert!(!station.contains_null);
    assert_eq!(station.contains_nan, Some(false));
    assert_eq!(station.lower_bound, Some(3i64.to_le_bytes().to_vec()));
    assert_eq!(station.upper_bound, Some(7i64.to_le_bytes().to_vec()));

    let only_nan = [data_entry(&[(
        "reading",
        Some(ScalarValue::Float32(f32::NAN)),
    )])];
    let spec = PartitionSpec {
        spec_id: 0,
        fields: spec.fields[..1].to_vec(),
    };
    let summary = &compute_partition_summaries(Some(&spec), &only_nan).unwrap()[0];
    assert_eq!(summary.contains_nan, Some(true));
    assert!(!summary.contains_null);
    assert_eq!(summary.lower_bound, None);
    assert_eq!(summary.upper_bound, None);
}

/// The overwrite schema and the field IDs embedded in staged files must agree. A nested
/// column reads as Variant, but its ID belongs to the nested type, so rewriting it as
/// `variant` assigns a new ID even though the IR layout is unchanged.
#[test]
fn overwrite_assigns_new_id_to_nested_column_rewritten_as_variant() {
    let root = std::env::temp_dir().join(crate::new_run_id());
    let table_dir = root.join("table");
    std::fs::create_dir_all(table_dir.join("metadata")).unwrap();
    let field = |id, name: &str, field_type| IcebergField {
        id,
        name: name.to_owned(),
        required: false,
        field_type,
        initial_default: None,
        write_default: None,
    };
    let nested = serde_json::json!({
        "type": "struct",
        "fields": [{"id": 3, "name": "a", "required": false, "type": "long"}],
    });
    let prior = IcebergSchema {
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            field(1, "id", serde_json::json!("long")),
            field(2, "payload", nested),
        ],
    };
    let metadata = new_empty_metadata(
        2,
        path_to_file_uri(&table_dir).unwrap(),
        0,
        prior,
        Some(PartitionSpec {
            spec_id: 0,
            fields: Vec::new(),
        }),
        3,
    );
    write_metadata_and_hint(&table_dir.join("metadata"), 1, &metadata, None).unwrap();

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("payload", DataType::Variant, true),
    ]);
    let field_ids =
        resolve_iceberg_write_field_ids(&table_dir, &schema, SinkWriteMode::Overwrite).unwrap();
    assert_eq!(field_ids, [1, 4]);

    let payload = goose_variant::parse_json(r#"{"a":1}"#).unwrap();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap()),
            Arc::new(
                Vector::from_scalars(&DataType::Variant, &[ScalarValue::Variant(payload)]).unwrap(),
            ),
        ],
    )
    .unwrap();
    let staged_path = root.join("staged.parquet");
    write_parquet_file_with_field_ids(&staged_path, &schema, &field_ids, &[batch], 1024).unwrap();
    let staged = IcebergStagedFile {
        staged_path: staged_path.clone(),
        relative_name: "part-0.parquet".into(),
        partition_values: HashMap::new(),
        rows_written: 1,
        bytes_written: std::fs::metadata(&staged_path).unwrap().len(),
        remote_uri: None,
        precomputed_stats: None,
    };
    let result = IcebergTableWriter::commit_parquet_files(
        &table_dir,
        &schema,
        &[],
        &[staged],
        IcebergCommitMode::Overwrite,
        2,
    )
    .unwrap();
    assert_eq!(result.metadata_version, 2);

    let (_, _, committed) = load_existing_metadata_version(&table_dir).unwrap().unwrap();
    let current = committed.current_schema().unwrap();
    let fields: Vec<_> = current
        .fields
        .iter()
        .map(|f| (f.id, f.primitive_type()))
        .collect();
    assert_eq!(fields, [(1, Some("long")), (4, Some("variant"))]);
    assert_eq!(committed.last_column_id, 4);
    std::fs::remove_dir_all(root).unwrap();
}
