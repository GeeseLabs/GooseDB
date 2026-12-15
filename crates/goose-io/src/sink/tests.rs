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

use std::sync::atomic::Ordering;

use goose_types::DataType;

use super::*;

#[test]
fn sink_receipts_redact_remote_urls_and_preserve_local_paths() {
    let summary = SinkCommitSummary {
        target_path: PathBuf::from("s3://archive/table?view=sample-value"),
        format: SinkFormat::Parquet,
        custom_driver: None,
        write_mode: SinkWriteMode::Append,
        rows_written: 2,
        files_written: 2,
        bytes_written: 16,
        output_files: vec![
            PathBuf::from("https://sample-user@store.example/part?view=sample-value"),
            PathBuf::from("local/part?literal.parquet"),
        ],
        snapshot_id: None,
        format_version: None,
        encode_reports: Vec::new(),
    };
    let info = summary.to_commit_info();
    assert_eq!(info.target_path, "s3://archive/table");
    assert_eq!(
        info.output_files,
        ["https://store.example/part", "local/part?literal.parquet"]
    );
    let serialized = serde_json::to_value(SinkCommitSummary::from_commit_info(&info)).unwrap();
    assert_eq!(serialized["target_path"], "s3://archive/table");
    assert_eq!(
        serialized["output_files"],
        serde_json::json!(info.output_files)
    );
}

#[test]
fn direct_native_sink_applies_encoder_column_overrides() {
    let mut config = SinkConfig::new("sample.goose");
    config.format = SinkFormat::Goose;
    config
        .encoder
        .column_encodings
        .insert("id".into(), "delta".into());
    config
        .encoder
        .column_compressions
        .insert("id".into(), "zstd".into());
    let options = config.goose_write_options();
    let column = &options.column_options["id"];
    assert_eq!(column.encoding.as_deref(), Some("delta"));
    assert_eq!(column.compression.as_deref(), Some("zstd"));
    assert_eq!(options.target_stripe_bytes, None);
    assert_eq!(options.target_column_chunk_bytes, None);
}

#[test]
fn empty_columnar_sinks_reject_invalid_options_before_publication() {
    let target = std::env::temp_dir().join(new_run_id());
    let schema = Schema::new(vec![goose_types::Field::new("label", DataType::Utf8, true)]);
    for format in [SinkFormat::Parquet, SinkFormat::Iceberg] {
        let mut config = SinkConfig::new(&target);
        config.format = format;
        config
            .encoder
            .column_encodings
            .insert("label".into(), "delta".into());
        assert_eq!(
            prepare_remote_sink(&config, &schema).unwrap_err().code,
            goose_common::ErrorCode::InvalidSql
        );
        let error = DriverSinkWriter::new(config.clone(), schema.clone(), &target, 0, 0)
            .err()
            .expect("writer must validate before receiving any rows");
        assert_eq!(error.code, goose_common::ErrorCode::InvalidSql);
        for mode in [SinkWriteMode::Overwrite, SinkWriteMode::ErrorIfExists] {
            config.write_mode = mode;
            assert_eq!(
                commit_sink(&config, &schema, Vec::new()).unwrap_err().code,
                goose_common::ErrorCode::InvalidSql
            );
        }
    }
    let options = goose_ir::SinkOptions::default().with_column_compression("missing", "snappy");
    for location in [target.to_str().unwrap(), "s3://unused/invalid-options"] {
        let error = IcebergTableWriter::commit_parquet_files_location_with_options(
            location,
            &schema,
            &[],
            &[],
            SinkWriteMode::Overwrite,
            &options,
            &StorageCredentials::default(),
        )
        .unwrap_err();
        assert_eq!(error.code, goose_common::ErrorCode::InvalidSql);
    }
    assert!(!target.exists());
}

#[test]
fn custom_sink_config_and_receipts_retain_driver_and_options() {
    let spec = SinkSpec {
        target_path: "s3://sample-bucket/data.bcol".into(),
        table_name: None,
        format: IrSinkFormat::from_str_or_custom("bcol").unwrap(),
        write_mode: IrSinkWriteMode::Overwrite,
        partition_by: Vec::new(),
        options: goose_ir::SinkOptions {
            format_options: BTreeMap::from([("tag".into(), "example".into())]),
            ..Default::default()
        },
    };
    let config = sink_spec_to_config(&spec);
    assert_eq!(config.format, SinkFormat::Custom);
    assert_eq!(config.custom_driver.as_deref(), Some("bcol"));
    assert_eq!(config.custom_options, spec.options.format_options);
    let summary = SinkCommitSummary {
        target_path: config.target_path,
        format: config.format,
        custom_driver: config.custom_driver,
        write_mode: config.write_mode,
        rows_written: 4,
        files_written: 1,
        bytes_written: 64,
        output_files: Vec::new(),
        snapshot_id: None,
        format_version: None,
        encode_reports: Vec::new(),
    };
    let mut info = summary.to_commit_info();
    assert_eq!(info.format, spec.format);
    assert_eq!(
        SinkCommitSummary::from_commit_info(&info)
            .custom_driver
            .as_deref(),
        Some("bcol")
    );
    info.payload = None;
    let from_wire = SinkCommitSummary::from_commit_info(&info);
    assert_eq!(from_wire.format, SinkFormat::Custom);
    assert_eq!(from_wire.custom_driver.as_deref(), Some("bcol"));
    assert_eq!(from_wire.rows_written, 4);
}

#[test]
fn overwrite_accepts_only_matching_files_and_hive_directories() {
    let root = std::env::temp_dir().join(new_run_id());
    std::fs::create_dir(&root).unwrap();
    let schema = Schema::new(vec![goose_types::Field::new("id", DataType::Int64, false)]);
    for (format, extension) in [
        (SinkFormat::Parquet, "parquet"),
        (SinkFormat::Csv, "csv"),
        (SinkFormat::Jsonl, "jsonl"),
    ] {
        let target = root.join(extension);
        let data = target.join("id=1").join(format!("part.{extension}"));
        std::fs::create_dir_all(data.parent().unwrap()).unwrap();
        std::fs::write(&data, b"data").unwrap();
        for reserved in ["metadata", "attachments"] {
            let directory = target.join(reserved);
            std::fs::create_dir(&directory).unwrap();
            let cfg = SinkConfig {
                format,
                ..SinkConfig::new(&target)
            };
            assert!(
                commit_sink(&cfg, &schema, Vec::new()).is_err(),
                "{extension}/{reserved}"
            );
            assert!(directory.is_dir());
            assert!(!root.join(format!(".goose-lock-{extension}")).exists());
            std::fs::remove_dir(&directory).unwrap();
        }
        let notes = target.join("notes.txt");
        std::fs::write(&notes, b"keep me").unwrap();
        let cfg = SinkConfig {
            format,
            ..SinkConfig::new(&target)
        };
        assert!(commit_sink(&cfg, &schema, Vec::new()).is_err());
        assert_eq!(std::fs::read(&notes).unwrap(), b"keep me");
        std::fs::remove_file(notes).unwrap();
        #[cfg(unix)]
        {
            let link = target.join(format!("linked.{extension}"));
            std::os::unix::fs::symlink(&data, &link).unwrap();
            assert!(commit_sink(&cfg, &schema, Vec::new()).is_err());
            std::fs::remove_file(link).unwrap();
        }
        let summary = commit_sink(&cfg, &schema, Vec::new()).unwrap();
        assert_eq!(summary.output_files.len(), 1);
        assert!(!data.exists());
        assert!(!root.join(format!(".goose-lock-{extension}")).exists());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn queued_publishers_reacquire_the_current_inode() {
    let root = std::env::temp_dir().join(new_run_id());
    std::fs::create_dir(&root).unwrap();
    let target = root.join("table");
    let active = std::sync::atomic::AtomicUsize::new(0);
    let first = lock_sink_target(&target).unwrap();
    let gate = std::sync::Barrier::new(9);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let gate = &gate;
            let active = &active;
            let target = &target;
            scope.spawn(move || {
                gate.wait();
                for _ in 0..10 {
                    let _lock = lock_sink_target(target).unwrap();
                    assert_eq!(active.fetch_add(1, Ordering::SeqCst), 0);
                    std::thread::yield_now();
                    assert_eq!(active.fetch_sub(1, Ordering::SeqCst), 1);
                }
            });
        }
        gate.wait();
        drop(first);
    });
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
    std::fs::remove_dir(root).unwrap();
}

#[test]
fn commit_rechecks_enclosing_table_after_sink_preparation() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("data/snapshot");
    let config = SinkConfig::new(&target);
    let schema = Schema::new(vec![goose_types::Field::new("id", DataType::Int64, false)]);
    prepare_remote_sink(&config, &schema).unwrap();
    std::fs::create_dir_all(&target).unwrap();
    let part = target.join("part.parquet");
    std::fs::write(&part, b"preserve").unwrap();
    let metadata = root.path().join("metadata");
    std::fs::create_dir(&metadata).unwrap();
    std::fs::write(metadata.join("v1.metadata.json"), b"{}").unwrap();
    let error = commit_sink(&config, &schema, Vec::new()).unwrap_err();
    assert_eq!(error.code, goose_common::ErrorCode::InvalidSql);
    assert_eq!(std::fs::read(part).unwrap(), b"preserve");
}
