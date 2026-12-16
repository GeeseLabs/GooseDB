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

use goose_io::SinkRuntime;
use goose_io::WorkerStorageProvider;
use goose_io::credentials::StorageCredentials;
use goose_io::storage_provider::*;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_vector::COMPRESSED_CHUNK_FLAG;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::decode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk_compressed;

#[test]
fn named_iceberg_workers_receive_only_the_table_prefix() {
    let warehouse = "s3://fixture/lake";
    let table = "s3://fixture/lake/sales/events";
    let credentials =
        StorageCredentials::from_wire_entries(vec![(warehouse.into(), Vec::new(), None)]).unwrap();
    let provider = IoStorageProvider::with_credentials(credentials);
    let mut spec = SinkSpec::new(
        table,
        goose_ir::SinkFormat::Iceberg,
        goose_ir::SinkWriteMode::Append,
    );
    spec.options.iceberg_catalog = Some(Box::new(goose_ir::plan::IcebergCatalogWrite {
        kind: goose_ir::plan::IcebergCatalogKind::Directory,
        warehouse: warehouse.into(),
        namespace: vec!["sales".into()],
        name: "events".into(),
        base: None,
    }));
    assert_eq!(
        provider.try_sink_credentials_wire(&spec).unwrap(),
        vec![(table.into(), Vec::new(), None)]
    );
}

#[test]
fn wire_credentials_keep_worker_policy_for_shuffle_and_sink() {
    let policy = goose_io::LocationPolicy::confined(Vec::new());
    let provider = IoStorageProvider::with_credentials(
        StorageCredentials::default().with_location_policy(policy),
    );
    let grants = vec![("s3://fixture-bucket".into(), Vec::new(), None)];
    let target = std::env::temp_dir().join(goose_io::new_run_id());
    let location = target.to_str().unwrap();
    assert_eq!(
        provider
            .open_shuffle_store(location, grants.clone())
            .err()
            .unwrap()
            .code,
        ErrorCode::AccessDenied
    );
    let runtime = provider
        .sink_runtime_with_credentials(grants)
        .unwrap()
        .unwrap();
    let spec = SinkSpec::new(
        location,
        goose_ir::SinkFormat::Parquet,
        goose_ir::SinkWriteMode::Overwrite,
    );
    let staging = runtime.staging_dir_for(location, "fixture-run");
    assert_eq!(
        runtime
            .open_driver_writer(&spec, &Schema::new(Vec::new()), &staging, 1, 0)
            .err()
            .unwrap()
            .code,
        ErrorCode::AccessDenied
    );
    assert!(!target.exists());
    assert!(!staging.exists());
}

#[test]
fn lz4_wire_chunk_compression_roundtrip_and_corruption_bounds() {
    ensure_wire_chunk_compression();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let n = 512usize;
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64 % 8)).collect();
    let tags: Vec<ScalarValue> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "compressible_wire_exchange_payload_segment_{:02}",
                i % 4
            ))
        })
        .collect();
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &tags).unwrap(),
        ],
    )
    .unwrap();

    let raw_wire = encode_row_vector_chunk(std::slice::from_ref(&batch));
    let comp_wire = encode_row_vector_chunk_compressed(std::slice::from_ref(&batch));
    let header = u32::from_le_bytes(comp_wire[0..4].try_into().unwrap());
    assert_ne!(header & COMPRESSED_CHUNK_FLAG, 0);
    assert!(
        comp_wire.len() * 2 < raw_wire.len(),
        "expected LZ4 wire chunk < 50% of raw size: comp={}, raw={}",
        comp_wire.len(),
        raw_wire.len()
    );
    let decoded = decode_row_vector_chunk(&comp_wire).unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0], batch);

    // Corrupt uncompressed_len above MAX_DECOMPRESSED_CHUNK_BYTES -> DataCorruption.
    let mut zip_bomb = comp_wire.clone();
    let over_cap = (MAX_DECOMPRESSED_CHUNK_BYTES as u32) + 1;
    zip_bomb[4..8].copy_from_slice(&over_cap.to_le_bytes());
    assert_eq!(
        decode_row_vector_chunk(&zip_bomb).unwrap_err().code,
        ErrorCode::DataCorruption
    );
}
