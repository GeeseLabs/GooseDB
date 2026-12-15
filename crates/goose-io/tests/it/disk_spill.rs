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

use std::path::Path;
use std::sync::Arc;

use goose_common::ErrorCode;
use goose_io::spill::DiskSpillRuntime;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;
use goose_vector::GooseFrame;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use crate::common::TestDir;

fn assert_dir_empty_or_missing(dir: &Path) {
    if !dir.exists() {
        return;
    }
    let entries: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(
        entries.is_empty(),
        "expected spill dir {} to be empty after cleanup, found: {:?}",
        dir.display(),
        entries.iter().map(|e| e.path()).collect::<Vec<_>>()
    );
}

#[test]
fn disk_spill_runtime_lz4_compression_crc32_and_raii_cleanup() {
    let dir = TestDir::new("disk_spill");
    let spill_root = dir.path().join("spill");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let n = 4_096usize;
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let payloads: Vec<ScalarValue> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "repetitive_compressible_payload_bucket_{:02}_aaaaaaaaaaaaaaaaaaaa",
                i % 16
            ))
        })
        .collect();
    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Utf8, &payloads).unwrap()),
        ],
        n,
    )
    .unwrap();
    let raw_frame_len = GooseFrame::encode_batch_aligned(&batch).len() as u64;

    {
        let rt = DiskSpillRuntime::new(spill_root.clone());
        // Lazy creation: directory must not exist until a spill file is created.
        assert!(!spill_root.exists());

        let mut writer = rt.create_spill_file("lz4_check").unwrap();
        let compressed_written = writer.write_batch(&batch).unwrap();
        assert!(
            raw_frame_len * 2 > compressed_written * 3,
            "expected > 1.5x LZ4 compression ratio: raw={raw_frame_len}, compressed={compressed_written}"
        );
        let reader = writer.finish().unwrap();
        assert_eq!(reader.num_batches(), 1);
        let restored = reader.read_batch(0).unwrap();
        assert_eq!(restored.num_rows, n);
        assert_eq!(restored.get_row(0), batch.get_row(0));
        assert_eq!(restored.get_row(n - 1), batch.get_row(n - 1));
        assert!(rt.bytes_spilled() > 0);
        assert_eq!(rt.files_created(), 1);

        // Corrupt a payload byte in the on-disk spill file -> CRC32 must detect DataCorruption.
        let run_dir = std::fs::read_dir(&spill_root)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let spill_file = std::fs::read_dir(&run_dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let mut bytes = std::fs::read(&spill_file).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0x5A;
        std::fs::write(&spill_file, &bytes).unwrap();

        let err = reader.read_batch(0).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    // RAII Drop cleanup must remove the query spill directory completely.
    assert_dir_empty_or_missing(&spill_root);
}
