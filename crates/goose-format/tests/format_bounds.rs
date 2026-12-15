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

use bytes::Bytes;
use goose_common::ErrorCode;
use goose_format::DATA_START;
use goose_format::MAX_CATALOG_BYTES;
use goose_format::ROOT_BYTES;
use goose_format::Root;
use goose_format::VERSION;
use goose_format::WriteMode;
use goose_format::catalog::CATALOG_CODEC_LZ4;
use goose_format::catalog::CatalogSegment;
use goose_format::catalog::HEADER;
use goose_format::catalog::OwnedCatalog;
use goose_format::catalog::RootDecode;
use goose_format::catalog::VerifiedSegment;
use goose_format::catalog::read_catalog;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;

fn segment() -> CatalogSegment {
    let mut catalog = OwnedCatalog::default();
    let schema = Schema::new(vec![Field::new("long_field_name", DataType::Int64, false)]);
    catalog
        .table_mut("table", &schema, WriteMode::Append, None)
        .unwrap();
    CatalogSegment::snapshot(&catalog).unwrap()
}

fn root() -> Root {
    Root {
        version: VERSION,
        catalog_codec: CATALOG_CODEC_LZ4,
        incompat_features: 0,
        ro_compat_features: 0,
        generation: 1,
        committed_len: DATA_START + 1 + ROOT_BYTES as u64,
        catalog_offset: DATA_START,
        compressed_len: 1,
        uncompressed_len: MAX_CATALOG_BYTES as u64 + 1,
        catalog_crc32: 0,
    }
}

#[test]
fn version_one_is_rejected_before_decoding() {
    let old = Root {
        version: 1,
        uncompressed_len: 1,
        ..root()
    };
    assert_eq!(
        Root::decode_checked(&old.encode(HEADER), HEADER, old.committed_len),
        RootDecode::Unsupported("Unsupported Goose format version 1 (supported: 2)".into())
    );
}

#[test]
fn oversized_catalog_rejected_before_read_or_decompression() {
    let root = root();
    let result = read_catalog(root, root.committed_len, |_| {
        panic!("must check limits before reading")
    });
    assert_eq!(result.err().unwrap().code, ErrorCode::DataCorruption);
}

#[test]
fn unaligned_input_and_extensions_round_trip() {
    let mut catalog = segment();
    catalog.extensions.push(("future".into(), vec![1, 2, 3]));
    let mut buf = vec![0; 3];
    buf.extend(catalog.encode().unwrap());
    let segment = VerifiedSegment::new(Bytes::from(buf).slice(3..)).unwrap();
    assert_eq!(segment.bytes().as_ptr() as usize % 16, 0);
    assert_eq!(segment.root().extensions[0].0.as_str(), "future");
    assert_eq!(segment.root().extensions[0].1.as_slice(), [1, 2, 3]);
    assert_eq!(segment.snapshot_tables().unwrap()[0].name.as_str(), "table");
}

#[test]
fn fuzz_corrupted_archives_never_panic() {
    let raw = Bytes::from(segment().encode().unwrap());
    let valid = VerifiedSegment::new(raw.clone()).unwrap();
    let table = &valid.snapshot_tables().unwrap()[0];
    let base = valid.bytes().as_ptr() as usize;
    let field = &table.schema.fields[0];
    let at = std::ptr::from_ref(&table.schema.fields) as usize - base;
    let tag = std::ptr::from_ref(&field.logical_type) as usize - base;
    let string = field.name.as_str().as_ptr() as usize - base;
    for (pos, bytes) in [
        (4, u32::MAX.to_le_bytes().as_slice()),
        (8, &u32::MAX.to_le_bytes()),
        (12, &u32::MAX.to_le_bytes()),
        (at, &i32::MAX.to_le_bytes()),
        (at, &i32::MIN.to_le_bytes()),
        (at + 4, &u32::MAX.to_le_bytes()),
        (tag, &[255]),
        (string, &[255]),
    ] {
        let mut corrupt = raw.to_vec();
        corrupt[pos..pos + bytes.len()].copy_from_slice(bytes);
        assert_eq!(
            VerifiedSegment::new(corrupt.into()).unwrap_err().code,
            ErrorCode::DataCorruption
        );
    }
    for i in 0..raw.len() {
        assert!(VerifiedSegment::new(raw.slice(..i)).is_err());
        let mut corrupt = raw.to_vec();
        corrupt[i] ^= 128;
        let _ = VerifiedSegment::new(corrupt.into());
    }
}
