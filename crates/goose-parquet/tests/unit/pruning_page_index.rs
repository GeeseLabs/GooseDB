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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_parquet::ByteRange;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::pruning::page_index::test_utils::*;
use goose_parquet::pruning::page_index::*;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::index_reader::decode_column_index;

#[test]
fn sparse_pages_fall_back_before_reading_an_invalid_dictionary() {
    use parquet::file::page_index::offset_index::PageLocation;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    let schema = SchemaDescriptor::new(Arc::new(
        parse_message_type("message root { REQUIRED INT64 key; }").unwrap(),
    ));
    let plan = PageScanPlan {
        rows: std::iter::once(0..1).collect(),
        columns: [(
            0,
            Arc::from([
                IndexedPage {
                    rows: 0..1,
                    bytes: ByteRange::new(10, 4),
                },
                IndexedPage {
                    rows: 1..2,
                    bytes: ByteRange::new(14, 4),
                },
            ]),
        )]
        .into(),
    };
    let offsets = [
        PageLocation {
            offset: 10,
            compressed_page_size: 4,
            first_row_index: 0,
        },
        PageLocation {
            offset: 14,
            compressed_page_size: 4,
            first_row_index: 1,
        },
    ];
    for offset in [-1, 10, 20] {
        let metadata = ColumnChunkMetaData::builder(schema.column(0))
            .set_data_page_offset(10)
            .set_dictionary_page_offset(Some(offset))
            .set_total_compressed_size(16)
            .build()
            .unwrap();
        assert!(indexed_pages(&metadata, &offsets, 2, 32).is_none());
        let column = plan
            .read_column(0, &metadata, 0..2, Some(&[0]), 32, |_| {
                panic!("invalid dictionary offset reached sparse loader")
            })
            .unwrap();
        assert!(column.is_none());
    }
}

#[test]
fn nullable_float_page_bounds_preserve_nan_not_equal_rows() {
    let predicate = EarlyPredicate::Cmp {
        op: BinaryOp::NotEq,
        lit: ScalarValue::Float32(7.0),
    };
    let bounds = (ScalarValue::Float32(7.0), ScalarValue::Float32(7.0));
    for maybe_nan in [None, Some(1)] {
        assert!(page_may_match(
            &predicate,
            false,
            Some(0),
            maybe_nan,
            &DataType::Float32,
            Some(&bounds),
        ));
    }
    assert!(!page_may_match(
        &predicate,
        false,
        Some(0),
        Some(0),
        &DataType::Float32,
        Some(&bounds),
    ));
    assert!(!page_may_match(
        &predicate,
        true,
        None,
        None,
        &DataType::Float32,
        None,
    ));
    assert!(page_may_match(
        &EarlyPredicate::IsNull,
        true,
        None,
        None,
        &DataType::Float32,
        None,
    ));
}

#[test]
fn floating_page_bounds_include_nan_only_if_possible() {
    let bounds = (ScalarValue::Float64(1.0), ScalarValue::Float64(2.0));
    let nan = ScalarValue::Float64(f64::NAN);
    for predicate in [
        EarlyPredicate::Cmp {
            op: BinaryOp::Gt,
            lit: ScalarValue::Float64(f64::INFINITY),
        },
        EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit: nan.clone(),
        },
        EarlyPredicate::InSet(vec![nan.clone()]),
        EarlyPredicate::Between {
            low: nan.clone(),
            high: nan.clone(),
        },
    ] {
        for count in [None, Some(0), Some(1)] {
            assert_eq!(
                page_may_match(
                    &predicate,
                    false,
                    Some(0),
                    count,
                    &DataType::Float64,
                    Some(&bounds)
                ),
                count != Some(0)
            );
        }
    }
}

#[test]
fn truncated_nan_counts_do_not_panic_and_reject_unsafe_column_index() {
    let mut raw = Vec::new();
    // Field 1: required list<bool> null_pages = [false, false]
    raw.extend([0x19, 0x22, 0x00, 0x00]);
    // Field 2: required list<binary> min_values = [1.0f32, 2.0f32]
    raw.extend([0x19, 0x28]);
    for v in [1.0f32, 2.0f32] {
        raw.push(4);
        raw.extend(v.to_le_bytes());
    }
    // Field 3: required list<binary> max_values = [1.0f32, 2.0f32]
    raw.extend([0x19, 0x28]);
    for v in [1.0f32, 2.0f32] {
        raw.push(4);
        raw.extend(v.to_le_bytes());
    }
    // Field 4: required BoundaryOrder::UNORDERED (0)
    raw.extend([0x15, 0x00]);
    // Field 8 (delta 4): optional list<i64> nan_counts = [] (truncated length!)
    raw.extend([0x49, 0x06, 0x00]);

    let bad_index =
        decode_column_index(&raw, parquet::basic::Type::FLOAT).expect("valid thrift struct");
    assert_eq!(bad_index.num_pages(), 2);
    assert!(
        bad_index
            .nan_counts()
            .is_some_and(|nc| nc.len() as u64 != bad_index.num_pages())
    );
    assert!(
        bad_index
            .nan_counts()
            .filter(|nc| nc.len() as u64 == bad_index.num_pages())
            .and_then(|nc| nc.get(1).copied())
            .filter(|&c| c >= 0)
            .is_none()
    );
}
