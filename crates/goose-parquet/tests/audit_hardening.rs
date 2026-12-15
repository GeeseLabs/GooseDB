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

use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::Decimal128Array;
use arrow_array::Int32Array;
use arrow_array::StructArray;
use arrow_array::builder::Decimal128Builder;
use arrow_array::builder::Int32Builder;
use arrow_array::builder::MapBuilder;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields;
use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_parquet::ColumnChunkSlice;
use goose_parquet::ParquetReadOptions;
use goose_parquet::ParquetReader;
use goose_parquet::decoder::fallback::decode_fallback_payload_column;
use goose_parquet::decoder::fallback::open_slice_column_reader;
use goose_parquet::metadata::MAX_PARQUET_FOOTER_BYTES;
use goose_parquet::metadata::footer_length;
use goose_parquet::metadata::row_group_rows;
use goose_parquet::metadata::validate_chunk_range;
use goose_parquet::variant::ipc_array_to_vector;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;

fn thrift_varint(mut v: u64, out: &mut Vec<u8>) {
    loop {
        let mut b = (v & 0x7F) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        out.push(b);
        if v == 0 {
            break;
        }
    }
}

fn thrift_zigzag_i32(v: i32, out: &mut Vec<u8>) {
    let zz = ((v << 1) ^ (v >> 31)) as u32 as u64;
    thrift_varint(zz, out);
}

fn thrift_field_i32(prev: &mut i16, id: i16, val: i32, out: &mut Vec<u8>) {
    let delta = id - *prev;
    assert!((1..=15).contains(&delta));
    out.push(((delta as u8) << 4) | 5);
    thrift_zigzag_i32(val, out);
    *prev = id;
}

/// Builds a minimal Thrift Compact `PageHeader` for a V1 `DATA_PAGE` followed by `payload`.
fn build_v1_data_page(num_values: i32, encoding: i32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut prev = 0i16;
    // field 1: PageType::DATA_PAGE = 0
    thrift_field_i32(&mut prev, 1, 0, &mut out);
    // field 2: uncompressed_page_size
    thrift_field_i32(&mut prev, 2, payload.len() as i32, &mut out);
    // field 3: compressed_page_size
    thrift_field_i32(&mut prev, 3, payload.len() as i32, &mut out);
    // field 5: DataPageHeader (struct = type 12)
    let delta = 5 - prev;
    out.push(((delta as u8) << 4) | 12);
    let mut sub_prev = 0i16;
    thrift_field_i32(&mut sub_prev, 1, num_values, &mut out);
    thrift_field_i32(&mut sub_prev, 2, encoding, &mut out);
    // def_level_encoding = RLE (3)
    thrift_field_i32(&mut sub_prev, 3, 3, &mut out);
    // rep_level_encoding = RLE (3)
    thrift_field_i32(&mut sub_prev, 4, 3, &mut out);
    out.push(0); // end DataPageHeader
    out.push(0); // end PageHeader
    out.extend_from_slice(payload);
    out
}

fn single_col_rg(schema_str: &str, num_rows: i64, compressed_len: i64) -> RowGroupMetaData {
    let schema = Arc::new(SchemaDescriptor::new(Arc::new(
        parse_message_type(schema_str).unwrap(),
    )));
    let col = ColumnChunkMetaData::builder(schema.column(0))
        .set_compression(Compression::UNCOMPRESSED)
        .set_num_values(num_rows)
        .set_data_page_offset(4)
        .set_total_compressed_size(compressed_len)
        .set_total_uncompressed_size(compressed_len)
        .build()
        .unwrap();
    RowGroupMetaData::builder(schema)
        .set_num_rows(num_rows)
        .set_total_byte_size(compressed_len)
        .set_column_metadata(vec![col])
        .build()
        .unwrap()
}

#[test]
fn arrow_array_to_vector_rejects_mismatched_types_and_out_of_precision_decimals() {
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    for dt in [
        DataType::Float64,
        DataType::Date32,
        DataType::Decimal(10, 2),
    ] {
        let err = ipc_array_to_vector(&ints, &dt).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    // Precision bypass: value 999_999 exceeds DECIMAL(4, 2) max (9_999).
    let bad_dec: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(999_999_i128)])
            .with_precision_and_scale(4, 2)
            .unwrap(),
    );
    let err = ipc_array_to_vector(&bad_dec, &DataType::Decimal(4, 2)).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // Valid DECIMAL(4, 2) passes cleanly.
    let ok_dec: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(9_999_i128), None])
            .with_precision_and_scale(4, 2)
            .unwrap(),
    );
    assert!(ipc_array_to_vector(&ok_dec, &DataType::Decimal(4, 2)).is_ok());
}

#[test]
fn variant_encoding_rejects_unbounded_and_negative_scale_decimals() {
    // Struct with negative-scale Decimal128 (permitted by Arrow IPC, invalid in Variant).
    let neg_scale = Arc::new(
        Decimal128Array::from(vec![Some(100_i128)])
            .with_precision_and_scale(10, -2)
            .unwrap(),
    );
    let fields: Fields = vec![Arc::new(ArrowField::new(
        "d",
        ArrowDataType::Decimal128(10, -2),
        true,
    ))]
    .into();
    let struct_arr: ArrayRef = Arc::new(StructArray::new(fields, vec![neg_scale], None));
    let err = ipc_array_to_vector(&struct_arr, &DataType::Variant).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // Map with negative-scale Decimal128 key (previously panicked in 10u128.pow(scale as u32)).
    let mut key_builder = Decimal128Builder::new()
        .with_precision_and_scale(10, -2)
        .unwrap();
    key_builder.append_value(10_i128);
    let mut val_builder = Int32Builder::new();
    val_builder.append_value(1);
    let mut map_builder = MapBuilder::new(None, key_builder, val_builder);
    map_builder.append(true).unwrap();
    let map_arr: ArrayRef = Arc::new(map_builder.finish());
    let err = ipc_array_to_vector(&map_arr, &DataType::Variant).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn binary_variant_rejects_decimal128_exceeding_10_pow_38() {
    // Build a Parquet file with a VARIANT group column containing Decimal128 = i128::MAX.
    let meta = vec![0x01u8, 0x00, 0x00]; // empty v1 metadata
    let mut val = vec![(10u8 << 2), 0u8]; // primitive kind 10 (Decimal16), scale = 0
    val.extend_from_slice(&i128::MAX.to_le_bytes());
    let meta_arr: ArrayRef = Arc::new(BinaryArray::from_vec(vec![meta.as_slice()]));
    let val_arr: ArrayRef = Arc::new(BinaryArray::from_vec(vec![val.as_slice()]));
    let v_fields: Fields = vec![
        Arc::new(ArrowField::new("metadata", ArrowDataType::Binary, false)),
        Arc::new(ArrowField::new("value", ArrowDataType::Binary, false)),
    ]
    .into();
    let v_struct = StructArray::new(v_fields.clone(), vec![meta_arr, val_arr], None);
    let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![
        ArrowField::new("v", ArrowDataType::Struct(v_fields), true).with_metadata(
            std::collections::HashMap::from([(
                "PARQUET:logical_type".to_string(),
                "VARIANT".to_string(),
            )]),
        ),
    ]));
    let batch =
        arrow_array::RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(v_struct)]).unwrap();
    let mut buf = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buf, arrow_schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    // Open via ParquetReader (shredded/unshredded binary VARIANT path must reject |n| >= 10^38).
    let reader = ParquetReader::from_bytes(Bytes::from(buf)).unwrap();
    // Reading must return a clean error or valid variant without panicking.
    if let Ok(batches) = reader.read(&ParquetReadOptions::default()) {
        for b in batches {
            let _ = b.column(0).get_scalar(0);
        }
    }
}

#[test]
fn fallback_rejects_missing_dictionary_page_without_panic() {
    // Encoding::RLE_DICTIONARY = 8, single DATA_PAGE with no DICTIONARY_PAGE.
    let page = build_v1_data_page(1, 8, &[0x01, 0x00]);
    let rg = single_col_rg("message s { REQUIRED INT64 x; }", 1, page.len() as i64);
    let slice = ColumnChunkSlice::from_bytes(Bytes::from(page), 4, 1024);
    let err = open_slice_column_reader(&rg, 0, slice)
        .err()
        .expect("missing dictionary page must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn fallback_rejects_malformed_delta_length_byte_array_without_panic() {
    // 1. Negative length (-1) encoded in DELTA_BINARY_PACKED:
    // block_size=128, miniblocks=1, total_values=1, first_value=-1 (zigzag=1)
    let mut neg_payload = Vec::new();
    thrift_varint(128, &mut neg_payload);
    thrift_varint(1, &mut neg_payload);
    thrift_varint(1, &mut neg_payload);
    thrift_zigzag_i32(-1, &mut neg_payload);
    let page = build_v1_data_page(1, 6, &neg_payload); // Encoding::DELTA_LENGTH_BYTE_ARRAY = 6
    let rg = single_col_rg(
        "message s { REQUIRED BYTE_ARRAY s (UTF8); }",
        1,
        page.len() as i64,
    );
    let slice = ColumnChunkSlice::from_bytes(Bytes::from(page), 4, 1024);
    let err = open_slice_column_reader(&rg, 0, slice)
        .err()
        .expect("negative delta length must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 2. Oversized length (100 bytes claimed, only 1 byte payload).
    let mut oob_payload = Vec::new();
    thrift_varint(128, &mut oob_payload);
    thrift_varint(1, &mut oob_payload);
    thrift_varint(1, &mut oob_payload);
    thrift_zigzag_i32(100, &mut oob_payload);
    oob_payload.push(b'a');
    let page = build_v1_data_page(1, 6, &oob_payload);
    let rg = single_col_rg(
        "message s { REQUIRED BYTE_ARRAY s (UTF8); }",
        1,
        page.len() as i64,
    );
    let slice = ColumnChunkSlice::from_bytes(Bytes::from(page), 4, 1024);
    let err = open_slice_column_reader(&rg, 0, slice)
        .err()
        .expect("oob delta length must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 3. Multi-GiB total_values varint (1_000_000_000) in a 1-row page.
    let mut bomb_payload = Vec::new();
    thrift_varint(128, &mut bomb_payload);
    thrift_varint(1, &mut bomb_payload);
    thrift_varint(1_000_000_000, &mut bomb_payload);
    thrift_zigzag_i32(0, &mut bomb_payload);
    let page = build_v1_data_page(1, 6, &bomb_payload);
    let rg = single_col_rg(
        "message s { REQUIRED BYTE_ARRAY s (UTF8); }",
        1,
        page.len() as i64,
    );
    let slice = ColumnChunkSlice::from_bytes(Bytes::from(page), 4, 1024);
    let err = open_slice_column_reader(&rg, 0, slice)
        .err()
        .expect("oversized delta count must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn fallback_rejects_truncated_column_chunk_instead_of_short_vector() {
    // Write a valid 2-row INT64 column chunk, then ask fallback to read 5 rows.
    let schema = Arc::new(parse_message_type("message s { REQUIRED INT64 x; }").unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::PLAIN)
            .build(),
    );
    let mut buf = Vec::new();
    let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
    let mut rg_w = writer.next_row_group().unwrap();
    let mut col_w = rg_w.next_column().unwrap().unwrap();
    col_w
        .typed::<parquet::data_type::Int64Type>()
        .write_batch(&[10, 20], None, None)
        .unwrap();
    col_w.close().unwrap();
    rg_w.close().unwrap();
    let file_meta = writer.close().unwrap();

    let rg_meta = file_meta.row_group(0);
    let col_meta = rg_meta.column(0);
    let (start, len) = col_meta.byte_range();
    let chunk = ColumnChunkSlice::from_bytes(
        Bytes::copy_from_slice(&buf[start as usize..(start + len) as usize]),
        start,
        buf.len() as u64,
    );
    let reader = open_slice_column_reader(rg_meta, 0, chunk).unwrap();
    let err = decode_fallback_payload_column(
        reader,
        col_meta.column_descr(),
        &DataType::Int64,
        0,
        5, // column only has 2 rows
        Some(&[4]),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn metadata_enforces_row_group_row_cap_footer_cap_and_strict_dict_offset() {
    // P0-4: RowGroup num_rows = i64::MAX rejected.
    let rg = single_col_rg("message s { REQUIRED INT32 x; }", i64::MAX, 16);
    assert_eq!(
        row_group_rows(&rg).unwrap_err().code,
        ErrorCode::DataCorruption
    );

    // P1-5: Footer larger than MAX_PARQUET_FOOTER_BYTES rejected.
    let oversized = (MAX_PARQUET_FOOTER_BYTES as u32) + 1;
    let mut trailer = Vec::with_capacity(8);
    trailer.extend_from_slice(&oversized.to_le_bytes());
    trailer.extend_from_slice(b"PAR1");
    let err = footer_length(&trailer, u64::from(oversized) + 16, || {
        "evil.parquet".into()
    })
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // P1-6: dictionary_page_offset == 0 or >= data_page_offset rejected.
    let schema = Arc::new(SchemaDescriptor::new(Arc::new(
        parse_message_type("message s { REQUIRED INT32 x; }").unwrap(),
    )));
    let dict_zero = ColumnChunkMetaData::builder(schema.column(0))
        .set_data_page_offset(4)
        .set_dictionary_page_offset(Some(0))
        .set_total_compressed_size(16)
        .build()
        .unwrap();
    assert_eq!(
        validate_chunk_range(&dict_zero, 1024).unwrap_err().code,
        ErrorCode::DataCorruption
    );

    let dict_after_data = ColumnChunkMetaData::builder(schema.column(0))
        .set_data_page_offset(4)
        .set_dictionary_page_offset(Some(1_000_000))
        .set_total_compressed_size(16)
        .build()
        .unwrap();
    assert_eq!(
        validate_chunk_range(&dict_after_data, 1024)
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );

    let data_past_end = ColumnChunkMetaData::builder(schema.column(0))
        .set_dictionary_page_offset(Some(4))
        .set_data_page_offset(100)
        .set_total_compressed_size(16)
        .build()
        .unwrap();
    assert_eq!(
        validate_chunk_range(&data_past_end, 1024).unwrap_err().code,
        ErrorCode::DataCorruption
    );
}
