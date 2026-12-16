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

use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use goose_ir::ScalarValue;
use goose_ir::col;
use goose_ir::lit;
use goose_parquet::ParquetReadOptions;
use goose_parquet::ParquetReader;
use goose_parquet::decoder::test_utils::thrift_scan::FastPageScanner;
use goose_parquet::decoder::test_utils::thrift_scan::RawPageKind;
use parquet::basic::Encoding;
use parquet::column::page::CompressedPage;
use parquet::column::page::Page;
use parquet::column::page::PageWriter;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataWriter;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::properties::WriterVersion;
use parquet::file::writer::SerializedPageWriter;
use parquet::file::writer::TrackedWrite;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;

const ROWS: [[i64; 2]; 5] = [[1, 10], [7, 20], [7, 30], [2, 40], [7, 50]];

fn plain_page(version: WriterVersion, rows: &[[i64; 2]], column: usize) -> CompressedPage {
    let buf: Bytes = rows
        .iter()
        .flat_map(|row| row[column].to_le_bytes())
        .collect();
    let size = buf.len();
    let num_values = rows.len() as u32;
    let page = match version {
        WriterVersion::PARQUET_1_0 => Page::DataPage {
            buf,
            num_values,
            encoding: Encoding::PLAIN,
            def_level_encoding: Encoding::RLE,
            rep_level_encoding: Encoding::RLE,
            statistics: None,
        },
        WriterVersion::PARQUET_2_0 => Page::DataPageV2 {
            buf,
            num_values,
            encoding: Encoding::PLAIN,
            num_nulls: 0,
            num_rows: num_values,
            def_levels_byte_len: 0,
            rep_levels_byte_len: 0,
            is_compressed: false,
            statistics: None,
        },
    };
    CompressedPage::new(page, size)
}

fn file_with_empty_pages(version: WriterVersion) -> Bytes {
    let schema =
        parse_message_type("message root { REQUIRED INT64 key; REQUIRED INT64 payload; }").unwrap();
    let schema = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
    let count = ROWS.len() as i64;
    let mut group = RowGroupMetaData::builder(schema.clone()).set_num_rows(count);
    let mut bytes = Vec::new();
    let mut file = TrackedWrite::new(&mut bytes);
    file.write_all(b"PAR1").unwrap();
    let start = file.bytes_written();
    for (column, desc) in schema.columns().iter().enumerate() {
        let offset = file.bytes_written();
        let mut pages = SerializedPageWriter::new(&mut file);
        let (first, second) = ROWS.split_at(2);
        for rows in [&[], first, &[], second] {
            pages.write_page(plain_page(version, rows, column)).unwrap();
        }
        let size = (file.bytes_written() - offset) as i64;
        let chunk = ColumnChunkMetaData::builder(desc.clone())
            .set_encodings(vec![Encoding::PLAIN, Encoding::RLE])
            .set_num_values(count)
            .set_data_page_offset(offset as i64)
            .set_total_compressed_size(size)
            .set_total_uncompressed_size(size)
            .build()
            .unwrap();
        group = group.add_column_metadata(chunk);
    }
    let group = group
        .set_total_byte_size((file.bytes_written() - start) as i64)
        .build()
        .unwrap();
    let footer = FileMetaData::new(version.as_num(), count, None, None, schema, None);
    let metadata = ParquetMetaData::new(footer, vec![group]);
    ParquetMetaDataWriter::new_with_tracked(file, &metadata)
        .finish()
        .unwrap();
    bytes.into()
}

#[test]
fn full_and_filtered_scans_cross_leading_and_interior_empty_pages() {
    for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        let bytes = file_with_empty_pages(version);
        let reader = ParquetReader::from_bytes(bytes.clone()).unwrap();

        // Read the physical Thrift headers before the cursor can skip empty pages.
        for chunk in reader.metadata().row_group(0).columns() {
            let (start, len) = chunk.byte_range();
            let mut pages = FastPageScanner::new(&bytes[start as usize..(start + len) as usize]);
            for expected in [0, 2, 0, 3] {
                let kind = pages.next_page().unwrap().unwrap().kind;
                let count = match (version, kind) {
                    (WriterVersion::PARQUET_1_0, RawPageKind::DataV1 { num_values, .. })
                    | (WriterVersion::PARQUET_2_0, RawPageKind::DataV2 { num_values, .. }) => {
                        num_values
                    }
                    _ => panic!("unexpected page for {version:?}: {kind:?}"),
                };
                assert_eq!(count, expected);
            }
            assert!(pages.next_page().unwrap().is_none());
        }

        let scan = |filters| {
            reader
                .read(&ParquetReadOptions {
                    filters,
                    ..Default::default()
                })
                .unwrap()
                .into_iter()
                .flat_map(|batch| (0..batch.num_rows).map(move |i| batch.get_row(i)))
                .collect::<Vec<_>>()
        };
        let expected = ROWS.map(|row| row.map(ScalarValue::Int64));
        assert_eq!(scan(vec![]), expected);
        assert_eq!(
            scan(vec![col("key").eq(lit(7_i64))]),
            [1, 2, 4].map(|i| expected[i].clone())
        );
    }
}
