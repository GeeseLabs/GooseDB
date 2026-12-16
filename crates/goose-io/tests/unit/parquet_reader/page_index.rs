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

use goose_io::object_store::CoalesceOptions;
use goose_io::parquet_decoder::EarlyPredicate;
use goose_io::test_utils::parquet_reader::CachedParquetFileTestExt;
use goose_ir::DataType;

#[test]
fn page_index_compares_decimal_runtime_bounds_at_column_scale() {
    use goose_io::RuntimeFilter;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    let schema = Arc::new(
        parse_message_type("message root { REQUIRED INT64 amount (DECIMAL(10,2)); }").unwrap(),
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(8)
            .set_write_batch_size(8)
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props).unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let mut amount = rg.next_column().unwrap().unwrap();
    amount
        .typed::<Int64Type>()
        .write_batch(&(0..64).collect::<Vec<_>>(), None, None)
        .unwrap();
    amount.close().unwrap();
    rg.close().unwrap();
    writer.close().unwrap();

    let file = goose_io::test_utils::parquet_reader::metadata::load_single_parquet_file(
        path.to_str().unwrap(),
        None,
        None,
        None,
        false,
    )
    .unwrap();
    let plan = |filter: RuntimeFilter| {
        let predicates = vec![(0, vec![EarlyPredicate::Runtime(filter)])];
        file.plan_pages(0, &[0], &predicates, None, CoalesceOptions::default(), None)
            .unwrap()
    };
    let decimal = DataType::Decimal(10, 2);
    let matching = RuntimeFilter::from_i64_keys("amount", &[25]).with_logical_type(decimal.clone());
    let page = plan(matching).unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0], 24..32);

    let unselective =
        RuntimeFilter::from_i64_range("amount", 0, 63, 1.0).with_logical_type(decimal);
    assert!(plan(unselective).is_none());

    let incompatible =
        RuntimeFilter::from_i64_keys("amount", &[25]).with_logical_type(DataType::Decimal(10, 3));
    assert!(plan(incompatible).is_none());
    assert!(plan(RuntimeFilter::from_i64_keys("amount", &[25])).is_none());
    std::fs::remove_file(path).unwrap();
}

#[test]
fn page_pruned_parquet_morsel_bytes_are_invariant_to_driver_count() {
    use goose_io::ParquetTableSource;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use goose_vector::TableSource;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("page_pruned_drivers.parquet");
    let schema = Arc::new(parse_message_type("message root { REQUIRED INT64 v; }").unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(256)
            .set_write_batch_size(256)
            .build(),
    );
    let mut writer =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, props).unwrap();
    for _ in 0..2 {
        let mut rg = writer.next_row_group().unwrap();
        let mut col_writer = rg.next_column().unwrap().unwrap();
        let vals: Vec<i64> = (0..512).collect();
        col_writer
            .typed::<Int64Type>()
            .write_batch(&vals, None, None)
            .unwrap();
        col_writer.close().unwrap();
        rg.close().unwrap();
    }
    writer.close().unwrap();

    let src = ParquetTableSource::open("page_pruned_drivers", vec![path]).unwrap();
    let filter = col("v").lt(Expr::Literal(ScalarValue::Int64(256)));
    let plan_for = |drivers| {
        let (morsels, stats) = src
            .plan_morsels_for_drivers(None, std::slice::from_ref(&filter), &[], 256, drivers)
            .unwrap();
        let planned_bytes: u64 = morsels
            .iter()
            .map(|m| m.planned_scan_bytes().expect("weighted parquet morsel"))
            .sum();
        let mut rows = 0usize;
        for m in &morsels {
            for b in src.read_morsel(m, 256).unwrap() {
                rows += b.num_rows;
            }
        }
        (planned_bytes, stats.bytes_scanned, rows)
    };
    let (bytes_1, total_1, rows_1) = plan_for(1);
    let (bytes_2, total_2, rows_2) = plan_for(2);
    assert_eq!(total_1, total_2);
    assert_eq!(rows_1, 512);
    assert_eq!(rows_2, 512);
    assert_eq!(bytes_1, bytes_2);
    assert!(bytes_1 > 0 && bytes_1 < total_1);
}
