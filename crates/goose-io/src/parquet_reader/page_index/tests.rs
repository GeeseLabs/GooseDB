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

use goose_ir::DataType;

use super::*;

#[test]
fn page_index_compares_decimal_runtime_bounds_at_column_scale() {
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    use crate::RuntimeFilter;

    let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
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

    let file = super::super::metadata::load_single_parquet_file(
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
