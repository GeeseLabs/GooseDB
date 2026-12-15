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

use std::path::PathBuf;

use goose_io::write_parquet_file;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;

pub fn write_orders_and_customers(dir: &std::path::Path) -> (PathBuf, PathBuf) {
    let orders_schema = Schema::new(vec![
        Field::new("o_id", DataType::Int64, false),
        Field::new("o_cust", DataType::Int32, false),
        Field::new("o_amount", DataType::Float64, true),
        Field::new("o_region", DataType::Utf8, false),
    ]);
    let n = 600usize;
    let o_ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let o_custs: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Int32((i % 10) as i32))
        .collect();
    let o_amts: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 20 == 0 {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64(((i % 10) + 1) as f64 * 10.0)
            }
        })
        .collect();
    let o_regs: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(["US", "EU", "APAC"][i % 3].into()))
        .collect();
    let orders_batch = super::row_batch(&orders_schema, &[o_ids, o_custs, o_amts, o_regs]);
    let orders_path = dir.join("orders.parquet");
    write_parquet_file(&orders_path, &orders_schema, &[orders_batch], 150).unwrap();

    let cust_schema = Schema::new(vec![
        Field::new("c_id", DataType::Int32, false),
        Field::new("c_tier", DataType::Utf8, false),
    ]);
    let c_ids: Vec<ScalarValue> = (0..10).map(ScalarValue::Int32).collect();
    let c_tiers: Vec<ScalarValue> = (0..10)
        .map(|i| {
            ScalarValue::Utf8(if i % 2 == 0 {
                "GOLD".into()
            } else {
                "SILVER".into()
            })
        })
        .collect();
    let cust_batch = super::row_batch(&cust_schema, &[c_ids, c_tiers]);
    let cust_path = dir.join("customers.parquet");
    write_parquet_file(&cust_path, &cust_schema, &[cust_batch], 64).unwrap();

    (orders_path, cust_path)
}
