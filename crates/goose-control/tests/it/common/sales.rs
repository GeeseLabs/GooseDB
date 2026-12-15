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

use goose_io::StreamingParquetWriter;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;

pub fn encode_sales_parquet(ids: &[i64], amounts: &[i64]) -> Vec<u8> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]);
    let id_scalars: Vec<ScalarValue> = ids.iter().copied().map(ScalarValue::Int64).collect();
    let amt_scalars: Vec<ScalarValue> = amounts.iter().copied().map(ScalarValue::Int64).collect();
    let batch = super::row_batch(&schema, &[id_scalars, amt_scalars]);
    let mut w = StreamingParquetWriter::new_in_memory(&schema, 1024).unwrap();
    w.write_batch(&batch).unwrap();
    w.finish_to_bytes().unwrap()
}
