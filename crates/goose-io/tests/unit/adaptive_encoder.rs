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

use arrow_array::Int64Array;
use goose_io::adaptive_encoder::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn setup() -> (RowVector, AdaptiveParquetWriter) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let values = (0..9).map(ScalarValue::Int64).collect::<Vec<_>>();
    let vector = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let config = AdaptiveEncoderConfig {
        row_group_rows_override: Some(2),
        ..Default::default()
    };
    let writer = AdaptiveParquetWriter::new_in_memory(&schema, config, None).unwrap();
    (RowVector::new(schema, vec![vector]).unwrap(), writer)
}

#[test]
fn reverse_start_keeps_row_groups_in_arrival_order() {
    let (batch, mut writer) = setup();
    let first = writer
        .prepare_shared_batch(&batch.slice(0, 5))
        .unwrap()
        .unwrap();
    let second = writer
        .prepare_shared_batch(&batch.slice(5, 4))
        .unwrap()
        .unwrap();
    std::thread::scope(|scope| {
        let later = scope.spawn(second);
        first().unwrap();
        later.join().unwrap().unwrap();
    });
    let (bytes, summary) = writer.finish_to_vec().unwrap();
    assert_eq!(summary.rows_written, 9);
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
    assert_eq!(reader.metadata().num_row_groups(), 5);
    let mut actual = Vec::new();
    for rb in reader.build().unwrap() {
        let rb = rb.unwrap();
        let col = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        actual.extend_from_slice(col.values());
    }
    assert_eq!(actual, (0..9).collect::<Vec<_>>());
}

#[test]
fn abandoned_group_wakes_later_writers_and_blocks_publication() {
    let (batch, mut writer) = setup();
    let first = writer
        .prepare_shared_batch(&batch.slice(0, 2))
        .unwrap()
        .unwrap();
    let second = writer
        .prepare_shared_batch(&batch.slice(2, 2))
        .unwrap()
        .unwrap();
    std::thread::scope(|scope| {
        let later = scope.spawn(second);
        drop(first);
        assert!(later.join().unwrap().is_err());
    });
    assert!(writer.finish_to_vec().is_err());
}
