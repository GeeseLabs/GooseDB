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

//! Replay global aggregates with decisive values and with full-column scans.

use std::sync::Arc;

use divan::Bencher;
use divan::counter::ItemsCount;
use goose_exec::bench_support::Aggregation;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_typed;
use goose_vector::RowVector;
use goose_vector::Vector;

#[divan::bench(args = [AggFunc::AnyValue, AggFunc::BoolAnd, AggFunc::BoolOr], sample_count = 15, sample_size = 1)]
fn nullable(bencher: Bencher, func: AggFunc) {
    const ROWS: usize = 4096;
    let batches = if super::smoke() { 2 } else { 64 };
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Boolean, true)]));
    let values = (0..ROWS)
        .map(|i| {
            if i % 7 == 0 {
                ScalarValue::Null(DataType::Boolean)
            } else {
                ScalarValue::Boolean(true)
            }
        })
        .collect::<Vec<_>>();
    let column = Vector::from_scalars(&DataType::Boolean, &values).unwrap();
    let batch = RowVector::new(schema.clone(), vec![Arc::new(column)]).unwrap();
    let expr = Expr::Aggregate {
        func,
        args: vec![col_typed(None, "v", DataType::Boolean)],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Boolean,
    };
    let agg = Aggregation::new(vec![], &[expr], &schema, schema.clone(), 1, None);
    let ingest = |driver: &mut _| {
        for _ in 0..batches {
            agg.ingest(driver, &batch);
        }
    };
    let mut driver = agg.driver();
    ingest(&mut driver);
    let output = agg.finalize(vec![driver], ROWS);
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].num_rows, 1);
    assert_eq!(
        output[0].column(0).get_scalar(0),
        ScalarValue::Boolean(true)
    );
    bencher
        .counter(ItemsCount::new(ROWS * batches))
        .with_inputs(|| agg.driver())
        .bench_local_refs(ingest);
}
