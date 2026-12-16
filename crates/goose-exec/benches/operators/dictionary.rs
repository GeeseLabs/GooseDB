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

//! Replay native dictionary batches without timing Parquet reads or input construction.

use std::sync::Arc;

use divan::Bencher;
use divan::counter::ItemsCount;
use goose_exec::MemoryPool;
use goose_exec::bench_support::Aggregation;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::count_star;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::Vector;

#[divan::bench(sample_count = 7, sample_size = 1)]
fn group_by_ten_dictionary_values(bencher: Bencher) {
    const ROWS: usize = 1024;
    let batches = if super::smoke() { 8 } else { 8192 };
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let keys: Vec<_> = (0..10)
        .map(|i| ScalarValue::Utf8(format!("dictionary entry {i}")))
        .collect();
    let values = Arc::new(
        Vector::from_scalars(&DataType::Utf8, &keys)
            .unwrap()
            .to_flat(),
    );
    let batch = RowVector::new(
        schema.clone(),
        vec![Arc::new(Vector::Dictionary(DictionaryVector {
            indices: (0..ROWS)
                .map(|i| (i % keys.len()) as u32)
                .collect::<Vec<_>>()
                .into(),
            values,
            nulls: None,
        }))],
    )
    .unwrap();
    let setup = || {
        let pool = MemoryPool::new(64 << 20);
        let agg = Aggregation::new(
            vec![col("k")],
            &[count_star()],
            &schema,
            output.clone(),
            1,
            Some(pool.clone()),
        );
        let driver = agg.driver();
        (agg, driver, pool)
    };
    let ingest = |(agg, driver, _): &mut (Aggregation, _, _)| {
        for _ in 0..batches {
            agg.ingest(driver, &batch);
        }
    };
    let mut input = setup();
    ingest(&mut input);
    let (agg, driver, pool) = input;
    let out = agg.finalize(vec![driver], ROWS);
    let mut counts = std::collections::HashMap::new();
    for batch in out {
        for row in 0..batch.num_rows {
            assert!(
                counts
                    .insert(
                        batch.column(0).get_scalar(row),
                        batch.column(1).get_scalar(row)
                    )
                    .is_none()
            );
        }
    }
    assert_eq!(counts.len(), keys.len());
    for (index, key) in keys.iter().enumerate() {
        let n = (ROWS / keys.len() + usize::from(index < ROWS % keys.len())) * batches;
        assert_eq!(counts[key], ScalarValue::Int64(n as i64));
    }
    assert!(pool.peak_bytes() <= 64 << 20);
    if super::enabled("GOOSE_BENCH_STATS") {
        eprintln!("dictionary peak_bytes={}", pool.peak_bytes());
    }
    bencher
        .counter(ItemsCount::new(ROWS * batches))
        .with_inputs(setup)
        .bench_local_refs(ingest);
}
