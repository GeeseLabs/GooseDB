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

use std::cmp::Ordering;
use std::sync::Arc;

use goose_exec::test_utils::operators::ordering::*;
use goose_exec::test_utils::operators::sort::LocalTopNState;
use goose_exec::test_utils::operators::sort::compare_scalars_with_sort;
use goose_exec::test_utils::operators::sort::merge_topn_states;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::col;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn canonical_sql_float_order_agrees_across_sort_window_and_topn() {
    let neg_nan = f64::from_bits(0xfff8_0000_0000_0001);
    let pos_nan = f64::from_bits(0x7ff8_0000_0000_0002);
    let vals = [
        f64::NEG_INFINITY,
        -1.0,
        -0.0,
        0.0,
        1.0,
        f64::INFINITY,
        neg_nan,
        pos_nan,
    ];
    assert_eq!(sql_cmp_f64(-0.0, 0.0), Ordering::Equal);
    assert_eq!(sql_cmp_f64(neg_nan, pos_nan), Ordering::Equal);
    assert_eq!(sql_cmp_f64(pos_nan, f64::INFINITY), Ordering::Greater);
    assert_eq!(sql_cmp_f64(neg_nan, f64::INFINITY), Ordering::Greater);
    assert_eq!(sql_cmp_f32(-f32::NAN, f32::NAN), Ordering::Equal);
    assert_eq!(sql_cmp_f32(-f32::NAN, f32::INFINITY), Ordering::Greater);

    let key = FlatVector::Float64 {
        values: AlignedBuffer::from_slice(&vals),
        nulls: None,
    };
    let spec = SortExpr::new(col("x"), true, false);
    let cmp = comparator(std::slice::from_ref(&key), std::slice::from_ref(&spec));
    for i in 0..vals.len() {
        for j in 0..vals.len() {
            let ord_sort = cmp(i, j);
            let ord_scalar = compare_scalars_with_sort(
                &ScalarValue::Float64(vals[i]),
                &ScalarValue::Float64(vals[j]),
                &spec,
            );
            assert_eq!(ord_sort, ord_scalar);
        }
    }

    // Top-N peek-before-alloc returns the 3 smallest values (-inf, -1.0, 0.0)
    // deterministically.
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, false)]));
    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![Vector::Flat(FlatVector::Float64 {
            values: AlignedBuffer::from_slice(&[
                pos_nan,
                5.0,
                neg_nan,
                -1.0,
                f64::INFINITY,
                f64::NEG_INFINITY,
                0.0,
                2.0,
            ]),
            nulls: None,
        })],
        8,
    )
    .unwrap();
    let sort_exprs = Arc::new(vec![spec]);
    let mut topn = LocalTopNState::new(3, sort_exprs.clone());
    topn.ingest(&batch).unwrap();
    let out = merge_topn_states(
        vec![topn],
        goose_exec::test_utils::operators::sort::FinishSortParams {
            schema,
            sort_exprs: &sort_exprs,
            batch_size: 64,
            drivers: 1,
            fetch: Some(3),
            skip: 0,
            memory_pool: None,
            spill_runtime: None,
            cancelled: None,
            parent_cancelled: None,
            metrics: &goose_exec::metrics::OperatorMetrics::new_arc(),
        },
    )
    .unwrap()
    .into_batches()
    .unwrap();
    let got: Vec<ScalarValue> = (0..out[0].num_rows)
        .map(|r| out[0].column(0).get_scalar(r))
        .collect();
    assert_eq!(
        got,
        vec![
            ScalarValue::Float64(f64::NEG_INFINITY),
            ScalarValue::Float64(-1.0),
            ScalarValue::Float64(0.0),
        ]
    );
}
