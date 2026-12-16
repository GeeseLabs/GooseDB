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

use goose_exec::test_utils::operators::hash_join::build::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

#[test]
fn concat_budget_distinguishes_owned_broadcasts_and_shared_codes() {
    let values = Vector::new_constant(
        ScalarValue::Variant(goose_ir::VariantValue::string(&"v".repeat(1 << 20)).unwrap()),
        1,
    );
    // Identical constants share their Arc<ScalarValue> payload with 0 concat bytes,
    // while distinct constants materialize into a flat buffer (>= 1 MiB).
    for (a, b) in [
        (
            values.clone(),
            Vector::new_constant(
                ScalarValue::Variant(goose_ir::VariantValue::string(&"w".repeat(1 << 20)).unwrap()),
                1,
            ),
        ),
        (
            Vector::new_constant(ScalarValue::Utf8("s".repeat(1 << 20)), 1),
            Vector::new_constant(ScalarValue::Utf8("t".repeat(1 << 20)), 1),
        ),
        (
            Vector::new_constant(ScalarValue::Binary(vec![0; 1 << 20]), 1),
            Vector::new_constant(ScalarValue::Binary(vec![1; 1 << 20]), 1),
        ),
    ] {
        assert_eq!(
            estimate_column_concat_bytes(&a.data_type(), &[a.clone(), a.clone()], 2),
            0
        );
        let bytes = estimate_column_concat_bytes(&a.data_type(), &[a, b], 2);
        assert!(bytes >= 1 << 20);
    }
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(values.to_flat()),
        indices: AlignedBuffer::new_filled(0, 4096),
        nulls: None,
    });
    let bytes = estimate_column_concat_bytes(&DataType::Variant, &[dict.clone(), dict], 8192);
    assert!((32768..=33792).contains(&bytes));
}

fn assert_vectors_bit_identical(actual: &Vector, expected: &Vector) {
    assert_eq!(actual.len(), expected.len());
    assert_eq!(actual.data_type(), expected.data_type());
    let (Vector::Flat(a_flat), Vector::Flat(e_flat)) = (actual, expected) else {
        panic!("expected flat vectors");
    };
    match (a_flat.nulls(), e_flat.nulls()) {
        (None, None) => {}
        (Some(a_bm), Some(e_bm)) => {
            assert_eq!(a_bm.len(), e_bm.len());
            for i in 0..a_bm.len() {
                assert_eq!(
                    a_bm.is_set(i),
                    e_bm.is_set(i),
                    "null bit mismatch at row {i}"
                );
            }
        }
        (a, e) => panic!("null bitmap presence mismatch: actual={a:?}, expected={e:?}"),
    }
    for i in 0..actual.len() {
        assert_eq!(
            actual.get_scalar(i),
            expected.get_scalar(i),
            "scalar value mismatch at row {i}"
        );
    }
}

fn make_utf8_batch(rows: &[Option<&str>]) -> Vector {
    let mut builder = StringViewBuilder::with_capacity(rows.len());
    for row in rows {
        match row {
            Some(s) => builder.append_str(s),
            None => builder.append_null(),
        }
    }
    Vector::Flat(builder.finish())
}

#[test]
fn parallel_utf8_build_copy_matches_serial_bit_for_bit_on_mixed_ool_dict_and_nulls() {
    // Shared out-of-line dictionary values (including an inner NULL at code 2).
    let dict_vals = Arc::new(
        make_utf8_batch(&[
            Some("short"),
            Some("dictionary_out_of_line_payload_alpha_0001"),
            None,
            Some("dictionary_out_of_line_payload_beta_0002"),
            Some("x"),
        ])
        .to_flat(),
    );

    // Build >40 batches totaling >120k rows with unaligned lengths so parallel bitmap stitching
    // crosses arbitrary non-word bit offsets and exercises all workers.
    let mut col_batches: Vec<Vector> = Vec::new();
    let unaligned_lens = [
        13usize, 67, 1, 257, 4093, 64, 129, 0, 311, 513, 4096, 1021, 77, 17, 4099, 2053,
    ];
    for cycle in 0..8usize {
        for (k, &len) in unaligned_lens.iter().enumerate() {
            let kind = (cycle * 7 + k) % 6;
            let vec = match kind {
                // 0: Nullable Flat Utf8 mixing inline + out-of-line + NULLs.
                0 => {
                    let mut builder = StringViewBuilder::with_capacity(len);
                    for r in 0..len {
                        if (r + k) % 7 == 0 {
                            builder.append_null();
                        } else if r % 3 == 0 {
                            builder
                                .append_str(&format!("flat_ool_cycle{cycle}_batch{k}_row{r:06}"));
                        } else {
                            builder.append_str(&format!("in_{}", r % 99));
                        }
                    }
                    Vector::Flat(builder.finish())
                }
                // 1: Non-null Flat Utf8 with out-of-line strings.
                1 => {
                    let mut builder = StringViewBuilder::with_capacity(len);
                    for r in 0..len {
                        builder.append_str(&format!("nonnull_ool_c{cycle}_b{k}_r{r:06}"));
                    }
                    Vector::Flat(builder.finish())
                }
                // 2: Nullable Dictionary(Flat(Utf8)) with BOTH outer dict_nulls (and garbage
                //    index on null lanes!) and inner val_nulls (code 2).
                2 => {
                    let mut idx = MutableBuffer::<u32>::with_capacity(len);
                    let mut nmb = MutableBitmap::with_capacity(len);
                    for r in 0..len {
                        if (r + cycle) % 5 == 0 {
                            // Intentionally write an out-of-bounds code on an outer-NULL lane
                            // to verify NULL short-circuiting never reads `values[idx]`.
                            idx.push(999_999);
                            nmb.push(false);
                        } else {
                            idx.push(((r + k) % 5) as u32);
                            nmb.push(true);
                        }
                    }
                    Vector::Dictionary(DictionaryVector {
                        values: Arc::clone(&dict_vals),
                        indices: idx.freeze(),
                        nulls: Some(nmb.freeze()),
                    })
                }
                // 3: Non-null outer Dictionary referencing nullable values (inner NULL code 2).
                3 => {
                    let mut idx = MutableBuffer::<u32>::with_capacity(len);
                    for r in 0..len {
                        idx.push(((r + cycle) % 5) as u32);
                    }
                    Vector::Dictionary(DictionaryVector {
                        values: Arc::clone(&dict_vals),
                        indices: idx.freeze(),
                        nulls: None,
                    })
                }
                // 4: Constant out-of-line Utf8.
                4 => Vector::new_constant(
                    ScalarValue::Utf8(format!(
                        "constant_out_of_line_string_cycle_{cycle}_batch_{k}"
                    )),
                    len,
                ),
                // 5: Constant NULL Utf8.
                _ => Vector::new_null(DataType::Utf8, len),
            };
            col_batches.push(vec);
        }
    }

    let refs: Vec<&Vector> = col_batches.iter().collect();
    let total_rows: usize = refs.iter().map(|v| v.len()).sum();
    assert!(total_rows > 120_000);

    let parallel = concat_utf8_parallel(&refs, total_rows, 16)
        .expect("parallel utf8 concat")
        .expect("parallel path should engage");
    let serial = Vector::concat(&DataType::Utf8, &refs).expect("serial concat");
    assert_vectors_bit_identical(&parallel, &serial);

    // End-to-end `build_pruned_right_batch` comparison (drivers=16 vs drivers=1) with mixed
    // Int32 + nullable out-of-line/dict Utf8 + non-null inline/dict Utf8 columns.
    let schema = Arc::new(Schema::new(vec![
        Field::new("sk", DataType::Int32, false),
        Field::new("mixed_utf8", DataType::Utf8, true),
        Field::new("nonnull_utf8", DataType::Utf8, false),
    ]));
    let nonnull_dict_vals = Arc::new(
        make_utf8_batch(&[
            Some("US"),
            Some("CANADA_LONG_COUNTRY_NAME"),
            Some("GERMANY_LONG_COUNTRY_NAME"),
        ])
        .to_flat(),
    );
    let mut row_batches = Vec::new();
    let mut next_sk = 0i32;
    for (i, utf8_col) in col_batches.into_iter().enumerate() {
        let n = utf8_col.len();
        if n == 0 {
            continue;
        }
        let sks: Vec<i32> = (next_sk..next_sk + n as i32).collect();
        next_sk += n as i32;
        let sk_vec = Vector::Flat(FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&sks),
            nulls: None,
        });
        let nn_vec = if i % 2 == 0 {
            let idxs: Vec<u32> = (0..n).map(|r| ((r + i) % 3) as u32).collect();
            Vector::Dictionary(DictionaryVector {
                values: Arc::clone(&nonnull_dict_vals),
                indices: AlignedBuffer::from_slice(&idxs),
                nulls: None,
            })
        } else {
            let mut b = StringViewBuilder::with_capacity(n);
            for r in 0..n {
                b.append_str(&format!("country_long_val_{}_{}", i % 5, r % 7));
            }
            Vector::Flat(b.finish())
        };
        row_batches.push(
            RowVector::new_with_rows(Arc::clone(&schema), vec![sk_vec, utf8_col, nn_vec], n)
                .expect("row batch"),
        );
    }

    let (par_batch, _, par_rows) =
        build_pruned_right_batch(&row_batches, &schema, None, 16).expect("parallel build");
    let (ser_batch, _, ser_rows) =
        build_pruned_right_batch(&row_batches, &schema, None, 1).expect("serial build");
    assert_eq!(par_rows, ser_rows);
    assert_eq!(par_batch.columns.len(), ser_batch.columns.len());
    for col_idx in 0..par_batch.columns.len() {
        assert_vectors_bit_identical(&par_batch.columns[col_idx], &ser_batch.columns[col_idx]);
    }
    // Verify non-null column keeps `nulls == None` on both paths.
    assert!(matches!(
        &par_batch.columns[2],
        Vector::Flat(FlatVector::Utf8 { nulls: None, .. })
    ));
}

#[test]
fn sparse_large_dict_slab_falls_back_to_repacking_concat() {
    let mut b = StringViewBuilder::with_capacity(4_000);
    for i in 0..4_000 {
        b.append_str(&format!("very_long_sparse_dictionary_entry_{i:06}_padding"));
    }
    let dict_vals = Arc::new(b.finish());
    let make_sparse = || {
        Vector::Dictionary(DictionaryVector {
            values: Arc::clone(&dict_vals),
            indices: AlignedBuffer::from_slice(&[0u32, 1, 2]),
            nulls: None,
        })
    };
    let batches: Vec<Vector> = (0..10_000).map(|_| make_sparse()).collect();
    let refs: Vec<&Vector> = batches.iter().collect();
    let total_rows: usize = refs.iter().map(|v| v.len()).sum();
    assert!(
        concat_utf8_parallel(&refs, total_rows, 16)
            .expect("ok")
            .is_none(),
        "sparse >64 KiB dictionary slab must fall back to repacking concat"
    );
}

#[test]
fn parallel_copy_slices_and_unmatched_flags_initialize_every_slot_across_thresholds() {
    assert!(parallel_copy_slices::<i64>(&[], 0, 8).is_empty());

    let chunks: Vec<Vec<i64>> = (0..16)
        .map(|c| {
            let len = 4_096 + c * 137;
            (0..len)
                .map(|i| (c as i64) * 100_000 + (i as i64))
                .collect()
        })
        .collect();
    let slices: Vec<&[i64]> = chunks.iter().map(Vec::as_slice).collect();
    let expected: Vec<i64> = chunks.iter().flatten().copied().collect();
    let total = expected.len();

    let serial = parallel_copy_slices(&slices, total, 1).freeze();
    assert_eq!(serial.as_slice(), expected.as_slice());

    let parallel = parallel_copy_slices(&slices, total, 8).freeze();
    assert_eq!(parallel.as_slice(), expected.as_slice());

    for len in [
        0usize,
        1,
        1024,
        goose_exec::test_utils::operators::hash_join::PARALLEL_INIT_MIN_ELEMS + 37,
    ] {
        let flags = goose_exec::test_utils::operators::hash_join::alloc_unmatched_flags(len, 8);
        assert_eq!(flags.len(), len);
        assert!(
            flags
                .iter()
                .all(|f| !f.load(std::sync::atomic::Ordering::Relaxed))
        );
    }
}
