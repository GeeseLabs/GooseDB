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

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_parquet::decoder::CachedFilterCol;
use goose_parquet::decoder::test_utils::decimal::*;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;

#[test]
fn filtered_decimal_dictionary_widens_only_relevant_coefficients() {
    let rows = (0..16).collect::<Vec<u32>>();
    let raw = |coefficients: [i32; 2], ids: Vec<u32>| CachedFilterCol::RawFixedDict {
        active_rows: rows.clone(),
        raw_buf: Bytes::from(
            coefficients
                .into_iter()
                .flat_map(i32::to_le_bytes)
                .collect::<Vec<_>>(),
        ),
        dict_ids: ids,
    };
    let narrow = |cache| widen_cached(cache, &rows, &DataType::Int32, 2, 1);
    let ids = rows.iter().map(|n| n % 2).collect();
    let accepted = narrow(raw([-98, 45], ids)).unwrap();
    assert!(matches!(&accepted, CachedFilterCol::Dict { dict_vec, .. } if dict_vec.len() == 2));
    let values = accepted
        .narrow_to(&[2, 7], &DataType::Decimal(2, 1))
        .unwrap();
    assert_eq!(values.get_scalar(0), ScalarValue::Decimal128(-98, 2, 1));
    assert_eq!(values.get_scalar(1), ScalarValue::Decimal128(45, 2, 1));
    assert!(narrow(raw([99, 100], vec![0; rows.len()])).is_ok());
    assert!(narrow(raw([99, 100], vec![1; rows.len()])).is_err());
}

#[test]
fn dense_integer_checks_both_precision_bounds_without_overflowing_physical_types() {
    let valid = [-99i32, 0, 99];
    let bytes = valid
        .into_iter()
        .flat_map(i32::to_le_bytes)
        .collect::<Vec<_>>();
    let result = dense_integer(&bytes, i32::from_le_bytes, 2, 1).unwrap();
    for (i, raw) in valid.into_iter().enumerate() {
        assert_eq!(
            result.get_scalar(i),
            ScalarValue::Decimal128(i128::from(raw), 2, 1)
        );
    }
    for raw in [-100i32, 100, i32::MIN, i32::MAX] {
        assert!(dense_integer(&raw.to_le_bytes(), i32::from_le_bytes, 2, 1).is_err());
    }
    for raw in [i64::MIN, i64::MAX] {
        let wide = dense_integer(&raw.to_le_bytes(), i64::from_le_bytes, 19, 0).unwrap();
        assert_eq!(
            wide.get_scalar(0),
            ScalarValue::Decimal128(i128::from(raw), 19, 0)
        );
        assert!(dense_integer(&raw.to_le_bytes(), i64::from_le_bytes, 18, 0).is_err());
    }
}

#[test]
fn wide_physical_limits_and_sparse_nullable_coefficients() {
    let data = [i64::MIN, 0, i64::MAX];
    let wide = project_coefficients(data.len(), |i| data[i], None, 19, 0).unwrap();
    assert_eq!(
        wide.get_scalar(0),
        ScalarValue::Decimal128(i64::MIN.into(), 19, 0)
    );
    assert!(project_coefficients(data.len(), |i| data[i], None, 18, 0).is_err());
    assert!(project_coefficients(2, |i| [-100i32, 99][i], None, 2, 0).is_err());
    let mut validity = MutableBitmap::with_capacity(400);
    for i in 0..400 {
        validity.push(i % 5 != 0);
    }
    let bitmap = validity.freeze().slice(5, 390);
    let coeffs = |i: usize| if i.is_multiple_of(5) { i64::MIN } else { -99 };
    let widened = project_coefficients(390, coeffs, Some(bitmap.clone()), 2, 0).unwrap();
    for i in 0..390 {
        assert_eq!(
            widened.get_scalar(i),
            if i % 5 == 0 {
                ScalarValue::Null(DataType::Decimal(2, 0))
            } else {
                ScalarValue::Decimal128(-99, 2, 0)
            }
        );
    }

    let rows = [0, 1, 63, 64, 127, 255, 383];
    let v = decode(Some(&bitmap), 0..384, Some((&rows, 0, 0)), 10, 0, |i| {
        Ok(i as i128)
    })
    .unwrap();
    for (out, &row) in rows.iter().enumerate() {
        let row = row as usize;
        let expected = if row.is_multiple_of(5) {
            ScalarValue::Null(DataType::Decimal(10, 0))
        } else {
            ScalarValue::Decimal128((0..row).filter(|r| r % 5 != 0).count() as i128, 10, 0)
        };
        assert_eq!(v.get_scalar(out), expected);
    }
}

#[test]
fn word_wise_nullable_and_selected_integer_decimal_match_reference() {
    let page_rows = 211usize;
    type Pattern = (&'static str, fn(usize) -> bool);
    let patterns: [Pattern; 4] = [
        ("all_null", |_| false),
        ("all_valid", |_| true),
        ("mixed_words", |i| match i / 64 {
            0 => true,
            1 => false,
            2 => i % 3 != 0,
            _ => i % 2 == 0,
        }),
        ("sparse_nulls", |i| i % 29 != 7 && i % 64 != 63),
    ];

    for (name, pred_valid) in patterns {
        let mut mb = MutableBitmap::with_capacity(page_rows);
        let mut non_null = 0usize;
        for i in 0..page_rows {
            let v = pred_valid(i);
            mb.push(v);
            non_null += usize::from(v);
        }
        let bm = mb.freeze();
        let raw_vals: Vec<[u8; 8]> = (0..non_null)
            .map(|i| (((i as i64) * 37) - 5000).to_le_bytes())
            .collect();

        for range in [0..page_rows, 13..199, 64..128, 67..71] {
            let dense_fast = gather_nullable_integer(
                &bm,
                &raw_vals,
                range.clone(),
                None,
                i64::from_le_bytes,
                15,
                2,
            )
            .unwrap();
            let dense_ref = decode(Some(&bm), range.clone(), None, 15, 2, |i| {
                Ok(i128::from(i64::from_le_bytes(raw_vals[i])))
            })
            .unwrap();
            assert_eq!(dense_fast.len(), dense_ref.len(), "dense len {name}");
            for i in 0..dense_ref.len() {
                assert_eq!(
                    dense_fast.get_scalar(i),
                    dense_ref.get_scalar(i),
                    "dense mismatch {name} at {i}"
                );
            }

            let rows: Vec<u32> = range
                .clone()
                .filter(|r| r % 5 != 2)
                .map(|r| (r + 10) as u32)
                .collect();
            let sel_fast = gather_nullable_integer(
                &bm,
                &raw_vals,
                range.clone(),
                Some((&rows, 100, 110)),
                i64::from_le_bytes,
                15,
                2,
            )
            .unwrap();
            let sel_ref = decode(
                Some(&bm),
                range.clone(),
                Some((&rows, 100, 110)),
                15,
                2,
                |i| Ok(i128::from(i64::from_le_bytes(raw_vals[i]))),
            )
            .unwrap();
            assert_eq!(sel_fast.len(), sel_ref.len(), "sel len {name}");
            for i in 0..sel_ref.len() {
                assert_eq!(
                    sel_fast.get_scalar(i),
                    sel_ref.get_scalar(i),
                    "sel mismatch {name} at {i}"
                );
            }
        }
    }

    // Contiguous + non-contiguous 8-row chunks in gather_selected_integer
    let raw_all: Vec<[u8; 8]> = (0..130usize)
        .map(|i| (((i as i64) * 19) - 200).to_le_bytes())
        .collect();
    let holes = [0usize, 19, 63, 129];
    let rows: Vec<u32> = (0..130usize)
        .filter(|i| !holes.contains(i))
        .map(|i| (i + 5) as u32)
        .collect();
    let fast =
        gather_selected_integer(&raw_all, &rows, 100, 105, i64::from_le_bytes, 15, 2).unwrap();
    assert_eq!(fast.len(), rows.len());
    for (idx, &r) in rows.iter().enumerate() {
        let src_i = (r - 5) as usize;
        let expected = i128::from(i64::from_le_bytes(raw_all[src_i]));
        assert_eq!(
            fast.get_scalar(idx),
            ScalarValue::Decimal128(expected, 15, 2)
        );
    }

    // Overflow detection on selected & nullable paths
    let bad = [100i32.to_le_bytes(), 5i32.to_le_bytes()];
    assert!(gather_selected_integer(&bad, &[0, 1], 0, 0, i32::from_le_bytes, 2, 0).is_err());
    let bm2 = Bitmap::from_bools(&[true, false]);
    assert!(
        gather_nullable_integer(&bm2, &bad[..1], 0..2, None, i32::from_le_bytes, 2, 0).is_err()
    );
    assert!(
        gather_nullable_integer(
            &bm2,
            &bad[..1],
            0..2,
            Some((&[0, 1], 0, 0)),
            i32::from_le_bytes,
            2,
            0
        )
        .is_err()
    );
}
