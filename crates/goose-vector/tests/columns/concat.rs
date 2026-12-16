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

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::*;

#[test]
fn dictionary_validity_combines_rows_and_referenced_values() {
    let dict = |values: Vector, indices: &[u32], nulls| {
        Vector::from_dictionary(AlignedBuffer::from_slice(indices), values, nulls).unwrap()
    };
    let rows = Bitmap::from_bools(&[true, false, true]);
    let plain = Vector::from_scalars(&DataType::Int32, &[1.into(), 2.into()]).unwrap();
    assert_eq!(dict(plain.clone(), &[1, 0], None).null_bitmap(), None);
    assert_eq!(
        dict(plain, &[1, u32::MAX, 0], Some(rows.clone())).null_bitmap(),
        Some(rows.clone())
    );
    let values = Vector::from_scalars(
        &DataType::Int32,
        &[1.into(), ScalarValue::Null(DataType::Int32)],
    )
    .unwrap();
    assert_eq!(dict(values.clone(), &[0, 0], None).null_bitmap(), None);
    assert_eq!(
        dict(values.clone(), &[0, 1, 0], None).null_bitmap(),
        Some(rows.clone())
    );
    let mixed = dict(values, &[0, u32::MAX, 1], Some(rows));
    assert_eq!(
        mixed.null_bitmap(),
        Some(Bitmap::from_bools(&[true, false, false]))
    );
    assert_eq!(
        dict(mixed, &[2, 0, 1], None).null_bitmap(),
        Some(Bitmap::from_bools(&[false, true, false]))
    );
    let nulls = Vector::new_null(DataType::Int32, 1);
    assert_eq!(
        dict(nulls, &[0, 0], None).null_bitmap(),
        Some(Bitmap::new_all_unset(2))
    );
    // Constant-null backing of huge logical length must not allocate a backing bitmap.
    let huge_nulls = Vector::new_null(DataType::Null, 1 << 28);
    assert_eq!(
        dict(huge_nulls, &[0], None).null_bitmap(),
        Some(Bitmap::new_all_unset(1))
    );
    // Sparse reference into a larger nullable flat backing checks only referenced rows.
    let larger = Vector::from_scalars(
        &DataType::Int32,
        &[
            1.into(),
            ScalarValue::Null(DataType::Int32),
            3.into(),
            4.into(),
        ],
    )
    .unwrap();
    assert_eq!(dict(larger.clone(), &[0, 2], None).null_bitmap(), None);
    assert_eq!(
        dict(larger, &[0, 1], None).null_bitmap(),
        Some(Bitmap::from_bools(&[true, false]))
    );
}

#[test]
fn flattening_a_constant_utf8_column_shares_one_payload() {
    let text = "payload over the inline limit";
    let vector = Vector::new_constant(ScalarValue::Utf8(text.into()), 512);
    let FlatVector::Utf8 { views, buffers, .. } = vector.try_to_flat().unwrap() else {
        panic!("expected a UTF-8 vector");
    };
    assert_eq!(buffers.len(), 1);
    assert_eq!(buffers[0].as_slice(), text.as_bytes());
    assert_eq!(views[511].as_bytes(&buffers), text.as_bytes());
}

#[test]
fn checked_utf8_and_arena_offsets_reject_overflow() {
    assert!(StringView::try_new_out_of_line(b"thirteen bytes", 0, u32::MAX).is_err());
    let invalid = StringView::new_inline(&[0xff]);
    assert!(invalid.try_as_str(&[]).is_err());
    #[cfg(target_pointer_width = "64")]
    assert!(goose_vector::vector::checked_arena_offset(u32::MAX as usize + 1).is_err());
}

#[test]
fn concat_sliced_views_and_validity_across_unaligned_boundaries() {
    let values = (0..143)
        .map(|i| {
            if i % 5 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("long non-inline string {i}"))
            }
        })
        .collect::<Vec<_>>();
    let a = Vector::from_scalars(&DataType::Utf8, &values).unwrap();
    let b = Vector::from_scalars(&DataType::Utf8, &values).unwrap();
    let parts = [b.slice(63, 67), a.slice(2, 70), b.slice(128, 15)];
    let out = Vector::concat(&DataType::Utf8, &parts.iter().collect::<Vec<_>>()).unwrap();
    let expected = values[63..130]
        .iter()
        .chain(&values[2..72])
        .chain(&values[128..143]);
    for (i, v) in expected.enumerate() {
        assert_eq!(out.get_scalar(i), *v);
    }
}

#[test]
fn concat_rejects_boolean_type_mismatch() {
    let b = Vector::from_scalars(&DataType::Boolean, &[ScalarValue::Boolean(true)]).unwrap();
    let i = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap();
    let err = Vector::concat(&DataType::Boolean, &[&b, &i]).unwrap_err();
    assert!(err.message.contains("Type mismatch"));
}

#[test]
fn concat_utf8_dictionary_preserves_nulls_and_dedups_shared_buffers() {
    let labels = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("inline".into()),
                ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("out_of_line_shared_dictionary_payload_beta".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let d1 = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[1u32, 999, 2, 0]),
        values: Arc::clone(&labels),
        nulls: Some(Bitmap::from_bools(&[true, false, true, true])),
    });
    let d2 = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[3u32, 1]),
        values: Arc::clone(&labels),
        nulls: None,
    });
    let flat = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("separate_flat_out_of_line_payload_gamma".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let c_null = Vector::new_constant(ScalarValue::Null(DataType::Utf8), 2);

    // Compact dictionary below 64 KiB skips repacking.
    assert!(d1.repack_sparse_slabs_opt().is_none());

    let out = Vector::concat(&DataType::Utf8, &[&d1, &flat, &d2, &c_null]).unwrap();
    let expected = [
        ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Utf8("inline".into()),
        ScalarValue::Utf8("separate_flat_out_of_line_payload_gamma".into()),
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Utf8("out_of_line_shared_dictionary_payload_beta".into()),
        ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Null(DataType::Utf8),
    ];
    assert_eq!(out.len(), expected.len());
    for (i, exp) in expected.iter().enumerate() {
        assert_eq!(out.get_scalar(i), *exp, "mismatch at row {i}");
    }
    // `d1` and `d2` must share a single backing buffer entry (plus 1 for `flat` = 2 total).
    let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = &out else {
        panic!("expected flat Utf8 concat result");
    };
    assert_eq!(buffers.len(), 2);

    // An OOB index on a valid (non-null) row must fail with DataCorruption.
    let bad = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[999u32]),
        values: Arc::clone(&labels),
        nulls: None,
    });
    assert!(Vector::concat(&DataType::Utf8, &[&bad]).is_err());
}

#[test]
fn concat_preserves_shared_dictionary_without_flattening() {
    let labels = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("inline".into()),
                ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("out_of_line_shared_dictionary_payload_beta".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let d1 = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[1u32, 999, 2]),
        values: Arc::clone(&labels),
        nulls: Some(Bitmap::from_bools(&[true, false, true])),
    });
    let d2 = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[3u32, 0]),
        values: Arc::clone(&labels),
        nulls: None,
    });
    let empty = Vector::new_null(DataType::Utf8, 0);

    let out = Vector::concat(&DataType::Utf8, &[&d1, &empty, &d2]).unwrap();
    let Vector::Dictionary(dict) = &out else {
        panic!("expected shared dictionary concat to preserve Dictionary encoding");
    };
    assert!(Arc::ptr_eq(&dict.values, &labels));
    let expected = [
        ScalarValue::Utf8("out_of_line_shared_dictionary_payload_alpha".into()),
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Utf8("out_of_line_shared_dictionary_payload_beta".into()),
        ScalarValue::Utf8("inline".into()),
    ];
    assert_eq!(out.len(), expected.len());
    for (i, exp) in expected.iter().enumerate() {
        assert_eq!(out.get_scalar(i), *exp, "mismatch at row {i}");
    }

    // Different `Arc` dictionary values must fall back to flat concat.
    let other_labels = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[ScalarValue::Utf8(
                "different_arc_dictionary_payload_gamma".into(),
            )],
        )
        .unwrap()
        .to_flat(),
    );
    let d_other = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32]),
        values: other_labels,
        nulls: None,
    });
    let flat = Vector::concat(&DataType::Utf8, &[&d2, &d_other]).unwrap();
    assert!(matches!(flat, Vector::Flat(FlatVector::Utf8 { .. })));
    assert_eq!(flat.len(), 3);
    assert_eq!(
        flat.get_scalar(2),
        ScalarValue::Utf8("different_arc_dictionary_payload_gamma".into())
    );

    // Non-null OOB index in shared-dict fast path must still return DataCorruption.
    let bad = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[999u32]),
        values: Arc::clone(&labels),
        nulls: None,
    });
    assert!(Vector::concat(&DataType::Utf8, &[&d2, &bad]).is_err());
}

#[test]
fn concat_preserves_identical_constants_and_flattens_distinct_or_signed_zero() {
    let dt = DataType::Decimal(38, 0);
    let c1 = Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), 3);
    let c2 = Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), 5);
    let empty = Vector::new_null(dt.clone(), 0);
    let out = Vector::concat(&dt, &[&c1, &empty, &c2]).unwrap();
    assert!(matches!(
        &out,
        Vector::Constant(c) if *c.value() == ScalarValue::Decimal128(0, 38, 0) && c.len == 8
    ));

    // Distinct scalar values must flatten.
    let c3 = Vector::new_constant(ScalarValue::Decimal128(1, 38, 0), 2);
    let flat = Vector::concat(&dt, &[&c1, &c3]).unwrap();
    assert!(matches!(flat, Vector::Flat(FlatVector::Decimal128 { .. })));
    assert_eq!(flat.len(), 5);
    assert_eq!(flat.get_scalar(0), ScalarValue::Decimal128(0, 38, 0));
    assert_eq!(flat.get_scalar(4), ScalarValue::Decimal128(1, 38, 0));

    // Signed zeros (-0.0 vs +0.0) must not collapse into one constant.
    let neg_z = Vector::new_constant(ScalarValue::Float64(-0.0), 2);
    let pos_z = Vector::new_constant(ScalarValue::Float64(0.0), 2);
    let f_out = Vector::concat(&DataType::Float64, &[&neg_z, &pos_z]).unwrap();
    let Vector::Flat(FlatVector::Float64 { values, .. }) = f_out else {
        panic!("expected signed-zero constant concat to flatten");
    };
    assert_eq!(values[0].to_bits(), (-0.0f64).to_bits());
    assert_eq!(values[2].to_bits(), (0.0f64).to_bits());
}
