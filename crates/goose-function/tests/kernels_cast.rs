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

use goose_function::kernels::cast_vector;
use goose_function::kernels::cast_vector_with_active;
use goose_function::kernels::try_cast_vector;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::Vector;

#[test]
fn flat_cast_matrix_agrees_with_scalar_conversions() {
    let samples = [
        ScalarValue::Int8(-100),
        ScalarValue::Int16(32_767),
        ScalarValue::Int32(-1),
        ScalarValue::Int64(i64::MAX),
        ScalarValue::UInt8(255),
        ScalarValue::UInt16(65_535),
        ScalarValue::UInt32(u32::MAX),
        ScalarValue::UInt64(u64::MAX),
        ScalarValue::Boolean(true),
        ScalarValue::Float32(-0.0),
        ScalarValue::Float64(f64::NAN),
        ScalarValue::Float64(18_446_744_073_709_551_616.0),
        ScalarValue::Decimal128(-1235, 7, 3),
        ScalarValue::Utf8("2026-11-27T00:00:00.000005Z".to_owned()),
        ScalarValue::Utf8(" 255 ".to_owned()),
        ScalarValue::Utf8(" -0.5 ".to_owned()),
        ScalarValue::Binary("Zürich".as_bytes().to_vec()),
        ScalarValue::Binary(vec![0xff]),
        ScalarValue::Date32(-1),
        ScalarValue::TimestampMicros(i64::MIN),
        ScalarValue::Variant(goose_ir::variant::parse_json("null").unwrap()),
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"x":["é",1]}"#).unwrap()),
        ScalarValue::Variant(goose_ir::variant::parse_json(r#""42""#).unwrap()),
    ];
    let destinations = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float32,
        DataType::Float64,
        DataType::Boolean,
        DataType::Decimal(22, 3),
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Utf8,
        DataType::Binary,
        DataType::Variant,
    ];
    for source in samples {
        let input = Vector::from_scalars(
            &source.data_type(),
            &[source.clone(), ScalarValue::Null(source.data_type())],
        )
        .unwrap();
        for target in &destinations {
            let expected = source.cast_to(target);
            let actual = cast_vector(&input, target);
            match (&expected, actual) {
                (Ok(expected), Ok(actual)) => {
                    assert_eq!(&actual.get_scalar(0), expected, "{source:?} -> {target}")
                }
                (Err(expected), Err(actual)) => {
                    assert_eq!(actual.code, expected.code(), "{source:?} -> {target}")
                }
                (expected, actual) => {
                    panic!("{source:?} -> {target}: {expected:?} != {actual:?}")
                }
            }
            let actual = try_cast_vector(&input, target).unwrap();
            assert_eq!(
                actual.get_scalar(0),
                expected.unwrap_or_else(|_| ScalarValue::Null(target.clone()))
            );
            assert!(actual.is_null(1));
        }
    }
}

#[test]
fn integer_decimal_widening_preserves_extremes_and_masked_nulls() {
    let dt = DataType::UInt64;
    let src = Vector::from_scalars(
        &dt,
        &[
            ScalarValue::UInt64(u64::MAX),
            ScalarValue::Null(dt.clone()),
            ScalarValue::UInt64(1),
        ],
    )
    .unwrap();
    let mask = Bitmap::from_bools(&[true, true, false]);
    let target = DataType::Decimal(38, 18);
    let out = cast_vector_with_active(&src, Some(&mask), &target, false).unwrap();
    assert_eq!(
        out.get_scalar(0),
        ScalarValue::UInt64(u64::MAX).cast_to(&target).unwrap()
    );
    assert!(out.is_null(1) && out.is_null(2));

    let signed = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(i64::MIN)]).unwrap();
    let target = DataType::Decimal(38, 19);
    assert_eq!(
        cast_vector(&signed, &target).unwrap().get_scalar(0),
        ScalarValue::Int64(i64::MIN).cast_to(&target).unwrap()
    );
    let narrow = DataType::Decimal(38, 20);
    assert!(cast_vector(&signed, &narrow).is_err());
    assert!(try_cast_vector(&signed, &narrow).unwrap().is_null(0));
}

#[test]
fn dictionary_cast_ignores_unused_codes_and_preserves_row_errors() {
    let values = ["invalid", "42", "999999", "-8"].map(|s| ScalarValue::Utf8(s.into()));
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(
            Vector::from_scalars(&DataType::Utf8, &values)
                .unwrap()
                .to_flat(),
        ),
        indices: AlignedBuffer::from_slice(&[2, 1, 3, 0, 1, 3]),
        nulls: Some(Bitmap::from_bools(&[true, true, true, false, true, true])),
    });
    let mask = Bitmap::from_bools(&[false, true, true, true, true, true]);
    let result = cast_vector_with_active(&dict, Some(&mask), &DataType::Int8, false).unwrap();
    assert!(matches!(result, Vector::Dictionary(_)));
    assert!(result.is_null(0) && result.is_null(3));
    assert_eq!(result.get_scalar(1), ScalarValue::Int8(42));
    assert_eq!(result.get_scalar(5), ScalarValue::Int8(-8));
    let flat = Vector::Flat(dict.to_flat());
    assert_eq!(
        cast_vector(&dict, &DataType::Int8).unwrap_err().code,
        cast_vector(&flat, &DataType::Int8).unwrap_err().code
    );
}

#[test]
fn masked_float_and_text_casts_skip_inactive_failures() {
    let mask = Bitmap::from_bools(&[false, false, true, false]);
    let target = DataType::Int64;
    let float = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(1e30),
            ScalarValue::Float64(-1.75),
            ScalarValue::Float64(f64::INFINITY),
        ],
    )
    .unwrap();
    let dict = Vector::Dictionary(DictionaryVector {
        values: Arc::new(float.to_flat()),
        indices: AlignedBuffer::from_slice(&[1u32, 0, 2, 3]),
        nulls: None,
    });
    for vec in [float, dict] {
        let result = cast_vector_with_active(&vec, Some(&mask), &target, false).unwrap();
        assert_eq!(result.get_scalar(2), ScalarValue::Int64(-2));
        assert!([0, 1, 3].iter().all(|&i| result.is_null(i)));
    }
    let text = Vector::new_constant(ScalarValue::Utf8("not numeric".to_owned()), 4);
    assert!(
        cast_vector_with_active(&text, Some(&Bitmap::new_all_unset(4)), &target, false)
            .unwrap()
            .is_null(2)
    );
    assert!(
        cast_vector_with_active(&text, Some(&mask), &target, true)
            .unwrap()
            .is_null(2)
    );
}

#[test]
fn masking_composes_validity_without_decoding_dictionary_payloads() {
    let ty = DataType::Decimal(14, 3);
    let value = ScalarValue::Decimal128(174, 14, 3);
    let null = ScalarValue::Null(ty.clone());
    let flat = Vector::from_scalars(&ty, &[value.clone(), null.clone()]).unwrap();
    let dict = |values, indices: &[u32], valid: &[bool]| {
        Vector::from_dictionary(
            AlignedBuffer::from_slice(indices),
            values,
            Some(Bitmap::from_bools(valid)),
        )
        .unwrap()
    };
    let inner = dict(flat, &[0, 0, 1], &[true, false, true]);
    let input = dict(inner, &[0, 1, 2, 0, 0], &[true, true, true, false, true]);
    let mask = Bitmap::from_bools(&[true, true, true, true, false]);
    let result = cast_vector_with_active(&input, Some(&mask), &ty, false).unwrap();
    let (Vector::Dictionary(before), Vector::Dictionary(after)) = (&input, &result) else {
        panic!("an identity cast should retain the dictionary encoding");
    };
    assert!(Arc::ptr_eq(&before.values, &after.values));
    assert_eq!(before.indices.as_ptr(), after.indices.as_ptr());
    for v in [result.clone(), Vector::Flat(result.to_flat())] {
        assert_eq!(v.data_type(), ty);
        assert_eq!(v.get_scalar(0), value);
        assert!((1..5).all(|row| v.get_scalar(row) == null));
    }

    let broadcast = Vector::new_constant(value.clone(), 5);
    for v in [broadcast.clone(), Vector::Flat(broadcast.to_flat())] {
        let masked = v.clone().with_active_rows(Some(&mask)).unwrap();
        assert_eq!(masked.get_scalar(0), value);
        assert_eq!(masked.get_scalar(4), null);
        assert_eq!(
            v.clone()
                .with_active_rows(Some(&Bitmap::new_all_unset(5)))
                .unwrap()
                .get_scalar(0),
            null
        );
        assert_eq!(
            v.clone()
                .with_active_rows(Some(&Bitmap::new_all_set(5)))
                .unwrap()
                .get_scalar(4),
            value
        );
        assert!(v.with_active_rows(Some(&Bitmap::new_all_set(4))).is_err());
    }
}
