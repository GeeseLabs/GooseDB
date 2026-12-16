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

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::*;

#[test]
fn gather_all_valid_rows_after_null_extends_validity_across_words() {
    let mut builder = ColumnBuilder::with_capacity(&DataType::Int32, 0);
    let src = FlatVector::Int32 {
        values: goose_vector::AlignedBuffer::from_slice(&[3, 7]),
        nulls: None,
    };
    builder.append_null();
    builder.append_rows(&src, (0..129).map(|i| i % 2)).unwrap();
    builder.append_null();
    let column = builder.finish();
    assert_eq!(column.len(), 131);
    assert!(column.is_null(0) && column.is_null(130));
    for row in 1..130 {
        assert_eq!(
            column.get_scalar(row),
            ScalarValue::Int32(if row % 2 == 0 { 7 } else { 3 })
        );
    }
}

#[test]
fn partial_batch_rollback_preserves_views_and_null_bits() {
    for data_type in [
        DataType::Int32,
        DataType::Boolean,
        DataType::Binary,
        DataType::Utf8,
        DataType::Variant,
    ] {
        let value = match &data_type {
            DataType::Int32 => ScalarValue::Int32(17),
            DataType::Boolean => ScalarValue::Boolean(true),
            DataType::Utf8 => ScalarValue::Utf8("x".repeat(2500)),
            DataType::Binary => ScalarValue::Binary(vec![17; 2500]),
            DataType::Variant => {
                ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"k":"v"}"#).unwrap())
            }
            _ => unreachable!(),
        };
        let null = ScalarValue::Null(data_type.clone());
        let mut col = ColumnBuilder::with_capacity(&data_type, 4);
        for _ in 0..65 {
            col.append_scalar(&value).unwrap();
        }
        col.append_null();
        col.append_scalar(&value).unwrap();
        col.truncate(3);
        col.append_null();
        col.append_scalar(&value).unwrap();
        let out = col.finish();
        for (row, expected) in [&value, &value, &value, &null, &value]
            .into_iter()
            .enumerate()
        {
            assert_eq!(&out.get_scalar(row), expected);
        }
    }
}
