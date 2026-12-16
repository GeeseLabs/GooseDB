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

use goose_exec::memory_pool::MemoryPool;
use goose_exec::test_utils::operators::unnest::*;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::variant::VariantRef;
use goose_ir::variant::parse_json;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn unnest_flushes_on_budget_and_ignores_inactive_rows() {
    let tags = Field::new("tags", DataType::Variant, false);
    let schema = Arc::new(Schema::new(vec![tags.clone()]));
    let array = format!("[{}]", vec!["42"; 30].join(","));
    let values = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Variant(parse_json(&array).unwrap()),
            ScalarValue::Variant(parse_json(r#""not an array""#).unwrap()),
        ],
    )
    .unwrap();
    let batch = RowVector::new_with_rows(schema, vec![values], 2)
        .unwrap()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            true, false,
        ])));
    let pool = MemoryPool::new(4096);
    let output = Field::new("tag", DataType::Variant, true);
    let op = UnnestOp::new(
        None,
        vec![col_ref(&tags)],
        vec![output],
        30,
        Some(pool.clone()),
    );
    let mut chunk_sizes = Vec::new();
    op.process(batch, |chunk| {
        assert!(pool.reserved_bytes() > 0);
        chunk_sizes.push(chunk.num_rows);
        let tags = chunk.column(1);
        assert!((0..chunk.num_rows).all(|row| matches!(
            tags.variant_at(row),
            Some(VariantRef::UInt(42) | VariantRef::Int(42))
        )));
        Ok(())
    })
    .unwrap();
    assert!(chunk_sizes.len() > 1, "{chunk_sizes:?}");
    assert_eq!(chunk_sizes.iter().sum::<usize>(), 30);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn unnest_dictionary_preserves_encoding_deduplicates_elements_and_matches_flat() {
    let id = Field::new("id", DataType::Int64, false);
    let tags = Field::new("tags", DataType::Variant, true);
    let schema = Arc::new(Schema::new(vec![id.clone(), tags.clone()]));
    let dict_vals = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Variant(parse_json(r#"["a","b","a"]"#).unwrap()),
            ScalarValue::Variant(parse_json(r#"["b",null]"#).unwrap()),
            ScalarValue::Variant(parse_json(r#"[]"#).unwrap()),
            ScalarValue::Variant(parse_json(r#"null"#).unwrap()),
            // Unreferenced non-array dictionary entry must not raise an error.
            ScalarValue::Variant(parse_json(r#""ignored_non_array""#).unwrap()),
        ],
    )
    .unwrap();
    let indices = vec![0u32, 1, 2, 3, 0, 1, 0, 4, 0, 1, 2, 0];
    let row_nulls = Bitmap::from_bools(&[
        true, true, true, true, false, true, true, true, true, true, true, true,
    ]);
    // Row 7 points at code 4 ("ignored_non_array") but is deselected.
    let selection = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        true, true, true, true, true, true, true, false, true, true, true, true,
    ]));
    let dict_vec = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&indices),
        values: Arc::new(dict_vals.to_flat()),
        nulls: Some(row_nulls),
    });
    let flat_vec = Vector::Flat(dict_vec.to_flat());
    let ids: Vec<ScalarValue> = (0..indices.len() as i64).map(ScalarValue::Int64).collect();
    let id_vec = Vector::from_scalars(&DataType::Int64, &ids).unwrap();

    let dict_batch = RowVector::new_with_rows(
        schema.clone(),
        vec![id_vec.clone(), dict_vec],
        indices.len(),
    )
    .unwrap()
    .with_selection(selection.clone());
    let flat_batch = RowVector::new_with_rows(schema, vec![id_vec, flat_vec], indices.len())
        .unwrap()
        .with_selection(selection);

    let collect = |batch: RowVector, outer: bool, with_ord: bool| {
        let mut fields = vec![Field::new("tag", DataType::Variant, true)];
        if with_ord {
            fields.push(Field::new("ord", DataType::Int64, true));
        }
        let op = UnnestOp::new(
            outer.then_some(Expr::Literal(ScalarValue::Boolean(true))),
            vec![col_ref(&tags)],
            fields,
            4,
            None,
        );
        let mut rows = Vec::new();
        let mut saw_dict_out = false;
        op.process(batch, |chunk| {
            if let Vector::Dictionary(d) = chunk.column(2) {
                saw_dict_out = true;
                // Distinct elements across active arrays are "a", "b", and json null (3 total).
                assert_eq!(d.values.len(), 3);
            }
            for r in 0..chunk.num_rows {
                let ord = with_ord.then(|| chunk.column(3).get_scalar(r));
                rows.push((
                    chunk.column(0).get_scalar(r),
                    chunk.column(2).get_scalar(r),
                    ord,
                ));
            }
            Ok(())
        })
        .unwrap();
        (rows, saw_dict_out)
    };

    for outer in [false, true] {
        for with_ord in [false, true] {
            let (got, saw_dict) = collect(dict_batch.clone(), outer, with_ord);
            let (expected, _) = collect(flat_batch.clone(), outer, with_ord);
            assert!(
                saw_dict,
                "expected Dictionary output (outer={outer}, ord={with_ord})"
            );
            assert_eq!(got, expected, "mismatch for outer={outer}, ord={with_ord}");
        }
    }
}

#[test]
fn unnest_dictionary_rejects_active_non_array_and_handles_tight_budget() {
    let tags = Field::new("tags", DataType::Variant, false);
    let schema = Arc::new(Schema::new(vec![tags.clone()]));
    let bad_dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32, 0, 1, 0]),
        values: Arc::new(
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    ScalarValue::Variant(parse_json(r#"[1,2]"#).unwrap()),
                    ScalarValue::Variant(parse_json(r#"{"not":"array"}"#).unwrap()),
                ],
            )
            .unwrap()
            .to_flat(),
        ),
        nulls: None,
    });
    let bad_batch = RowVector::new_with_rows(schema.clone(), vec![bad_dict], 4).unwrap();
    let op = UnnestOp::new(
        None,
        vec![col_ref(&tags)],
        vec![Field::new("tag", DataType::Variant, true)],
        16,
        None,
    );
    let err = op.process(bad_batch, |_| Ok(())).unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);

    // Tight memory budget that rejects dict pre-expansion falls back seamlessly to streaming.
    let big_elem = format!(r#"["{}"]"#, "x".repeat(512));
    let tight_dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32; 8]),
        values: Arc::new(
            Vector::from_scalars(
                &DataType::Variant,
                &[ScalarValue::Variant(parse_json(&big_elem).unwrap())],
            )
            .unwrap()
            .to_flat(),
        ),
        nulls: None,
    });
    let tight_batch = RowVector::new_with_rows(schema, vec![tight_dict], 8).unwrap();
    let pool = MemoryPool::new(4096);
    let tight_op = UnnestOp::new(
        None,
        vec![col_ref(&tags)],
        vec![Field::new("tag", DataType::Variant, true)],
        8,
        Some(pool.clone()),
    );
    let mut total = 0usize;
    tight_op
        .process(tight_batch, |chunk| {
            total += chunk.num_rows;
            Ok(())
        })
        .unwrap();
    assert_eq!(total, 8);
    assert_eq!(pool.reserved_bytes(), 0);
}
