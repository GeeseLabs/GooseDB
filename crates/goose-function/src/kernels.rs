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

mod arith;
mod cast;
mod cmp;
mod hash;

pub use arith::decimal_magnitude_bound;
pub use arith::eval_abs;
pub use arith::eval_binary;
pub use arith::eval_bit_not;
pub use arith::eval_dictionary_broadcast;
pub use arith::eval_unary_neg;
pub use arith::try_adjusted_decimal_product;
pub use arith::try_adjusted_decimal_product_selected;
pub use cast::cast_vector;
pub use cast::cast_vector_with_active;
pub use cast::try_cast_vector;
pub use cmp::constant_matches_between;
pub use cmp::eval_between_selection;
pub use cmp::eval_cmp_selection;
pub use cmp::eval_cmp_selection_with_active;
pub use cmp::eval_comparison;
pub use cmp::eval_comparison_with_active;
pub use cmp::eval_is_null;
pub use cmp::select_boolean;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::bitmap::Bitmap;
use goose_vector::bitmap::MutableBitmap;
use goose_vector::bitmap::combine_nulls;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::vector::FlatVector;
use goose_vector::vector::StringViewBuilder;
use goose_vector::vector::Vector;
pub use hash::hash_key_column;
pub use hash::hash_key_row;
pub use hash::hash_vector;

pub const MAX_STRING_BYTES: usize = 16 * 1024 * 1024;

pub fn eval_unary_not(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if let Vector::Constant(c) = vec {
        if c.value().is_null() {
            // An untyped NULL operand still produces a BOOLEAN result.
            return Ok(Vector::new_null(DataType::Boolean, c.len));
        }
        if let ScalarValue::Boolean(b) = *c.value() {
            return Ok(Vector::new_constant(ScalarValue::Boolean(!b), c.len));
        }
        exn::bail!(VectorError::type_mismatch(format!(
            "NOT requires Boolean, got {:?}",
            c.value()
        )));
    }
    let FlatVector::Boolean { values, nulls, len } = vec.to_flat() else {
        exn::bail!(VectorError::type_mismatch(format!(
            "NOT requires Boolean, got {:?}",
            vec.data_type()
        )));
    };
    Ok(Vector::Flat(FlatVector::Boolean {
        values: values.bitwise_not(),
        nulls,
        len,
    }))
}

pub fn eval_extract_year(vec: &Vector) -> exn::Result<Vector, VectorError> {
    if let Vector::Constant(c) = vec {
        if c.value().is_null() {
            return Ok(Vector::new_null(DataType::Int32, c.len));
        }
        let year = match c.value() {
            ScalarValue::Date32(days) => goose_ir::civil_from_days(*days).0,
            ScalarValue::TimestampMicros(us) => {
                let days = us.div_euclid(86_400_000_000) as i32;
                goose_ir::civil_from_days(days).0
            }
            other => exn::bail!(VectorError::type_mismatch(format!(
                "EXTRACT(YEAR) not supported on {other}"
            ))),
        };
        return Ok(Vector::new_constant(ScalarValue::Int32(year), c.len));
    }
    let out = match vec.to_flat() {
        FlatVector::Date32 { values, nulls } => {
            let mut out = MutableBuffer::with_capacity(values.len());
            for &d in values.as_slice() {
                out.push(goose_ir::civil_from_days(d).0);
            }
            FlatVector::Int32 {
                values: out.freeze(),
                nulls,
            }
        }
        FlatVector::TimestampMicros { values, nulls } => {
            let mut out = MutableBuffer::with_capacity(values.len());
            for &us in values.as_slice() {
                let d = us.div_euclid(86_400_000_000) as i32;
                out.push(goose_ir::civil_from_days(d).0);
            }
            FlatVector::Int32 {
                values: out.freeze(),
                nulls,
            }
        }
        other => exn::bail!(VectorError::type_mismatch(format!(
            "EXTRACT(YEAR) not supported on {:?}",
            other.data_type()
        ))),
    };
    Ok(Vector::Flat(out))
}

fn reserve_string_scratch(
    out: &mut String,
    needed: usize,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), VectorError> {
    if needed <= out.capacity() {
        return Ok(());
    }
    let cap_limit = MAX_STRING_BYTES.max(needed);
    let target = out.capacity().saturating_mul(2).max(needed).min(cap_limit);
    let chosen = if guard.try_reserve_total(target).is_ok() {
        target
    } else {
        guard.try_reserve_total(needed)?;
        needed
    };
    out.try_reserve_exact(chosen.saturating_sub(out.len()))
        .map_err(|_| VectorError::overflow("String result exceeds 16 MiB"))?;
    let actual = out.capacity();
    if actual > chosen {
        let _ = guard.try_reserve_total(actual);
    }
    Ok(())
}

#[inline]
pub fn write_string_case(
    input: &str,
    upper: bool,
    out: &mut String,
) -> exn::Result<(), VectorError> {
    let mut guard = goose_vector::eval_memory::EvalScratchGuard::default();
    write_string_case_guarded(input, upper, out, &mut guard)
}

#[inline]
fn write_string_case_guarded(
    input: &str,
    upper: bool,
    out: &mut String,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), VectorError> {
    out.clear();
    if input.is_ascii() {
        return append_ascii_case(input, upper, out, guard);
    }
    write_unicode_case(input, upper, out, guard)
}

#[inline]
fn append_ascii_case(
    input: &str,
    upper: bool,
    out: &mut String,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), VectorError> {
    let overflow = || VectorError::overflow("String result exceeds 16 MiB");
    let start = out.len();
    if input.len() > MAX_STRING_BYTES - start {
        exn::bail!(overflow());
    }
    reserve_string_scratch(out, start.saturating_add(input.len()), guard)?;
    out.push_str(input);
    if upper {
        out[start..].make_ascii_uppercase();
    } else {
        out[start..].make_ascii_lowercase();
    }
    Ok(())
}

// Keep the Unicode loop out of the per-row ASCII path.
#[inline(never)]
fn write_unicode_case(
    input: &str,
    upper: bool,
    out: &mut String,
    guard: &mut goose_vector::eval_memory::EvalScratchGuard,
) -> exn::Result<(), VectorError> {
    let overflow = || VectorError::overflow("String result exceeds 16 MiB");
    if !upper && input.contains('Σ') {
        // The standard library handles contextual final sigma across case-ignorable characters.
        let bytes = input
            .chars()
            .flat_map(char::to_lowercase)
            .map(char::len_utf8)
            .sum::<usize>();
        if bytes > MAX_STRING_BYTES {
            exn::bail!(overflow());
        }
        let mut temp_guard = goose_vector::eval_memory::EvalScratchGuard::default();
        temp_guard.try_reserve_total(bytes)?;
        let lowercase = input.to_lowercase();
        reserve_string_scratch(out, out.len().saturating_add(lowercase.len()), guard)?;
        out.push_str(&lowercase);
        return Ok(());
    }
    // Only the span between the first and last non-ASCII characters
    // needs Unicode mapping. Both cut points are UTF-8 boundaries.
    let bytes = input.as_bytes();
    let first = bytes.iter().take_while(|b| b.is_ascii()).count();
    let end = bytes.len()
        - bytes[first..]
            .iter()
            .rev()
            .take_while(|b| b.is_ascii())
            .count();
    if first != 0 {
        append_ascii_case(&input[..first], upper, out, guard)?;
    }
    let middle = &input[first..end];
    let mut append = |ch: char| -> exn::Result<(), VectorError> {
        let needed = out.len().saturating_add(ch.len_utf8());
        if needed > MAX_STRING_BYTES {
            exn::bail!(overflow());
        }
        reserve_string_scratch(out, needed, guard)?;
        out.push(ch);
        Ok(())
    };
    if upper {
        middle
            .chars()
            .flat_map(char::to_uppercase)
            .try_for_each(&mut append)?;
    } else {
        middle
            .chars()
            .flat_map(char::to_lowercase)
            .try_for_each(&mut append)?;
    }
    if end < input.len() {
        append_ascii_case(&input[end..], upper, out, guard)?;
    }
    Ok(())
}

pub fn convert_string_case(input: &str, upper: bool) -> exn::Result<String, VectorError> {
    let mut out = String::new();
    write_string_case(input, upper, &mut out)?;
    Ok(out)
}

pub fn eval_string_upper_lower(vec: &Vector, upper: bool) -> exn::Result<Vector, VectorError> {
    eval_string_upper_lower_with_active(vec, upper, None)
}

pub fn eval_string_upper_lower_with_active(
    vec: &Vector,
    upper: bool,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    let len = vec.len();
    if len == 0 || vec.data_type() == DataType::Null || active.is_some_and(|a| !a.any_set()) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    if let Vector::Constant(c) = vec {
        if c.value().is_null() {
            return Ok(Vector::new_null(DataType::Utf8, len));
        }
        let ScalarValue::Utf8(s) = c.value() else {
            exn::bail!(VectorError::type_mismatch("Expected Utf8"));
        };
        let mut converted = String::new();
        let mut guard = goose_vector::eval_memory::EvalScratchGuard::default();
        write_string_case_guarded(s, upper, &mut converted, &mut guard)?;
        guard.transfer_to_scope();
        let constant = Vector::new_constant(ScalarValue::Utf8(converted), len);
        return constant.with_active_rows(active);
    }
    if vec.data_type() != DataType::Utf8 {
        exn::bail!(VectorError::type_mismatch("Expected Utf8"));
    }
    let mut builder = StringViewBuilder::try_with_capacity(len)?;
    let mut scratch = String::new();
    let mut scratch_guard = goose_vector::eval_memory::EvalScratchGuard::default();
    for row in 0..len {
        if active.is_some_and(|mask| !mask.is_set(row)) {
            builder.append_null();
            continue;
        }
        let text = match vec.decoded_row(row) {
            None => {
                builder.append_null();
                continue;
            }
            Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, i)) => {
                if builder.append_inline_ascii_case(views[i], upper) {
                    continue;
                }
                views[i].try_as_str(buffers)?
            }
            Some(goose_vector::DecodedRow::Constant(ScalarValue::Utf8(text))) => text,
            _ => unreachable!("decoded UTF-8 row"),
        };
        write_string_case_guarded(text, upper, &mut scratch, &mut scratch_guard)?;
        builder.try_append_str(&scratch)?;
    }
    Ok(Vector::Flat(builder.finish()))
}

fn char_count(bytes: &[u8]) -> usize {
    if bytes.is_ascii() {
        bytes.len()
    } else {
        bytes.iter().filter(|b| *b & 0xc0 != 0x80).count()
    }
}

pub fn eval_string_length(vec: &Vector) -> exn::Result<Vector, VectorError> {
    eval_string_length_with_active(vec, None)
}

pub fn eval_string_length_with_active(
    vec: &Vector,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    eval_byte_length(vec, active, false)
}

pub fn eval_octet_length(
    vec: &Vector,
    active: Option<&Bitmap>,
) -> exn::Result<Vector, VectorError> {
    eval_byte_length(vec, active, true)
}

fn eval_byte_length(
    vec: &Vector,
    active: Option<&Bitmap>,
    octets: bool,
) -> exn::Result<Vector, VectorError> {
    let len = vec.len();
    if len == 0 || vec.data_type() == DataType::Null || active.is_some_and(|a| !a.any_set()) {
        return Ok(Vector::new_null(DataType::Int32, len));
    }
    let overflow = || VectorError::overflow("String length exceeds INT");
    let expected = || VectorError::type_mismatch("Expected text or binary");
    if let Vector::Constant(c) = vec {
        let length = match c.value() {
            ScalarValue::Null(_) => return Ok(Vector::new_null(DataType::Int32, len)),
            ScalarValue::Utf8(text) => {
                if octets {
                    text.len()
                } else {
                    char_count(text.as_bytes())
                }
            }
            ScalarValue::Binary(bytes) if octets => bytes.len(),
            _ => return Err(expected().into()),
        };
        let length = i32::try_from(length).map_err(|_| overflow())?;
        return Vector::new_constant(ScalarValue::Int32(length), len).with_active_rows(active);
    }
    let Vector::Flat(flat) = vec else {
        // Preserve the flat Int32 result while borrowing encoded input bytes.
        if vec.data_type() != DataType::Utf8 && !(octets && vec.data_type() == DataType::Binary) {
            return Err(expected().into());
        }
        let mut out = MutableBuffer::zeroed(len);
        let mut valid = None;
        for (row, dst) in out.iter_mut().enumerate() {
            if active.is_none_or(|mask| mask.is_set(row))
                && let Some(bytes) = cmp::byte_lane(vec, row)
            {
                let n = if octets {
                    bytes.len()
                } else {
                    char_count(bytes)
                };
                *dst = i32::try_from(n).map_err(|_| overflow())?;
            } else {
                valid
                    .get_or_insert_with(|| MutableBitmap::new_all_set(len))
                    .unset(row);
            }
        }
        return Ok(Vector::Flat(FlatVector::Int32 {
            values: out.freeze(),
            nulls: valid.map(MutableBitmap::freeze),
        }));
    };
    let nulls = combine_nulls(flat.nulls(), active);
    let mut out = MutableBuffer::with_capacity(len);
    macro_rules! write_lengths {
        ($views:expr, |$view:ident| $length:expr) => {
            for (row, $view) in $views.as_slice().iter().enumerate() {
                out.push(if nulls.as_ref().is_none_or(|n| n.is_set(row)) {
                    i32::try_from($length).map_err(|_| overflow())?
                } else {
                    0
                });
            }
        };
    }
    match flat {
        FlatVector::Utf8 { views, .. } if octets => write_lengths!(views, |view| view.len),
        FlatVector::Binary { views, .. } if octets => write_lengths!(views, |view| view.0.len),
        FlatVector::Utf8 { views, buffers, .. } => {
            write_lengths!(views, |view| char_count(view.as_bytes(buffers)))
        }
        _ => return Err(expected().into()),
    }
    Ok(Vector::Flat(FlatVector::Int32 {
        values: out.freeze(),
        nulls,
    }))
}

#[cfg(test)]
mod arithmetic_and_null_lane_tests {
    use std::sync::Arc;

    use goose_ir::BinaryOp;
    use goose_vector::DictionaryVector;
    use goose_vector::bitmap::Bitmap;
    use goose_vector::buffer::AlignedBuffer;

    use super::*;

    #[test]
    fn checked_div_mod_neg_abs_handle_min_and_null_lanes_without_panicking() {
        let valid_min = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[i64::MIN, 10]),
            nulls: None,
        });
        let neg_one = Vector::new_constant(ScalarValue::Int64(-1), 2);
        let zero = Vector::new_constant(ScalarValue::Int64(0), 2);
        assert!(eval_binary(&valid_min, BinaryOp::IntDiv, &neg_one).is_err());
        assert_eq!(
            eval_binary(&valid_min, BinaryOp::Mod, &neg_one)
                .unwrap()
                .get_scalar(0),
            ScalarValue::Int64(0)
        );
        assert!(eval_unary_neg(&valid_min).is_err());
        assert!(eval_abs(&valid_min).is_err());

        // Inactive/NULL lane carrying i64::MIN or dividing by constant 0 must NOT error or panic.
        let masked_min = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[i64::MIN, 10]),
            nulls: Some(Bitmap::from_bools(&[false, true])),
        });
        let div_res = eval_binary(&masked_min, BinaryOp::IntDiv, &neg_one).unwrap();
        assert!(div_res.is_null(0));
        assert_eq!(div_res.get_scalar(1), ScalarValue::Int64(-10));
        let mod_res = eval_binary(&masked_min, BinaryOp::Mod, &neg_one).unwrap();
        assert!(mod_res.is_null(0));
        assert_eq!(mod_res.get_scalar(1), ScalarValue::Int64(0));
        let neg_res = eval_unary_neg(&masked_min).unwrap();
        assert!(neg_res.is_null(0));
        assert_eq!(neg_res.get_scalar(1), ScalarValue::Int64(-10));
        let abs_res = eval_abs(&masked_min).unwrap();
        assert!(abs_res.is_null(0));
        assert_eq!(abs_res.get_scalar(1), ScalarValue::Int64(10));

        let all_null = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[1, 2]),
            nulls: Some(Bitmap::from_bools(&[false, false])),
        });
        let div_zero = eval_binary(&all_null, BinaryOp::IntDiv, &zero).unwrap();
        assert!(div_zero.is_null(0) && div_zero.is_null(1));
        let mod_zero = eval_binary(&all_null, BinaryOp::Mod, &zero).unwrap();
        assert!(mod_zero.is_null(0) && mod_zero.is_null(1));

        let empty = Vector::Flat(FlatVector::Int32 {
            values: AlignedBuffer::empty(),
            nulls: None,
        });
        let empty_zero = Vector::new_constant(ScalarValue::Int32(0), 0);
        assert_eq!(
            eval_binary(&empty, BinaryOp::IntDiv, &empty_zero)
                .unwrap()
                .len(),
            0
        );
    }

    #[test]
    fn dictionary_key_hashes_match_flat_keys_with_both_null_masks() {
        let values = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("an out-of-line string".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("inline".into()),
            ],
        )
        .unwrap();
        let dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[2, 0, 1, u32::MAX, 0, 2]),
            values: Arc::new(values.to_flat()),
            nulls: Some(Bitmap::from_bools(&[true, true, true, false, true, true])),
        });
        for combine in [false, true] {
            let mut reference = [17; 6];
            let mut actual = reference;
            hash_vector(&Vector::Flat(dict.to_flat()), &mut reference, combine);
            hash_vector(&dict, &mut actual, combine);
            assert_eq!(actual, reference);
            let mut flat_pair = [17; 6];
            let mut dictionary_pair = flat_pair;
            let index = usize::from(combine);
            hash_key_column(&Vector::Flat(dict.to_flat()), &mut flat_pair, index, 2);
            hash_key_column(&dict, &mut dictionary_pair, index, 2);
            assert_eq!(dictionary_pair, flat_pair);
        }
    }

    #[test]
    fn selected_key_hashes_match_batch_hashes_through_nested_dictionaries() {
        let values = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("out of line grouping label".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("other".into()),
            ],
        )
        .unwrap();
        let dictionary = |values: Vector, indices: &[u32], valid: &[bool]| {
            Vector::from_dictionary(
                AlignedBuffer::from_slice(indices),
                values,
                Some(Bitmap::from_bools(valid)),
            )
            .unwrap()
        };
        let labels = Arc::new(dictionary(
            dictionary(values, &[0, 2, 1, 0], &[true, true, true, false]),
            &[0, 1, 2, 3, 1],
            &[true, true, true, true, false],
        ));
        let constant = Arc::new(Vector::new_constant(ScalarValue::Int64(-42), 5));
        for columns in [
            vec![labels.clone()],
            vec![constant.clone(), labels.clone()],
            vec![labels.clone(), constant, labels],
        ] {
            let mut hashes = [0; 5];
            for (i, col) in columns.iter().enumerate() {
                hash_key_column(col, &mut hashes, i, columns.len());
            }
            for (row, expected) in hashes.into_iter().enumerate() {
                assert_eq!(hash_key_row(&columns, row), expected);
            }
        }
    }

    #[test]
    fn equal_decimal_scales_and_integer_widths_route_to_the_same_bucket() {
        let hash = |ty, value, index, width| {
            let vector = Vector::from_scalars(&ty, &[value]).unwrap();
            let mut hashes = [17];
            hash_key_column(&vector, &mut hashes, index, width);
            hashes[0]
        };
        for (index, width) in [(0, 1), (0, 2), (1, 2)] {
            assert_eq!(
                hash(
                    DataType::Decimal(10, 2),
                    ScalarValue::Decimal128(1230, 10, 2),
                    index,
                    width
                ),
                hash(
                    DataType::Decimal(15, 3),
                    ScalarValue::Decimal128(12300, 15, 3),
                    index,
                    width
                )
            );
            assert_eq!(
                hash(DataType::Int32, ScalarValue::Int32(-19), index, width),
                hash(DataType::Int64, ScalarValue::Int64(-19), index, width)
            );
        }
    }

    #[test]
    fn paired_integer_keys_hash_the_concatenated_words_across_encodings() {
        let first = Vector::new_constant(ScalarValue::Int32(-3), 3);
        let ints = Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(7), ScalarValue::Int64(-8)],
        )
        .unwrap();
        let second = Vector::Dictionary(DictionaryVector {
            values: Arc::new(ints.to_flat()),
            indices: AlignedBuffer::from_slice(&[1, 0, 1]),
            nulls: None,
        });
        let expected = [-8_i64, 7, -8].map(|n| {
            let mut bytes = [0_u8; 16];
            bytes[..8].copy_from_slice(&(-3_i64).to_le_bytes());
            bytes[8..].copy_from_slice(&n.to_le_bytes());
            goose_ir::hash::hash_bytes(&bytes)
        });
        for (left, right) in [
            (first.clone(), second.clone()),
            (
                Vector::Flat(first.to_flat()),
                Vector::Flat(second.to_flat()),
            ),
        ] {
            let mut hashes = [0; 3];
            hash_key_column(&left, &mut hashes, 0, 2);
            hash_key_column(&right, &mut hashes, 1, 2);
            assert_eq!(hashes, expected);
        }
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

    #[test]
    fn test_vector_dictionary_and_kernels() {
        let dict_vals = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("AIR".into()),
                    ScalarValue::Utf8("RAIL".into()),
                ],
            )
            .unwrap()
            .to_flat(),
        );
        let indices = AlignedBuffer::from_slice(&[0u32, 1, 0, 1]);
        let dict = Vector::Dictionary(DictionaryVector {
            indices,
            values: dict_vals,
            nulls: None,
        });
        assert_eq!(dict.get_scalar(1), ScalarValue::Utf8("RAIL".into()));

        let a = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(10),
                ScalarValue::Int64(20),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(40),
            ],
        )
        .unwrap();
        let b = Vector::new_constant(ScalarValue::Int64(5), 4);
        let sum = eval_binary(&a, BinaryOp::Add, &b).unwrap();
        assert_eq!(sum.get_scalar(0), ScalarValue::Int64(15));
        assert_eq!(sum.get_scalar(1), ScalarValue::Int64(25));
        assert!(sum.is_null(2));
        assert_eq!(sum.get_scalar(3), ScalarValue::Int64(45));

        let sel = eval_cmp_selection(
            &sum,
            BinaryOp::Gt,
            &Vector::new_constant(ScalarValue::Int64(20), 4),
        )
        .unwrap();
        assert_eq!(sel.to_indices(), vec![1, 3]);
    }

    #[test]
    fn test_word_level_cmp_and_between_kernels() {
        use goose_vector::SelectivityVector;

        for len in [0usize, 1, 63, 64, 65, 130, 4096] {
            let mut scalars = Vec::with_capacity(len);
            let mut active_bools = Vec::with_capacity(len);
            for i in 0..len {
                if i % 7 == 0 {
                    scalars.push(ScalarValue::Null(DataType::Int32));
                } else {
                    scalars.push(ScalarValue::Int32((i % 50) as i32));
                }
                active_bools.push(!(64..128).contains(&i));
            }
            let vec = Vector::from_scalars(&DataType::Int32, &scalars).unwrap();
            let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&active_bools));

            let cmp = eval_cmp_selection_with_active(
                &vec,
                BinaryOp::GtEq,
                &Vector::new_constant(ScalarValue::Int64(20), len),
                Some(&active),
            )
            .unwrap();

            let btw = eval_between_selection(
                &vec,
                &ScalarValue::Int64(10),
                &ScalarValue::Int64(30),
                Some(&active),
            )
            .unwrap();

            let expected_cmp: Vec<u32> = (0..len)
                .filter(|&i| {
                    active_bools[i] && matches!(scalars[i], ScalarValue::Int32(v) if v >= 20)
                })
                .map(|i| i as u32)
                .collect();
            let expected_btw: Vec<u32> = (0..len)
                .filter(|&i| {
                    active_bools[i]
                        && matches!(scalars[i], ScalarValue::Int32(v) if (10..=30).contains(&v))
                })
                .map(|i| i as u32)
                .collect();

            assert_eq!(cmp.to_indices(), expected_cmp, "cmp mismatch for len={len}");
            assert_eq!(
                btw.to_indices(),
                expected_btw,
                "between mismatch for len={len}"
            );
        }
    }

    #[test]
    fn predicate_selection_keeps_truth_separate_from_validity() {
        use goose_vector::SelectivityVector;

        let source = Vector::from_scalars(
            &DataType::Boolean,
            &[
                ScalarValue::Boolean(true),
                ScalarValue::Null(DataType::Boolean),
                ScalarValue::Boolean(false),
            ],
        )
        .unwrap();
        let inner = Vector::Dictionary(DictionaryVector {
            values: Arc::new(source.to_flat()),
            indices: AlignedBuffer::from_slice(&[0, 1, 2, 0]),
            nulls: Some(Bitmap::from_bools(&[true, true, true, false])),
        });
        let dict = Vector::from_dictionary(
            AlignedBuffer::from_slice(&[0, 2, 1, 3, 0, 2]),
            inner,
            Some(Bitmap::from_bools(&[true, true, true, true, false, true])),
        )
        .unwrap();
        let rows = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            true, true, true, true, true, false,
        ]));
        for col in [dict.clone(), Vector::Flat(dict.to_flat())] {
            assert_eq!(
                select_boolean(&col, true, Some(&rows))
                    .unwrap()
                    .to_indices(),
                vec![0]
            );
            assert_eq!(
                select_boolean(&col, false, Some(&rows))
                    .unwrap()
                    .to_indices(),
                vec![1]
            );
            assert_eq!(
                select_boolean(&col, false, None).unwrap().to_indices(),
                vec![1, 5]
            );
        }
        let constant = Vector::new_constant(ScalarValue::Boolean(false), 6);
        assert_eq!(select_boolean(&constant, false, Some(&rows)).unwrap(), rows);
        assert!(
            select_boolean(&constant, true, Some(&rows))
                .unwrap()
                .is_empty_selection()
        );
        assert!(select_boolean(&constant, false, Some(&SelectivityVector::all(5))).is_err());

        let mut b = StringViewBuilder::with_capacity(64);
        for i in 0..64 {
            b.append_str(&format!("out_of_line_payload_{i:05}_{}", "z".repeat(40)));
        }
        let all_null = Vector::Flat(b.finish().with_validity(Some(Bitmap::new_all_unset(64))));
        let cmp = eval_comparison(
            &all_null,
            BinaryOp::Eq,
            &Vector::new_constant(ScalarValue::Utf8("needle".into()), 64),
        )
        .unwrap();
        assert_eq!(cmp.len(), 64);
        assert!(cmp.is_null(0));
    }
}
