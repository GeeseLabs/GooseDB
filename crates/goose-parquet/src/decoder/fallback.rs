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

use goose_types::DataType;
use goose_value::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use parquet::column::reader::ColumnReader;
use parquet::column::reader::get_column_reader;
use parquet::data_type::ByteArray;
use parquet::data_type::FixedLenByteArray;
use parquet::data_type::Int96;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::SerializedPageReader;
use parquet::schema::types::ColumnDescriptor;

use crate::ColumnChunkSlice;
use crate::decoder::shared_reader_properties;
use crate::metadata::row_group_rows;
use crate::schema::ScalarEncoding;
use crate::schema::int96_to_micros;
use crate::schema::scalar_encoding;

/// Readers without a page callback admit the entire selected column chunk.
pub fn charge_column(group: &RowGroupMetaData, index: usize) -> exn::Result<(), IoError> {
    let bytes = usize::try_from(group.column(index).uncompressed_size())
        .map_err(|_| IoError::data_corruption("Invalid Parquet uncompressed column size"))?;
    goose_vector::ScanByteBudget::current().charge(bytes)?;
    Ok(())
}

/// Decodes a single Parquet leaf column slice `[start_row .. start_row + num_rows]` from a
/// `RowGroupReader` without touching any other columns in the file (safe for schema evolution
/// and Iceberg position/equality delete files containing extra or nested columns).
pub fn decode_rg_column_slice(
    rg_reader: &dyn parquet::file::reader::RowGroupReader,
    col_idx: usize,
    dt: &DataType,
    start_row: usize,
    num_rows: usize,
) -> exn::Result<Vector, IoError> {
    charge_column(rg_reader.metadata(), col_idx)?;
    let descr = rg_reader.metadata().column(col_idx).column_descr();
    let reader = rg_reader
        .get_column_reader(col_idx)
        .map_err(crate::parquet_error_to_io)?;
    decode_fallback_payload_column(reader, descr, dt, start_row, num_rows, None)
}

#[derive(Default)]
pub struct DecodeScratch {
    i32_vals: Vec<i32>,
    i64_vals: Vec<i64>,
    int96_vals: Vec<Int96>,
    f32_vals: Vec<f32>,
    f64_vals: Vec<f64>,
    bool_vals: Vec<bool>,
    byte_array_values: Vec<ByteArray>,
    fixed_len_byte_array_values: Vec<FixedLenByteArray>,
    def_levels: Vec<i16>,
}

pub fn decode_fallback_payload_column(
    mut reader: ColumnReader,
    descr: &ColumnDescriptor,
    dt: &DataType,
    start_row: usize,
    num_rows: usize,
    active: Option<&[u32]>,
) -> exn::Result<Vector, IoError> {
    if start_row > 0 {
        skip_column_records(&mut reader, start_row)?;
    }
    let mut scratch = DecodeScratch::default();
    let vec = decode_column_chunk(&mut reader, descr, dt, num_rows, &mut scratch)?;
    Ok(match active {
        Some(indices) => vec.take(indices),
        None => vec,
    })
}

pub fn open_slice_column_reader(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    chunk: ColumnChunkSlice,
) -> exn::Result<ColumnReader, IoError> {
    let column = rg_meta.column(col_idx);
    let page_reader = SerializedPageReader::new_with_properties(
        Arc::new(chunk),
        column,
        row_group_rows(rg_meta)?,
        None,
        shared_reader_properties(),
    )
    .map_err(crate::parquet_error_to_io)?;
    Ok(get_column_reader(
        column.column_descr_ptr(),
        Box::new(page_reader),
    ))
}

pub fn skip_column_records(reader: &mut ColumnReader, count: usize) -> exn::Result<(), IoError> {
    let skipped = match reader {
        ColumnReader::BoolColumnReader(r) => r.skip_records(count),
        ColumnReader::Int32ColumnReader(r) => r.skip_records(count),
        ColumnReader::Int64ColumnReader(r) => r.skip_records(count),
        ColumnReader::Int96ColumnReader(r) => r.skip_records(count),
        ColumnReader::FloatColumnReader(r) => r.skip_records(count),
        ColumnReader::DoubleColumnReader(r) => r.skip_records(count),
        ColumnReader::ByteArrayColumnReader(r) => r.skip_records(count),
        ColumnReader::FixedLenByteArrayColumnReader(r) => r.skip_records(count),
    }
    .map_err(crate::parquet_error_to_io)?;
    if skipped != count {
        return Err(exn::Exn::new(IoError::internal(format!(
            "Expected to skip {count} records, skipped {skipped}"
        ))));
    }
    Ok(())
}

pub fn decode_column_chunk(
    reader: &mut ColumnReader,
    descr: &ColumnDescriptor,
    dt: &DataType,
    chunk: usize,
    scratch: &mut DecodeScratch,
) -> exn::Result<Vector, IoError> {
    if *dt == DataType::Null {
        return Ok(Vector::new_null(DataType::Null, chunk));
    }
    let max_def = descr.max_def_level();
    let def_levels = &mut scratch.def_levels;
    def_levels.clear();

    macro_rules! read_prim {
        ($r:expr, $vals_field:ident, $rust_ty:ty, $variant:ident) => {{
            let vals = &mut scratch.$vals_field;
            vals.clear();
            if vals.capacity() < chunk {
                vals.reserve(chunk - vals.len());
            }
            let mut read = 0usize;
            while read < chunk {
                let need = chunk - read;
                let defs = if max_def > 0 {
                    Some(&mut *def_levels)
                } else {
                    None
                };
                let (recs, _, _) = $r
                    .read_records(need, defs, None, vals)
                    .map_err(crate::parquet_error_to_io)?;
                if recs == 0 {
                    break;
                }
                read += recs;
            }
            if max_def == 0 || vals.len() == read {
                Ok(Vector::Flat(FlatVector::$variant {
                    values: goose_vector::AlignedBuffer::from_slice(vals),
                    nulls: None,
                }))
            } else {
                let mut out = MutableBuffer::<$rust_ty>::with_capacity(read);
                let mut nulls = MutableBitmap::with_capacity(read);
                let mut has_null = false;
                let mut v_idx = 0usize;
                for &d in def_levels.iter() {
                    if d == max_def {
                        nulls.push(true);
                        out.push(vals[v_idx]);
                        v_idx += 1;
                    } else {
                        has_null = true;
                        nulls.push(false);
                        out.push(Default::default());
                    }
                }
                Ok(Vector::Flat(FlatVector::$variant {
                    values: out.freeze(),
                    nulls: if has_null { Some(nulls.freeze()) } else { None },
                }))
            }
        }};
    }

    if let Some(encoding) = scalar_encoding(descr)? {
        return match (reader, encoding) {
            (ColumnReader::Int32ColumnReader(reader), ScalarEncoding::TimeMillis) => {
                read_converted(
                    reader,
                    &mut scratch.i32_vals,
                    def_levels,
                    max_def,
                    chunk,
                    dt,
                    |value| encoding.decode_i64(i64::from(*value)),
                )
            }
            (
                ColumnReader::Int64ColumnReader(reader),
                ScalarEncoding::TimestampMillis
                | ScalarEncoding::TimestampNanos
                | ScalarEncoding::TimeNanos,
            ) => read_converted(
                reader,
                &mut scratch.i64_vals,
                def_levels,
                max_def,
                chunk,
                dt,
                |value| encoding.decode_i64(*value),
            ),
            (ColumnReader::Int96ColumnReader(reader), ScalarEncoding::Int96) => read_converted(
                reader,
                &mut scratch.int96_vals,
                def_levels,
                max_def,
                chunk,
                dt,
                |value| Ok(ScalarValue::TimestampMicros(int96_to_micros(value.data())?)),
            ),
            (
                ColumnReader::FixedLenByteArrayColumnReader(reader),
                ScalarEncoding::Uuid | ScalarEncoding::Float16,
            ) => read_converted(
                reader,
                &mut scratch.fixed_len_byte_array_values,
                def_levels,
                max_def,
                chunk,
                dt,
                |value| encoding.decode(value.data()),
            ),
            _ => exn::bail!(IoError::data_corruption(
                "Unexpected storage for converted Parquet scalar"
            )),
        };
    }

    if let DataType::Decimal(p, s) = dt {
        macro_rules! decimal_values {
            ($reader:expr,$scratch:ident,$decode:expr) => {{
                let values = &mut scratch.$scratch;
                values.clear();
                let (mut rows, mut read) = (0, 0);
                while rows < chunk {
                    let (n, v, _) = $reader
                        .read_records(
                            chunk - rows,
                            (max_def > 0).then_some(&mut *def_levels),
                            None,
                            values,
                        )
                        .map_err(|e| IoError::internal(e.to_string()))?;
                    if n == 0 {
                        break;
                    }
                    rows += n;
                    read += v;
                }
                let mut coeffs = MutableBuffer::with_capacity(rows);
                let mut valid = MutableBitmap::with_capacity(rows);
                let mut index = 0;
                let limit = 10u128.pow(u32::from(*p));
                for i in 0..rows {
                    let present = max_def == 0 || def_levels[i] == max_def;
                    valid.push(present);
                    if present {
                        let value: i128 = ($decode)(&values[index]).map_err(IoError::from)?;
                        if value.unsigned_abs() >= limit {
                            return Err(exn::Exn::new(IoError::data_corruption(
                                "Parquet decimal exceeds declared precision",
                            )));
                        }
                        coeffs.push(value);
                        index += 1;
                    } else {
                        coeffs.push(0);
                    }
                }
                Ok(Vector::Flat(FlatVector::Decimal128 {
                    values: coeffs.freeze(),
                    precision: *p,
                    scale: *s,
                    nulls: (rows != read).then(|| valid.freeze()),
                }))
            }};
        }
        return match reader {
            ColumnReader::Int32ColumnReader(r) => {
                decimal_values!(r, i32_vals, |v: &i32| Ok::<_, goose_common::IrError>(
                    i128::from(*v)
                ))
            }
            ColumnReader::Int64ColumnReader(r) => {
                decimal_values!(r, i64_vals, |v: &i64| Ok::<_, goose_common::IrError>(
                    i128::from(*v)
                ))
            }
            ColumnReader::ByteArrayColumnReader(r) => {
                decimal_values!(r, byte_array_values, |v: &ByteArray| {
                    goose_types::decimal::from_be_bytes(v.data())
                })
            }
            ColumnReader::FixedLenByteArrayColumnReader(r) => {
                decimal_values!(r, fixed_len_byte_array_values, |v: &FixedLenByteArray| {
                    goose_types::decimal::from_be_bytes(v.data())
                })
            }
            _ => Err(exn::Exn::new(IoError::data_corruption(
                "Unsupported Parquet decimal physical type",
            ))),
        };
    }
    if let Some(storage) = crate::decoder::parquet_integer_storage(dt) {
        let raw: exn::Result<Vector, IoError> = match (reader, storage) {
            (ColumnReader::Int32ColumnReader(r), DataType::Int32) => {
                read_prim!(r, i32_vals, i32, Int32)
            }
            (ColumnReader::Int64ColumnReader(r), DataType::Int64) => {
                read_prim!(r, i64_vals, i64, Int64)
            }
            _ => exn::bail!(IoError::data_corruption(
                "Unexpected Parquet integer physical type"
            )),
        };
        return crate::decoder::decode_parquet_integer(raw?, dt);
    }
    match (reader, dt) {
        (ColumnReader::BoolColumnReader(r), DataType::Boolean) => {
            let bool_vals = &mut scratch.bool_vals;
            bool_vals.clear();
            let mut read = 0usize;
            while read < chunk {
                let need = chunk - read;
                let defs = if max_def > 0 {
                    Some(&mut *def_levels)
                } else {
                    None
                };
                let (recs, _, _) = r.read_records(need, defs, None, bool_vals).map_err(|e| {
                    IoError::data_corruption(format!("Parquet bool read error: {e}"))
                })?;
                if recs == 0 {
                    break;
                }
                read += recs;
            }
            if max_def == 0 || bool_vals.len() == read {
                Ok(Vector::Flat(FlatVector::Boolean {
                    values: Bitmap::from_bools(bool_vals),
                    nulls: None,
                    len: read,
                }))
            } else {
                let mut out = MutableBitmap::with_capacity(read);
                let mut nulls = MutableBitmap::with_capacity(read);
                let mut has_null = false;
                let mut v_idx = 0usize;
                for &d in def_levels.iter() {
                    if d == max_def {
                        nulls.push(true);
                        out.push(bool_vals[v_idx]);
                        v_idx += 1;
                    } else {
                        has_null = true;
                        nulls.push(false);
                        out.push(false);
                    }
                }
                Ok(Vector::Flat(FlatVector::Boolean {
                    values: out.freeze(),
                    nulls: if has_null { Some(nulls.freeze()) } else { None },
                    len: read,
                }))
            }
        }
        (ColumnReader::Int32ColumnReader(r), DataType::Int32) => {
            read_prim!(r, i32_vals, i32, Int32)
        }
        (ColumnReader::Int32ColumnReader(r), DataType::Date32) => {
            read_prim!(r, i32_vals, i32, Date32)
        }
        (ColumnReader::Int64ColumnReader(r), DataType::Int64) => {
            read_prim!(r, i64_vals, i64, Int64)
        }
        (ColumnReader::Int64ColumnReader(r), DataType::TimestampMicros) => {
            read_prim!(r, i64_vals, i64, TimestampMicros)
        }
        (ColumnReader::FloatColumnReader(r), DataType::Float32) => {
            read_prim!(r, f32_vals, f32, Float32)
        }
        (ColumnReader::DoubleColumnReader(r), DataType::Float64) => {
            read_prim!(r, f64_vals, f64, Float64)
        }
        (ColumnReader::ByteArrayColumnReader(r), DataType::Utf8 | DataType::Binary) => {
            read_and_build_bytes(
                &mut *r,
                &mut scratch.byte_array_values,
                ByteArray::data,
                *dt == DataType::Binary,
                def_levels,
                chunk,
                max_def,
            )
        }
        (ColumnReader::ByteArrayColumnReader(r), DataType::Variant) => {
            let byte_array_values = &mut scratch.byte_array_values;
            byte_array_values.clear();
            let mut read = 0usize;
            while read < chunk {
                let need = chunk - read;
                let defs = (max_def > 0).then_some(&mut *def_levels);
                let (recs, _, _) = r
                    .read_records(need, defs, None, byte_array_values)
                    .map_err(|e| {
                        IoError::data_corruption(format!("Parquet variant JSON read error: {e}"))
                    })?;
                if recs == 0 {
                    break;
                }
                read += recs;
            }
            let mut builder = goose_vector::VariantVectorBuilder::with_capacity(read);
            let mut vb = goose_variant::VariantBuilder::new();
            let push_json = |data: &[u8],
                             vb: &mut goose_variant::VariantBuilder,
                             builder: &mut goose_vector::VariantVectorBuilder|
             -> exn::Result<(), IoError> {
                let s = std::str::from_utf8(data).map_err(|e| {
                    IoError::data_corruption(format!("Invalid UTF-8 in parquet variant: {e}"))
                })?;
                vb.clear();
                goose_variant::parse_json_into(s, vb).map_err(|e| {
                    IoError::data_corruption(format!("Invalid JSON in parquet variant: {e}"))
                })?;
                builder.try_append_builder(vb).map_err(crate::from_vector)?;
                Ok(())
            };
            if max_def == 0 || byte_array_values.len() == read {
                for byte_array in byte_array_values.iter() {
                    push_json(byte_array.data(), &mut vb, &mut builder)?;
                }
            } else {
                let mut v_idx = 0usize;
                for &d in def_levels.iter() {
                    if d == max_def {
                        push_json(byte_array_values[v_idx].data(), &mut vb, &mut builder)?;
                        v_idx += 1;
                    } else {
                        builder.append_null();
                    }
                }
            }
            byte_array_values.clear();
            Ok(Vector::Flat(builder.finish()))
        }
        (ColumnReader::FixedLenByteArrayColumnReader(r), DataType::Utf8 | DataType::Binary) => {
            read_and_build_bytes(
                &mut *r,
                &mut scratch.fixed_len_byte_array_values,
                |flba| flba.data(),
                *dt == DataType::Binary,
                def_levels,
                chunk,
                max_def,
            )
        }
        (_, other_dt) => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet column reader mismatch for target DataType {other_dt:?}"
        )))),
    }
}

fn read_converted<T: parquet::data_type::DataType>(
    reader: &mut parquet::column::reader::ColumnReaderImpl<T>,
    raw: &mut Vec<T::T>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
    dt: &DataType,
    decode: impl Fn(&T::T) -> exn::Result<ScalarValue, IoError>,
) -> exn::Result<Vector, IoError> {
    raw.clear();
    let mut rows = 0;
    while rows < chunk {
        let (read, _, _) = reader
            .read_records(
                chunk - rows,
                (max_def > 0).then_some(&mut *def_levels),
                None,
                raw,
            )
            .map_err(crate::parquet_error_to_io)?;
        if read == 0 {
            break;
        }
        rows += read;
    }
    let values = if max_def == 0 || raw.len() == rows {
        raw.iter()
            .map(decode)
            .collect::<exn::Result<Vec<_>, IoError>>()?
    } else {
        let mut iter = raw.iter();
        let mut values = Vec::with_capacity(rows);
        for &level in def_levels.iter() {
            if level == max_def {
                let value = iter
                    .next()
                    .ok_or_else(|| IoError::data_corruption("Missing Parquet scalar"))?;
                values.push(decode(value)?);
            } else {
                values.push(ScalarValue::Null(dt.clone()));
            }
        }
        values
    };
    Vector::from_scalars(dt, &values).map_err(crate::from_vector)
}

fn read_and_build_bytes<T: parquet::data_type::DataType>(
    r: &mut parquet::column::reader::ColumnReaderImpl<T>,
    values: &mut Vec<T::T>,
    as_bytes: fn(&T::T) -> &[u8],
    binary: bool,
    def_levels: &mut Vec<i16>,
    chunk: usize,
    max_def: i16,
) -> exn::Result<Vector, IoError> {
    values.clear();
    let mut read = 0usize;
    while read < chunk {
        let need = chunk - read;
        let defs = (max_def > 0).then_some(&mut *def_levels);
        let (recs, _, _) = r
            .read_records(need, defs, None, values)
            .map_err(crate::parquet_error_to_io)?;
        if recs == 0 {
            break;
        }
        read += recs;
    }
    if binary {
        let mut builder = goose_vector::BinaryViewBuilder::with_capacity(read);
        let mut dense = values.iter();
        for row in 0..read {
            if max_def > 0 && def_levels.get(row) != Some(&max_def) {
                builder.append_null();
            } else {
                let value = dense
                    .next()
                    .ok_or_else(|| IoError::data_corruption("Missing Parquet binary value"))?;
                builder
                    .try_append(as_bytes(value))
                    .map_err(crate::from_vector)?;
            }
        }
        values.clear();
        return Ok(Vector::Flat(builder.finish()));
    }
    let mut builder = StringViewBuilder::with_capacity(read);
    let append_bytes = |builder: &mut StringViewBuilder, raw: &[u8]| -> exn::Result<(), IoError> {
        let s = std::str::from_utf8(raw)
            .map_err(|e| IoError::data_corruption(format!("Invalid UTF-8 in parquet: {e}")))?;
        builder.try_append_str(s).map_err(crate::from_vector)?;
        Ok(())
    };
    if max_def == 0 || values.len() == read {
        for item in values.iter() {
            append_bytes(&mut builder, as_bytes(item))?;
        }
    } else {
        let mut v_idx = 0usize;
        for &d in def_levels.iter() {
            if d == max_def {
                append_bytes(&mut builder, as_bytes(&values[v_idx]))?;
                v_idx += 1;
            } else {
                builder.append_null();
            }
        }
    }
    values.clear();
    Ok(Vector::Flat(builder.finish()))
}
