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

//! Minimal, self-contained Apache Avro 1.11 Object Container File (OCF) reader and writer for
//! Iceberg manifest lists and manifest files.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::io::Read;
use std::io::Write;

use flate2::Compression;
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use serde_json::Value as JsonValue;

use crate::error::IoError;

const OCF_MAGIC: [u8; 4] = *b"Obj\x01";
const SYNC_MARKER_LEN: usize = 16;
const MAX_SCHEMA_DEPTH: usize = 64;
const MAX_BLOCK_BYTES: usize = 256 * 1024 * 1024;
const MAX_ITEMS_PER_CONTAINER: usize = 16 * 1024 * 1024;
const MAX_HEADER_META_ENTRIES: usize = 4096;
const MAX_TOTAL_HEADER_META_BYTES: usize = 16 * 1024 * 1024;
const MAX_DECODED_BYTES_PER_RECORD: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AvroCodec {
    Null,
    Deflate,
    Snappy,
    Zstandard,
}

impl AvroCodec {
    fn as_str(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Deflate => "deflate",
            Self::Snappy => "snappy",
            Self::Zstandard => "zstandard",
        }
    }

    fn from_name(name: &str) -> exn::Result<Self, IoError> {
        match name {
            "null" => Ok(Self::Null),
            "deflate" => Ok(Self::Deflate),
            "snappy" => Ok(Self::Snappy),
            "zstandard" => Ok(Self::Zstandard),
            other => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Avro OCF codec '{other}'"
            ))),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct AvroField {
    pub(crate) name: String,
    pub(crate) field_id: Option<i32>,
    pub(crate) schema: AvroNode,
}

#[derive(Debug, Clone)]
pub(crate) enum AvroNode {
    Null,
    Boolean,
    Int,
    Date,
    Long,
    TimestampMillis,
    TimestampMicros,
    Float,
    Double,
    Bytes,
    DecimalBytes {
        precision: Option<u8>,
        scale: Option<i8>,
    },
    String,
    Uuid,
    Fixed {
        size: usize,
    },
    DecimalFixed {
        size: usize,
        precision: Option<u8>,
        scale: Option<i8>,
    },
    Enum {
        symbols: Vec<String>,
    },
    Array(Box<AvroNode>),
    Map(Box<AvroNode>),
    Union(Vec<AvroNode>),
    Record {
        fields: Vec<AvroField>,
    },
}

impl AvroNode {
    pub(crate) fn decimal_precision_scale(&self) -> Option<(u8, i8)> {
        match self {
            Self::DecimalBytes {
                precision: Some(p),
                scale: Some(s),
            }
            | Self::DecimalFixed {
                precision: Some(p),
                scale: Some(s),
                ..
            } => Some((*p, *s)),
            Self::Union(branches) => branches.iter().find_map(Self::decimal_precision_scale),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct AvroSchema {
    raw_json: String,
    root: AvroNode,
}

impl AvroSchema {
    pub(crate) fn parse_str(raw: &str) -> exn::Result<Self, IoError> {
        let json: JsonValue = serde_json::from_str(raw)
            .map_err(|e| IoError::data_corruption(format!("Invalid Avro schema JSON: {e}")))?;
        let mut named = HashMap::new();
        let root = parse_schema_node(&json, None, &mut named, 0)?;
        Ok(Self {
            raw_json: raw.to_owned(),
            root,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum AvroValue {
    Null,
    Boolean(bool),
    Int(i32),
    Date(i32),
    Long(i64),
    TimestampMillis(i64),
    TimestampMicros(i64),
    Float(f32),
    Double(f64),
    Bytes(Vec<u8>),
    Decimal(Vec<u8>),
    String(String),
    Fixed(usize, Vec<u8>),
    Enum(i32, String),
    Array(Vec<AvroValue>),
    Map(HashMap<String, AvroValue>),
    Union(u32, Box<AvroValue>),
    Record(Vec<(String, AvroValue)>),
}

fn qualify_name(name: &str, enclosing_ns: Option<&str>) -> String {
    if name.contains('.') {
        name.to_owned()
    } else if let Some(ns) = enclosing_ns
        && !ns.is_empty()
    {
        format!("{ns}.{name}")
    } else {
        name.to_owned()
    }
}

fn namespace_of(fullname: &str) -> Option<&str> {
    fullname.rsplit_once('.').map(|(ns, _)| ns)
}

fn parse_schema_node(
    json: &JsonValue,
    enclosing_ns: Option<&str>,
    named: &mut HashMap<String, AvroNode>,
    depth: usize,
) -> exn::Result<AvroNode, IoError> {
    if depth > MAX_SCHEMA_DEPTH {
        exn::bail!(IoError::data_corruption(
            "Avro schema nesting exceeds limit"
        ));
    }
    match json {
        JsonValue::String(s) => parse_type_name(s, enclosing_ns, named),
        JsonValue::Array(items) => {
            if items.is_empty() {
                exn::bail!(IoError::data_corruption("Empty Avro union schema"));
            }
            let mut branches = Vec::with_capacity(items.len());
            for item in items {
                branches.push(parse_schema_node(item, enclosing_ns, named, depth + 1)?);
            }
            Ok(AvroNode::Union(branches))
        }
        JsonValue::Object(obj) => {
            let Some(ty) = obj.get("type") else {
                exn::bail!(IoError::data_corruption(
                    "Avro schema object missing 'type' field"
                ));
            };
            let logical_type = obj.get("logicalType").and_then(JsonValue::as_str);
            match ty {
                JsonValue::Array(_) | JsonValue::Object(_) => {
                    parse_schema_node(ty, enclosing_ns, named, depth + 1)
                }
                JsonValue::String(type_name) => match type_name.as_str() {
                    "null" => Ok(AvroNode::Null),
                    "boolean" => Ok(AvroNode::Boolean),
                    "int" => match logical_type {
                        Some("date") => Ok(AvroNode::Date),
                        _ => Ok(AvroNode::Int),
                    },
                    "long" => match logical_type {
                        Some("timestamp-millis") => Ok(AvroNode::TimestampMillis),
                        Some("timestamp-micros") => Ok(AvroNode::TimestampMicros),
                        _ => Ok(AvroNode::Long),
                    },
                    "float" => Ok(AvroNode::Float),
                    "double" => Ok(AvroNode::Double),
                    "bytes" => match logical_type {
                        Some("decimal") => {
                            let (precision, scale) = parse_decimal_attrs(obj);
                            Ok(AvroNode::DecimalBytes { precision, scale })
                        }
                        _ => Ok(AvroNode::Bytes),
                    },
                    "string" => match logical_type {
                        Some("uuid") => Ok(AvroNode::Uuid),
                        _ => Ok(AvroNode::String),
                    },
                    "fixed" => {
                        let size_u64 =
                            obj.get("size").and_then(JsonValue::as_u64).ok_or_else(|| {
                                IoError::data_corruption("Avro fixed schema missing valid 'size'")
                            })?;
                        let size = usize::try_from(size_u64).map_err(|_| {
                            IoError::data_corruption("Avro fixed size exceeds usize")
                        })?;
                        if size > MAX_BLOCK_BYTES {
                            exn::bail!(IoError::data_corruption("Avro fixed size exceeds limit"));
                        }
                        let node = if logical_type == Some("decimal") {
                            let (precision, scale) = parse_decimal_attrs(obj);
                            AvroNode::DecimalFixed {
                                size,
                                precision,
                                scale,
                            }
                        } else {
                            AvroNode::Fixed { size }
                        };
                        register_named(obj, enclosing_ns, &node, named);
                        Ok(node)
                    }
                    "enum" => {
                        let sym_arr = obj
                            .get("symbols")
                            .and_then(JsonValue::as_array)
                            .ok_or_else(|| {
                                IoError::data_corruption("Avro enum schema missing 'symbols'")
                            })?;
                        let mut symbols = Vec::with_capacity(sym_arr.len());
                        for sym in sym_arr {
                            let s = sym.as_str().ok_or_else(|| {
                                IoError::data_corruption("Avro enum symbol is not a string")
                            })?;
                            symbols.push(s.to_owned());
                        }
                        let node = AvroNode::Enum { symbols };
                        register_named(obj, enclosing_ns, &node, named);
                        Ok(node)
                    }
                    "array" => {
                        let items = obj.get("items").ok_or_else(|| {
                            IoError::data_corruption("Avro array schema missing 'items'")
                        })?;
                        let elem = parse_schema_node(items, enclosing_ns, named, depth + 1)?;
                        Ok(AvroNode::Array(Box::new(elem)))
                    }
                    "map" => {
                        let values = obj.get("values").ok_or_else(|| {
                            IoError::data_corruption("Avro map schema missing 'values'")
                        })?;
                        let val = parse_schema_node(values, enclosing_ns, named, depth + 1)?;
                        Ok(AvroNode::Map(Box::new(val)))
                    }
                    "record" => {
                        let explicit_ns = obj.get("namespace").and_then(JsonValue::as_str);
                        let raw_name = obj.get("name").and_then(JsonValue::as_str).unwrap_or("");
                        let fullname = if raw_name.contains('.') {
                            raw_name.to_owned()
                        } else {
                            qualify_name(raw_name, explicit_ns.or(enclosing_ns))
                        };
                        let child_ns = namespace_of(&fullname).or(explicit_ns).or(enclosing_ns);
                        let field_arr = obj
                            .get("fields")
                            .and_then(JsonValue::as_array)
                            .ok_or_else(|| {
                                IoError::data_corruption("Avro record schema missing 'fields'")
                            })?;
                        let mut fields = Vec::with_capacity(field_arr.len());
                        for f in field_arr {
                            let fobj = f.as_object().ok_or_else(|| {
                                IoError::data_corruption("Avro record field is not an object")
                            })?;
                            let fname =
                                fobj.get("name")
                                    .and_then(JsonValue::as_str)
                                    .ok_or_else(|| {
                                        IoError::data_corruption("Avro record field missing 'name'")
                                    })?;
                            let ftype = fobj.get("type").ok_or_else(|| {
                                IoError::data_corruption(format!(
                                    "Avro record field '{fname}' missing 'type'"
                                ))
                            })?;
                            let schema = parse_schema_node(ftype, child_ns, named, depth + 1)?;
                            fields.push(AvroField {
                                name: fname.to_owned(),
                                field_id: fobj
                                    .get("field-id")
                                    .and_then(JsonValue::as_i64)
                                    .and_then(|id| i32::try_from(id).ok()),
                                schema,
                            });
                        }
                        let node = AvroNode::Record { fields };
                        if !raw_name.is_empty() {
                            named.insert(fullname, node.clone());
                            named.insert(raw_name.to_owned(), node.clone());
                        }
                        Ok(node)
                    }
                    other => parse_type_name(other, enclosing_ns, named),
                },
                _ => exn::bail!(IoError::data_corruption("Invalid Avro 'type' value")),
            }
        }
        _ => exn::bail!(IoError::data_corruption(
            "Avro schema must be a string, array, or object"
        )),
    }
}

fn register_named(
    obj: &serde_json::Map<String, JsonValue>,
    enclosing_ns: Option<&str>,
    node: &AvroNode,
    named: &mut HashMap<String, AvroNode>,
) {
    if let Some(raw_name) = obj.get("name").and_then(JsonValue::as_str) {
        let explicit_ns = obj.get("namespace").and_then(JsonValue::as_str);
        let fullname = qualify_name(raw_name, explicit_ns.or(enclosing_ns));
        named.insert(fullname, node.clone());
        named.insert(raw_name.to_owned(), node.clone());
    }
}

fn parse_type_name(
    name: &str,
    enclosing_ns: Option<&str>,
    named: &HashMap<String, AvroNode>,
) -> exn::Result<AvroNode, IoError> {
    match name {
        "null" => Ok(AvroNode::Null),
        "boolean" => Ok(AvroNode::Boolean),
        "int" => Ok(AvroNode::Int),
        "long" => Ok(AvroNode::Long),
        "float" => Ok(AvroNode::Float),
        "double" => Ok(AvroNode::Double),
        "bytes" => Ok(AvroNode::Bytes),
        "string" => Ok(AvroNode::String),
        other => {
            let qualified = qualify_name(other, enclosing_ns);
            named
                .get(&qualified)
                .or_else(|| named.get(other))
                .cloned()
                .ok_or_else(|| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Unknown Avro named type '{other}'"
                    )))
                })
        }
    }
}

// ============================================================================
// Binary encoding primitives (zigzag varint + length-prefixed slices)
// ============================================================================

fn write_varint(out: &mut Vec<u8>, n: i64) {
    let mut u = ((n << 1) ^ (n >> 63)) as u64;
    while u >= 0x80 {
        out.push(((u as u8) & 0x7F) | 0x80);
        u >>= 7;
    }
    out.push(u as u8);
}

fn read_varint(cursor: &mut &[u8]) -> exn::Result<i64, IoError> {
    let mut u: u64 = 0;
    let mut shift = 0u32;
    for _ in 0..10 {
        let (&b, rest) = cursor
            .split_first()
            .ok_or_else(|| IoError::data_corruption("Unexpected EOF reading Avro varint"))?;
        *cursor = rest;
        if shift == 63 && (b & 0xFE) != 0 {
            exn::bail!(IoError::data_corruption("Avro varint overflow"));
        }
        u |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            let signed = ((u >> 1) as i64) ^ (-((u & 1) as i64));
            return Ok(signed);
        }
        shift += 7;
    }
    exn::bail!(IoError::data_corruption("Avro varint exceeded 10 bytes"))
}

fn read_varint_from_reader<R: Read>(r: &mut R) -> exn::Result<Option<i64>, IoError> {
    let mut first = [0u8; 1];
    match r.read(&mut first) {
        Ok(0) => return Ok(None),
        Ok(1) => {}
        Ok(_) => unreachable!(),
        Err(e) => exn::bail!(IoError::data_corruption(format!(
            "I/O error reading Avro block header: {e}"
        ))),
    }
    let mut u = u64::from(first[0] & 0x7F);
    if (first[0] & 0x80) == 0 {
        return Ok(Some(((u >> 1) as i64) ^ (-((u & 1) as i64))));
    }
    let mut shift = 7u32;
    for _ in 1..10 {
        let mut buf = [0u8; 1];
        r.read_exact(&mut buf).map_err(|e| {
            IoError::data_corruption(format!("Unexpected EOF reading Avro varint: {e}"))
        })?;
        let b = buf[0];
        if shift == 63 && (b & 0xFE) != 0 {
            exn::bail!(IoError::data_corruption("Avro varint overflow"));
        }
        u |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            return Ok(Some(((u >> 1) as i64) ^ (-((u & 1) as i64))));
        }
        shift += 7;
    }
    exn::bail!(IoError::data_corruption("Avro varint exceeded 10 bytes"))
}

fn read_exact_slice<'a>(cursor: &mut &'a [u8], len: usize) -> exn::Result<&'a [u8], IoError> {
    if cursor.len() < len {
        exn::bail!(IoError::data_corruption(format!(
            "Unexpected EOF reading Avro bytes: wanted {len}, have {}",
            cursor.len()
        )));
    }
    let (head, tail) = cursor.split_at(len);
    *cursor = tail;
    Ok(head)
}

fn read_len(cursor: &mut &[u8], max_len: usize) -> exn::Result<usize, IoError> {
    let raw = read_varint(cursor)?;
    if raw < 0 {
        exn::bail!(IoError::data_corruption(format!(
            "Negative Avro length {raw}"
        )));
    }
    let len =
        usize::try_from(raw).map_err(|_| IoError::data_corruption("Avro length exceeds usize"))?;
    if len > max_len {
        exn::bail!(IoError::data_corruption(format!(
            "Avro length {len} exceeds maximum {max_len}"
        )));
    }
    Ok(len)
}

fn write_bytes_prefixed(out: &mut Vec<u8>, bytes: &[u8]) -> exn::Result<(), IoError> {
    let len = i64::try_from(bytes.len())
        .map_err(|_| IoError::data_corruption("Avro bytes length exceeds i64"))?;
    write_varint(out, len);
    out.extend_from_slice(bytes);
    Ok(())
}

// ============================================================================
// Datum encoding / decoding
// ============================================================================

fn encode_datum(
    schema: &AvroNode,
    value: &AvroValue,
    out: &mut Vec<u8>,
    depth: usize,
) -> exn::Result<(), IoError> {
    if depth > MAX_SCHEMA_DEPTH {
        exn::bail!(IoError::data_corruption("Avro datum nesting exceeds limit"));
    }
    match (schema, value) {
        (AvroNode::Null, AvroValue::Null) => Ok(()),
        (AvroNode::Boolean, AvroValue::Boolean(b)) => {
            out.push(u8::from(*b));
            Ok(())
        }
        (AvroNode::Int, AvroValue::Int(v))
        | (AvroNode::Date, AvroValue::Date(v) | AvroValue::Int(v)) => {
            write_varint(out, i64::from(*v));
            Ok(())
        }
        (AvroNode::Long, AvroValue::Long(v))
        | (AvroNode::TimestampMillis, AvroValue::TimestampMillis(v) | AvroValue::Long(v))
        | (AvroNode::TimestampMicros, AvroValue::TimestampMicros(v) | AvroValue::Long(v)) => {
            write_varint(out, *v);
            Ok(())
        }
        (AvroNode::Long, AvroValue::Int(v)) => {
            write_varint(out, i64::from(*v));
            Ok(())
        }
        (AvroNode::Float, AvroValue::Float(v)) => {
            out.extend_from_slice(&v.to_le_bytes());
            Ok(())
        }
        (AvroNode::Float, AvroValue::Int(v)) => {
            out.extend_from_slice(&(*v as f32).to_le_bytes());
            Ok(())
        }
        (AvroNode::Double, AvroValue::Double(v)) => {
            out.extend_from_slice(&v.to_le_bytes());
            Ok(())
        }
        (AvroNode::Double, AvroValue::Float(v)) => {
            out.extend_from_slice(&f64::from(*v).to_le_bytes());
            Ok(())
        }
        (AvroNode::Double, AvroValue::Int(v)) => {
            out.extend_from_slice(&f64::from(*v).to_le_bytes());
            Ok(())
        }
        (AvroNode::Double, AvroValue::Long(v)) => {
            out.extend_from_slice(&(*v as f64).to_le_bytes());
            Ok(())
        }
        (AvroNode::Bytes, AvroValue::Bytes(b))
        | (AvroNode::DecimalBytes { .. }, AvroValue::Decimal(b) | AvroValue::Bytes(b)) => {
            write_bytes_prefixed(out, b)
        }
        (AvroNode::String | AvroNode::Uuid, AvroValue::String(s)) => {
            write_bytes_prefixed(out, s.as_bytes())
        }
        (AvroNode::Fixed { size }, AvroValue::Fixed(_, b) | AvroValue::Bytes(b)) => {
            if b.len() != *size {
                exn::bail!(IoError::data_corruption(format!(
                    "Avro fixed value length {} != schema size {size}",
                    b.len()
                )));
            }
            out.extend_from_slice(b);
            Ok(())
        }
        (AvroNode::DecimalFixed { size, .. }, AvroValue::Decimal(b) | AvroValue::Bytes(b)) => {
            if b.len() > *size {
                exn::bail!(IoError::data_corruption(format!(
                    "Avro decimal bytes {} exceed fixed size {size}",
                    b.len()
                )));
            }
            let pad = if b.first().is_some_and(|&msb| (msb & 0x80) != 0) {
                0xFF
            } else {
                0x00
            };
            for _ in 0..(*size - b.len()) {
                out.push(pad);
            }
            out.extend_from_slice(b);
            Ok(())
        }
        (AvroNode::Enum { symbols }, AvroValue::Enum(idx, _)) => {
            let u = usize::try_from(*idx)
                .map_err(|_| IoError::data_corruption("Negative Avro enum index"))?;
            if u >= symbols.len() {
                exn::bail!(IoError::data_corruption("Avro enum index out of range"));
            }
            write_varint(out, i64::from(*idx));
            Ok(())
        }
        (AvroNode::Enum { symbols }, AvroValue::String(sym)) => {
            let idx = symbols
                .iter()
                .position(|s| s == sym)
                .ok_or_else(|| IoError::data_corruption(format!("Unknown Avro enum '{sym}'")))?;
            write_varint(out, idx as i64);
            Ok(())
        }
        (AvroNode::Array(elem_schema), AvroValue::Array(items)) => {
            if !items.is_empty() {
                write_varint(out, items.len() as i64);
                for item in items {
                    encode_datum(elem_schema, item, out, depth + 1)?;
                }
            }
            write_varint(out, 0);
            Ok(())
        }
        (AvroNode::Map(val_schema), AvroValue::Map(entries)) => {
            if !entries.is_empty() {
                write_varint(out, entries.len() as i64);
                for (k, v) in entries {
                    write_bytes_prefixed(out, k.as_bytes())?;
                    encode_datum(val_schema, v, out, depth + 1)?;
                }
            }
            write_varint(out, 0);
            Ok(())
        }
        (AvroNode::Union(branches), AvroValue::Union(idx, inner)) => {
            let branch = branches.get(*idx as usize).ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Avro union branch index {idx} out of range ({})",
                    branches.len()
                ))
            })?;
            write_varint(out, i64::from(*idx));
            encode_datum(branch, inner, out, depth + 1)
        }
        (AvroNode::Record { fields }, AvroValue::Record(values)) => {
            for (pos, field) in fields.iter().enumerate() {
                let matched = values
                    .get(pos)
                    .filter(|(k, _)| k == &field.name)
                    .map(|(_, v)| v)
                    .or_else(|| {
                        values
                            .iter()
                            .find(|(k, _)| k == &field.name)
                            .map(|(_, v)| v)
                    });
                let Some(val) = matched else {
                    exn::bail!(IoError::data_corruption(format!(
                        "Avro record missing field '{}'",
                        field.name
                    )));
                };
                encode_datum(&field.schema, val, out, depth + 1)?;
            }
            Ok(())
        }
        (schema_node, val) => exn::bail!(IoError::data_corruption(format!(
            "Avro value {val:?} does not match schema {schema_node:?}"
        ))),
    }
}

struct DecodeBudget {
    remaining: usize,
}

impl DecodeBudget {
    fn new(limit: usize) -> Self {
        Self { remaining: limit }
    }

    fn charge(&mut self, bytes: usize) -> exn::Result<(), IoError> {
        if bytes > self.remaining {
            exn::bail!(IoError::data_corruption(
                "Avro decoded datum exceeds memory budget"
            ));
        }
        self.remaining -= bytes;
        Ok(())
    }
}

fn parse_decimal_attrs(obj: &serde_json::Map<String, JsonValue>) -> (Option<u8>, Option<i8>) {
    let precision = obj
        .get("precision")
        .and_then(JsonValue::as_u64)
        .and_then(|p| u8::try_from(p).ok());
    let scale = match obj.get("scale") {
        Some(v) => v.as_i64().and_then(|s| i8::try_from(s).ok()),
        // Per Avro 1.11 spec, decimal logicalType scale defaults to 0 when omitted.
        None => precision.map(|_| 0),
    };
    (precision, scale)
}

fn decode_datum(
    schema: &AvroNode,
    cursor: &mut &[u8],
    depth: usize,
    budget: &mut DecodeBudget,
) -> exn::Result<AvroValue, IoError> {
    if depth > MAX_SCHEMA_DEPTH {
        exn::bail!(IoError::data_corruption("Avro datum nesting exceeds limit"));
    }
    budget.charge(std::mem::size_of::<AvroValue>())?;
    match schema {
        AvroNode::Null => Ok(AvroValue::Null),
        AvroNode::Boolean => {
            let b = read_exact_slice(cursor, 1)?[0];
            match b {
                0 => Ok(AvroValue::Boolean(false)),
                1 => Ok(AvroValue::Boolean(true)),
                other => exn::bail!(IoError::data_corruption(format!(
                    "Invalid Avro boolean byte {other}"
                ))),
            }
        }
        AvroNode::Int | AvroNode::Date => {
            let raw = read_varint(cursor)?;
            let v = i32::try_from(raw)
                .map_err(|_| IoError::data_corruption("Avro int value out of i32 range"))?;
            Ok(if matches!(schema, AvroNode::Date) {
                AvroValue::Date(v)
            } else {
                AvroValue::Int(v)
            })
        }
        AvroNode::Long => Ok(AvroValue::Long(read_varint(cursor)?)),
        AvroNode::TimestampMillis => Ok(AvroValue::TimestampMillis(read_varint(cursor)?)),
        AvroNode::TimestampMicros => Ok(AvroValue::TimestampMicros(read_varint(cursor)?)),
        AvroNode::Float => {
            let bytes: [u8; 4] = read_exact_slice(cursor, 4)?.try_into().unwrap();
            Ok(AvroValue::Float(f32::from_le_bytes(bytes)))
        }
        AvroNode::Double => {
            let bytes: [u8; 8] = read_exact_slice(cursor, 8)?.try_into().unwrap();
            Ok(AvroValue::Double(f64::from_le_bytes(bytes)))
        }
        AvroNode::Bytes | AvroNode::DecimalBytes { .. } => {
            let len = read_len(cursor, MAX_BLOCK_BYTES)?;
            budget.charge(len)?;
            let slice = read_exact_slice(cursor, len)?;
            Ok(if matches!(schema, AvroNode::DecimalBytes { .. }) {
                AvroValue::Decimal(slice.to_vec())
            } else {
                AvroValue::Bytes(slice.to_vec())
            })
        }
        AvroNode::String | AvroNode::Uuid => {
            let len = read_len(cursor, MAX_BLOCK_BYTES)?;
            budget.charge(len)?;
            let slice = read_exact_slice(cursor, len)?;
            let s = std::str::from_utf8(slice).map_err(|e| {
                IoError::data_corruption(format!("Invalid UTF-8 in Avro string: {e}"))
            })?;
            Ok(AvroValue::String(s.to_owned()))
        }
        AvroNode::Fixed { size } => {
            budget.charge(*size)?;
            let slice = read_exact_slice(cursor, *size)?;
            Ok(AvroValue::Fixed(*size, slice.to_vec()))
        }
        AvroNode::DecimalFixed { size, .. } => {
            budget.charge(*size)?;
            let slice = read_exact_slice(cursor, *size)?;
            Ok(AvroValue::Decimal(slice.to_vec()))
        }
        AvroNode::Enum { symbols } => {
            let raw = read_varint(cursor)?;
            let idx = usize::try_from(raw)
                .map_err(|_| IoError::data_corruption("Negative Avro enum index"))?;
            let sym = symbols.get(idx).ok_or_else(|| {
                IoError::data_corruption(format!("Avro enum index {idx} out of range"))
            })?;
            budget.charge(sym.len())?;
            Ok(AvroValue::Enum(idx as i32, sym.clone()))
        }
        AvroNode::Array(elem_schema) => {
            let mut items = Vec::new();
            loop {
                let block_count = read_varint(cursor)?;
                if block_count == 0 {
                    break;
                }
                let count = if block_count < 0 {
                    let _block_bytes = read_len(cursor, MAX_BLOCK_BYTES)?;
                    block_count
                        .checked_neg()
                        .ok_or_else(|| IoError::data_corruption("Avro array count overflow"))?
                } else {
                    block_count
                };
                let count = usize::try_from(count)
                    .map_err(|_| IoError::data_corruption("Avro array count exceeds usize"))?;
                if items.len().saturating_add(count) > MAX_ITEMS_PER_CONTAINER {
                    exn::bail!(IoError::data_corruption(
                        "Avro array length exceeds safety bound"
                    ));
                }
                items.reserve(count.min(4096).min(cursor.len().max(1)));
                for _ in 0..count {
                    let before = cursor.len();
                    items.push(decode_datum(elem_schema, cursor, depth + 1, budget)?);
                    if count > 1 && cursor.len() == before {
                        exn::bail!(IoError::data_corruption(
                            "Avro array element consumed zero wire bytes"
                        ));
                    }
                }
            }
            Ok(AvroValue::Array(items))
        }
        AvroNode::Map(val_schema) => {
            let mut map = HashMap::new();
            loop {
                let block_count = read_varint(cursor)?;
                if block_count == 0 {
                    break;
                }
                let count = if block_count < 0 {
                    let _block_bytes = read_len(cursor, MAX_BLOCK_BYTES)?;
                    block_count
                        .checked_neg()
                        .ok_or_else(|| IoError::data_corruption("Avro map count overflow"))?
                } else {
                    block_count
                };
                let count = usize::try_from(count)
                    .map_err(|_| IoError::data_corruption("Avro map count exceeds usize"))?;
                if map.len().saturating_add(count) > MAX_ITEMS_PER_CONTAINER {
                    exn::bail!(IoError::data_corruption(
                        "Avro map length exceeds safety bound"
                    ));
                }
                for _ in 0..count {
                    let klen = read_len(cursor, MAX_BLOCK_BYTES)?;
                    budget.charge(klen.saturating_add(std::mem::size_of::<String>()))?;
                    let kbytes = read_exact_slice(cursor, klen)?;
                    let key = std::str::from_utf8(kbytes)
                        .map_err(|e| {
                            IoError::data_corruption(format!("Invalid UTF-8 in Avro map key: {e}"))
                        })?
                        .to_owned();
                    let val = decode_datum(val_schema, cursor, depth + 1, budget)?;
                    map.insert(key, val);
                }
            }
            Ok(AvroValue::Map(map))
        }
        AvroNode::Union(branches) => {
            let raw = read_varint(cursor)?;
            let idx = usize::try_from(raw)
                .map_err(|_| IoError::data_corruption("Negative Avro union index"))?;
            let branch = branches.get(idx).ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Avro union index {idx} out of range ({})",
                    branches.len()
                ))
            })?;
            let inner = decode_datum(branch, cursor, depth + 1, budget)?;
            Ok(AvroValue::Union(idx as u32, Box::new(inner)))
        }
        AvroNode::Record { fields } => {
            budget.charge(
                fields
                    .len()
                    .saturating_mul(std::mem::size_of::<(String, AvroValue)>()),
            )?;
            let mut out = Vec::with_capacity(fields.len());
            for field in fields {
                budget.charge(field.name.len())?;
                let val = decode_datum(&field.schema, cursor, depth + 1, budget)?;
                out.push((field.name.clone(), val));
            }
            Ok(AvroValue::Record(out))
        }
    }
}

// ============================================================================
// Block compression / decompression
// ============================================================================

fn compress_block(codec: AvroCodec, raw: &[u8]) -> exn::Result<Vec<u8>, IoError> {
    match codec {
        AvroCodec::Null => Ok(raw.to_vec()),
        AvroCodec::Deflate => {
            let mut enc = DeflateEncoder::new(Vec::new(), Compression::default());
            enc.write_all(raw).map_err(|e| {
                IoError::data_corruption(format!("Avro deflate encode failed: {e}"))
            })?;
            enc.finish().map_err(|e| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Avro deflate finish failed: {e}"
                )))
            })
        }
        AvroCodec::Snappy => {
            let mut compressed = snap::raw::Encoder::new()
                .compress_vec(raw)
                .map_err(|e| IoError::data_corruption(format!("Avro snappy encode failed: {e}")))?;
            let crc = crc32fast::hash(raw);
            compressed.extend_from_slice(&crc.to_be_bytes());
            Ok(compressed)
        }
        AvroCodec::Zstandard => zstd::stream::encode_all(raw, 3).map_err(|e| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Avro zstd encode failed: {e}"
            )))
        }),
    }
}

fn decompress_block(codec: AvroCodec, compressed: &[u8]) -> exn::Result<Vec<u8>, IoError> {
    match codec {
        AvroCodec::Null => Ok(compressed.to_vec()),
        AvroCodec::Deflate => {
            let mut dec = DeflateDecoder::new(compressed).take((MAX_BLOCK_BYTES + 1) as u64);
            let mut out = Vec::new();
            dec.read_to_end(&mut out).map_err(|e| {
                IoError::data_corruption(format!("Avro deflate decode failed: {e}"))
            })?;
            if out.len() > MAX_BLOCK_BYTES {
                exn::bail!(IoError::data_corruption(
                    "Decompressed Avro deflate block exceeds size limit"
                ));
            }
            Ok(out)
        }
        AvroCodec::Snappy => {
            if compressed.len() < 4 {
                exn::bail!(IoError::data_corruption(
                    "Avro snappy block shorter than 4-byte CRC32 trailer"
                ));
            }
            let (payload, crc_bytes) = compressed.split_at(compressed.len() - 4);
            let expected_crc = u32::from_be_bytes(crc_bytes.try_into().unwrap());
            let expected_len = snap::raw::decompress_len(payload).map_err(|e| {
                IoError::data_corruption(format!("Invalid Avro snappy header: {e}"))
            })?;
            if expected_len > MAX_BLOCK_BYTES {
                exn::bail!(IoError::data_corruption(
                    "Decompressed Avro snappy block exceeds size limit"
                ));
            }
            let out = snap::raw::Decoder::new()
                .decompress_vec(payload)
                .map_err(|e| IoError::data_corruption(format!("Avro snappy decode failed: {e}")))?;
            let actual_crc = crc32fast::hash(&out);
            if actual_crc != expected_crc {
                exn::bail!(IoError::data_corruption(format!(
                    "Avro snappy CRC32 mismatch: expected {expected_crc:#010x}, got {actual_crc:#010x}"
                )));
            }
            Ok(out)
        }
        AvroCodec::Zstandard => {
            let dec = zstd::stream::read::Decoder::new(compressed)
                .map_err(|e| IoError::data_corruption(format!("Avro zstd init failed: {e}")))?;
            let mut out = Vec::new();
            dec.take((MAX_BLOCK_BYTES + 1) as u64)
                .read_to_end(&mut out)
                .map_err(|e| IoError::data_corruption(format!("Avro zstd decode failed: {e}")))?;
            if out.len() > MAX_BLOCK_BYTES {
                exn::bail!(IoError::data_corruption(
                    "Decompressed Avro zstd block exceeds size limit"
                ));
            }
            Ok(out)
        }
    }
}

// ============================================================================
// Object Container File Writer & Reader
// ============================================================================

pub(crate) struct AvroWriter<'a> {
    schema: &'a AvroSchema,
    codec: AvroCodec,
    user_metadata: BTreeMap<String, Vec<u8>>,
    records_buf: Vec<u8>,
    record_count: usize,
}

impl<'a> AvroWriter<'a> {
    #[cfg(test)]
    pub(crate) fn new(schema: &'a AvroSchema) -> Self {
        Self::with_codec(schema, AvroCodec::Null)
    }

    pub(crate) fn with_codec(schema: &'a AvroSchema, codec: AvroCodec) -> Self {
        Self {
            schema,
            codec,
            user_metadata: BTreeMap::new(),
            records_buf: Vec::new(),
            record_count: 0,
        }
    }

    pub(crate) fn add_user_metadata(&mut self, key: String, value: impl Into<Vec<u8>>) {
        self.user_metadata.insert(key, value.into());
    }

    pub(crate) fn append_value(&mut self, value: AvroValue) -> exn::Result<(), IoError> {
        encode_datum(&self.schema.root, &value, &mut self.records_buf, 0)?;
        self.record_count += 1;
        Ok(())
    }

    pub(crate) fn into_inner(self) -> exn::Result<Vec<u8>, IoError> {
        let mut sync = [0u8; SYNC_MARKER_LEN];
        aws_lc_rs::rand::fill(&mut sync)
            .map_err(|_| IoError::data_corruption("Failed to generate Avro OCF sync marker"))?;

        let mut out = Vec::with_capacity(self.schema.raw_json.len() + self.records_buf.len() + 128);
        out.extend_from_slice(&OCF_MAGIC);

        // Header metadata map: avro.schema + avro.codec + user metadata
        let mut meta_entries: Vec<(&str, &[u8])> = Vec::with_capacity(self.user_metadata.len() + 2);
        meta_entries.push(("avro.schema", self.schema.raw_json.as_bytes()));
        meta_entries.push(("avro.codec", self.codec.as_str().as_bytes()));
        for (k, v) in &self.user_metadata {
            if k != "avro.schema" && k != "avro.codec" {
                meta_entries.push((k.as_str(), v.as_slice()));
            }
        }
        write_varint(&mut out, meta_entries.len() as i64);
        for (k, v) in meta_entries {
            write_bytes_prefixed(&mut out, k.as_bytes())?;
            write_bytes_prefixed(&mut out, v)?;
        }
        write_varint(&mut out, 0);
        out.extend_from_slice(&sync);

        if self.record_count > 0 {
            let compressed = compress_block(self.codec, &self.records_buf)?;
            write_varint(&mut out, self.record_count as i64);
            write_varint(&mut out, compressed.len() as i64);
            out.extend_from_slice(&compressed);
            out.extend_from_slice(&sync);
        }

        Ok(out)
    }
}

pub(crate) struct AvroReader<R: Read> {
    reader: R,
    schema: AvroSchema,
    codec: AvroCodec,
    sync_marker: [u8; SYNC_MARKER_LEN],
    user_metadata: BTreeMap<String, Vec<u8>>,
    block_buf: Vec<u8>,
    block_pos: usize,
    block_remaining: usize,
    eof: bool,
}

impl<R: Read> AvroReader<R> {
    pub(crate) fn new(mut reader: R) -> exn::Result<Self, IoError> {
        let mut magic = [0u8; 4];
        reader
            .read_exact(&mut magic)
            .map_err(|e| IoError::data_corruption(format!("Failed reading Avro OCF magic: {e}")))?;
        if magic != OCF_MAGIC {
            exn::bail!(IoError::data_corruption(
                "Invalid Avro OCF header magic (expected 'Obj\\x01')"
            ));
        }

        let mut user_metadata = BTreeMap::new();
        let mut schema_json: Option<String> = None;
        let mut codec = AvroCodec::Null;
        let mut total_header_meta_bytes = 0usize;

        loop {
            let block_count = read_varint_from_reader(&mut reader)?.ok_or_else(|| {
                IoError::data_corruption("Unexpected EOF in Avro OCF header metadata")
            })?;
            if block_count == 0 {
                break;
            }
            let count = if block_count < 0 {
                let _block_bytes = read_varint_from_reader(&mut reader)?.ok_or_else(|| {
                    IoError::data_corruption("Unexpected EOF in Avro OCF metadata byte length")
                })?;
                block_count
                    .checked_neg()
                    .ok_or_else(|| IoError::data_corruption("Avro OCF metadata count overflow"))?
            } else {
                block_count
            };
            let count = usize::try_from(count)
                .map_err(|_| IoError::data_corruption("Avro OCF metadata count exceeds usize"))?;
            if user_metadata.len().saturating_add(count) > MAX_HEADER_META_ENTRIES {
                exn::bail!(IoError::data_corruption(
                    "Avro OCF header metadata entries exceed limit"
                ));
            }
            for _ in 0..count {
                let remaining_meta =
                    MAX_TOTAL_HEADER_META_BYTES.saturating_sub(total_header_meta_bytes);
                let key_bytes =
                    read_prefixed_from_reader(&mut reader, remaining_meta.min(1024 * 1024))?;
                total_header_meta_bytes = total_header_meta_bytes.saturating_add(key_bytes.len());
                let key = String::from_utf8(key_bytes).map_err(|e| {
                    IoError::data_corruption(format!("Invalid UTF-8 in Avro metadata key: {e}"))
                })?;
                let remaining_meta =
                    MAX_TOTAL_HEADER_META_BYTES.saturating_sub(total_header_meta_bytes);
                let val_bytes = read_prefixed_from_reader(&mut reader, remaining_meta)?;
                total_header_meta_bytes = total_header_meta_bytes.saturating_add(val_bytes.len());
                if key == "avro.schema" {
                    let s = String::from_utf8(val_bytes).map_err(|e| {
                        IoError::data_corruption(format!("Invalid UTF-8 in avro.schema: {e}"))
                    })?;
                    schema_json = Some(s);
                } else if key == "avro.codec" {
                    let c = std::str::from_utf8(&val_bytes).map_err(|e| {
                        IoError::data_corruption(format!("Invalid UTF-8 in avro.codec: {e}"))
                    })?;
                    codec = AvroCodec::from_name(c)?;
                } else {
                    user_metadata.insert(key, val_bytes);
                }
            }
        }

        let mut sync_marker = [0u8; SYNC_MARKER_LEN];
        reader.read_exact(&mut sync_marker).map_err(|e| {
            IoError::data_corruption(format!("Failed reading Avro OCF sync marker: {e}"))
        })?;

        let raw_schema = schema_json
            .ok_or_else(|| IoError::data_corruption("Avro OCF header missing 'avro.schema'"))?;
        let schema = AvroSchema::parse_str(&raw_schema)?;

        Ok(Self {
            reader,
            schema,
            codec,
            sync_marker,
            user_metadata,
            block_buf: Vec::new(),
            block_pos: 0,
            block_remaining: 0,
            eof: false,
        })
    }

    pub(crate) fn user_metadata(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.user_metadata
    }

    pub(crate) fn record_fields(&self, path: &[&str]) -> Option<&[AvroField]> {
        let mut node = &self.schema.root;
        let mut path = path.iter();
        loop {
            match node {
                AvroNode::Union(branches) => {
                    node = branches
                        .iter()
                        .find(|b| matches!(b, AvroNode::Record { .. }))?;
                }
                AvroNode::Record { fields } => {
                    let Some(name) = path.next() else {
                        return Some(fields);
                    };
                    node = &fields.iter().find(|f| f.name == *name)?.schema;
                }
                _ => return None,
            }
        }
    }

    fn load_next_block(&mut self) -> exn::Result<bool, IoError> {
        loop {
            let Some(raw_count) = read_varint_from_reader(&mut self.reader)? else {
                self.eof = true;
                return Ok(false);
            };
            if raw_count < 0 {
                exn::bail!(IoError::data_corruption(format!(
                    "Negative Avro block object count {raw_count}"
                )));
            }
            let count = usize::try_from(raw_count)
                .map_err(|_| IoError::data_corruption("Avro block object count exceeds usize"))?;
            let raw_len = read_varint_from_reader(&mut self.reader)?.ok_or_else(|| {
                IoError::data_corruption("Unexpected EOF reading Avro block byte length")
            })?;
            if raw_len < 0 {
                exn::bail!(IoError::data_corruption(format!(
                    "Negative Avro block byte length {raw_len}"
                )));
            }
            let byte_len = usize::try_from(raw_len)
                .map_err(|_| IoError::data_corruption("Avro block byte length exceeds usize"))?;
            if byte_len > MAX_BLOCK_BYTES {
                exn::bail!(IoError::data_corruption(format!(
                    "Avro block byte length {byte_len} exceeds limit {MAX_BLOCK_BYTES}"
                )));
            }
            let compressed =
                read_exact_bounded(&mut self.reader, byte_len, "Truncated Avro data block")?;
            let mut sync = [0u8; SYNC_MARKER_LEN];
            self.reader.read_exact(&mut sync).map_err(|e| {
                IoError::data_corruption(format!("Truncated Avro block sync marker: {e}"))
            })?;
            if sync != self.sync_marker {
                exn::bail!(IoError::data_corruption(
                    "Avro OCF block sync marker mismatch"
                ));
            }
            if count == 0 {
                if byte_len != 0 {
                    exn::bail!(IoError::data_corruption(
                        "Avro OCF zero-count block has trailing bytes"
                    ));
                }
                continue;
            }
            self.block_buf = decompress_block(self.codec, &compressed)?;
            if self.block_buf.is_empty() {
                exn::bail!(IoError::data_corruption(
                    "Avro OCF block has non-zero record count with empty payload"
                ));
            }
            self.block_pos = 0;
            self.block_remaining = count;
            return Ok(true);
        }
    }
}

fn read_exact_bounded<R: Read>(
    r: &mut R,
    len: usize,
    err_label: &str,
) -> exn::Result<Vec<u8>, IoError> {
    let mut buf = Vec::with_capacity(len.min(64 * 1024));
    r.take(len as u64)
        .read_to_end(&mut buf)
        .map_err(|e| IoError::data_corruption(format!("{err_label}: {e}")))?;
    if buf.len() != len {
        exn::bail!(IoError::data_corruption(format!(
            "{err_label}: expected {len} bytes, got {}",
            buf.len()
        )));
    }
    Ok(buf)
}

fn read_prefixed_from_reader<R: Read>(r: &mut R, max_len: usize) -> exn::Result<Vec<u8>, IoError> {
    let raw = read_varint_from_reader(r)?
        .ok_or_else(|| IoError::data_corruption("Unexpected EOF reading Avro length"))?;
    if raw < 0 {
        exn::bail!(IoError::data_corruption(format!(
            "Negative Avro length {raw}"
        )));
    }
    let len =
        usize::try_from(raw).map_err(|_| IoError::data_corruption("Avro length exceeds usize"))?;
    if len > max_len {
        exn::bail!(IoError::data_corruption(format!(
            "Avro field length {len} exceeds maximum {max_len}"
        )));
    }
    read_exact_bounded(r, len, "Unexpected EOF reading Avro field bytes")
}

impl<R: Read> Iterator for AvroReader<R> {
    type Item = exn::Result<AvroValue, IoError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.eof {
            return None;
        }
        if self.block_remaining == 0 {
            match self.load_next_block() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => {
                    self.eof = true;
                    return Some(Err(e));
                }
            }
        }
        let mut cursor = &self.block_buf[self.block_pos..];
        let start_len = cursor.len();
        let mut budget = DecodeBudget::new(MAX_DECODED_BYTES_PER_RECORD);
        match decode_datum(&self.schema.root, &mut cursor, 0, &mut budget) {
            Ok(val) => {
                let consumed = start_len - cursor.len();
                if consumed == 0 && self.block_remaining > 1 {
                    self.eof = true;
                    return Some(Err(exn::Exn::new(IoError::data_corruption(
                        "Avro OCF root record consumed zero wire bytes",
                    ))));
                }
                self.block_pos += consumed;
                self.block_remaining -= 1;
                if self.block_remaining == 0 && self.block_pos != self.block_buf.len() {
                    self.eof = true;
                    return Some(Err(exn::Exn::new(IoError::data_corruption(
                        "Trailing unconsumed bytes in Avro OCF block",
                    ))));
                }
                Some(Ok(val))
            }
            Err(e) => {
                self.eof = true;
                Some(Err(e))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_all_codecs_and_types() {
        let schema = AvroSchema::parse_str(
            r#"{
                "type": "record",
                "name": "sample",
                "fields": [
                    {"name": "b", "type": "boolean"},
                    {"name": "i", "type": "int"},
                    {"name": "d", "type": {"type": "int", "logicalType": "date"}},
                    {"name": "l", "type": "long"},
                    {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-micros"}},
                    {"name": "f", "type": "float"},
                    {"name": "g", "type": "double"},
                    {"name": "s", "type": "string"},
                    {"name": "raw", "type": "bytes"},
                    {"name": "dec", "type": {"type": "fixed", "name": "dec8", "size": 8, "logicalType": "decimal", "precision": 18, "scale": 2}},
                    {"name": "opt", "type": ["null", "long"]},
                    {"name": "arr", "type": {"type": "array", "items": "int"}},
                    {"name": "map", "type": {"type": "map", "values": "long"}}
                ]
            }"#,
        )
        .unwrap();

        let mut map = HashMap::new();
        map.insert("a".to_owned(), AvroValue::Long(-42));
        map.insert("b".to_owned(), AvroValue::Long(i64::MAX));

        let record = AvroValue::Record(vec![
            ("b".into(), AvroValue::Boolean(true)),
            ("i".into(), AvroValue::Int(-123_456)),
            ("d".into(), AvroValue::Date(19_800)),
            ("l".into(), AvroValue::Long(i64::MIN)),
            (
                "ts".into(),
                AvroValue::TimestampMicros(1_700_000_000_000_000),
            ),
            ("f".into(), AvroValue::Float(1.5)),
            ("g".into(), AvroValue::Double(-3.25)),
            ("s".into(), AvroValue::String("hello-goose".into())),
            ("raw".into(), AvroValue::Bytes(vec![0, 1, 2, 255])),
            ("dec".into(), AvroValue::Decimal(vec![0xFF, 0x9C])),
            (
                "opt".into(),
                AvroValue::Union(1, Box::new(AvroValue::Long(7))),
            ),
            (
                "arr".into(),
                AvroValue::Array(vec![AvroValue::Int(1), AvroValue::Int(-2)]),
            ),
            ("map".into(), AvroValue::Map(map.clone())),
        ]);

        for codec in [
            AvroCodec::Null,
            AvroCodec::Deflate,
            AvroCodec::Snappy,
            AvroCodec::Zstandard,
        ] {
            let mut w = AvroWriter::with_codec(&schema, codec);
            w.add_user_metadata("format-version".into(), b"2".to_vec());
            w.append_value(record.clone()).unwrap();
            let bytes = w.into_inner().unwrap();

            let r = AvroReader::new(std::io::Cursor::new(bytes)).unwrap();
            assert_eq!(
                r.user_metadata().get("format-version").map(Vec::as_slice),
                Some(&b"2"[..])
            );
            let rows: Vec<_> = r.collect::<Result<_, _>>().unwrap();
            assert_eq!(rows.len(), 1);
            let AvroValue::Record(fields) = &rows[0] else {
                panic!("expected record");
            };
            assert_eq!(fields[0].1, AvroValue::Boolean(true));
            assert_eq!(fields[1].1, AvroValue::Int(-123_456));
            assert_eq!(fields[2].1, AvroValue::Date(19_800));
            assert_eq!(fields[3].1, AvroValue::Long(i64::MIN));
            assert_eq!(
                fields[9].1,
                AvroValue::Decimal(vec![0xFF; 7].into_iter().chain([0x9C]).collect())
            );
            assert_eq!(fields[12].1, AvroValue::Map(map.clone()));
        }
    }

    #[test]
    fn corrupt_magic_and_sync_rejected_without_panic() {
        assert!(AvroReader::new(std::io::Cursor::new(b"BAD!")).is_err());

        let schema = AvroSchema::parse_str(
            r#"{"type":"record","name":"r","fields":[{"name":"x","type":"int"}]}"#,
        )
        .unwrap();
        let mut w = AvroWriter::new(&schema);
        w.append_value(AvroValue::Record(vec![("x".into(), AvroValue::Int(1))]))
            .unwrap();
        let mut bytes = w.into_inner().unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF; // corrupt trailing sync marker
        let mut r = AvroReader::new(std::io::Cursor::new(bytes)).unwrap();
        assert!(r.next().unwrap().is_err());
    }
}
