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

use goose_common::hash::TableMap;
use goose_ir::AggFunc;
use goose_ir::SortExpr;
use goose_types::DataType;
use goose_types::types::canonical_f64_bits;
use goose_value::ScalarValue;
use goose_value::VariantBuilderExt;
use goose_variant::VariantBuilder;

use super::extended::value_bytes;
use crate::distributed::protocol::BufReader;
use crate::distributed::protocol::BufWriter;
use crate::distributed::protocol::decode_scalar;
use crate::distributed::protocol::encode_scalar;
use crate::error::ExecError;
use crate::operators::sort::compare_scalars_with_sort;

// Find the first cumulative fraction at least as large as the requested quantile.
// Multiplication followed by ceil can round an exact CDF boundary into the next row.
pub(super) fn discrete_index(count: usize, quantile: f64) -> usize {
    debug_assert!(count > 0 && (0.0..=1.0).contains(&quantile));
    let mut low = 0;
    let mut high = count - 1;
    while low < high {
        let mid = low + (high - low) / 2;
        if ((mid + 1) as f64 / count as f64) < quantile {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    low
}

#[inline]
fn cmp_f64_ordered(a: f64, b: f64, asc: bool) -> Ordering {
    let base = match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    };
    let ordered = if asc { base } else { base.reverse() };
    ordered.then_with(|| a.total_cmp(&b))
}

#[inline]
fn compare_canonical_tie(a: &ScalarValue, b: &ScalarValue) -> Ordering {
    a.cmp(b).then_with(|| match (a, b) {
        (ScalarValue::Variant(a), ScalarValue::Variant(b)) => a.as_bytes().cmp(b.as_bytes()),
        (ScalarValue::Decimal128(a, p, s), ScalarValue::Decimal128(b, q, t)) => {
            (p, s, a).cmp(&(q, t, b))
        }
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => a.total_cmp(b),
        (ScalarValue::Float32(a), ScalarValue::Float32(b)) => a.total_cmp(b),
        _ => Ordering::Equal,
    })
}

#[inline]
fn compare_ordered_scalar(a: &ScalarValue, b: &ScalarValue, sort: &SortExpr) -> Ordering {
    compare_scalars_with_sort(a, b, sort).then_with(|| compare_canonical_tie(a, b))
}

/// Frequency-map accumulator for `MODE() WITHIN GROUP (ORDER BY expr)` storing O(distinct)
/// entries instead of materializing and sorting all input rows.
#[derive(Clone, Debug)]
enum ModeCounts {
    Int64(TableMap<i64, u64>),
    Int32(TableMap<i32, u64>),
    /// Keyed by `canonical_f64_bits(v)` so `-0.0` and `+0.0` (and canonical NaNs) share a bucket,
    /// retaining the canonical tie-break representative (`min` by `total_cmp`).
    Float64(TableMap<u64, (f64, u64)>),
    Utf8 {
        map: TableMap<String, u64>,
        str_bytes: usize,
    },
    Generic {
        map: TableMap<ScalarValue, (ScalarValue, u64)>,
        heap_bytes: usize,
    },
}

#[derive(Clone, Debug)]
pub(super) struct ModeState {
    sort: SortExpr,
    counts: ModeCounts,
}

impl ModeState {
    pub(super) fn new(input_type: &DataType, sort: SortExpr) -> Self {
        let counts = match input_type {
            DataType::Int64 => ModeCounts::Int64(TableMap::default()),
            DataType::Int32 => ModeCounts::Int32(TableMap::default()),
            DataType::Float64 => ModeCounts::Float64(TableMap::default()),
            DataType::Utf8 => ModeCounts::Utf8 {
                map: TableMap::default(),
                str_bytes: 0,
            },
            _ => ModeCounts::Generic {
                map: TableMap::default(),
                heap_bytes: 0,
            },
        };
        Self { sort, counts }
    }

    pub(super) fn allocated(&self) -> usize {
        match &self.counts {
            ModeCounts::Int64(m) => m.capacity().saturating_mul(size_of::<(i64, u64)>() + 1),
            ModeCounts::Int32(m) => m.capacity().saturating_mul(size_of::<(i32, u64)>() + 1),
            ModeCounts::Float64(m) => m
                .capacity()
                .saturating_mul(size_of::<(u64, (f64, u64))>() + 1),
            ModeCounts::Utf8 { map, str_bytes } => map
                .capacity()
                .saturating_mul(size_of::<(String, u64)>() + 1)
                .saturating_add(*str_bytes),
            ModeCounts::Generic { map, heap_bytes } => map
                .capacity()
                .saturating_mul(size_of::<(ScalarValue, (ScalarValue, u64))>() + 1)
                .saturating_add(*heap_bytes),
        }
    }

    #[inline]
    pub(super) fn add_i64(&mut self, value: i64, count: u64) {
        if let ModeCounts::Int64(map) = &mut self.counts {
            *map.entry(value).or_insert(0) += count;
        } else {
            self.add_scalar_count(ScalarValue::Int64(value), count);
        }
    }

    #[inline]
    pub(super) fn add_i32(&mut self, value: i32, count: u64) {
        if let ModeCounts::Int32(map) = &mut self.counts {
            *map.entry(value).or_insert(0) += count;
        } else {
            self.add_scalar_count(ScalarValue::Int32(value), count);
        }
    }

    #[inline]
    pub(super) fn add_f64(&mut self, value: f64, count: u64) {
        if let ModeCounts::Float64(map) = &mut self.counts {
            let bits = canonical_f64_bits(value);
            map.entry(bits)
                .and_modify(|(rep, c)| {
                    if value.total_cmp(rep).is_lt() {
                        *rep = value;
                    }
                    *c += count;
                })
                .or_insert((value, count));
        } else {
            self.add_scalar_count(ScalarValue::Float64(value), count);
        }
    }

    #[inline]
    pub(super) fn add_str(&mut self, value: &str, count: u64) {
        if let ModeCounts::Utf8 { map, str_bytes } = &mut self.counts {
            if let Some(c) = map.get_mut(value) {
                *c += count;
            } else {
                let owned = value.to_owned();
                *str_bytes = str_bytes.saturating_add(owned.capacity());
                map.insert(owned, count);
            }
        } else {
            self.add_scalar_count(ScalarValue::Utf8(value.to_owned()), count);
        }
    }

    pub(super) fn add_scalar(&mut self, value: ScalarValue) {
        if value.is_null() {
            return;
        }
        self.add_scalar_count(value, 1);
    }

    fn add_scalar_count(&mut self, value: ScalarValue, count: u64) {
        if value.is_null() || count == 0 {
            return;
        }
        match (&mut self.counts, value) {
            (ModeCounts::Int64(map), ScalarValue::Int64(v)) => {
                *map.entry(v).or_insert(0) += count;
            }
            (ModeCounts::Int32(map), ScalarValue::Int32(v)) => {
                *map.entry(v).or_insert(0) += count;
            }
            (ModeCounts::Float64(map), ScalarValue::Float64(v)) => {
                let bits = canonical_f64_bits(v);
                map.entry(bits)
                    .and_modify(|(rep, c)| {
                        if v.total_cmp(rep).is_lt() {
                            *rep = v;
                        }
                        *c += count;
                    })
                    .or_insert((v, count));
            }
            (ModeCounts::Utf8 { map, str_bytes }, ScalarValue::Utf8(s)) => {
                if let Some(c) = map.get_mut(s.as_str()) {
                    *c += count;
                } else {
                    *str_bytes = str_bytes.saturating_add(s.capacity());
                    map.insert(s, count);
                }
            }
            (ModeCounts::Generic { map, heap_bytes }, v) => {
                if let Some((rep, c)) = map.get_mut(&v) {
                    if compare_canonical_tie(&v, rep).is_lt() {
                        *heap_bytes = heap_bytes
                            .saturating_sub(value_bytes(rep))
                            .saturating_add(value_bytes(&v));
                        *rep = v;
                    }
                    *c += count;
                } else {
                    let bytes = value_bytes(&v).saturating_mul(2);
                    *heap_bytes = heap_bytes.saturating_add(bytes);
                    map.insert(v.clone(), (v, count));
                }
            }
            (_, v) => {
                // Unexpected runtime type mismatch against spec input_type: promote to Generic.
                let mut generic = Self {
                    sort: self.sort.clone(),
                    counts: ModeCounts::Generic {
                        map: TableMap::default(),
                        heap_bytes: 0,
                    },
                };
                generic.merge(self);
                generic.add_scalar_count(v, count);
                *self = generic;
            }
        }
    }

    pub(super) fn merge(&mut self, other: &Self) {
        match (&mut self.counts, &other.counts) {
            (ModeCounts::Int64(dst), ModeCounts::Int64(src)) => {
                for (&k, &c) in src {
                    *dst.entry(k).or_insert(0) += c;
                }
            }
            (ModeCounts::Int32(dst), ModeCounts::Int32(src)) => {
                for (&k, &c) in src {
                    *dst.entry(k).or_insert(0) += c;
                }
            }
            (ModeCounts::Float64(dst), ModeCounts::Float64(src)) => {
                for (&bits, &(rep, c)) in src {
                    dst.entry(bits)
                        .and_modify(|(drep, dc)| {
                            if rep.total_cmp(drep).is_lt() {
                                *drep = rep;
                            }
                            *dc += c;
                        })
                        .or_insert((rep, c));
                }
            }
            (
                ModeCounts::Utf8 {
                    map: dst,
                    str_bytes,
                },
                ModeCounts::Utf8 { map: src, .. },
            ) => {
                for (k, &c) in src {
                    if let Some(dc) = dst.get_mut(k.as_str()) {
                        *dc += c;
                    } else {
                        let owned = k.clone();
                        *str_bytes = str_bytes.saturating_add(owned.capacity());
                        dst.insert(owned, c);
                    }
                }
            }
            _ => match &other.counts {
                ModeCounts::Int64(src) => {
                    for (&k, &c) in src {
                        self.add_scalar_count(ScalarValue::Int64(k), c);
                    }
                }
                ModeCounts::Int32(src) => {
                    for (&k, &c) in src {
                        self.add_scalar_count(ScalarValue::Int32(k), c);
                    }
                }
                ModeCounts::Float64(src) => {
                    for &(rep, c) in src.values() {
                        self.add_scalar_count(ScalarValue::Float64(rep), c);
                    }
                }
                ModeCounts::Utf8 { map, .. } => {
                    for (k, &c) in map {
                        self.add_scalar_count(ScalarValue::Utf8(k.clone()), c);
                    }
                }
                ModeCounts::Generic { map, .. } => {
                    for (rep, c) in map.values() {
                        self.add_scalar_count(rep.clone(), *c);
                    }
                }
            },
        }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let mut w = BufWriter::new();
        match &self.counts {
            ModeCounts::Int64(m) => {
                for (&k, &c) in m {
                    encode_scalar(&mut w, &ScalarValue::Int64(k));
                    w.u64(c);
                }
            }
            ModeCounts::Int32(m) => {
                for (&k, &c) in m {
                    encode_scalar(&mut w, &ScalarValue::Int32(k));
                    w.u64(c);
                }
            }
            ModeCounts::Float64(m) => {
                for &(rep, c) in m.values() {
                    encode_scalar(&mut w, &ScalarValue::Float64(rep));
                    w.u64(c);
                }
            }
            ModeCounts::Utf8 { map, .. } => {
                for (k, &c) in map {
                    encode_scalar(&mut w, &ScalarValue::Utf8(k.clone()));
                    w.u64(c);
                }
            }
            ModeCounts::Generic { map, .. } => {
                for (rep, c) in map.values() {
                    encode_scalar(&mut w, rep);
                    w.u64(*c);
                }
            }
        }
        w.buf
    }

    pub(super) fn merge_encoded(&mut self, bytes: &[u8]) -> exn::Result<(), ExecError> {
        let mut r = BufReader::new(bytes);
        while r.remaining() != 0 {
            let val = decode_scalar(&mut r).map_err(ExecError::from_distributed)?;
            let count = r.u64().map_err(ExecError::from_distributed)?;
            self.add_scalar_count(val, count);
        }
        Ok(())
    }

    pub(super) fn finish(&self, ty: &DataType) -> ScalarValue {
        let asc = self.sort.asc;
        match &self.counts {
            ModeCounts::Int64(m) => {
                let mut best: Option<(i64, u64)> = None;
                for (&v, &c) in m {
                    let take = match best {
                        None => true,
                        Some((bv, bc)) => c > bc || (c == bc && if asc { v < bv } else { v > bv }),
                    };
                    if take {
                        best = Some((v, c));
                    }
                }
                best.map_or_else(
                    || ScalarValue::Null(ty.clone()),
                    |(v, _)| ScalarValue::Int64(v),
                )
            }
            ModeCounts::Int32(m) => {
                let mut best: Option<(i32, u64)> = None;
                for (&v, &c) in m {
                    let take = match best {
                        None => true,
                        Some((bv, bc)) => c > bc || (c == bc && if asc { v < bv } else { v > bv }),
                    };
                    if take {
                        best = Some((v, c));
                    }
                }
                best.map_or_else(
                    || ScalarValue::Null(ty.clone()),
                    |(v, _)| ScalarValue::Int32(v),
                )
            }
            ModeCounts::Float64(m) => {
                let mut best: Option<(f64, u64)> = None;
                for &(v, c) in m.values() {
                    let take = match best {
                        None => true,
                        Some((bv, bc)) => {
                            c > bc || (c == bc && cmp_f64_ordered(v, bv, asc).is_lt())
                        }
                    };
                    if take {
                        best = Some((v, c));
                    }
                }
                best.map_or_else(
                    || ScalarValue::Null(ty.clone()),
                    |(v, _)| ScalarValue::Float64(v),
                )
            }
            ModeCounts::Utf8 { map, .. } => {
                let mut best: Option<(&str, u64)> = None;
                for (v, &c) in map {
                    let take = match best {
                        None => true,
                        Some((bv, bc)) => {
                            c > bc
                                || (c == bc
                                    && if asc {
                                        v.as_str() < bv
                                    } else {
                                        v.as_str() > bv
                                    })
                        }
                    };
                    if take {
                        best = Some((v.as_str(), c));
                    }
                }
                best.map_or_else(
                    || ScalarValue::Null(ty.clone()),
                    |(v, _)| ScalarValue::Utf8(v.to_owned()),
                )
            }
            ModeCounts::Generic { map, .. } => {
                let mut best: Option<(&ScalarValue, u64)> = None;
                for (v, c) in map.values() {
                    let take = match best {
                        None => true,
                        Some((bv, bc)) => {
                            *c > bc
                                || (*c == bc && compare_ordered_scalar(v, bv, &self.sort).is_lt())
                        }
                    };
                    if take {
                        best = Some((v, *c));
                    }
                }
                best.map_or_else(|| ScalarValue::Null(ty.clone()), |(v, _)| v.clone())
            }
        }
    }
}

/// Unboxed single-key accumulator for `PERCENTILE_DISC(q) WITHIN GROUP (ORDER BY expr)` using
/// O(N) `select_nth_unstable` instead of O(N log N) boxed `ScalarValue` sorting.
#[derive(Clone, Debug)]
enum DiscValues {
    Int64(Vec<i64>),
    Int32(Vec<i32>),
    Float64(Vec<f64>),
    Generic {
        values: Vec<ScalarValue>,
        heap_bytes: usize,
    },
}

#[derive(Clone, Debug)]
pub(super) struct PercentileDiscState {
    sort: SortExpr,
    quantile: Option<f64>,
    values: DiscValues,
}

impl PercentileDiscState {
    pub(super) fn new(input_type: &DataType, sort: SortExpr, quantile: Option<f64>) -> Self {
        let values = match input_type {
            DataType::Int64 => DiscValues::Int64(Vec::new()),
            DataType::Int32 => DiscValues::Int32(Vec::new()),
            DataType::Float64 => DiscValues::Float64(Vec::new()),
            _ => DiscValues::Generic {
                values: Vec::new(),
                heap_bytes: 0,
            },
        };
        Self {
            sort,
            quantile,
            values,
        }
    }

    pub(super) fn has_quantile(&self) -> bool {
        self.quantile.is_some()
    }

    pub(super) fn allocated(&self) -> usize {
        match &self.values {
            DiscValues::Int64(v) => v.capacity().saturating_mul(size_of::<i64>()),
            DiscValues::Int32(v) => v.capacity().saturating_mul(size_of::<i32>()),
            DiscValues::Float64(v) => v.capacity().saturating_mul(size_of::<f64>()),
            DiscValues::Generic { values, heap_bytes } => values
                .capacity()
                .saturating_mul(size_of::<ScalarValue>())
                .saturating_add(*heap_bytes),
        }
    }

    #[inline]
    pub(super) fn add_i64(&mut self, value: i64) {
        if let DiscValues::Int64(v) = &mut self.values {
            v.push(value);
        } else {
            self.add_scalar(ScalarValue::Int64(value));
        }
    }

    #[inline]
    pub(super) fn add_i32(&mut self, value: i32) {
        if let DiscValues::Int32(v) = &mut self.values {
            v.push(value);
        } else {
            self.add_scalar(ScalarValue::Int32(value));
        }
    }

    #[inline]
    pub(super) fn add_f64(&mut self, value: f64) {
        if let DiscValues::Float64(v) = &mut self.values {
            v.push(value);
        } else {
            self.add_scalar(ScalarValue::Float64(value));
        }
    }

    pub(super) fn add_scalar(&mut self, value: ScalarValue) {
        if value.is_null() {
            return;
        }
        match (&mut self.values, value) {
            (DiscValues::Int64(v), ScalarValue::Int64(x)) => v.push(x),
            (DiscValues::Int32(v), ScalarValue::Int32(x)) => v.push(x),
            (DiscValues::Float64(v), ScalarValue::Float64(x)) => v.push(x),
            (DiscValues::Generic { values, heap_bytes }, x) => {
                *heap_bytes = heap_bytes.saturating_add(value_bytes(&x));
                values.push(x);
            }
            (_, x) => {
                let mut generic = Self {
                    sort: self.sort.clone(),
                    quantile: self.quantile,
                    values: DiscValues::Generic {
                        values: Vec::new(),
                        heap_bytes: 0,
                    },
                };
                generic.merge(self);
                generic.add_scalar(x);
                *self = generic;
            }
        }
    }

    pub(super) fn merge(&mut self, other: &Self) {
        match (&mut self.values, &other.values) {
            (DiscValues::Int64(dst), DiscValues::Int64(src)) => dst.extend_from_slice(src),
            (DiscValues::Int32(dst), DiscValues::Int32(src)) => dst.extend_from_slice(src),
            (DiscValues::Float64(dst), DiscValues::Float64(src)) => dst.extend_from_slice(src),
            (
                DiscValues::Generic {
                    values: dst,
                    heap_bytes,
                },
                DiscValues::Generic { values: src, .. },
            ) => {
                dst.reserve(src.len());
                for v in src {
                    *heap_bytes = heap_bytes.saturating_add(value_bytes(v));
                    dst.push(v.clone());
                }
            }
            _ => match &other.values {
                DiscValues::Int64(src) => {
                    for &x in src {
                        self.add_scalar(ScalarValue::Int64(x));
                    }
                }
                DiscValues::Int32(src) => {
                    for &x in src {
                        self.add_scalar(ScalarValue::Int32(x));
                    }
                }
                DiscValues::Float64(src) => {
                    for &x in src {
                        self.add_scalar(ScalarValue::Float64(x));
                    }
                }
                DiscValues::Generic { values, .. } => {
                    for v in values {
                        self.add_scalar(v.clone());
                    }
                }
            },
        }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let mut w = BufWriter::new();
        match &self.values {
            DiscValues::Int64(v) => {
                for &x in v {
                    encode_scalar(&mut w, &ScalarValue::Int64(x));
                }
            }
            DiscValues::Int32(v) => {
                for &x in v {
                    encode_scalar(&mut w, &ScalarValue::Int32(x));
                }
            }
            DiscValues::Float64(v) => {
                for &x in v {
                    encode_scalar(&mut w, &ScalarValue::Float64(x));
                }
            }
            DiscValues::Generic { values, .. } => {
                for x in values {
                    encode_scalar(&mut w, x);
                }
            }
        }
        w.buf
    }

    pub(super) fn merge_encoded(&mut self, bytes: &[u8]) -> exn::Result<(), ExecError> {
        let mut r = BufReader::new(bytes);
        while r.remaining() != 0 {
            let val = decode_scalar(&mut r).map_err(ExecError::from_distributed)?;
            self.add_scalar(val);
        }
        Ok(())
    }

    pub(super) fn finish(&self, ty: &DataType) -> ScalarValue {
        let Some(quantile) = self.quantile else {
            return ScalarValue::Null(ty.clone());
        };
        let asc = self.sort.asc;
        match &self.values {
            DiscValues::Int64(v) if !v.is_empty() => {
                let mut copy = v.clone();
                let idx = discrete_index(copy.len(), quantile);
                let (_, picked, _) =
                    copy.select_nth_unstable_by(idx, |a, b| if asc { a.cmp(b) } else { b.cmp(a) });
                ScalarValue::Int64(*picked)
            }
            DiscValues::Int32(v) if !v.is_empty() => {
                let mut copy = v.clone();
                let idx = discrete_index(copy.len(), quantile);
                let (_, picked, _) =
                    copy.select_nth_unstable_by(idx, |a, b| if asc { a.cmp(b) } else { b.cmp(a) });
                ScalarValue::Int32(*picked)
            }
            DiscValues::Float64(v) if !v.is_empty() => {
                let mut copy = v.clone();
                let idx = discrete_index(copy.len(), quantile);
                let (_, picked, _) =
                    copy.select_nth_unstable_by(idx, |a, b| cmp_f64_ordered(*a, *b, asc));
                ScalarValue::Float64(*picked)
            }
            DiscValues::Generic { values, .. } if !values.is_empty() => {
                let mut refs: Vec<&ScalarValue> = values.iter().collect();
                let idx = discrete_index(refs.len(), quantile);
                let (_, picked, _) = refs
                    .select_nth_unstable_by(idx, |a, b| compare_ordered_scalar(a, b, &self.sort));
                (*picked).clone()
            }
            _ => ScalarValue::Null(ty.clone()),
        }
    }
}

#[derive(Clone, Debug)]
struct Entry {
    value: ScalarValue,
    separator: Option<ScalarValue>,
    sequence: u64,
}

#[derive(Clone, Debug)]
pub(super) struct OrderedCollection {
    order: Arc<[SortExpr]>,
    /// Contiguous flattened sort keys (`entries.len() * order.len()`) avoiding one heap `Vec` per
    /// row.
    keys: Vec<ScalarValue>,
    entries: Vec<Entry>,
    heap_bytes: usize,
    quantile: Option<f64>,
}

impl OrderedCollection {
    pub(super) fn new(order: Arc<[SortExpr]>, quantile: Option<f64>) -> Self {
        Self {
            order,
            quantile,
            keys: Vec::new(),
            entries: Vec::new(),
            heap_bytes: 0,
        }
    }

    pub(super) fn allocated(&self) -> usize {
        self.entries
            .capacity()
            .saturating_mul(size_of::<Entry>())
            .saturating_add(
                self.keys
                    .capacity()
                    .saturating_mul(size_of::<ScalarValue>()),
            )
            .saturating_add(self.heap_bytes)
    }

    fn insert(&mut self, entry: Entry, keys: &[ScalarValue]) {
        debug_assert_eq!(keys.len(), self.order.len());
        let size = keys.iter().map(value_bytes).sum::<usize>()
            + value_bytes(&entry.value)
            + entry.separator.as_ref().map_or(0, value_bytes);
        self.heap_bytes = self.heap_bytes.saturating_add(size);
        self.keys.extend_from_slice(keys);
        self.entries.push(entry);
    }

    pub(super) fn push(
        &mut self,
        value: ScalarValue,
        separator: Option<ScalarValue>,
        keys: Vec<ScalarValue>,
    ) {
        let entry = Entry {
            value,
            separator,
            sequence: self.entries.len() as u64,
        };
        let size = keys.iter().map(value_bytes).sum::<usize>()
            + value_bytes(&entry.value)
            + entry.separator.as_ref().map_or(0, value_bytes);
        self.heap_bytes = self.heap_bytes.saturating_add(size);
        self.keys.extend(keys);
        self.entries.push(entry);
    }

    pub(super) fn merge(&mut self, other: &Self) {
        let stride = self.order.len();
        self.entries.reserve(other.entries.len());
        self.keys.reserve(other.keys.len());
        for (i, entry) in other.entries.iter().enumerate() {
            let kslice = &other.keys[i * stride..(i + 1) * stride];
            self.insert(entry.clone(), kslice);
        }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let stride = self.order.len();
        let mut w = BufWriter::new();
        for (i, e) in self.entries.iter().enumerate() {
            w.u64(e.sequence);
            for k in &self.keys[i * stride..(i + 1) * stride] {
                encode_scalar(&mut w, k);
            }
            encode_scalar(&mut w, &e.value);
            w.bool(e.separator.is_some());
            if let Some(s) = &e.separator {
                encode_scalar(&mut w, s);
            }
        }
        w.buf
    }

    pub(super) fn merge_encoded(&mut self, bytes: &[u8]) -> exn::Result<(), ExecError> {
        let mut r = BufReader::new(bytes);
        let mut key_buf = Vec::with_capacity(self.order.len());
        while r.remaining() != 0 {
            let sequence = r.u64().map_err(ExecError::from_distributed)?;
            key_buf.clear();
            for _ in 0..self.order.len() {
                key_buf.push(decode_scalar(&mut r).map_err(ExecError::from_distributed)?);
            }
            let value = decode_scalar(&mut r).map_err(ExecError::from_distributed)?;
            let separator = if r.bool().map_err(ExecError::from_distributed)? {
                Some(decode_scalar(&mut r).map_err(ExecError::from_distributed)?)
            } else {
                None
            };
            self.insert(
                Entry {
                    value,
                    separator,
                    sequence,
                },
                &key_buf,
            );
        }
        Ok(())
    }

    pub(super) fn finish(
        &self,
        func: AggFunc,
        ty: &DataType,
    ) -> exn::Result<ScalarValue, ExecError> {
        if self.entries.is_empty() || (func == AggFunc::PercentileDisc && self.quantile.is_none()) {
            return Ok(ScalarValue::Null(ty.clone()));
        }
        let stride = self.order.len();
        let mut sorted: Vec<usize> = (0..self.entries.len()).collect();
        sorted.sort_unstable_by(|&ai, &bi| {
            let ak = &self.keys[ai * stride..(ai + 1) * stride];
            let bk = &self.keys[bi * stride..(bi + 1) * stride];
            for ((left, right), sort) in ak.iter().zip(bk).zip(self.order.iter()) {
                let cmp = compare_scalars_with_sort(left, right, sort);
                if !cmp.is_eq() {
                    return cmp;
                }
            }
            let a = &self.entries[ai];
            let b = &self.entries[bi];
            // Equal SQL keys have unspecified relative order. Canonicalize observable ties
            // before using the local sequence so parallel merge order cannot change a result.
            compare_canonical_tie(&a.value, &b.value)
                .then_with(|| a.separator.cmp(&b.separator))
                .then(a.sequence.cmp(&b.sequence))
        });
        if func == AggFunc::PercentileDisc {
            let quantile = self.quantile.expect("non-null discrete quantile");
            let idx = sorted[discrete_index(sorted.len(), quantile)];
            return Ok(self.entries[idx].value.clone());
        }
        if func == AggFunc::Mode {
            let mut best = &self.entries[sorted[0]];
            let mut best_count = 0;
            for group in sorted.chunk_by(|&a, &b| self.entries[a].value == self.entries[b].value) {
                if group.len() > best_count {
                    best = &self.entries[group[0]];
                    best_count = group.len();
                }
            }
            return Ok(best.value.clone());
        }
        if func == AggFunc::StringAgg {
            let mut joined = String::new();
            for (i, idx) in sorted.into_iter().enumerate() {
                let entry = &self.entries[idx];
                if i > 0 {
                    match &entry.separator {
                        Some(ScalarValue::Utf8(s)) => joined.push_str(s),
                        None => joined.push(','),
                        _ => {}
                    }
                }
                let ScalarValue::Utf8(s) = &entry.value else {
                    exn::bail!(ExecError::invalid_sql("Expected a string aggregate value"));
                };
                joined.push_str(s);
            }
            Ok(ScalarValue::Utf8(joined))
        } else {
            let mut arr = VariantBuilder::new();
            arr.begin_array();
            for idx in sorted {
                arr.add_scalar(&self.entries[idx].value)
                    .map_err(ExecError::from)?;
            }
            arr.end_array().map_err(ExecError::from)?;
            Ok(ScalarValue::Variant(arr.finish().map_err(ExecError::from)?))
        }
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::Expr;
    use goose_ir::col;

    use super::*;

    fn sort_expr(asc: bool) -> SortExpr {
        SortExpr {
            expr: col("x"),
            asc,
            nulls_first: false,
        }
    }

    #[test]
    fn mode_state_tie_breaks_merges_and_roundtrips_wire() {
        // Int64 tie-break: ASC picks smaller value, DESC picks larger value.
        for asc in [true, false] {
            let mut a = ModeState::new(&DataType::Int64, sort_expr(asc));
            let mut b = ModeState::new(&DataType::Int64, sort_expr(asc));
            a.add_i64(20, 1);
            a.add_i64(10, 2);
            b.add_i64(20, 1);
            b.add_i64(30, 1);
            let mut via_merge = a.clone();
            via_merge.merge(&b);
            let mut via_wire = ModeState::new(&DataType::Int64, sort_expr(asc));
            via_wire.merge_encoded(&a.encode()).unwrap();
            via_wire.merge_encoded(&b.encode()).unwrap();
            let expected = ScalarValue::Int64(if asc { 10 } else { 20 });
            assert_eq!(via_merge.finish(&DataType::Int64), expected);
            assert_eq!(via_wire.finish(&DataType::Int64), expected);
        }

        // Float64: -0.0 and +0.0 coalesce into one bucket, retaining -0.0 via total_cmp.
        let mut f_a = ModeState::new(&DataType::Float64, sort_expr(true));
        let mut f_b = ModeState::new(&DataType::Float64, sort_expr(true));
        f_a.add_f64(0.0, 1);
        f_a.add_f64(1.0, 1);
        f_b.add_f64(-0.0, 1);
        f_b.add_f64(f64::NAN, 1);
        f_a.merge(&f_b);
        let ScalarValue::Float64(got) = f_a.finish(&DataType::Float64) else {
            panic!("expected Float64 mode");
        };
        assert_eq!(got.to_bits(), (-0.0_f64).to_bits());

        // Utf8 borrowed lookup, merge, wire roundtrip, and DESC tie-break.
        let mut s_a = ModeState::new(&DataType::Utf8, sort_expr(false));
        let mut s_b = ModeState::new(&DataType::Utf8, sort_expr(false));
        s_a.add_str("alpha", 2);
        s_a.add_str("beta", 1);
        s_b.add_str("beta", 1);
        s_b.add_scalar(ScalarValue::Null(DataType::Utf8));
        let mut s_wire = ModeState::new(&DataType::Utf8, sort_expr(false));
        s_wire.merge_encoded(&s_a.encode()).unwrap();
        s_wire.merge_encoded(&s_b.encode()).unwrap();
        assert_eq!(
            s_wire.finish(&DataType::Utf8),
            ScalarValue::Utf8("beta".to_string())
        );

        // Generic (Decimal128) parity + promotion safety.
        let dec_ty = DataType::Decimal(10, 2);
        let mut g = ModeState::new(&dec_ty, sort_expr(true));
        g.add_scalar(ScalarValue::Decimal128(500, 10, 2));
        g.add_scalar(ScalarValue::Decimal128(200, 10, 2));
        g.add_scalar(ScalarValue::Decimal128(200, 10, 2));
        let mut g_wire = ModeState::new(&dec_ty, sort_expr(true));
        g_wire.merge_encoded(&g.encode()).unwrap();
        assert_eq!(g_wire.finish(&dec_ty), ScalarValue::Decimal128(200, 10, 2));
    }

    #[test]
    fn percentile_disc_matches_sorted_reference_across_types_and_directions() {
        let quantiles = [0.0, 0.25, 0.5, 0.75, 1.0];
        let ints = [42_i64, -7, 13, 42, 0, 99, -7, 5];
        for asc in [true, false] {
            let mut reference = ints.to_vec();
            reference.sort_unstable_by(|a, b| if asc { a.cmp(b) } else { b.cmp(a) });
            for q in quantiles {
                let mut a = PercentileDiscState::new(&DataType::Int64, sort_expr(asc), Some(q));
                let mut b = PercentileDiscState::new(&DataType::Int64, sort_expr(asc), Some(q));
                for &v in &ints[..4] {
                    a.add_i64(v);
                }
                for &v in &ints[4..] {
                    b.add_i64(v);
                }
                let mut merged = a.clone();
                merged.merge(&b);
                let mut wire = PercentileDiscState::new(&DataType::Int64, sort_expr(asc), Some(q));
                wire.merge_encoded(&a.encode()).unwrap();
                wire.merge_encoded(&b.encode()).unwrap();
                let expected = ScalarValue::Int64(reference[discrete_index(reference.len(), q)]);
                assert_eq!(merged.finish(&DataType::Int64), expected);
                assert_eq!(wire.finish(&DataType::Int64), expected);
            }
        }

        // Float64 with -0.0, +0.0, NaN and DESC ordering.
        let floats = [1.5_f64, -0.0, f64::NAN, 0.0, -2.5];
        let mut f_state = PercentileDiscState::new(&DataType::Float64, sort_expr(false), Some(0.0));
        for &v in &floats {
            f_state.add_f64(v);
        }
        let ScalarValue::Float64(first_desc) = f_state.finish(&DataType::Float64) else {
            panic!("expected Float64");
        };
        assert!(first_desc.is_nan());

        // Generic Utf8 with wire roundtrip.
        let mut s = PercentileDiscState::new(&DataType::Utf8, sort_expr(true), Some(0.5));
        for word in ["delta", "alpha", "charlie", "bravo"] {
            s.add_scalar(ScalarValue::Utf8(word.to_string()));
        }
        let mut s_wire = PercentileDiscState::new(&DataType::Utf8, sort_expr(true), Some(0.5));
        s_wire.merge_encoded(&s.encode()).unwrap();
        assert_eq!(
            s_wire.finish(&DataType::Utf8),
            ScalarValue::Utf8("bravo".to_string())
        );
    }

    #[test]
    fn flattened_ordered_collection_preserves_multi_key_sort_and_wire_roundtrip() {
        let order: Arc<[SortExpr]> = Arc::from([
            SortExpr {
                expr: Expr::Literal(ScalarValue::Int64(0)),
                asc: true,
                nulls_first: false,
            },
            SortExpr {
                expr: Expr::Literal(ScalarValue::Int64(0)),
                asc: false,
                nulls_first: true,
            },
        ]);
        let mut a = OrderedCollection::new(order.clone(), None);
        let mut b = OrderedCollection::new(order.clone(), None);
        a.push(
            ScalarValue::Utf8("k1_low".to_string()),
            Some(ScalarValue::Utf8("|".to_string())),
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
        );
        a.push(
            ScalarValue::Utf8("k1_high".to_string()),
            Some(ScalarValue::Utf8("|".to_string())),
            vec![ScalarValue::Int64(1), ScalarValue::Int64(50)],
        );
        b.push(
            ScalarValue::Utf8("k1_null".to_string()),
            Some(ScalarValue::Utf8("|".to_string())),
            vec![ScalarValue::Int64(1), ScalarValue::Null(DataType::Int64)],
        );
        b.push(
            ScalarValue::Utf8("k2".to_string()),
            Some(ScalarValue::Utf8("|".to_string())),
            vec![ScalarValue::Int64(2), ScalarValue::Int64(5)],
        );
        let mut merged = OrderedCollection::new(order, None);
        merged.merge_encoded(&a.encode()).unwrap();
        merged.merge_encoded(&b.encode()).unwrap();
        assert_eq!(
            merged.finish(AggFunc::StringAgg, &DataType::Utf8).unwrap(),
            ScalarValue::Utf8("k1_null|k1_high|k1_low|k2".to_string())
        );
    }
}
