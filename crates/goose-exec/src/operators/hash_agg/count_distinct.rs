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

//! Per-group sets use the input type’s native representation. Partial cardinalities must never be
//! added across workers, so DISTINCT runs after the ordinary grouping exchange.
use goose_common::hash::TableSet;

use super::*;

/// Keep the allocation estimate incrementally. A reservation check after each
/// input batch must not revisit values retained by earlier batches.
pub(super) struct GroupSets<S> {
    groups: Vec<S>,
    bytes: usize,
}

impl<S> GroupSets<S> {
    fn new() -> Self {
        Self {
            groups: Vec::new(),
            bytes: 0,
        }
    }

    fn bytes(&self) -> usize {
        self.groups.capacity() * std::mem::size_of::<S>() + self.bytes
    }
}

type HashGroups<T> = GroupSets<TableSet<T>>;
impl<T: Eq + std::hash::Hash> HashGroups<T> {
    fn insert(&mut self, group: usize, value: T, payload: usize) {
        let set = &mut self.groups[group];
        let old = set.capacity();
        if set.insert(value) {
            self.bytes += (set.capacity() - old) * (std::mem::size_of::<T>() + 1) + payload;
        }
    }

    fn merge(&mut self, dst: usize, other: &Self, src: usize, payload: impl Fn(&T) -> usize)
    where
        T: Clone,
    {
        for key in &other.groups[src] {
            if !self.groups[dst].contains(key) {
                self.insert(dst, key.clone(), payload(key));
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
struct StringSlot {
    hash: u32,
    buffer: u32,
    offset: u32,
}

impl StringSlot {
    fn bytes<'a>(&self, arena: &'a table::StringArena) -> &'a [u8] {
        let buffer = arena
            .buffers
            .get(self.buffer as usize)
            .map_or(arena.tail.as_slice(), |b| b.as_slice());
        let (size, payload) = buffer[self.offset as usize..].split_at(4);
        let len = u32::from_le_bytes(size.try_into().expect("length prefix"));
        &payload[..len as usize]
    }
}

#[derive(Default)]
struct StringSet {
    slots: Vec<StringSlot>,
    len: usize,
}

impl StringSet {
    fn vacant(
        slots: &[StringSlot],
        hash: u32,
        matches: impl Fn(&StringSlot) -> bool,
    ) -> Option<usize> {
        let mask = slots.len() - 1;
        let mut index = hash as usize & mask;
        loop {
            let slot = &slots[index];
            if slot.hash == 0 {
                return Some(index);
            }
            if slot.hash == hash && matches(slot) {
                return None;
            }
            index = (index + 1) & mask;
        }
    }

    fn grow(&mut self) -> usize {
        let old = self.slots.len();
        let mut larger = vec![StringSlot::default(); (old * 2).max(4)];
        for entry in self.slots.iter().filter(|e| e.hash != 0) {
            let i = Self::vacant(&larger, entry.hash, |_| false).expect("space in larger table");
            larger[i] = *entry;
        }
        self.slots = larger;
        (self.slots.len() - old) * size_of::<StringSlot>()
    }
}

/// Keep string payloads in aggregate-owned slabs. The stored hash can be reused
/// across drivers; equal hashes still require byte-for-byte equality.
#[derive(Default)]
pub(super) struct StringGroups {
    groups: Vec<StringSet>,
    arena: table::StringArena,
    slots_bytes: usize,
    sealed_bytes: usize,
}

impl StringGroups {
    fn insert(&mut self, group: usize, value: &[u8], hash: u32) {
        let set = &mut self.groups[group];
        if set.slots.is_empty() {
            self.slots_bytes += set.grow();
        }
        let Some(mut i) = StringSet::vacant(&set.slots, hash, |s| s.bytes(&self.arena) == value)
        else {
            return;
        };
        // Check for duplicates before growing. Empty slots also provide probe terminators.
        if set.len + 1 > set.slots.len() - set.slots.len().div_ceil(8) {
            self.slots_bytes += set.grow();
            i = StringSet::vacant(&set.slots, hash, |_| false).expect("new key after rehash");
        }
        // Each arena value has a length prefix. Its bucket needs only the cached
        // hash and two 32-bit coordinates, independent of the total arena size.
        const PAGE: usize = 64 * 1024;
        let bytes = value.len() + size_of::<u32>();
        if !self.arena.tail.is_empty() && self.arena.tail.len().saturating_add(bytes) > PAGE {
            self.sealed_bytes += self.arena.tail.capacity();
            self.arena.seal();
        }
        let tail = &mut self.arena.tail;
        if tail.len() + bytes > tail.capacity() && tail.capacity() > PAGE / 2 && bytes <= PAGE {
            tail.reserve_exact(PAGE - tail.len());
        }
        let offset = u32::try_from(tail.len()).expect("offset within one page");
        let len = u32::try_from(value.len()).expect("UTF-8 vector length fits u32");
        tail.extend_from_slice(&len.to_le_bytes());
        tail.extend_from_slice(value);
        set.slots[i] = StringSlot {
            hash,
            buffer: u32::try_from(self.arena.buffers.len()).expect("UTF-8 buffer count fits u32"),
            offset,
        };
        set.len += 1;
    }

    fn add(&mut self, group: usize, value: &[u8]) {
        self.insert(
            group,
            value,
            (goose_common::hash::hash_bytes(value) as u32).max(1),
        );
    }

    fn merge(&mut self, dst: usize, other: &Self, src: usize) {
        for slot in other.groups[src].slots.iter().filter(|e| e.hash != 0) {
            self.insert(dst, slot.bytes(&other.arena), slot.hash);
        }
    }

    fn bytes(&self) -> usize {
        size_of::<Self>()
            + self.groups.capacity() * size_of::<StringSet>()
            + self.slots_bytes
            + self.sealed_bytes
            + self.arena.tail.capacity()
            + self.arena.buffers.capacity() * size_of::<goose_vector::StringBuffer>()
    }
}

impl HashGroups<Box<[u8]>> {
    fn insert_bytes(&mut self, group: usize, value: &[u8]) {
        if !self.groups[group].contains(value) {
            self.insert(group, value.into(), value.len());
        }
    }
}

/// A few integer keys fit inside the space otherwise used by a hash table's
/// header and hasher. Promote only when the inline slots are full.
const INLINE_KEYS: usize = 7;

pub(super) enum IntegerSet<T> {
    Inline { keys: [T; INLINE_KEYS], len: u8 },
    Hashed(TableSet<T>),
}

impl<T: Copy + Default> Default for IntegerSet<T> {
    fn default() -> Self {
        Self::Inline {
            keys: [T::default(); INLINE_KEYS],
            len: 0,
        }
    }
}

impl<T> IntegerSet<T> {
    fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Hashed(set) => set.len(),
        }
    }
}

type IntegerGroups<T> = GroupSets<IntegerSet<T>>;

impl<T: Copy + Eq + std::hash::Hash> IntegerGroups<T> {
    fn insert_key(&mut self, group: usize, value: T) {
        let entry = &mut self.groups[group];
        let capacity_before = match entry {
            IntegerSet::Inline { keys, len } => {
                let n = usize::from(*len);
                if keys[..n].contains(&value) {
                    return;
                }
                if n < INLINE_KEYS {
                    keys[n] = value;
                    *len += 1;
                    return;
                }
                let mut set =
                    TableSet::with_capacity_and_hasher(INLINE_KEYS * 2, Default::default());
                set.extend(*keys);
                *entry = IntegerSet::Hashed(set);
                0
            }
            IntegerSet::Hashed(set) => set.capacity(),
        };
        let IntegerSet::Hashed(set) = entry else {
            unreachable!()
        };
        set.insert(value);
        let capacity = set.capacity();
        if capacity != capacity_before {
            // Report all bucket slots, including the hash table's spare load
            // factor, control bytes and one trailing control group.
            let slots = |c: usize| if c == 0 { 0 } else { c.next_power_of_two() };
            self.bytes += (slots(capacity) - slots(capacity_before))
                * (std::mem::size_of::<T>() + 1)
                + usize::from(capacity_before == 0) * 16;
        }
    }

    fn merge_keys(&mut self, dst: usize, other: &Self, src: usize) {
        match &other.groups[src] {
            IntegerSet::Inline { keys, len } => keys[..usize::from(*len)]
                .iter()
                .for_each(|&v| self.insert_key(dst, v)),
            IntegerSet::Hashed(set) => set.iter().for_each(|&v| self.insert_key(dst, v)),
        }
    }
}

/// Most integer groups contain only a few distinct values. Store common narrow
/// values contiguously and promote to a hash table for wide keys or large groups.
#[derive(Clone)]
enum GroupKeys {
    Inline { keys: [i32; INLINE_KEYS], len: u8 },
    Narrow(Vec<i32>),
    Hashed(Box<TableSet<i64>>),
}

impl Default for GroupKeys {
    fn default() -> Self {
        Self::Inline {
            keys: [0; INLINE_KEYS],
            len: 0,
        }
    }
}

impl GroupKeys {
    fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Narrow(keys) => keys.len(),
            Self::Hashed(keys) => keys.len(),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Inline { .. } => 0,
            Self::Narrow(v) => v.capacity() * size_of::<i32>(),
            Self::Hashed(s) => size_of::<TableSet<i64>>() + Self::hash_bytes(s.capacity()),
        }
    }

    fn hash_bytes(capacity: usize) -> usize {
        capacity.next_power_of_two() * (size_of::<i64>() + 1) + 16
    }

    fn visit(&self, mut visit: impl FnMut(i64)) {
        match self {
            Self::Inline { keys, len } => keys[..usize::from(*len)]
                .iter()
                .for_each(|&v| visit(v.into())),
            Self::Narrow(keys) => keys.iter().for_each(|&v| visit(v.into())),
            Self::Hashed(keys) => keys.iter().copied().for_each(visit),
        }
    }

    fn add(&mut self, value: i64) -> usize {
        if let Self::Hashed(keys) = self {
            let old = keys.capacity();
            keys.insert(value);
            return if old == keys.capacity() {
                0
            } else {
                Self::hash_bytes(keys.capacity()) - Self::hash_bytes(old)
            };
        }
        if let Ok(narrow) = i32::try_from(value) {
            match self {
                Self::Inline { keys, len } => {
                    let n = usize::from(*len);
                    if keys[..n].contains(&narrow) {
                        return 0;
                    }
                    if n < INLINE_KEYS {
                        keys[n] = narrow;
                        *len += 1;
                        return 0;
                    }
                    let mut extended = Vec::with_capacity(n * 2);
                    extended.extend_from_slice(keys);
                    extended.push(narrow);
                    *self = Self::Narrow(extended);
                    return self.heap_bytes();
                }
                Self::Narrow(keys) => {
                    if keys.contains(&narrow) {
                        return 0;
                    }
                    // Bound linear membership checks as the group grows.
                    if keys.len() < 64 {
                        let old = keys.capacity();
                        keys.push(narrow);
                        return (keys.capacity() - old) * size_of::<i32>();
                    }
                }
                Self::Hashed(_) => unreachable!(),
            }
        }
        let old = self.heap_bytes();
        let mut hashed = TableSet::with_capacity_and_hasher(self.len() + 1, Default::default());
        self.visit(|v| {
            hashed.insert(v);
        });
        hashed.insert(value);
        *self = Self::Hashed(Box::new(hashed));
        self.heap_bytes() - old
    }
}

#[derive(Default)]
pub(super) struct GroupedIntegers {
    groups: Vec<GroupKeys>,
    bytes: usize,
}

impl GroupedIntegers {
    fn add(&mut self, group: usize, value: i64) {
        self.bytes += self.groups[group].add(value);
    }

    fn merge(&mut self, dst: usize, other: &Self, src: usize) {
        let values = &other.groups[src];
        if self.groups[dst].len() == 0 {
            self.groups[dst] = values.clone();
            self.bytes += self.groups[dst].heap_bytes();
        } else {
            values.visit(|value| self.add(dst, value));
        }
    }

    fn bytes(&self) -> usize {
        self.groups.capacity() * size_of::<GroupKeys>() + self.bytes
    }
}

pub(super) enum DistinctCounts {
    Null,
    GroupedIntegers(Box<GroupedIntegers>),
    I32(IntegerGroups<i32>),
    I64(IntegerGroups<i64>),
    Utf8(Box<StringGroups>),
    Binary(HashGroups<Box<[u8]>>),
    Variant(HashGroups<goose_variant::VariantValue>),
    Bool(Vec<u8>),
    Decimal(HashGroups<i128>),
}
impl DistinctCounts {
    pub(super) fn new(dt: &DataType) -> Self {
        match dt {
            DataType::Boolean => Self::Bool(vec![]),
            DataType::Utf8 => Self::Utf8(Box::default()),
            DataType::Binary => Self::Binary(GroupSets::new()),
            DataType::Variant => Self::Variant(GroupSets::new()),
            DataType::Int8
            | DataType::Int16
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::Int32
            | DataType::Date32
            | DataType::Float32 => Self::I32(GroupSets::new()),
            DataType::UInt64 | DataType::Int64 | DataType::TimestampMicros | DataType::Float64 => {
                Self::I64(GroupSets::new())
            }
            DataType::Decimal(..) => Self::Decimal(GroupSets::new()),
            DataType::Null => Self::Null,
        }
    }
    pub(super) fn grouped(dt: &DataType) -> Self {
        match dt {
            DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::TimestampMicros => {
                Self::GroupedIntegers(Box::default())
            }
            _ => Self::new(dt),
        }
    }

    pub(super) fn push(&mut self) {
        match self {
            Self::Null => {}
            Self::GroupedIntegers(s) => s.groups.push(GroupKeys::default()),
            Self::Bool(v) => v.push(0),
            Self::Utf8(v) => v.groups.push(Default::default()),
            Self::Binary(v) => v.groups.push(Default::default()),
            Self::Variant(v) => v.groups.push(Default::default()),
            Self::I32(s) => s.groups.push(Default::default()),
            Self::I64(s) => s.groups.push(Default::default()),
            Self::Decimal(s) => s.groups.push(Default::default()),
        }
    }
    pub(super) fn reserve(&mut self, extra: usize) {
        match self {
            Self::Null => {}
            Self::GroupedIntegers(s) => s.groups.reserve(extra),
            Self::Bool(v) => v.reserve(extra),
            Self::Utf8(v) => v.groups.reserve(extra),
            Self::Binary(v) => v.groups.reserve(extra),
            Self::Variant(v) => v.groups.reserve(extra),
            Self::I32(s) => s.groups.reserve(extra),
            Self::I64(s) => s.groups.reserve(extra),
            Self::Decimal(s) => s.groups.reserve(extra),
        }
    }
    pub(super) fn merge(&mut self, d: usize, other: &Self, s: usize) {
        match (self, other) {
            (Self::Null, Self::Null) => {}
            (Self::GroupedIntegers(a), Self::GroupedIntegers(b)) => a.merge(d, b, s),
            (Self::Bool(a), Self::Bool(b)) => a[d] |= b[s],
            (Self::Utf8(a), Self::Utf8(b)) => a.merge(d, b, s),
            (Self::Binary(a), Self::Binary(b)) => a.merge(d, b, s, |v| v.len()),
            (Self::Variant(a), Self::Variant(b)) => a.merge(d, b, s, |v| v.as_bytes().len()),
            (Self::I32(a), Self::I32(b)) => a.merge_keys(d, b, s),
            (Self::I64(a), Self::I64(b)) => a.merge_keys(d, b, s),
            (Self::Decimal(a), Self::Decimal(b)) => a.merge(d, b, s, |_| 0),
            _ => unreachable!(),
        }
    }
    pub(super) fn add(&mut self, g: usize, v: &ScalarValue) {
        match (self, v) {
            (Self::GroupedIntegers(a), v) => match v {
                ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => a.add(g, *x),
                ScalarValue::Int32(x) | ScalarValue::Date32(x) => a.add(g, i64::from(*x)),
                ScalarValue::Null(_) => {}
                _ => unreachable!("only signed 32/64 bit grouped keys use pair slots"),
            },
            (Self::Bool(a), ScalarValue::Boolean(v)) => a[g] |= 1 << u8::from(*v),
            (Self::Utf8(a), ScalarValue::Utf8(v)) => a.add(g, v.as_bytes()),
            (Self::Binary(a), ScalarValue::Binary(v)) => a.insert_bytes(g, v),
            (Self::Variant(a), ScalarValue::Variant(v)) => {
                if !a.groups[g].contains(v) {
                    a.insert(g, v.clone(), v.as_bytes().len());
                }
            }
            (Self::I32(a), ScalarValue::Float32(v)) => {
                a.insert_key(g, canonical_f32_bits(*v) as i32);
            }
            (Self::I64(a), ScalarValue::Float64(v)) => {
                a.insert_key(g, canonical_f64_bits(*v) as i64);
            }
            (Self::I32(a), ScalarValue::Int32(v) | ScalarValue::Date32(v)) => {
                a.insert_key(g, *v);
            }
            (Self::I64(a), ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v)) => {
                a.insert_key(g, *v);
            }
            (Self::I32(a), ScalarValue::Int8(v)) => {
                a.insert_key(g, *v as i32);
            }
            (Self::I32(a), ScalarValue::Int16(v)) => {
                a.insert_key(g, *v as i32);
            }
            (Self::I32(a), ScalarValue::UInt8(v)) => {
                a.insert_key(g, *v as i32);
            }
            (Self::I32(a), ScalarValue::UInt16(v)) => {
                a.insert_key(g, *v as i32);
            }
            (Self::I32(a), ScalarValue::UInt32(v)) => {
                a.insert_key(g, *v as i32);
            }
            (Self::I64(a), ScalarValue::UInt64(v)) => {
                a.insert_key(g, *v as i64);
            }
            (Self::Decimal(a), ScalarValue::Decimal128(v, ..)) => {
                a.insert(g, *v, 0);
            }
            (_, ScalarValue::Null(_)) => {}
            _ => unreachable!(),
        }
    }
    pub(super) fn update(&mut self, v: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        fn insert<T: Copy + Eq + std::hash::Hash>(
            sets: &mut IntegerGroups<T>,
            vals: &[T],
            rows: impl Iterator<Item = (usize, usize)>,
        ) {
            for (g, r) in rows {
                sets.insert_key(g, vals[r]);
            }
        }
        let valid = v.nulls();
        let rows = rows.filter(|(_, r)| valid.is_none_or(|b| b.is_set(*r)));
        match (self, v) {
            (Self::Null, _) => {}
            (
                Self::GroupedIntegers(s),
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. },
            ) => {
                for (g, r) in rows {
                    s.add(g, values[r]);
                }
            }
            (
                Self::GroupedIntegers(s),
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. },
            ) => {
                for (g, r) in rows {
                    s.add(g, i64::from(values[r]));
                }
            }
            (Self::Bool(s), FlatVector::Boolean { values, .. }) => {
                for (g, r) in rows {
                    s[g] |= 1 << u8::from(values.is_set(r));
                }
            }
            (Self::Utf8(s), FlatVector::Utf8 { views, buffers, .. }) => {
                for (g, r) in rows {
                    s.add(g, views[r].as_bytes(buffers));
                }
            }
            (Self::Binary(s), FlatVector::Binary { views, buffers, .. }) => {
                for (g, r) in rows {
                    s.insert_bytes(g, views[r].0.as_bytes(buffers));
                }
            }
            (Self::Variant(s), FlatVector::Variant { slices, arena, .. }) => {
                let arena_s = arena.as_slice();
                for (g, r) in rows {
                    let val = slices[r].as_variant(arena_s).to_owned();
                    let size = val.as_bytes().len();
                    s.insert(g, val, size);
                }
            }
            (Self::I32(s), FlatVector::Float32 { values, .. }) => {
                for (g, r) in rows {
                    s.insert_key(g, canonical_f32_bits(values[r]) as i32);
                }
            }
            (Self::I64(s), FlatVector::Float64 { values, .. }) => {
                for (g, r) in rows {
                    s.insert_key(g, canonical_f64_bits(values[r]) as i64);
                }
            }
            (
                Self::I32(s),
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. },
            ) => insert(s, values.as_slice(), rows),
            (
                Self::I64(s),
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. },
            ) => insert(s, values.as_slice(), rows),
            (Self::I32(s), FlatVector::Int8 { values, .. }) => {
                for (g, r) in rows {
                    s.insert_key(g, values[r] as i32);
                }
            }
            (Self::I32(s), FlatVector::Int16 { values, .. }) => {
                for (g, r) in rows {
                    s.insert_key(g, values[r] as i32);
                }
            }
            (Self::I32(s), FlatVector::UInt8 { values, .. }) => {
                for (g, r) in rows {
                    s.insert_key(g, values[r] as i32);
                }
            }
            (Self::I32(s), FlatVector::UInt16 { values, .. }) => {
                for (g, r) in rows {
                    s.insert_key(g, values[r] as i32);
                }
            }
            (Self::I32(s), FlatVector::UInt32 { values, .. }) => {
                for (g, r) in rows {
                    s.insert_key(g, values[r] as i32);
                }
            }
            (Self::I64(s), FlatVector::UInt64 { values, .. }) => {
                for (g, r) in rows {
                    s.insert_key(g, values[r] as i64);
                }
            }
            (Self::Decimal(s), FlatVector::Decimal128 { values, .. }) => {
                for (g, r) in rows {
                    s.insert(g, values[r], 0);
                }
            }
            _ => unreachable!(),
        }
    }
    pub(super) fn emit(&self, start: usize, end: usize) -> Arc<Vector> {
        let mut v = MutableBuffer::with_capacity(end - start);
        for i in start..end {
            v.push(match self {
                Self::Null => 0,
                Self::GroupedIntegers(s) => s.groups[i].len(),
                Self::Bool(s) => s[i].count_ones() as usize,
                Self::Utf8(s) => s.groups[i].len,
                Self::Binary(s) => s.groups[i].len(),
                Self::Variant(s) => s.groups[i].len(),
                Self::I32(s) => s.groups[i].len(),
                Self::I64(s) => s.groups[i].len(),
                Self::Decimal(s) => s.groups[i].len(),
            } as i64);
        }
        Arc::new(Vector::Flat(FlatVector::Int64 {
            values: v.freeze(),
            nulls: None,
        }))
    }

    pub(super) fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Null => 0,
            Self::GroupedIntegers(s) => s.bytes(),
            Self::Bool(v) => v.capacity(),
            Self::I32(sets) => sets.bytes(),
            Self::I64(sets) => sets.bytes(),
            Self::Decimal(sets) => sets.bytes(),
            Self::Utf8(sets) => sets.bytes(),
            Self::Binary(sets) => sets.bytes(),
            Self::Variant(sets) => sets.bytes(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grouped_pairs_merge_wide_and_packed_keys_without_losing_multiplicity() {
        let mut left = GroupedIntegers::default();
        let mut right = GroupedIntegers::default();
        left.groups.resize_with(4, GroupKeys::default);
        right.groups.resize_with(2, GroupKeys::default);
        for key in (0..12).chain([i64::MIN, i64::MAX, -1, 0]) {
            right.add(1, key);
            left.add(2, key);
        }
        left.merge(0, &right, 1);
        left.merge(2, &right, 1);
        left.merge(3, &right, 0);
        assert_eq!(
            left.groups.iter().map(GroupKeys::len).collect::<Vec<_>>(),
            [15, 0, 15, 0]
        );
        assert_eq!(
            left.bytes(),
            left.groups.capacity() * size_of::<GroupKeys>()
                + left.groups.iter().map(GroupKeys::heap_bytes).sum::<usize>()
        );
        for key in -75..75 {
            right.add(0, key);
        }
        left.merge(1, &right, 0);
        left.merge(1, &right, 0);
        assert_eq!(left.groups[1].len(), 150);
        assert_eq!(
            left.bytes(),
            left.groups.capacity() * size_of::<GroupKeys>()
                + left.groups.iter().map(GroupKeys::heap_bytes).sum::<usize>()
        );
    }

    #[test]
    fn inline_numeric_sets_promote_on_new_keys_and_merge_exactly() {
        let mut dst = IntegerGroups::<i64>::new();
        dst.groups.resize_with(3, Default::default);
        let base = dst.bytes();
        for key in [i64::MIN, 0, -1, i64::MAX, i64::MIN, 0, 0] {
            dst.insert_key(0, key);
        }
        assert_eq!(dst.bytes(), base);
        assert!(matches!(dst.groups[0], IntegerSet::Inline { len: 4, .. }));
        let mut other = IntegerGroups::<i64>::new();
        other.groups.resize_with(2, Default::default);
        for key in [-1, i64::MAX, 5, 6, 7] {
            other.insert_key(0, key);
        }
        dst.merge_keys(0, &other, 0);
        assert!(matches!(dst.groups[0], IntegerSet::Inline { len: 7, .. }));
        assert_eq!(dst.bytes(), base);
        dst.insert_key(0, 8);
        assert!(matches!(&dst.groups[0], IntegerSet::Hashed(set) if set.len() == 8));
        let promoted = dst.bytes();
        assert!(promoted > base);
        dst.merge_keys(0, &other, 0);
        assert_eq!(dst.bytes(), promoted);
        for key in 0..64 {
            other.insert_key(1, key);
        }
        dst.merge_keys(1, &other, 1);
        assert_eq!(dst.groups[1].len(), 64);
        assert_eq!(dst.groups[2].len(), 0);
        dst.merge_keys(0, &other, 1);
        assert_eq!(dst.groups[0].len(), 67);
    }

    #[test]
    fn string_set_accounting_matches_live_storage_after_growth_and_merge() {
        let mut dst = StringGroups::default();
        dst.groups.resize_with(2, StringSet::default);
        let payload = |i| format!("repeated string with a common prefix {i}");
        for i in 0..100 {
            dst.add(i % 2, payload(i).as_bytes());
        }
        let before = dst.bytes();
        dst.add(1, payload(11).as_bytes());
        assert_eq!(dst.bytes(), before);
        let mut src = StringGroups::default();
        src.groups.push(StringSet::default());
        src.add(0, payload(11).as_bytes());
        src.add(0, b"");
        src.add(0, b"new distinct text beyond the inline limit");
        dst.merge(1, &src, 0);
        dst.merge(1, &src, 0);
        assert_eq!(dst.groups[1].len, 52);
        assert_eq!(
            dst.slots_bytes,
            dst.groups
                .iter()
                .map(|s| s.slots.capacity() * size_of::<StringSlot>())
                .sum::<usize>()
        );
        // A large value occupies one sealed page; the empty key and its neighbor
        // remain distinguishable after merging across pages.
        let large = vec![b'x'; 90_000];
        src.add(0, &large);
        src.add(0, b"next page");
        dst.merge(1, &src, 0);
        let bytes = dst.bytes();
        dst.merge(1, &src, 0);
        assert_eq!(dst.bytes(), bytes);
        assert_eq!(dst.groups[1].len, 54);
        assert!(!dst.arena.buffers.is_empty());
        let mut collision = StringGroups::default();
        collision.groups.push(StringSet::default());
        for value in [b"one", b"two", b"one"] {
            collision.insert(0, value, 7);
        }
        assert_eq!(collision.groups[0].len, 2);
    }
}
