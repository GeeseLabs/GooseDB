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
use goose_ir::hash::TableSet;
use goose_vector::Bitmap;

use super::adaptive::run_partition_merge_tasks;
use super::*;
use crate::error::ExecError;

/// Number of radix partitions for high-cardinality distinct aggregation.
/// Chosen so each partition's open-addressing table fits in per-core L2 cache
/// at 10M distinct 64-bit keys (~39K keys -> 64K slots -> 512 KiB).
pub const DISTINCT_RADIX_PARTS: usize = 256;

/// Distinct keys in one driver before promoting a flat local table to radix
/// staging or pre-aggregated partitions.
const LOCAL_PROMOTE_THRESHOLD: usize = 8_192;

/// Minimum total elements across drivers before spawning parallel partition tasks.
const PARALLEL_MERGE_MIN_ITEMS: usize = 16_384;

/// Initial staged-row watermark in `Radix` mode before sampling partition 0 for
/// low-uniqueness duplicate tails.
const RADIX_DUP_CHECK_START: usize = 131_072;

/// Cap on simultaneously active radix-staged groups per `GroupedIntegers` table,
/// bounding per-driver metadata overhead while covering few-group and skewed-key
/// workloads.
const MAX_GROUPED_RADIX_SETS: usize = 16;

/// Fast bijective 64-bit integer mixer (SplitMix64 finalizer).
/// Provides uniform avalanche across both the top 8 bits (radix partition) and
/// the low bits (open-addressing home slot).
#[inline(always)]
pub(crate) fn mix_u64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Primitive integer key supported by [`FlatIntSet`] and [`RadixIntDistinct`].
pub trait IntKey: Copy + Eq + Default + Send + Sync + 'static {
    const ZERO: Self;
    fn hash_key(self) -> u64;

    #[inline(always)]
    fn partition(self) -> usize {
        (self.hash_key() >> 56) as usize
    }
}

impl IntKey for i32 {
    const ZERO: Self = 0;

    #[inline(always)]
    fn hash_key(self) -> u64 {
        mix_u64(self as u32 as u64)
    }
}

impl IntKey for i64 {
    const ZERO: Self = 0;

    #[inline(always)]
    fn hash_key(self) -> u64 {
        mix_u64(self as u64)
    }
}

impl IntKey for i128 {
    const ZERO: Self = 0;

    #[inline(always)]
    fn hash_key(self) -> u64 {
        mix_u64((self as u64) ^ mix_u64((self >> 64) as u64))
    }
}

/// Compact open-addressing primitive hash set using `T::ZERO` as the empty-slot
/// sentinel and a side boolean for zero so every bit pattern is supported with
/// zero per-slot metadata overhead.
#[derive(Clone)]
pub struct FlatIntSet<T: IntKey> {
    slots: Vec<T>,
    len: usize,
    has_zero: bool,
}

impl<T: IntKey> Default for FlatIntSet<T> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            len: 0,
            has_zero: false,
        }
    }
}

impl<T: IntKey> FlatIntSet<T> {
    pub fn with_capacity(min_items: usize) -> Self {
        if min_items == 0 {
            return Self::default();
        }
        let cap = Self::slots_for(min_items);
        Self {
            slots: vec![T::ZERO; cap],
            len: 0,
            has_zero: false,
        }
    }

    #[inline]
    fn slots_for(items: usize) -> usize {
        ((items.saturating_mul(8) / 5).saturating_add(1))
            .max(16)
            .next_power_of_two()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len + usize::from(self.has_zero)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0 && !self.has_zero
    }

    #[inline]
    pub fn heap_bytes(&self) -> usize {
        self.slots.capacity().saturating_mul(size_of::<T>())
    }

    pub fn reserve_for(&mut self, total_items: usize) {
        if total_items == 0 {
            return;
        }
        let needed = Self::slots_for(total_items);
        if needed > self.slots.len() {
            self.grow_to(needed);
        }
    }

    #[cold]
    #[inline(never)]
    fn grow_to(&mut self, new_cap: usize) {
        let mut next = vec![T::ZERO; new_cap];
        let mask = new_cap - 1;
        for &val in &self.slots {
            if val != T::ZERO {
                let mut idx = (val.hash_key() as usize) & mask;
                while next[idx] != T::ZERO {
                    idx = (idx + 1) & mask;
                }
                next[idx] = val;
            }
        }
        self.slots = next;
    }

    #[inline]
    pub fn insert(&mut self, value: T) -> bool {
        if value == T::ZERO {
            let was = self.has_zero;
            self.has_zero = true;
            return !was;
        }
        if self.slots.is_empty() {
            self.grow_to(16);
        }
        let mut mask = self.slots.len() - 1;
        let mut idx = (value.hash_key() as usize) & mask;
        loop {
            let slot = self.slots[idx];
            if slot == value {
                return false;
            }
            if slot == T::ZERO {
                if (self.len + 1) * 8 > self.slots.len() * 5 {
                    self.grow_to(self.slots.len() * 2);
                    mask = self.slots.len() - 1;
                    idx = (value.hash_key() as usize) & mask;
                    while self.slots[idx] != T::ZERO {
                        idx = (idx + 1) & mask;
                    }
                }
                self.slots[idx] = value;
                self.len += 1;
                return true;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline]
    pub fn insert_slice(&mut self, values: &[T]) {
        for &v in values {
            self.insert(v);
        }
    }

    pub fn visit(&self, mut visit: impl FnMut(T)) {
        if self.has_zero {
            visit(T::ZERO);
        }
        for &val in &self.slots {
            if val != T::ZERO {
                visit(val);
            }
        }
    }

    pub fn merge_from(&mut self, other: &Self) {
        self.has_zero |= other.has_zero;
        if other.len == 0 {
            return;
        }
        if self.len == 0 {
            self.slots = other.slots.clone();
            self.len = other.len;
            return;
        }
        for &val in &other.slots {
            if val != T::ZERO {
                self.insert(val);
            }
        }
    }

    pub fn merge_take(&mut self, other: &mut Self) {
        self.has_zero |= other.has_zero;
        other.has_zero = false;
        if other.len == 0 {
            return;
        }
        if other.len > self.len {
            std::mem::swap(&mut self.slots, &mut other.slots);
            std::mem::swap(&mut self.len, &mut other.len);
        }
        let donor = std::mem::take(&mut other.slots);
        other.len = 0;
        for val in donor {
            if val != T::ZERO {
                self.insert(val);
            }
        }
    }
}

#[inline(always)]
fn push_radix_item<T: IntKey>(parts: &mut [Vec<T>], staged_cap_bytes: &mut usize, v: T) {
    let buf = &mut parts[v.partition()];
    let old_cap = buf.capacity();
    buf.push(v);
    let new_cap = buf.capacity();
    if new_cap != old_cap {
        *staged_cap_bytes += (new_cap - old_cap) * size_of::<T>();
    }
}

/// Adaptive 3-state primitive distinct accumulator:
/// - `Local`: single L1/L2-resident [`FlatIntSet`] for low/medium cardinality.
/// - `Radix`: 256 lock-free scatter vectors for high cardinality, with an
///   automatic duplicate-tail fold into `Partitioned` if uniqueness drops.
/// - `Partitioned`: 256 pre-aggregated [`FlatIntSet`] partitions for repeated
///   medium/high cardinality streams.
/// - `Finalized`: exact cardinality produced by parallel partition finalize.
#[derive(Clone)]
pub enum RadixIntDistinct<T: IntKey> {
    Local {
        set: FlatIntSet<T>,
        rows_seen: usize,
    },
    Radix {
        parts: Vec<Vec<T>>,
        staged_rows: usize,
        next_dup_check: usize,
        staged_cap_bytes: usize,
    },
    Partitioned {
        parts: Vec<FlatIntSet<T>>,
        bytes: usize,
    },
    Finalized(usize),
}

impl<T: IntKey> Default for RadixIntDistinct<T> {
    fn default() -> Self {
        Self::Local {
            set: FlatIntSet::default(),
            rows_seen: 0,
        }
    }
}

impl<T: IntKey> RadixIntDistinct<T> {
    pub fn promote_from_set(set: FlatIntSet<T>) -> Self {
        let mut parts: Vec<Vec<T>> = (0..DISTINCT_RADIX_PARTS)
            .map(|_| Vec::with_capacity(64))
            .collect();
        let mut staged_cap_bytes = parts
            .iter()
            .map(|v| v.capacity() * size_of::<T>())
            .sum::<usize>();
        let staged_rows = set.len();
        set.visit(|v| push_radix_item(&mut parts, &mut staged_cap_bytes, v));
        Self::Radix {
            parts,
            staged_rows,
            next_dup_check: RADIX_DUP_CHECK_START / 2,
            staged_cap_bytes,
        }
    }

    #[inline]
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Local { set, .. } => set.heap_bytes(),
            Self::Radix {
                parts,
                staged_cap_bytes,
                ..
            } => parts.capacity() * size_of::<Vec<T>>() + *staged_cap_bytes,
            Self::Partitioned { parts, bytes } => {
                parts.capacity() * size_of::<FlatIntSet<T>>() + *bytes
            }
            Self::Finalized(_) => 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::Local { set, .. } => set.is_empty(),
            Self::Radix { staged_rows, .. } => *staged_rows == 0,
            Self::Partitioned { parts, .. } => parts.iter().all(FlatIntSet::is_empty),
            Self::Finalized(n) => *n == 0,
        }
    }

    #[cold]
    #[inline(never)]
    fn maybe_promote_local(&mut self) {
        let Self::Local { set, rows_seen } = self else {
            return;
        };
        if set.len() < LOCAL_PROMOTE_THRESHOLD {
            return;
        }
        let unique = set.len();
        let seen = *rows_seen;
        let old_set = std::mem::take(set);
        if unique.saturating_mul(4) >= seen {
            *self = Self::promote_from_set(old_set);
            if let Self::Radix { next_dup_check, .. } = self {
                *next_dup_check = RADIX_DUP_CHECK_START;
            }
        } else {
            let mut parts: Vec<FlatIntSet<T>> = (0..DISTINCT_RADIX_PARTS)
                .map(|_| FlatIntSet::default())
                .collect();
            let mut bytes = 0usize;
            old_set.visit(|v| {
                let p = &mut parts[v.partition()];
                let before = p.heap_bytes();
                p.insert(v);
                bytes += p.heap_bytes() - before;
            });
            *self = Self::Partitioned { parts, bytes };
        }
    }

    #[cold]
    #[inline(never)]
    fn maybe_fold_duplicate_tail(&mut self) {
        let Self::Radix {
            parts,
            staged_rows,
            next_dup_check,
            ..
        } = self
        else {
            return;
        };
        if *staged_rows < *next_dup_check {
            return;
        }
        // Sample partition 0 (~1/256 of staged rows) to detect low-uniqueness tails
        // in O(staged_rows / 256) time without slowing high-cardinality streams.
        let sample = &parts[0];
        if sample.len() >= 64 {
            let mut probe = FlatIntSet::with_capacity(sample.len().min(1024));
            probe.insert_slice(sample);
            if probe.len().saturating_mul(4) < sample.len() {
                let raw_parts = std::mem::take(parts);
                let mut dedup_parts: Vec<FlatIntSet<T>> = Vec::with_capacity(DISTINCT_RADIX_PARTS);
                let mut bytes = 0usize;
                for (idx, buf) in raw_parts.into_iter().enumerate() {
                    let s = if idx == 0 {
                        std::mem::take(&mut probe)
                    } else {
                        let mut s = FlatIntSet::default();
                        s.insert_slice(&buf);
                        s
                    };
                    bytes += s.heap_bytes();
                    dedup_parts.push(s);
                }
                *self = Self::Partitioned {
                    parts: dedup_parts,
                    bytes,
                };
                return;
            }
        }
        *next_dup_check = next_dup_check.saturating_mul(2);
    }

    #[inline]
    pub fn add(&mut self, value: T) {
        match self {
            Self::Local { set, rows_seen } => {
                *rows_seen += 1;
                set.insert(value);
                if set.len() >= LOCAL_PROMOTE_THRESHOLD {
                    self.maybe_promote_local();
                }
            }
            Self::Radix {
                parts,
                staged_rows,
                next_dup_check,
                staged_cap_bytes,
            } => {
                *staged_rows += 1;
                push_radix_item(parts, staged_cap_bytes, value);
                if *staged_rows >= *next_dup_check {
                    self.maybe_fold_duplicate_tail();
                }
            }
            Self::Partitioned { parts, bytes } => {
                let p = &mut parts[value.partition()];
                let before = p.heap_bytes();
                p.insert(value);
                *bytes += p.heap_bytes() - before;
            }
            Self::Finalized(_) => unreachable!("inserting into finalized distinct accumulator"),
        }
    }

    pub fn insert_slice(&mut self, mut values: &[T]) {
        if values.is_empty() {
            return;
        }
        if matches!(self, Self::Local { .. }) {
            // Chunk initial dense batches while in Local so promotion triggers near
            // LOCAL_PROMOTE_THRESHOLD instead of oversizing a single Local table.
            const LOCAL_CHUNK: usize = 4_096;
            while !values.is_empty() {
                let Self::Local { set, rows_seen } = self else {
                    break;
                };
                let take = values.len().min(LOCAL_CHUNK);
                let (head, tail) = values.split_at(take);
                *rows_seen += head.len();
                set.insert_slice(head);
                values = tail;
                if set.len() >= LOCAL_PROMOTE_THRESHOLD {
                    self.maybe_promote_local();
                }
            }
            if values.is_empty() {
                return;
            }
        }
        match self {
            Self::Local { set, rows_seen } => {
                *rows_seen += values.len();
                set.insert_slice(values);
            }
            Self::Radix {
                parts,
                staged_rows,
                next_dup_check,
                staged_cap_bytes,
            } => {
                *staged_rows += values.len();
                for &v in values {
                    push_radix_item(parts, staged_cap_bytes, v);
                }
                if *staged_rows >= *next_dup_check {
                    self.maybe_fold_duplicate_tail();
                }
            }
            Self::Partitioned { parts, bytes } => {
                for &v in values {
                    let p = &mut parts[v.partition()];
                    let before = p.heap_bytes();
                    p.insert(v);
                    *bytes += p.heap_bytes() - before;
                }
            }
            Self::Finalized(_) => unreachable!("inserting into finalized distinct accumulator"),
        }
    }

    pub fn insert_iter(&mut self, iter: impl Iterator<Item = T>) {
        for v in iter {
            self.add(v);
        }
    }

    pub fn visit(&self, mut visit: impl FnMut(T)) {
        match self {
            Self::Local { set, .. } => set.visit(visit),
            Self::Radix { parts, .. } => {
                for buf in parts {
                    for &v in buf {
                        visit(v);
                    }
                }
            }
            Self::Partitioned { parts, .. } => {
                for s in parts {
                    s.visit(&mut visit);
                }
            }
            Self::Finalized(_) => {}
        }
    }

    pub fn distinct_count(&self) -> usize {
        match self {
            Self::Local { set, .. } => set.len(),
            Self::Partitioned { parts, .. } => parts.iter().map(FlatIntSet::len).sum(),
            Self::Finalized(n) => *n,
            Self::Radix { parts, .. } => {
                let mut total = 0usize;
                for buf in parts {
                    if !buf.is_empty() {
                        let mut s = FlatIntSet::with_capacity(buf.len().min(4096));
                        s.insert_slice(buf);
                        total += s.len();
                    }
                }
                total
            }
        }
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            *self = other.clone();
            return;
        }
        other.visit(|v| self.add(v));
    }

    pub fn merge_take(&mut self, other: &mut Self) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            *self = std::mem::take(other);
            return;
        }
        match (self, other) {
            (Self::Local { set: a, .. }, Self::Local { set: b, .. }) => {
                a.merge_take(b);
            }
            (
                Self::Radix {
                    parts: pa,
                    staged_rows: ra,
                    staged_cap_bytes: ba,
                    ..
                },
                Self::Radix {
                    parts: pb,
                    staged_rows: rb,
                    staged_cap_bytes: bb,
                    ..
                },
            ) => {
                for (a, b) in pa.iter_mut().zip(pb.iter_mut()) {
                    if !b.is_empty() {
                        let old = a.capacity();
                        a.extend_from_slice(b);
                        let new_cap = a.capacity();
                        if new_cap != old {
                            *ba += (new_cap - old) * size_of::<T>();
                        }
                        b.clear();
                    }
                }
                *ra += *rb;
                *rb = 0;
                *bb = pb.iter().map(|v| v.capacity() * size_of::<T>()).sum();
            }
            (
                Self::Partitioned {
                    parts: pa,
                    bytes: ba,
                },
                Self::Partitioned {
                    parts: pb,
                    bytes: bb,
                },
            ) => {
                for (a, b) in pa.iter_mut().zip(pb.iter_mut()) {
                    let before = a.heap_bytes();
                    a.merge_take(b);
                    *ba = ba.saturating_sub(before).saturating_add(a.heap_bytes());
                }
                *bb = 0;
            }
            (dst, src) => {
                let taken = std::mem::take(src);
                taken.visit(|v| dst.add(v));
            }
        }
    }

    pub fn scatter_into_buckets(
        self,
        per_part_raw: &mut [Vec<Vec<T>>],
        per_part_sets: &mut [Vec<FlatIntSet<T>>],
    ) {
        match self {
            Self::Local { set, .. } => {
                if set.is_empty() {
                    return;
                }
                let mut local_buckets: Vec<Vec<T>> =
                    (0..DISTINCT_RADIX_PARTS).map(|_| Vec::new()).collect();
                set.visit(|v| local_buckets[v.partition()].push(v));
                for (p, buf) in local_buckets.into_iter().enumerate() {
                    if !buf.is_empty() {
                        per_part_raw[p].push(buf);
                    }
                }
            }
            Self::Radix { parts, .. } => {
                for (p, buf) in parts.into_iter().enumerate() {
                    if !buf.is_empty() {
                        per_part_raw[p].push(buf);
                    }
                }
            }
            Self::Partitioned { parts, .. } => {
                for (p, set) in parts.into_iter().enumerate() {
                    if !set.is_empty() {
                        per_part_sets[p].push(set);
                    }
                }
            }
            Self::Finalized(_) => {}
        }
    }

    pub fn dedup_radix_partition(
        raw_slices: Vec<Vec<T>>,
        mut sets: Vec<FlatIntSet<T>>,
    ) -> usize {
        let mut acc = if let Some((best, _)) =
            sets.iter().enumerate().max_by_key(|(_, s)| s.len())
        {
            sets.swap_remove(best)
        } else {
            FlatIntSet::default()
        };
        for mut s in sets {
            acc.merge_take(&mut s);
        }
        let total_raw: usize = raw_slices.iter().map(Vec::len).sum();
        if total_raw > 0 {
            let mut slices = raw_slices.into_iter();
            if let Some(first) = slices.next() {
                if acc.is_empty() {
                    acc.reserve_for(first.len().min(4_096));
                }
                let before = acc.len();
                let first_len = first.len();
                acc.insert_slice(&first);
                let added = acc.len() - before;
                let remaining = total_raw.saturating_sub(first_len);
                if remaining > 0 && added > 0 && first_len > 0 {
                    let est = ((remaining as u128).saturating_mul(added as u128)
                        / (first_len as u128)) as usize;
                    let est = est.saturating_add(est / 16).min(remaining);
                    acc.reserve_for(acc.len().saturating_add(est));
                }
                for slice in slices {
                    acc.insert_slice(&slice);
                }
            }
        }
        acc.len()
    }

    pub fn finalize_parallel(
        mut states: Vec<Self>,
        num_drivers: usize,
    ) -> exn::Result<usize, ExecError> {
        let all_local = states.iter().all(|s| matches!(s, Self::Local { .. }));
        if all_local {
            let total_items: usize = states
                .iter()
                .map(|s| match s {
                    Self::Local { set, .. } => set.len(),
                    _ => 0,
                })
                .sum();
            if num_drivers <= 1 || total_items < PARALLEL_MERGE_MIN_ITEMS {
                let mut sets: Vec<FlatIntSet<T>> = states
                    .into_iter()
                    .filter_map(|s| match s {
                        Self::Local { set, .. } if !set.is_empty() => Some(set),
                        _ => None,
                    })
                    .collect();
                let mut base = if let Some((best, _)) =
                    sets.iter().enumerate().max_by_key(|(_, s)| s.len())
                {
                    sets.swap_remove(best)
                } else {
                    return Ok(0);
                };
                for mut other in sets {
                    base.merge_take(&mut other);
                }
                return Ok(base.len());
            }
        }
        let mut per_part_raw: Vec<Vec<Vec<T>>> =
            (0..DISTINCT_RADIX_PARTS).map(|_| Vec::new()).collect();
        let mut per_part_sets: Vec<Vec<FlatIntSet<T>>> =
            (0..DISTINCT_RADIX_PARTS).map(|_| Vec::new()).collect();
        let mut finalized_sum = 0usize;
        for st in states.drain(..) {
            if let Self::Finalized(n) = st {
                finalized_sum += n;
            } else {
                st.scatter_into_buckets(&mut per_part_raw, &mut per_part_sets);
            }
        }
        let tasks: Vec<(Vec<Vec<T>>, Vec<FlatIntSet<T>>)> = per_part_raw
            .into_iter()
            .zip(per_part_sets)
            .filter(|(raw, sets)| !raw.is_empty() || !sets.is_empty())
            .collect();
        let counts = run_partition_merge_tasks(tasks, num_drivers, |(raw, sets)| {
            Ok(vec![Self::dedup_radix_partition(raw, sets)])
        })?;
        Ok(finalized_sum + counts.into_iter().sum::<usize>())
    }
}

/// Keep the allocation estimate incrementally. A reservation check after each
/// input batch must not revisit values retained by earlier batches.
pub struct GroupSets<S> {
    pub groups: Vec<S>,
    bytes: usize,
}

impl<S> Default for GroupSets<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> GroupSets<S> {
    pub fn new() -> Self {
        Self {
            groups: Vec::new(),
            bytes: 0,
        }
    }

    pub fn bytes(&self) -> usize {
        self.groups.capacity() * std::mem::size_of::<S>() + self.bytes
    }
}

type HashGroups<T> = GroupSets<TableSet<T>>;
impl<T: Eq + std::hash::Hash> HashGroups<T> {
    pub fn insert(&mut self, group: usize, value: T, payload: usize) {
        let set = &mut self.groups[group];
        let old = set.capacity();
        if set.insert(value) {
            self.bytes += (set.capacity() - old) * (std::mem::size_of::<T>() + 1) + payload;
        }
    }

    pub fn merge(&mut self, dst: usize, other: &Self, src: usize, payload: impl Fn(&T) -> usize)
    where
        T: Clone,
    {
        for key in &other.groups[src] {
            if !self.groups[dst].contains(key) {
                self.insert(dst, key.clone(), payload(key));
            }
        }
    }

    pub fn merge_take(
        &mut self,
        dst: usize,
        other: &mut Self,
        src: usize,
        payload: impl Fn(&T) -> usize,
    ) {
        if other.groups[src].is_empty() {
            return;
        }
        let donor = std::mem::take(&mut other.groups[src]);
        if self.groups[dst].is_empty() {
            let cap = donor.capacity();
            let extra: usize = donor.iter().map(&payload).sum();
            let added = cap * (std::mem::size_of::<T>() + 1) + extra;
            self.groups[dst] = donor;
            self.bytes += added;
            other.bytes = other.bytes.saturating_sub(added);
            return;
        }
        let donor_bytes = donor.capacity() * (std::mem::size_of::<T>() + 1)
            + donor.iter().map(&payload).sum::<usize>();
        other.bytes = other.bytes.saturating_sub(donor_bytes);
        for key in donor {
            let p = payload(&key);
            self.insert(dst, key, p);
        }
    }
}

#[derive(Clone, Copy, Default)]
pub struct StringSlot {
    hash: u32,
    buffer: u32,
    offset: u32,
}

impl StringSlot {
    pub fn bytes<'a>(&self, arena: &'a table::StringArena) -> &'a [u8] {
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
pub struct StringSet {
    pub slots: Vec<StringSlot>,
    pub len: usize,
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
pub struct StringGroups {
    pub groups: Vec<StringSet>,
    pub arena: table::StringArena,
    pub slots_bytes: usize,
    sealed_bytes: usize,
}

impl StringGroups {
    pub fn insert(&mut self, group: usize, value: &[u8], hash: u32) {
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

    pub fn add(&mut self, group: usize, value: &[u8]) {
        self.insert(
            group,
            value,
            (goose_ir::hash::hash_bytes(value) as u32).max(1),
        );
    }

    pub fn merge(&mut self, dst: usize, other: &Self, src: usize) {
        for slot in other.groups[src].slots.iter().filter(|e| e.hash != 0) {
            self.insert(dst, slot.bytes(&other.arena), slot.hash);
        }
    }

    pub fn bytes(&self) -> usize {
        size_of::<Self>()
            + self.groups.capacity() * size_of::<StringSet>()
            + self.slots_bytes
            + self.sealed_bytes
            + self.arena.tail.capacity()
            + self.arena.buffers.capacity() * size_of::<goose_vector::StringBuffer>()
    }
}

fn finalize_global_utf8_parallel(
    drivers: Vec<Box<StringGroups>>,
    num_drivers: usize,
) -> exn::Result<usize, ExecError> {
    let total_entries: usize = drivers
        .iter()
        .map(|g| g.groups.first().map_or(0, |s| s.len))
        .sum();
    if total_entries == 0 {
        return Ok(0);
    }
    if num_drivers <= 1 || total_entries < 4_096 {
        let mut drivers = drivers;
        let best = drivers
            .iter()
            .enumerate()
            .max_by_key(|(_, g)| g.groups.first().map_or(0, |s| s.len))
            .map(|(i, _)| i)
            .unwrap_or(0);
        let mut base = drivers.swap_remove(best);
        for other in &drivers {
            if !other.groups.is_empty() && other.groups[0].len > 0 {
                base.merge(0, other, 0);
            }
        }
        return Ok(base.groups.first().map_or(0, |s| s.len));
    }
    let mut buckets: Vec<Vec<(usize, StringSlot)>> =
        (0..DISTINCT_RADIX_PARTS).map(|_| Vec::new()).collect();
    for (d_idx, drv) in drivers.iter().enumerate() {
        if let Some(set) = drv.groups.first() {
            for &slot in &set.slots {
                if slot.hash != 0 {
                    let p = ((slot.hash >> 24) as usize) & (DISTINCT_RADIX_PARTS - 1);
                    buckets[p].push((d_idx, slot));
                }
            }
        }
    }
    let tasks: Vec<Vec<(usize, StringSlot)>> =
        buckets.into_iter().filter(|b| !b.is_empty()).collect();
    let drivers_ref = &drivers;
    let counts = run_partition_merge_tasks(tasks, num_drivers, |entries| {
        let cap = ((entries.len().saturating_mul(8) / 5).saturating_add(1))
            .max(16)
            .next_power_of_two();
        let mask = cap - 1;
        let mut table: Vec<(u32, &[u8])> = vec![(0, &[]); cap];
        let mut unique = 0usize;
        for (d_idx, slot) in entries {
            let h = slot.hash;
            let bytes = slot.bytes(&drivers_ref[d_idx].arena);
            let mut idx = (mix_u64(u64::from(h)) as usize) & mask;
            loop {
                let (eh, eb) = table[idx];
                if eh == 0 {
                    table[idx] = (h, bytes);
                    unique += 1;
                    break;
                }
                if eh == h && eb == bytes {
                    break;
                }
                idx = (idx + 1) & mask;
            }
        }
        Ok(vec![unique])
    })?;
    Ok(counts.into_iter().sum())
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

/// Maximum linear-scan size for narrow 32-bit keys (fits in one 64-byte cache line).
const NARROW_MAX_KEYS: usize = 16;

pub enum IntegerSet<T: IntKey> {
    Inline { keys: [T; INLINE_KEYS], len: u8 },
    Hashed(FlatIntSet<T>),
}

impl<T: IntKey> Default for IntegerSet<T> {
    fn default() -> Self {
        Self::Inline {
            keys: [T::default(); INLINE_KEYS],
            len: 0,
        }
    }
}

impl<T: IntKey> IntegerSet<T> {
    pub fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Hashed(set) => set.len(),
        }
    }

    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Inline { .. } => 0,
            Self::Hashed(set) => set.heap_bytes(),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

pub type IntegerGroups<T> = GroupSets<IntegerSet<T>>;

impl<T: IntKey> IntegerGroups<T> {
    pub fn insert_key(&mut self, group: usize, value: T) {
        let entry = &mut self.groups[group];
        let before = match entry {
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
                let mut set = FlatIntSet::with_capacity(INLINE_KEYS * 2);
                set.insert_slice(keys);
                set.insert(value);
                self.bytes += set.heap_bytes();
                *entry = IntegerSet::Hashed(set);
                return;
            }
            IntegerSet::Hashed(set) => set.heap_bytes(),
        };
        let IntegerSet::Hashed(set) = entry else {
            unreachable!()
        };
        set.insert(value);
        let after = set.heap_bytes();
        if after != before {
            self.bytes = self.bytes.saturating_sub(before).saturating_add(after);
        }
    }

    pub fn merge_keys(&mut self, dst: usize, other: &Self, src: usize) {
        match &other.groups[src] {
            IntegerSet::Inline { keys, len } => keys[..usize::from(*len)]
                .iter()
                .for_each(|&v| self.insert_key(dst, v)),
            IntegerSet::Hashed(set) => set.visit(|v| self.insert_key(dst, v)),
        }
    }

    pub fn merge_keys_take(&mut self, dst: usize, other: &mut Self, src: usize) {
        let src_before = other.groups[src].heap_bytes();
        let dst_before = self.groups[dst].heap_bytes();
        match (&mut self.groups[dst], &mut other.groups[src]) {
            (IntegerSet::Inline { len: 0, .. }, donor) => {
                self.groups[dst] = std::mem::take(donor);
                self.bytes = self
                    .bytes
                    .saturating_sub(dst_before)
                    .saturating_add(self.groups[dst].heap_bytes());
                other.bytes = other.bytes.saturating_sub(src_before);
            }
            (IntegerSet::Hashed(a), IntegerSet::Hashed(b)) => {
                a.merge_take(b);
                self.bytes = self
                    .bytes
                    .saturating_sub(dst_before)
                    .saturating_add(a.heap_bytes());
                other.bytes = other.bytes.saturating_sub(src_before);
            }
            (IntegerSet::Inline { keys, len }, IntegerSet::Hashed(b)) => {
                let n = usize::from(*len);
                let mut moved = std::mem::take(b);
                for &k in &keys[..n] {
                    moved.insert(k);
                }
                let after = moved.heap_bytes();
                self.groups[dst] = IntegerSet::Hashed(moved);
                self.bytes = self.bytes.saturating_sub(dst_before).saturating_add(after);
                other.bytes = other.bytes.saturating_sub(src_before);
            }
            (_, IntegerSet::Inline { keys, len }) => {
                let n = usize::from(*len);
                let copied = *keys;
                *len = 0;
                for &v in &copied[..n] {
                    self.insert_key(dst, v);
                }
            }
        }
    }
}

/// Most integer groups contain only a few distinct values. Store common narrow
/// values contiguously, promote to a flat hash table for wide/medium sets, and
/// upgrade large per-group sets to radix-partitioned staging.
#[derive(Clone)]
pub enum GroupKeys {
    Inline { keys: [i32; INLINE_KEYS], len: u8 },
    Narrow(Vec<i32>),
    Hashed(Box<FlatIntSet<i64>>),
    Large(Box<RadixIntDistinct<i64>>),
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
    pub fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Narrow(keys) => keys.len(),
            Self::Hashed(keys) => keys.len(),
            Self::Large(large) => large.distinct_count(),
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::Inline { len, .. } => *len == 0,
            Self::Narrow(keys) => keys.is_empty(),
            Self::Hashed(keys) => keys.is_empty(),
            Self::Large(large) => large.is_empty(),
        }
    }

    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Inline { .. } => 0,
            Self::Narrow(v) => v.capacity() * size_of::<i32>(),
            Self::Hashed(s) => size_of::<FlatIntSet<i64>>() + s.heap_bytes(),
            Self::Large(l) => size_of::<RadixIntDistinct<i64>>() + l.heap_bytes(),
        }
    }

    pub fn visit(&self, mut visit: impl FnMut(i64)) {
        match self {
            Self::Inline { keys, len } => keys[..usize::from(*len)]
                .iter()
                .for_each(|&v| visit(v.into())),
            Self::Narrow(keys) => keys.iter().for_each(|&v| visit(v.into())),
            Self::Hashed(keys) => keys.visit(visit),
            Self::Large(large) => large.visit(visit),
        }
    }

    pub fn add(&mut self, value: i64) -> usize {
        let before = self.heap_bytes();
        self.add_inner(value, false);
        self.heap_bytes().saturating_sub(before)
    }

    fn add_inner(&mut self, value: i64, allow_radix: bool) -> bool {
        match self {
            Self::Large(large) => {
                large.add(value);
                return false;
            }
            Self::Hashed(keys) => {
                keys.insert(value);
                if allow_radix && keys.len() >= LOCAL_PROMOTE_THRESHOLD {
                    let set = std::mem::take(keys.as_mut());
                    *self = Self::Large(Box::new(RadixIntDistinct::promote_from_set(set)));
                    return true;
                }
                return false;
            }
            _ => {}
        }
        if let Ok(narrow) = i32::try_from(value) {
            match self {
                Self::Inline { keys, len } => {
                    let n = usize::from(*len);
                    if keys[..n].contains(&narrow) {
                        return false;
                    }
                    if n < INLINE_KEYS {
                        keys[n] = narrow;
                        *len += 1;
                        return false;
                    }
                    let mut extended = Vec::with_capacity(NARROW_MAX_KEYS);
                    extended.extend_from_slice(keys);
                    extended.push(narrow);
                    *self = Self::Narrow(extended);
                    return false;
                }
                Self::Narrow(keys) => {
                    if keys.contains(&narrow) {
                        return false;
                    }
                    // Bound linear membership checks to one 64-byte cache line.
                    if keys.len() < NARROW_MAX_KEYS {
                        keys.push(narrow);
                        return false;
                    }
                }
                Self::Hashed(_) | Self::Large(_) => unreachable!(),
            }
        }
        let mut hashed = FlatIntSet::with_capacity(self.len() + 1);
        self.visit(|v| {
            hashed.insert(v);
        });
        hashed.insert(value);
        *self = Self::Hashed(Box::new(hashed));
        false
    }

    pub(crate) fn into_radix_distinct(self) -> RadixIntDistinct<i64> {
        match self {
            Self::Large(large) => *large,
            Self::Hashed(set) => RadixIntDistinct::Local {
                rows_seen: set.len(),
                set: *set,
            },
            Self::Inline { keys, len } => {
                let mut set = FlatIntSet::with_capacity(usize::from(len));
                for &k in &keys[..usize::from(len)] {
                    set.insert(i64::from(k));
                }
                RadixIntDistinct::Local {
                    rows_seen: set.len(),
                    set,
                }
            }
            Self::Narrow(keys) => {
                let mut set = FlatIntSet::with_capacity(keys.len());
                for k in keys {
                    set.insert(i64::from(k));
                }
                RadixIntDistinct::Local {
                    rows_seen: set.len(),
                    set,
                }
            }
        }
    }

    pub(crate) fn estimated_work(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Narrow(v) => v.len(),
            Self::Hashed(s) => s.len(),
            Self::Large(l) => match l.as_ref() {
                RadixIntDistinct::Local { set, .. } => set.len(),
                RadixIntDistinct::Radix { staged_rows, .. } => *staged_rows,
                RadixIntDistinct::Partitioned { parts, .. } => {
                    parts.iter().map(FlatIntSet::len).sum()
                }
                RadixIntDistinct::Finalized(_) => 0,
            },
        }
    }
}

#[derive(Default)]
pub struct GroupedIntegers {
    pub groups: Vec<GroupKeys>,
    bytes: usize,
    radix_groups: usize,
}

impl GroupedIntegers {
    pub fn add(&mut self, group: usize, value: i64) {
        let allow_radix = self.radix_groups < MAX_GROUPED_RADIX_SETS;
        let entry = &mut self.groups[group];
        let before = entry.heap_bytes();
        let promoted = entry.add_inner(value, allow_radix);
        let after = entry.heap_bytes();
        if after != before {
            self.bytes = self.bytes.saturating_sub(before).saturating_add(after);
        }
        if promoted {
            self.radix_groups += 1;
        }
    }

    pub fn merge(&mut self, dst: usize, other: &Self, src: usize) {
        let values = &other.groups[src];
        if values.is_empty() {
            return;
        }
        if self.groups[dst].is_empty() {
            let before = self.groups[dst].heap_bytes();
            self.groups[dst] = values.clone();
            if matches!(self.groups[dst], GroupKeys::Large(_)) {
                self.radix_groups += 1;
            }
            self.bytes = self
                .bytes
                .saturating_sub(before)
                .saturating_add(self.groups[dst].heap_bytes());
        } else {
            values.visit(|value| self.add(dst, value));
        }
    }

    pub fn merge_take(&mut self, dst: usize, other: &mut Self, src: usize) {
        if other.groups[src].is_empty() {
            return;
        }
        let dst_before = self.groups[dst].heap_bytes();
        let src_before = other.groups[src].heap_bytes();
        let src_was_large = matches!(other.groups[src], GroupKeys::Large(_));
        if self.groups[dst].is_empty() {
            self.groups[dst] = std::mem::take(&mut other.groups[src]);
            if src_was_large {
                self.radix_groups += 1;
                other.radix_groups = other.radix_groups.saturating_sub(1);
            }
            self.bytes = self
                .bytes
                .saturating_sub(dst_before)
                .saturating_add(self.groups[dst].heap_bytes());
            other.bytes = other.bytes.saturating_sub(src_before);
            return;
        }
        match (&mut self.groups[dst], &mut other.groups[src]) {
            (GroupKeys::Hashed(a), GroupKeys::Hashed(b)) => {
                a.merge_take(b);
                self.bytes = self
                    .bytes
                    .saturating_sub(dst_before)
                    .saturating_add(self.groups[dst].heap_bytes());
                other.bytes = other.bytes.saturating_sub(src_before);
                other.groups[src] = GroupKeys::default();
            }
            (GroupKeys::Large(a), GroupKeys::Large(b)) => {
                a.merge_take(b);
                self.bytes = self
                    .bytes
                    .saturating_sub(dst_before)
                    .saturating_add(self.groups[dst].heap_bytes());
                other.bytes = other.bytes.saturating_sub(src_before);
                other.radix_groups = other.radix_groups.saturating_sub(1);
                other.groups[src] = GroupKeys::default();
            }
            (GroupKeys::Large(a), donor) => {
                let moved = std::mem::take(donor);
                moved.visit(|v| a.add(v));
                self.bytes = self
                    .bytes
                    .saturating_sub(dst_before)
                    .saturating_add(self.groups[dst].heap_bytes());
                other.bytes = other.bytes.saturating_sub(src_before);
            }
            (dst_slot, GroupKeys::Large(_)) => {
                let mut large = match std::mem::take(&mut other.groups[src]) {
                    GroupKeys::Large(l) => l,
                    _ => unreachable!(),
                };
                other.radix_groups = other.radix_groups.saturating_sub(1);
                other.bytes = other.bytes.saturating_sub(src_before);
                dst_slot.visit(|v| large.add(v));
                *dst_slot = GroupKeys::Large(large);
                self.radix_groups += 1;
                self.bytes = self
                    .bytes
                    .saturating_sub(dst_before)
                    .saturating_add(dst_slot.heap_bytes());
            }
            (_, _) => {
                let moved = std::mem::take(&mut other.groups[src]);
                other.bytes = other.bytes.saturating_sub(src_before);
                moved.visit(|v| self.add(dst, v));
            }
        }
    }

    pub(crate) fn take_group(&mut self, group: usize) -> GroupKeys {
        let before = self.groups[group].heap_bytes();
        let was_large = matches!(self.groups[group], GroupKeys::Large(_));
        let taken = std::mem::take(&mut self.groups[group]);
        self.bytes = self.bytes.saturating_sub(before);
        if was_large {
            self.radix_groups = self.radix_groups.saturating_sub(1);
        }
        taken
    }

    pub(crate) fn set_finalized(&mut self, group: usize, count: usize) {
        let before = self.groups[group].heap_bytes();
        let was_large = matches!(self.groups[group], GroupKeys::Large(_));
        self.groups[group] = GroupKeys::Large(Box::new(RadixIntDistinct::Finalized(count)));
        let after = self.groups[group].heap_bytes();
        self.bytes = self.bytes.saturating_sub(before).saturating_add(after);
        if !was_large {
            self.radix_groups += 1;
        }
    }

    pub fn bytes(&self) -> usize {
        self.groups.capacity() * size_of::<GroupKeys>() + self.bytes
    }
}

pub enum DistinctCounts {
    Null,
    GlobalFinalized(usize),
    GlobalI32(Box<RadixIntDistinct<i32>>),
    GlobalI64(Box<RadixIntDistinct<i64>>),
    GlobalI128(Box<RadixIntDistinct<i128>>),
    GroupedIntegers(Box<GroupedIntegers>),
    I32(IntegerGroups<i32>),
    I64(IntegerGroups<i64>),
    Utf8(Box<StringGroups>),
    Binary(HashGroups<Box<[u8]>>),
    Variant(HashGroups<goose_ir::VariantValue>),
    Bool(Vec<u8>),
    Decimal(IntegerGroups<i128>),
}

impl DistinctCounts {
    pub fn new(dt: &DataType) -> Self {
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

    pub(super) fn global(dt: &DataType) -> Self {
        match dt {
            DataType::Int8
            | DataType::Int16
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::Int32
            | DataType::Date32
            | DataType::Float32 => Self::GlobalI32(Box::default()),
            DataType::UInt64 | DataType::Int64 | DataType::TimestampMicros | DataType::Float64 => {
                Self::GlobalI64(Box::default())
            }
            DataType::Decimal(..) => Self::GlobalI128(Box::default()),
            _ => Self::new(dt),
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

    pub fn push(&mut self) {
        match self {
            Self::Null
            | Self::GlobalFinalized(_)
            | Self::GlobalI32(_)
            | Self::GlobalI64(_)
            | Self::GlobalI128(_) => {}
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
            Self::Null
            | Self::GlobalFinalized(_)
            | Self::GlobalI32(_)
            | Self::GlobalI64(_)
            | Self::GlobalI128(_) => {}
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

    pub fn merge(&mut self, d: usize, other: &Self, s: usize) {
        match (self, other) {
            (Self::Null, Self::Null) => {}
            (Self::GlobalI32(a), Self::GlobalI32(b)) => a.merge_from(b),
            (Self::GlobalI64(a), Self::GlobalI64(b)) => a.merge_from(b),
            (Self::GlobalI128(a), Self::GlobalI128(b)) => a.merge_from(b),
            (Self::GroupedIntegers(a), Self::GroupedIntegers(b)) => a.merge(d, b, s),
            (Self::Bool(a), Self::Bool(b)) => a[d] |= b[s],
            (Self::Utf8(a), Self::Utf8(b)) => a.merge(d, b, s),
            (Self::Binary(a), Self::Binary(b)) => a.merge(d, b, s, |v| v.len()),
            (Self::Variant(a), Self::Variant(b)) => a.merge(d, b, s, |v| v.as_bytes().len()),
            (Self::I32(a), Self::I32(b)) => a.merge_keys(d, b, s),
            (Self::I64(a), Self::I64(b)) => a.merge_keys(d, b, s),
            (Self::Decimal(a), Self::Decimal(b)) => a.merge_keys(d, b, s),
            _ => unreachable!(),
        }
    }

    pub fn merge_take(&mut self, d: usize, other: &mut Self, s: usize) {
        match (self, other) {
            (Self::Null, Self::Null) => {}
            (Self::GlobalI32(a), Self::GlobalI32(b)) => a.merge_take(b),
            (Self::GlobalI64(a), Self::GlobalI64(b)) => a.merge_take(b),
            (Self::GlobalI128(a), Self::GlobalI128(b)) => a.merge_take(b),
            (Self::GroupedIntegers(a), Self::GroupedIntegers(b)) => a.merge_take(d, b, s),
            (Self::Bool(a), Self::Bool(b)) => a[d] |= b[s],
            (Self::Utf8(a), Self::Utf8(b)) => a.merge(d, b, s),
            (Self::Binary(a), Self::Binary(b)) => a.merge_take(d, b, s, |v| v.len()),
            (Self::Variant(a), Self::Variant(b)) => a.merge_take(d, b, s, |v| v.as_bytes().len()),
            (Self::I32(a), Self::I32(b)) => a.merge_keys_take(d, b, s),
            (Self::I64(a), Self::I64(b)) => a.merge_keys_take(d, b, s),
            (Self::Decimal(a), Self::Decimal(b)) => a.merge_keys_take(d, b, s),
            _ => unreachable!(),
        }
    }

    /// Parallel global finalization across all driver states for one `COUNT(DISTINCT)` column.
    pub(crate) fn finalize_global_parallel(
        mut cols: Vec<Self>,
        num_drivers: usize,
    ) -> exn::Result<Self, ExecError> {
        match cols.first() {
            None => Ok(Self::GlobalFinalized(0)),
            Some(Self::Null) => Ok(Self::Null),
            Some(Self::GlobalI32(_)) => {
                let states: Vec<_> = cols
                    .into_iter()
                    .map(|c| match c {
                        Self::GlobalI32(s) => *s,
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Self::GlobalFinalized(RadixIntDistinct::finalize_parallel(
                    states,
                    num_drivers,
                )?))
            }
            Some(Self::GlobalI64(_)) => {
                let states: Vec<_> = cols
                    .into_iter()
                    .map(|c| match c {
                        Self::GlobalI64(s) => *s,
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Self::GlobalFinalized(RadixIntDistinct::finalize_parallel(
                    states,
                    num_drivers,
                )?))
            }
            Some(Self::GlobalI128(_)) => {
                let states: Vec<_> = cols
                    .into_iter()
                    .map(|c| match c {
                        Self::GlobalI128(s) => *s,
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Self::GlobalFinalized(RadixIntDistinct::finalize_parallel(
                    states,
                    num_drivers,
                )?))
            }
            Some(Self::Utf8(_)) => {
                let states: Vec<_> = cols
                    .into_iter()
                    .map(|c| match c {
                        Self::Utf8(s) => s,
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Self::GlobalFinalized(finalize_global_utf8_parallel(
                    states,
                    num_drivers,
                )?))
            }
            _ => {
                let mut base = cols.remove(0);
                for mut other in cols {
                    base.merge_take(0, &mut other, 0);
                }
                Ok(base)
            }
        }
    }

    pub fn add(&mut self, g: usize, v: &ScalarValue) {
        match (self, v) {
            (Self::GlobalI32(a), v) => match v {
                ScalarValue::Float32(x) => a.add(canonical_f32_bits(*x) as i32),
                ScalarValue::Int32(x) | ScalarValue::Date32(x) => a.add(*x),
                ScalarValue::Int8(x) => a.add(i32::from(*x)),
                ScalarValue::Int16(x) => a.add(i32::from(*x)),
                ScalarValue::UInt8(x) => a.add(i32::from(*x)),
                ScalarValue::UInt16(x) => a.add(i32::from(*x)),
                ScalarValue::UInt32(x) => a.add(*x as i32),
                ScalarValue::Null(_) => {}
                _ => unreachable!(),
            },
            (Self::GlobalI64(a), v) => match v {
                ScalarValue::Float64(x) => a.add(canonical_f64_bits(*x) as i64),
                ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => a.add(*x),
                ScalarValue::UInt64(x) => a.add(*x as i64),
                ScalarValue::Null(_) => {}
                _ => unreachable!(),
            },
            (Self::GlobalI128(a), v) => match v {
                ScalarValue::Decimal128(x, ..) => a.add(*x),
                ScalarValue::Null(_) => {}
                _ => unreachable!(),
            },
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
                a.insert_key(g, *v);
            }
            (_, ScalarValue::Null(_)) => {}
            _ => unreachable!(),
        }
    }

    /// Direct global-batch update avoiding per-row `(0, r)` tuple dispatch and
    /// indexing into `groups[0]` on every row.
    pub(crate) fn update_global(
        &mut self,
        v: &FlatVector,
        active_count: usize,
        active_rows: &[usize],
    ) {
        fn insert_global_slice<T: IntKey>(
            dst: &mut RadixIntDistinct<T>,
            vals: &[T],
            nulls: Option<&Bitmap>,
            active_count: usize,
            active_rows: &[usize],
        ) {
            if active_rows.is_empty() {
                let slice = &vals[..active_count];
                match nulls {
                    None => dst.insert_slice(slice),
                    Some(bm) => dst.insert_iter(
                        slice
                            .iter()
                            .enumerate()
                            .filter(|(r, _)| bm.is_set(*r))
                            .map(|(_, &val)| val),
                    ),
                }
            } else {
                match nulls {
                    None => dst.insert_iter(active_rows.iter().map(|&r| vals[r])),
                    Some(bm) => dst.insert_iter(
                        active_rows
                            .iter()
                            .copied()
                            .filter(|&r| bm.is_set(r))
                            .map(|r| vals[r]),
                    ),
                }
            }
        }

        fn insert_global_mapped<S: Copy, T: IntKey>(
            dst: &mut RadixIntDistinct<T>,
            vals: &[S],
            nulls: Option<&Bitmap>,
            active_count: usize,
            active_rows: &[usize],
            map: impl Fn(S) -> T,
        ) {
            if active_rows.is_empty() {
                let slice = &vals[..active_count];
                match nulls {
                    None => dst.insert_iter(slice.iter().copied().map(map)),
                    Some(bm) => dst.insert_iter(
                        slice
                            .iter()
                            .enumerate()
                            .filter(|(r, _)| bm.is_set(*r))
                            .map(|(_, &val)| map(val)),
                    ),
                }
            } else {
                match nulls {
                    None => dst.insert_iter(active_rows.iter().map(|&r| map(vals[r]))),
                    Some(bm) => dst.insert_iter(
                        active_rows
                            .iter()
                            .copied()
                            .filter(|&r| bm.is_set(r))
                            .map(|r| map(vals[r])),
                    ),
                }
            }
        }

        match (self, v) {
            (Self::GlobalI64(dst), FlatVector::Int64 { values, nulls })
            | (Self::GlobalI64(dst), FlatVector::TimestampMicros { values, nulls }) => {
                insert_global_slice(
                    dst,
                    values.as_slice(),
                    nulls.as_ref(),
                    active_count,
                    active_rows,
                );
            }
            (Self::GlobalI64(dst), FlatVector::UInt64 { values, nulls }) => {
                insert_global_mapped(
                    dst,
                    values.as_slice(),
                    nulls.as_ref(),
                    active_count,
                    active_rows,
                    |x| x as i64,
                );
            }
            (Self::GlobalI64(dst), FlatVector::Float64 { values, nulls }) => {
                insert_global_mapped(
                    dst,
                    values.as_slice(),
                    nulls.as_ref(),
                    active_count,
                    active_rows,
                    |x| canonical_f64_bits(x) as i64,
                );
            }
            (Self::GlobalI32(dst), FlatVector::Int32 { values, nulls })
            | (Self::GlobalI32(dst), FlatVector::Date32 { values, nulls }) => {
                insert_global_slice(
                    dst,
                    values.as_slice(),
                    nulls.as_ref(),
                    active_count,
                    active_rows,
                );
            }
            (Self::GlobalI32(dst), FlatVector::Float32 { values, nulls }) => {
                insert_global_mapped(
                    dst,
                    values.as_slice(),
                    nulls.as_ref(),
                    active_count,
                    active_rows,
                    |x| canonical_f32_bits(x) as i32,
                );
            }
            (Self::GlobalI32(dst), v) => {
                let nulls = v.nulls();
                goose_vector::for_each_int_flat!(
                    v,
                    |values, _| {
                        insert_global_mapped(
                            dst,
                            values.as_slice(),
                            nulls,
                            active_count,
                            active_rows,
                            |x| i128::from(x) as i32,
                        );
                    },
                    unreachable!()
                );
            }
            (Self::GlobalI128(dst), FlatVector::Decimal128 { values, nulls, .. }) => {
                insert_global_slice(
                    dst,
                    values.as_slice(),
                    nulls.as_ref(),
                    active_count,
                    active_rows,
                );
            }
            (other, v) => {
                if active_rows.is_empty() {
                    other.update(v, (0..active_count).map(|r| (0, r)));
                } else {
                    other.update(v, active_rows.iter().map(|&r| (0, r)));
                }
            }
        }
    }

    pub fn update(&mut self, v: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        fn insert<T: IntKey>(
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
            (Self::GlobalI32(s), v) => match v {
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                    s.insert_iter(rows.map(|(_, r)| values[r]));
                }
                FlatVector::Float32 { values, .. } => {
                    s.insert_iter(rows.map(|(_, r)| canonical_f32_bits(values[r]) as i32));
                }
                v => goose_vector::for_each_int_flat!(
                    v,
                    |values, _| {
                        s.insert_iter(rows.map(|(_, r)| i128::from(values[r]) as i32));
                    },
                    unreachable!()
                ),
            },
            (Self::GlobalI64(s), v) => match v {
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                    s.insert_iter(rows.map(|(_, r)| values[r]));
                }
                FlatVector::Float64 { values, .. } => {
                    s.insert_iter(rows.map(|(_, r)| canonical_f64_bits(values[r]) as i64));
                }
                FlatVector::UInt64 { values, .. } => {
                    s.insert_iter(rows.map(|(_, r)| values[r] as i64));
                }
                _ => unreachable!(),
            },
            (Self::GlobalI128(s), FlatVector::Decimal128 { values, .. }) => {
                s.insert_iter(rows.map(|(_, r)| values[r]));
            }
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
            (Self::I32(s), v) => match v {
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                    insert(s, values.as_slice(), rows);
                }
                FlatVector::Float32 { values, .. } => {
                    for (g, r) in rows {
                        s.insert_key(g, canonical_f32_bits(values[r]) as i32);
                    }
                }
                v => goose_vector::for_each_int_flat!(
                    v,
                    |values, _| {
                        for (g, r) in rows {
                            s.insert_key(g, i128::from(values[r]) as i32);
                        }
                    },
                    unreachable!()
                ),
            },
            (Self::I64(s), v) => match v {
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                    insert(s, values.as_slice(), rows);
                }
                FlatVector::Float64 { values, .. } => {
                    for (g, r) in rows {
                        s.insert_key(g, canonical_f64_bits(values[r]) as i64);
                    }
                }
                FlatVector::UInt64 { values, .. } => {
                    for (g, r) in rows {
                        s.insert_key(g, values[r] as i64);
                    }
                }
                _ => unreachable!(),
            },
            (Self::Decimal(s), FlatVector::Decimal128 { values, .. }) => {
                insert(s, values.as_slice(), rows);
            }
            _ => unreachable!(),
        }
    }

    pub fn emit(&self, start: usize, end: usize) -> Vector {
        let mut v = MutableBuffer::with_capacity(end - start);
        for i in start..end {
            v.push(match self {
                Self::Null => 0,
                Self::GlobalFinalized(n) => *n,
                Self::GlobalI32(s) => s.distinct_count(),
                Self::GlobalI64(s) => s.distinct_count(),
                Self::GlobalI128(s) => s.distinct_count(),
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
        Vector::Flat(FlatVector::Int64 {
            values: v.freeze(),
            nulls: None,
        })
    }

    pub fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Null | Self::GlobalFinalized(_) => 0,
            Self::GlobalI32(s) => size_of::<RadixIntDistinct<i32>>() + s.heap_bytes(),
            Self::GlobalI64(s) => size_of::<RadixIntDistinct<i64>>() + s.heap_bytes(),
            Self::GlobalI128(s) => size_of::<RadixIntDistinct<i128>>() + s.heap_bytes(),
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
