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

//! Immutable attempt segments. A little-endian bucket directory points to
// consecutive
//! offset/length pairs in the index; data frames retain their existing wire encoding.

use std::cmp::Reverse;
use std::ops::Range;
use std::sync::Arc;

use goose_vector::ShuffleSegmentId;
use goose_vector::ShuffleSegmentWriter;
use goose_vector::ShuffleStore;

use super::DistributedError;
use super::protocol::ChunkPayload;
use super::protocol::ChunkRun;
use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;

const MAGIC: &[u8; 8] = b"GOOSSEG1";
const HEADER: usize = 24;
const ENTRY: usize = 12;
const RECORD_CHARGE: usize = size_of::<(u16, u64, u64, u32)>() + ENTRY;
const INDEX_PREFIX_BYTES: usize = 64 << 10;
pub(super) const WINDOW: usize = 8 << 20;

fn max_adaptive_stage_bytes(pool: &MemoryPool) -> usize {
    if pool.is_bounded() {
        return (pool.limit_bytes() / 8).clamp(128 << 20, 1024 << 20);
    }
    goose_common::GlobalContext::current()
        .memory_capacity_bytes()
        .map(|bytes| (bytes / 16).clamp(128 << 20, 1024 << 20))
        .unwrap_or(256 << 20)
}

/// Resolves the staging buffer of a producer that writes to `num_owners` consumers.
///
/// A store that requests no staging streams frames directly. Otherwise the buffer
/// grows so that every consumer can accumulate a full [`WINDOW`], up to
/// [`max_adaptive_stage_bytes`]. A bounded pool further caps it at an eighth of its
/// limit and a quarter of its current headroom. A buffer smaller than two upload
/// blocks disables staging.
fn adaptive_stage_limit(
    requested: usize,
    num_owners: usize,
    block: usize,
    pool: &MemoryPool,
) -> usize {
    if requested == 0 {
        return 0;
    }
    let desired = requested
        .max(num_owners.saturating_mul(WINDOW))
        .min(max_adaptive_stage_bytes(pool));
    if !pool.is_bounded() {
        return desired;
    }
    let capped = desired
        .min(pool.limit_bytes() / 8)
        .min(pool.available_bytes() / 4);
    if capped >= block.saturating_mul(2) {
        capped
    } else {
        0
    }
}

/// Bytes charged for one staged frame: its payload plus the staging entry.
fn staged_charge(len: usize) -> usize {
    len.saturating_add(size_of::<(u16, u64, Vec<u8>)>())
}

/// Multipart backends may hold `concurrency` in-flight parts plus the current block while an
/// encoder copies a slice from a larger frame into the next owned write.
pub(super) fn writer_workspace(block: usize) -> usize {
    writer_workspace_for(block, 1)
}

pub(super) fn writer_workspace_for(block: usize, concurrency: usize) -> usize {
    block.saturating_mul(concurrency.max(1).saturating_add(2))
}

/// Cap on the resident segment directories and entry slices of one stage's consumers.
pub(super) fn directory_budget(limit: usize) -> usize {
    (limit / 16).min(8 * WINDOW)
}

pub(super) fn read_workspace(len: usize) -> usize {
    // The primary, a possible hedge and conversion to contiguous bytes can
    // overlap. Oversized frames also own their destination across window reads.
    let request = len.min(WINDOW).saturating_mul(3);
    if len > WINDOW {
        len.saturating_add(request)
    } else {
        request
    }
}

pub(super) fn segment_id(job: u64, run: ChunkRun) -> ShuffleSegmentId {
    id(job, run)
}

pub(super) fn index_prefix_budget(pool: &Arc<MemoryPool>) -> usize {
    INDEX_PREFIX_BYTES.min(pool.available_bytes().max(HEADER))
}

fn id(job: u64, run: ChunkRun) -> ShuffleSegmentId {
    ShuffleSegmentId {
        job,
        attempt: run.attempt,
        fragment: run.fragment,
    }
}

pub(super) struct SealedSegment {
    store: Arc<dyn ShuffleStore>,
    id: ShuffleSegmentId,
    index: Vec<u8>,
    _reservation: MemoryReservation,
}

impl SealedSegment {
    pub(super) fn publish(self, completion: Vec<u8>) -> Result<(), DistributedError> {
        self.store
            .publish(self.id, self.index, completion)
            .map_err(|e| DistributedError::from_io_value(&e))
    }
}

/// Frames staged for one consumer until they are written as one contiguous run.
#[derive(Default)]
struct OwnerStage {
    frames: Vec<(u16, u64, Vec<u8>)>,
    /// Sum of [`staged_charge`] over `frames`.
    bytes: usize,
}

pub(super) struct Publisher<'a> {
    store: &'a Arc<dyn ShuffleStore>,
    id: ShuffleSegmentId,
    writer: Option<Box<dyn ShuffleSegmentWriter + 'a>>,
    block: usize,
    concurrency: usize,
    reserved_block: usize,
    records: Vec<(u16, u64, u64, u32)>,
    buckets: usize,
    bytes: u64,
    reservation: MemoryReservation,
    /// Consumer that reads each bucket. Empty when staging is disabled.
    bucket_owners: Vec<u16>,
    /// Staged frames of each consumer. Empty when staging is disabled.
    owners: Vec<OwnerStage>,
    staged_bytes: usize,
    stage_limit: usize,
    stage_reservation: MemoryReservation,
}

impl<'a> Publisher<'a> {
    /// Opens a segment whose buckets each belong to a distinct consumer.
    #[cfg(test)]
    pub(super) fn open(
        store: &'a Arc<dyn ShuffleStore>,
        job: u64,
        attempt: u64,
        fragment: usize,
        buckets: usize,
        pool: &Arc<MemoryPool>,
    ) -> Result<Self, DistributedError> {
        let bucket_owners: Vec<u16> = (0..buckets)
            .map(|bucket| u16::try_from(bucket).unwrap_or(u16::MAX))
            .collect();
        Self::open_with_owners(store, job, attempt, fragment, &bucket_owners, pool)
    }

    /// Opens the segment of one producer attempt. Bucket `b` is read by consumer
    /// `bucket_owners[b]`, and the segment has `bucket_owners.len()` buckets.
    ///
    /// Staged frames are grouped by consumer so that each flush writes one
    /// consumer's buckets as a single contiguous run.
    pub(super) fn open_with_owners(
        store: &'a Arc<dyn ShuffleStore>,
        job: u64,
        attempt: u64,
        fragment: usize,
        bucket_owners: &[u16],
        pool: &Arc<MemoryPool>,
    ) -> Result<Self, DistributedError> {
        let buckets = bucket_owners.len();
        if buckets == 0 {
            return Err(DistributedError::internal("Shuffle segment needs a bucket"));
        }
        let mut reservation = MemoryReservation::new(Some(pool.clone()), "Packed shuffle writer");
        reservation
            .try_grow((buckets + 1) * 8 + HEADER)
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        let block = store.segment_block_bytes().max(1);
        let max_concurrency = store.segment_upload_concurrency().max(1);
        // Acquire the multipart window before producers can fill the same pool with queued
        // frames, scaling down concurrency when memory is tight so sub-part writes stay viable.
        let mut concurrency = 1usize;
        let mut reserved_block = 0usize;
        if pool.is_bounded() {
            let budget = pool.limit_bytes() / 2;
            let live_budget = pool.available_bytes() / 2;
            for cand in (1..=max_concurrency).rev() {
                let ws = writer_workspace_for(block, cand);
                let fits = if cand > 1 {
                    ws <= budget && ws <= live_budget
                } else {
                    ws <= budget
                };
                if fits {
                    match reservation.try_grow(ws) {
                        Ok(()) => {
                            concurrency = cand;
                            reserved_block = block;
                            break;
                        }
                        Err(e) if cand == 1 => {
                            return Err(DistributedError::from_exec_value(&e));
                        }
                        Err(_) => {}
                    }
                }
            }
        } else {
            concurrency = max_concurrency;
        }
        let num_owners = bucket_owners
            .iter()
            .copied()
            .max()
            .map_or(1, |max| usize::from(max) + 1);
        let mut stage_limit =
            adaptive_stage_limit(store.segment_stage_bytes(), num_owners, block, pool);
        // Without headroom for the ownership tables, frames stream directly.
        let tables = std::mem::size_of_val(bucket_owners) + num_owners * size_of::<OwnerStage>();
        if stage_limit > 0 && reservation.try_grow(tables).is_err() {
            stage_limit = 0;
        }
        let mut owners = Vec::new();
        let bucket_owners = if stage_limit > 0 {
            owners.resize_with(num_owners, OwnerStage::default);
            bucket_owners.to_vec()
        } else {
            Vec::new()
        };
        let mut records = Vec::new();
        if pool.is_bounded() {
            // Reserve initial index metadata capacity up front alongside the upload window so
            // concurrent operators sharing a tight pool cannot starve the writer's first
            // frame records before it finishes publishing.
            let budget_records = (pool.limit_bytes() / 64) / RECORD_CHARGE;
            let mut initial_records = buckets.saturating_mul(4).clamp(64, 512).min(budget_records);
            while initial_records > 0 {
                if reservation
                    .try_grow(initial_records * RECORD_CHARGE)
                    .is_ok()
                {
                    records.reserve_exact(initial_records);
                    break;
                }
                initial_records /= 2;
            }
        }
        let fragment = u32::try_from(fragment)
            .map_err(|_| DistributedError::internal("Invalid shuffle fragment"))?;
        Ok(Self {
            store,
            id: ShuffleSegmentId {
                job,
                attempt,
                fragment,
            },
            writer: None,
            block,
            concurrency,
            reserved_block,
            records,
            buckets,
            bytes: 0,
            reservation,
            bucket_owners,
            owners,
            staged_bytes: 0,
            stage_limit,
            stage_reservation: MemoryReservation::new(Some(pool.clone()), "Packed shuffle staging"),
        })
    }
    pub(super) fn append(
        &mut self,
        bucket: u16,
        seq: u64,
        bytes: Vec<u8>,
    ) -> Result<(), DistributedError> {
        if bytes.is_empty() || u32::try_from(bytes.len()).is_err() {
            return Err(DistributedError::internal("Invalid shuffle frame length"));
        }
        if self.stage_limit == 0 {
            return self.write_chunk(bucket, seq, bytes);
        }
        let owner = self.owner_of(bucket);
        let charge = staged_charge(bytes.len());
        if charge >= self.stage_limit {
            // Write the owner's staged frames first so that its run stays contiguous.
            self.flush_owner(owner)?;
            return self.write_chunk(bucket, seq, bytes);
        }
        while self.staged_bytes.saturating_add(charge) > self.stage_limit {
            if !self.flush_largest_owner()? {
                break;
            }
        }
        let bytes = bytes.into_boxed_slice().into_vec();
        // Under memory pressure, evict staged owners before bypassing the stage.
        while self.stage_reservation.try_grow(charge).is_err() {
            if !self.flush_largest_owner()? {
                return self.write_chunk(bucket, seq, bytes);
            }
        }
        let stage = &mut self.owners[owner];
        stage.frames.push((bucket, seq, bytes));
        stage.bytes += charge;
        self.staged_bytes += charge;
        if self.staged_bytes >= self.stage_limit {
            self.flush_largest_owner()?;
        }
        Ok(())
    }
    fn owner_of(&self, bucket: u16) -> usize {
        self.bucket_owners
            .get(usize::from(bucket))
            .map_or(0, |&owner| usize::from(owner))
            .min(self.owners.len().saturating_sub(1))
    }
    /// Writes the owner holding the most staged bytes, preferring the lowest index on
    /// a tie. The other owners keep accumulating toward a full [`WINDOW`]. Returns
    /// `false` when nothing is staged.
    fn flush_largest_owner(&mut self) -> Result<bool, DistributedError> {
        let largest = self
            .owners
            .iter()
            .enumerate()
            .filter(|(_, stage)| stage.bytes > 0)
            .max_by_key(|&(owner, stage)| (stage.bytes, Reverse(owner)))
            .map(|(owner, _)| owner);
        let Some(owner) = largest else {
            return Ok(false);
        };
        self.flush_owner(owner)?;
        Ok(true)
    }
    /// Writes one owner's staged frames as a single run ordered by `(bucket, seq)`.
    fn flush_owner(&mut self, owner: usize) -> Result<(), DistributedError> {
        let Some(stage) = self.owners.get_mut(owner).map(std::mem::take) else {
            return Ok(());
        };
        self.staged_bytes = self.staged_bytes.saturating_sub(stage.bytes);
        let mut pending = stage.bytes;
        let mut frames = stage.frames;
        frames.sort_unstable_by_key(|&(bucket, seq, _)| (bucket, seq));
        for (bucket, seq, bytes) in frames {
            // Release the charge first: the writer may need that headroom for the frame.
            let charge = staged_charge(bytes.len());
            pending = pending.saturating_sub(charge);
            self.stage_reservation.shrink(charge);
            if let Err(err) = self.write_chunk(bucket, seq, bytes) {
                // The remaining frames of this owner are dropped with the iterator.
                self.stage_reservation.shrink(pending);
                return Err(err);
            }
        }
        Ok(())
    }
    /// Writes every owner's staged frames in owner order.
    fn flush_all_staged(&mut self) -> Result<(), DistributedError> {
        for owner in 0..self.owners.len() {
            self.flush_owner(owner)?;
        }
        self.stage_reservation.clear();
        Ok(())
    }
    fn write_chunk(
        &mut self,
        bucket: u16,
        seq: u64,
        bytes: Vec<u8>,
    ) -> Result<(), DistributedError> {
        let len = u32::try_from(bytes.len())
            .ok()
            .filter(|&n| n != 0)
            .ok_or_else(|| DistributedError::internal("Invalid shuffle frame length"))?;
        if self.records.len() == self.records.capacity() {
            let target = self.records.len().max(8);
            let additional = if self.reservation.try_grow(target * RECORD_CHARGE).is_ok() {
                target
            } else {
                // Under memory pressure, flush staged owners and grow one record at a time
                // instead of failing on a full doubling increment while peer stages hold the pool.
                while self.reservation.try_grow(RECORD_CHARGE).is_err() {
                    if !self.flush_largest_owner()? {
                        self.reservation
                            .try_grow(RECORD_CHARGE)
                            .map_err(|e| DistributedError::from_exec_value(&e))?;
                        break;
                    }
                }
                if self.records.len() < self.records.capacity() {
                    self.reservation.shrink(RECORD_CHARGE);
                    0
                } else {
                    1
                }
            };
            if additional > 0 {
                self.records.reserve_exact(additional);
            }
        }
        self.records.push((bucket, seq, self.bytes, len));
        self.bytes = self
            .bytes
            .checked_add(u64::from(len))
            .ok_or_else(|| DistributedError::internal("Shuffle segment exceeds address space"))?;
        let required = self.bytes.min(self.block as u64) as usize;
        if required > self.reserved_block {
            self.reservation
                .try_grow(writer_workspace_for(
                    required - self.reserved_block,
                    self.concurrency,
                ))
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            self.reserved_block = required;
        }
        if self.writer.is_none() {
            self.writer = Some(
                self.store
                    .segment_writer_concurrent(self.id, self.concurrency)
                    .map_err(|e| DistributedError::from_io_value(&e))?,
            );
        }
        let writer = self.writer.as_mut().expect("open segment");
        if bytes.len() <= self.block {
            // A short payload may have come from a much larger encoder allocation.
            writer
                .append(bytes.into_boxed_slice().into_vec())
                .map_err(|e| DistributedError::from_io_value(&e))?;
        } else {
            // A backend must not pin an entire large frame in its final partial block.
            for part in bytes.chunks(self.block) {
                writer
                    .append(part.to_vec())
                    .map_err(|e| DistributedError::from_io_value(&e))?;
            }
        }
        Ok(())
    }
    pub(super) fn finish(mut self) -> Result<SealedSegment, DistributedError> {
        self.flush_all_staged()?;
        drop(self.stage_reservation);
        self.records.sort_unstable_by_key(|&(b, s, _, _)| (b, s));
        let directory = (self.buckets + 1) * 8;
        let mut index = Vec::with_capacity(HEADER + directory + self.records.len() * ENTRY);
        index.extend_from_slice(MAGIC);
        index.extend_from_slice(&self.bytes.to_le_bytes());
        index.extend_from_slice(&(self.buckets as u64).to_le_bytes());
        let mut start = 0;
        for bucket in 0..=self.buckets {
            index.extend_from_slice(&(start as u64).to_le_bytes());
            let count = self.records[start..].partition_point(|r| usize::from(r.0) == bucket);
            if self.records[start..start + count]
                .iter()
                .enumerate()
                .any(|(i, r)| r.1 != i as u64)
            {
                return Err(DistributedError::internal(
                    "Incomplete shuffle frame sequence",
                ));
            }
            start += count;
        }
        for (_, _, offset, len) in self.records {
            index.extend_from_slice(&offset.to_le_bytes());
            index.extend_from_slice(&len.to_le_bytes());
        }
        if let Some(mut writer) = self.writer {
            writer
                .finish()
                .map_err(|e| DistributedError::from_io_value(&e))?;
        }
        self.reservation
            .try_resize(index.capacity())
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        Ok(SealedSegment {
            store: self.store.clone(),
            id: self.id,
            index,
            _reservation: self.reservation,
        })
    }
}
fn corrupt() -> exn::Exn<ExecError> {
    ExecError::data_corruption("Invalid packed shuffle index").into()
}
fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().expect("8-byte field"))
}
struct OwnedBytes {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}
struct FrameSlice {
    data: Arc<OwnedBytes>,
    range: Range<usize>,
}
impl AsRef<[u8]> for FrameSlice {
    fn as_ref(&self) -> &[u8] {
        &self.data.bytes[self.range.clone()]
    }
}

pub(super) struct Segment {
    id: ShuffleSegmentId,
    store: Arc<dyn ShuffleStore>,
    data_bytes: u64,
    buckets: usize,
    index_bytes: u64,
    /// Cumulative entry count before each bucket, plus the total. Absent only when the
    /// pool cannot hold it.
    directory: Option<Vec<u64>>,
    /// Resident `(offset, len)` entries of the buckets this consumer reads.
    entries: Option<ResidentEntries>,
    _reservation: MemoryReservation,
}

/// Index entries `first..first + bytes.len() / ENTRY`.
struct ResidentEntries {
    first: u64,
    bytes: Vec<u8>,
}

impl ResidentEntries {
    fn get(&self, entry: u64) -> Option<&[u8]> {
        let at = usize::try_from(entry.checked_sub(self.first)?).ok()?;
        self.bytes.get(at.checked_mul(ENTRY)?..)?.get(..ENTRY)
    }
}

/// Smallest contiguous entry span covering `buckets`, or every entry when `None`.
fn entry_span(directory: &[u64], buckets: Option<&[u16]>) -> Range<u64> {
    let total = directory[directory.len() - 1];
    let Some(buckets) = buckets else {
        return 0..total;
    };
    let spans = buckets
        .iter()
        .map(|&bucket| usize::from(bucket))
        .filter(|&bucket| bucket + 1 < directory.len())
        .map(|bucket| directory[bucket]..directory[bucket + 1])
        .filter(|span| !span.is_empty());
    let (first, end) = spans.fold((u64::MAX, 0), |(first, end), span| {
        (first.min(span.start), end.max(span.end))
    });
    if first < end { first..end } else { 0..0 }
}

impl Segment {
    #[cfg(test)]
    pub(super) fn open(
        store: &Arc<dyn ShuffleStore>,
        job: u64,
        run: ChunkRun,
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<Self, ExecError> {
        let id = id(job, run);
        let prefix_bytes = index_prefix_budget(pool);
        let prefetched = store
            .segment_index_prefix(id, prefix_bytes)
            .map_err(ExecError::from_io)?;
        Self::open_with_prefix(store, job, run, pool, prefetched)
    }

    /// Opens a segment and keeps the entries of every bucket resident when they fit.
    #[cfg(test)]
    pub(super) fn open_with_prefix(
        store: &Arc<dyn ShuffleStore>,
        job: u64,
        run: ChunkRun,
        pool: &Arc<MemoryPool>,
        prefetched: (u64, Vec<u8>),
    ) -> exn::Result<Self, ExecError> {
        Self::open_with_prefix_for_buckets(store, job, run, pool, prefetched, None)
    }

    /// Opens a segment from a prefetched index prefix.
    ///
    /// The bucket directory always stays resident when the pool admits it. Only the
    /// entries of `buckets` (every bucket when `None`) are loaded, in at most one range
    /// read, so a consumer holds about `1 / consumers` of a large index. Entries of other
    /// buckets are read on demand.
    pub(super) fn open_with_prefix_for_buckets(
        store: &Arc<dyn ShuffleStore>,
        job: u64,
        run: ChunkRun,
        pool: &Arc<MemoryPool>,
        prefetched: (u64, Vec<u8>),
        buckets: Option<&[u16]>,
    ) -> exn::Result<Self, ExecError> {
        let id = id(job, run);
        let (index_bytes, mut prefix) = prefetched;
        let size = usize::try_from(index_bytes).map_err(|_| corrupt())?;
        if size < HEADER {
            return Err(corrupt());
        }
        prefix.truncate(size);
        let fetch = |start: usize, len: usize| -> exn::Result<Vec<u8>, ExecError> {
            let bytes = store
                .segment_range(id, true, start as u64, len)
                .map_err(ExecError::from_io)?;
            if bytes.len() == len {
                Ok(bytes)
            } else {
                Err(corrupt())
            }
        };
        if prefix.len() < HEADER {
            prefix = fetch(0, HEADER)?;
        }
        if &prefix[..8] != MAGIC {
            return Err(corrupt());
        }
        let data_bytes = word(&prefix[8..]);
        let num_buckets = usize::try_from(word(&prefix[16..])).map_err(|_| corrupt())?;
        if !(1..=65536).contains(&num_buckets) {
            return Err(corrupt());
        }
        let entries_at = HEADER + (num_buckets + 1) * 8;
        if size < entries_at || !(size - entries_at).is_multiple_of(ENTRY) {
            return Err(corrupt());
        }
        let total_entries = ((size - entries_at) / ENTRY) as u64;
        let mut reservation =
            MemoryReservation::new(Some(pool.clone()), "Shuffle segment directory");
        let directory = if reservation.try_grow(entries_at - HEADER).is_ok() {
            if prefix.len() < entries_at {
                let tail = fetch(prefix.len(), entries_at - prefix.len())?;
                prefix.extend_from_slice(&tail);
            }
            let directory: Vec<u64> = prefix[HEADER..entries_at]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|word| u64::from_le_bytes(*word))
                .collect();
            if directory[0] != 0
                || directory[num_buckets] != total_entries
                || !directory.is_sorted()
            {
                return Err(corrupt());
            }
            Some(directory)
        } else {
            None
        };
        let entries = match &directory {
            Some(directory) => {
                let span = entry_span(directory, buckets);
                let len = (span.end - span.start) as usize * ENTRY;
                let resident = len <= WINDOW
                    && len <= pool.available_bytes() / 8
                    && reservation.try_grow(read_workspace(len)).is_ok();
                if resident {
                    let start = entries_at + span.start as usize * ENTRY;
                    let end = start + len;
                    let cached = prefix.len().clamp(start, end);
                    let mut bytes = Vec::with_capacity(len);
                    bytes.extend_from_slice(prefix.get(start..cached).unwrap_or_default());
                    if cached < end {
                        bytes.extend(fetch(cached, end - cached)?);
                    }
                    reservation.shrink(read_workspace(len) - len);
                    Some(ResidentEntries {
                        first: span.start,
                        bytes,
                    })
                } else {
                    None
                }
            }
            None => None,
        };
        Ok(Self {
            id,
            store: store.clone(),
            data_bytes,
            buckets: num_buckets,
            index_bytes,
            directory,
            entries,
            _reservation: reservation,
        })
    }
    pub(super) fn id(&self) -> ShuffleSegmentId {
        self.id
    }
    pub(super) fn store(&self) -> &Arc<dyn ShuffleStore> {
        &self.store
    }
    pub(super) fn request_observer(&self) -> Option<goose_vector::source::ShuffleRequestObserver> {
        self.store.request_observer()
    }
    pub(super) fn coalesce_gap_bytes(&self) -> u64 {
        self.store.segment_coalesce_gap_bytes() as u64
    }
    pub(super) fn coalesce_max_amplification_pct(&self) -> u64 {
        self.store.segment_coalesce_max_amplification_pct().max(100)
    }
    fn index_range(&self, at: u64, len: usize) -> exn::Result<Vec<u8>, ExecError> {
        at.checked_add(len as u64)
            .filter(|e| *e <= self.index_bytes)
            .ok_or_else(corrupt)?;
        let bytes = self
            .store
            .segment_range(self.id, true, at, len)
            .map_err(ExecError::from_io)?;
        if bytes.len() != len {
            return Err(corrupt());
        }
        Ok(bytes)
    }
    /// Whether the entries of the consumer's buckets resolve from memory.
    pub(super) fn inline(&self) -> bool {
        self.entries.is_some()
    }
    pub(super) fn extent(&self, run: ChunkRun, seq: u64) -> exn::Result<Range<u64>, ExecError> {
        let bucket = usize::from(run.bucket);
        if bucket >= self.buckets || seq >= run.count {
            return Err(corrupt());
        }
        let (first, end) = match &self.directory {
            Some(directory) => (directory[bucket], directory[bucket + 1]),
            None => {
                let b = self.index_range((HEADER + 8 * bucket) as u64, 16)?;
                (word(&b), word(&b[8..]))
            }
        };
        if end.checked_sub(first) != Some(run.count) {
            return Err(corrupt());
        }
        let entry = first + seq;
        let fetched;
        let b = match self.entries.as_ref().and_then(|e| e.get(entry)) {
            Some(b) => b,
            None => {
                let at = entry
                    .checked_mul(ENTRY as u64)
                    .and_then(|r| r.checked_add((HEADER + (self.buckets + 1) * 8) as u64))
                    .ok_or_else(corrupt)?;
                fetched = self.index_range(at, ENTRY)?;
                &fetched
            }
        };
        let start = word(b);
        let len = u32::from_le_bytes(b[8..ENTRY].try_into().expect("length"));
        let end = start
            .checked_add(u64::from(len))
            .filter(|n| *n <= self.data_bytes && len > 0)
            .ok_or_else(corrupt)?;
        Ok(start..end)
    }
    pub(super) fn read(
        &self,
        ranges: &[Range<u64>],
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        let start = ranges[0].start;
        let len = usize::try_from(ranges.last().unwrap().end - start).map_err(|_| corrupt())?;
        let mut reservation = MemoryReservation::new(Some(pool.clone()), "Shuffle segment read");
        reservation.try_grow(read_workspace(len))?;
        self.read_charged(ranges, reservation)
    }
    pub(super) fn read_charged(
        &self,
        ranges: &[Range<u64>],
        reservation: MemoryReservation,
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        let start = ranges[0].start;
        let len = usize::try_from(ranges.last().unwrap().end - start).map_err(|_| corrupt())?;
        let fetch = |offset, count| {
            self.store
                .segment_range(self.id, false, offset, count)
                .map_err(ExecError::from_io)
        };
        let bytes = if len <= WINDOW {
            fetch(start, len)?
        } else {
            // One indivisible encoded frame can exceed the range window.
            let mut bytes = Vec::with_capacity(len);
            for offset in (0..len).step_by(WINDOW) {
                bytes.extend(fetch(start + offset as u64, (len - offset).min(WINDOW))?);
            }
            bytes
        };
        if bytes.len() != len {
            return Err(corrupt());
        }
        self.store.record_coalesced_ranges(ranges.len() - 1);
        self.finish_prefetched_read(ranges, bytes, reservation)
    }
    pub(super) fn finish_prefetched_read(
        &self,
        ranges: &[Range<u64>],
        bytes: Vec<u8>,
        mut reservation: MemoryReservation,
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        let start = ranges[0].start;
        let len = usize::try_from(ranges.last().unwrap().end - start).map_err(|_| corrupt())?;
        if bytes.len() != len {
            return Err(corrupt());
        }
        reservation.shrink(read_workspace(len) - len);
        let data = Arc::new(OwnedBytes {
            bytes,
            _reservation: reservation,
        });
        Ok(ranges
            .iter()
            .map(|r| {
                ChunkPayload::from_owner(FrameSlice {
                    data: data.clone(),
                    range: (r.start - start) as usize..(r.end - start) as usize,
                })
            })
            .collect())
    }
}

/// Parameters describing one Tier-1 raw-frame coalescing task over committed object-store segments.
pub(super) struct CoalesceRequest<'a> {
    pub(super) store: &'a Arc<dyn ShuffleStore>,
    pub(super) job: u64,
    pub(super) input_runs: &'a [ChunkRun],
    pub(super) output_attempt: u64,
    pub(super) output_fragment: u32,
    pub(super) num_buckets: u16,
    pub(super) bucket_owners: &'a [u16],
    pub(super) pool: &'a Arc<MemoryPool>,
    pub(super) cancelled: &'a std::sync::atomic::AtomicBool,
}

/// Re-packs a subset of committed producer segments into one coalesced object-store segment
/// without decoding or re-compressing row payloads.
///
/// Each input segment is read sequentially in offset-sorted `WINDOW`-sized batches and fed
/// directly into [`Publisher::open_with_owners`], grouping frames contiguously per consumer
/// owner so downstream consumers open `O(sqrt(N))` coalesced segments instead of `N` raw ones.
pub(super) fn coalesce_segments(
    req: CoalesceRequest<'_>,
) -> Result<Vec<ChunkRun>, DistributedError> {
    use std::collections::BTreeMap;
    use std::sync::atomic::Ordering;

    let CoalesceRequest {
        store,
        job,
        input_runs,
        output_attempt,
        output_fragment,
        num_buckets,
        bucket_owners,
        pool,
        cancelled,
    } = req;
    if input_runs.is_empty() {
        return Ok(Vec::new());
    }
    let buckets = usize::from(num_buckets.max(1));
    let mut by_segment: BTreeMap<(u64, u32), Vec<ChunkRun>> = BTreeMap::new();
    for &run in input_runs {
        if run.count > 0 {
            by_segment
                .entry((run.attempt, run.fragment))
                .or_default()
                .push(run);
        }
    }
    if by_segment.is_empty() {
        return Ok(Vec::new());
    }
    let directories = pool.child(directory_budget(pool.limit_bytes()));
    let prefix_bytes = index_prefix_budget(&directories);
    let ordered_segments: Vec<((u64, u32), Vec<ChunkRun>)> = by_segment.into_iter().collect();
    let prefix_reqs: Vec<_> = ordered_segments
        .iter()
        .map(|(_, runs)| {
            (
                segment_id(job, runs[0]),
                prefix_bytes,
                store.request_observer(),
            )
        })
        .collect();
    let prefixes = store
        .segment_index_prefixes(&prefix_reqs, ordered_segments.len().clamp(1, 16))
        .map_err(|e| DistributedError::from_io_value(&e))?;

    let fallback_owners;
    let owners: &[u16] = if bucket_owners.len() == buckets {
        bucket_owners
    } else {
        fallback_owners = vec![0u16; buckets];
        &fallback_owners
    };
    let mut publisher = Publisher::open_with_owners(
        store,
        job,
        output_attempt,
        output_fragment as usize,
        owners,
        pool,
    )?;
    let mut next_seq = vec![0u64; buckets];
    let read_window = if pool.is_bounded() {
        WINDOW.min((pool.limit_bytes() / 8).max(64 << 10)) as u64
    } else {
        WINDOW as u64
    };

    for ((_, runs), prefetched) in ordered_segments.into_iter().zip(prefixes) {
        if cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled("Shuffle coalescing cancelled"));
        }
        let seg = Segment::open_with_prefix_for_buckets(
            store,
            job,
            runs[0],
            &directories,
            prefetched,
            None,
        )
        .map_err(|e| DistributedError::from_exec_value(&e))?;
        let mut extents: Vec<(u16, Range<u64>)> = Vec::new();
        for run in &runs {
            for seq in 0..run.count {
                let ext = seg
                    .extent(*run, seq)
                    .map_err(|e| DistributedError::from_exec_value(&e))?;
                extents.push((run.bucket, ext));
            }
        }
        extents.sort_unstable_by_key(|(_, r)| r.start);
        let max_gap = seg.coalesce_gap_bytes();
        let amp_pct = seg.coalesce_max_amplification_pct();
        let mut idx = 0usize;
        while idx < extents.len() {
            if cancelled.load(Ordering::Acquire) {
                return Err(DistributedError::cancelled("Shuffle coalescing cancelled"));
            }
            let first = extents[idx].1.clone();
            let start = first.start;
            let mut end = first.end;
            let mut fetched = end - start;
            let mut batch_buckets = vec![extents[idx].0];
            let mut batch_ranges = vec![first];
            idx += 1;
            while idx < extents.len() && batch_ranges.len() < 1024 {
                let (bucket, ref range) = extents[idx];
                let useful = fetched + (range.end - range.start);
                let max_span = useful.saturating_mul(amp_pct) / 100;
                if range.start < end
                    || range.start - end > max_gap
                    || range.end - start > read_window.min(max_span)
                {
                    break;
                }
                fetched = useful;
                end = range.end;
                batch_buckets.push(bucket);
                batch_ranges.push(range.clone());
                idx += 1;
            }
            let payloads = seg
                .read(&batch_ranges, pool)
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            for (bucket, payload) in batch_buckets.into_iter().zip(payloads) {
                let b = usize::from(bucket);
                if b >= buckets {
                    return Err(DistributedError::data_corruption(
                        "Coalesced shuffle bucket out of range",
                    ));
                }
                let seq = next_seq[b];
                next_seq[b] = seq.saturating_add(1);
                publisher.append(bucket, seq, payload.to_vec())?;
            }
        }
    }

    publisher.finish()?.publish(vec![1])?;
    let mut out_runs = Vec::new();
    for (b, &count) in next_seq.iter().enumerate() {
        if count > 0 {
            out_runs.push(ChunkRun {
                attempt: output_attempt,
                fragment: output_fragment,
                bucket: b as u16,
                count,
            });
        }
    }
    Ok(out_runs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn committed_packed_runs_select_attempt_and_keep_bucket_sequence() {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::unbounded();
        let run = ChunkRun {
            attempt: 12,
            fragment: 1,
            bucket: 1,
            count: 2,
        };
        assert_eq!(
            Segment::open(&store, 50, run, &pool).err().unwrap().code,
            goose_common::ErrorCode::TableNotFound
        );
        for attempt in [11, 12] {
            let small_writer = MemoryPool::new(1 << 20);
            let mut writer = Publisher::open(&store, 50, attempt, 1, 3, &small_writer).unwrap();
            writer.append(1, 1, vec![attempt as u8; 6]).unwrap();
            writer.append(0, 0, vec![0; 4096]).unwrap();
            writer.append(1, 0, vec![0xab; 64]).unwrap();
            writer
                .finish()
                .unwrap()
                .publish(vec![attempt as u8])
                .unwrap();
        }
        let segment = Segment::open(&store, 50, run, &pool).unwrap();
        for (seq, want) in [(0, vec![0xab; 64]), (1, vec![12; 6])] {
            let extent = segment.extent(run, seq).unwrap();
            let got = segment.read(&[extent], &pool).unwrap();
            assert_eq!(&*got[0], want);
        }
        assert!(segment.extent(ChunkRun { count: 3, ..run }, 0).is_err());
        assert!(segment.extent(run, 2).is_err());
        let small = MemoryPool::new(128);
        let paged = Segment::open(&store, 50, run, &small).unwrap();
        assert!(!paged.inline());
        assert_eq!(
            paged.extent(run, 0).unwrap(),
            segment.extent(run, 0).unwrap()
        );
        let mut abandoned = Publisher::open(&store, 50, 15, 1, 3, &pool).unwrap();
        abandoned.append(0, 0, vec![3; 32]).unwrap();
        drop(abandoned.finish().unwrap());
        assert_eq!(
            Segment::open(&store, 50, ChunkRun { attempt: 15, ..run }, &pool)
                .err()
                .unwrap()
                .code,
            goose_common::ErrorCode::TableNotFound
        );
        let large = vec![0xaf; WINDOW + 321];
        let small_writer = MemoryPool::new(1 << 20);
        let mut writer = Publisher::open(&store, 50, 16, 1, 3, &small_writer).unwrap();
        writer.append(1, 0, large.clone()).unwrap();
        writer.finish().unwrap().publish(vec![1]).unwrap();
        assert!(small_writer.peak_bytes() < 1 << 20);
        let run = ChunkRun {
            attempt: 16,
            count: 1,
            ..run
        };
        let read_pool = MemoryPool::new(64 << 20);
        let big_segment = Segment::open(&store, 50, run, &read_pool).unwrap();
        let frame = big_segment
            .read(&[big_segment.extent(run, 0).unwrap()], &read_pool)
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(&*frame, large);
        drop(segment);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(50).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn segment_open_handles_large_index_beyond_prefix_and_contiguous_bucket_owners() {
        let dir =
            std::env::temp_dir().join(format!("goose-packed-large-idx-{}", goose_io::new_run_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let pool = MemoryPool::unbounded();
        // > 6,000 entries -> index > 72 KiB > INDEX_PREFIX_BYTES (64 KiB) to exercise tail fetch.
        let mut writer = Publisher::open(&store, 51, 1, 0, 8, &pool).unwrap();
        for seq in 0..760u64 {
            for b in 0..8u16 {
                writer.append(b, seq, vec![b as u8; 8]).unwrap();
            }
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();
        let run = ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 5,
            count: 760,
        };
        let seg = Segment::open(&store, 51, run, &pool).unwrap();
        assert!(seg.inline());
        let ext = seg.extent(run, 759).unwrap();
        let got = seg.read(&[ext], &pool).unwrap();
        assert_eq!(&*got[0], &[5u8; 8]);

        // Verify OutgoingExchange assigns contiguous bucket owners when object_store is set.
        let obj = crate::distributed::protocol::ObjectStoreShuffleSpec {
            shuffle_uri: "s3://bucket/shuffle".into(),
            credentials: vec![],
        };
        let ex = crate::distributed::protocol::OutgoingExchange::for_targets(
            1,
            goose_ir::Partitioning::Hash(vec![], 16),
            vec!["w0".into(), "w1".into(), "w2".into(), "w3".into()],
            16,
            Some(obj),
            crate::ShuffleWireCompression::Always,
        );
        assert_eq!(
            ex.bucket_owners,
            vec![0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3]
        );
        drop(got);
        drop(seg);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(51).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Counts index range reads issued after the prefix fetch.
    struct CountingStore {
        inner: Arc<dyn ShuffleStore>,
        index_reads: std::sync::atomic::AtomicUsize,
    }

    impl ShuffleStore for CountingStore {
        fn segment_block_bytes(&self) -> usize {
            self.inner.segment_block_bytes()
        }
        fn segment_writer(
            &self,
            id: ShuffleSegmentId,
        ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, goose_io::IoError> {
            self.inner.segment_writer(id)
        }
        fn publish(
            &self,
            id: ShuffleSegmentId,
            index: Vec<u8>,
            completion: Vec<u8>,
        ) -> exn::Result<(), goose_io::IoError> {
            self.inner.publish(id, index, completion)
        }
        fn completion(
            &self,
            id: ShuffleSegmentId,
            max_bytes: usize,
        ) -> exn::Result<Vec<u8>, goose_io::IoError> {
            self.inner.completion(id, max_bytes)
        }
        fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, goose_io::IoError> {
            self.inner.segment_index_len(id)
        }
        fn segment_range(
            &self,
            id: ShuffleSegmentId,
            index: bool,
            start: u64,
            len: usize,
        ) -> exn::Result<Vec<u8>, goose_io::IoError> {
            if index {
                self.index_reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            self.inner.segment_range(id, index, start, len)
        }
        fn cleanup_job(&self, job: u64) -> exn::Result<(), goose_io::IoError> {
            self.inner.cleanup_job(job)
        }
    }

    #[test]
    fn consumer_bucket_slice_stays_resident_when_whole_index_exceeds_budget() {
        const CONSUMERS: u16 = 32;
        const BUCKETS: u16 = 64;
        const FRAMES: u64 = 100;
        let dir =
            std::env::temp_dir().join(format!("goose-packed-slice-{}", goose_io::new_run_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let inner: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let counting = Arc::new(CountingStore {
            inner: inner.clone(),
            index_reads: Default::default(),
        });
        let store: Arc<dyn ShuffleStore> = counting.clone();
        let reads = || {
            counting
                .index_reads
                .swap(0, std::sync::atomic::Ordering::Relaxed)
        };
        let unbounded = MemoryPool::unbounded();
        let frame = |bucket: u16, seq: u64| vec![bucket as u8 ^ seq as u8; 8];
        let bucket_owners: Vec<u16> = (0..BUCKETS).map(|b| b * CONSUMERS / BUCKETS).collect();
        let mut writer =
            Publisher::open_with_owners(&store, 58, 1, 0, &bucket_owners, &unbounded).unwrap();
        for seq in 0..FRAMES {
            for bucket in 0..BUCKETS {
                writer.append(bucket, seq, frame(bucket, seq)).unwrap();
            }
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();
        let full = Segment::open(&inner, 58, run(1, 0, FRAMES), &unbounded).unwrap();
        assert!(full.inline());

        // The 75 KiB index exceeds both the 64 KiB prefix and an eighth of the pool.
        let pool = MemoryPool::new(256 << 10);
        let id = segment_id(58, run(1, 0, FRAMES));
        let prefetch = || {
            inner
                .segment_index_prefix(id, index_prefix_budget(&pool))
                .unwrap()
        };
        let (index_len, prefix) = prefetch();
        let entries = usize::from(BUCKETS) * FRAMES as usize;
        assert_eq!(
            index_len as usize,
            HEADER + (usize::from(BUCKETS) + 1) * 8 + entries * ENTRY
        );
        assert!(prefix.len() < index_len as usize);
        assert!(entries * ENTRY > pool.available_bytes() / 8);
        reads();
        let whole =
            Segment::open_with_prefix(&store, 58, run(1, 0, FRAMES), &pool, prefetch()).unwrap();
        assert!(!whole.inline());
        drop(whole);
        assert_eq!(reads(), 0);

        for (owner, prefix_reads) in [(0u16, 0), (CONSUMERS - 1, 1)] {
            let buckets: Vec<u16> = (0..BUCKETS)
                .filter(|&b| bucket_owners[usize::from(b)] == owner)
                .collect();
            let segment = Segment::open_with_prefix_for_buckets(
                &store,
                58,
                run(1, buckets[0], FRAMES),
                &pool,
                prefetch(),
                Some(&buckets),
            )
            .unwrap();
            assert!(segment.inline());
            // The consumer's slice is resident: the first owner's lies inside the prefix
            // and the last owner's needs a single tail read.
            assert_eq!(reads(), prefix_reads, "owner {owner}");
            for &bucket in &buckets {
                let ranges = (0..FRAMES)
                    .map(|seq| segment.extent(run(1, bucket, FRAMES), seq).unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(reads(), 0);
                for (seq, range) in (0..FRAMES).zip(&ranges) {
                    assert_eq!(*range, full.extent(run(1, bucket, FRAMES), seq).unwrap());
                }
                let got = segment.read(&ranges, &pool).unwrap();
                for (seq, payload) in (0..FRAMES).zip(&got) {
                    assert_eq!(&**payload, &frame(bucket, seq)[..]);
                }
            }
            // Another consumer's bucket resolves through the resident directory and a
            // single entry read.
            let other = (owner + 1) % CONSUMERS * 2;
            assert_eq!(
                segment.extent(run(1, other, FRAMES), 7).unwrap(),
                full.extent(run(1, other, FRAMES), 7).unwrap()
            );
            assert_eq!(reads(), 1);
            drop(segment);
            assert_eq!(pool.reserved_bytes(), 0);
        }

        // A prefix that stops inside the directory needs one directory and one slice read.
        let (index_len, mut prefix) = prefetch();
        prefix.truncate(HEADER + 16);
        let buckets = [BUCKETS - 2, BUCKETS - 1];
        let segment = Segment::open_with_prefix_for_buckets(
            &store,
            58,
            run(1, buckets[0], FRAMES),
            &pool,
            (index_len, prefix),
            Some(&buckets),
        )
        .unwrap();
        assert!(segment.inline());
        assert_eq!(reads(), 2);
        assert_eq!(
            segment
                .extent(run(1, BUCKETS - 1, FRAMES), FRAMES - 1)
                .unwrap(),
            full.extent(run(1, BUCKETS - 1, FRAMES), FRAMES - 1)
                .unwrap()
        );
        assert_eq!(reads(), 0);
        drop(segment);
        assert_eq!(pool.reserved_bytes(), 0);

        // A corrupt header with `u64::MAX` buckets must fail cleanly without overflow.
        let mut corrupt_prefix = vec![0u8; HEADER];
        corrupt_prefix[..8].copy_from_slice(MAGIC);
        corrupt_prefix[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(
            Segment::open_with_prefix_for_buckets(
                &store,
                58,
                run(1, 0, FRAMES),
                &pool,
                (HEADER as u64, corrupt_prefix),
                Some(&buckets),
            )
            .is_err()
        );

        drop(full);
        assert_eq!(unbounded.reserved_bytes(), 0);
        store.cleanup_job(58).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn directory_budget_admits_eight_windows_on_large_pools() {
        assert_eq!(directory_budget(1 << 20), 64 << 10);
        assert_eq!(directory_budget(1 << 30), 8 * WINDOW);
    }

    struct StagedShuffleStore {
        inner: Arc<dyn ShuffleStore>,
        block_bytes: usize,
        stage_bytes: usize,
    }

    impl ShuffleStore for StagedShuffleStore {
        fn segment_block_bytes(&self) -> usize {
            self.block_bytes
        }
        fn segment_upload_concurrency(&self) -> usize {
            4
        }
        fn segment_stage_bytes(&self) -> usize {
            self.stage_bytes
        }
        fn segment_writer(
            &self,
            id: ShuffleSegmentId,
        ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, goose_io::IoError> {
            self.inner.segment_writer(id)
        }
        fn publish(
            &self,
            id: ShuffleSegmentId,
            index: Vec<u8>,
            completion: Vec<u8>,
        ) -> exn::Result<(), goose_io::IoError> {
            self.inner.publish(id, index, completion)
        }
        fn completion(
            &self,
            id: ShuffleSegmentId,
            max_bytes: usize,
        ) -> exn::Result<Vec<u8>, goose_io::IoError> {
            self.inner.completion(id, max_bytes)
        }
        fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, goose_io::IoError> {
            self.inner.segment_index_len(id)
        }
        fn segment_range(
            &self,
            id: ShuffleSegmentId,
            index: bool,
            start: u64,
            len: usize,
        ) -> exn::Result<Vec<u8>, goose_io::IoError> {
            self.inner.segment_range(id, index, start, len)
        }
        fn cleanup_job(&self, job: u64) -> exn::Result<(), goose_io::IoError> {
            self.inner.cleanup_job(job)
        }
    }

    #[test]
    fn bucket_sorted_staging_lays_out_interleaved_chunks_contiguously() {
        let dir =
            std::env::temp_dir().join(format!("goose-packed-stage-{}", goose_io::new_run_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let inner: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        // The stage scales to one window per bucket owner, so the entire interleaved segment
        // (4 buckets x 4 seqs x 256 B = 4 KiB) stays staged until `finish`.
        let store: Arc<dyn ShuffleStore> = Arc::new(StagedShuffleStore {
            inner,
            block_bytes: 1024,
            stage_bytes: 8192,
        });
        let pool = MemoryPool::unbounded();
        let mut writer = Publisher::open(&store, 52, 1, 0, 4, &pool).unwrap();
        // Append chunks in interleaved round-robin order across buckets 0..4.
        for seq in 0..4u64 {
            for b in (0..4u16).rev() {
                writer
                    .append(b, seq, vec![(b as u8).wrapping_mul(16) + seq as u8; 256])
                    .unwrap();
            }
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();

        let seg = Segment::open(
            &store,
            52,
            ChunkRun {
                attempt: 1,
                fragment: 0,
                bucket: 0,
                count: 4,
            },
            &pool,
        )
        .unwrap();
        // Verify all 4 buckets are laid out contiguously in strict (bucket, seq) offset order
        // with zero inter-chunk gaps.
        let mut expected_offset = 0u64;
        for b in 0..4u16 {
            let run = ChunkRun {
                attempt: 1,
                fragment: 0,
                bucket: b,
                count: 4,
            };
            for seq in 0..4u64 {
                let ext = seg.extent(run, seq).unwrap();
                assert_eq!(ext.start, expected_offset);
                assert_eq!(ext.end, expected_offset + 256);
                let got = seg.read(&[ext], &pool).unwrap();
                assert_eq!(&*got[0], &vec![(b as u8).wrapping_mul(16) + seq as u8; 256]);
                expected_offset += 256;
            }
        }
        drop(seg);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(52).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn bucket_sorted_staging_falls_back_cleanly_under_memory_pressure() {
        let dir =
            std::env::temp_dir().join(format!("goose-packed-stage-oom-{}", goose_io::new_run_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let inner: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let store: Arc<dyn ShuffleStore> = Arc::new(StagedShuffleStore {
            inner,
            block_bytes: 1024,
            stage_bytes: 16 * 1024,
        });
        let pool = MemoryPool::new(128 * 1024);
        let mut writer = Publisher::open(&store, 53, 1, 0, 4, &pool).unwrap();
        // Pin almost all remaining pool headroom while writing so staging must gracefully flush
        // and stream directly instead of failing with MemoryLimitExceeded.
        let mut pressure = MemoryReservation::new(Some(pool.clone()), "pressure");
        let pin = pool.available_bytes().saturating_sub(4096);
        pressure.try_grow(pin).unwrap();
        for seq in 0..6u64 {
            for b in 0..4u16 {
                writer
                    .append(b, seq, vec![b as u8 ^ seq as u8; 512])
                    .unwrap();
            }
        }
        drop(pressure);
        writer.finish().unwrap().publish(vec![1]).unwrap();

        let read_pool = MemoryPool::unbounded();
        let seg = Segment::open(
            &store,
            53,
            ChunkRun {
                attempt: 1,
                fragment: 0,
                bucket: 2,
                count: 6,
            },
            &read_pool,
        )
        .unwrap();
        for seq in 0..6u64 {
            let ext = seg
                .extent(
                    ChunkRun {
                        attempt: 1,
                        fragment: 0,
                        bucket: 2,
                        count: 6,
                    },
                    seq,
                )
                .unwrap();
            let got = seg.read(&[ext], &read_pool).unwrap();
            assert_eq!(&*got[0], &vec![2u8 ^ seq as u8; 512]);
        }
        drop(seg);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(53).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    fn staged_store(dir: &std::path::Path, stage_bytes: usize) -> Arc<dyn ShuffleStore> {
        std::fs::create_dir_all(dir).unwrap();
        let inner: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        Arc::new(StagedShuffleStore {
            inner,
            block_bytes: 1024,
            stage_bytes,
        })
    }

    fn run(attempt: u64, bucket: u16, count: u64) -> ChunkRun {
        ChunkRun {
            attempt,
            fragment: 0,
            bucket,
            count,
        }
    }

    /// Extents of every frame grouped by owner, in data-offset order.
    fn owner_extents(
        segment: &Segment,
        attempt: u64,
        bucket_owners: &[u16],
        frames: u64,
    ) -> Vec<Vec<Range<u64>>> {
        let num_owners = usize::from(*bucket_owners.iter().max().unwrap()) + 1;
        let mut extents = vec![Vec::new(); num_owners];
        for (bucket, &owner) in bucket_owners.iter().enumerate() {
            let chunk_run = run(attempt, bucket as u16, frames);
            let slot = &mut extents[usize::from(owner)];
            for seq in 0..frames {
                slot.push(segment.extent(chunk_run, seq).unwrap());
            }
        }
        for owner in &mut extents {
            owner.sort_unstable_by_key(|r| r.start);
        }
        extents
    }

    /// Number of disjoint physical runs, and so of reads, that hold `extents`.
    fn physical_runs(extents: &[Range<u64>]) -> usize {
        1 + extents
            .windows(2)
            .filter(|pair| pair[0].end != pair[1].start)
            .count()
    }

    #[test]
    fn stage_limit_scales_with_consumer_owners_and_pool_headroom() {
        const REQUESTED: usize = 32 << 20;
        const BLOCK: usize = 1 << 20;
        let host = goose_common::GlobalContext::isolated().build().enter();
        let unbounded = MemoryPool::unbounded();
        for (owners, want) in [
            (1, 32 << 20),
            (4, 32 << 20),
            (16, 128 << 20),
            (32, 256 << 20),
            (64, 256 << 20),
        ] {
            assert_eq!(
                adaptive_stage_limit(REQUESTED, owners, BLOCK, &unbounded),
                want,
                "{owners} owners"
            );
        }
        assert_eq!(adaptive_stage_limit(0, 16, BLOCK, &unbounded), 0);
        #[cfg(target_pointer_width = "64")]
        assert_eq!(
            adaptive_stage_limit(REQUESTED, 64, BLOCK, &MemoryPool::new(4 << 30)),
            512 << 20
        );

        // A bounded pool caps staging at an eighth of its limit...
        let bounded = MemoryPool::new(64 << 20);
        assert_eq!(
            adaptive_stage_limit(REQUESTED, 16, BLOCK, &bounded),
            bounded.limit_bytes() / 8
        );
        // ...and at a quarter of its current headroom.
        let mut pressure = MemoryReservation::new(Some(bounded.clone()), "pressure");
        let pin = bounded.available_bytes() - (16 << 20);
        pressure.try_grow(pin).unwrap();
        let quarter = adaptive_stage_limit(REQUESTED, 16, BLOCK, &bounded);
        assert_eq!(quarter, 4 << 20);
        drop(pressure);
        // A buffer below two upload blocks streams frames directly.
        assert_eq!(
            adaptive_stage_limit(REQUESTED, 16, BLOCK, &MemoryPool::new(8 << 20)),
            0
        );

        drop(host);
        let dir =
            std::env::temp_dir().join(format!("goose-packed-adaptive-{}", goose_io::new_run_id()));
        let bucket_owners: Vec<u16> = (0..16).collect();
        for (stage_bytes, want) in [(REQUESTED, 128 << 20), (0, 0)] {
            let store = staged_store(&dir, stage_bytes);
            let writer =
                Publisher::open_with_owners(&store, 54, 1, 0, &bucket_owners, &unbounded).unwrap();
            assert_eq!(writer.stage_limit, want, "stage={stage_bytes}");
            assert_eq!(writer.owners.len(), if want == 0 { 0 } else { 16 });
        }
        assert_eq!(unbounded.reserved_bytes(), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn largest_owner_eviction_keeps_other_consumers_staged() {
        const BUCKETS: u16 = 32;
        const ROUNDS: u64 = 24;
        const LIMIT: usize = 32 << 10;
        let dir =
            std::env::temp_dir().join(format!("goose-packed-evict-{}", goose_io::new_run_id()));
        let store = staged_store(&dir, 4096);
        let pool = MemoryPool::unbounded();
        let frame = |bucket: u16, seq: u64| vec![bucket as u8 ^ (seq as u8).wrapping_mul(7); 256];
        // Sixteen consumers own two buckets each. A single owner degenerates to writing
        // every staged frame at each watermark.
        let grouped: Vec<u16> = (0..BUCKETS).map(|bucket| bucket / 2).collect();
        let single = vec![0u16; usize::from(BUCKETS)];
        let mut runs = Vec::new();
        for (attempt, bucket_owners) in [(1u64, &grouped), (2, &single)] {
            let mut writer =
                Publisher::open_with_owners(&store, 55, attempt, 0, bucket_owners, &pool).unwrap();
            // Shrink the 128 MiB budget of sixteen owners so the test evicts repeatedly.
            writer.stage_limit = LIMIT;
            let mut first_eviction = None;
            for seq in 0..ROUNDS {
                for bucket in 0..BUCKETS {
                    writer.append(bucket, seq, frame(bucket, seq)).unwrap();
                    assert_eq!(writer.staged_bytes, writer.stage_reservation.bytes());
                    let owned_bytes: usize = writer.owners.iter().map(|stage| stage.bytes).sum();
                    assert_eq!(writer.staged_bytes, owned_bytes);
                    assert!(writer.staged_bytes < LIMIT);
                    if first_eviction.is_none() && !writer.records.is_empty() {
                        let owner = |r: &(u16, u64, u64, u32)| bucket_owners[usize::from(r.0)];
                        let flushed = owner(&writer.records[0]);
                        assert!(writer.records.iter().all(|r| owner(r) == flushed));
                        let staged = writer.owners.iter().filter(|s| s.bytes > 0).count();
                        first_eviction = Some((flushed, writer.records.len(), staged));
                    }
                }
            }
            if attempt == 1 {
                // The watermark wrote only owner 0, which had received eight frames to the
                // others' six, and the other fifteen owners stayed staged.
                assert_eq!(first_eviction, Some((0, 8, 15)));
            }
            writer.finish().unwrap().publish(vec![1]).unwrap();

            let segment = Segment::open(&store, 55, run(attempt, 0, ROUNDS), &pool).unwrap();
            for bucket in 0..BUCKETS {
                let ranges = (0..ROUNDS)
                    .map(|seq| segment.extent(run(attempt, bucket, ROUNDS), seq).unwrap())
                    .collect::<Vec<_>>();
                let got = segment.read(&ranges, &pool).unwrap();
                for (seq, payload) in (0..ROUNDS).zip(&got) {
                    assert_eq!(&**payload, &frame(bucket, seq)[..]);
                }
            }
            let owner_runs = owner_extents(&segment, attempt, &grouped, ROUNDS)
                .iter()
                .map(|extents| physical_runs(extents.as_slice()))
                .collect::<Vec<_>>();
            runs.push(owner_runs);
        }
        // Writing every owner at each watermark splits all sixteen consumers on every
        // flush. Evicting only the largest owner lets each consumer's run keep growing.
        let (evicted, dumped) = (&runs[0], &runs[1]);
        assert!(
            evicted.iter().zip(dumped).all(|(e, d)| e < d),
            "{evicted:?} vs {dumped:?}"
        );
        assert!(
            evicted.iter().sum::<usize>() * 3 < dumped.iter().sum::<usize>() * 2,
            "{evicted:?} vs {dumped:?}"
        );
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(55).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn non_contiguous_bucket_owners_stay_contiguous_per_consumer() {
        const OWNERS: u16 = 4;
        const BUCKETS: u16 = 12;
        const FRAMES: u64 = 3;
        let dir =
            std::env::temp_dir().join(format!("goose-packed-owners-{}", goose_io::new_run_id()));
        let store = staged_store(&dir, 8192);
        let pool = MemoryPool::unbounded();
        let frame = |bucket: u16, seq: u64| {
            vec![(bucket as u8).wrapping_mul(16) + seq as u8; 64 + 8 * usize::from(bucket)]
        };
        let bucket_owners: Vec<u16> = (0..BUCKETS).map(|bucket| bucket % OWNERS).collect();
        let mut writer =
            Publisher::open_with_owners(&store, 56, 1, 0, &bucket_owners, &pool).unwrap();
        assert_eq!(writer.stage_limit, usize::from(OWNERS) * WINDOW);
        for seq in 0..FRAMES {
            for bucket in (0..BUCKETS).rev() {
                writer.append(bucket, seq, frame(bucket, seq)).unwrap();
            }
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();

        let segment = Segment::open(&store, 56, run(1, 0, FRAMES), &pool).unwrap();
        // Owners follow each other in index order. Within an owner, buckets 0, 4 and 8
        // (for owner 0) are adjacent and in sequence order.
        let mut offset = 0u64;
        for owner in 0..OWNERS {
            for bucket in (owner..BUCKETS).step_by(usize::from(OWNERS)) {
                for seq in 0..FRAMES {
                    let extent = segment.extent(run(1, bucket, FRAMES), seq).unwrap();
                    let want = frame(bucket, seq);
                    assert_eq!(extent, offset..offset + want.len() as u64);
                    let got = segment.read(&[extent], &pool).unwrap();
                    assert_eq!(&*got[0], &want[..]);
                    offset += want.len() as u64;
                }
            }
        }
        let extents = owner_extents(&segment, 1, &bucket_owners, FRAMES);
        assert!(extents.iter().all(|owner| physical_runs(owner) == 1));
        drop(segment);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(56).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn owner_staging_evicts_under_memory_pressure_without_failing() {
        const BUCKETS: u16 = 16;
        const FRAMES: u64 = 4;
        const HEADROOM: usize = 8192;
        let dir =
            std::env::temp_dir().join(format!("goose-packed-pressure-{}", goose_io::new_run_id()));
        let store = staged_store(&dir, 4096);
        let pool = MemoryPool::new(256 << 10);
        // One frame is larger than the headroom left once every owner is evicted.
        let frame = |bucket: u16, seq: u64| {
            let len = if (bucket, seq) == (5, 2) {
                7000
            } else {
                128 + 96 * ((usize::from(bucket) * 5 + seq as usize * 3) % 13)
            };
            vec![(bucket as u8).wrapping_mul(17) ^ seq as u8; len]
        };
        let bucket_owners: Vec<u16> = (0..BUCKETS).collect();
        let mut writer =
            Publisher::open_with_owners(&store, 57, 1, 0, &bucket_owners, &pool).unwrap();
        // An eighth of the pool, far below the 128 MiB that sixteen owners request.
        assert_eq!(writer.stage_limit, 32 << 10);
        let mut pressure = MemoryReservation::new(Some(pool.clone()), "pressure");
        let pin = pool.available_bytes() - HEADROOM;
        pressure.try_grow(pin).unwrap();
        for seq in 0..FRAMES {
            for bucket in 0..BUCKETS {
                writer.append(bucket, seq, frame(bucket, seq)).unwrap();
                assert_eq!(writer.staged_bytes, writer.stage_reservation.bytes());
                assert!(writer.staged_bytes <= HEADROOM);
            }
        }
        // Pressure rather than the 32 KiB watermark evicted owners mid-stream, and the
        // oversized frame bypassed the drained stage.
        assert!(writer.records.len() > 1);
        assert!(writer.records.iter().any(|r| (r.0, r.1) == (5, 2)));
        assert!(writer.staged_bytes > 0);
        drop(pressure);
        writer.finish().unwrap().publish(vec![1]).unwrap();

        let read_pool = MemoryPool::unbounded();
        let segment = Segment::open(&store, 57, run(1, 0, FRAMES), &read_pool).unwrap();
        for bucket in 0..BUCKETS {
            let ranges = (0..FRAMES)
                .map(|seq| segment.extent(run(1, bucket, FRAMES), seq).unwrap())
                .collect::<Vec<_>>();
            let got = segment.read(&ranges, &read_pool).unwrap();
            for (seq, payload) in (0..FRAMES).zip(&got) {
                assert_eq!(&**payload, &frame(bucket, seq)[..]);
            }
        }
        drop(segment);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(57).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn pre_reserved_records_and_single_record_growth_survive_tight_pool() {
        const BUCKETS: u16 = 16;
        let dir = std::env::temp_dir().join(format!(
            "goose-packed-record-budget-{}",
            goose_io::new_run_id()
        ));
        let store = staged_store(&dir, 4096);
        // 2 MiB pool matches tight multi-stage spill tests where peer operators may saturate
        // remaining headroom after the writer opens.
        let pool = MemoryPool::new(2 << 20);
        let bucket_owners: Vec<u16> = (0..BUCKETS).collect();
        let mut writer =
            Publisher::open_with_owners(&store, 58, 1, 0, &bucket_owners, &pool).unwrap();
        let pre_cap = writer.records.capacity();
        assert!(
            pre_cap >= usize::from(BUCKETS) * 4,
            "expected pre-reserved records >= {}, got {pre_cap}",
            usize::from(BUCKETS) * 4
        );

        // Case 1: Peer stage pins 100% of remaining pool headroom (0 bytes free).
        // Writing up to `pre_cap` frames across all buckets must succeed without touching the pool.
        let mut peer = MemoryReservation::new(Some(pool.clone()), "peer_stage");
        peer.try_grow(pool.available_bytes()).unwrap();
        assert_eq!(pool.available_bytes(), 0);
        let rounds_within_cap = (pre_cap / usize::from(BUCKETS)) as u64;
        for seq in 0..rounds_within_cap {
            for bucket in 0..BUCKETS {
                writer
                    .append(bucket, seq, vec![(bucket as u8) ^ (seq as u8); 128])
                    .unwrap();
            }
        }
        assert_eq!(writer.records.len(), pre_cap);

        // Case 2: Past `pre_cap`, leave strictly less than a full doubling step (`target * 36`)
        // but enough for 1 record (`RECORD_CHARGE`), verifying single-record growth fallback.
        peer.shrink(RECORD_CHARGE);
        assert_eq!(pool.available_bytes(), RECORD_CHARGE);
        writer
            .append(0, rounds_within_cap, vec![0xAA; 128])
            .unwrap();
        assert_eq!(writer.records.len(), pre_cap + 1);

        // Case 3: Stage frames on owner 1, then pin 100% of remaining headroom and append a frame
        // bypassing staging on owner 0 (`charge >= stage_limit`); `write_chunk` must flush
        // owner 1's staged bytes to free headroom for its record metadata instead of failing.
        drop(peer);
        writer
            .append(1, rounds_within_cap, vec![0xBB; 512])
            .unwrap();
        assert!(writer.staged_bytes > 0);
        let mut peer2 = MemoryReservation::new(Some(pool.clone()), "peer_stage_2");
        peer2.try_grow(pool.available_bytes()).unwrap();
        assert_eq!(pool.available_bytes(), 0);
        writer
            .append(0, rounds_within_cap + 1, vec![0xCC; writer.stage_limit])
            .unwrap();
        drop(peer2);

        writer.finish().unwrap().publish(vec![1]).unwrap();
        let read_pool = MemoryPool::unbounded();
        let segment =
            Segment::open(&store, 58, run(1, 0, rounds_within_cap + 2), &read_pool).unwrap();
        let last_ext = segment
            .extent(run(1, 0, rounds_within_cap + 2), rounds_within_cap + 1)
            .unwrap();
        let got = segment.read(&[last_ext], &read_pool).unwrap();
        assert_eq!(got[0].len(), 256 << 10);
        assert!(got[0].iter().all(|&b| b == 0xCC));
        drop(segment);
        assert_eq!(pool.reserved_bytes(), 0);
        store.cleanup_job(58).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn two_tier_coalescing_16x16_cuts_object_store_gets_over_65_percent_with_exact_parity() {
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        struct TotalGetCountingStore {
            inner: Arc<dyn ShuffleStore>,
            index_gets: AtomicUsize,
            data_gets: AtomicUsize,
        }

        impl ShuffleStore for TotalGetCountingStore {
            fn segment_block_bytes(&self) -> usize {
                self.inner.segment_block_bytes()
            }
            fn segment_stage_bytes(&self) -> usize {
                self.inner.segment_stage_bytes()
            }
            fn segment_writer(
                &self,
                id: ShuffleSegmentId,
            ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, goose_io::IoError> {
                self.inner.segment_writer(id)
            }
            fn publish(
                &self,
                id: ShuffleSegmentId,
                index: Vec<u8>,
                completion: Vec<u8>,
            ) -> exn::Result<(), goose_io::IoError> {
                self.inner.publish(id, index, completion)
            }
            fn completion(
                &self,
                id: ShuffleSegmentId,
                max_bytes: usize,
            ) -> exn::Result<Vec<u8>, goose_io::IoError> {
                self.inner.completion(id, max_bytes)
            }
            fn segment_index_len(
                &self,
                id: ShuffleSegmentId,
            ) -> exn::Result<u64, goose_io::IoError> {
                self.inner.segment_index_len(id)
            }
            fn segment_index_prefix(
                &self,
                id: ShuffleSegmentId,
                max_bytes: usize,
            ) -> exn::Result<(u64, Vec<u8>), goose_io::IoError> {
                self.index_gets.fetch_add(1, Ordering::Relaxed);
                self.inner.segment_index_prefix(id, max_bytes)
            }
            fn segment_index_prefixes(
                &self,
                requests: &[(
                    ShuffleSegmentId,
                    usize,
                    Option<goose_vector::source::ShuffleRequestObserver>,
                )],
                max_concurrency: usize,
            ) -> exn::Result<Vec<(u64, Vec<u8>)>, goose_io::IoError> {
                self.index_gets.fetch_add(requests.len(), Ordering::Relaxed);
                self.inner.segment_index_prefixes(requests, max_concurrency)
            }
            fn segment_range(
                &self,
                id: ShuffleSegmentId,
                index: bool,
                offset: u64,
                len: usize,
            ) -> exn::Result<Vec<u8>, goose_io::IoError> {
                if index {
                    self.index_gets.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.data_gets.fetch_add(1, Ordering::Relaxed);
                }
                self.inner.segment_range(id, index, offset, len)
            }
            fn cleanup_job(&self, job: u64) -> exn::Result<(), goose_io::IoError> {
                self.inner.cleanup_job(job)
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "goose-packed-coalesce-16x16-{}",
            goose_io::new_run_id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let raw_store: Arc<dyn ShuffleStore> = Arc::new(
            goose_io::shuffle_store::OpenDalShuffleStore::open(
                dir.to_str().unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        let counting = Arc::new(TotalGetCountingStore {
            inner: raw_store,
            index_gets: AtomicUsize::new(0),
            data_gets: AtomicUsize::new(0),
        });
        let store: Arc<dyn ShuffleStore> = counting.clone();
        let pool = MemoryPool::unbounded();
        let job = 77u64;
        let producers = 16usize;
        let consumers = 16usize;
        let num_buckets = 64u16;
        let bucket_owners: Vec<u16> = (0..num_buckets)
            .map(|b| ((usize::from(b) * consumers) / usize::from(num_buckets)) as u16)
            .collect();

        let mut raw_runs = Vec::new();
        let mut expected_by_consumer: Vec<Vec<(u16, Vec<u8>)>> = vec![Vec::new(); consumers];
        for p in 0..producers {
            let attempt = 100 + p as u64;
            let mut writer =
                Publisher::open_with_owners(&store, job, attempt, p, &bucket_owners, &pool)
                    .unwrap();
            for b in 0..num_buckets {
                let payload = vec![((p * 7 + usize::from(b)) % 251) as u8; 128];
                writer.append(b, 0, payload.clone()).unwrap();
                raw_runs.push(ChunkRun {
                    attempt,
                    fragment: p as u32,
                    bucket: b,
                    count: 1,
                });
                expected_by_consumer[usize::from(bucket_owners[usize::from(b)])].push((b, payload));
            }
            writer.finish().unwrap().publish(vec![1]).unwrap();
        }
        for v in &mut expected_by_consumer {
            v.sort();
        }

        // Helper simulating all 16 consumers opening every segment and reading their owned buckets.
        let read_all_consumers = |runs: &[ChunkRun]| -> Vec<Vec<(u16, Vec<u8>)>> {
            let mut actual = vec![Vec::new(); consumers];
            for (c, consumer_out) in actual.iter_mut().enumerate() {
                let my_buckets: Vec<u16> = (0..num_buckets)
                    .filter(|&b| usize::from(bucket_owners[usize::from(b)]) == c)
                    .collect();
                let mut by_seg: std::collections::BTreeMap<(u64, u32), Vec<ChunkRun>> =
                    Default::default();
                for &r in runs {
                    if my_buckets.contains(&r.bucket) {
                        by_seg.entry((r.attempt, r.fragment)).or_default().push(r);
                    }
                }
                for (_, seg_runs) in by_seg {
                    let seg = Segment::open(&store, job, seg_runs[0], &pool).unwrap();
                    let mut exts: Vec<(u16, Range<u64>)> = Vec::new();
                    for r in &seg_runs {
                        for seq in 0..r.count {
                            exts.push((r.bucket, seg.extent(*r, seq).unwrap()));
                        }
                    }
                    exts.sort_unstable_by_key(|(_, r)| r.start);
                    let ranges: Vec<_> = exts.iter().map(|(_, r)| r.clone()).collect();
                    let payloads = seg.read(&ranges, &pool).unwrap();
                    for ((b, _), p) in exts.into_iter().zip(payloads) {
                        consumer_out.push((b, p.to_vec()));
                    }
                }
                consumer_out.sort();
            }
            actual
        };

        // 1. Direct 16 -> 16 reads: 256 index GETs + 256 data GETs = 512 GETs.
        counting.index_gets.store(0, Ordering::Relaxed);
        counting.data_gets.store(0, Ordering::Relaxed);
        let direct_actual = read_all_consumers(&raw_runs);
        let direct_gets = counting.index_gets.load(Ordering::Relaxed)
            + counting.data_gets.load(Ordering::Relaxed);
        assert_eq!(direct_actual, expected_by_consumer);
        assert_eq!(direct_gets, 512);

        // 2. Two-tier coalesced 16 -> 4 -> 16: Tier-1 (32 GETs) + Tier-2 (128 GETs) = 160 GETs
        //    (-68.8%).
        counting.index_gets.store(0, Ordering::Relaxed);
        counting.data_gets.store(0, Ordering::Relaxed);
        let cancelled = AtomicBool::new(false);
        let groups = 4usize;
        let mut coalesced_runs = Vec::new();
        for g in 0..groups {
            let p_start = g * (producers / groups);
            let p_end = (g + 1) * (producers / groups);
            let group_runs: Vec<ChunkRun> = raw_runs
                .iter()
                .copied()
                .filter(|r| (p_start as u32..p_end as u32).contains(&r.fragment))
                .collect();
            let out = coalesce_segments(CoalesceRequest {
                store: &store,
                job,
                input_runs: &group_runs,
                output_attempt: 900,
                output_fragment: g as u32,
                num_buckets,
                bucket_owners: &bucket_owners,
                pool: &pool,
                cancelled: &cancelled,
            })
            .unwrap();
            coalesced_runs.extend(out);
        }
        let tier1_gets = counting.index_gets.load(Ordering::Relaxed)
            + counting.data_gets.load(Ordering::Relaxed);
        let coalesced_actual = read_all_consumers(&coalesced_runs);
        let total_coalesced_gets = counting.index_gets.load(Ordering::Relaxed)
            + counting.data_gets.load(Ordering::Relaxed);
        assert_eq!(coalesced_actual, expected_by_consumer);
        assert_eq!(tier1_gets, 32);
        assert_eq!(total_coalesced_gets, 160);
        assert!(
            total_coalesced_gets * 100 <= direct_gets * 35,
            "expected >=65% GET reduction: direct={direct_gets}, coalesced={total_coalesced_gets}"
        );

        store.cleanup_job(job).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
