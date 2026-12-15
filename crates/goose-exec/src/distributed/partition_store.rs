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

//! Unified pull-based `ShufflePartitionStore` and compact `P x 8B` exchange directories.
//!
//! Replaces the legacy Push + Credit + `RetainedFrames` per-chunk HashMap design with one
//! byte-addressed partition stream per `(job_id, attempt_id, partition_id)`:
//! - **3-tier backing**: hot worker shuffle memory -> bounded coalesced shard writers on
//!   `SpillRuntime` (async local NVMe, diskless object store, or seamless tiered overflow).
//! - **Pipelined-over-pull**: hot chunks become readable immediately while the producer is still
//!   running; if a partition spills, the readable watermark pauses at the first pending spill chunk
//!   until `seal()` commits the spill readers atomically, preserving FIFO order.
//! - **Compact directory (`P x 8B`)**: each producer reports one compact byte-length table per
//!   stage; the coordinator freezes it once into `Arc<[u8]>` for zero-copy broadcast to all
//!   downstream workers.
//! - **Exact byte-range skew slicing**: a chunk starting at `chunk.byte_offset` belongs to the
//!   unique slice `[start_offset, end_offset)` with `start_offset <= chunk.byte_offset <
//!   end_offset`, guaranteeing zero duplicates and zero dropped rows without shipping per-chunk
//!   offsets.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::RowVectorChunkEncoder;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::MutexGuard;

use super::DistributedError;
use super::protocol::BufReader;
use super::protocol::BufWriter;
use super::protocol::ChunkPayload;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::spill_arbiter::SpillArbiter;

/// Maximum coalesced spill shard writers opened per producer attempt.
///
/// Keeping shard fanout bounded (`<= 8`) avoids opening hundreds of small scratch files while
/// still letting `SpillFileReader::read_wire_chunks` coalesce contiguous partition reads.
pub const MAX_PARTITION_SPILL_SHARDS: usize = 8;

/// Hard upper bound on partitions in a single compact exchange directory.
pub const MAX_SHUFFLE_PARTITIONS: usize = u16::MAX as usize;

/// Default maximum bytes returned in a single `FetchChunk` RPC response.
pub const DEFAULT_FETCH_BATCH_BYTES: u32 = 4 * 1024 * 1024;

/// Maximum poll wait accepted by a server handling a pipelined-over-pull `FetchChunk`.
pub const MAX_PIPELINED_WAIT_MS: u64 = 50;

/// Status returned with a `FetchChunk` response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchStatus {
    /// Returned chunks (possibly empty if clipped) and more data remains within the requested
    /// slice.
    MoreData,
    /// Producer is still running and no readable bytes are available yet at `byte_offset`.
    Pending,
    /// Terminal response for the requested `[start_offset, end_offset)` slice; any final chunks
    /// are included in `chunks`, saving an extra empty EOF round-trip.
    Eof,
}

impl FetchStatus {
    /// Encodes status as a single wire byte.
    pub fn to_wire(self) -> u8 {
        match self {
            Self::MoreData => 0,
            Self::Pending => 1,
            Self::Eof => 2,
        }
    }

    /// Decodes a wire status byte.
    pub fn from_wire(tag: u8) -> exn::Result<Self, DistributedError> {
        match tag {
            0 => Ok(Self::MoreData),
            1 => Ok(Self::Pending),
            2 => Ok(Self::Eof),
            other => Err(DistributedError::data_corruption(format!(
                "Invalid pull shuffle fetch status tag {other}"
            ))
            .into()),
        }
    }
}

/// Request to fetch framed chunks from one producer's partition byte range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchChunkRequest {
    pub job_id: u64,
    pub exchange_id: u64,
    pub attempt_id: u64,
    pub partition_id: u16,
    /// Inclusive starting byte offset within the partition's logical byte stream.
    pub byte_offset: u64,
    /// Exclusive upper byte bound (`u64::MAX` reads through partition EOF).
    ///
    /// A chunk is included iff `byte_offset <= chunk.byte_offset < end_offset`.
    pub end_offset: u64,
    /// Maximum encoded chunk bytes to return in one response (at least one chunk is always
    /// returned if an oversized single chunk starts inside the slice).
    pub max_bytes: u32,
    /// Optional bounded wait (ms) when the producer is still active (pipelined-over-pull).
    pub wait_ms: u32,
}

/// Response returned by `ShufflePartitionStore::fetch_chunks` and `FetchShuffleChunk` RPCs.
#[derive(Debug, Clone)]
pub struct FetchChunkResponse {
    pub chunks: Vec<ChunkPayload>,
    pub next_offset: u64,
    pub status: FetchStatus,
}

/// Local fast-path fetch item preserving zero-copy `RowVector` batches when available.
#[derive(Debug, Clone)]
pub enum LocalFetchItem {
    Rows(RowVector),
    Wire(ChunkPayload),
}

/// Response returned by `ShufflePartitionStore::fetch_local`.
#[derive(Debug, Clone)]
pub struct LocalFetchResponse {
    pub items: Vec<LocalFetchItem>,
    pub next_offset: u64,
    pub status: FetchStatus,
}

/// Compact per-producer partition offset/length table reported once per stage (`P x 8B`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactPartitionTable {
    pub attempt_id: u64,
    pub producer_id: u32,
    pub total_rows: u64,
    /// Exact logical byte length of each partition `0..P`.
    pub partition_bytes: Vec<u64>,
}

impl CompactPartitionTable {
    /// Number of partitions in this table.
    pub fn num_partitions(&self) -> u16 {
        u16::try_from(self.partition_bytes.len()).unwrap_or(u16::MAX)
    }

    /// Total logical bytes across all partitions.
    pub fn total_bytes(&self) -> u64 {
        self.partition_bytes
            .iter()
            .copied()
            .fold(0u64, u64::saturating_add)
    }

    /// Encodes the table into a compact binary stream (`22 + P * 8` bytes).
    pub fn encode_into(&self, w: &mut BufWriter) {
        w.u64(self.attempt_id);
        w.u32(self.producer_id);
        w.u64(self.total_rows);
        let count = u16::try_from(self.partition_bytes.len()).unwrap_or(u16::MAX);
        w.u16(count);
        for &bytes in self.partition_bytes.iter().take(usize::from(count)) {
            w.u64(bytes);
        }
    }

    /// Decodes a compact partition table with strict remaining-byte validation.
    pub fn decode(r: &mut BufReader<'_>) -> exn::Result<Self, DistributedError> {
        let attempt_id = r.u64()?;
        let producer_id = r.u32()?;
        let total_rows = r.u64()?;
        let count = usize::from(r.u16()?);
        if count > MAX_SHUFFLE_PARTITIONS || count > r.remaining() / 8 {
            return Err(DistributedError::data_corruption(
                "Truncated compact partition byte table",
            )
            .into());
        }
        let mut partition_bytes = Vec::with_capacity(count);
        for _ in 0..count {
            partition_bytes.push(r.u64()?);
        }
        Ok(Self {
            attempt_id,
            producer_id,
            total_rows,
            partition_bytes,
        })
    }
}

/// One producer entry inside an [`ExchangeDirectory`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerPartitionEntry {
    pub attempt_id: u64,
    pub producer_id: u32,
    pub addr_idx: u32,
    pub total_rows: u64,
    pub partition_bytes: Vec<u64>,
}

/// One concrete byte-range slice to pull from a specific producer partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionByteSlice {
    pub exchange_id: u64,
    pub attempt_id: u64,
    pub producer_id: u32,
    pub producer_addr: String,
    pub partition_id: u16,
    pub start_offset: u64,
    pub end_offset: u64,
}

impl PartitionByteSlice {
    /// Byte span covered by this slice (`0` if empty or unbounded `u64::MAX` sentinel).
    pub fn bounded_bytes(&self) -> u64 {
        if self.end_offset == u64::MAX {
            0
        } else {
            self.end_offset.saturating_sub(self.start_offset)
        }
    }
}

/// Coordinator-assembled compact exchange directory across all producer workers.
///
/// Call [`ExchangeDirectory::freeze`] once to obtain an `Arc<[u8]>` [`PreSerializedDirectory`]
/// that can be broadcast zero-copy to every downstream worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeDirectory {
    pub exchange_id: u64,
    pub num_partitions: u16,
    pub producer_addrs: Vec<String>,
    pub entries: Vec<ProducerPartitionEntry>,
}

/// Pre-serialized `Arc<[u8]>` wire image of an [`ExchangeDirectory`] for zero-copy fan-out.
#[derive(Debug, Clone)]
pub struct PreSerializedDirectory {
    exchange_id: u64,
    num_partitions: u16,
    wire_bytes: Arc<[u8]>,
}

impl PreSerializedDirectory {
    /// Exchange identifier.
    pub fn exchange_id(&self) -> u64 {
        self.exchange_id
    }

    /// Number of logical partitions in the directory.
    pub fn num_partitions(&self) -> u16 {
        self.num_partitions
    }

    /// Shared immutable wire bytes (`Arc<[u8]>`) suitable for zero-copy vectored broadcast.
    pub fn as_bytes(&self) -> &[u8] {
        &self.wire_bytes
    }

    /// Clones the shared byte handle in `O(1)` without copying payload bytes.
    pub fn wire_arc(&self) -> Arc<[u8]> {
        Arc::clone(&self.wire_bytes)
    }

    /// Decodes the frozen wire image back into an [`ExchangeDirectory`].
    pub fn decode(&self) -> exn::Result<ExchangeDirectory, DistributedError> {
        ExchangeDirectory::decode_bytes(&self.wire_bytes)
    }
}

impl ExchangeDirectory {
    /// Builds a validated directory from per-producer compact partition tables.
    pub fn from_tables(
        exchange_id: u64,
        num_partitions: u16,
        producers: Vec<(String, CompactPartitionTable)>,
    ) -> Result<Self, DistributedError> {
        let mut addr_indices: HashMap<String, u32> = HashMap::new();
        let mut producer_addrs = Vec::new();
        let mut entries = Vec::with_capacity(producers.len());
        let expected = usize::from(num_partitions);
        for (addr, table) in producers {
            if table.partition_bytes.len() != expected {
                return Err(DistributedError::data_corruption(format!(
                    "Producer {} reported {} partitions, expected {expected}",
                    table.producer_id,
                    table.partition_bytes.len()
                )));
            }
            let addr_idx = match addr_indices.get(&addr) {
                Some(&idx) => idx,
                None => {
                    let idx = u32::try_from(producer_addrs.len()).map_err(|_| {
                        DistributedError::internal("Exchange producer count overflow")
                    })?;
                    producer_addrs.push(addr.clone());
                    addr_indices.insert(addr, idx);
                    idx
                }
            };
            entries.push(ProducerPartitionEntry {
                attempt_id: table.attempt_id,
                producer_id: table.producer_id,
                addr_idx,
                total_rows: table.total_rows,
                partition_bytes: table.partition_bytes,
            });
        }
        Ok(Self {
            exchange_id,
            num_partitions,
            producer_addrs,
            entries,
        })
    }

    /// Total rows reported across all producers.
    pub fn total_rows(&self) -> u64 {
        self.entries
            .iter()
            .map(|e| e.total_rows)
            .fold(0u64, u64::saturating_add)
    }

    /// Total logical bytes reported across all producers and partitions.
    pub fn total_bytes(&self) -> u64 {
        self.entries
            .iter()
            .flat_map(|e| e.partition_bytes.iter().copied())
            .fold(0u64, u64::saturating_add)
    }

    /// Aggregated logical bytes per partition `0..num_partitions`.
    pub fn per_partition_bytes(&self) -> Vec<u64> {
        let mut totals = vec![0u64; usize::from(self.num_partitions)];
        for entry in &self.entries {
            for (dst, &bytes) in totals.iter_mut().zip(&entry.partition_bytes) {
                *dst = dst.saturating_add(bytes);
            }
        }
        totals
    }

    /// Serializes this directory once into a shared immutable [`PreSerializedDirectory`].
    pub fn freeze(&self) -> PreSerializedDirectory {
        let mut w = BufWriter::new();
        self.encode_into(&mut w);
        PreSerializedDirectory {
            exchange_id: self.exchange_id,
            num_partitions: self.num_partitions,
            wire_bytes: Arc::from(w.buf.into_boxed_slice()),
        }
    }

    /// Encodes the directory into a [`BufWriter`].
    pub fn encode_into(&self, w: &mut BufWriter) {
        w.u64(self.exchange_id);
        w.u16(self.num_partitions);
        w.write_slice(&self.producer_addrs, |w, addr| w.str(addr));
        w.write_slice(&self.entries, |w, entry| {
            w.u64(entry.attempt_id);
            w.u32(entry.producer_id);
            w.u32(entry.addr_idx);
            w.u64(entry.total_rows);
            for &bytes in entry
                .partition_bytes
                .iter()
                .take(usize::from(self.num_partitions))
            {
                w.u64(bytes);
            }
        });
    }

    /// Decodes a directory from its exact frozen byte image.
    pub fn decode_bytes(bytes: &[u8]) -> exn::Result<Self, DistributedError> {
        let mut r = BufReader::new(bytes);
        let dir = Self::decode(&mut r)?;
        if r.remaining() != 0 {
            return Err(DistributedError::data_corruption(
                "Trailing bytes in serialized exchange directory",
            )
            .into());
        }
        Ok(dir)
    }

    /// Decodes a directory from a [`BufReader`].
    pub fn decode(r: &mut BufReader<'_>) -> exn::Result<Self, DistributedError> {
        let exchange_id = r.u64()?;
        let num_partitions = r.u16()?;
        let part_count = usize::from(num_partitions);
        let producer_addrs = r.read_vec(BufReader::str)?;
        let entry_count = r.collection_len()?;
        let min_entry_bytes = 8usize
            .saturating_add(4)
            .saturating_add(4)
            .saturating_add(8)
            .saturating_add(part_count.saturating_mul(8));
        if min_entry_bytes == 0 || entry_count > r.remaining() / min_entry_bytes {
            return Err(
                DistributedError::data_corruption("Truncated exchange directory entries").into(),
            );
        }
        let mut entries = Vec::with_capacity(entry_count);
        for _ in 0..entry_count {
            let attempt_id = r.u64()?;
            let producer_id = r.u32()?;
            let addr_idx = r.u32()?;
            if (addr_idx as usize) >= producer_addrs.len() {
                return Err(DistributedError::data_corruption(
                    "Exchange directory producer address index out of bounds",
                )
                .into());
            }
            let total_rows = r.u64()?;
            let mut partition_bytes = Vec::with_capacity(part_count);
            for _ in 0..part_count {
                partition_bytes.push(r.u64()?);
            }
            entries.push(ProducerPartitionEntry {
                attempt_id,
                producer_id,
                addr_idx,
                total_rows,
                partition_bytes,
            });
        }
        Ok(Self {
            exchange_id,
            num_partitions,
            producer_addrs,
            entries,
        })
    }

    /// Plans full-partition fetch slices for `assigned_partitions` on `worker_id`, rotating
    /// producers by `worker_id` (local producer first) to prevent N-to-1 incast.
    pub fn plan_worker_slices(
        &self,
        assigned_partitions: &[u16],
        worker_id: u32,
        include_unsealed: bool,
    ) -> Vec<PartitionByteSlice> {
        let producer_count = self.entries.len();
        if producer_count == 0 || assigned_partitions.is_empty() {
            return Vec::new();
        }
        let shift = (worker_id as usize) % producer_count;
        let mut slices = Vec::new();
        for offset in 0..producer_count {
            let entry = &self.entries[(shift + offset) % producer_count];
            let addr = &self.producer_addrs[entry.addr_idx as usize];
            for &partition_id in assigned_partitions {
                let Some(&bytes) = entry.partition_bytes.get(usize::from(partition_id)) else {
                    continue;
                };
                if bytes == 0 && !include_unsealed {
                    continue;
                }
                slices.push(PartitionByteSlice {
                    exchange_id: self.exchange_id,
                    attempt_id: entry.attempt_id,
                    producer_id: entry.producer_id,
                    producer_addr: addr.clone(),
                    partition_id,
                    start_offset: 0,
                    end_offset: if include_unsealed { u64::MAX } else { bytes },
                });
            }
        }
        slices
    }

    /// Splits skewed partitions whose aggregated size exceeds `skew_threshold_bytes` into
    /// contiguous disjoint byte-range slices of approximately `target_slice_bytes`, distributing
    /// slices across `num_workers` by greedy least-loaded assignment.
    ///
    /// Every byte `[0, partition_bytes)` of every non-empty `(producer, partition)` appears in
    /// **exact once** across the returned per-worker slice lists.
    pub fn plan_skew_byte_slices(
        &self,
        num_workers: usize,
        skew_threshold_bytes: u64,
        target_slice_bytes: u64,
    ) -> Vec<Vec<PartitionByteSlice>> {
        let workers = num_workers.max(1);
        let mut assigned: Vec<Vec<PartitionByteSlice>> = vec![Vec::new(); workers];
        let mut worker_loads = vec![0u64; workers];
        let per_part = self.per_partition_bytes();
        let slice_step = target_slice_bytes.max(1);

        // Emit slices for large partitions first so greedy bin-packing balances heavy work.
        let mut order: Vec<u16> = (0..self.num_partitions).collect();
        order.sort_by(|&a, &b| {
            per_part[usize::from(b)]
                .cmp(&per_part[usize::from(a)])
                .then_with(|| a.cmp(&b))
        });

        for partition_id in order {
            let total = per_part[usize::from(partition_id)];
            if total == 0 {
                continue;
            }
            if skew_threshold_bytes > 0 && total > skew_threshold_bytes && workers > 1 {
                for entry in &self.entries {
                    let bytes = entry.partition_bytes[usize::from(partition_id)];
                    if bytes == 0 {
                        continue;
                    }
                    let addr = &self.producer_addrs[entry.addr_idx as usize];
                    let mut start = 0u64;
                    while start < bytes {
                        let end = start.saturating_add(slice_step).min(bytes);
                        let target = worker_loads
                            .iter()
                            .enumerate()
                            .min_by_key(|&(idx, &load)| (load, idx))
                            .map_or(0, |(idx, _)| idx);
                        worker_loads[target] = worker_loads[target].saturating_add(end - start);
                        assigned[target].push(PartitionByteSlice {
                            exchange_id: self.exchange_id,
                            attempt_id: entry.attempt_id,
                            producer_id: entry.producer_id,
                            producer_addr: addr.clone(),
                            partition_id,
                            start_offset: start,
                            end_offset: end,
                        });
                        start = end;
                    }
                }
            } else {
                let target = worker_loads
                    .iter()
                    .enumerate()
                    .min_by_key(|&(idx, &load)| (load, idx))
                    .map_or(0, |(idx, _)| idx);
                worker_loads[target] = worker_loads[target].saturating_add(total);
                for entry in &self.entries {
                    let bytes = entry.partition_bytes[usize::from(partition_id)];
                    if bytes == 0 {
                        continue;
                    }
                    assigned[target].push(PartitionByteSlice {
                        exchange_id: self.exchange_id,
                        attempt_id: entry.attempt_id,
                        producer_id: entry.producer_id,
                        producer_addr: self.producer_addrs[entry.addr_idx as usize].clone(),
                        partition_id,
                        start_offset: 0,
                        end_offset: bytes,
                    });
                }
            }
        }

        // Rotate each worker's slices so local producer comes first.
        let producers = self.entries.len();
        if producers > 1 {
            for (wid, slices) in assigned.iter_mut().enumerate() {
                let shift = wid % producers;
                slices.sort_by_key(|s| {
                    let p = (s.producer_id as usize) % producers;
                    (
                        (p + producers - shift) % producers,
                        s.partition_id,
                        s.start_offset,
                    )
                });
            }
        }
        assigned
    }
}

struct ChargedWireBytes {
    bytes: Arc<Vec<u8>>,
    _reservation: MemoryReservation,
}

impl AsRef<[u8]> for ChargedWireBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

struct OwnedSpan {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}

struct SpanSlice {
    span: Arc<OwnedSpan>,
    range: std::ops::Range<usize>,
}

impl AsRef<[u8]> for SpanSlice {
    fn as_ref(&self) -> &[u8] {
        &self.span.bytes[self.range.clone()]
    }
}

struct LazyWirePayload {
    bytes: Arc<Vec<u8>>,
    _reservation: Arc<Mutex<MemoryReservation>>,
}

impl AsRef<[u8]> for LazyWirePayload {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

#[derive(Clone)]
enum ChunkLoc {
    HotWire(ChunkPayload),
    HotLocal {
        batch: RowVector,
        _row_charge: Arc<MemoryReservation>,
        wire_charge: Arc<Mutex<MemoryReservation>>,
        wire: Arc<Mutex<Option<Arc<Vec<u8>>>>>,
    },
    PendingSpill {
        shard_idx: usize,
        chunk_idx: usize,
    },
    Spilled {
        reader: Arc<dyn SpillFileReader>,
        chunk_idx: usize,
    },
}

struct PartitionChunk {
    byte_offset: u64,
    byte_len: u32,
    loc: ChunkLoc,
}

type SelectedChunk = (u64, u32, ChunkLoc);
type ChunkSelection = (Vec<SelectedChunk>, u64, FetchStatus);
type SpilledReadGroup = (Arc<dyn SpillFileReader>, Vec<(usize, usize, usize)>);

#[derive(Default)]
struct PartitionState {
    chunks: Vec<PartitionChunk>,
    total_bytes: u64,
    readable_bytes: u64,
    pending_spill_count: usize,
    sealed: bool,
}

impl PartitionState {
    fn push_chunk(&mut self, byte_len: u32, loc: ChunkLoc) -> u64 {
        let stride = byte_len.max(1);
        let offset = self.total_bytes;
        let is_pending = matches!(loc, ChunkLoc::PendingSpill { .. });
        if is_pending {
            self.pending_spill_count += 1;
        }
        self.chunks.push(PartitionChunk {
            byte_offset: offset,
            byte_len: stride,
            loc,
        });
        self.total_bytes = self.total_bytes.saturating_add(u64::from(stride));
        if self.pending_spill_count == 0 {
            self.readable_bytes = self.total_bytes;
        }
        offset
    }
}

struct AttemptPartitions {
    job_id: u64,
    attempt_id: u64,
    producer_id: u32,
    num_partitions: u16,
    partitions: Vec<Mutex<PartitionState>>,
    ready_cv: Condvar,
    wait_mu: Mutex<()>,
    sealed: AtomicBool,
    aborted: Mutex<Option<DistributedError>>,
    total_rows: AtomicU64,
    cancelled: Arc<AtomicBool>,
}

impl AttemptPartitions {
    fn new(
        job_id: u64,
        attempt_id: u64,
        producer_id: u32,
        num_partitions: u16,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        let count = usize::from(num_partitions.max(1));
        Self {
            job_id,
            attempt_id,
            producer_id,
            num_partitions: num_partitions.max(1),
            partitions: (0..count).map(|_| Mutex::default()).collect(),
            ready_cv: Condvar::new(),
            wait_mu: Mutex::new(()),
            sealed: AtomicBool::new(false),
            aborted: Mutex::new(None),
            total_rows: AtomicU64::new(0),
            cancelled,
        }
    }

    fn check_open(&self) -> Result<(), DistributedError> {
        if let Some(err) = self.aborted.lock().as_ref() {
            return Err(err.clone());
        }
        if self.cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled(
                "Shuffle partition attempt cancelled",
            ));
        }
        if QueryDeadline::current().remaining_ms() == Some(0) {
            return Err(DistributedError::cancelled("Query deadline expired"));
        }
        Ok(())
    }

    fn notify_waiters(&self) {
        let _guard = self.wait_mu.lock();
        self.ready_cv.notify_all();
    }
}

#[derive(Default)]
struct SpillShardState {
    writer: Option<Box<dyn SpillFileWriter>>,
    chunk_count: usize,
}

#[derive(Default)]
struct ReplayWaiters {
    users: Mutex<usize>,
    changed: Condvar,
}

struct ReplayLease {
    memory: MemoryReservation,
    waiters: Arc<ReplayWaiters>,
}

impl Drop for ReplayLease {
    fn drop(&mut self) {
        self.memory.shrink(self.memory.bytes());
        *self.waiters.users.lock() -= 1;
        self.waiters.changed.notify_all();
    }
}

/// Producer-side writer for one `(job_id, attempt_id)` inside [`ShufflePartitionStore`].
///
/// Dropping without calling [`Self::seal`] automatically aborts the attempt, drops any open
/// spill files, and wakes pipelined consumers with a cancellation error.
pub struct ShuffleAttemptWriter {
    store: Arc<ShufflePartitionStore>,
    attempt: Arc<AttemptPartitions>,
    spill: Option<Arc<dyn SpillRuntime>>,
    shards: Vec<Mutex<SpillShardState>>,
    finished: bool,
}

impl ShuffleAttemptWriter {
    /// Returns the attempt identifier.
    pub fn attempt_id(&self) -> u64 {
        self.attempt.attempt_id
    }

    /// Records logical row count emitted by this producer attempt.
    pub fn add_rows(&self, rows: u64) {
        self.attempt.total_rows.fetch_add(rows, Ordering::Relaxed);
    }

    /// Appends one encoded wire chunk to `partition_id`.
    ///
    /// Hot chunks stay in worker shuffle memory and immediately advance the pipelined-over-pull
    /// readable watermark; when memory crosses the soft threshold (50% of the worker shuffle pool)
    /// or `force_spill` is enabled, chunks seamlessly spill to a bounded coalesced shard writer
    /// backed by `SpillRuntime` (`DiskSpillRuntime`, `ObjectStoreSpillRuntime`, or
    /// `TieredSpillRuntime`).
    ///
    /// Returns bytes written to spill storage (`0` if kept hot in memory).
    pub fn append_wire(
        &self,
        partition_id: u16,
        bytes: Arc<Vec<u8>>,
    ) -> Result<u64, DistributedError> {
        self.attempt.check_open()?;
        let p_idx = usize::from(partition_id);
        if p_idx >= self.attempt.partitions.len() {
            return Err(DistributedError::internal(format!(
                "Shuffle partition {partition_id} out of range ({})",
                self.attempt.num_partitions
            )));
        }
        let wire_len = u32::try_from(bytes.len())
            .map_err(|_| DistributedError::internal("Encoded shuffle chunk exceeds 4 GiB limit"))?;
        let force_spill = self.store.force_spill && self.spill.is_some();
        let mut mem_err = None;
        if !force_spill {
            let mut reservation =
                MemoryReservation::new(Some(self.store.pool.clone()), "ShufflePartitionHotChunk");
            match reservation.try_grow(bytes.capacity()) {
                Ok(())
                    if self.spill.is_none()
                        || self.store.pool.reserved_bytes()
                            <= self.store.pool.limit_bytes() / 2 =>
                {
                    let payload = ChunkPayload::from_owner(ChargedWireBytes {
                        bytes,
                        _reservation: reservation,
                    });
                    let mut part = self.attempt.partitions[p_idx].lock();
                    self.attempt.check_open()?;
                    let prev_readable = part.readable_bytes;
                    part.push_chunk(wire_len, ChunkLoc::HotWire(payload));
                    let advanced = part.readable_bytes > prev_readable;
                    drop(part);
                    if advanced {
                        self.attempt.notify_waiters();
                    }
                    return Ok(0);
                }
                Ok(()) => drop(reservation),
                Err(err) => {
                    drop(reservation);
                    mem_err = Some(err);
                }
            }
        }

        let Some(spill) = self.spill.as_ref() else {
            let err = mem_err.expect("hot reservation must fail when spill runtime is absent");
            return Err(DistributedError::from_exec_value(&err));
        };

        let shard_idx = p_idx % self.shards.len();
        let (chunk_idx, spilled_bytes) = {
            let mut shard = self.shards[shard_idx].lock();
            self.attempt.check_open()?;
            if shard.writer.is_none() {
                shard.writer = Some(
                    spill
                        .create_spill_file("exchange")
                        .map_err(|e| DistributedError::from_io_value(&e))?,
                );
            }
            let writer = shard.writer.as_mut().expect("opened shard spill writer");
            let written = writer
                .write_wire_chunk(&bytes)
                .map_err(|e| DistributedError::from_io_value(&e))?;
            let idx = shard.chunk_count;
            shard.chunk_count += 1;
            (idx, written)
        };

        let mut part = self.attempt.partitions[p_idx].lock();
        self.attempt.check_open()?;
        part.push_chunk(
            wire_len,
            ChunkLoc::PendingSpill {
                shard_idx,
                chunk_idx,
            },
        );
        Ok(spilled_bytes)
    }

    /// Stores a local [`RowVector`] zero-copy for same-worker consumers when memory stays below
    /// the 25% hot local cap. Returns `Ok(true)` if admitted locally, or `Ok(false)` if the
    /// caller should encode and call [`Self::append_wire`].
    pub fn try_append_local_rows(
        &self,
        partition_id: u16,
        batch: &RowVector,
    ) -> Result<bool, DistributedError> {
        self.attempt.check_open()?;
        let p_idx = usize::from(partition_id);
        if p_idx >= self.attempt.partitions.len() {
            return Err(DistributedError::internal(format!(
                "Shuffle partition {partition_id} out of range ({})",
                self.attempt.num_partitions
            )));
        }
        if self.store.force_spill && self.spill.is_some() {
            return Ok(false);
        }
        let cap = self.store.pool.limit_bytes() / 4;
        if self.store.pool.reserved_bytes() >= cap {
            return Ok(false);
        }
        let mut wire_charge =
            MemoryReservation::new(Some(self.store.pool.clone()), "ShufflePartitionLocalEncode");
        let bound = goose_vector::GooseFrame::encode_workspace_bound(batch).saturating_add(8);
        if wire_charge.try_grow(bound).is_err() || self.store.pool.reserved_bytes() > cap {
            return Ok(false);
        }
        let compact = batch.compact();
        let Ok(row_charge) = crate::spill_buffer::charge_batch(
            &compact,
            Some(self.store.pool.clone()),
            "ShufflePartitionLocalRows",
            None,
        ) else {
            return Ok(false);
        };
        if self.store.pool.reserved_bytes() > cap {
            return Ok(false);
        }
        let logical_len = u32::try_from(compact.approx_memory_bytes().max(1)).unwrap_or(u32::MAX);
        let mut part = self.attempt.partitions[p_idx].lock();
        self.attempt.check_open()?;
        let prev_readable = part.readable_bytes;
        part.push_chunk(
            logical_len,
            ChunkLoc::HotLocal {
                batch: compact,
                _row_charge: Arc::new(row_charge),
                wire_charge: Arc::new(Mutex::new(wire_charge)),
                wire: Arc::new(Mutex::new(None)),
            },
        );
        let advanced = part.readable_bytes > prev_readable;
        drop(part);
        if advanced {
            self.attempt.notify_waiters();
        }
        Ok(true)
    }

    /// Seals every open spill shard writer atomically, advances every partition's readable
    /// watermark to EOF, wakes waiting pipelined consumers, and returns the compact `P x 8B`
    /// [`CompactPartitionTable`].
    pub fn seal(mut self) -> Result<CompactPartitionTable, DistributedError> {
        self.attempt.check_open()?;
        let mut sealed_readers: Vec<Option<Arc<dyn SpillFileReader>>> =
            Vec::with_capacity(self.shards.len());
        for shard_mu in std::mem::take(&mut self.shards) {
            let shard = shard_mu.into_inner();
            if let Some(writer) = shard.writer {
                self.attempt.check_open()?;
                let reader: Arc<dyn SpillFileReader> = Arc::from(
                    writer
                        .finish()
                        .map_err(|e| DistributedError::from_io_value(&e))?,
                );
                sealed_readers.push(Some(reader));
            } else {
                sealed_readers.push(None);
            }
        }

        let mut partition_bytes = Vec::with_capacity(self.attempt.partitions.len());
        for part_mu in &self.attempt.partitions {
            let mut part = part_mu.lock();
            for chunk in &mut part.chunks {
                if let ChunkLoc::PendingSpill {
                    shard_idx,
                    chunk_idx,
                } = chunk.loc
                {
                    let reader = sealed_readers
                        .get(shard_idx)
                        .and_then(|r| r.as_ref())
                        .ok_or_else(|| {
                            DistributedError::internal("Missing sealed shuffle spill shard reader")
                        })?;
                    chunk.loc = ChunkLoc::Spilled {
                        reader: Arc::clone(reader),
                        chunk_idx,
                    };
                }
            }
            part.pending_spill_count = 0;
            part.readable_bytes = part.total_bytes;
            part.sealed = true;
            partition_bytes.push(part.total_bytes);
        }

        self.attempt.sealed.store(true, Ordering::Release);
        self.finished = true;
        self.attempt.notify_waiters();

        Ok(CompactPartitionTable {
            attempt_id: self.attempt.attempt_id,
            producer_id: self.attempt.producer_id,
            total_rows: self.attempt.total_rows.load(Ordering::Relaxed),
            partition_bytes,
        })
    }

    /// Explicitly aborts the attempt, dropping unsealed spill writers and waking all waiters.
    pub fn abort(mut self, err: DistributedError) {
        self.finished = true;
        self.shards.clear();
        *self.attempt.aborted.lock() = Some(err);
        self.attempt.notify_waiters();
        self.store
            .discard_attempt(self.attempt.job_id, self.attempt.attempt_id);
    }
}

impl Drop for ShuffleAttemptWriter {
    fn drop(&mut self) {
        if !self.finished {
            self.shards.clear();
            let mut aborted = self.attempt.aborted.lock();
            if aborted.is_none() {
                *aborted = Some(DistributedError::cancelled(
                    "Shuffle producer attempt dropped before sealing",
                ));
            }
            drop(aborted);
            self.attempt.notify_waiters();
            self.store
                .discard_attempt(self.attempt.job_id, self.attempt.attempt_id);
        }
    }
}

/// Per-worker unified pull-based shuffle partition store.
pub struct ShufflePartitionStore {
    pool: Arc<MemoryPool>,
    force_spill: bool,
    attempts: Mutex<HashMap<(u64, u64), Arc<AttemptPartitions>>>,
    job_arbiters: Mutex<HashMap<u64, Arc<SpillArbiter>>>,
    replays: Arc<ReplayWaiters>,
}

impl ShufflePartitionStore {
    /// Creates a new partition store charging hot shuffle chunks to `pool`.
    pub fn new(pool: Arc<MemoryPool>, force_spill: bool) -> Arc<Self> {
        Arc::new(Self {
            pool,
            force_spill,
            attempts: Mutex::default(),
            job_arbiters: Mutex::default(),
            replays: Arc::default(),
        })
    }

    /// Returns the memory ceiling of the worker shuffle pool.
    pub fn limit_bytes(&self) -> usize {
        self.pool.limit_bytes()
    }

    /// Returns bytes currently reserved in the worker shuffle pool.
    pub fn reserved_bytes(&self) -> usize {
        self.pool.reserved_bytes()
    }

    /// Registers a per-job spill arbiter so cold partition reads can trigger operator spill
    /// when worker memory is tight.
    pub(crate) fn set_job_arbiter(&self, job_id: u64, arbiter: Arc<SpillArbiter>) {
        self.job_arbiters.lock().insert(job_id, arbiter);
    }

    /// Opens a producer attempt for `num_partitions` partitions.
    ///
    /// Registers the attempt immediately so pipelined-over-pull consumers can begin fetching
    /// hot chunks as soon as the producer appends them.
    pub fn begin_attempt(
        self: &Arc<Self>,
        job_id: u64,
        attempt_id: u64,
        producer_id: u32,
        num_partitions: u16,
        spill: Option<Arc<dyn SpillRuntime>>,
        cancelled: Arc<AtomicBool>,
    ) -> Result<ShuffleAttemptWriter, DistributedError> {
        let count = usize::from(num_partitions.max(1));
        let attempt = Arc::new(AttemptPartitions::new(
            job_id,
            attempt_id,
            producer_id,
            num_partitions.max(1),
            cancelled,
        ));
        {
            let mut map = self.attempts.lock();
            match map.entry((job_id, attempt_id)) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(Arc::clone(&attempt));
                }
                std::collections::hash_map::Entry::Occupied(_) => {
                    return Err(DistributedError::data_corruption(format!(
                        "Duplicate shuffle partition attempt ({job_id}, {attempt_id})"
                    )));
                }
            }
        }
        let shard_count = count.clamp(1, MAX_PARTITION_SPILL_SHARDS);
        Ok(ShuffleAttemptWriter {
            store: Arc::clone(self),
            attempt,
            spill,
            shards: (0..shard_count).map(|_| Mutex::default()).collect(),
            finished: false,
        })
    }

    /// Releases every attempt and spill file owned by `job_id`.
    pub fn clear_job(&self, job_id: u64) {
        let removed: Vec<Arc<AttemptPartitions>> = {
            let mut map = self.attempts.lock();
            map.extract_if(|&(j, _), _| j == job_id)
                .map(|(_, attempt)| attempt)
                .collect()
        };
        self.job_arbiters.lock().remove(&job_id);
        for attempt in &removed {
            let mut aborted = attempt.aborted.lock();
            if aborted.is_none() && !attempt.sealed.load(Ordering::Acquire) {
                *aborted = Some(DistributedError::cancelled("Shuffle job cleared"));
            }
            drop(aborted);
            attempt.notify_waiters();
        }
        drop(removed);
    }

    /// Discards one specific `(job_id, attempt_id)` attempt and releases its resources.
    pub fn discard_attempt(&self, job_id: u64, attempt_id: u64) {
        let removed = self.attempts.lock().remove(&(job_id, attempt_id));
        if let Some(attempt) = removed {
            attempt.notify_waiters();
            drop(attempt);
        }
    }

    /// Returns total hot in-memory wire/local bytes currently pinned by `job_id`.
    pub fn job_hot_bytes(&self, job_id: u64) -> usize {
        let attempts: Vec<Arc<AttemptPartitions>> = self
            .attempts
            .lock()
            .iter()
            .filter(|&(&(j, _), _)| j == job_id)
            .map(|(_, attempt)| Arc::clone(attempt))
            .collect();
        let mut total = 0usize;
        for attempt in attempts {
            for part_mu in &attempt.partitions {
                let part = part_mu.lock();
                for chunk in &part.chunks {
                    match &chunk.loc {
                        ChunkLoc::HotWire(payload) => {
                            total = total.saturating_add(payload.len());
                        }
                        ChunkLoc::HotLocal {
                            _row_charge,
                            wire_charge,
                            ..
                        } => {
                            total = total
                                .saturating_add(_row_charge.bytes())
                                .saturating_add(wire_charge.lock().bytes());
                        }
                        ChunkLoc::PendingSpill { .. } | ChunkLoc::Spilled { .. } => {}
                    }
                }
            }
        }
        total
    }

    /// Evicts up to `target_bytes` of sealed hot wire chunks for `job_id` onto `spill`,
    /// releasing their worker memory reservations while preserving byte offsets.
    pub fn evict_hot(
        &self,
        job_id: u64,
        target_bytes: usize,
        spill: &dyn SpillRuntime,
        cancelled: &AtomicBool,
    ) -> Result<u64, DistributedError> {
        if target_bytes == 0 {
            return Ok(0);
        }
        let attempts: Vec<Arc<AttemptPartitions>> = self
            .attempts
            .lock()
            .iter()
            .filter(|&(&(j, _), attempt)| j == job_id && attempt.sealed.load(Ordering::Acquire))
            .map(|(_, attempt)| Arc::clone(attempt))
            .collect();
        let mut selected: Vec<(Arc<AttemptPartitions>, usize, usize, ChunkPayload)> = Vec::new();
        let mut remaining = target_bytes;
        for attempt in attempts {
            for (p_idx, part_mu) in attempt.partitions.iter().enumerate() {
                if remaining == 0 {
                    break;
                }
                let part = part_mu.lock();
                for (c_idx, chunk) in part.chunks.iter().enumerate() {
                    if remaining == 0 {
                        break;
                    }
                    if let ChunkLoc::HotWire(payload) = &chunk.loc {
                        remaining = remaining.saturating_sub(payload.len());
                        selected.push((Arc::clone(&attempt), p_idx, c_idx, payload.clone()));
                    }
                }
            }
        }
        if selected.is_empty() {
            return Ok(0);
        }
        let mut writer = spill
            .create_spill_file("exchange")
            .map_err(|e| DistributedError::from_io_value(&e))?;
        let mut written = 0u64;
        for (_, _, _, payload) in &selected {
            if cancelled.load(Ordering::Acquire) {
                return Err(DistributedError::cancelled(
                    "Shuffle hot eviction cancelled",
                ));
            }
            let bytes = writer
                .write_wire_chunk(payload)
                .map_err(|e| DistributedError::from_io_value(&e))?;
            written = written.saturating_add(bytes);
        }
        let reader: Arc<dyn SpillFileReader> = Arc::from(
            writer
                .finish()
                .map_err(|e| DistributedError::from_io_value(&e))?,
        );
        for (chunk_idx, (attempt, p_idx, c_idx, _)) in selected.into_iter().enumerate() {
            if attempt.cancelled.load(Ordering::Acquire) {
                continue;
            }
            let mut part = attempt.partitions[p_idx].lock();
            if let Some(chunk) = part.chunks.get_mut(c_idx)
                && matches!(chunk.loc, ChunkLoc::HotWire(_))
            {
                chunk.loc = ChunkLoc::Spilled {
                    reader: Arc::clone(&reader),
                    chunk_idx,
                };
            }
        }
        Ok(written)
    }

    fn get_attempt(
        &self,
        job_id: u64,
        attempt_id: u64,
    ) -> Result<Arc<AttemptPartitions>, DistributedError> {
        self.attempts
            .lock()
            .get(&(job_id, attempt_id))
            .cloned()
            .ok_or_else(|| {
                DistributedError::transport(format!(
                    "Shuffle partition attempt ({job_id}, {attempt_id}) is unavailable"
                ))
            })
    }

    fn is_attempt_dropped(&self, job_id: u64, attempt: &Arc<AttemptPartitions>) -> bool {
        self.attempts
            .lock()
            .get(&(job_id, attempt.attempt_id))
            .is_none_or(|cur| !Arc::ptr_eq(cur, attempt))
            || attempt.cancelled.load(Ordering::Acquire)
            || QueryDeadline::current().remaining_ms() == Some(0)
    }

    fn reserve_replay(
        &self,
        job_id: u64,
        attempt: &Arc<AttemptPartitions>,
        peak: usize,
    ) -> Result<ReplayLease, DistributedError> {
        let mut users = self.replays.users.lock();
        let mut memory = MemoryReservation::new(Some(self.pool.clone()), "ShufflePartitionReplay");
        loop {
            if self.is_attempt_dropped(job_id, attempt) {
                return Err(DistributedError::cancelled("Shuffle replay cancelled"));
            }
            match memory.try_grow(peak) {
                Ok(()) => {
                    *users += 1;
                    return Ok(ReplayLease {
                        memory,
                        waiters: Arc::clone(&self.replays),
                    });
                }
                Err(err) if *users == 0 && peak <= self.pool.limit_bytes() => {
                    let Some(arbiter) = self.job_arbiters.lock().get(&job_id).cloned() else {
                        return Err(DistributedError::from_exec_value(&err));
                    };
                    let check_cancelled = || {
                        if self.is_attempt_dropped(job_id, attempt) {
                            exn::bail!(ExecError::cancelled("Shuffle replay cancelled"));
                        }
                        Ok(())
                    };
                    let res = MutexGuard::unlocked(&mut users, || {
                        arbiter.retry(|| memory.try_grow(peak), check_cancelled)
                    });
                    res.map_err(|e| DistributedError::from_exec_value(&e))?;
                    if self.is_attempt_dropped(job_id, attempt) {
                        return Err(DistributedError::cancelled("Shuffle replay cancelled"));
                    }
                    *users += 1;
                    return Ok(ReplayLease {
                        memory,
                        waiters: Arc::clone(&self.replays),
                    });
                }
                Err(err) if *users == 0 || peak > self.pool.limit_bytes() => {
                    return Err(DistributedError::from_exec_value(&err));
                }
                Err(_) => {
                    self.replays
                        .changed
                        .wait_for(&mut users, Duration::from_millis(10));
                }
            }
        }
    }

    /// Selects chunks in `[req.byte_offset, req.end_offset)` up to `req.max_bytes`, waiting
    /// up to `wait_ms` when pipelined-over-pull has no readable bytes yet.
    fn select_chunks(
        &self,
        attempt: &Arc<AttemptPartitions>,
        req: FetchChunkRequest,
    ) -> Result<ChunkSelection, DistributedError> {
        let p_idx = usize::from(req.partition_id);
        if p_idx >= attempt.partitions.len() {
            return Err(DistributedError::data_corruption(format!(
                "Fetch partition {} out of range ({})",
                req.partition_id, attempt.num_partitions
            )));
        }
        if req.byte_offset > req.end_offset {
            return Err(DistributedError::data_corruption(
                "Fetch byte_offset exceeds end_offset",
            ));
        }
        if req.byte_offset == req.end_offset {
            return Ok((Vec::new(), req.byte_offset, FetchStatus::Eof));
        }

        let max_bytes = u64::from(req.max_bytes.max(1));
        let wait_cap_ms = u64::from(req.wait_ms).min(MAX_PIPELINED_WAIT_MS);
        let start_ns = (wait_cap_ms > 0).then(|| GlobalContext::current().monotonic_ns());
        let deadline_ns = start_ns.map(|s| s.saturating_add(wait_cap_ms.saturating_mul(1_000_000)));

        loop {
            attempt.check_open()?;
            {
                let part = attempt.partitions[p_idx].lock();
                // Find the first chunk with `chunk.byte_offset >= req.byte_offset`.
                let first_idx = part
                    .chunks
                    .partition_point(|c| c.byte_offset < req.byte_offset);
                let mut selected = Vec::new();
                let mut collected_bytes = 0u64;
                let mut next_offset = req.byte_offset;
                let mut idx = first_idx;
                let mut hit_unreadable = false;

                while idx < part.chunks.len() {
                    let chunk = &part.chunks[idx];
                    if chunk.byte_offset >= req.end_offset {
                        break;
                    }
                    let chunk_end = chunk.byte_offset.saturating_add(u64::from(chunk.byte_len));
                    if chunk_end > part.readable_bytes {
                        hit_unreadable = true;
                        break;
                    }
                    let sz = u64::from(chunk.byte_len);
                    if !selected.is_empty() && collected_bytes.saturating_add(sz) > max_bytes {
                        break;
                    }
                    selected.push((chunk.byte_offset, chunk.byte_len, chunk.loc.clone()));
                    collected_bytes = collected_bytes.saturating_add(sz);
                    next_offset = chunk_end;
                    idx += 1;
                }

                // Determine status cleanly while holding the partition snapshot.
                let slice_done = if idx < part.chunks.len() {
                    part.chunks[idx].byte_offset >= req.end_offset
                } else {
                    part.sealed || next_offset >= req.end_offset
                };

                if !selected.is_empty() {
                    let status = if slice_done {
                        FetchStatus::Eof
                    } else {
                        FetchStatus::MoreData
                    };
                    return Ok((selected, next_offset, status));
                }

                if part.sealed || (!hit_unreadable && slice_done) {
                    return Ok((Vec::new(), next_offset, FetchStatus::Eof));
                }
            }

            // Producer is still active and no readable chunk has arrived yet at `req.byte_offset`.
            let Some(end_ns) = deadline_ns else {
                return Ok((Vec::new(), req.byte_offset, FetchStatus::Pending));
            };
            let now_ns = GlobalContext::current().monotonic_ns();
            if now_ns >= end_ns {
                return Ok((Vec::new(), req.byte_offset, FetchStatus::Pending));
            }
            let remaining = Duration::from_nanos(end_ns - now_ns);
            let remaining = QueryDeadline::current().cap(remaining);
            if remaining.is_zero() {
                return Err(DistributedError::cancelled("Query deadline expired"));
            }
            let mut guard = attempt.wait_mu.lock();
            attempt.check_open()?;
            // Re-check sealed/readable state under wait_mu before sleeping to avoid lost wakeups.
            if attempt.sealed.load(Ordering::Acquire) {
                continue;
            }
            let has_readable = {
                let part = attempt.partitions[p_idx].lock();
                part.sealed || part.readable_bytes > req.byte_offset
            };
            if has_readable {
                continue;
            }
            attempt.ready_cv.wait_for(&mut guard, remaining);
        }
    }

    fn materialize_wire_chunks(
        &self,
        attempt: &Arc<AttemptPartitions>,
        selected: Vec<SelectedChunk>,
    ) -> Result<Vec<ChunkPayload>, DistributedError> {
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let mut results: Vec<Option<ChunkPayload>> = vec![None; selected.len()];
        // Group spilled chunks by underlying reader pointer to coalesce range reads in one call.
        let mut spilled_groups: Vec<SpilledReadGroup> = Vec::new();
        for (out_idx, (_, byte_len, loc)) in selected.into_iter().enumerate() {
            match loc {
                ChunkLoc::HotWire(payload) => {
                    results[out_idx] = Some(payload);
                }
                ChunkLoc::HotLocal {
                    batch,
                    wire_charge,
                    wire,
                    ..
                } => {
                    let payload = self.encode_local_cached(attempt, &batch, &wire_charge, &wire)?;
                    results[out_idx] = Some(payload);
                }
                ChunkLoc::Spilled { reader, chunk_idx } => {
                    if let Some((_, group)) = spilled_groups
                        .iter_mut()
                        .find(|(existing, _)| Arc::ptr_eq(existing, &reader))
                    {
                        group.push((out_idx, chunk_idx, byte_len as usize));
                    } else {
                        spilled_groups
                            .push((reader, vec![(out_idx, chunk_idx, byte_len as usize)]));
                    }
                }
                ChunkLoc::PendingSpill { .. } => {
                    return Err(DistributedError::internal(
                        "Attempted to materialize an unsealed spilled chunk",
                    ));
                }
            }
        }

        for (reader, group) in spilled_groups {
            let total_est: usize = group
                .iter()
                .map(|&(_, _, len)| len)
                .fold(0usize, usize::saturating_add);
            let mut lease = self.reserve_replay(attempt.job_id, attempt, total_est)?;
            let indices: Vec<usize> = group.iter().map(|&(_, chunk_idx, _)| chunk_idx).collect();
            let spans = reader
                .read_wire_chunks(&indices)
                .map_err(|e| DistributedError::from_io_value(&e))?;
            let mut cursor = 0usize;
            for span in spans {
                let actual = span.bytes.capacity();
                let mut span_res =
                    MemoryReservation::new(Some(self.pool.clone()), "ShufflePartitionReplaySpan");
                span_res
                    .take_charge(&mut lease.memory, actual)
                    .map_err(|e| DistributedError::from_exec_value(&e))?;
                let owned = Arc::new(OwnedSpan {
                    bytes: span.bytes,
                    _reservation: span_res,
                });
                for range in span.ranges {
                    let (out_idx, _, _) = group[cursor];
                    cursor += 1;
                    results[out_idx] = Some(ChunkPayload::from_owner(SpanSlice {
                        span: Arc::clone(&owned),
                        range,
                    }));
                }
            }
            if cursor != group.len() {
                return Err(DistributedError::data_corruption(format!(
                    "Coalesced spill read returned {cursor} chunks, expected {}",
                    group.len()
                )));
            }
        }

        Ok(results
            .into_iter()
            .map(|item| item.expect("every selected chunk materialized"))
            .collect())
    }

    fn encode_local_cached(
        &self,
        attempt: &Arc<AttemptPartitions>,
        batch: &RowVector,
        wire_charge: &Arc<Mutex<MemoryReservation>>,
        wire: &Arc<Mutex<Option<Arc<Vec<u8>>>>>,
    ) -> Result<ChunkPayload, DistributedError> {
        let mut cached = wire.lock();
        if let Some(existing) = cached.as_ref() {
            return Ok(ChunkPayload::from_owner(LazyWirePayload {
                bytes: Arc::clone(existing),
                _reservation: Arc::clone(wire_charge),
            }));
        }
        let mut encoder = RowVectorChunkEncoder::default();
        encoder
            .try_push(batch)
            .map_err(|e| DistributedError::from_vector_value(&e))?;
        let bytes = Arc::new(encoder.finish_maybe_compressed(false));
        let cap = bytes.capacity();
        if let Err(err) = wire_charge.lock().try_resize(cap) {
            if err.code == goose_ir::ErrorCode::MemoryLimitExceeded
                && let Some(arbiter) = self.job_arbiters.lock().get(&attempt.job_id).cloned()
            {
                let check_cancelled = || {
                    if self.is_attempt_dropped(attempt.job_id, attempt) {
                        exn::bail!(ExecError::cancelled("Shuffle encode cancelled"));
                    }
                    Ok(())
                };
                MutexGuard::unlocked(&mut cached, || {
                    arbiter.retry(|| wire_charge.lock().try_resize(cap), check_cancelled)
                })
                .map_err(|e| DistributedError::from_exec_value(&e))?;
                if let Some(existing) = cached.as_ref() {
                    return Ok(ChunkPayload::from_owner(LazyWirePayload {
                        bytes: Arc::clone(existing),
                        _reservation: Arc::clone(wire_charge),
                    }));
                }
            } else {
                return Err(DistributedError::from_exec_value(&err));
            }
        }
        *cached = Some(Arc::clone(&bytes));
        Ok(ChunkPayload::from_owner(LazyWirePayload {
            bytes,
            _reservation: Arc::clone(wire_charge),
        }))
    }

    /// Fetches framed wire chunks for remote TCP data-lane requests.
    pub fn fetch_chunks(
        &self,
        req: FetchChunkRequest,
    ) -> Result<FetchChunkResponse, DistributedError> {
        let attempt = self.get_attempt(req.job_id, req.attempt_id)?;
        let (selected, next_offset, status) = self.select_chunks(&attempt, req)?;
        let chunks = self.materialize_wire_chunks(&attempt, selected)?;
        Ok(FetchChunkResponse {
            chunks,
            next_offset,
            status,
        })
    }

    /// Fetches chunks for a same-worker consumer, bypassing wire encoding/decoding for
    /// in-memory local row batches while seamlessly reading hot wire and spilled chunks.
    pub fn fetch_local(
        &self,
        req: FetchChunkRequest,
    ) -> Result<LocalFetchResponse, DistributedError> {
        let attempt = self.get_attempt(req.job_id, req.attempt_id)?;
        let (selected, next_offset, status) = self.select_chunks(&attempt, req)?;
        if selected.is_empty() {
            return Ok(LocalFetchResponse {
                items: Vec::new(),
                next_offset,
                status,
            });
        }
        let mut out: Vec<Option<LocalFetchItem>> = vec![None; selected.len()];
        let mut need_wire = Vec::new();
        let mut wire_positions = Vec::new();
        for (idx, (off, len, loc)) in selected.into_iter().enumerate() {
            match loc {
                ChunkLoc::HotLocal { batch, .. } => {
                    out[idx] = Some(LocalFetchItem::Rows(batch));
                }
                other => {
                    wire_positions.push(idx);
                    need_wire.push((off, len, other));
                }
            }
        }
        if !need_wire.is_empty() {
            let wire_chunks = self.materialize_wire_chunks(&attempt, need_wire)?;
            for (pos, payload) in wire_positions.into_iter().zip(wire_chunks) {
                out[pos] = Some(LocalFetchItem::Wire(payload));
            }
        }
        Ok(LocalFetchResponse {
            items: out
                .into_iter()
                .map(|item| item.expect("every selected local item populated"))
                .collect(),
            next_offset,
            status,
        })
    }
}
