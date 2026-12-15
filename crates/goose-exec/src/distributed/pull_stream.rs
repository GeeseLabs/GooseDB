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

//! Consumer-side pull shuffle stream (`PullShuffleStream`) strictly bounded by
//! `max_inflight_fetch_bytes`.
//!
//! Replaces the push inbox + credit-grant state machine with demand-driven `FetchChunk` pulls:
//! - Same-worker slices bypass TCP and read directly from [`ShufflePartitionStore::fetch_local`]
//!   (zero-copy for [`LocalFetchItem::Rows`]).
//! - Remote slices are fetched via a pluggable [`ShuffleChunkFetcher`] (TCP `RpcLane::Data` in
//!   production, deterministic fault-injecting fetchers in tests).
//! - Unsealed producers (pipelined-over-pull) return [`FetchStatus::Pending`], causing
//!   [`PullShuffleStream::poll_batch`] to yield `Poll::Pending` cleanly without blocking or needing
//!   credit grants.
//! - Multi-slice remote streams optionally prefetch concurrently using a bounded worker session
//!   pool while keeping `buffered_wire_bytes + inflight_fetch_bytes <= max_inflight_fetch_bytes`.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::decode_row_vector_chunk;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::partition_store::DEFAULT_FETCH_BATCH_BYTES;
use super::partition_store::FetchChunkRequest;
use super::partition_store::FetchChunkResponse;
use super::partition_store::FetchStatus;
use super::partition_store::LocalFetchItem;
use super::partition_store::PartitionByteSlice;
use super::partition_store::ShufflePartitionStore;
use super::protocol::ChunkPayload;
use super::stage_sessions::StageSessions;
use crate::engine::ExchangeBatchStream;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

/// Minimum in-flight fetch budget so every pull stream can make forward progress.
pub const MIN_INFLIGHT_FETCH_BYTES: usize = 64 * 1024;

/// Default maximum in-flight fetch budget on well-provisioned workers.
pub const DEFAULT_MAX_INFLIGHT_FETCH_BYTES: usize = 32 * 1024 * 1024;

/// Remote chunk fetch backend for [`PullShuffleStream`].
pub trait ShuffleChunkFetcher: Send + Sync {
    /// Fetches framed wire chunks from producer `addr` according to `req`.
    fn fetch_remote(
        &self,
        addr: &str,
        req: FetchChunkRequest,
    ) -> exn::Result<FetchChunkResponse, ExecError>;
}

/// Configuration knobs for [`PullShuffleStream`].
#[derive(Debug, Clone, Copy)]
pub struct PullShuffleConfig {
    /// Strict ceiling on buffered unread wire bytes plus in-flight fetch budgets.
    pub max_inflight_fetch_bytes: usize,
    /// Maximum encoded chunk bytes requested per `FetchChunk` RPC.
    pub max_batch_fetch_bytes: u32,
    /// Number of background prefetch workers (`0` for synchronous on-demand pulls).
    pub prefetch_workers: usize,
    /// Wait hint (ms) passed to producers when pulling from unsealed (pipelined) partitions.
    pub pipelined_wait_ms: u32,
    /// When `true`, slices are drained strictly in input order (e.g. `OrderedProducer`).
    pub preserve_order: bool,
}

impl PullShuffleConfig {
    /// Derives a safe pull configuration scaled to `pool`.
    pub fn for_pool(pool: &MemoryPool, prefetch_workers: usize, preserve_order: bool) -> Self {
        let limit = pool.limit_bytes();
        let max_inflight = if limit == usize::MAX {
            DEFAULT_MAX_INFLIGHT_FETCH_BYTES
        } else {
            (limit / 8).clamp(MIN_INFLIGHT_FETCH_BYTES, DEFAULT_MAX_INFLIGHT_FETCH_BYTES)
        };
        let batch = (DEFAULT_FETCH_BATCH_BYTES as usize)
            .min(max_inflight)
            .max(MIN_INFLIGHT_FETCH_BYTES);
        let effective_prefetch = if preserve_order || max_inflight < 2 * 1024 * 1024 {
            0
        } else {
            prefetch_workers.min(4)
        };
        Self {
            max_inflight_fetch_bytes: max_inflight,
            max_batch_fetch_bytes: u32::try_from(batch).unwrap_or(DEFAULT_FETCH_BATCH_BYTES),
            prefetch_workers: effective_prefetch,
            pipelined_wait_ms: 0,
            preserve_order,
        }
    }
}

/// Snapshot of runtime pull-shuffle counters for diagnostics and testing.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PullShuffleStats {
    pub remote_fetches: u64,
    pub local_fetches: u64,
    pub wire_bytes_fetched: u64,
    pub local_zero_copy_batches: u64,
    pub pending_polls: u64,
    pub peak_inflight_bytes: usize,
}

#[derive(Default)]
struct PullCounters {
    remote_fetches: AtomicU64,
    local_fetches: AtomicU64,
    wire_bytes_fetched: AtomicU64,
    local_zero_copy_batches: AtomicU64,
    pending_polls: AtomicU64,
    peak_inflight_bytes: AtomicUsize,
}

impl PullCounters {
    fn observe_inflight(&self, bytes: usize) {
        self.peak_inflight_bytes.fetch_max(bytes, Ordering::Relaxed);
    }

    fn snapshot(&self) -> PullShuffleStats {
        PullShuffleStats {
            remote_fetches: self.remote_fetches.load(Ordering::Relaxed),
            local_fetches: self.local_fetches.load(Ordering::Relaxed),
            wire_bytes_fetched: self.wire_bytes_fetched.load(Ordering::Relaxed),
            local_zero_copy_batches: self.local_zero_copy_batches.load(Ordering::Relaxed),
            pending_polls: self.pending_polls.load(Ordering::Relaxed),
            peak_inflight_bytes: self.peak_inflight_bytes.load(Ordering::Relaxed),
        }
    }
}

struct ActiveSlice {
    slice: PartitionByteSlice,
    cursor: u64,
}

enum ReadyItem {
    LocalRows(RowVector),
    WireChunk {
        payload: ChunkPayload,
        charge_bytes: usize,
        _reservation: MemoryReservation,
    },
}

struct StreamState {
    slices: VecDeque<ActiveSlice>,
    ready_items: VecDeque<ReadyItem>,
    ready_batches: VecDeque<RowVector>,
    buffered_wire_bytes: usize,
    inflight_fetch_bytes: usize,
    inflight_requests: usize,
    fatal_error: Option<ExecError>,
}

impl StreamState {
    fn total_outstanding_bytes(&self) -> usize {
        self.buffered_wire_bytes
            .saturating_add(self.inflight_fetch_bytes)
    }

    fn is_drained(&self) -> bool {
        self.slices.is_empty()
            && self.inflight_requests == 0
            && self.ready_items.is_empty()
            && self.ready_batches.is_empty()
    }
}

struct PullInner {
    job_id: u64,
    config: PullShuffleConfig,
    pool: Arc<MemoryPool>,
    fetcher: Arc<dyn ShuffleChunkFetcher>,
    local: Option<(String, Arc<ShufflePartitionStore>)>,
    cancelled: Arc<AtomicBool>,
    stopped: AtomicBool,
    counters: PullCounters,
    state: Mutex<StreamState>,
    cv: Condvar,
}

impl PullInner {
    fn check_cancelled(&self) -> exn::Result<(), ExecError> {
        if self.cancelled.load(Ordering::Acquire) || self.stopped.load(Ordering::Acquire) {
            exn::bail!(ExecError::cancelled("Pull shuffle stream cancelled"));
        }
        if QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(ExecError::cancelled("Query deadline expired"));
        }
        Ok(())
    }

    fn is_local_addr(&self, addr: &str) -> Option<&Arc<ShufflePartitionStore>> {
        self.local
            .as_ref()
            .and_then(|(local_addr, store)| (local_addr == addr).then_some(store))
    }

    fn make_request(&self, active: &ActiveSlice, budget_bytes: u32) -> FetchChunkRequest {
        FetchChunkRequest {
            job_id: self.job_id,
            exchange_id: active.slice.exchange_id,
            attempt_id: active.slice.attempt_id,
            partition_id: active.slice.partition_id,
            byte_offset: active.cursor,
            end_offset: active.slice.end_offset,
            max_bytes: budget_bytes.max(1),
            wait_ms: self.config.pipelined_wait_ms,
        }
    }

    /// Computes how many bytes can be granted to a new fetch request under
    /// `max_inflight_fetch_bytes`. Returns `None` when the budget is currently full.
    fn next_fetch_budget(&self, st: &StreamState) -> Option<u32> {
        let used = st.total_outstanding_bytes();
        let cap = self.config.max_inflight_fetch_bytes.max(1);
        if used >= cap {
            // Always permit one fetch when nothing is buffered or in flight so oversized
            // chunks cannot starve progress.
            if st.ready_items.is_empty() && st.ready_batches.is_empty() && st.inflight_requests == 0
            {
                return Some(self.config.max_batch_fetch_bytes.max(1));
            }
            return None;
        }
        let avail = (cap - used).min(self.config.max_batch_fetch_bytes as usize);
        Some(u32::try_from(avail.max(1)).unwrap_or(u32::MAX))
    }

    fn record_wire_chunks(
        &self,
        st: &mut StreamState,
        chunks: Vec<ChunkPayload>,
    ) -> exn::Result<(), ExecError> {
        for payload in chunks {
            let len = payload.len();
            let mut res = MemoryReservation::new(Some(self.pool.clone()), "PullShuffleWireChunk");
            // On tight pools, still charge strictly so query memory bounds are enforced.
            res.try_grow(len)?;
            st.buffered_wire_bytes = st.buffered_wire_bytes.saturating_add(len);
            self.counters
                .wire_bytes_fetched
                .fetch_add(len as u64, Ordering::Relaxed);
            st.ready_items.push_back(ReadyItem::WireChunk {
                payload,
                charge_bytes: len,
                _reservation: res,
            });
        }
        self.counters.observe_inflight(st.total_outstanding_bytes());
        Ok(())
    }

    /// Executes one synchronous fetch for `active`, updating `state` on completion.
    /// Returns `true` if the producer reported `FetchStatus::Pending`.
    fn execute_fetch(
        &self,
        mut active: ActiveSlice,
        budget_bytes: u32,
        reserved_inflight: usize,
    ) -> exn::Result<bool, ExecError> {
        let req = self.make_request(&active, budget_bytes);
        let outcome = if let Some(store) = self.is_local_addr(&active.slice.producer_addr) {
            self.counters.local_fetches.fetch_add(1, Ordering::Relaxed);
            store
                .fetch_local(req)
                .map(FetchOutcome::Local)
                .map_err(|e| exn::Exn::new(ExecError::from(e)))
        } else {
            self.counters.remote_fetches.fetch_add(1, Ordering::Relaxed);
            self.fetcher
                .fetch_remote(&active.slice.producer_addr, req)
                .map(FetchOutcome::Remote)
        };

        let mut st = self.state.lock();
        st.inflight_fetch_bytes = st.inflight_fetch_bytes.saturating_sub(reserved_inflight);
        st.inflight_requests = st.inflight_requests.saturating_sub(1);

        match outcome {
            Ok(FetchOutcome::Remote(resp)) => {
                let is_pending = resp.status == FetchStatus::Pending;
                if is_pending {
                    self.counters.pending_polls.fetch_add(1, Ordering::Relaxed);
                }
                active.cursor = resp.next_offset;
                if let Err(err) = self.record_wire_chunks(&mut st, resp.chunks) {
                    st.fatal_error.get_or_insert_with(|| (*err).clone());
                    self.cv.notify_all();
                    return Err(err);
                }
                match resp.status {
                    FetchStatus::Eof => {}
                    FetchStatus::MoreData => {
                        if self.config.preserve_order {
                            st.slices.push_front(active);
                        } else {
                            st.slices.push_back(active);
                        }
                    }
                    FetchStatus::Pending => {
                        st.slices.push_back(active);
                    }
                }
                self.cv.notify_all();
                Ok(is_pending)
            }
            Ok(FetchOutcome::Local(resp)) => {
                let is_pending = resp.status == FetchStatus::Pending;
                if is_pending {
                    self.counters.pending_polls.fetch_add(1, Ordering::Relaxed);
                }
                active.cursor = resp.next_offset;
                let mut wire_chunks = Vec::new();
                for item in resp.items {
                    match item {
                        LocalFetchItem::Rows(batch) => {
                            self.counters
                                .local_zero_copy_batches
                                .fetch_add(1, Ordering::Relaxed);
                            st.ready_items.push_back(ReadyItem::LocalRows(batch));
                        }
                        LocalFetchItem::Wire(payload) => wire_chunks.push(payload),
                    }
                }
                if !wire_chunks.is_empty()
                    && let Err(err) = self.record_wire_chunks(&mut st, wire_chunks)
                {
                    st.fatal_error.get_or_insert_with(|| (*err).clone());
                    self.cv.notify_all();
                    return Err(err);
                }
                match resp.status {
                    FetchStatus::Eof => {}
                    FetchStatus::MoreData => {
                        if self.config.preserve_order {
                            st.slices.push_front(active);
                        } else {
                            st.slices.push_back(active);
                        }
                    }
                    FetchStatus::Pending => {
                        st.slices.push_back(active);
                    }
                }
                self.cv.notify_all();
                Ok(is_pending)
            }
            Err(err) => {
                st.fatal_error.get_or_insert_with(|| (*err).clone());
                self.cv.notify_all();
                Err(err)
            }
        }
    }

    fn try_pop_decoded(&self) -> exn::Result<Option<RowVector>, ExecError> {
        loop {
            let item = {
                let mut st = self.state.lock();
                if let Some(batch) = st.ready_batches.pop_front() {
                    return Ok(Some(batch));
                }
                if let Some(err) = st.fatal_error.clone() {
                    return Err(exn::Exn::new(err));
                }
                let Some(next) = st.ready_items.pop_front() else {
                    return Ok(None);
                };
                if let ReadyItem::WireChunk { charge_bytes, .. } = &next {
                    st.buffered_wire_bytes = st.buffered_wire_bytes.saturating_sub(*charge_bytes);
                }
                next
            };
            match item {
                ReadyItem::LocalRows(batch) => return Ok(Some(batch)),
                ReadyItem::WireChunk {
                    payload,
                    _reservation,
                    ..
                } => {
                    let batches =
                        decode_row_vector_chunk(&payload).map_err(ExecError::from_vector)?;
                    drop(_reservation);
                    let mut iter = batches.into_iter();
                    let Some(first) = iter.next() else {
                        continue;
                    };
                    let mut st = self.state.lock();
                    st.ready_batches.extend(iter);
                    return Ok(Some(first));
                }
            }
        }
    }
}

enum FetchOutcome {
    Remote(FetchChunkResponse),
    Local(super::partition_store::LocalFetchResponse),
}

/// Demand-driven pull shuffle consumer implementing [`ExchangeBatchStream`].
pub struct PullShuffleStream {
    inner: Arc<PullInner>,
    prefetch: Option<Arc<StageSessions<(ActiveSlice, u32, usize)>>>,
}

impl PullShuffleStream {
    /// Creates a new pull stream over `slices` using `fetcher` and an optional same-worker
    /// `local` `(worker_addr, ShufflePartitionStore)` zero-copy bypass.
    pub fn new(
        job_id: u64,
        slices: Vec<PartitionByteSlice>,
        pool: Arc<MemoryPool>,
        fetcher: Arc<dyn ShuffleChunkFetcher>,
        local: Option<(String, Arc<ShufflePartitionStore>)>,
        cancelled: Arc<AtomicBool>,
        config: PullShuffleConfig,
    ) -> Self {
        let active_slices: VecDeque<ActiveSlice> = slices
            .into_iter()
            .filter(|s| s.start_offset < s.end_offset)
            .map(|slice| {
                let cursor = slice.start_offset;
                ActiveSlice { slice, cursor }
            })
            .collect();
        let inner = Arc::new(PullInner {
            job_id,
            config,
            pool,
            fetcher,
            local,
            cancelled,
            stopped: AtomicBool::new(false),
            counters: PullCounters::default(),
            state: Mutex::new(StreamState {
                slices: active_slices,
                ready_items: VecDeque::new(),
                ready_batches: VecDeque::new(),
                buffered_wire_bytes: 0,
                inflight_fetch_bytes: 0,
                inflight_requests: 0,
                fatal_error: None,
            }),
            cv: Condvar::new(),
        });

        let prefetch = (config.prefetch_workers > 0 && !config.preserve_order).then(|| {
            let workers = config.prefetch_workers.clamp(1, 4);
            let inner_ref = Arc::clone(&inner);
            StageSessions::new(workers * 4, workers, move |(active, budget, reserved)| {
                if inner_ref.stopped.load(Ordering::Acquire)
                    || inner_ref.cancelled.load(Ordering::Acquire)
                {
                    let mut st = inner_ref.state.lock();
                    st.inflight_fetch_bytes = st.inflight_fetch_bytes.saturating_sub(reserved);
                    st.inflight_requests = st.inflight_requests.saturating_sub(1);
                    inner_ref.cv.notify_all();
                    return;
                }
                let _ = inner_ref.execute_fetch(active, budget, reserved);
            })
        });

        let stream = Self { inner, prefetch };
        stream.schedule_prefetch();
        stream
    }

    /// Returns a snapshot of fetch/zero-copy/peak-inflight counters.
    pub fn stats(&self) -> PullShuffleStats {
        self.inner.counters.snapshot()
    }

    fn schedule_prefetch(&self) {
        let Some(pool) = &self.prefetch else {
            return;
        };
        if self.inner.stopped.load(Ordering::Acquire)
            || self.inner.cancelled.load(Ordering::Acquire)
        {
            return;
        }
        let max_concurrent = self.inner.config.prefetch_workers.clamp(1, 4);
        loop {
            let work = {
                let mut st = self.inner.state.lock();
                if st.fatal_error.is_some()
                    || st.inflight_requests >= max_concurrent
                    || st.slices.is_empty()
                {
                    None
                } else if let Some(budget) = self.inner.next_fetch_budget(&st) {
                    let active = st.slices.pop_front().expect("checked non-empty");
                    let reserve = budget as usize;
                    st.inflight_fetch_bytes = st.inflight_fetch_bytes.saturating_add(reserve);
                    st.inflight_requests += 1;
                    self.inner
                        .counters
                        .observe_inflight(st.total_outstanding_bytes());
                    Some((active, budget, reserve))
                } else {
                    None
                }
            };
            let Some((active, budget, reserve)) = work else {
                break;
            };
            if let Err((active, _, reserve)) = pool.push((active, budget, reserve)) {
                let mut st = self.inner.state.lock();
                st.inflight_fetch_bytes = st.inflight_fetch_bytes.saturating_sub(reserve);
                st.inflight_requests = st.inflight_requests.saturating_sub(1);
                st.slices.push_front(active);
                break;
            }
        }
    }
}

impl Drop for PullShuffleStream {
    fn drop(&mut self) {
        self.inner.stopped.store(true, Ordering::Release);
        self.inner.cv.notify_all();
        if let Some(pool) = &self.prefetch {
            pool.close();
        }
    }
}

impl ExchangeBatchStream for PullShuffleStream {
    fn poll_batch(&self) -> exn::Result<Poll<Option<RowVector>>, ExecError> {
        self.inner.check_cancelled()?;
        if let Some(batch) = self.inner.try_pop_decoded()? {
            self.schedule_prefetch();
            return Ok(Poll::Ready(Some(batch)));
        }

        if self.prefetch.is_some() {
            self.schedule_prefetch();
            if let Some(batch) = self.inner.try_pop_decoded()? {
                self.schedule_prefetch();
                return Ok(Poll::Ready(Some(batch)));
            }
            let st = self.inner.state.lock();
            if let Some(err) = st.fatal_error.clone() {
                return Err(exn::Exn::new(err));
            }
            if st.is_drained() {
                return Ok(Poll::Ready(None));
            }
            return Ok(Poll::Pending);
        }

        // Synchronous demand-driven fetch pass: keep advancing ready slices until we emit a
        // batch, drain to EOF, or observe every active slice report `Pending`.
        let mut pending_probes = 0usize;
        loop {
            self.inner.check_cancelled()?;
            let next_work = {
                let mut st = self.inner.state.lock();
                if let Some(err) = st.fatal_error.clone() {
                    return Err(exn::Exn::new(err));
                }
                if st.is_drained() {
                    return Ok(Poll::Ready(None));
                }
                if pending_probes >= st.slices.len() && st.inflight_requests == 0 {
                    return Ok(Poll::Pending);
                }
                let Some(budget) = self.inner.next_fetch_budget(&st) else {
                    break;
                };
                let Some(active) = st.slices.pop_front() else {
                    break;
                };
                let reserve = budget as usize;
                st.inflight_fetch_bytes = st.inflight_fetch_bytes.saturating_add(reserve);
                st.inflight_requests += 1;
                self.inner
                    .counters
                    .observe_inflight(st.total_outstanding_bytes());
                (active, budget, reserve)
            };
            let is_pending = self
                .inner
                .execute_fetch(next_work.0, next_work.1, next_work.2)?;
            if is_pending {
                pending_probes += 1;
            } else {
                pending_probes = 0;
            }
            if let Some(batch) = self.inner.try_pop_decoded()? {
                return Ok(Poll::Ready(Some(batch)));
            }
        }
        let st = self.inner.state.lock();
        if let Some(err) = st.fatal_error.clone() {
            return Err(exn::Exn::new(err));
        }
        if st.is_drained() {
            Ok(Poll::Ready(None))
        } else {
            Ok(Poll::Pending)
        }
    }

    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        let mut backoff_ms = 1u64;
        loop {
            match self.poll_batch()? {
                Poll::Ready(batch) => return Ok(batch),
                Poll::Pending => {
                    self.inner.check_cancelled()?;
                    let wait = QueryDeadline::current().cap(Duration::from_millis(backoff_ms));
                    if wait.is_zero() {
                        exn::bail!(ExecError::cancelled("Query deadline expired"));
                    }
                    let mut st = self.inner.state.lock();
                    if st.ready_items.is_empty()
                        && st.ready_batches.is_empty()
                        && st.fatal_error.is_none()
                        && !st.is_drained()
                    {
                        self.inner.cv.wait_for(&mut st, wait);
                    }
                    backoff_ms = (backoff_ms * 2).min(10);
                }
            }
        }
    }
}
