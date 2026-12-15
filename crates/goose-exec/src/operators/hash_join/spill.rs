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

//! 16-way radix-partitioned Grace Hash Join spill (`Inner`, `Left`, `Right`, `Full`,
//! `LeftSemi`, `LeftAnti`, `RightSemi`) with recursive re-partitioning on skew up to
//! `MAX_SPILL_DEPTH`.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use parking_lot::Mutex;
use parking_lot::RwLock;

use super::HashJoinTable;
use super::JoinKeys;
use super::JoinProbeScratch;
use super::ProbeSpec;
use super::assemble::projected_batch;
use super::hash_u64;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::spill_partitions;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::KeyPrograms;
use crate::spill_arbiter::CheckCancelled;
use crate::spill_arbiter::SpillWork;
use crate::spill_buffer::spill_decode_scratch;
use crate::spill_buffer::spill_working_bytes;
const MAX_SPILL_DEPTH: u8 = 6;
/// Fallback input bytes packed into one chunked-join table when neither a memory pool nor host
/// memory capacity is available.
const UNPOOLED_CHUNK_BYTES: usize = 64 << 20;

fn unpooled_chunk_bytes() -> usize {
    match goose_ir::GlobalContext::current().memory_capacity_bytes() {
        Some(capacity) => (capacity / 64)
            .clamp(8 << 20, 128 << 20)
            .min((capacity / 4).max(1)),
        None => UNPOOLED_CHUNK_BYTES,
    }
}

#[inline]
fn check_cancelled(
    cancelled: Option<&AtomicBool>,
    parent_cancelled: Option<&AtomicBool>,
) -> exn::Result<(), ExecError> {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        || cancelled.is_some_and(|c| c.load(Ordering::Relaxed))
        || parent_cancelled.is_some_and(|c| c.load(Ordering::Relaxed))
    {
        return Err(exn::Exn::new(ExecError::cancelled("Query cancelled")));
    }
    Ok(())
}

/// Returns whether a hash join supports Grace hash spill.
///
/// Requires non-empty equijoin keys, a standard hash join type (excluding `Cross`, `Single`,
/// and `LeftMark*`), and hash-compatible coerced key types on every join pair so build and
/// probe rows with equal keys always map to the same radix partition.
pub(crate) fn can_grace_spill(
    join_type: JoinType,
    on: &[(Expr, Expr)],
    left_schema: &Schema,
    right_schema: &Schema,
    probe_keys: &[Expr],
    build_keys: &[Expr],
) -> bool {
    if on.is_empty()
        || !matches!(
            join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::Right
                | JoinType::Full
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::RightSemi
        )
    {
        return false;
    }
    probe_keys.iter().zip(build_keys).all(|(pk, bk)| {
        match (pk.data_type(left_schema), bk.data_type(right_schema)) {
            (Ok(lt), Ok(rt)) => {
                lt == rt || matches!((lt, rt), (DataType::Decimal(..), DataType::Decimal(..)))
            }
            _ => false,
        }
    })
}

/// Observed only while partitioning a spilled build. The range becomes usable
/// once every writer has finished, including batches retained before the spill.
pub(crate) struct SpillKeyRange {
    key: usize,
    target: Field,
    low: AtomicI64,
    high: AtomicI64,
}

impl SpillKeyRange {
    pub(crate) fn new(key: usize, target: &Field, build_type: &DataType) -> Option<Arc<Self>> {
        if target.data_type != *build_type
            || !matches!(
                build_type,
                DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::TimestampMicros
            )
        {
            return None;
        }
        Some(Arc::new(Self {
            key,
            target: target.clone(),
            low: AtomicI64::new(i64::MAX),
            high: AtomicI64::new(i64::MIN),
        }))
    }

    fn observe(&self, vector: &Vector) {
        fn bounds<T: Copy + Into<i64>>(values: &[T]) -> Option<(i64, i64)> {
            let (first, rest) = values.split_first()?;
            Some(
                rest.iter()
                    .fold(((*first).into(), (*first).into()), |(lo, hi), &v| {
                        (lo.min(v.into()), hi.max(v.into()))
                    }),
            )
        }
        // Including physical values under nulls or unreferenced dictionary
        // entries can widen an advisory range, and can never exclude a match.
        let limits = match vector {
            Vector::Dictionary(d) => return self.observe(&d.values),
            Vector::Flat(FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. }) => {
                bounds(values)
            }
            Vector::Flat(
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. },
            ) => bounds(values),
            Vector::Constant(c) => match &c.value {
                goose_ir::ScalarValue::Int32(v) | goose_ir::ScalarValue::Date32(v) => {
                    Some((i64::from(*v), i64::from(*v)))
                }
                goose_ir::ScalarValue::Int64(v) | goose_ir::ScalarValue::TimestampMicros(v) => {
                    Some((*v, *v))
                }
                _ => None,
            },
            _ => unreachable!("key type checked when building the filter"),
        };
        if let Some((lo, hi)) = limits {
            self.low.fetch_min(lo, Ordering::Relaxed);
            self.high.fetch_max(hi, Ordering::Relaxed);
        }
    }

    /// Re-read a single projected integer key from sealed, rewindable partitions.
    /// On a duplicate or a memory miss the caller can still use those same partitions.
    pub(crate) fn exact_spilled_membership(
        &self,
        readers: &[Option<Box<dyn SpillFileReader>>],
        unique: bool,
        charge: &mut MemoryReservation,
        check: impl Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Option<(RuntimeFilter, usize)>, ExecError> {
        let is_i32 = matches!(self.target.data_type, DataType::Int32 | DataType::Date32);
        if !is_i32 && self.target.data_type != DataType::Int64 {
            return Ok(None);
        }
        let lo = self.low.load(Ordering::Relaxed);
        let hi = self.high.load(Ordering::Relaxed);
        let span = i128::from(hi) - i128::from(lo);
        let mut rows = 0usize;
        let mut decoder = 0usize;
        for reader in readers.iter().flatten() {
            for index in 0..reader.num_batches() {
                let (Some(n), Some(bytes)) =
                    (reader.batch_rows(index), reader.read_working_bytes(index))
                else {
                    return Ok(None);
                };
                rows = rows.saturating_add(n);
                decoder = decoder.max(bytes);
            }
        }
        // This bitmap replaces both the hash table and the probe-side spill.
        // Bound it by the headroom for a direct-address lookup and by its density.
        let budget = super::direct_memory_budget_from_pool(charge.pool())
            .min(super::rf_memory_budget_from_pool(charge.pool()).saturating_mul(4));
        if !goose_vector::exact_bitset_allowed_with_budget(span, rows, budget) {
            return Ok(None);
        }
        let words = (span as usize + 1).div_ceil(64);
        let bytes = words * size_of::<u64>();
        if charge.try_resize(bytes.saturating_add(decoder)).is_err() {
            return Ok(None);
        }
        let mut bits = vec![0u64; words];
        for reader in readers.iter().flatten() {
            for index in 0..reader.num_batches() {
                check()?;
                let batch = reader.read_batch(index).map_err(ExecError::from_io)?;
                let chunk = super::filter::IntKeyChunk::new(
                    super::filter::IntKeySource::Vector(batch.column(0).as_ref()),
                    batch.selection.as_ref(),
                    0..batch.num_rows,
                );
                if !super::filter::fill_exact_bitset_chunk(
                    &mut bits,
                    &chunk,
                    (lo, hi),
                    is_i32,
                    unique,
                ) {
                    return Ok(None);
                }
            }
        }
        charge.shrink(decoder);
        let Some(filter) = RuntimeFilter::from_int_domain(
            &self.target.name,
            &self.target.data_type,
            lo,
            hi,
            Some(bits.into()),
            1.,
        ) else {
            return Ok(None);
        };
        Ok(Some((filter, rows)))
    }

    pub(crate) fn finish(&self, join_id: u64) -> RuntimeFilter {
        let (lo, hi) = (
            self.low.load(Ordering::Relaxed),
            self.high.load(Ordering::Relaxed),
        );
        let rf = if lo > hi {
            RuntimeFilter::empty_for_type(self.target.name.as_str(), &self.target.data_type)
        } else {
            RuntimeFilter::from_int_domain(
                self.target.name.as_str(),
                &self.target.data_type,
                lo,
                hi,
                None,
                1.,
            )
            .expect("SpillKeyRange only tracks integer-domain join keys")
        };
        rf.with_producer_join_id(join_id).advisory()
    }
}

fn partition_scratch(rows: usize, parts: usize) -> usize {
    rows.saturating_mul(size_of::<u64>() + size_of::<u32>())
        .saturating_add(parts.saturating_mul(size_of::<usize>() + size_of::<Vec<u32>>()))
}

fn partition_batch_by_exprs(
    batch: &RowVector,
    keys: (&KeyPrograms, &[Expr]),
    seed: u64,
    filter: Option<&SpillKeyRange>,
    parts: usize,
) -> exn::Result<Vec<Vec<u32>>, ExecError> {
    let n = batch.num_rows;
    let key_vecs = keys.0.eval(keys.1, batch)?;
    if let Some(filter) = filter {
        filter.observe(&key_vecs[filter.key]);
    }
    let mut hash_buf = vec![0; n];
    for (ki, kv) in key_vecs.iter().enumerate() {
        goose_vector::hash_key_column(kv, &mut hash_buf, ki, key_vecs.len());
    }
    let seed_mix = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    // Count first so bucket capacities sum to exactly n even under skew.
    let mut counts = vec![0usize; parts];
    for h in &mut hash_buf {
        *h = hash_u64(*h ^ seed_mix) & (parts - 1) as u64;
        counts[*h as usize] += 1;
    }
    let mut buckets: Vec<Vec<u32>> = counts.into_iter().map(Vec::with_capacity).collect();
    for (row, part) in hash_buf.into_iter().enumerate() {
        buckets[part as usize].push(row as u32);
    }
    Ok(buckets)
}

/// Coalesce the radix slices of one partition into frames of about this many rows.
const STAGE_ROWS: usize = 2048;
/// Upper bound on the rows staged for one partition, in bytes.
const STAGE_BYTES: usize = 512 << 10;

/// One radix partition's spill file and the slices not yet written to it.
///
/// A 64-way split leaves about 64 rows of a 4,096-row batch in each partition,
/// and a recursive split leaves about one. Writing each slice as its own frame
/// multiplies frame headers and index entries, so slices accumulate until they
/// fill a frame. A pool charges the staged rows, and the partitions of one writer
/// set stage at most an eighth of its limit. A refused charge writes at once.
pub(crate) struct StagedSpillPartition {
    pub(crate) writer: Option<Box<dyn SpillFileWriter>>,
    staged: Vec<RowVector>,
    staged_rows: usize,
    staged_bytes: usize,
    byte_target: usize,
    rows: usize,
    reservation: MemoryReservation,
}

/// Writes one coalesced frame, opening the partition's file on first use.
pub(crate) type WriteFrame<'a> =
    dyn FnMut(&mut Option<Box<dyn SpillFileWriter>>, &RowVector) -> exn::Result<(), ExecError> + 'a;

impl StagedSpillPartition {
    pub(crate) fn new(pool: Option<Arc<MemoryPool>>, parts: usize, label: &'static str) -> Self {
        let byte_target = pool.as_deref().map_or(STAGE_BYTES, |pool| {
            (pool.limit_bytes() / parts.max(1) / 8).min(STAGE_BYTES)
        });
        Self {
            writer: None,
            staged: Vec::new(),
            staged_rows: 0,
            staged_bytes: 0,
            byte_target,
            rows: 0,
            reservation: MemoryReservation::new(pool, label),
        }
    }

    /// Rows routed to this partition, staged or written.
    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// Stages `rows`. A full frame, a refused charge or `direct` writes them
    /// together with the rows staged before them, preserving their order.
    pub(crate) fn push(
        &mut self,
        rows: RowVector,
        direct: bool,
        write: &mut WriteFrame<'_>,
    ) -> exn::Result<(), ExecError> {
        let bytes = rows.approx_memory_bytes();
        let charged = !direct
            && self.has_staging_headroom(bytes)
            && match self.reservation.try_grow(bytes) {
                Ok(()) => true,
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded => false,
                Err(err) => return Err(err),
            };
        self.rows += rows.num_rows;
        self.staged_rows += rows.num_rows;
        self.staged.push(rows);
        if charged {
            self.staged_bytes += bytes;
            if self.staged_rows < STAGE_ROWS && self.staged_bytes < self.byte_target {
                return Ok(());
            }
        }
        self.flush(write)
    }

    /// Staging is opportunistic: it only borrows memory while the query pool
    /// stays at most a quarter full, so coalescing never crowds out the operators'
    /// own state or the pipeline's output batches.
    fn has_staging_headroom(&self, bytes: usize) -> bool {
        self.reservation.pool().is_none_or(|pool| {
            !pool.is_bounded()
                || pool.available_bytes().saturating_sub(bytes)
                    >= pool.limit_bytes() - pool.limit_bytes() / 4
        })
    }

    /// Writes the staged rows as one frame and releases their charge.
    pub(crate) fn flush(&mut self, write: &mut WriteFrame<'_>) -> exn::Result<(), ExecError> {
        let mut staged = std::mem::take(&mut self.staged);
        self.staged_rows = 0;
        self.staged_bytes = 0;
        let frame = match staged.len() {
            0 => Ok(None),
            1 => Ok(staged.pop()),
            _ => RowVector::concat(Arc::clone(&staged[0].schema), &staged)
                .map(Some)
                .map_err(ExecError::from_vector),
        };
        drop(staged);
        let result = frame.and_then(|frame| match frame {
            Some(frame) => write(&mut self.writer, &frame),
            None => Ok(()),
        });
        self.reservation.clear();
        result
    }
}

/// A sealed partition and the number of rows written to it.
type CountedPartition = (Option<Box<dyn SpillFileReader>>, usize);

/// Thread-safe radix spill writer set for one side (build or probe) of a Grace join.
pub(crate) struct GracePartitionWriters {
    tag_prefix: &'static str,
    key_exprs: JoinKeys,
    compiled: std::sync::OnceLock<KeyPrograms>,
    pool: Option<Arc<MemoryPool>>,
    spill_runtime: Arc<dyn SpillRuntime>,
    metrics: Arc<OperatorMetrics>,
    writers: Vec<Mutex<StagedSpillPartition>>,
    seed: u64,
    computed_retry_gate: RwLock<()>,
    publishing_scratch: RwLock<()>,
    first_partition: AtomicUsize,
    drivers: usize,
    filter: Option<Arc<SpillKeyRange>>,
}

impl GracePartitionWriters {
    pub(crate) fn new(
        tag_prefix: &'static str,
        key_exprs: impl Into<JoinKeys>,
        spill_runtime: Arc<dyn SpillRuntime>,
        metrics: Arc<OperatorMetrics>,
        seed: u64,
        parts: usize,
    ) -> Self {
        Self {
            tag_prefix,
            key_exprs: key_exprs.into(),
            compiled: Default::default(),
            pool: None,
            spill_runtime,
            metrics,
            writers: Self::partitions(None, parts),
            seed,
            computed_retry_gate: RwLock::new(()),
            publishing_scratch: RwLock::new(()),
            first_partition: AtomicUsize::new(0),
            drivers: 1,
            filter: None,
        }
    }

    fn partitions(pool: Option<Arc<MemoryPool>>, parts: usize) -> Vec<Mutex<StagedSpillPartition>> {
        (0..parts)
            .map(|_| {
                Mutex::new(StagedSpillPartition::new(
                    pool.clone(),
                    parts,
                    "GraceSpillStaging",
                ))
            })
            .collect()
    }

    /// Charges rows staged for coalescing to `pool`. Call before the first write.
    pub(crate) fn with_memory_pool(mut self, pool: Option<Arc<MemoryPool>>) -> Self {
        self.pool = pool.clone();
        self.writers = Self::partitions(pool, self.writers.len());
        self
    }

    pub(crate) fn with_drivers(mut self, drivers: usize) -> Self {
        self.drivers = drivers.max(1);
        self
    }

    pub(crate) fn min_slice_scratch(&self) -> usize {
        partition_scratch(1, self.writers.len()).saturating_add(size_of::<u32>())
    }

    #[cfg(test)]
    fn write_batch(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.write_batch_checking(batch, &|| check_cancelled(None, None))
    }

    pub(crate) fn write_batch_checking(
        &self,
        batch: RowVector,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let mut scratch = MemoryReservation::new(self.pool.clone(), "Grace partition scratch");
        self.write_batch_with_budget(batch, check, &mut scratch)
    }

    fn write_frame(
        &self,
        slot: &mut Option<Box<dyn SpillFileWriter>>,
        part: usize,
        frame: &RowVector,
        work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        let before = work
            .as_ref()
            .and(slot.as_ref())
            .map_or(0, |w| w.retained_bytes());
        if slot.is_none() {
            let tag = format!("{}_d{}_p{}", self.tag_prefix, self.seed, part);
            let w = self
                .spill_runtime
                .create_spill_file(&tag)
                .map_err(ExecError::from_io)?;
            self.metrics.add_spill_files(1);
            *slot = Some(w);
        }
        let writer = slot.as_mut().expect("spill writer initialized");
        let written = writer
            .write_streaming_batch(frame)
            .map_err(ExecError::from_io)?;
        self.metrics.add_spilled_bytes(written);
        if let Some(work) = work {
            work.record(written, before, writer.retained_bytes())?;
        }
        Ok(())
    }

    fn keys(&self, batch: &RowVector) -> &KeyPrograms {
        self.compiled.get_or_init(|| {
            KeyPrograms::new(&self.key_exprs, &batch.schema).with_pool(self.pool.as_ref())
        })
    }

    pub(crate) fn computed_keys(&self) -> bool {
        self.key_exprs
            .iter()
            .any(|e| !matches!(e, Expr::Column { .. }))
    }

    // Validate in key order before switching to slice-major hashing. A key
    // with competing errors of its own must stay whole.
    fn validate_key(
        &self,
        batch: &RowVector,
        i: usize,
        key: &Expr,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let pool = self.pool.as_ref();
        let ops = crate::operators::sort::count_fallible_ops(key, &batch.schema);
        if ops == 0 {
            return Ok(());
        }
        let mut start = 0;
        let mut len = batch.num_rows;
        while start < batch.num_rows {
            check()?;
            len = len.min(batch.num_rows - start);
            let (slice, _charge) =
                match crate::operators::sort::spill_slice(batch, start, len, pool) {
                    Err(err) if len > 1 && err.code == ErrorCode::MemoryLimitExceeded => {
                        len = len.div_ceil(2);
                        continue;
                    }
                    other => other?,
                };
            let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
            match self.keys(batch).eval_one(i, key, &slice) {
                Err(err) if ops == 1 && len > 1 && err.code == ErrorCode::MemoryLimitExceeded => {
                    len = len.div_ceil(2);
                }
                Err(err) => return Err(err),
                Ok(_) => start += len,
            }
        }
        Ok(())
    }

    // Check earlier keys across every buffered batch before switching to
    // batch-major (possibly parallel) partitioning.
    pub(crate) fn validate_batches<'a>(
        &self,
        batches: impl Iterator<Item = &'a RowVector> + Clone,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        // Even an infallible last key may need matcher admission. Only
        // the final key itself can wait for ordinary partition evaluation.
        let Some((_, prefix)) = self.key_exprs.split_last() else {
            return Ok(());
        };
        for (i, key) in prefix.iter().enumerate() {
            if matches!(key, Expr::Column { .. }) {
                continue;
            }
            for batch in batches.clone() {
                self.validate_key(batch, i, key, check)?;
            }
        }
        Ok(())
    }

    pub(crate) fn write_batch_with_budget(
        &self,
        batch: RowVector,
        check: CheckCancelled<'_>,
        scratch: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        self.write_partitions(batch, None, check, scratch, None)
    }

    /// A forced spill (`work`) must return memory, so it writes its slices at once.
    fn write_partitions(
        &self,
        batch: RowVector,
        mut work: Option<&mut SpillWork>,
        check: CheckCancelled<'_>,
        scratch: &mut MemoryReservation,
        mut wait_for_drain: Option<CheckCancelled<'_>>,
    ) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        if batch.num_rows == 0 {
            return Ok(());
        }
        let t0 = Instant::now();
        let pool = self.pool.as_ref().filter(|p| p.is_bounded());
        let keys = self.keys(&batch);
        let parts = self.writers.len();
        let base = scratch.bytes();
        let broadcast = batch.columns.iter().any(|col| {
            matches!(col.as_ref(), Vector::Constant(_)) && col.data_type().is_variable_width()
        });
        let mut start = 0;
        let mut step = batch.num_rows;
        let mut validated = false;
        let computed = pool.is_some() && self.computed_keys();
        let mut retry = false;
        while start < batch.num_rows {
            check()?;
            let mut len = if retry {
                1
            } else {
                step.min(batch.num_rows - start)
            };
            if let Some(pool) = pool {
                // Leave room for sibling writers and the next scan morsel.
                let budget = (pool.available_bytes() / self.drivers.saturating_add(2))
                    .max(self.min_slice_scratch());
                let per_row = size_of::<u64>() + size_of::<u32>() * (1 + usize::from(broadcast));
                let rows = budget.saturating_sub(partition_scratch(0, parts)) / per_row;
                len = len.min(rows.max(1));
            }
            let mut attempt = || -> exn::Result<_, ExecError> {
                if len < batch.num_rows && !validated {
                    if self
                        .key_exprs
                        .iter()
                        .map(|key| crate::operators::sort::count_fallible_ops(key, &batch.schema))
                        .sum::<usize>()
                        > 1
                    {
                        for (i, key) in self.key_exprs.iter().enumerate() {
                            self.validate_key(&batch, i, key, check)?;
                        }
                    }
                    validated = true;
                }
                let slice = crate::operators::sort::spill_slice_with_budget(
                    &batch,
                    start,
                    len,
                    scratch,
                    partition_scratch(len, parts),
                )?;
                let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
                let buckets = partition_batch_by_exprs(
                    &slice,
                    (keys, &self.key_exprs),
                    self.seed,
                    self.filter.as_deref(),
                    parts,
                )?;
                Ok((slice, buckets))
            };
            // Lock order is retry gate -> publication. Register a successful
            // slice before releasing the gate. Publishers never reacquire it,
            // and neither writer callbacks nor drain waits run under it.
            let result = {
                let _exclusive = retry.then(|| self.computed_retry_gate.write());
                let _shared = (computed && !retry).then(|| self.computed_retry_gate.read());
                if retry {
                    // No new publisher can enter while this attempt is exclusive.
                    drop(self.publishing_scratch.write());
                    check()?;
                }
                match attempt() {
                    Ok((slice, buckets)) => {
                        // Only bucket storage and any shared broadcast indices
                        // survive partitioning. Preserve the worker's permit.
                        let retired = len * size_of::<u64>() + parts * size_of::<usize>();
                        scratch.shrink(retired.min(scratch.bytes() - base));
                        Ok((
                            slice,
                            buckets,
                            computed.then(|| self.publishing_scratch.read()),
                        ))
                    }
                    Err(err) => {
                        scratch.shrink(scratch.bytes() - base);
                        Err(err)
                    }
                }
            };
            // Only the unpublished slice may retry. A writer error can
            // follow partial publication and must remain terminal.
            match result {
                Ok((slice, buckets, publication)) => {
                    let written = self.write_buckets(slice, buckets, work.as_deref_mut());
                    scratch.shrink(scratch.bytes() - base);
                    drop(publication);
                    written?;
                    retry = false;
                    start += len;
                }
                Err(e) if pool.is_some() && e.code == ErrorCode::MemoryLimitExceeded => {
                    if len > 1 {
                        step = len.div_ceil(2);
                    } else if let Some(wait) = wait_for_drain.take() {
                        wait()?;
                    } else if computed && !retry {
                        retry = true;
                    } else {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
        }
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(())
    }

    fn write_buckets(
        &self,
        batch: RowVector,
        buckets: Vec<Vec<u32>>,
        mut work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        // Drivers enter the partition writers at different points to avoid a convoy on shard 0.
        let first = self.first_partition.fetch_add(1, Ordering::Relaxed) % buckets.len();
        let direct = work.is_some();
        for (part, rows) in buckets
            .iter()
            .enumerate()
            .skip(first)
            .chain(buckets.iter().enumerate().take(first))
        {
            if rows.is_empty() {
                continue;
            }
            let sub = if rows.len() == batch.num_rows {
                batch.clone()
            } else {
                batch.take(rows)
            };
            self.writers[part]
                .lock()
                .push(sub, direct, &mut |slot, frame| {
                    self.write_frame(slot, part, frame, work.as_deref_mut())
                })?;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> exn::Result<Vec<Option<Box<dyn SpillFileReader>>>, ExecError> {
        Ok(self
            .finish_counted()?
            .into_iter()
            .map(|(reader, _)| reader)
            .collect())
    }

    /// Writes the staged rows and seals every partition, also returning its row count.
    fn finish_counted(mut self) -> exn::Result<Vec<CountedPartition>, ExecError> {
        let slots = std::mem::take(&mut self.writers);
        let mut readers = Vec::with_capacity(slots.len());
        for (part, slot) in slots.into_iter().enumerate() {
            let mut slot = slot.into_inner();
            slot.flush(&mut |writer, frame| self.write_frame(writer, part, frame, None))?;
            let reader = slot
                .writer
                .take()
                .map(|writer| writer.finish().map_err(ExecError::from_io))
                .transpose()?;
            readers.push((reader, slot.rows()));
        }
        Ok(readers)
    }
}

enum CollectorState {
    InMemory {
        batches: Vec<RowVector>,
        seen_allocs: goose_ir::hash::TableSet<usize>,
        reservation: MemoryReservation,
        scratch: MemoryReservation,
    },
    Spilled,
    Failed(ExecError),
}

impl CollectorState {
    fn check_live(&self) -> exn::Result<(), ExecError> {
        match self {
            Self::Failed(error) => Err(exn::Exn::new(error.clone())),
            _ => Ok(()),
        }
    }
}

/// Outcome of collecting the build side through [`GraceBuildCollector`].
pub(crate) enum GraceBuildOutcome {
    InMemory {
        batches: Vec<RowVector>,
        writers: Box<GracePartitionWriters>,
        reservation: MemoryReservation,
        scratch: MemoryReservation,
    },
    Spilled(Vec<Option<Box<dyn SpillFileReader>>>),
}

/// Streaming build-side collector that stays in RAM when within `MemoryPool` and transitions
/// smoothly into 16-way radix spill files the moment the build side exceeds memory.
pub(crate) struct GraceBuildCollector {
    spilled: AtomicBool,
    state: Mutex<CollectorState>,
    // Arbitration must observe the old charge released; new input may write concurrently.
    drain: Mutex<()>,
    writers: GracePartitionWriters,
}

impl crate::spill_arbiter::SpillConsumer for GraceBuildCollector {
    fn reclaimable_bytes(&self) -> usize {
        let _drain = self.drain.lock();
        match &*self.state.lock() {
            CollectorState::InMemory {
                batches,
                reservation,
                ..
            } => reservation.releasable_batch_bytes(batches),
            CollectorState::Spilled | CollectorState::Failed(_) => 0,
        }
    }
    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let check = work.cancellation();
        self.spill_buffered(Some(work), None, check)
    }
}

impl GraceBuildCollector {
    pub(crate) fn new(
        build_keys: impl Into<JoinKeys>,
        spill_runtime: Arc<dyn SpillRuntime>,
        metrics: Arc<OperatorMetrics>,
        memory_pool: Option<Arc<MemoryPool>>,
        volume: usize,
        drivers: usize,
    ) -> Self {
        let parts = spill_partitions(volume, memory_pool.as_deref())
            .max(drivers.clamp(1, 64).next_power_of_two());
        Self {
            spilled: AtomicBool::new(false),
            drain: Mutex::new(()),
            state: Mutex::new(CollectorState::InMemory {
                batches: Vec::new(),
                seen_allocs: goose_ir::hash::TableSet::default(),
                reservation: MemoryReservation::new(memory_pool.clone(), "HashJoinBuildCollect"),
                scratch: MemoryReservation::new(memory_pool.clone(), "Grace partition scratch"),
            }),
            writers: GracePartitionWriters::new(
                "grace_build",
                build_keys,
                spill_runtime,
                metrics,
                0,
                parts,
            )
            .with_memory_pool(memory_pool)
            .with_drivers(drivers),
        }
    }

    pub(crate) fn with_spill_filter(mut self, filter: Option<Arc<SpillKeyRange>>) -> Self {
        self.writers.filter = filter;
        self
    }

    fn write_spilled_batch(
        &self,
        batch: RowVector,
        work: Option<&mut SpillWork>,
        check: CheckCancelled<'_>,
        drain_scratch: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.state.lock().check_live()?;
        let wait = || {
            drop(self.drain.lock());
            self.state.lock().check_live()
        };
        let concurrent = drain_scratch.is_none() && self.drain.is_locked();
        let mut local =
            MemoryReservation::new(self.writers.pool.clone(), "Grace partition scratch");
        let result = self.writers.write_partitions(
            batch,
            work,
            check,
            drain_scratch.unwrap_or(&mut local),
            concurrent.then_some(&wait as CheckCancelled<'_>),
        );
        let mut state = self.state.lock();
        state.check_live()?;
        if let Err(error) = result {
            *state = CollectorState::Failed((*error).clone());
            return Err(error);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn ingest_batch(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.ingest_batch_checking(batch, 0, &|| check_cancelled(None, None))
    }

    pub(crate) fn ingest_batch_checking(
        &self,
        batch: RowVector,
        input_overhead: usize,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        if batch.num_rows == 0 {
            return self.state.lock().check_live();
        }
        if self.spilled.load(Ordering::Acquire) {
            return self.write_spilled_batch(batch, None, check, None);
        }
        // The first spill must not compile a matcher against an already full pool.
        if self.writers.computed_keys() {
            self.writers.keys(&batch).prepare(&self.writers.key_exprs)?;
        }
        // Visiting nested dictionary buffers can be expensive. Collect their unique sizes
        // outside the lock; only publication and deduplication across batches must serialize.
        let mut allocations = Vec::new();
        batch.visit_allocations(|id, bytes| allocations.push((id, bytes)));
        allocations.sort_unstable_by_key(|entry| entry.0);
        allocations.dedup_by_key(|entry| entry.0);
        let mut guard = self.state.lock();
        match &mut *guard {
            CollectorState::Failed(error) => return Err(exn::Exn::new(error.clone())),
            CollectorState::Spilled => {
                drop(guard);
                return self.write_spilled_batch(batch, None, check, None);
            }
            CollectorState::InMemory {
                batches,
                seen_allocs,
                reservation,
                scratch,
            } => {
                let mut bytes = std::mem::size_of::<RowVector>().saturating_add(
                    batch
                        .columns
                        .capacity()
                        .saturating_mul(std::mem::size_of::<Arc<Vector>>()),
                );
                allocations.retain(|(id, _)| !seen_allocs.contains(id));
                for (_, size) in &allocations {
                    bytes = bytes.saturating_add(*size);
                }
                // Leave room for a Boolean matcher result and DAG bookkeeping.
                let headroom = if self.writers.computed_keys() {
                    batch
                        .num_rows
                        .div_ceil(8)
                        .saturating_mul(2)
                        .saturating_add(4096)
                } else {
                    0
                };
                // The scan may need more than its prepaid decoder slot. Allow
                // sibling drivers the same excess while retaining this batch.
                let headroom = headroom.saturating_add(
                    input_overhead
                        .saturating_add(self.writers.min_slice_scratch())
                        .saturating_mul(self.writers.drivers),
                );
                let keep =
                    if batches.is_empty() && reservation.pool().is_some_and(|p| p.is_bounded()) {
                        self.writers.min_slice_scratch()
                    } else {
                        0
                    };
                match reservation.try_grow(bytes.saturating_add(headroom).saturating_add(keep)) {
                    Ok(()) => {
                        scratch.take_charge(reservation, keep)?;
                        reservation.shrink(headroom);
                        seen_allocs.extend(allocations.into_iter().map(|(id, _)| id));
                        batches.push(batch);
                        return Ok(());
                    }
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {}
                    Err(err) => return Err(err),
                }
            }
        }
        drop(guard);
        self.spill_buffered(None, Some(&batch), check)?;
        self.write_spilled_batch(batch, None, check, None)
    }

    /// Move the retained build input to its existing partition writers. Wait for any
    /// concurrent transition to finish releasing its input reservations.
    fn spill_buffered(
        &self,
        mut work: Option<&mut SpillWork>,
        pending: Option<&RowVector>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<usize, ExecError> {
        let _drain = self.drain.lock();
        let mut guard = self.state.lock();
        guard.check_live()?;
        let CollectorState::InMemory {
            batches,
            mut reservation,
            mut seen_allocs,
            mut scratch,
        } = std::mem::replace(&mut *guard, CollectorState::Spilled)
        else {
            return Ok(0);
        };
        // Don't publish the transition until validation finishes. Otherwise
        // a concurrent writer could compile a later matcher first.
        if let Err(err) = self
            .writers
            .validate_batches(batches.iter().chain(pending), check)
        {
            *guard = CollectorState::Failed((*err).clone());
            return Err(err);
        }
        self.spilled.store(true, Ordering::Release);
        drop(guard);
        let freed = reservation
            .releasable_charge()
            .saturating_add(scratch.bytes());
        // Assign each shared slab to its last consumer without reordering rows.
        let mut release = vec![0usize; batches.len()];
        for (batch, bytes) in batches.iter().zip(&mut release).rev() {
            *bytes = size_of::<RowVector>() + batch.columns.capacity() * size_of::<Arc<Vector>>();
            batch.visit_allocations(|id, size| {
                if seen_allocs.remove(&id) {
                    *bytes = bytes.saturating_add(size);
                }
            });
        }
        for (batch, bytes) in batches.into_iter().zip(release) {
            self.write_spilled_batch(batch, work.as_deref_mut(), check, Some(&mut scratch))?;
            reservation.shrink(bytes);
        }
        drop(reservation);
        Ok(freed)
    }

    pub(crate) fn into_outcome(self) -> exn::Result<GraceBuildOutcome, ExecError> {
        match self.state.into_inner() {
            CollectorState::Failed(error) => Err(exn::Exn::new(error)),
            CollectorState::InMemory {
                batches,
                reservation,
                scratch,
                ..
            } => Ok(GraceBuildOutcome::InMemory {
                batches,
                writers: Box::new(self.writers),
                reservation,
                scratch,
            }),
            CollectorState::Spilled => Ok(GraceBuildOutcome::Spilled(self.writers.finish()?)),
        }
    }
}

/// The sealed build and probe partitions form a source. A driver opens its
/// partition only after its downstream operators and sink are ready for rows.
pub(crate) struct GraceSource {
    pub(crate) partitions: Vec<JoinPartition>,
    pub(crate) join_type: JoinType,
    pub(crate) probe_schema: Arc<Schema>,
    pub(crate) build_schema: Arc<Schema>,
    pub(crate) output_schema: Arc<Schema>,
    pub(crate) probe_keys: JoinKeys,
    pub(crate) build_keys: JoinKeys,
    pub(crate) null_equals_null: Vec<bool>,
    pub(crate) residual_filter: Option<Expr>,
    pub(crate) output_projection: Option<(Vec<usize>, Vec<usize>)>,
    pub(crate) metrics: Arc<OperatorMetrics>,
    pub(crate) spill_runtime: Arc<dyn SpillRuntime>,
}

pub(crate) type JoinPartition = (
    Option<Box<dyn SpillFileReader>>,
    Option<Box<dyn SpillFileReader>>,
);

impl GraceSource {
    pub(crate) fn drivers(&self, max: usize, pool: Option<&MemoryPool>) -> usize {
        let headroom = pool.map_or(usize::MAX, MemoryPool::available_bytes);
        let largest = self
            .partitions
            .iter()
            .try_fold(0, |peak, (build, probe)| {
                let build = build
                    .as_ref()
                    .map_or(Some(0), |r| spill_working_bytes(r.as_ref(), 3))?;
                let probe = probe
                    .as_ref()
                    .map_or(Some(0), |r| spill_decode_scratch(r.as_ref()))?;
                Some(peak.max(build.saturating_add(probe)))
            })
            .unwrap_or(usize::MAX);
        (headroom / largest.max(1))
            .min(self.partitions.len())
            .clamp(1, max.max(1))
    }

    pub(crate) fn push_partition(
        &self,
        (build, probe): JoinPartition,
        ctx: &GracePartitionContext<'_>,
        parallel: bool,
        emit: &mut Emit<'_>,
    ) -> exn::Result<Option<JoinPartition>, ExecError> {
        let params = GraceJoinParams {
            plan: self,
            batch_size: ctx.batch_size,
            drivers: if parallel { 1 } else { ctx.num_drivers },
            memory_pool: ctx.memory_pool.clone(),
            cancelled: ctx.cancelled,
            parent_cancelled: ctx.parent_cancelled,
            fast_paths: ctx.fast_paths,
        };
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        execute_single_partition(build, probe, 0, parallel, &params, emit)
    }
}

pub(crate) struct GracePartitionContext<'a> {
    pub(crate) batch_size: usize,
    pub(crate) num_drivers: usize,
    pub(crate) memory_pool: Option<Arc<MemoryPool>>,
    pub(crate) cancelled: Option<&'a AtomicBool>,
    pub(crate) parent_cancelled: Option<&'a AtomicBool>,
    pub(crate) fast_paths: &'a FastPathSwitches,
}

type Emit<'a> = dyn FnMut(RowVector) -> exn::Result<(), ExecError> + 'a;

struct GraceJoinParams<'a> {
    plan: &'a GraceSource,
    batch_size: usize,
    drivers: usize,
    memory_pool: Option<Arc<MemoryPool>>,
    cancelled: Option<&'a AtomicBool>,
    parent_cancelled: Option<&'a AtomicBool>,
    fast_paths: &'a FastPathSwitches,
}
impl std::ops::Deref for GraceJoinParams<'_> {
    type Target = GraceSource;
    fn deref(&self) -> &GraceSource {
        self.plan
    }
}

impl GraceJoinParams<'_> {
    fn read_batches(
        &self,
        reader: &dyn SpillFileReader,
        start: usize,
        mut visit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        for idx in start..reader.num_batches() {
            check_cancelled(self.cancelled, self.parent_cancelled)?;
            visit(reader.read_batch(idx).map_err(ExecError::from_io)?)?;
        }
        Ok(())
    }

    fn probe_partition(
        &self,
        table: &HashJoinTable,
        reader: Box<dyn SpillFileReader>,
        out: &mut Emit<'_>,
    ) -> exn::Result<(), ExecError> {
        let spec = ProbeSpec {
            probe_keys: &self.probe_keys,
            residual_filter: self.residual_filter.as_ref(),
            output_schema: &self.output_schema,
            output_projection: self.output_projection.as_ref(),
            batch_size: self.batch_size,
        };
        let mut scratch = JoinProbeScratch::default();
        self.read_batches(reader.as_ref(), 0, |batch| {
            table.probe_with_scratch(&batch, &spec, &mut scratch, &mut *out)
        })?;
        drop(reader);
        self.emit_unmatched(table, out)
    }

    fn emit_unmatched(
        &self,
        table: &HashJoinTable,
        out: &mut Emit<'_>,
    ) -> exn::Result<(), ExecError> {
        table.for_each_unmatched_right(
            &self.probe_schema,
            &self.output_schema,
            self.output_projection.as_ref(),
            self.batch_size,
            || check_cancelled(self.cancelled, self.parent_cancelled),
            out,
        )
    }
}

fn emit_unmatched_build_only(
    build_reader: Box<dyn SpillFileReader>,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let t0 = Instant::now();
    params.read_batches(build_reader.as_ref(), 0, |build_batch| {
        let n = build_batch.num_rows;
        if n == 0 {
            return Ok(());
        }
        let combined = projected_batch(
            &params.output_schema,
            n,
            params.output_projection.as_ref(),
            params.probe_schema.len(),
            Some(build_batch.columns.len()),
            |i| {
                Arc::new(Vector::new_null(
                    params.probe_schema.field(i).data_type.clone(),
                    n,
                ))
            },
            |i| Arc::clone(&build_batch.columns[i]),
        )?;
        params.metrics.add_rows_in(n as u64);
        params.metrics.add_rows_out(n as u64);
        params.metrics.add_batches_out(1);
        out_batches(combined)
    })?;
    params.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(())
}

fn execute_single_partition(
    build_opt: Option<Box<dyn SpillFileReader>>,
    probe_opt: Option<Box<dyn SpillFileReader>>,
    depth: u8,
    parallel: bool,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<Option<JoinPartition>, ExecError> {
    let right_output_indices = if params.residual_filter.is_none() {
        if matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            Some(&[][..])
        } else {
            params.output_projection.as_ref().map(|(_, r)| r.as_slice())
        }
    } else {
        None
    };

    // Each driver owns at most one live reader decode while probing its table.
    let mut decode = MemoryReservation::new(params.memory_pool.clone(), "GraceJoinDecode");
    if parallel {
        let scratch = [build_opt.as_deref(), probe_opt.as_deref()]
            .into_iter()
            .flatten()
            .filter_map(spill_decode_scratch)
            .max()
            .unwrap_or(0);
        if decode.try_grow(scratch).is_err() {
            return Ok(Some((build_opt, probe_opt)));
        }
    }
    match (build_opt, probe_opt) {
        (None, None) => Ok(None),
        (None, Some(probe_reader)) => {
            if !matches!(
                params.join_type,
                JoinType::Left | JoinType::Full | JoinType::LeftAnti
            ) {
                return Ok(None);
            }
            let empty_table = HashJoinTable::build_with_drivers_and_pool(
                Vec::new(),
                Arc::clone(&params.build_schema),
                &params.build_keys,
                params.join_type,
                right_output_indices,
                Arc::clone(&params.metrics),
                1,
                None,
                &params.null_equals_null,
            )?;
            drop(decode);
            params.probe_partition(&empty_table, probe_reader, out_batches)?;
            Ok(None)
        }
        (Some(build_reader), None) => {
            drop(decode);
            if matches!(params.join_type, JoinType::Right | JoinType::Full) {
                emit_unmatched_build_only(build_reader, params, out_batches)?;
            }
            Ok(None)
        }
        (Some(build_reader), Some(probe_reader)) => {
            let mut part_build = Vec::new();
            let mut load_res =
                MemoryReservation::new(params.memory_pool.clone(), "GraceJoinLoadPartition");
            let mut overflow_next_idx: Option<usize> = None;

            let num_build_batches = build_reader.num_batches();
            for idx in 0..num_build_batches {
                check_cancelled(params.cancelled, params.parent_cancelled)?;
                let batch = build_reader.read_batch(idx).map_err(ExecError::from_io)?;
                if batch.num_rows == 0 {
                    continue;
                }
                let bytes = batch.approx_memory_bytes();
                match load_res.try_grow(bytes) {
                    Ok(()) => part_build.push(batch),
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                        part_build.push(batch);
                        overflow_next_idx = Some(idx + 1);
                        break;
                    }
                    Err(err) => return Err(err),
                }
            }
            let table = if overflow_next_idx.is_none() {
                match HashJoinTable::build_with_input_charge(
                    std::mem::take(&mut part_build),
                    Arc::clone(&params.build_schema),
                    &params.build_keys,
                    params.join_type,
                    right_output_indices,
                    Arc::clone(&params.metrics),
                    params.drivers,
                    params.memory_pool.clone(),
                    Some(super::InputCharge {
                        reservation: &mut load_res,
                        retained: false,
                    }),
                    &params.null_equals_null,
                    params.fast_paths,
                ) {
                    Ok(table) => Some(table),
                    // A partition beyond the row-ID range repartitions like one
                    // beyond memory; a chunked join bounds each table's rows.
                    Err(err)
                        if matches!(
                            err.code,
                            ErrorCode::MemoryLimitExceeded | ErrorCode::Overflow
                        ) =>
                    {
                        // The build consumed the buffered batches, so repartitioning
                        // replays the whole partition from its spill file.
                        overflow_next_idx = Some(0);
                        None
                    }
                    Err(err) => return Err(err),
                }
            } else {
                None
            };
            drop(decode);
            let Some(table) = table else {
                if parallel {
                    return Ok(Some((Some(build_reader), Some(probe_reader))));
                }
                // A full partition loan may leave no room even for one
                // radix slice. Release it and replay the original file.
                if let Some(pool) = &params.memory_pool
                    && pool.available_bytes() < partition_scratch(1, 64)
                {
                    part_build.clear();
                    load_res.clear();
                    overflow_next_idx = Some(0);
                }
                let remaining = overflow_next_idx.map(|next| (build_reader, next));
                repartition_partition(
                    part_build,
                    remaining,
                    probe_reader,
                    depth,
                    params,
                    out_batches,
                    load_res,
                )?;
                return Ok(None);
            };
            drop(load_res);
            drop(build_reader);
            params.probe_partition(&table, probe_reader, out_batches)?;
            Ok(None)
        }
    }
}

fn repartition_partition(
    buffered_build: Vec<RowVector>,
    remaining_build: Option<(Box<dyn SpillFileReader>, usize)>,
    probe_reader: Box<dyn SpillFileReader>,
    depth: u8,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
    input_charge: MemoryReservation,
) -> exn::Result<(), ExecError> {
    let next_depth = depth + 1;
    let seed = next_depth as u64;
    let observed = crate::memory_pool::estimate_batches_bytes(&buffered_build);
    let parts = spill_partitions(observed, params.memory_pool.as_deref());
    let writers = |label, keys: &JoinKeys| {
        GracePartitionWriters::new(
            label,
            keys.clone(),
            Arc::clone(&params.spill_runtime),
            Arc::clone(&params.metrics),
            seed,
            parts,
        )
        .with_memory_pool(params.memory_pool.clone())
    };
    let sub_build = writers("grace_build", &params.build_keys);
    let sub_probe = writers("grace_probe", &params.probe_keys);

    let check = || check_cancelled(params.cancelled, params.parent_cancelled);
    for batch in buffered_build {
        check()?;
        sub_build.write_batch_checking(batch, &check)?;
    }
    drop(input_charge);
    if let Some((reader, start_idx)) = remaining_build {
        params.read_batches(reader.as_ref(), start_idx, |batch| {
            sub_build.write_batch_checking(batch, &check)
        })?;
    }
    params.read_batches(probe_reader.as_ref(), 0, |batch| {
        sub_probe.write_batch_checking(batch, &check)
    })?;
    drop(probe_reader);

    let build_readers = sub_build.finish_counted()?;
    let probe_readers = sub_probe.finish()?;
    let total_rows = build_readers.iter().map(|(_, rows)| rows).sum::<usize>();
    let no_progress = build_readers.iter().filter(|(r, _)| r.is_some()).count() <= 1
        || next_depth >= MAX_SPILL_DEPTH;
    for ((b_opt, rows), p_opt) in build_readers.into_iter().zip(probe_readers) {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        // A child holding nearly all of its parent's rows is dominated by a few
        // hot keys. Splitting it again would rewrite it with the same outcome.
        let skewed = total_rows > 1 && rows.saturating_mul(10) >= total_rows.saturating_mul(9);
        match (b_opt, p_opt) {
            (Some(build), Some(probe)) if no_progress || skewed => {
                chunked_join(&*build, &*probe, params, out_batches)?
            }
            (b, p) => {
                execute_single_partition(b, p, next_depth, false, params, out_batches)?;
            }
        }
    }
    Ok(())
}

/// Replay one probe frame at a time against each bounded build chunk. A chunk
/// packs consecutive build frames up to a third of the pool headroom and at most
/// `EMPTY_BUCKET` rows, halving its rows when the table does not fit. Probe
/// matches survive between passes in a one-bit-per-row spill stream. Right-side
/// matches live only as long as the current build table.
fn chunked_join(
    build: &dyn SpillFileReader,
    probe: &dyn SpillFileReader,
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Bitmap;
    use goose_vector::FlatVector;
    let left_only = matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
    let track = left_only || matches!(params.join_type, JoinType::Left | JoinType::Full);
    // A right semi join marks build rows of the current chunk and emits them before the next.
    let kind = if left_only {
        JoinType::LeftSemi
    } else if matches!(params.join_type, JoinType::Right | JoinType::Full) {
        JoinType::Right
    } else if params.join_type == JoinType::RightSemi {
        JoinType::RightSemi
    } else {
        JoinType::Inner
    };
    let probe_width = params.probe_schema.len();
    let mut tagged = (*params.probe_schema).clone();
    let mut row_name = String::from("probe row");
    while (tagged.fields.iter())
        .chain(&params.build_schema.fields)
        .any(|f| f.name == row_name)
    {
        row_name.push('_');
    }
    tagged
        .fields
        .push(Field::new(row_name, DataType::Int64, false).with_id(goose_ir::next_column_id()));
    let tagged = Arc::new(tagged);
    let joined = if left_only {
        tagged.clone()
    } else {
        Arc::new(tagged.merge(&params.build_schema))
    };
    let flag_schema = Arc::new(Schema::new(vec![Field::new(
        "matched",
        DataType::Boolean,
        false,
    )]));
    let mut flags: Option<Box<dyn SpillFileReader>> = None;
    let mut built = false;
    // Reserve room for the largest probe frame and its row tags/flags before any
    // output is emitted, so tight pools halve the build chunk instead of failing
    // mid-probe.
    let probe_view_cols = params
        .probe_schema
        .fields
        .iter()
        .filter(|f| {
            matches!(
                f.data_type,
                DataType::Utf8 | DataType::Binary | DataType::Variant
            )
        })
        .count();
    let probe_align_slack = params.probe_schema.len().saturating_mul(64);
    let probe_reserve = (0..probe.num_batches())
        .filter_map(|pi| {
            let frame = probe.decoded_batch_bytes(pi)?;
            let rows = probe.batch_rows(pi).unwrap_or(0);
            let views = rows
                .saturating_mul(probe_view_cols)
                .saturating_mul(size_of::<[u64; 2]>());
            let row_meta = rows.saturating_mul(size_of::<i64>() + size_of::<bool>());
            Some(
                frame
                    .saturating_add(probe_align_slack)
                    .saturating_add(views)
                    .saturating_add(row_meta),
            )
        })
        .max()
        .unwrap_or(0);
    // The next build row to join, as a frame index and a row offset within it.
    let mut cursor = (0, 0);
    let mut row_limit = super::EMPTY_BUCKET as usize;
    loop {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        // Pack consecutive frames into one table so each probe pass covers as
        // many build rows as the pool admits, leaving room for the hash index
        // and the probe pass.
        let budget = params
            .memory_pool
            .as_deref()
            .filter(|pool| pool.is_bounded())
            .map_or_else(unpooled_chunk_bytes, |pool| {
                pool.available_bytes().saturating_sub(probe_reserve) / 3
            });
        let start = cursor;
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "GraceChunkBuild");
        let mut probe_charge =
            MemoryReservation::new(params.memory_pool.clone(), "GraceChunkProbe");
        let mut rows = 0;
        let table = pack_build_chunk(
            build,
            params,
            &mut cursor,
            row_limit,
            budget,
            &mut charge,
            &mut rows,
        )
        .and_then(|pieces| {
            if pieces.is_empty() {
                return Ok(None);
            }
            let table = HashJoinTable::build_with_input_charge(
                pieces,
                params.build_schema.clone(),
                &params.build_keys,
                kind,
                None,
                params.metrics.clone(),
                1,
                params.memory_pool.clone(),
                Some(super::InputCharge {
                    reservation: &mut charge,
                    retained: false,
                }),
                &params.null_equals_null,
                params.fast_paths,
            )?;
            charge.shrink(charge.bytes());
            probe_charge.try_grow(probe_reserve)?;
            Ok(Some(table))
        });
        let table = match table {
            Ok(Some(table)) => table,
            Ok(None) => break,
            Err(e) if e.code == ErrorCode::MemoryLimitExceeded && rows > 1 => {
                row_limit = rows.div_ceil(2);
                cursor = start;
                continue;
            }
            Err(e) => return Err(e),
        };
        drop(charge);
        let last = cursor.0 == build.num_batches();
        let mut next = if track && !last {
            params.metrics.add_spill_files(1);
            Some(
                params
                    .spill_runtime
                    .create_spill_file("grace_probe_matches")
                    .map_err(ExecError::from_io)?,
            )
        } else {
            None
        };
        let mut scratch = JoinProbeScratch::default();
        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?;
            let n = p.num_rows;
            // The decoded frame, its row tags and match flags live for this pass only.
            let needed = p
                .approx_memory_bytes()
                .saturating_add(n.saturating_mul(size_of::<i64>() + size_of::<bool>()));
            let mut extra_probe_charge =
                MemoryReservation::new(params.memory_pool.clone(), "GraceChunkProbe");
            if needed > probe_charge.bytes() {
                extra_probe_charge.try_grow(needed - probe_charge.bytes())?;
            }
            let mut matches = if let Some(previous) = &flags {
                let stored = previous.read_batch(pi).map_err(ExecError::from_io)?;
                let FlatVector::Boolean { values, .. } = stored.column(0).to_flat() else {
                    unreachable!()
                };
                (0..n).map(|i| values.is_set(i)).collect::<Vec<_>>()
            } else {
                vec![false; if track { n } else { 0 }]
            };
            let mut cols = p.columns.clone();
            cols.push(Arc::new(Vector::Flat(FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from((0..n as i64).collect::<Vec<_>>()),
                nulls: None,
            })));
            let tagged_batch = RowVector::new_with_rows(tagged.clone(), cols, n)
                .map_err(ExecError::from_vector)?;
            let spec = ProbeSpec {
                probe_keys: &params.probe_keys,
                residual_filter: params.residual_filter.as_ref(),
                output_schema: &joined,
                output_projection: None,
                batch_size: params.batch_size,
            };
            table.probe_with_scratch(&tagged_batch, &spec, &mut scratch, |result| {
                if track {
                    // A semi chunk returns its whole probe batch with only the
                    // matched rows selected, so only active rows record a match.
                    for r in result.active_indices() {
                        let ScalarValue::Int64(index) = result.column(probe_width).get_scalar(r)
                        else {
                            unreachable!()
                        };
                        matches[index as usize] = true;
                    }
                }
                if !left_only {
                    out(projected_batch(
                        &params.output_schema,
                        result.num_rows,
                        params.output_projection.as_ref(),
                        probe_width,
                        Some(params.build_schema.len()),
                        |i| result.columns[i].clone(),
                        |i| result.columns[probe_width + 1 + i].clone(),
                    )?)?;
                }
                Ok(())
            })?;
            if let Some(writer) = next.as_mut() {
                let bits = Vector::Flat(FlatVector::Boolean {
                    values: Bitmap::from_bools(&matches),
                    len: n,
                    nulls: None,
                });
                let b = RowVector::new(flag_schema.clone(), vec![Arc::new(bits)])
                    .map_err(ExecError::from_vector)?;
                params
                    .metrics
                    .add_spilled_bytes(writer.write_batch(&b).map_err(ExecError::from_io)?);
            } else if track {
                emit_probe_outcome(&p, &matches, params, out)?;
            }
        }
        flags = next
            .map(|w| w.finish().map_err(ExecError::from_io))
            .transpose()?;
        built = true;
        params.emit_unmatched(&table, out)?;
    }
    // Trailing empty build batches leave the last chunk's flags pending, and an
    // empty build never probes at all; settle every probe row either way.
    if track && (flags.is_some() || !built) {
        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?;
            let matches = match &flags {
                Some(previous) => {
                    let stored = previous.read_batch(pi).map_err(ExecError::from_io)?;
                    let FlatVector::Boolean { values, .. } = stored.column(0).to_flat() else {
                        unreachable!()
                    };
                    (0..p.num_rows).map(|i| values.is_set(i)).collect()
                }
                None => vec![false; p.num_rows],
            };
            emit_probe_outcome(&p, &matches, params, out)?;
        }
    }
    Ok(())
}

/// Copies build rows from `cursor` into compact batches charged to `charge`, up to
/// `row_limit` rows and `budget` bytes after the first batch. A frame is decoded
/// under its own transient charge, so rows left for a later chunk never pin its
/// buffers. `rows` also counts a batch whose charge failed.
fn pack_build_chunk(
    build: &dyn SpillFileReader,
    params: &GraceJoinParams<'_>,
    cursor: &mut (usize, usize),
    row_limit: usize,
    budget: usize,
    charge: &mut MemoryReservation,
    rows: &mut usize,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut pieces = Vec::new();
    let mut bytes = 0usize;
    while *rows < row_limit && cursor.0 < build.num_batches() {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        let (frame, offset) = *cursor;
        let batch = build.read_batch(frame).map_err(ExecError::from_io)?;
        let len = batch.num_rows;
        if len == 0 {
            *cursor = (frame + 1, 0);
            continue;
        }
        let mut decode = MemoryReservation::new(params.memory_pool.clone(), "GraceChunkDecode");
        if let Err(err) = decode.try_grow(batch.approx_memory_bytes()) {
            if err.code == ErrorCode::MemoryLimitExceeded && !pieces.is_empty() {
                break;
            }
            return Err(err);
        }
        let take = (len - offset).min(row_limit - *rows);
        let piece = if take == len {
            batch
        } else {
            batch.take(&(offset as u32..(offset + take) as u32).collect::<Vec<_>>())
        };
        let size = piece.approx_memory_bytes();
        if !pieces.is_empty() && bytes.saturating_add(size) > budget {
            break;
        }
        let charge_res = if take == len {
            charge.take_charge(&mut decode, size)
        } else {
            charge.try_grow(size)
        };
        if let Err(err) = charge_res {
            if err.code == ErrorCode::MemoryLimitExceeded && !pieces.is_empty() {
                break;
            }
            *rows += take;
            return Err(err);
        }
        *rows += take;
        bytes = bytes.saturating_add(size);
        *cursor = if offset + take == len {
            (frame + 1, 0)
        } else {
            (frame, offset + take)
        };
        pieces.push(piece);
    }
    Ok(pieces)
}

/// Emits the probe rows whose final match state selects them: matched rows for a
/// semi join, unmatched rows (padded with NULL build columns) otherwise.
fn emit_probe_outcome(
    p: &RowVector,
    matches: &[bool],
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let left_only = matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
    let rows: Vec<_> = matches
        .iter()
        .enumerate()
        .filter(|(_, m)| **m == (params.join_type == JoinType::LeftSemi))
        .map(|(i, _)| i as u32)
        .collect();
    if rows.is_empty() {
        return Ok(());
    }
    let selected = p.take(&rows);
    out(projected_batch(
        &params.output_schema,
        rows.len(),
        params.output_projection.as_ref(),
        params.probe_schema.len(),
        (!left_only).then_some(params.build_schema.len()),
        |i| selected.columns[i].clone(),
        |i| {
            Arc::new(Vector::new_null(
                params.build_schema.field(i).data_type.clone(),
                rows.len(),
            ))
        },
    )?)
}

#[cfg(test)]
mod arbitration_tests {
    use goose_ir::ScalarValue;

    use super::*;
    use crate::spill_arbiter::SpillConsumer;

    #[test]
    fn grace_rejects_publication_and_new_input_after_partial_spill_failure() {
        for cancel in [false, true] {
            let pool = MemoryPool::new(16 << 20);
            let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
            let collector = Arc::new(GraceBuildCollector::new(
                vec![goose_ir::col("k")],
                runtime.clone(),
                OperatorMetrics::new_arc(),
                Some(pool.clone()),
                1,
                1,
            ));
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
            let make = |key| {
                RowVector::new(
                    schema.clone(),
                    vec![Arc::new(Vector::new_constant(ScalarValue::Int64(key), 128))],
                )
                .unwrap()
            };
            collector.ingest_batch(make(1)).unwrap();
            collector.ingest_batch(make(2)).unwrap();
            let writing = std::sync::Barrier::new(2);
            let resume = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    let check = || {
                        if runtime.bytes_spilled() == 0 {
                            return Ok(());
                        }
                        writing.wait();
                        resume.wait();
                        if cancel {
                            exn::bail!(ExecError::cancelled("cancelled during eviction"))
                        }
                        Ok(())
                    };
                    // A zero-byte budget injects an error after the first real write.
                    let mut work = SpillWork::new(if cancel { u64::MAX } else { 0 }, &check);
                    collector.spill(&mut work).unwrap_err().code
                });
                writing.wait();
                // The forced write is paused with its partition locked. A batch for a
                // different writer must complete before the failing write resumes.
                let partition = |key| {
                    partition_batch_by_exprs(
                        &make(key),
                        (
                            collector.writers.keys(&make(key)),
                            &collector.writers.key_exprs,
                        ),
                        collector.writers.seed,
                        None,
                        collector.writers.writers.len(),
                    )
                    .unwrap()
                    .iter()
                    .position(|bucket| !bucket.is_empty())
                    .unwrap()
                };
                let first = partition(1);
                let other = (3..1024).find(|&k| partition(k) != first).unwrap();
                let ingested = collector.ingest_batch(make(other));
                resume.wait();
                ingested.unwrap();
                let expected = if cancel {
                    ErrorCode::Cancelled
                } else {
                    ErrorCode::MemoryLimitExceeded
                };
                assert_eq!(worker.join().unwrap(), expected);
                let mut work = SpillWork::new(u64::MAX, &|| Ok(()));
                assert_eq!(collector.spill(&mut work).unwrap_err().code, expected);
                assert_eq!(collector.ingest_batch(make(4)).unwrap_err().code, expected);
            });
            let result = Arc::into_inner(collector).unwrap().into_outcome();
            assert!(result.is_err());
            assert!(runtime.bytes_spilled() > 0);
        }
    }

    #[test]
    fn grace_evicts_unique_input_preserving_shared_columns_and_all_rows() {
        let pool = MemoryPool::new(32 << 20);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let collector = Arc::new(GraceBuildCollector::new(
            vec![goose_ir::col("k")],
            runtime.clone(),
            OperatorMetrics::new_arc(),
            Some(pool.clone()),
            1,
            1,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch_rows = 32768;
        let keys: Vec<_> = (0..batch_rows).map(ScalarValue::Int64).collect();
        let new_batch = || {
            RowVector::new(
                schema.clone(),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
                )],
            )
            .unwrap()
        };
        let outside = new_batch();
        collector.ingest_batch(outside.clone()).unwrap();
        assert!(collector.reclaimable_bytes() < 1024);
        for _ in 0..12 {
            collector.ingest_batch(new_batch()).unwrap();
        }
        assert!(collector.reclaimable_bytes() >= (12 * batch_rows * 8) as usize);
        let registration = pool.spill_arbiter.register(&collector);
        let needed = pool.available_bytes() + 1;
        pool.spill_arbiter
            .retry(
                || {
                    let mut lease = MemoryReservation::new(Some(pool.clone()), "Replay");
                    lease.try_grow(needed)
                },
                || Ok(()),
            )
            .unwrap();
        drop(registration);
        let GraceBuildOutcome::Spilled(parts) =
            Arc::into_inner(collector).unwrap().into_outcome().unwrap()
        else {
            panic!("pressure must spill the real collector")
        };
        let mut counts = vec![0; batch_rows as usize];
        for reader in parts.into_iter().flatten() {
            for index in 0..reader.num_batches() {
                let batch = reader.read_batch(index).unwrap();
                for row in 0..batch.active_rows() {
                    let ScalarValue::Int64(key) = batch.column(0).get_scalar(row) else {
                        panic!("expected integer key")
                    };
                    counts[key as usize] += 1;
                }
            }
        }
        assert!(counts.into_iter().all(|occurrences| occurrences == 13));
        assert_eq!(outside.get_row(17), [ScalarValue::Int64(17)]);
    }

    fn int_batch(schema: &Arc<Schema>, keys: impl Iterator<Item = i64>) -> RowVector {
        let keys: Vec<_> = keys.map(ScalarValue::Int64).collect();
        RowVector::new(
            schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
            )],
        )
        .unwrap()
    }

    #[test]
    fn grace_waits_only_for_the_unpublished_slice() {
        let pool = MemoryPool::new(4096);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let writers = GracePartitionWriters::new(
            "retry",
            vec![goose_ir::col("k")],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            0,
            4,
        )
        .with_memory_pool(Some(pool.clone()));
        let batch = int_batch(&schema, 0..2);
        writers.keys(&batch).prepare(&writers.key_exprs).unwrap();
        let mut loan = MemoryReservation::new(Some(pool.clone()), "drain");
        loan.try_grow(pool.available_bytes() - writers.min_slice_scratch())
            .unwrap();
        let loan = std::cell::RefCell::new(loan);
        let checks = std::cell::Cell::new(0);
        let check = || {
            checks.set(checks.get() + 1);
            if checks.get() == 2 {
                // The first one-row slice has been published. Hold the rest
                // of the pool until the writer actually waits for the drain.
                loan.borrow_mut().try_grow(pool.available_bytes())?;
            }
            Ok(())
        };
        let wait = || {
            assert_eq!(writers.first_partition.load(Ordering::Relaxed), 1);
            loan.borrow_mut().clear();
            Ok(())
        };
        let mut scratch = MemoryReservation::new(Some(pool.clone()), "scratch");
        writers
            .write_partitions(batch, None, &check, &mut scratch, Some(&wait))
            .unwrap();
        assert_eq!(checks.get(), 3);
        let parts = writers.finish_counted().unwrap();
        assert_eq!(parts.iter().map(|(_, n)| n).sum::<usize>(), 2);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn grace_drain_permits_progress_with_two_writers_and_3200_bytes() {
        let pool = MemoryPool::new(64 << 10);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let writers = GracePartitionWriters::new(
            "parallel",
            vec![goose_ir::col("k")],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            0,
            4,
        )
        .with_memory_pool(Some(pool.clone()))
        .with_drivers(2);
        let permit = || {
            let mut p = MemoryReservation::new(Some(pool.clone()), "drain");
            p.try_grow(writers.min_slice_scratch()).unwrap();
            p
        };
        let batch = |key| {
            RowVector::new(
                schema.clone(),
                vec![Arc::new(Vector::new_constant(ScalarValue::Int64(key), 256))],
            )
            .unwrap()
        };
        let partition = |key| {
            let input = batch(key);
            partition_batch_by_exprs(
                &input,
                (writers.keys(&input), &writers.key_exprs),
                0,
                None,
                4,
            )
            .unwrap()
            .iter()
            .position(|rows| !rows.is_empty())
            .unwrap()
        };
        let first = partition(0);
        let other = (1..1024).find(|&k| partition(k) != first).unwrap();
        let mut retained = MemoryReservation::new(Some(pool.clone()), "buffered input");
        retained.try_grow(pool.available_bytes() - 3200).unwrap();
        let (mut a, mut b) = (permit(), permit());
        // Pause A in its first frame write while its scratch and partition
        // lock are live. B must be able to finish on another partition.
        let (started, paused) = std::sync::mpsc::channel();
        let (resume, release) = std::sync::mpsc::channel();
        let timeout = std::time::Duration::from_secs(5);
        std::thread::scope(|scope| {
            let writer = &writers;
            let permit = &mut a;
            let first_batch = batch(0);
            let driver = scope.spawn(move || {
                let once = std::cell::Cell::new(false);
                let pause = || {
                    if !once.replace(true) {
                        started.send(()).unwrap();
                        release.recv_timeout(timeout).unwrap();
                    }
                    Ok(())
                };
                let mut work = SpillWork::new(u64::MAX, &pause);
                writer.write_partitions(first_batch, Some(&mut work), &|| Ok(()), permit, None)
            });
            paused.recv_timeout(timeout).unwrap();
            let result = writers.write_batch_with_budget(batch(other), &|| Ok(()), &mut b);
            resume.send(()).unwrap();
            result.unwrap();
            driver.join().unwrap().unwrap();
        });
        assert_eq!(a.bytes(), writers.min_slice_scratch());
        assert_eq!(b.bytes(), writers.min_slice_scratch());
        drop((a, b, retained));
        let parts = writers.finish_counted().unwrap();
        assert_eq!(parts.iter().map(|(_, n)| n).sum::<usize>(), 512);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn computed_spill_retries_an_unpublished_singleton_after_pressure() {
        let pool = MemoryPool::new(1 << 20);
        let collector = GraceBuildCollector::new(
            vec![goose_ir::scalar_fn(
                goose_ir::ScalarFunc::Repeat,
                vec![goose_ir::col("s"), goose_ir::lit(409600_i64)],
            )],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            Some(pool.clone()),
            2,
            2,
        );
        let mut work = SpillWork::new(u64::MAX, &|| Ok(()));
        collector.spill(&mut work).unwrap();
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".into())]).unwrap(),
            )],
        )
        .unwrap();
        let mut loan = MemoryReservation::new(Some(pool.clone()), "sibling evaluation");
        loan.try_grow(409600).unwrap();
        let loan = std::cell::RefCell::new(loan);
        let started = std::cell::Cell::new(false);
        collector
            .ingest_batch_checking(batch, 0, &|| {
                if started.replace(true) {
                    loan.borrow_mut().clear();
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(collector.writers.first_partition.load(Ordering::Relaxed), 1);
        drop(collector.into_outcome().unwrap());
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn publication_error_restores_prepaid_scratch_without_retrying() {
        let pool = MemoryPool::new(1 << 20);
        let writers = GracePartitionWriters::new(
            "publication",
            vec![goose_ir::lit(1_i64)],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            0,
            4,
        )
        .with_memory_pool(Some(pool));
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let mut scratch = MemoryReservation::new(writers.pool.clone(), "worker permit");
        scratch.try_grow(writers.min_slice_scratch()).unwrap();
        let mut work = SpillWork::new(0, &|| Ok(()));
        let error = writers
            .write_partitions(
                int_batch(&schema, 0..1024),
                Some(&mut work),
                &|| Ok(()),
                &mut scratch,
                None,
            )
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::MemoryLimitExceeded);
        assert_eq!(scratch.bytes(), writers.min_slice_scratch());
        assert_eq!(writers.first_partition.load(Ordering::Relaxed), 1);
        assert!(writers.publishing_scratch.try_write().is_some());
    }

    #[test]
    fn computed_retry_waits_for_published_bucket_storage() {
        let pool = MemoryPool::new(1 << 20);
        let collector = GraceBuildCollector::new(
            vec![goose_ir::scalar_fn(
                goose_ir::ScalarFunc::Repeat,
                vec![goose_ir::col("s"), goose_ir::col("n")],
            )],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            Some(pool.clone()),
            2,
            2,
        );
        collector
            .spill(&mut SpillWork::new(u64::MAX, &|| Ok(())))
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let batch = |rows, count| {
            let mut strings = goose_vector::StringViewBuilder::with_capacity(rows);
            for _ in 0..rows {
                strings.append_str("a");
            }
            RowVector::new(
                schema.clone(),
                vec![
                    Arc::new(Vector::Flat(strings.finish())),
                    Arc::new(Vector::new_constant(ScalarValue::Int64(count), rows)),
                ],
            )
            .unwrap()
        };
        let first = batch(20_000, 1);
        let second = batch(1, 409_600);
        let writers = &collector.writers;
        assert_eq!(writers.writers.len(), 4);
        writers.keys(&first).prepare(&writers.key_exprs).unwrap();
        let compiled = pool.reserved_bytes();
        let (started, paused) = std::sync::mpsc::channel();
        let (resume, release) = std::sync::mpsc::channel();
        let timeout = std::time::Duration::from_secs(10);
        std::thread::scope(|scope| {
            let build = &collector;
            let a = scope.spawn(move || {
                let pause = || {
                    started.send(()).unwrap();
                    release.recv_timeout(timeout).unwrap();
                    Ok(())
                };
                let mut work = SpillWork::new(u64::MAX, &pause);
                build.write_spilled_batch(first, Some(&mut work), &|| Ok(()), None)
            });
            paused.recv_timeout(timeout).unwrap();
            assert!(writers.computed_retry_gate.try_write().is_some());
            assert!(writers.publishing_scratch.try_write().is_none());
            let buckets = 20_000 * size_of::<u32>() + 4 * size_of::<Vec<u32>>();
            assert_eq!(pool.reserved_bytes(), compiled + buckets);
            // The singleton fits with the other input resident, but only once
            // the first writer returns its bucket storage.
            let mut input = MemoryReservation::new(Some(pool.clone()), "other input");
            input.try_grow(180 << 10).unwrap();
            let b = scope.spawn(|| collector.ingest_batch(second));
            let start = Instant::now();
            while !writers.computed_retry_gate.is_locked_exclusive() {
                assert!(!b.is_finished() && start.elapsed() < timeout);
                std::thread::yield_now();
            }
            resume.send(()).unwrap();
            a.join().unwrap().unwrap();
            b.join().unwrap().unwrap();
        });
        assert_eq!(writers.first_partition.load(Ordering::Relaxed), 2);
        let GraceBuildOutcome::Spilled(parts) = collector.into_outcome().unwrap() else {
            panic!("expected spilled build");
        };
        let rows = parts
            .into_iter()
            .flatten()
            .map(|reader| {
                (0..reader.num_batches())
                    .map(|i| reader.read_batch(i).unwrap().num_rows)
                    .sum::<usize>()
            })
            .sum::<usize>();
        assert_eq!(rows, 20_001);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn grace_dictionary_hash_table_is_optional_and_scoped() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let column = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            values: int_batch(&schema, 0..4).column(0).clone(),
            indices: goose_vector::AlignedBuffer::from_fn(64, |i| (i % 4) as u32),
            nulls: None,
        }));
        let batch = RowVector::new(schema.clone(), vec![column]).unwrap();
        let keys = [goose_ir::col("k")];
        let programs = KeyPrograms::new(&keys, &schema);
        let partition =
            || partition_batch_by_exprs(&batch, (&programs, &keys), 0, None, 4).unwrap();
        let expected = partition();
        let bytes = 4 * size_of::<u64>();
        for limit in [bytes - 1, bytes] {
            let pool = MemoryPool::new(limit);
            let _scope = pool.enter_eval_memory_scope();
            assert_eq!(partition(), expected);
            assert_eq!(pool.peak_bytes(), if limit == bytes { bytes } else { 0 });
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }

    #[test]
    fn grace_hashes_nested_dictionary_with_only_the_prepaid_permit() {
        let pool = MemoryPool::new(3 << 20);
        let collector = GraceBuildCollector::new(
            vec![goose_ir::col("s")],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            Some(pool.clone()),
            1,
            2,
        );
        let dict = |values| {
            Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                values,
                indices: goose_vector::AlignedBuffer::new_filled(0, 1),
                nulls: None,
            }))
        };
        let payload = Arc::new(Vector::new_constant(
            ScalarValue::Utf8("a".repeat(2 << 20)),
            1,
        ));
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
            vec![dict(dict(payload))],
        )
        .unwrap();
        collector.ingest_batch(batch).unwrap();
        let mut hold = MemoryReservation::new(Some(pool.clone()), "other input");
        hold.try_grow(pool.available_bytes()).unwrap();
        let mut work = SpillWork::new(u64::MAX, &|| Ok(()));
        assert!(collector.spill(&mut work).unwrap() > 0);
        drop(hold);
        let GraceBuildOutcome::Spilled(parts) = collector.into_outcome().unwrap() else {
            panic!("expected a buffered drain");
        };
        assert_eq!(
            parts
                .iter()
                .flatten()
                .map(|p| p.num_batches())
                .sum::<usize>(),
            1
        );
        assert_eq!(pool.peak_bytes(), pool.limit_bytes());
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn grace_buffered_drain_has_prepaid_broadcast_indices() {
        let pool = MemoryPool::new(4096);
        let collector = GraceBuildCollector::new(
            vec![goose_ir::col("k")],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            Some(pool.clone()),
            1,
            1,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let batch = RowVector::new(
            schema,
            vec![
                Arc::new(Vector::new_constant(ScalarValue::Int64(1), 2)),
                Arc::new(Vector::new_constant(ScalarValue::Utf8("abc".into()), 2)),
            ],
        )
        .unwrap();
        collector.ingest_batch(batch).unwrap();
        let mut hold = MemoryReservation::new(Some(pool.clone()), "other input");
        hold.try_grow(pool.available_bytes()).unwrap();
        let mut work = SpillWork::new(u64::MAX, &|| Ok(()));
        assert!(collector.spill(&mut work).unwrap() > 0);
        drop(hold);
        drop(collector.into_outcome().unwrap());
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn grace_hash_and_bucket_scratch_force_bounded_slices() {
        let pool = MemoryPool::new(1 << 20);
        let writers = GracePartitionWriters::new(
            "bounded",
            vec![goose_ir::lit(7_i64)],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            0,
            4,
        )
        .with_memory_pool(Some(pool.clone()));
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let n = 1_000_000;
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(1), n))],
        )
        .unwrap();
        writers.write_batch(batch).unwrap();
        let parts = writers.finish_counted().unwrap();
        assert_eq!(parts.iter().map(|(_, rows)| rows).sum::<usize>(), n);
        // One writer can use one third of the original headroom, rounded
        // down to a whole row. The rest remains available for the pipeline.
        assert!(pool.peak_bytes() >= pool.limit_bytes() / 3 - size_of::<u64>() - size_of::<u32>());
        assert!(pool.peak_bytes() < pool.limit_bytes() / 2);
        assert!(
            parts
                .into_iter()
                .filter_map(|(r, _)| r)
                .any(|r| r.num_batches() > 1)
        );
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn grace_validation_retries_broadcast_indices_and_checks_cancellation() {
        let n = 16384;
        let pool = MemoryPool::new(24 << 10);
        let key = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::Repeat,
            vec![goose_ir::col("s"), goose_ir::lit(1_i64)],
        );
        let writers = GracePartitionWriters::new(
            "validate",
            vec![key.clone()],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            0,
            4,
        )
        .with_memory_pool(Some(pool.clone()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("unused", DataType::Utf8, false),
        ]));
        let batch = RowVector::new(
            schema,
            vec![
                Arc::new(
                    Vector::from_scalars(&DataType::Utf8, &vec![ScalarValue::Utf8("a".into()); n])
                        .unwrap(),
                ),
                Arc::new(Vector::new_constant(ScalarValue::Utf8("v".into()), n)),
            ],
        )
        .unwrap();
        let attempts = std::cell::Cell::new(0);
        writers
            .validate_key(&batch, 0, &key, &|| {
                attempts.set(attempts.get() + 1);
                Ok(())
            })
            .unwrap();
        assert!(attempts.get() > 2);
        for parent in [false, true] {
            let worker = AtomicBool::new(false);
            let job = AtomicBool::new(false);
            let check = || {
                check_cancelled(Some(&worker), Some(&job))?;
                if parent { &job } else { &worker }.store(true, Ordering::Relaxed);
                Ok(())
            };
            assert_eq!(
                writers
                    .validate_key(&batch, 0, &key, &check)
                    .unwrap_err()
                    .code,
                ErrorCode::Cancelled
            );
            worker.store(false, Ordering::Relaxed);
            job.store(false, Ordering::Relaxed);
            assert_eq!(
                writers
                    .write_batch_checking(batch.clone(), &check)
                    .unwrap_err()
                    .code,
                ErrorCode::Cancelled
            );
        }
        drop(writers);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn grace_preserves_key_order_across_buffered_batches() {
        use goose_ir::col;
        let schema = Arc::new(Schema::new(vec![
            Field::new("c", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
        ]));
        let collector = GraceBuildCollector::new(
            vec![
                goose_ir::cast(col("c"), DataType::Int64),
                goose_ir::binary(goose_ir::lit(1_i64), goose_ir::BinaryOp::IntDiv, col("d")),
                col("k"),
            ],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            Some(MemoryPool::new(1 << 20)),
            1,
            1,
        );
        for (c, d, k) in [("1", 0, 1), ("bad", 1, 2)] {
            let columns = [
                ScalarValue::Utf8(c.into()),
                ScalarValue::Int64(d),
                ScalarValue::Int64(k),
            ]
            .map(|value| Arc::new(Vector::new_constant(value, 1)));
            collector
                .ingest_batch(RowVector::new(schema.clone(), columns.into()).unwrap())
                .unwrap();
        }
        let err = collector
            .spill_buffered(None, None, &|| Ok(()))
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch);
    }

    #[test]
    fn grace_slices_computed_keys_while_draining_full_collector() {
        let pool = MemoryPool::new(224 << 10);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let collector = GraceBuildCollector::new(
            vec![goose_ir::cast(goose_ir::col("k"), DataType::Utf8)],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            Some(pool.clone()),
            1,
            1,
        );
        for start in [0, 8192, 16384, 24576] {
            collector
                .ingest_batch(int_batch(&schema, start..start + 8192))
                .unwrap();
        }
        let GraceBuildOutcome::Spilled(parts) = collector.into_outcome().unwrap() else {
            panic!("expected spill");
        };
        let mut rows = 0;
        for part in parts.into_iter().flatten() {
            for i in 0..part.num_batches() {
                rows += part.read_batch(i).unwrap().num_rows;
            }
        }
        assert_eq!(rows, 32768);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn grace_validation_precedes_later_keys_and_matcher_admission() {
        use goose_ir::BinaryOp;
        use goose_ir::ScalarFunc;
        use goose_ir::binary;
        use goose_ir::cast;
        use goose_ir::col;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let n = 4096;
        let schema = Arc::new(Schema::new(vec![
            Field::new("c", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
        ]));
        let mut text = vec![ScalarValue::Utf8("1".into()); n];
        text[n - 1] = ScalarValue::Utf8("bad".into());
        let batch = RowVector::new(
            schema,
            vec![
                Arc::new(Vector::from_scalars(&DataType::Utf8, &text).unwrap()),
                Arc::new(Vector::new_constant(ScalarValue::Int64(0), n)),
            ],
        )
        .unwrap();
        let collector = |keys: Vec<Expr>| {
            GraceBuildCollector::new(
                keys,
                Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
                OperatorMetrics::new_arc(),
                Some(MemoryPool::new(1 << 20)),
                1,
                1,
            )
        };
        let div = binary(lit(1_i64), BinaryOp::IntDiv, col("d"));
        let keys = vec![
            scalar_fn(ScalarFunc::Repeat, vec![col("c"), lit(1024_i64)]),
            cast(col("c"), DataType::Int64),
            div.clone(),
        ];
        assert_eq!(
            collector(keys)
                .writers
                .write_batch(batch.clone())
                .unwrap_err()
                .code,
            ErrorCode::TypeMismatch
        );
        let keys = vec![
            div,
            scalar_fn(ScalarFunc::RegexpMatches, vec![col("c"), lit("[ab]{10}")]),
        ];
        let collector = collector(keys);
        collector.ingest_batch(batch).unwrap();
        assert_eq!(
            collector
                .spill_buffered(None, None, &|| Ok(()))
                .unwrap_err()
                .code,
            ErrorCode::DivisionByZero
        );
    }

    #[test]
    fn grace_admits_matchers_before_buffering_and_meters_build_keys() {
        let pool = MemoryPool::new(128 << 10);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let key = Expr::InList {
            expr: Box::new(goose_ir::col("k")),
            list: (0..128_i64).map(goose_ir::lit).collect(),
            negated: false,
        };
        let collector = GraceBuildCollector::new(
            vec![key],
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir())),
            OperatorMetrics::new_arc(),
            Some(pool.clone()),
            1,
            1,
        );
        collector.ingest_batch(int_batch(&schema, 0..8192)).unwrap();
        assert!(collector.writers.compiled.get().is_some());
        collector
            .ingest_batch(int_batch(&schema, 8192..16384))
            .unwrap();
        assert!(matches!(
            collector.into_outcome().unwrap(),
            GraceBuildOutcome::Spilled(_)
        ));
        assert_eq!(pool.reserved_bytes(), 0);

        let key = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::Repeat,
            vec![goose_ir::lit("x"), goose_ir::col("k")],
        );
        let result = HashJoinTable::build_with_drivers_and_pool(
            vec![int_batch(&schema, 65536..65664)],
            schema,
            &[key],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
            2,
            Some(pool.clone()),
            &[false],
        );
        assert_eq!(result.err().unwrap().code, ErrorCode::MemoryLimitExceeded);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn computed_join_keys_and_guarded_residual_survive_spill() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;
        use goose_ir::col;
        use goose_ir::lit;

        use crate::expr_eval::eval_expr;
        use crate::expr_eval::eval_filter;

        let input = |name| {
            let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
            int_batch(&schema, 0..4).with_selection(goose_vector::SelectivityVector::from_bitmap(
                goose_vector::Bitmap::from_bools(&[true, true, false, true]),
            ))
        };
        let probe = input("p");
        let build = input("b");
        let key = |name| binary(col(name), BinaryOp::Add, lit(1_i64));
        let filter = binary(
            binary(col("p"), BinaryOp::NotEq, lit(0_i64)),
            BinaryOp::And,
            binary(
                binary(lit(6_i64), BinaryOp::IntDiv, col("p")),
                BinaryOp::Gt,
                col("b"),
            ),
        );
        let output = Arc::new(probe.schema.merge(&build.schema));
        let candidates = RowVector::new(
            output.clone(),
            vec![probe.column(0).clone(), build.column(0).clone()],
        )
        .unwrap()
        .with_selection(probe.selection.clone().unwrap());
        let selected = eval_filter(&filter, &candidates).unwrap();
        let left = eval_expr(&key("p"), &probe).unwrap();
        let right = eval_expr(&key("b"), &build).unwrap();
        let expected = candidates.take(
            &selected
                .iter_selected()
                .filter(|&i| left.get_scalar(i) == right.get_scalar(i))
                .map(|i| i as u32)
                .collect::<Vec<_>>(),
        );
        let metrics = OperatorMetrics::new_arc();
        let table = HashJoinTable::build(
            vec![build.clone()],
            build.schema.clone(),
            &[key("b")],
            JoinType::Inner,
            None,
            metrics.clone(),
        )
        .unwrap();
        assert_eq!(
            table
                .probe(&probe, &[key("p")], Some(&filter), &output, None)
                .unwrap()
                .unwrap(),
            expected
        );
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let spill = |batch, expr| {
            let writers = GracePartitionWriters::new(
                "keys",
                vec![expr],
                runtime.clone(),
                metrics.clone(),
                0,
                4,
            );
            writers.write_batch(batch).unwrap();
            writers.finish().unwrap()
        };
        let source = GraceSource {
            partitions: vec![],
            join_type: JoinType::Inner,
            probe_schema: probe.schema.clone(),
            build_schema: build.schema.clone(),
            output_schema: output,
            probe_keys: vec![key("p")].into(),
            build_keys: vec![key("b")].into(),
            null_equals_null: vec![false],
            residual_filter: Some(filter),
            output_projection: None,
            metrics: metrics.clone(),
            spill_runtime: runtime.clone(),
        };
        let params = GraceJoinParams {
            plan: &source,
            batch_size: 1,
            drivers: 1,
            memory_pool: None,
            cancelled: None,
            parent_cancelled: None,
            fast_paths: &FastPathSwitches::default(),
        };
        let mut rows = vec![];
        for (b, p) in spill(build, key("b"))
            .into_iter()
            .zip(spill(probe, key("p")))
        {
            execute_single_partition(b, p, 0, false, &params, &mut |batch| {
                rows.push(batch);
                Ok(())
            })
            .unwrap();
        }
        assert_eq!(rows, [expected]);
    }

    #[test]
    fn radix_slices_coalesce_into_frames_and_release_their_staging_charge() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batches = 16;
        let rows = 4096;
        for (limit, max_frames) in [(256 << 20, 1), (1 << 20, batches - 1)] {
            let pool = MemoryPool::new(limit);
            let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
            let writers = GracePartitionWriters::new(
                "coalesce",
                vec![goose_ir::col("k")],
                runtime,
                OperatorMetrics::new_arc(),
                0,
                64,
            )
            .with_memory_pool(Some(pool.clone()));
            for b in 0..batches {
                let start = (b * rows) as i64;
                writers
                    .write_batch(int_batch(&schema, start..start + rows as i64))
                    .unwrap();
            }
            assert!(
                pool.reserved_bytes() > 0,
                "slices must be staged and charged"
            );
            let readers = writers.finish().unwrap();
            assert_eq!(pool.reserved_bytes(), 0);
            let mut seen = vec![false; batches * rows];
            for reader in readers.iter().flatten() {
                // Each partition receives about 64 rows of every batch. Without
                // staging it would hold one frame per batch.
                assert!(
                    reader.num_batches() <= max_frames,
                    "{} frames under a {limit}-byte pool",
                    reader.num_batches()
                );
                for index in 0..reader.num_batches() {
                    let batch = reader.read_batch(index).unwrap();
                    for row in 0..batch.num_rows {
                        let ScalarValue::Int64(key) = batch.column(0).get_scalar(row) else {
                            panic!("expected integer key")
                        };
                        assert!(!std::mem::replace(&mut seen[key as usize], true));
                    }
                }
            }
            assert!(seen.into_iter().all(|row| row));
        }
    }

    #[test]
    fn chunked_join_packs_build_frames_into_few_probe_passes() {
        let probe_schema = Arc::new(Schema::new(vec![Field::new("pk", DataType::Int64, false)]));
        let build_schema = Arc::new(Schema::new(vec![Field::new("bk", DataType::Int64, true)]));
        let runtime: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let write = |schema: &Arc<Schema>, frames: i64, rows: i64| {
            let mut writer = runtime.create_spill_file("chunked_join_test").unwrap();
            for frame in 0..frames {
                writer
                    .write_batch(&int_batch(schema, frame * rows..(frame + 1) * rows))
                    .unwrap();
            }
            writer.finish().unwrap()
        };
        // 200 frames of 8 build rows, as a recursive split of a hot partition leaves them.
        let build = write(&build_schema, 200, 8);
        let probe = write(&probe_schema, 4, 1000);
        for pool in [None, Some(MemoryPool::new(64 << 20))] {
            let metrics = OperatorMetrics::new_arc();
            let source = GraceSource {
                partitions: Vec::new(),
                join_type: JoinType::Left,
                probe_schema: probe_schema.clone(),
                build_schema: build_schema.clone(),
                output_schema: Arc::new(probe_schema.merge(&build_schema)),
                probe_keys: vec![goose_ir::col("pk")].into(),
                build_keys: vec![goose_ir::col("bk")].into(),
                null_equals_null: vec![false],
                residual_filter: None,
                output_projection: None,
                metrics: metrics.clone(),
                spill_runtime: runtime.clone(),
            };
            let params = GraceJoinParams {
                plan: &source,
                batch_size: 1024,
                drivers: 1,
                memory_pool: pool.clone(),
                cancelled: None,
                parent_cancelled: None,
                fast_paths: &FastPathSwitches::default(),
            };
            let (mut rows, mut matched) = (0, 0);
            chunked_join(&*build, &*probe, &params, &mut |batch| {
                rows += batch.active_rows();
                for row in batch.active_indices() {
                    if let ScalarValue::Int64(key) = batch.column(1).get_scalar(row) {
                        assert_eq!(batch.column(0).get_scalar(row), ScalarValue::Int64(key));
                        matched += 1;
                    }
                }
                Ok(())
            })
            .unwrap();
            assert_eq!((rows, matched), (4000, 1600));
            // One table covers every frame, so no pass carries probe matches to a next one.
            assert_eq!(metrics.spill_files.load(Ordering::Relaxed), 0);
            if let Some(pool) = pool {
                assert_eq!(pool.reserved_bytes(), 0);
            }
        }
    }

    #[test]
    fn chunked_join_copies_rows_of_a_build_frame_larger_than_the_pool_headroom() {
        // One hot key with wide payloads: the spilled frame decodes into one shared slab.
        const ROWS: usize = 2048;
        let probe_schema = Arc::new(Schema::new(vec![Field::new("pk", DataType::Int64, false)]));
        let build_schema = Arc::new(Schema::new(
            (0..16)
                .map(|i| Field::new(format!("b{i}"), DataType::Int64, false))
                .collect(),
        ));
        let runtime: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let spill = |batch: RowVector| {
            let mut writer = runtime.create_spill_file("chunked_join_test").unwrap();
            writer.write_batch(&batch).unwrap();
            writer.finish().unwrap()
        };
        let columns = (0..16)
            .map(|c| {
                int_batch(
                    &probe_schema,
                    (0..ROWS as i64).map(|r| if c == 0 { 1 } else { r }),
                )
            })
            .map(|batch| batch.column(0).clone())
            .collect();
        let build = spill(RowVector::new(build_schema.clone(), columns).unwrap());
        let probe = spill(int_batch(&probe_schema, [1, 2, 1].into_iter()));
        // A one-row slice of the decoded frame still charges its whole slab, so only
        // compact copies of the frame's rows fit beside the decoded frame.
        let frame = build.read_batch(0).unwrap();
        let limit = frame.approx_memory_bytes() * 7 / 4;
        let pool = MemoryPool::new(1 << 30);
        HashJoinTable::build_with_drivers_and_pool(
            vec![frame.slice(0, 1)],
            build_schema.clone(),
            &[goose_ir::col("b0")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
            1,
            Some(pool.clone()),
            &[false],
        )
        .unwrap();
        assert!(pool.peak_bytes() > limit);
        drop(frame);

        let pool = MemoryPool::new(limit);
        let metrics = OperatorMetrics::new_arc();
        let source = GraceSource {
            partitions: Vec::new(),
            join_type: JoinType::Left,
            probe_schema: probe_schema.clone(),
            build_schema: build_schema.clone(),
            output_schema: Arc::new(probe_schema.merge(&build_schema)),
            probe_keys: vec![goose_ir::col("pk")].into(),
            build_keys: vec![goose_ir::col("b0")].into(),
            null_equals_null: vec![false],
            residual_filter: None,
            output_projection: None,
            metrics: metrics.clone(),
            spill_runtime: runtime.clone(),
        };
        let params = GraceJoinParams {
            plan: &source,
            batch_size: 1024,
            drivers: 1,
            memory_pool: Some(pool.clone()),
            cancelled: None,
            parent_cancelled: None,
            fast_paths: &FastPathSwitches::default(),
        };
        // Each probe row with key 1 meets every build row once; key 2 is unmatched.
        let mut seen = vec![0; ROWS];
        let mut unmatched = 0;
        chunked_join(&*build, &*probe, &params, &mut |batch| {
            for row in batch.active_indices() {
                match batch.column(2).get_scalar(row) {
                    ScalarValue::Int64(r) => seen[r as usize] += 1,
                    _ => unmatched += 1,
                }
            }
            Ok(())
        })
        .unwrap();
        assert!(seen.iter().all(|&n| n == 2));
        assert_eq!(unmatched, 1);
        // Halving stops at chunks that fit instead of one probe pass per build row.
        assert!(metrics.spill_files.load(Ordering::Relaxed) < 4);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn chunked_join_halves_build_chunk_to_leave_room_for_large_probe_frames() {
        const ROWS: usize = 2048;
        let key_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let wide_schema = |prefix: &str| {
            Arc::new(Schema::new(
                (0..16)
                    .map(|i| Field::new(format!("{prefix}{i}"), DataType::Int64, false))
                    .collect(),
            ))
        };
        let probe_schema = wide_schema("p");
        let build_schema = wide_schema("b");
        let runtime: Arc<dyn SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let make_wide = |schema: &Arc<Schema>, keys: Vec<i64>| {
            let mut writer = runtime
                .create_spill_file("chunked_join_probe_room")
                .unwrap();
            let cols = (0..16)
                .map(|c| {
                    int_batch(
                        &key_schema,
                        (0..keys.len()).map(|r| if c == 0 { keys[r] } else { r as i64 }),
                    )
                    .column(0)
                    .clone()
                })
                .collect();
            writer
                .write_batch(&RowVector::new(schema.clone(), cols).unwrap())
                .unwrap();
            writer.finish().unwrap()
        };
        let build = make_wide(&build_schema, vec![1; ROWS]);
        // Only row 0 matches; the other 2047 probe rows are unmatched and wide.
        let mut probe_keys = vec![2; ROWS];
        probe_keys[0] = 1;
        let probe = make_wide(&probe_schema, probe_keys);

        // Measure the full build table and probe frame so the pool fits the full
        // build table alone, but NOT the full build table plus the wide probe frame.
        let probe_frame = probe.read_batch(0).unwrap();
        let probe_bytes =
            probe_frame.approx_memory_bytes() + ROWS * (size_of::<i64>() + size_of::<bool>());
        drop(probe_frame);
        let full_build_pool = MemoryPool::new(1 << 30);
        let full_table = HashJoinTable::build_with_drivers_and_pool(
            vec![build.read_batch(0).unwrap()],
            build_schema.clone(),
            &[goose_ir::col("b0")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
            1,
            Some(full_build_pool.clone()),
            &[false],
        )
        .unwrap();
        let full_peak = full_build_pool.peak_bytes();
        let full_live = full_build_pool.reserved_bytes();
        drop(full_table);
        // Pool fits the full build peak alone, yet full_live + probe_bytes overflows it.
        let limit = (full_peak + probe_bytes / 2).min(full_live + probe_bytes - 16 * 1024);
        assert!(limit > full_peak);
        assert!(limit < full_live + probe_bytes);

        let pool = MemoryPool::new(limit);
        let metrics = OperatorMetrics::new_arc();
        let source = GraceSource {
            partitions: Vec::new(),
            join_type: JoinType::Left,
            probe_schema: probe_schema.clone(),
            build_schema: build_schema.clone(),
            output_schema: Arc::new(probe_schema.merge(&build_schema)),
            probe_keys: vec![goose_ir::col("p0")].into(),
            build_keys: vec![goose_ir::col("b0")].into(),
            null_equals_null: vec![false],
            residual_filter: None,
            output_projection: None,
            metrics: metrics.clone(),
            spill_runtime: runtime.clone(),
        };
        let params = GraceJoinParams {
            plan: &source,
            batch_size: 1024,
            drivers: 1,
            memory_pool: Some(pool.clone()),
            cancelled: None,
            parent_cancelled: None,
            fast_paths: &FastPathSwitches::default(),
        };
        let mut matched = 0usize;
        let mut unmatched = 0usize;
        chunked_join(&*build, &*probe, &params, &mut |batch| {
            for row in batch.active_indices() {
                if batch.column(16).is_null(row) {
                    unmatched += 1;
                } else {
                    matched += 1;
                }
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(matched, ROWS);
        assert_eq!(unmatched, ROWS - 1);
        assert!(metrics.spill_files.load(Ordering::Relaxed) >= 1);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
