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

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use goose_common::GlobalContext;
use goose_common::TenantTag;
use goose_types::Schema;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::SinkCommitInfo;
use goose_vector::SpillRuntime;
use goose_vector::TableSource;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::CteResults;
use super::ExecutionContext;
use super::PhysicalPlan;
use super::PipelineSinkKind;
use super::ProfileStart;
use super::RootBatches;
use super::SinkRuntime;
use super::finish_physical_profile;
use super::grouping::partial::PartialSink;
use super::grouping::partial::try_streaming_partial;
use super::result_worker::ResultProducer;
use super::result_worker::ResultWorkers;
use super::root_streams_through_pipeline;
use super::run_streaming_pipeline;
use crate::ExecutionConfig;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfile;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::MetricsSnapshot;
use crate::metrics::ProfileOperatorKind;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::charge_batch;

type ChargedBatch = (RowVector, MemoryReservation);
type PullItem = exn::Result<ChargedBatch, ExecError>;

struct PullSlotState {
    #[cfg(test)]
    before_wait: Option<mpsc::Sender<()>>,
    available: bool,
    closed: Option<ExecError>,
}

struct PullSlot {
    state: Mutex<PullSlotState>,
    cvar: Condvar,
}

impl PullSlot {
    fn new() -> Self {
        Self {
            state: Mutex::new(PullSlotState {
                #[cfg(test)]
                before_wait: None,
                available: true,
                closed: None,
            }),
            cvar: Condvar::new(),
        }
    }

    fn release(&self) {
        let mut state = self.state.lock();
        state.available = true;
        self.cvar.notify_one();
    }

    fn close(&self) {
        self.fail(ExecError::cancelled("Result stream was released"));
    }

    fn fail(&self, error: ExecError) {
        let mut state = self.state.lock();
        state.closed.get_or_insert(error);
        self.cvar.notify_all();
    }
}

struct PullSlotPermit<'a> {
    sink: &'a PhysicalPullSink,
    _gate: parking_lot::MutexGuard<'a, ()>,
    committed: bool,
}

impl Drop for PullSlotPermit<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.sink.slot.release();
        }
    }
}

impl PullSlotPermit<'_> {
    fn send(mut self, mut batch: ChargedBatch) -> exn::Result<(), ExecError> {
        if batch.0.active_rows() == 0 {
            return Ok(());
        }
        if let Some(schema) = &self.sink.schema_override {
            batch.0.schema = Arc::clone(schema);
        }
        if self.sink.cancelled.load(Ordering::Acquire) {
            return Err(ExecError::cancelled("Result stream was cancelled").into());
        }
        if let PullTarget::Output(sink) = &self.sink.target {
            return deliver_root_chunks(batch.0, sink, || self.sink.check_interrupted())
                .inspect_err(|e| self.sink.slot.fail((**e).clone()));
        }
        self.committed = true;
        let PullTarget::Channel(sender) = &self.sink.target else {
            unreachable!()
        };
        if sender.send(Ok(batch)).is_err() {
            self.sink.slot.close();
            return Err(ExecError::cancelled("Result stream was released").into());
        }
        if let Some(handoff) = &self.sink.handoff {
            // Suspend until the consumer asks for the next batch, so the producer and
            // the consumer never run at the same time.
            handoff.wait()?;
        }
        Ok(())
    }
}

enum PullStep {
    Batch(RowVector),
    Finished(Box<ExecutionProfile>),
}

/// Strict alternation between a simulated stream's consumer and its producer, which
/// runs as a coroutine on a result worker. The consumer grants one step and waits for
/// the next item; the producer runs until it delivers that item, then waits for the
/// next grant. Exactly one side runs at a time, so the interleaving is a function of
/// the seed, and at most one charged batch is ever outstanding.
///
/// The producer keeps its own stack because a pipeline pushes into the sink from deep
/// inside synchronous operator and exchange calls that cannot return to the consumer
/// between batches. Stepping it on the consumer's thread would mean buffering its whole
/// output, which the stream's memory bound forbids. Both sides wait only on the
/// hand-off channels, never on a timed wait or a sleep: the only code that runs on both
/// threads at once is the channel transfer itself, and the producer releases its plan
/// and query scopes before its final send.
struct PullHandoff {
    grants: Mutex<mpsc::Receiver<Grant>>,
    /// Set once the producer was told to stop; every later wait fails at once.
    stopped: AtomicBool,
}

enum Grant {
    /// Run until the next item.
    Step,
    /// Release everything and finish without producing another item.
    Stop,
}

impl PullHandoff {
    fn wait(&self) -> exn::Result<(), ExecError> {
        let grants = self.grants.lock();
        if !self.stopped.load(Ordering::Acquire) {
            if let Ok(Grant::Step) = grants.recv() {
                return Ok(());
            }
            self.stopped.store(true, Ordering::Release);
        }
        Err(ExecError::cancelled("Result stream was released").into())
    }
}

/// The consumer's side of a simulated hand-off, shared with the stream's cancel
/// handles.
struct PullResume {
    grants: mpsc::Sender<Grant>,
    /// Disconnects once the producer job has returned and dropped everything it held.
    finished: Mutex<mpsc::Receiver<()>>,
}

impl PullResume {
    fn grant(&self) {
        // A failed grant means the producer already finished; its channel reports how.
        let _ = self.grants.send(Grant::Step);
    }

    /// Resumes a suspended producer only to retire it, and waits until it has
    /// finished, so the caller never runs beside it. Returns at once when the
    /// producer has already finished.
    fn retire(&self) {
        let _ = self.grants.send(Grant::Stop);
        let _ = self.finished.lock().recv();
    }
}

enum PullSource {
    Buffered {
        receiver: mpsc::Receiver<PullItem>,
        producer: ResultProducer,
        slot: Arc<PullSlot>,
        /// Grants for a simulated producer; `None` for a host producer that runs freely.
        resume: Option<Arc<PullResume>>,
    },
    Inline(Box<dyn FnMut() -> exn::Result<PullStep, ExecError> + Send>),
}

/// Cancels a local result stream from any thread.
#[derive(Clone)]
pub struct StreamCancelHandle {
    cancelled: Arc<AtomicBool>,
    slot: Option<Arc<PullSlot>>,
    resume: Option<Arc<PullResume>>,
}

impl StreamCancelHandle {
    /// Stops the stream's producer. A producer waiting for the consumer to take its
    /// previous batch wakes immediately, and the next pull reports cancellation. Under
    /// a simulation, the suspended producer resumes only to release its plan, catalog
    /// and reservations, and this call returns after it has finished. Do not call it
    /// from inside the stream's own producer.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(slot) = &self.slot {
            slot.fail(ExecError::cancelled("Result stream was cancelled"));
        }
        if let Some(resume) = &self.resume {
            resume.retire();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

/// Bounded local result stream. Streaming pipelines use a producer and one
/// charged output slot. Blocking roots run on first pull and retain their own
/// charged result cursor until consumed or dropped.
pub struct PhysicalPlanStream {
    source: Option<PullSource>,
    profile: Option<Box<ExecutionProfile>>,
    cancelled: Arc<AtomicBool>,
    /// The query's cancellation and deadline, checked before every batch and before
    /// the end of the stream.
    parent_cancelled: Option<Arc<AtomicBool>>,
    deadline: QueryDeadline,
    global: Arc<GlobalContext>,
}

impl PhysicalPlanStream {
    /// Returns the execution profile after the stream has been consumed to completion.
    pub fn profile(&self) -> Option<&ExecutionProfile> {
        self.profile.as_deref()
    }

    /// Returns a handle that cancels this stream from any thread.
    pub fn cancel_handle(&self) -> StreamCancelHandle {
        let (slot, resume) = match &self.source {
            Some(PullSource::Buffered { slot, resume, .. }) => {
                (Some(Arc::clone(slot)), resume.clone())
            }
            _ => (None, None),
        };
        StreamCancelHandle {
            cancelled: Arc::clone(&self.cancelled),
            slot,
            resume,
        }
    }

    /// Releases the producer and everything it holds. Returns an error when its worker
    /// stopped without reporting how the stream ended.
    fn close(&mut self) -> Option<ExecError> {
        self.cancelled.store(true, Ordering::Release);
        let Some(PullSource::Buffered {
            receiver,
            producer,
            slot,
            resume,
        }) = self.source.take()
        else {
            return None;
        };
        if let Some(resume) = resume {
            // A suspended simulated producer resumes only to observe the release.
            resume.retire();
        }
        slot.close();
        // Dropping the receiver releases any batch still charged in the channel.
        drop(receiver);
        match producer.finish() {
            Ok(profile) => {
                self.profile = profile;
                None
            }
            Err(error) => Some(error),
        }
    }

    /// Why the stream must stop now: its own cancellation, the query's cancellation,
    /// or the query deadline, read on the stream's clock.
    fn interrupted(&self) -> Option<ExecError> {
        if self.cancelled.load(Ordering::Acquire) {
            return Some(ExecError::cancelled("Result stream was cancelled"));
        }
        if self
            .parent_cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Some(ExecError::cancelled("Job cancelled"));
        }
        if self.deadline == QueryDeadline::default() {
            return None;
        }
        let _global = self.global.enter();
        (self.deadline.remaining_ms() == Some(0))
            .then(|| ExecError::cancelled("Query deadline expired"))
    }

    /// Ends the stream with `error`, releasing every batch still held for it.
    fn stop(&mut self, error: ExecError) -> Option<exn::Result<RowVector, ExecError>> {
        self.close();
        Some(Err(error.into()))
    }
}

impl Drop for PhysicalPlanStream {
    fn drop(&mut self) {
        self.close();
    }
}

impl Iterator for PhysicalPlanStream {
    type Item = exn::Result<RowVector, ExecError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.source.as_ref()?;
        if let Some(error) = self.interrupted() {
            // A batch buffered before the cancel must not reach the caller.
            return self.stop(error);
        }
        let result = match self.source.as_mut()? {
            PullSource::Inline(pull) => pull(),
            PullSource::Buffered {
                receiver,
                slot,
                resume,
                ..
            } => {
                // A simulated producer runs only between this grant and its next item.
                if let Some(resume) = resume {
                    resume.grant();
                }
                match receiver.recv() {
                    Ok(item) => item.map(|(batch, charge)| {
                        drop(charge);
                        slot.release();
                        PullStep::Batch(batch)
                    }),
                    Err(_) => {
                        if let Some(error) = self.interrupted() {
                            return self.stop(error);
                        }
                        // A producer that ended without a profile or an error died.
                        return self.close().map(|error| Err(error.into()));
                    }
                }
            }
        };
        match result {
            Ok(PullStep::Batch(batch)) => match self.interrupted() {
                // Cancelled or expired while the batch was produced: it is dropped here.
                Some(error) => self.stop(error),
                None => Some(Ok(batch)),
            },
            Ok(PullStep::Finished(profile)) => {
                if let Some(error) = self.interrupted() {
                    return self.stop(error);
                }
                self.profile = Some(profile);
                self.close();
                None
            }
            Err(error) => {
                self.close();
                Some(Err(error))
            }
        }
    }
}

pub type RootOutput = Arc<dyn Fn(RowVector) -> exn::Result<(), ExecError> + Send + Sync>;

/// Bound decoded size even for constant/dictionary columns that expand during
/// Arrow conversion. A single indivisible row is delivered intact. `check` runs
/// between chunks, so a cancellation or deadline stops the rest of the batch.
fn deliver_root_chunks(
    batch: RowVector,
    output: &RootOutput,
    check: impl Fn() -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let mut offset = 0;
    let mut count = batch.num_rows.min(16 << 10);
    while offset < batch.num_rows {
        if count > 1 && batch.decoded_bytes_in_range(offset..offset + count) > 1 << 20 {
            count = count.div_ceil(2);
            continue;
        }
        if count == batch.num_rows {
            return output(batch);
        }
        if offset != 0 {
            check()?;
        }
        let slice = batch.slice(offset, count);
        if slice.active_rows() != 0 {
            output(slice)?;
        }
        offset += count;
        count = count.min(batch.num_rows - offset);
    }
    Ok(())
}

#[derive(Clone)]
enum PullTarget {
    Channel(mpsc::SyncSender<PullItem>),
    Output(RootOutput),
}

#[derive(Clone)]
pub(super) struct PhysicalPullSink {
    target: PullTarget,
    pool: Arc<MemoryPool>,
    cancelled: Arc<AtomicBool>,
    /// Set by `cancel_producer` on a driver error to retire sibling drivers without
    /// marking the caller's stream/job cancelled (so `PhysicalPlanStream::next`
    /// surfaces the real producer error rather than `Cancelled`).
    abort: Arc<AtomicBool>,
    schema_override: Option<Arc<Schema>>,
    send_gate: Arc<Mutex<()>>,
    slot: Arc<PullSlot>,
    /// Set for a simulated stream: each delivered batch suspends the producer.
    handoff: Option<Arc<PullHandoff>>,
}

impl PhysicalPullSink {
    pub(super) fn for_output(
        output: RootOutput,
        pool: Arc<MemoryPool>,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            target: PullTarget::Output(output),
            pool,
            cancelled,
            abort: Arc::default(),
            schema_override: None,
            send_gate: Arc::default(),
            slot: Arc::new(PullSlot::new()),
            handoff: None,
        }
    }

    fn acquire_slot(&self) -> exn::Result<PullSlotPermit<'_>, ExecError> {
        let gate = self.send_gate.lock();
        if self.cancelled.load(Ordering::Acquire) {
            return Err(ExecError::cancelled("Result stream was cancelled").into());
        }
        let mut state = self.slot.state.lock();
        while !state.available && state.closed.is_none() {
            let _wait = goose_common::timeline::enter(|| {
                goose_common::timeline::Activity::Wait("downstream")
            });
            #[cfg(test)]
            if let Some(ready) = state.before_wait.take() {
                ready.send(()).unwrap();
            }
            self.slot.cvar.wait(&mut state);
        }
        if let Some(error) = &state.closed {
            return Err(error.clone().into());
        }
        if self.cancelled.load(Ordering::Acquire) {
            return Err(ExecError::cancelled("Result stream was cancelled").into());
        }
        state.available = false;
        drop(state);
        Ok(PullSlotPermit {
            sink: self,
            _gate: gate,
            committed: false,
        })
    }

    pub(super) fn push(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.push_with_charge(batch, None)
    }

    pub(super) fn push_with_charge(
        &self,
        batch: RowVector,
        donor: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        if batch.active_rows() == 0 {
            return Ok(());
        }
        let permit = self.acquire_slot()?;
        let reservation = charge_batch(
            &batch,
            Some(Arc::clone(&self.pool)),
            "PhysicalPlanStream",
            donor,
        )?;
        permit.send((batch, reservation))
    }

    /// A live Grace table may own the bytes required for the output batch. Defer
    /// only a failed reservation, before calling the consumer or sending any rows.
    pub(super) fn push_or_defer(
        &self,
        batch: RowVector,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        if batch.active_rows() == 0 {
            return Ok(None);
        }
        let permit = self.acquire_slot()?;
        match charge_batch(&batch, Some(self.pool.clone()), "PhysicalPlanStream", None) {
            Ok(charge) => {
                permit.send((batch, charge))?;
                Ok(None)
            }
            Err(err) if err.code == goose_common::ErrorCode::MemoryLimitExceeded => Ok(Some(batch)),
            Err(err) => Err(err),
        }
    }

    /// Whether a driver must stop feeding this sink. A cancelled stream or query is an
    /// error, so a direct output cannot finish as if it had delivered every row. A
    /// sibling's failure (`cancel_producer`) only retires the driver: that failure is
    /// reported on its own.
    pub(super) fn producer_retired(&self) -> exn::Result<bool, ExecError> {
        if self.cancelled.load(Ordering::Acquire) {
            exn::bail!(ExecError::cancelled("Result stream was cancelled"));
        }
        Ok(self.abort.load(Ordering::Acquire))
    }

    /// Fails once the stream or query is cancelled or the active deadline has passed.
    fn check_interrupted(&self) -> exn::Result<(), ExecError> {
        if self.cancelled.load(Ordering::Acquire) {
            exn::bail!(ExecError::cancelled("Result stream was cancelled"));
        }
        if QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(ExecError::cancelled("Query deadline expired"));
        }
        Ok(())
    }

    pub(super) fn cancel_producer(&self) {
        self.abort.store(true, Ordering::Release);
        self.slot.close();
    }

    fn with_schema_if_unset(&self, schema: Arc<Schema>) -> Self {
        Self {
            target: self.target.clone(),
            pool: Arc::clone(&self.pool),
            cancelled: Arc::clone(&self.cancelled),
            abort: Arc::clone(&self.abort),
            schema_override: self.schema_override.clone().or(Some(schema)),
            send_gate: Arc::clone(&self.send_gate),
            slot: Arc::clone(&self.slot),
            handoff: self.handoff.clone(),
        }
    }
}

fn stream_plan_into_sink(
    plan: &PhysicalPlan,
    sink: &PhysicalPullSink,
    ctx: &ExecutionContext<'_>,
    summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    if let Some(profile) = try_streaming_partial(plan, PartialSink::Pull(sink), ctx)? {
        return Ok(profile);
    }
    if root_streams_through_pipeline(plan) {
        return Ok(run_streaming_pipeline(plan, PipelineSinkKind::Pull(sink), ctx)?.profile);
    }
    if let PhysicalPlan::Union { inputs, schema } = plan {
        let started = ProfileStart::now();
        let union_sink = sink.with_schema_if_unset(Arc::new(schema.clone()));
        let mut children = Vec::with_capacity(inputs.len());
        let mut metrics = MetricsSnapshot::default();
        for input in inputs {
            ctx.check_cancelled()?;
            let child = stream_plan_into_sink(input, &union_sink, ctx, summary)?;
            metrics.rows_out = metrics.rows_out.saturating_add(child.metrics.rows_out);
            metrics.batches_out = metrics
                .batches_out
                .saturating_add(child.metrics.batches_out);
            children.push(child);
        }
        metrics.wall_time_ns = started.elapsed_ns();
        return Ok(ExecutionProfileNode {
            kind: ProfileOperatorKind::Union,
            rf_meta: Default::default(),
            operator: "UnionExec".into(),
            metrics,
            children,
        });
    }
    let result = RootBatches::open(plan, ctx, summary)?;
    loop {
        ctx.check_cancelled()?;
        let permit = sink.acquire_slot()?;
        let Some(batch) = result.rows.next_charged_batch_checking(
            Some(Arc::clone(&sink.pool)),
            "PhysicalPlanStream",
            &|| ctx.check_cancelled(),
        )?
        else {
            break;
        };
        permit.send(batch)?;
    }
    Ok(result.finish())
}

pub(crate) fn execute_to_output(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    output: &RootOutput,
) -> exn::Result<(Vec<RowVector>, ExecutionProfile), ExecError> {
    ctx.check_cancelled()?;
    let started = ProfileStart::now();
    let _deadline = ctx.config.query_deadline.enter();
    let pool = MemoryPool::for_execution(ctx.memory_pool.as_ref(), ctx.config.memory_limit_bytes);
    let cache = CteResults::default();
    let (mut flow_sampler, _flow_scan, _flow_cpu, flow_registry) =
        match super::start_local_flow_sampler(plan, ctx, &pool) {
            Some((sampler, budget, cpu_scope)) => {
                let reg = sampler.registry();
                let scan = budget.enter();
                (Some(sampler), Some(scan), Some(cpu_scope), Some(reg))
            }
            None => (None, None, None, ctx.flow_registry.clone()),
        };
    // The output sink and every check derived from this context share one flag.
    let cancelled = ctx.shared_cancelled.clone().unwrap_or_default();
    let ctx = ExecutionContext {
        cte_results: Some(&cache),
        memory_pool: Some(pool.clone()),
        flow_registry,
        shared_cancelled: Some(Arc::clone(&cancelled)),
        ..ctx.clone()
    };
    let sink = PhysicalPullSink::for_output(output.clone(), pool.clone(), cancelled);
    let mut summary = None;
    let body = cache.register_root_ctes(plan, ctx.flow_registry.as_deref());
    let node = stream_plan_into_sink(body, &sink, &ctx, &mut summary)
        .map_err(|e| super::spill_guidance(e, &ctx))?;
    // Drivers stop early once the output cancels the query; that is not a full result.
    ctx.check_cancelled()?;
    let profile = finish_physical_profile(started, node, summary, &ctx, &pool);
    if let Some(sampler) = &mut flow_sampler {
        sampler.finish();
    }
    Ok((Vec::new(), profile))
}

fn inline_root(mut plan: &PhysicalPlan) -> bool {
    while let PhysicalPlan::WithCtes { body, .. } = plan {
        plan = body;
    }
    // A partial aggregate and UNION can emit before their inputs finish. Sinks
    // preserve the existing producer lifecycle for writes.
    if !root_streams_through_pipeline(plan) {
        return !matches!(
            plan,
            PhysicalPlan::Union { .. }
                | PhysicalPlan::Sink { .. }
                | PhysicalPlan::HashAgg {
                    mode: crate::HashAggMode::Partial,
                    ..
                }
        );
    }
    // Project/Filter above a global aggregate has at most one result row.
    // Larger pipelined outputs must keep their original bounded backpressure.
    while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = plan {
        plan = input;
    }
    matches!(plan, PhysicalPlan::HashAgg { group_exprs, mode: crate::HashAggMode::Single, default_groups, .. }
        if group_exprs.is_empty() && default_groups.is_empty())
}

/// What a result stream checks before every batch, captured when it opens.
struct StreamGuard {
    parent_cancelled: Option<Arc<AtomicBool>>,
    deadline: QueryDeadline,
    global: Arc<GlobalContext>,
}

/// Query-scoped resources captured before an owned plan and catalog enter a local result stream.
pub struct LocalStreamContext {
    config: ExecutionConfig,
    sink: Option<Arc<dyn SinkRuntime>>,
    spill: Option<Arc<dyn SpillRuntime>>,
    pool: Arc<MemoryPool>,
    parent_cancelled: Option<Arc<AtomicBool>>,
    cancelled: Arc<AtomicBool>,
    global: Arc<GlobalContext>,
    tenant: TenantTag,
    ctes: CteResults,
}

impl LocalStreamContext {
    fn run<T>(
        &self,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        flow_registry: Option<Arc<crate::flow::FlowRegistry>>,
        work: impl FnOnce(&ExecutionContext<'_>) -> exn::Result<T, ExecError>,
    ) -> exn::Result<T, ExecError> {
        let _global = self.global.enter();
        let _tenant = self.tenant.enter();
        // The captured deadline already includes the one active at capture. An inline
        // pull may run under another query's deadline or clock, so it is not merged.
        let _deadline = self.config.query_deadline.replace();
        let _scan_budget = self.config.scan_byte_budget.enter();
        let _cpu = self.config.scan_byte_budget.enter_query_cpu();
        let ctx = ExecutionContext {
            cte_results: Some(&self.ctes),
            cancelled: Some(&self.cancelled),
            parent_cancelled: self.parent_cancelled.as_deref(),
            shared_cancelled: Some(Arc::clone(&self.cancelled)),
            sink_runtime: self.sink.clone(),
            spill_runtime: self.spill.clone(),
            memory_pool: Some(Arc::clone(&self.pool)),
            flow_registry,
            ..ExecutionContext::local(&self.config, catalog)
        };
        catch_unwind(AssertUnwindSafe(|| work(&ctx)))
            .unwrap_or_else(
                |_| Err(ExecError::internal("Physical result producer panicked").into()),
            )
            .map_err(|e| super::spill_guidance(e, &ctx))
    }

    /// Streams the plan into `sink` and returns its profile.
    fn produce(
        &self,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        plan: &PhysicalPlan,
        sink: &PhysicalPullSink,
        flow_enabled: bool,
    ) -> exn::Result<Box<ExecutionProfile>, ExecError> {
        self.run(catalog, None, |ctx| {
            let started = ProfileStart::now();
            let mut summary = None;
            let mut flow_sampler = if flow_enabled {
                crate::flow::FlowSampler::start_local(
                    plan,
                    Arc::clone(&sink.pool),
                    ctx.spill_runtime.clone(),
                    self.config.scan_byte_budget.clone(),
                    ctx.config.query_hash.as_deref(),
                    ctx.config.build_commit.as_deref(),
                )
            } else {
                None
            };
            let flow_registry = flow_sampler
                .as_ref()
                .map(crate::flow::FlowSampler::registry);
            let exec_ctx = ExecutionContext {
                flow_registry,
                ..ctx.clone()
            };
            let body = self
                .ctes
                .register_root_ctes(plan, exec_ctx.flow_registry.as_deref());
            let node = stream_plan_into_sink(body, sink, &exec_ctx, &mut summary)?;
            let profile = finish_physical_profile(started, node, summary, &exec_ctx, &sink.pool);
            if let Some(sampler) = &mut flow_sampler {
                sampler.finish();
            }
            Ok(Box::new(profile))
        })
    }
}

/// Opens a local result stream using the query's catalog and execution scopes.
pub fn execute_physical_plan_stream(
    plan: &PhysicalPlan,
    context: &ExecutionContext<'_>,
) -> exn::Result<PhysicalPlanStream, ExecError> {
    LocalStreamContext::capture(context)?.open(plan.clone(), context.catalog.clone())
}

impl LocalStreamContext {
    /// Capture cancellation, budgets, runtimes and tenant scopes without retaining catalog borrows.
    pub fn capture(context: &ExecutionContext<'_>) -> exn::Result<Self, ExecError> {
        let mut config = context.config.clone();
        // The stream runs on other threads and after this call returns, so it keeps the
        // tighter of the configured deadline and the one active here.
        config.query_deadline = config.query_deadline.earliest(QueryDeadline::current());
        if config.scan_byte_budget.remaining().is_none() {
            config.scan_byte_budget = ScanByteBudget::current();
        }
        context.check_cancelled()?;
        let pool =
            MemoryPool::for_execution(context.memory_pool.as_ref(), config.memory_limit_bytes);
        Ok(Self {
            config,
            sink: context.sink_runtime.clone(),
            spill: context.spill_runtime.clone(),
            pool,
            parent_cancelled: context.shared_cancelled.clone(),
            cancelled: Arc::new(AtomicBool::new(false)),
            global: GlobalContext::current(),
            tenant: TenantTag::current(),
            ctes: CteResults::default(),
        })
    }

    /// Transfer a bound physical plan and its catalog snapshot into the stream.
    pub fn open(
        mut self,
        plan: PhysicalPlan,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<PhysicalPlanStream, ExecError> {
        let pool = Arc::clone(&self.pool);
        let cancelled = Arc::clone(&self.cancelled);
        let guard = StreamGuard {
            parent_cancelled: self.parent_cancelled.clone(),
            deadline: self.config.query_deadline,
            global: Arc::clone(&self.global),
        };
        let simulated = self.global.simulation().is_some();
        let flow_enabled = {
            let _global = self.global.enter();
            super::flow_sampling_enabled()
        };
        if flow_enabled {
            if !self.config.scan_byte_budget.tracks_progress() {
                self.config.scan_byte_budget =
                    ScanByteBudget::tracked(self.config.scan_byte_budget.remaining());
            }
            if self.config.scan_byte_budget.query_cpu().is_none() {
                self.config
                    .scan_byte_budget
                    .set_cpu_capacity(self.config.num_drivers.max(1));
            }
        }
        let source = if inline_root(&plan) {
            let mut output = None;
            let mut flow_sampler: Option<crate::flow::FlowSampler> = None;
            PullSource::Inline(Box::new(move || {
                let existing_reg = flow_sampler
                    .as_ref()
                    .map(crate::flow::FlowSampler::registry);
                self.run(&catalog, existing_reg, |ctx| {
                    ctx.check_cancelled()?;
                    if output.is_none() {
                        let started = ProfileStart::now();
                        let mut summary = None;
                        if flow_enabled && flow_sampler.is_none() {
                            flow_sampler = crate::flow::FlowSampler::start_local(
                                &plan,
                                Arc::clone(&pool),
                                ctx.spill_runtime.clone(),
                                self.config.scan_byte_budget.clone(),
                                ctx.config.query_hash.as_deref(),
                                ctx.config.build_commit.as_deref(),
                            );
                        }
                        let flow_registry = flow_sampler
                            .as_ref()
                            .map(crate::flow::FlowSampler::registry);
                        let exec_ctx = ExecutionContext {
                            flow_registry,
                            ..ctx.clone()
                        };
                        let body = self
                            .ctes
                            .register_root_ctes(&plan, exec_ctx.flow_registry.as_deref());
                        let result = RootBatches::open(body, &exec_ctx, &mut summary)?;
                        output = Some((result, summary, started));
                    }
                    let rows = &output.as_ref().unwrap().0.rows;
                    while let Some((batch, _charge)) = rows.next_charged_batch_checking(
                        Some(Arc::clone(&pool)),
                        "PhysicalPlanStream",
                        &|| ctx.check_cancelled(),
                    )? {
                        if batch.active_rows() != 0 {
                            return Ok(PullStep::Batch(batch));
                        }
                    }
                    let (result, summary, started) = output.take().unwrap();
                    let profile =
                        finish_physical_profile(started, result.finish(), summary, ctx, &pool);
                    if let Some(mut sampler) = flow_sampler.take() {
                        sampler.finish();
                    }
                    Ok(PullStep::Finished(Box::new(profile)))
                })
            }))
        } else {
            let (sender, receiver) = mpsc::sync_channel(1);
            let slot = Arc::new(PullSlot::new());
            // A simulated producer is a coroutine: it waits for the consumer's first
            // pull, and again after every batch it delivers.
            let (resume, handoff, finished) = if simulated {
                let (grants, granted) = mpsc::channel();
                let (finished, retired) = mpsc::channel::<()>();
                let resume = PullResume {
                    grants,
                    finished: Mutex::new(retired),
                };
                let handoff = PullHandoff {
                    grants: Mutex::new(granted),
                    stopped: AtomicBool::new(false),
                };
                (
                    Some(Arc::new(resume)),
                    Some(Arc::new(handoff)),
                    Some(finished),
                )
            } else {
                (None, None, None)
            };
            let sink = PhysicalPullSink {
                target: PullTarget::Channel(sender.clone()),
                pool,
                cancelled: Arc::clone(&cancelled),
                abort: Arc::default(),
                schema_override: None,
                send_gate: Arc::new(Mutex::new(())),
                slot: Arc::clone(&slot),
                handoff,
            };
            let workers = self
                .global
                .extension_or_init(|ctx| ResultWorkers::new(ctx.available_parallelism()));
            let produce = move || {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    if let Some(handoff) = &sink.handoff {
                        handoff.wait()?;
                    }
                    let result = self.produce(&catalog, &plan, &sink, flow_enabled);
                    // Release the plan, catalog and query scopes before the consumer can
                    // resume: it resumes on the last sender or the error below, so under
                    // a simulation none of this stream's teardown runs beside it. A
                    // panicking drop is an execution error like any other panic here.
                    drop((self, catalog, plan));
                    result
                }))
                .unwrap_or_else(|_| {
                    Err(ExecError::internal("Physical result producer panicked").into())
                });
                match result {
                    Ok(profile) => Some(profile),
                    Err(error) => {
                        sink.slot.close();
                        // A cancelled consumer reports the cancellation itself and may
                        // never drain a full channel.
                        if sink.cancelled.load(Ordering::Acquire) {
                            let _ = sender.try_send(Err(error));
                        } else {
                            let _ = sender.send(Err(error));
                        }
                        None
                    }
                }
            };
            let producer = workers
                .start(move || {
                    let profile = produce();
                    // A cancel handle retiring this producer resumes only after the job
                    // has dropped everything it captured.
                    drop(finished);
                    profile
                })
                .map_err(|e| ExecError::internal(format!("Could not start result stream: {e}")))?;
            PullSource::Buffered {
                receiver,
                producer,
                slot,
                resume,
            }
        };
        Ok(PhysicalPlanStream {
            source: Some(source),
            profile: None,
            cancelled,
            parent_cancelled: guard.parent_cancelled,
            deadline: guard.deadline,
            global: guard.global,
        })
    }
}

pub struct BoundedBatchCollector {
    batches: Vec<RowVector>,
    reservations: Vec<MemoryReservation>,
    pool: Arc<MemoryPool>,
}

impl BoundedBatchCollector {
    pub fn new(pool: Arc<MemoryPool>) -> Self {
        Self {
            batches: Vec::new(),
            reservations: Vec::new(),
            pool,
        }
    }

    pub fn extend(
        &mut self,
        batches: impl IntoIterator<Item = RowVector>,
    ) -> exn::Result<(), ExecError> {
        for batch in batches {
            let charge = charge_batch(&batch, Some(Arc::clone(&self.pool)), "ResultCollect", None)?;
            self.push_charged((batch, charge));
        }
        Ok(())
    }

    fn push_charged(&mut self, (batch, reservation): ChargedBatch) {
        self.batches.push(batch);
        self.reservations.push(reservation);
    }

    pub fn into_batches(self) -> Vec<RowVector> {
        self.batches
    }

    pub(super) fn collect(
        stream: &BatchStream,
        pool: &Arc<MemoryPool>,
        check: crate::spill_buffer::CheckCancelled<'_>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let mut collector = Self::new(Arc::clone(pool));
        while let Some(batch) =
            stream.next_charged_batch_checking(Some(Arc::clone(pool)), "ResultCollect", check)?
        {
            collector.push_charged(batch);
        }
        Ok(collector.into_batches())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn cancel_handle_wakes_producer_waiting_for_the_consumer() {
        let (sender, _receiver) = mpsc::sync_channel(1);
        let slot = Arc::new(PullSlot::new());
        let cancelled = Arc::new(AtomicBool::new(false));
        let sink = PhysicalPullSink {
            target: PullTarget::Channel(sender),
            pool: MemoryPool::new(1 << 20),
            cancelled: Arc::clone(&cancelled),
            abort: Arc::default(),
            schema_override: None,
            send_gate: Arc::default(),
            slot: Arc::clone(&slot),
            handoff: None,
        };
        // The consumer has not taken the previous batch yet.
        let (ready, waiting) = mpsc::channel();
        {
            let mut state = slot.state.lock();
            state.available = false;
            state.before_wait = Some(ready);
        }
        let (done_tx, done_rx) = mpsc::channel();
        let producer = std::thread::spawn(move || {
            let outcome = sink.acquire_slot().map(drop);
            done_tx.send(outcome.map_err(|e| e.code)).unwrap();
        });
        // The producer signals under the slot lock. Cancellation acquires it after wait
        // parks the producer, so this exercises the wakeup even on a busy runner.
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        let handle = StreamCancelHandle {
            cancelled,
            slot: Some(slot),
            resume: None,
        };
        handle.cancel();
        assert!(handle.is_cancelled());
        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            Err(goose_common::ErrorCode::Cancelled)
        );
        producer.join().unwrap();
    }

    mod simulated {
        use goose_common::runtime::SimRuntime;
        use goose_ir::TableScanSpec;
        use goose_types::DataType;
        use goose_types::Field;
        use goose_value::ScalarValue;
        use goose_vector::CustomMorsel;
        use goose_vector::IoError;
        use goose_vector::IoMorsel;
        use goose_vector::MemoryTableSource;
        use goose_vector::MorselBatchCursor;
        use goose_vector::MorselPoll;
        use goose_vector::ScanPlanStats;
        use goose_vector::Vector;

        use super::*;

        const ROWS: usize = 64;

        fn simulation(seed: u64) -> (Arc<SimRuntime>, Arc<GlobalContext>) {
            let runtime = SimRuntime::from_seed(seed);
            let context = GlobalContext::isolated()
                .simulation(runtime.clone())
                .parallelism(4)
                .build();
            (runtime, context)
        }

        fn batch(schema: &Arc<Schema>, first: usize) -> RowVector {
            let values: Vec<_> = (first..first + ROWS)
                .map(|v| ScalarValue::Int64(v as i64))
                .collect();
            let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
            RowVector::new_with_rows(Arc::clone(schema), vec![Arc::new(column)], ROWS).unwrap()
        }

        fn values(batch: &RowVector) -> Vec<i64> {
            let batch = batch.compact();
            (0..batch.num_rows)
                .map(|row| match batch.column(0).get_scalar(row) {
                    ScalarValue::Int64(value) => value,
                    other => panic!("unexpected {other:?}"),
                })
                .collect()
        }

        /// 64K rows (512 KiB of values) in 64-row batches.
        fn large_table() -> (PhysicalPlan, HashMap<String, Arc<dyn TableSource>>) {
            let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
            let shared = Arc::new(schema.clone());
            let batches = (0..1024).map(|b| batch(&shared, b * ROWS)).collect();
            let source = MemoryTableSource::new("t", schema.clone(), batches);
            let catalog =
                HashMap::from([("t".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
            let plan = PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", schema),
            };
            (plan, catalog)
        }

        #[test]
        fn a_simulated_stream_stays_bounded_by_its_pool() {
            let (_runtime, context) = simulation(21);
            let _entered = context.enter();
            let (plan, catalog) = large_table();
            let config = ExecutionConfig::default()
                .with_num_drivers(4)
                .with_batch_size(ROWS);
            let pool = MemoryPool::new(192 * 1024);
            let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
            let mut seen = Vec::new();
            for batch in execute_physical_plan_stream(&plan, &ctx).unwrap() {
                seen.extend(values(&batch.unwrap()));
            }
            seen.sort_unstable();
            assert_eq!(seen, (0..1024 * ROWS as i64).collect::<Vec<_>>());
            assert!(pool.peak_bytes() <= 192 * 1024);
            assert_eq!(pool.reserved_bytes(), 0);
        }

        #[derive(Debug)]
        struct OneMorsel;

        impl CustomMorsel for OneMorsel {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn estimated_rows(&self) -> usize {
                4 * ROWS
            }
        }

        /// Three batches, then a storage error.
        struct FailingCursor {
            schema: Arc<Schema>,
            emitted: usize,
        }

        impl MorselBatchCursor for FailingCursor {
            fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
                if self.emitted == 3 {
                    exn::bail!(IoError::internal("storage failed after three batches"));
                }
                self.emitted += 1;
                Ok(MorselPoll::Batch(batch(
                    &self.schema,
                    (self.emitted - 1) * ROWS,
                )))
            }
        }

        struct FailingSource {
            schema: Schema,
        }

        impl TableSource for FailingSource {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn name(&self) -> &str {
                "failing"
            }
            fn schema(&self) -> &Schema {
                &self.schema
            }
            fn estimated_size_bytes(&self) -> Option<u64> {
                Some(4096)
            }
            fn plan_morsels(
                &self,
                _projection: Option<&[usize]>,
                _filters: &[goose_ir::Expr],
                _morsel_size: usize,
            ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
                Ok((vec![IoMorsel::custom(OneMorsel)], ScanPlanStats::default()))
            }
            fn open_morsel_cursor(
                &self,
                _morsel: &IoMorsel,
                _batch_size: usize,
                _max_window_bytes: usize,
            ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
                Ok(Some(Box::new(FailingCursor {
                    schema: Arc::new(self.schema.clone()),
                    emitted: 0,
                })))
            }
            fn read_morsel(
                &self,
                _morsel: &IoMorsel,
                _batch_size: usize,
            ) -> exn::Result<Vec<RowVector>, IoError> {
                unreachable!("the scan uses open_morsel_cursor")
            }
        }

        #[test]
        fn a_simulated_stream_returns_every_batch_before_a_later_error() {
            let (_runtime, context) = simulation(22);
            let _entered = context.enter();
            let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
            let catalog = HashMap::from([(
                "failing".to_owned(),
                Arc::new(FailingSource {
                    schema: schema.clone(),
                }) as Arc<dyn TableSource>,
            )]);
            let plan = PhysicalPlan::Scan {
                spec: TableScanSpec::new("failing", schema),
            };
            let config = ExecutionConfig::default()
                .with_num_drivers(1)
                .with_batch_size(ROWS);
            let pool = MemoryPool::new(1 << 20);
            let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
            let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
            let mut seen = Vec::new();
            let error = loop {
                match stream.next().expect("the stream ends with the error") {
                    Ok(batch) => seen.extend(values(&batch)),
                    Err(error) => break error,
                }
            };
            assert_eq!(seen, (0..3 * ROWS as i64).collect::<Vec<_>>());
            assert!(error.to_string().contains("storage failed"), "{error}");
            assert!(stream.next().is_none());
            drop(stream);
            assert_eq!(pool.reserved_bytes(), 0);
        }

        /// Opens the large stream (simulated or on host threads), takes one batch, applies
        /// `interrupt`, and returns the next pull's error.
        fn interrupted_after_one_batch(
            simulated: bool,
            parent: Option<Arc<AtomicBool>>,
            deadline_ms: Option<u64>,
            interrupt: impl FnOnce(&SimRuntime),
        ) -> (goose_common::ErrorCode, String) {
            let (runtime, context) = simulation(23);
            let _entered = simulated.then(|| context.enter());
            let (plan, catalog) = large_table();
            let config = ExecutionConfig {
                query_deadline: QueryDeadline::after_ms(deadline_ms),
                ..ExecutionConfig::default()
                    .with_num_drivers(2)
                    .with_batch_size(ROWS)
            };
            let pool = MemoryPool::new(1 << 20);
            let ctx = ExecutionContext {
                shared_cancelled: parent,
                ..ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone())
            };
            let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
            assert!(stream.next().unwrap().is_ok());
            interrupt(&runtime);
            let error = stream.next().unwrap().unwrap_err();
            assert!(stream.next().is_none());
            drop(stream);
            assert_eq!(pool.reserved_bytes(), 0);
            (error.code, error.message.clone())
        }

        #[test]
        fn parent_cancellation_between_pulls_stops_host_and_simulated_streams() {
            for simulated in [false, true] {
                let parent = Arc::new(AtomicBool::new(false));
                let flag = Arc::clone(&parent);
                let (code, message) =
                    interrupted_after_one_batch(simulated, Some(parent), None, move |_| {
                        flag.store(true, Ordering::Release)
                    });
                assert_eq!(code, goose_common::ErrorCode::Cancelled, "{message}");
                assert!(message.contains("Job cancelled"), "{message}");
            }
        }

        /// An I/O wake signal that never fires.
        struct SilentSignal;

        impl goose_vector::IoWakeSignal for SilentSignal {
            fn generation(&self) -> u64 {
                0
            }
            fn subscribe(
                &self,
                _waker: Arc<dyn goose_vector::IoSignalWaker>,
                _observed: u64,
            ) -> bool {
                true
            }
        }

        /// A cursor whose I/O never completes.
        struct ParkedCursor;

        impl MorselBatchCursor for ParkedCursor {
            fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
                Ok(MorselPoll::PendingIo {
                    signal: Arc::new(SilentSignal),
                    observed: 0,
                })
            }
        }

        struct ParkedSource {
            schema: Schema,
        }

        impl TableSource for ParkedSource {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn name(&self) -> &str {
                "parked"
            }
            fn schema(&self) -> &Schema {
                &self.schema
            }
            fn estimated_size_bytes(&self) -> Option<u64> {
                Some(4096)
            }
            fn plan_morsels(
                &self,
                _projection: Option<&[usize]>,
                _filters: &[goose_ir::Expr],
                _morsel_size: usize,
            ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
                Ok((vec![IoMorsel::custom(OneMorsel)], ScanPlanStats::default()))
            }
            fn open_morsel_cursor(
                &self,
                _morsel: &IoMorsel,
                _batch_size: usize,
                _max_window_bytes: usize,
            ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
                Ok(Some(Box::new(ParkedCursor)))
            }
            fn read_morsel(
                &self,
                _morsel: &IoMorsel,
                _batch_size: usize,
            ) -> exn::Result<Vec<RowVector>, IoError> {
                unreachable!("the scan uses open_morsel_cursor")
            }
        }

        #[test]
        fn a_configured_deadline_wakes_a_scan_parked_on_unsignalled_io() {
            for drivers in [1, 2] {
                let (runtime, context) = simulation(24);
                let _entered = context.enter();
                assert_eq!(QueryDeadline::current(), QueryDeadline::default());
                let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
                let catalog = HashMap::from([(
                    "parked".to_owned(),
                    Arc::new(ParkedSource {
                        schema: schema.clone(),
                    }) as Arc<dyn TableSource>,
                )]);
                let plan = PhysicalPlan::Scan {
                    spec: TableScanSpec::new("parked", schema),
                };
                // Only the configuration carries the deadline; nothing is active.
                let config = ExecutionConfig {
                    query_deadline: QueryDeadline::after_ms(Some(5)),
                    ..ExecutionConfig::default()
                        .with_num_drivers(drivers)
                        .with_batch_size(ROWS)
                };
                let ctx = ExecutionContext::local(&config, &catalog);
                let error = crate::engine::execute_physical_plan(&plan, &ctx).unwrap_err();
                assert_eq!(error.code, goose_common::ErrorCode::Cancelled, "{error:?}");
                assert!(error.message.contains("deadline"), "{error:?}");
                assert!(runtime.failure().is_none());
                let now = runtime.now_ns();
                assert!((5_000_000..5_100_000).contains(&now), "{drivers}: {now}");
            }
        }

        #[test]
        fn a_stream_keeps_a_tighter_ambient_deadline_than_its_configuration() {
            let (runtime, context) = simulation(25);
            let _entered = context.enter();
            let _ambient = QueryDeadline::after_ms(Some(5)).enter();
            let (plan, catalog) = large_table();
            let config = ExecutionConfig {
                query_deadline: QueryDeadline::after_ms(Some(60_000)),
                ..ExecutionConfig::default()
                    .with_num_drivers(2)
                    .with_batch_size(ROWS)
            };
            let pool = MemoryPool::new(1 << 20);
            let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
            let mut stream = execute_physical_plan_stream(&plan, &ctx).unwrap();
            assert!(stream.next().unwrap().is_ok());
            runtime.advance_by(5_000_000);
            let error = stream.next().unwrap().unwrap_err();
            assert_eq!(error.code, goose_common::ErrorCode::Cancelled);
            assert!(error.message.contains("deadline"), "{error:?}");
            drop(stream);
            assert_eq!(pool.reserved_bytes(), 0);
        }

        #[test]
        fn a_deadline_expiring_between_pulls_stops_a_simulated_stream() {
            let (code, message) = interrupted_after_one_batch(true, None, Some(5), |runtime| {
                runtime.advance_by(5_000_000);
            });
            assert_eq!(code, goose_common::ErrorCode::Cancelled);
            assert!(message.contains("deadline"), "{message}");
        }

        #[test]
        fn direct_output_cancelled_by_its_callback_fails_on_host_and_simulated_pools() {
            for simulated in [false, true] {
                let (_runtime, context) = simulation(26);
                let _entered = simulated.then(|| context.enter());
                let (plan, catalog) = large_table();
                let config = ExecutionConfig::default()
                    .with_num_drivers(2)
                    .with_batch_size(ROWS);
                let cancelled = Arc::new(AtomicBool::new(false));
                let delivered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let output: RootOutput = {
                    let cancelled = Arc::clone(&cancelled);
                    let delivered = Arc::clone(&delivered);
                    Arc::new(move |_| {
                        delivered.fetch_add(1, Ordering::Relaxed);
                        cancelled.store(true, Ordering::Release);
                        Ok(())
                    })
                };
                let ctx = ExecutionContext {
                    shared_cancelled: Some(cancelled),
                    ..ExecutionContext::local(&config, &catalog)
                };
                let error = execute_to_output(&plan, &ctx, &output).unwrap_err();
                assert_eq!(error.code, goose_common::ErrorCode::Cancelled, "{error:?}");
                let delivered = delivered.load(Ordering::Relaxed);
                assert!((1..1024).contains(&delivered), "{simulated}: {delivered}");
            }
        }

        #[test]
        fn root_chunks_stop_between_chunks_on_cancellation_or_deadline() {
            let (runtime, context) = simulation(27);
            let _entered = context.enter();
            let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
            let rows = 40_000;
            let values: Vec<_> = (0..rows).map(ScalarValue::Int64).collect();
            let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
            let large =
                RowVector::new_with_rows(schema, vec![Arc::new(column)], rows as usize).unwrap();
            for expire in [false, true] {
                let _deadline = QueryDeadline::after_ms(Some(1)).enter();
                let cancelled = Arc::new(AtomicBool::new(false));
                let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let output: RootOutput = {
                    let cancelled = Arc::clone(&cancelled);
                    let calls = Arc::clone(&calls);
                    let runtime = Arc::clone(&runtime);
                    Arc::new(move |_| {
                        calls.fetch_add(1, Ordering::Relaxed);
                        if expire {
                            runtime.advance_by(1_000_000);
                        } else {
                            cancelled.store(true, Ordering::Release);
                        }
                        Ok(())
                    })
                };
                let sink = PhysicalPullSink::for_output(
                    Arc::clone(&output),
                    MemoryPool::new(1 << 20),
                    cancelled,
                );
                let error =
                    deliver_root_chunks(large.clone(), &output, || sink.check_interrupted())
                        .unwrap_err();
                assert_eq!(error.code, goose_common::ErrorCode::Cancelled);
                let expected = if expire { "deadline" } else { "cancelled" };
                assert!(error.message.contains(expected), "{error:?}");
                assert_eq!(calls.load(Ordering::Relaxed), 1);
            }
        }

        /// An empty table whose last release panics.
        struct PanicOnDrop {
            schema: Schema,
        }

        impl Drop for PanicOnDrop {
            fn drop(&mut self) {
                panic!("injected catalog release failure");
            }
        }

        impl TableSource for PanicOnDrop {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn name(&self) -> &str {
                "panic_on_drop"
            }
            fn schema(&self) -> &Schema {
                &self.schema
            }
            fn estimated_size_bytes(&self) -> Option<u64> {
                Some(0)
            }
            fn plan_morsels(
                &self,
                _projection: Option<&[usize]>,
                _filters: &[goose_ir::Expr],
                _morsel_size: usize,
            ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
                Ok((Vec::new(), ScanPlanStats::default()))
            }
            fn read_morsel(
                &self,
                _morsel: &IoMorsel,
                _batch_size: usize,
            ) -> exn::Result<Vec<RowVector>, IoError> {
                unreachable!("the table has no morsels")
            }
        }

        #[test]
        fn a_panicking_catalog_release_fails_host_and_simulated_streams() {
            for simulated in [false, true] {
                let (_runtime, context) = simulation(28);
                let _entered = simulated.then(|| context.enter());
                let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
                let plan = PhysicalPlan::Scan {
                    spec: TableScanSpec::new("panic_on_drop", schema.clone()),
                };
                // Only the stream owns the table, so its producer releases it last.
                let catalog = HashMap::from([(
                    "panic_on_drop".to_owned(),
                    Arc::new(PanicOnDrop { schema }) as Arc<dyn TableSource>,
                )]);
                let config = ExecutionConfig::default().with_num_drivers(2);
                let empty = HashMap::new();
                let ctx = ExecutionContext::local(&config, &empty);
                let mut stream = LocalStreamContext::capture(&ctx)
                    .unwrap()
                    .open(plan, catalog)
                    .unwrap();
                let error = stream.next().unwrap().unwrap_err();
                assert_eq!(error.code, goose_common::ErrorCode::Internal, "{error:?}");
                assert!(error.message.contains("panicked"), "{error:?}");
                assert!(stream.next().is_none());
            }
        }

        #[test]
        fn a_result_worker_that_stops_without_reporting_fails_the_stream() {
            let (_runtime, context) = simulation(29);
            let workers = Arc::new(ResultWorkers::new(1));
            let (sender, receiver) = mpsc::sync_channel::<PullItem>(1);
            let producer = workers
                .start(move || {
                    let _sender = sender;
                    panic!("injected result worker failure")
                })
                .unwrap();
            let mut stream = PhysicalPlanStream {
                source: Some(PullSource::Buffered {
                    receiver,
                    producer,
                    slot: Arc::new(PullSlot::new()),
                    resume: None,
                }),
                profile: None,
                cancelled: Arc::default(),
                parent_cancelled: None,
                deadline: QueryDeadline::default(),
                global: context,
            };
            let error = stream.next().unwrap().unwrap_err();
            assert_eq!(error.code, goose_common::ErrorCode::Internal, "{error:?}");
            assert!(error.message.contains("stopped"), "{error:?}");
            assert!(stream.next().is_none());
        }

        #[test]
        fn cancelling_a_simulated_stream_retires_its_suspended_producer() {
            let (_runtime, context) = simulation(30);
            let _entered = context.enter();
            let (plan, catalog) = large_table();
            let table = Arc::downgrade(&catalog["t"]);
            let config = ExecutionConfig::default()
                .with_num_drivers(2)
                .with_batch_size(ROWS);
            let pool = MemoryPool::new(1 << 20);
            let empty = HashMap::new();
            let ctx = ExecutionContext::local(&config, &empty).with_memory_pool(pool.clone());
            let mut stream = LocalStreamContext::capture(&ctx)
                .unwrap()
                .open(plan, catalog)
                .unwrap();
            assert!(stream.next().unwrap().is_ok());
            // The producer is suspended after its first batch and still owns the table.
            assert!(table.upgrade().is_some());
            stream.cancel_handle().cancel();
            // Without another pull, the producer has finished and released everything.
            assert!(table.upgrade().is_none());
            assert_eq!(pool.reserved_bytes(), 0);
            let error = stream.next().unwrap().unwrap_err();
            assert_eq!(error.code, goose_common::ErrorCode::Cancelled);
            assert!(stream.next().is_none());
        }
    }
}
