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

//! Lightweight event-driven stage DAG scheduler for stateless per-query coordinators.
//!
//! Replaces per-stage OS thread creation with a shared reusable session pool and
//! lifts artificial low-core `max_heavy` caps so lineage-free stages (independent dimension
//! builds, `UNION ALL` branches, uncorrelated subqueries) run concurrently across the cluster
//! while preserving critical-path priority ordering and fail-fast cancellation.

use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use super::DistributedError;
use super::stage_sessions::StageSessions;

/// Default maximum concurrent stages dispatched by one stateless per-query coordinator.
pub const DEFAULT_EVENT_DAG_CONCURRENCY: usize = 16;

/// One node in an event-driven stage DAG.
#[derive(Debug, Clone)]
pub struct EventDagNode<T> {
    /// Upstream stage indices that must complete before this stage becomes ready.
    pub deps: Vec<usize>,
    /// Lightweight / runtime-filter-producing stages take highest admission priority.
    pub is_lightweight: bool,
    /// Estimated input bytes used as secondary tie-breaker (smaller launches first).
    pub est_bytes: u64,
    /// Stage payload passed to the runner callback.
    pub payload: T,
}

/// Execution telemetry captured by [`EventDagExecutor::run`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct EventDagStats {
    pub stages_executed: usize,
    pub peak_concurrent_stages: usize,
    pub aborted_early: bool,
}

/// Reusable event-driven stage DAG runner backed by a bounded warm session pool.
pub struct EventDagExecutor {
    max_concurrent: usize,
    pool: Arc<StageSessions<Box<dyn FnOnce() + Send>>>,
}

impl EventDagExecutor {
    /// Creates an event-driven executor supporting up to `max_concurrent` parallel stages
    /// across reusable warm dispatch threads.
    pub fn new(max_concurrent: usize) -> Self {
        let cap = max_concurrent.clamp(1, 64);
        let warm = cap.min(8);
        let pool = StageSessions::new(
            cap.saturating_mul(2),
            warm,
            |job: Box<dyn FnOnce() + Send>| {
                job();
            },
        );
        Self {
            max_concurrent: cap,
            pool,
        }
    }

    /// Executes `nodes` in dependency order with lineage-free parallelism up to
    /// `self.max_concurrent`, calling `on_first_failure` once on the first error for fail-fast
    /// cluster cancellation.
    pub fn run<T, O, F, A>(
        &self,
        nodes: Vec<EventDagNode<T>>,
        run_stage: Arc<F>,
        on_first_failure: Arc<A>,
    ) -> Result<(Vec<O>, EventDagStats), DistributedError>
    where
        T: Send + 'static,
        O: Send + 'static,
        F: Fn(usize, T) -> Result<O, DistributedError> + Send + Sync + 'static,
        A: Fn() + Send + Sync + 'static,
    {
        let n = nodes.len();
        if n == 0 {
            return Ok((Vec::new(), EventDagStats::default()));
        }

        let mut downstream: Vec<Vec<usize>> = vec![Vec::new(); n];
        let mut pending = vec![0usize; n];
        let mut ready: Vec<usize> = Vec::new();
        let mut meta_light = Vec::with_capacity(n);
        let mut meta_bytes = Vec::with_capacity(n);
        let mut payloads: Vec<Option<T>> = Vec::with_capacity(n);

        for (i, node) in nodes.into_iter().enumerate() {
            let mut deps = node.deps;
            deps.sort_unstable();
            deps.dedup();
            for &dep in &deps {
                if dep >= n || dep == i {
                    return Err(DistributedError::internal(format!(
                        "Invalid stage DAG dependency {dep} -> {i}"
                    )));
                }
                downstream[dep].push(i);
            }
            pending[i] = deps.len();
            if deps.is_empty() {
                ready.push(i);
            }
            meta_light.push(node.is_lightweight);
            meta_bytes.push(node.est_bytes);
            payloads.push(Some(node.payload));
        }

        // Compute topological depth (and detect cycles upfront before launching any stage).
        let mut in_deg = pending.clone();
        let mut topo = Vec::with_capacity(n);
        let mut queue: Vec<usize> = (0..n).filter(|&i| in_deg[i] == 0).collect();
        while let Some(u) = queue.pop() {
            topo.push(u);
            for &v in &downstream[u] {
                in_deg[v] -= 1;
                if in_deg[v] == 0 {
                    queue.push(v);
                }
            }
        }
        if topo.len() != n {
            return Err(DistributedError::internal(
                "Cycle detected in distributed stage DAG",
            ));
        }
        let mut downstream_depth = vec![0usize; n];
        for &u in topo.iter().rev() {
            let mut best = 0usize;
            for &v in &downstream[u] {
                best = best.max(downstream_depth[v].saturating_add(1));
            }
            downstream_depth[u] = best;
        }

        let aborted = Arc::new(AtomicBool::new(false));
        let root_cause: Arc<parking_lot::Mutex<Option<DistributedError>>> =
            Arc::new(parking_lot::Mutex::new(None));
        let in_flight_live = Arc::new(AtomicUsize::new(0));
        let peak_concurrent = Arc::new(AtomicUsize::new(0));
        let (tx, rx) = mpsc::channel::<(usize, Result<O, DistributedError>)>();

        let mut outputs: Vec<Option<O>> = (0..n).map(|_| None).collect();
        let mut running = 0usize;
        let mut executed = 0usize;
        let mut first_error: Option<DistributedError> = None;

        while (!ready.is_empty() && first_error.is_none()) || running > 0 {
            while first_error.is_none() && running < self.max_concurrent && !ready.is_empty() {
                let best_pos = ready
                    .iter()
                    .enumerate()
                    .max_by_key(|&(_, &idx)| {
                        (
                            meta_light[idx],
                            downstream_depth[idx],
                            Reverse(meta_bytes[idx]),
                            Reverse(idx),
                        )
                    })
                    .map(|(pos, _)| pos)
                    .expect("ready is non-empty");
                let idx = ready.swap_remove(best_pos);
                let payload = payloads[idx].take().expect("one dispatch per stage");

                // Single-stage fast path: run inline with zero dispatch overhead when nothing
                // else is ready or running.
                if ready.is_empty() && running == 0 {
                    let cur = in_flight_live.fetch_add(1, Ordering::AcqRel) + 1;
                    peak_concurrent.fetch_max(cur, Ordering::Relaxed);
                    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        run_stage(idx, payload)
                    }))
                    .unwrap_or_else(|_| Err(DistributedError::internal("Stage task panicked")));
                    in_flight_live.fetch_sub(1, Ordering::Release);
                    executed += 1;
                    match res {
                        Ok(out) => {
                            outputs[idx] = Some(out);
                            for &child in &downstream[idx] {
                                pending[child] -= 1;
                                if pending[child] == 0 {
                                    ready.push(child);
                                }
                            }
                        }
                        Err(err) => {
                            if !aborted.swap(true, Ordering::AcqRel) {
                                *root_cause.lock() = Some(err.clone());
                                on_first_failure();
                            }
                            first_error = Some(err);
                        }
                    }
                    continue;
                }

                let tx = tx.clone();
                let run_ref = Arc::clone(&run_stage);
                let aborted_ref = Arc::clone(&aborted);
                let root_cause_ref = Arc::clone(&root_cause);
                let abort_cb = Arc::clone(&on_first_failure);
                let live_ref = Arc::clone(&in_flight_live);
                let peak_ref = Arc::clone(&peak_concurrent);
                let task: Box<dyn FnOnce() + Send> = Box::new(move || {
                    let res = if aborted_ref.load(Ordering::Acquire) {
                        Err(DistributedError::cancelled("Stage DAG aborted"))
                    } else {
                        let cur = live_ref.fetch_add(1, Ordering::AcqRel) + 1;
                        peak_ref.fetch_max(cur, Ordering::Relaxed);
                        let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            run_ref(idx, payload)
                        }))
                        .unwrap_or_else(|_| Err(DistributedError::internal("Stage task panicked")));
                        live_ref.fetch_sub(1, Ordering::Release);
                        out
                    };
                    if let Err(ref err) = res
                        && !aborted_ref.swap(true, Ordering::AcqRel)
                    {
                        *root_cause_ref.lock() = Some(err.clone());
                        abort_cb();
                    }
                    let _ = tx.send((idx, res));
                });

                if self.pool.push(task).is_err() {
                    if !aborted.swap(true, Ordering::AcqRel) {
                        on_first_failure();
                    }
                    first_error.get_or_insert_with(|| {
                        DistributedError::internal("Event DAG executor pool is closed")
                    });
                    break;
                }
                running += 1;
            }

            if running > 0 {
                let (idx, res) = rx.recv().map_err(|_| {
                    DistributedError::internal("Event DAG completion channel closed unexpectedly")
                })?;
                running -= 1;
                executed += 1;
                match res {
                    Ok(out) => {
                        outputs[idx] = Some(out);
                        if first_error.is_none() {
                            for &child in &downstream[idx] {
                                pending[child] -= 1;
                                if pending[child] == 0 {
                                    ready.push(child);
                                }
                            }
                        }
                    }
                    Err(err) => {
                        if first_error.is_none() {
                            first_error = Some(err);
                        }
                    }
                }
            }
        }

        if let Some(err) = root_cause.lock().take().or(first_error) {
            return Err(err);
        }

        let collected = outputs
            .into_iter()
            .map(|o| o.expect("every DAG stage produced an output"))
            .collect();
        Ok((
            collected,
            EventDagStats {
                stages_executed: executed,
                peak_concurrent_stages: peak_concurrent.load(Ordering::Relaxed),
                aborted_early: aborted.load(Ordering::Acquire),
            },
        ))
    }
}

impl Drop for EventDagExecutor {
    fn drop(&mut self) {
        self.pool.close();
    }
}
