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

//! Job-local membership and immutable intermediate fragment lineage.
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use parking_lot::Mutex;

use super::StageMembership;
use super::TcpExecEnv;
use super::coordinator::send_tracked_stage;
use crate::distributed::DistributedError;
use crate::distributed::partition_store::CompactPartitionTable;
use crate::distributed::partition_store::ExchangeDirectory;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::probe_worker;
use crate::distributed::transport::send_rpc_typed;
use crate::distributed::transport::spawn_rpc;

// Allow two replacements. Only recovery, never the initial scan, spends this budget.
const MAX_FRAGMENT_ATTEMPTS: usize = 3;
const FRAGMENT_RETRY_WINDOW: Duration = Duration::from_secs(3);

struct Members {
    opened: Vec<String>,
    // Stale acknowledgements still need cleanup, but cannot authorize placement.
    cleanup_only: HashSet<String>,
    instances: HashMap<String, u64>,
    affinity: HashMap<String, u64>,
    lost: HashSet<String>,
}

impl Members {
    fn affinity_id(&self, addr: &str) -> u64 {
        self.affinity
            .get(addr)
            .copied()
            .unwrap_or_else(|| crate::engine::affinity::path_hash(addr))
    }
}

#[derive(Default)]
struct FragmentFailures {
    write: Option<DistributedError>,
    transport: Option<DistributedError>,
}

fn is_exchange_write_error(error: &DistributedError) -> bool {
    let msg = error.message.as_str();
    msg.contains("OpenDAL write")
        || msg.contains("OpenDAL open shuffle writer")
        || msg.contains("Shuffle upload")
}

impl FragmentFailures {
    fn record(&mut self, error: DistributedError, object_write: bool) -> bool {
        let reported = object_write
            && error
                .report
                .as_ref()
                .is_some_and(|r| r.context.worker_id.is_some())
            && is_exchange_write_error(&error);
        if reported {
            self.write = Some(error);
        } else {
            self.transport = Some(error);
        }
        reported
    }

    fn take(&mut self) -> Option<DistributedError> {
        self.write.take().or_else(|| self.transport.take())
    }
}

struct Fragment {
    stage: u64,
    request: WireMessage,
    holder: String,
    instance: u64,
    output: Vec<BucketStat>,
    partition_table: Option<CompactPartitionTable>,
}

impl Fragment {
    /// Whole-bucket row digests cannot validate a replacement for a striped
    /// read, or guarantee that an order-sensitive producer chose the same rows.
    fn permits_local_replay(&self) -> bool {
        use goose_ir::Expr;
        use goose_ir::Partitioning;

        use crate::planner::PhysicalPlan;

        let WireMessage::RunStage {
            plan,
            outgoing: Some(out),
            ..
        } = &self.request
        else {
            return false;
        };
        let simple = |expr: &Expr| matches!(expr, Expr::Column { .. } | Expr::Literal(_));
        let mut stable = match &out.partitioning {
            Partitioning::RoundRobin(_) => false,
            Partitioning::Hash(keys, _) => keys.iter().all(simple),
            Partitioning::Single | Partitioning::Broadcast => true,
        };
        plan.visit(&mut |node| {
            stable &= match node {
                PhysicalPlan::Values { .. }
                | PhysicalPlan::EmptyRelation { .. }
                | PhysicalPlan::ExchangeSource { .. } => true,
                PhysicalPlan::Scan { spec } => spec.limit.is_none() && spec.filters.is_empty(),
                PhysicalPlan::Project { exprs, .. } => exprs.iter().all(simple),
                _ => false,
            };
        });
        stable
            && self
                .output
                .iter()
                .all(|s| s.output.is_none_or(|run| run.count <= 1))
    }
}

pub(super) struct StageRoster<'a> {
    pub(super) restart_required: AtomicBool,
    membership: Option<StageMembership<'a>>,
    members: Mutex<Members>,
    health_check: Mutex<Weak<OnceLock<()>>>,
    fragments: Mutex<HashMap<u64, Arc<Mutex<Fragment>>>>,
}

impl<'a> StageRoster<'a> {
    pub(super) fn new(initial: &[String], membership: Option<StageMembership<'a>>) -> Self {
        Self {
            restart_required: AtomicBool::new(false),
            membership,
            members: Mutex::new(Members {
                opened: initial.to_vec(),
                cleanup_only: HashSet::new(),
                instances: HashMap::new(),
                affinity: HashMap::new(),
                lost: HashSet::new(),
            }),
            health_check: Mutex::default(),
            fragments: Mutex::default(),
        }
    }

    pub(super) fn freeze_identities(
        &self,
        membership: StageMembership<'_>,
    ) -> Result<(), DistributedError> {
        let known = (membership.discover)()
            .into_iter()
            .map(|(addr, instance, id)| (addr, (instance, id)))
            .collect::<HashMap<_, _>>();
        let mut members = self.members.lock();
        for addr in members.opened.clone() {
            let (instance, id) = known.get(&addr).ok_or_else(|| {
                DistributedError::transport("Admitted worker is no longer available")
            })?;
            members.instances.insert(addr.clone(), *instance);
            members
                .affinity
                .insert(addr, crate::engine::affinity::path_hash(id));
        }
        Ok(())
    }

    pub(super) fn single_worker(&self, width: usize) -> bool {
        width == 1
            && self
                .membership
                .is_none_or(|membership| membership.capacity == 1)
    }

    pub(super) fn matches_instance(&self, addr: &str, instance: u64) -> bool {
        let members = self.members.lock();
        !members.lost.contains(addr) && members.instances.get(addr).is_none_or(|id| *id == instance)
    }

    pub(super) fn discovers_members(&self) -> bool {
        self.membership.is_some()
    }
    pub(super) fn opened(&self) -> Vec<String> {
        let m = self.members.lock();
        m.opened.iter().chain(&m.cleanup_only).cloned().collect()
    }

    pub(super) fn workers(
        &self,
        job: u64,
        credit_job: Option<&super::scan_credit::CreditJob>,
    ) -> Result<Vec<String>, DistributedError> {
        let mut m = self.members.lock();
        let Some(membership) = self.membership else {
            let live: Vec<_> = m
                .opened
                .iter()
                .filter(|addr| !m.lost.contains(*addr))
                .cloned()
                .collect();
            return if live.is_empty() {
                Err(DistributedError::transport(
                    "No eligible worker for the distributed stage",
                ))
            } else {
                Ok(live)
            };
        };
        let candidates = (membership.discover)();
        let capacity = membership.capacity;
        let mut available: Vec<(String, u64)> = Vec::new();
        for (addr, instance, identity) in candidates {
            if available.len() == capacity {
                break;
            }
            let replacement = m.instances.get(&addr).is_some_and(|old| *old != instance);
            if !replacement && m.lost.contains(&addr) {
                continue;
            }
            if replacement || !m.opened.contains(&addr) {
                let previous = m.instances.get(&addr).copied();
                let open = super::scan_credit::CreditJob::open_message(job, credit_job, &addr)?;
                let reply =
                    parking_lot::MutexGuard::unlocked(&mut m, || send_rpc_typed(&addr, &open));
                match reply {
                    Ok(WireMessage::Ack) => {
                        // Another fragment may have replaced the owner during OpenJob.
                        let current = m.instances.get(&addr).copied();
                        if (current != previous && current != Some(instance))
                            || (current == Some(instance) && m.lost.contains(&addr))
                            || !(membership.discover)()
                                .iter()
                                .any(|(a, id, _)| a == &addr && *id == instance)
                        {
                            if !m.opened.contains(&addr) {
                                m.cleanup_only.insert(addr.clone());
                            }
                            return Err(DistributedError::transport(
                                "Stage worker changed during admission",
                            ));
                        }
                        m.cleanup_only.remove(&addr);
                        if !m.opened.contains(&addr) {
                            m.opened.push(addr.clone());
                        }
                        m.lost.remove(&addr);
                    }
                    Err(e) if e.code == ErrorCode::Transport => continue,
                    Err(e) => return Err((*e).clone()),
                    _ => {
                        return Err(DistributedError::transport(
                            "Unexpected new stage worker response",
                        ));
                    }
                }
            }
            m.affinity
                .insert(addr.clone(), crate::engine::affinity::path_hash(&identity));
            m.instances.insert(addr.clone(), instance);
            available.push((addr, instance));
        }
        // Revalidate every selected worker after any unlocked admission RPCs so a
        // worker marked lost or replaced mid-loop is never returned in a stale roster.
        let available: Vec<String> = available
            .into_iter()
            .filter(|(addr, instance)| {
                m.instances.get(addr) == Some(instance) && !m.lost.contains(addr)
            })
            .map(|(addr, _)| addr)
            .collect();
        if available.is_empty() {
            return Err(DistributedError::transport(
                "No eligible worker for the distributed stage",
            ));
        }
        Ok(available)
    }

    pub(super) fn affinity_ring(&self, addrs: &[String]) -> Arc<[u64]> {
        let members = self.members.lock();
        addrs.iter().map(|addr| members.affinity_id(addr)).collect()
    }

    fn check_members(&self) {
        let check = {
            let mut current = self.health_check.lock();
            current.upgrade().unwrap_or_else(|| {
                let check = Arc::new(OnceLock::new());
                *current = Arc::downgrade(&check);
                check
            })
        };
        check.get_or_init(|| {
            let candidates = {
                let members = self.members.lock();
                members
                    .opened
                    .iter()
                    .filter(|addr| !members.lost.contains(*addr))
                    .map(|addr| (addr.clone(), members.instances.get(addr).copied()))
                    .collect::<Vec<_>>()
            };
            for batch in candidates.chunks(64) {
                std::thread::scope(|scope| {
                    for (addr, instance) in batch {
                        spawn_rpc(scope, || {
                            if probe_worker(addr).is_err() {
                                let mut members = self.members.lock();
                                if members.instances.get(addr).copied() == *instance {
                                    members.lost.insert(addr.clone());
                                }
                            }
                        });
                    }
                });
            }
        });
    }

    pub(super) fn refresh_inputs(
        &self,
        env: &TcpExecEnv<'_>,
        specs: &mut [IncomingExchangeSpec],
    ) -> Result<(), DistributedError> {
        for spec in specs {
            if env.stages.is_object_store_exchange(spec.exchange_id) || spec.pipelined {
                continue;
            }
            let mut attempts = std::collections::BTreeMap::<_, BTreeSet<_>>::new();
            for run in &spec.committed {
                attempts.entry(run.attempt).or_default().insert(run.bucket);
            }
            if attempts.is_empty() {
                continue;
            }
            let mut selected = Vec::new();
            let mut updated_tables: Vec<(String, CompactPartitionTable)> = Vec::new();
            for (attempt, buckets) in attempts {
                let entry = self
                    .fragments
                    .lock()
                    .get(&attempt)
                    .cloned()
                    .ok_or_else(|| {
                        DistributedError::data_corruption("Unknown committed fragment lineage")
                    })?;
                let mut source = entry.lock();
                let lost = {
                    let members = self.members.lock();
                    members.lost.contains(&source.holder)
                        || members
                            .instances
                            .get(&source.holder)
                            .is_some_and(|id| *id != source.instance)
                };
                if env.shuffle_spec.is_none() && lost {
                    let skew_striped = spec
                        .skew_slices
                        .iter()
                        .any(|slice| buckets.contains(&slice.bucket_id));
                    if skew_striped || !source.permits_local_replay() {
                        self.restart_required.store(true, Ordering::Release);
                        return Err(DistributedError::transport(
                            "Lost a committed fragment that requires a fresh execution",
                        ));
                    }
                    // Acyclic exchange dependencies permit different consumers to share this
                    // repair.
                    let (holder, instance, response) = self.dispatch(
                        env,
                        source.stage,
                        &source.holder,
                        &source.request,
                        true,
                        None,
                    )?;
                    let WireMessage::StageResult {
                        bucket_stats,
                        partition_table,
                        ..
                    } = response
                    else {
                        return Err(DistributedError::data_corruption(
                            "Invalid replayed fragment",
                        ));
                    };
                    let bag = |stats: &[BucketStat]| {
                        stats
                            .iter()
                            .map(|s| (s.bucket_id, s.rows, s.digest))
                            .collect::<BTreeSet<_>>()
                    };
                    if bag(&bucket_stats) != bag(&source.output)
                        || bucket_stats
                            .iter()
                            .any(|s| s.output.is_some_and(|r| r.count > 1))
                    {
                        self.restart_required.store(true, Ordering::Release);
                        return Err(DistributedError::new(
                            ErrorCode::CasConflict,
                            format!(
                                "Replayed stage {} fragment {} differs from its committed contents (rows {} -> {}, first differing buckets {:?})",
                                source.stage,
                                attempt,
                                source.output.iter().map(|s| s.rows).sum::<u64>(),
                                bucket_stats.iter().map(|s| s.rows).sum::<u64>(),
                                bag(&source.output)
                                    .symmetric_difference(&bag(&bucket_stats))
                                    .take(2)
                                    .collect::<Vec<_>>()
                            ),
                        ));
                    }
                    // Preflight may refresh this same request again before dispatch.
                    // Its selected runs now refer to the new physical attempt.
                    if let Some(new_attempt) = bucket_stats
                        .iter()
                        .find_map(|stat| stat.output.map(|r| r.attempt))
                        .or_else(|| partition_table.as_ref().map(|t| t.attempt_id))
                    {
                        self.fragments.lock().insert(new_attempt, entry.clone());
                    }
                    source.output = bucket_stats;
                    source.partition_table = partition_table;
                    source.holder = holder;
                    source.instance = instance;
                }
                if let Some(table) = source.partition_table.clone() {
                    updated_tables.push((source.holder.clone(), table));
                }
                for run in source.output.iter().filter_map(|s| s.output) {
                    if buckets.contains(&run.bucket) {
                        let idx = run.fragment as usize;
                        if idx >= spec.producer_addrs.len() {
                            spec.producer_addrs.resize(idx + 1, String::new());
                        }
                        spec.producer_addrs[idx] = source.holder.clone();
                        selected.push(run);
                    }
                }
            }
            if let Some(dir_bytes) = spec.pull_directory.as_deref()
                && !updated_tables.is_empty()
            {
                let mut dir =
                    ExchangeDirectory::decode_bytes(dir_bytes).map_err(|e| (*e).clone())?;
                let mut changed = false;
                for (holder, table) in updated_tables {
                    let needs_update = dir
                        .entries
                        .iter()
                        .find(|e| e.producer_id == table.producer_id)
                        .is_none_or(|e| {
                            e.attempt_id != table.attempt_id
                                || dir.producer_addrs.get(e.addr_idx as usize) != Some(&holder)
                        });
                    if needs_update {
                        dir.replace_producer(table.producer_id, holder, table);
                        changed = true;
                    }
                }
                if changed {
                    spec.pull_directory = Some(dir.freeze().wire_arc());
                }
            }
            selected.sort_by_key(|r| (r.bucket, r.fragment));
            spec.committed = selected;
        }
        Ok(())
    }

    fn dispatch(
        &self,
        env: &TcpExecEnv<'_>,
        stage: u64,
        preferred: &str,
        template: &WireMessage,
        replay: bool,
        pinned: Option<u64>,
    ) -> Result<(String, u64, WireMessage), DistributedError> {
        let live_input = matches!(template, WireMessage::RunStage { incoming_exchanges, .. }
            if incoming_exchanges.iter().any(|input| input.pipelined));
        if replay && live_input {
            return Err(DistributedError::transport(
                "Lost the committed output of a live exchange pair",
            ));
        }
        let object_write = matches!(template, WireMessage::RunStage { outgoing: Some(out), .. }
            if out.object_store.is_some());
        let mut tried = HashSet::new();
        let mut failures = FragmentFailures::default();
        let _query = env.config.query_deadline.enter();
        let mut recovery = None;
        let expired = |start: Instant| {
            start.elapsed() >= FRAGMENT_RETRY_WINDOW
                || QueryDeadline::current().remaining_ms() == Some(0)
        };
        let mut read_views = HashSet::new();
        for number in 1..=MAX_FRAGMENT_ATTEMPTS {
            env.stages.check_aborted()?;
            if recovery.as_ref().is_some_and(|&(start, _)| expired(start)) {
                break;
            }
            // A prepared stage can only use the generation that owns its live inbox.
            // Rediscovery could reopen the job on a replacement at the same address.
            let mut workers = if pinned.is_some() {
                vec![preferred.to_owned()]
            } else {
                self.workers(env.job_id, env.credit_job)
                    .map_err(|e| failures.take().unwrap_or(e))?
            };
            workers.sort_by_key(|w| w != preferred);
            let mut message = template.clone();
            let WireMessage::RunStage {
                outgoing,
                worker_id,
                num_workers,
                incoming_exchanges,
                split_policy,
                deadline,
                ..
            } = &mut message
            else {
                return Err(DistributedError::internal(
                    "Replay requires a fixed logical fragment",
                ));
            };
            if pinned.is_none() {
                self.refresh_inputs(env, incoming_exchanges)
                    .map_err(|e| failures.write.take().unwrap_or(e))?;
            }
            if let Some((start, _)) = &recovery {
                if expired(*start) {
                    break;
                }
                *deadline = QueryDeadline::current();
            }
            // A live worker can retry a transient store failure once alternatives run out.
            if object_write && workers.iter().all(|a| tried.contains(a)) {
                tried.clear();
            }
            let Some(addr) = workers.into_iter().find(|a| !tried.contains(a)) else {
                return Err(failures.take().unwrap_or_else(|| {
                    DistributedError::transport("No worker can complete this fragment")
                }));
            };
            let instance = {
                let members = self.members.lock();
                if let Some(policy) = split_policy {
                    policy.replay_off_owner = policy
                        .worker_ring
                        .get(*worker_id)
                        .is_some_and(|expected| *expected != members.affinity_id(&addr));
                }
                pinned
                    .or_else(|| members.instances.get(&addr).copied())
                    .unwrap_or_default()
            };

            let attempt = super::next_distributed_job_id();
            if let Some(out) = outgoing {
                if let Some(store) = env.shuffle_store {
                    store.register_attempt(goose_vector::ShuffleSegmentId {
                        job: env.job_id,
                        attempt,
                        fragment: *worker_id as u32,
                    });
                }
                out.attempt = Some(attempt);
                if replay {
                    out.filter_keys.clear();
                }
                out.local_target_idx = if out.object_store.is_none() {
                    out.target_addrs.iter().position(|target| target == &addr)
                } else {
                    None
                };
            }
            let (shard, width) = (*worker_id, *num_workers);
            let mut response = send_tracked_stage(
                env,
                &addr,
                &message,
                Some(attempt),
                replay || recovery.is_some(),
            );
            let (committed, scanned_splits, output_chunks) = match &response {
                Ok(WireMessage::StageResult {
                    profile,
                    bucket_stats,
                    ..
                }) => (
                    true,
                    profile.sum_scan_metric(|m| m.morsels_processed),
                    bucket_stats
                        .iter()
                        .filter_map(|s| s.output)
                        .map(|r| r.count)
                        .sum(),
                ),
                _ => (false, 0, 0),
            };
            let failed_at_ms = response.as_mut().err().map(|error| {
                let time = GlobalContext::current().now_unix_millis().max(0) as u64;
                if object_write {
                    error.message = format!(
                        "{} (attempt {attempt} failed at {time} ms since epoch)",
                        error.message
                    );
                }
                time
            });
            goose_vector::ScanByteBudget::current().record_fragment(
                goose_vector::FragmentAttempt {
                    stage,
                    shard,
                    width,
                    attempt,
                    worker: addr.clone(),
                    replay: replay || recovery.is_some(),
                    committed,
                    error: response
                        .as_ref()
                        .err()
                        .map(|e| goose_ir::error::truncate_utf8(&e.message, 2048)),
                    failed_at_ms,
                    scanned_splits,
                    output_chunks,
                },
            );
            match response {
                Ok(response) => return Ok((addr, instance, response)),
                Err(e)
                    if e.code == ErrorCode::Cancelled
                        && recovery.is_some()
                        && (object_write || QueryDeadline::current().remaining_ms() == Some(0)) =>
                {
                    break;
                }
                Err(e) if e.code == ErrorCode::Transport && !live_input && pinned.is_none() => {
                    if matches!(
                        template,
                        WireMessage::RunStage {
                            stream_results: true,
                            ..
                        }
                    ) && env
                        .output_started
                        .load(std::sync::atomic::Ordering::Acquire)
                    {
                        return Err(e);
                    }
                    let reported_write = failures.record(e, object_write);
                    if number == MAX_FRAGMENT_ATTEMPTS {
                        break;
                    }
                    // Share the deadline across probes, input repairs and replacement RPCs.
                    recovery.get_or_insert_with(|| {
                        let limit =
                            QueryDeadline::after_ms(Some(FRAGMENT_RETRY_WINDOW.as_millis() as u64));
                        (Instant::now(), limit.enter())
                    });
                    if reported_write {
                        tried.insert(addr);
                        continue;
                    }
                    let lost_input = match &message {
                        WireMessage::RunStage {
                            incoming_exchanges, ..
                        } => incoming_exchanges
                            .iter()
                            .flat_map(|s| &s.committed)
                            .map(|r| r.attempt)
                            .collect::<Vec<_>>(),
                        _ => unreachable!(),
                    };
                    self.check_members();
                    let m = self.members.lock();
                    // An upstream holder disappeared. The consumer itself can be retried
                    // after replacing precisely that input in its read view.
                    if m.lost.contains(&addr) || !read_views.insert((addr.clone(), lost_input)) {
                        tried.insert(addr);
                    }
                }
                Err(e) if e.code == ErrorCode::Timeout => return Err(failures.write.unwrap_or(e)),
                Err(e) => return Err(e),
            }
        }
        Err(failures
            .take()
            .expect("only a failed fragment enters recovery"))
    }

    pub(super) fn run_fragment(
        &self,
        env: &TcpExecEnv<'_>,
        stage: u64,
        preferred: &str,
        request: WireMessage,
        pinned: Option<u64>,
    ) -> Result<(String, WireMessage), DistributedError> {
        let (holder, instance, response) =
            self.dispatch(env, stage, preferred, &request, false, pinned)?;
        if let WireMessage::StageResult {
            bucket_stats,
            partition_table,
            ..
        } = &response
            && let Some(attempt) = bucket_stats
                .iter()
                .find_map(|s| s.output.map(|r| r.attempt))
                .or_else(|| partition_table.as_ref().map(|t| t.attempt_id))
        {
            let entry = Fragment {
                stage,
                request,
                holder: holder.clone(),
                instance,
                // Replay uses the bucket manifest and its digest. The consumer
                // plan already owns the admitted membership from the first run.
                output: bucket_stats
                    .iter()
                    .map(|s| BucketStat {
                        key_ranges: Vec::new(),
                        ..*s
                    })
                    .collect(),
                partition_table: partition_table.clone(),
            };
            self.fragments
                .lock()
                .insert(attempt, Arc::new(Mutex::new(entry)));
        }
        Ok((holder, response))
    }
}

#[cfg(test)]
mod tests {
    use super::StageMembership;
    use super::StageRoster;
    use crate::ExecutionConfig;
    use crate::distributed::cluster::WorkerNode;

    #[test]
    fn replacement_disconnect_preserves_the_latest_worker_write_failure() {
        use super::DistributedError;
        use super::FragmentFailures;

        let mut failures = FragmentFailures::default();
        for time in [1, 2] {
            let error = DistributedError::transport(format!(
                "OpenDAL write shuffle segment failed for 's3://b/seg': HTTP 500 rejected at {time}"
            ))
            .with_context(goose_ir::ErrorContext {
                worker_id: Some("writer".into()),
                ..Default::default()
            });
            assert!(failures.record(error, true));
        }
        assert!(!failures.record(DistributedError::transport("connection lost"), true));
        assert_eq!(
            failures.take().unwrap().message,
            "OpenDAL write shuffle segment failed for 's3://b/seg': HTTP 500 rejected at 2"
        );
    }

    #[test]
    fn stalled_admission_does_not_block_cancellation_or_install_a_stale_generation() {
        use std::net::TcpListener;
        use std::sync::atomic::AtomicU64;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        use crate::distributed::protocol::WireMessage;
        use crate::distributed::transport::read_frame;
        use crate::distributed::transport::write_frame;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let generation = AtomicU64::new(1);
        let discover = || {
            vec![(
                addr.clone(),
                generation.load(Ordering::Acquire),
                addr.clone(),
            )]
        };
        let roster = StageRoster::new(
            &[],
            Some(StageMembership {
                capacity: 1,
                discover: &discover,
            }),
        );
        std::thread::scope(|scope| {
            let admission = scope.spawn(|| roster.workers(1, None));
            let (mut conn, _) = listener.accept().unwrap();
            assert!(matches!(
                read_frame(&mut conn).unwrap(),
                WireMessage::OpenJob { .. }
            ));
            assert!(
                roster
                    .members
                    .try_lock_for(Duration::from_secs(1))
                    .is_some()
            );
            assert!(roster.opened().is_empty());
            generation.store(2, Ordering::Release);
            write_frame(&mut conn, &WireMessage::Ack).unwrap();
            assert!(admission.join().unwrap().is_err());
            assert!(roster.members.lock().instances.is_empty());
        });
    }

    #[test]
    fn health_check_contacts_every_member_before_waiting_for_replies() {
        use std::net::TcpListener;
        use std::sync::mpsc;
        use std::time::Duration;

        use crate::distributed::protocol::WireMessage;
        use crate::distributed::transport::read_frame;
        use crate::distributed::transport::write_frame;

        let sockets = [(); 3].map(|_| TcpListener::bind("127.0.0.1:0").unwrap());
        let addrs = sockets
            .each_ref()
            .map(|s| s.local_addr().unwrap().to_string());
        let roster = StageRoster::new(&addrs, None);
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            for (index, socket) in sockets.into_iter().enumerate() {
                let tx = tx.clone();
                scope.spawn(move || {
                    let (mut conn, _) = socket.accept().unwrap();
                    assert!(matches!(
                        read_frame(&mut conn).unwrap(),
                        WireMessage::Ping { .. }
                    ));
                    tx.send((index, conn)).unwrap();
                });
            }
            scope.spawn(|| roster.check_members());
            // Hold all replies until all three pings arrive. Closing the last
            // connection represents a peer lost while the probe is in flight.
            let replies: Vec<_> = (0..3)
                .map(|_| rx.recv_timeout(Duration::from_secs(3)).unwrap())
                .collect();
            scope.spawn(|| roster.check_members());
            let deadline = fastant::Instant::now() + Duration::from_secs(3);
            while roster.health_check.lock().strong_count() != 2 {
                assert!(
                    fastant::Instant::now() < deadline,
                    "second check did not join the first"
                );
                std::thread::yield_now();
            }
            for (index, mut conn) in replies {
                if index < 2 {
                    write_frame(
                        &mut conn,
                        &WireMessage::Pong {
                            instance_id: 1,
                            cpu_cores: 1,
                            slot_capacity: 1,
                            active_tasks: 0,
                        },
                    )
                    .unwrap();
                }
            }
        });
        assert_eq!(roster.workers(1, None).unwrap(), addrs[..2]);
    }

    #[test]
    fn frozen_interactive_roster_uses_registered_cache_ids_without_adding_workers() {
        let initial = vec!["first:10".to_string(), "second:20".to_string()];
        let candidates = || {
            vec![
                ("spare:30".into(), 3, "extra".into()),
                (initial[1].clone(), 2, "b".into()),
                (initial[0].clone(), 1, "a".into()),
            ]
        };
        let membership = StageMembership {
            capacity: 2,
            discover: &candidates,
        };
        let roster = StageRoster::new(&initial, None);
        roster.freeze_identities(membership).unwrap();
        assert_eq!(roster.workers(1, None).unwrap(), initial);
        assert_eq!(
            &*roster.affinity_ring(&initial),
            &[
                crate::engine::affinity::path_hash("a"),
                crate::engine::affinity::path_hash("b")
            ]
        );
        assert!(!roster.discovers_members());
    }

    fn root_pair() -> crate::planner::PhysicalPlan {
        crate::planner::PhysicalPlan::Exchange {
            input: Box::new(crate::planner::PhysicalPlan::Values {
                schema: goose_ir::Schema::new(vec![goose_ir::Field::new(
                    "x",
                    goose_ir::DataType::Int64,
                    false,
                )]),
                rows: vec![vec![goose_ir::ScalarValue::Int64(17)]],
            }),
            partitioning: goose_ir::Partitioning::Single,
        }
    }

    fn interior_pair() -> crate::planner::PhysicalPlan {
        use crate::planner::PhysicalPlan;
        // The root UNION cannot form a live pair. This Sort consumes the inner
        // exchange fully and commits its result to the outer exchange.
        let input = root_pair();
        let schema = input.schema();
        let sorted = PhysicalPlan::Sort {
            input: Box::new(input),
            exprs: vec![goose_ir::SortExpr::new(goose_ir::col("x"), true, false)],
        };
        PhysicalPlan::Union {
            inputs: vec![
                PhysicalPlan::Exchange {
                    input: Box::new(sorted),
                    partitioning: goose_ir::Partitioning::Single,
                },
                PhysicalPlan::EmptyRelation {
                    produce_one_row: false,
                    schema: schema.clone(),
                },
            ],
            schema,
        }
    }

    #[test]
    fn auto_root_pair_does_not_restart_after_output() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        let workers: [_; 2] = std::array::from_fn(|_| {
            WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap()
        });
        let addrs = workers.each_ref().map(|w| w.addr());
        let candidates = || {
            workers
                .iter()
                .map(|w| (w.addr(), w.instance_id(), w.addr()))
                .collect()
        };
        let config =
            ExecutionConfig::default().with_execution_mode(crate::ExecutionMode::DistributedTcp {
                worker_addrs: addrs.to_vec(),
            });
        let calls = Arc::new(AtomicUsize::default());
        let count = calls.clone();
        let output: crate::engine::RootOutput = Arc::new(move |batch| {
            assert_eq!(batch.get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
            count.fetch_add(1, Ordering::Relaxed);
            Err(crate::ExecError::new(goose_ir::ErrorCode::Transport, "output failed").into())
        });
        for plan in [root_pair(), interior_pair()] {
            let before = calls.load(Ordering::Relaxed);
            let err = crate::Coordinator::default()
                .execute_plan_with_output(
                    &plan,
                    &config,
                    &Default::default(),
                    None,
                    None,
                    Some(StageMembership {
                        capacity: 2,
                        discover: &candidates,
                    }),
                    Some(&output),
                )
                .unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::Transport);
            assert_eq!(calls.load(Ordering::Relaxed), before + 1);
        }
    }

    #[test]
    fn auto_root_pair_restarts_on_survivor_before_output() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::AtomicU64;
        use std::sync::atomic::Ordering;

        use crate::distributed::protocol::WireMessage;
        let budget = goose_vector::ScanByteBudget::tracked(Some(100));
        budget.charge(3).unwrap();
        let first = Arc::new(AtomicU64::new(0));
        let lost = Arc::new(AtomicBool::new(false));
        let shutdown = Arc::new(AtomicBool::new(false));
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let failed = socket.local_addr().unwrap().to_string();
        let listener =
            crate::distributed::transport::start_listener(socket, shutdown.clone(), false, {
                let budget = budget.clone();
                let first = first.clone();
                let lost = lost.clone();
                move |message| match message {
                    WireMessage::OpenJob { job_id, .. } => {
                        first.store(job_id, Ordering::Relaxed);
                        WireMessage::Ack
                    }
                    WireMessage::PreparePipelineStage { reserve: true, .. } => {
                        budget.charge(7).unwrap();
                        lost.store(true, Ordering::Release);
                        WireMessage::Error {
                            code: goose_ir::ErrorCode::Transport,
                            message: "producer lost".into(),
                            report: None,
                        }
                    }
                    _ => WireMessage::Ack,
                }
            })
            .unwrap();
        let healthy = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
        let addrs = vec![failed, healthy.addr()];
        let candidates = || {
            addrs
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != 0 || !lost.load(Ordering::Acquire))
                .map(|(i, addr)| {
                    (
                        addr.clone(),
                        if i == 1 { healthy.instance_id() } else { 1 },
                        addr.clone(),
                    )
                })
                .collect()
        };
        let cfg =
            ExecutionConfig::default().with_execution_mode(crate::ExecutionMode::DistributedTcp {
                worker_addrs: addrs.clone(),
            });
        let missing = crate::planner::PhysicalPlan::Exchange {
            input: Box::new(crate::planner::PhysicalPlan::Scan {
                spec: goose_ir::TableScanSpec::new("missing", Default::default()),
            }),
            partitioning: goose_ir::Partitioning::Single,
        };
        let membership = StageMembership {
            capacity: 2,
            discover: &candidates,
        };
        let error = crate::Coordinator::default()
            .execute_plan_with_stage_membership(
                &missing,
                &cfg,
                &Default::default(),
                None,
                None,
                Some(membership),
            )
            .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::TableNotFound);
        assert!(
            !lost.load(Ordering::Acquire),
            "preflight must precede seat reservations"
        );
        let _scope = budget.enter();
        for plan in [root_pair(), interior_pair()] {
            lost.store(false, Ordering::Release);
            let (rows, profile) = crate::Coordinator::default()
                .execute_plan_with_stage_membership(
                    &plan,
                    &cfg,
                    &Default::default(),
                    None,
                    None,
                    Some(membership),
                )
                .unwrap();
            assert!(profile.shuffle.as_ref().unwrap().prior_attempt_missing);
            assert!(lost.load(Ordering::Acquire));
            assert_ne!(
                first.load(Ordering::Relaxed),
                budget.distributed_execution_id().unwrap()
            );
            assert_eq!(rows.iter().map(|b| b.num_rows).sum::<usize>(), 1);
            assert_eq!(rows[0].get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
            assert_eq!(budget.charged_bytes(), Some(3));
        }
        shutdown.store(true, Ordering::Release);
        listener.thread().unpark();
        listener.join().unwrap();
    }

    #[test]
    fn loss_of_committed_interior_pair_restarts_whole_unpublished_query_once() {
        use std::sync::OnceLock;

        let workers: [_; 2] = std::array::from_fn(|_| {
            WorkerNode::start(
                "127.0.0.1:0",
                ExecutionConfig::default().with_num_drivers(2),
            )
            .unwrap()
        });
        let addrs = workers.each_ref().map(WorkerNode::addr);
        let config =
            ExecutionConfig::default().with_execution_mode(crate::ExecutionMode::DistributedTcp {
                worker_addrs: addrs.to_vec(),
            });
        let budget = goose_vector::ScanByteBudget::tracked(Some(100));
        budget.charge(3).unwrap();
        let _scope = budget.enter();
        let replacement = OnceLock::new();
        let discover = || {
            if replacement.get().is_none()
                && let Some(attempt) = budget
                    .fragment_attempts()
                    .into_iter()
                    .find(|a| a.committed && a.output_chunks > 0)
            {
                replacement.get_or_init(|| {
                    budget.charge(9).unwrap();
                    (attempt.worker, budget.distributed_execution_id().unwrap())
                });
            }
            workers
                .iter()
                .map(|w| {
                    let changed = replacement.get().is_some_and(|(lost, job)| {
                        *lost == w.addr() && Some(*job) == budget.distributed_execution_id()
                    });
                    (
                        w.addr(),
                        w.instance_id().wrapping_add(u64::from(changed)),
                        w.addr(),
                    )
                })
                .collect()
        };
        let (rows, _) = crate::Coordinator::default()
            .execute_plan_with_stage_membership(
                &interior_pair(),
                &config,
                &Default::default(),
                None,
                None,
                Some(StageMembership {
                    capacity: 2,
                    discover: &discover,
                }),
            )
            .unwrap();
        let (_, old_job) = replacement
            .get()
            .expect("live pair must publish a retained output");
        assert_ne!(budget.distributed_execution_id(), Some(*old_job));
        assert_eq!(budget.charged_bytes(), Some(3));
        assert_eq!(rows.iter().map(|b| b.num_rows).sum::<usize>(), 1);
        assert_eq!(rows[0].get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
        for worker in &workers {
            assert_eq!(worker.active_tasks(), 0);
        }
    }

    #[test]
    fn pair_repairs_committed_predecessor_before_taking_both_worker_slots() {
        use std::sync::OnceLock;

        use crate::planner::PhysicalPlan;

        let host = goose_ir::GlobalContext::builder_from_host()
            .cgroup_memory_limit_bytes(Some(1 << 30))
            .build();
        let _host = host.enter();
        let limits = ExecutionConfig::default().with_memory_limit_bytes(Some(256 << 20));
        assert_eq!(
            crate::distributed::worker_capacity(limits.num_drivers, limits.memory_limit_bytes),
            2
        );
        let workers: [_; 2] =
            std::array::from_fn(|_| WorkerNode::start("127.0.0.1:0", limits.clone()).unwrap());
        let mut config = limits.with_execution_mode(crate::ExecutionMode::DistributedTcp {
            worker_addrs: workers.each_ref().map(WorkerNode::addr).to_vec(),
        });
        config.query_deadline = goose_vector::QueryDeadline::after_ms(Some(5000));
        let budget = goose_vector::ScanByteBudget::tracked(None);
        let _scope = budget.enter();
        let first_job = OnceLock::new();
        // Replace the holder of the nonempty VALUES fragment after its first commit.
        // Its successor needs this exact run to start the subsequent live pair.
        let discover = || {
            if budget
                .fragment_attempts()
                .iter()
                .any(|a| a.committed && a.output_chunks > 0)
            {
                first_job.get_or_init(|| budget.distributed_execution_id().unwrap());
            }
            workers
                .iter()
                .enumerate()
                .map(|(i, w)| {
                    let old = i == 0 && first_job.get().is_none();
                    (
                        w.addr(),
                        w.instance_id().wrapping_sub(u64::from(old)),
                        w.addr(),
                    )
                })
                .collect()
        };
        let mut plan = interior_pair();
        let PhysicalPlan::Union { inputs, .. } = &mut plan else {
            unreachable!()
        };
        let PhysicalPlan::Exchange { input, .. } = &mut inputs[0] else {
            unreachable!()
        };
        let PhysicalPlan::Sort { input, .. } = input.as_mut() else {
            unreachable!()
        };
        **input = PhysicalPlan::Exchange {
            input: Box::new(root_pair()),
            partitioning: goose_ir::Partitioning::Single,
        };
        let (rows, _) = crate::Coordinator::default()
            .execute_plan_with_stage_membership(
                &plan,
                &config,
                &Default::default(),
                None,
                None,
                Some(StageMembership {
                    capacity: 2,
                    discover: &discover,
                }),
            )
            .unwrap();
        assert_eq!(first_job.get().copied(), budget.distributed_execution_id());
        let attempts = budget.fragment_attempts();
        let replay = attempts.iter().find(|a| a.committed && a.replay).unwrap();
        let crate::distributed::protocol::WireMessage::WorkerSlots { snapshot, .. } =
            crate::distributed::transport::send_rpc(
                &replay.worker,
                &crate::distributed::protocol::WireMessage::ReadWorkerSlots { after: 0 },
            )
            .unwrap()
        else {
            unreachable!()
        };
        let last_replay = snapshot
            .events
            .iter()
            .rposition(|e| e.stage == replay.stage)
            .unwrap();
        let first_pair = snapshot
            .events
            .iter()
            .position(|e| e.stage != replay.stage)
            .unwrap();
        assert!(
            last_replay < first_pair,
            "predecessor replay must release its seat before pair admission"
        );
        assert_eq!(
            (snapshot.capacity, snapshot.peak, snapshot.occupied),
            (2, 2, 0)
        );
        assert_eq!(rows.iter().map(|b| b.num_rows).sum::<usize>(), 1);
        assert_eq!(rows[0].get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
    }

    #[test]
    fn stage_capacity_keeps_a_spare_available_to_replace_a_failed_member() {
        let mut workers: [_; 3] = std::array::from_fn(|_| {
            WorkerNode::start(
                "127.0.0.1:0",
                ExecutionConfig::default().with_num_drivers(1),
            )
            .unwrap()
        });
        let addrs = workers.each_ref().map(|w| w.addr());
        let candidates = || {
            addrs
                .iter()
                .cloned()
                .map(|addr| (addr.clone(), 1, addr))
                .collect()
        };
        let roster = StageRoster::new(
            &addrs[..2],
            Some(StageMembership {
                capacity: 2,
                discover: &candidates,
            }),
        );
        assert_eq!(roster.workers(1, None).unwrap(), addrs[..2]);
        assert_eq!(roster.opened(), addrs[..2]);
        workers[0].stop();
        roster.check_members();
        assert_eq!(roster.workers(1, None).unwrap(), addrs[1..]);
    }

    #[test]
    fn worker_read_error_does_not_overwrite_prior_exchange_write_error() {
        let with_worker = |msg: &str| {
            let mut err = super::DistributedError::transport(msg);
            let mut report = goose_ir::ErrorReport::new(goose_ir::ErrorCode::Transport, msg);
            report.context.worker_id = Some("worker-1".into());
            err.report = Some(Box::new(report));
            err
        };
        let mut failures = super::FragmentFailures::default();
        assert!(failures.record(
            with_worker("OpenDAL write failed for 's3://b/m': HTTP 500 Internal"),
            true,
        ));
        assert!(!failures.record(
            with_worker("OpenDAL read_range failed for 's3://b/input.parquet': reset"),
            true,
        ));
        let final_err = failures.take().unwrap();
        assert!(
            final_err.message.contains("HTTP 500"),
            "expected preserved exchange write error, got: {}",
            final_err.message
        );
    }
}
