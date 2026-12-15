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

//! In-process multi-worker stage executor sharing the distributed stage graph.

use super::*;
use crate::operators::exchange::CompiledPartitioning;
use crate::spill_arbiter::CheckCancelled;

/// Local and TCP stages consume the same graph, with local inboxes preserving
/// each shared producer's worker ownership.
pub(super) struct LocalStages<'a> {
    pub(super) execution: u64,
    pub(super) workers: usize,
    pub(super) state: &'a StageExchanges<'a>,
    pub(super) config: &'a ExecutionConfig,
    pub(super) inboxes: StageInboxes,
    pub(super) output: Option<&'a crate::engine::RootOutput>,
}

impl LocalStages<'_> {
    pub(super) fn execute(
        &self,
        plan: &PhysicalPlan,
        layouts: &super::super::stage_layout::Layouts,
        runtime: Option<&Arc<dyn SinkRuntime>>,
    ) -> Result<QueryRows, DistributedError> {
        let sink = runtime_for_sink(plan, runtime)?;
        let mut plan = match sink {
            Some(rt) => constrain_custom_sink_stage(plan, rt.as_ref(), self.workers).into_owned(),
            None => plan.clone(),
        };
        self.state
            .resolve(&mut plan, self.workers, layouts, &|child, eid, part| {
                let (_, profile, _) = self.dispatch(child, Some((eid, part)), None)?;
                self.state.record_exchange_profile(eid, profile);
                Ok(())
            })?;
        crate::planner::build_side::prepare(&mut plan, self.state.catalog);
        let Some(runtime) = sink else {
            let (rows, profile, _) = self.dispatch(&plan, None, None)?;
            return Ok((rows, profile, None));
        };
        run_staged_sink(&plan, runtime, self.state, |_, run_id| {
            let (_, profile, outcomes) = self.dispatch(&plan, None, Some((runtime, run_id)))?;
            Ok((profile, StagedOutcomes::Local(outcomes)))
        })
    }

    pub(super) fn dispatch(
        &self,
        plan: &PhysicalPlan,
        outgoing: Option<(u64, Partitioning)>,
        sink: Option<(&Arc<dyn SinkRuntime>, &str)>,
    ) -> Result<StageRows<Vec<u8>>, DistributedError> {
        let single_sink = matches!((plan,sink),(PhysicalPlan::Sink{spec,..},Some((rt,_))) if rt.is_single_file_target(spec));
        let sources = FragmentSources::inspect(plan, self.state);
        let single_reader = outgoing
            .as_ref()
            .is_some_and(|(id, _)| self.state.single_reader_outputs.lock().contains(id));
        let n = if single_sink || single_reader || sources.single {
            1
        } else {
            self.workers
        };
        let _progress = goose_vector::ScanByteBudget::current().enter_stage();
        let stage = self.state.next_stage.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();
        let cfg = self
            .config
            .clone()
            .with_execution_mode(ExecutionMode::Local);
        let mut split_policy = self.config.stage_split_policy(n);
        if n > 1 && sources.has_leaf {
            // A local join can remove different groups on each worker. Use logical
            // worker IDs for stable ownership before any worker publishes its filter.
            let mut has_join = false;
            plan.visit(&mut |node| has_join |= matches!(node, PhysicalPlan::HashJoin { .. }));
            if has_join {
                split_policy.worker_ring = (0..n as u64).collect();
                split_policy.all_loopback = true;
            }
        }
        let exchange = outgoing.as_ref().map(|(eid, part)| {
            (
                *eid,
                part,
                CompiledPartitioning::new(part).with_pool(Some(&self.state.coordinator_pool)),
            )
        });
        let run = |wid: usize| -> exn::Result<_, ExecError> {
            let started = Instant::now();
            let mut cfg = cfg.clone();
            cfg.scan_byte_budget =
                cfg.scan_byte_budget
                    .with_scan_shard(self.execution, stage, wid, n);
            let mut ctx = ExecutionContext::local(&cfg, self.state.catalog);
            ctx.cancelled = Some(&self.state.cancelled);
            ctx.parent_cancelled = self.state.parent_cancelled;
            ctx.shared_cancelled = Some(self.state.cancelled.clone());
            ctx.worker_shard = Some((wid, n));
            ctx.stage_split_policy = Some(split_policy.clone());
            ctx.exchange_override = Some(build_in_process_exchange_override(
                &sources.exchanges,
                &self.inboxes,
                wid,
            ));
            if let Some((rt, id)) = sink {
                ctx.sink_runtime = Some(rt.clone());
                ctx.staged_sink_run_id = Some(id.to_owned());
                ctx.staged_sink_outcomes = Some(Default::default());
            }
            let (mut batches, profile) =
                match self.output.filter(|_| outgoing.is_none() && sink.is_none()) {
                    Some(output) => crate::engine::execute_to_output(plan, &ctx, output)?,
                    None => execute_physical_plan(plan, &ctx)?,
                };
            let root = profile
                .root
                .ok_or_else(|| ExecError::internal("Stage returned no profile"))?;
            let sample = worker_stage_sample(
                format!("inproc://worker-{wid}"),
                started.elapsed().as_secs_f64() * 1000.,
                &root,
                profile.peak_memory_bytes,
            );
            if let Some((eid, part, compiled)) = &exchange {
                if eid & SHARED_EXCHANGE != 0
                    && matches!(part, Partitioning::RoundRobin(_))
                    && n == self.workers
                {
                    self.inboxes
                        .lock()
                        .entry((wid, *eid))
                        .or_default()
                        .append(&mut batches);
                } else {
                    route_batches(
                        compiled,
                        self.workers,
                        *eid,
                        &self.inboxes,
                        batches.drain(..),
                        &|| ctx.check_cancelled(),
                    )?;
                }
            }
            let outcomes = ctx
                .staged_sink_outcomes
                .map(|o| std::mem::take(&mut *o.lock()))
                .unwrap_or_default();
            Ok((batches, outcomes, root, sample))
        };
        let run = |wid| {
            run(wid).map_err(|e| {
                self.state
                    .record_failure(DistributedError::from_exec_value(&e))
            })
        };
        let results = map_workers(0..n, run);
        let mut batches = BoundedBatchCollector::new(self.state.coordinator_pool.clone());
        let mut outcomes = Vec::new();
        let mut profiles = WorkerProfiles::default();
        for result in results {
            let (rows, out, profile, sample) = result?;
            if sink.is_none() {
                batches
                    .extend(rows)
                    .map_err(|e| DistributedError::from_exec_value(&e))?;
            }
            outcomes.extend(out);
            profiles.merge(profile, sample);
        }
        Ok((
            batches.into_batches(),
            profiles.finish(self.state, stage, start)?,
            outcomes,
        ))
    }
}

fn route_batches(
    compiled: &CompiledPartitioning<'_>,
    workers: usize,
    exchange_id: u64,
    inboxes: &StageInboxes,
    batches: impl Iterator<Item = RowVector>,
    check: CheckCancelled<'_>,
) -> exn::Result<(), ExecError> {
    let rr = Default::default();
    for batch in batches {
        for (target, batch) in compiled.partition_batch_compiled(batch, workers, &rr, check)? {
            inboxes
                .lock()
                .entry((target, exchange_id))
                .or_default()
                .push(batch);
        }
    }
    Ok(())
}

pub(super) fn build_in_process_exchange_override(
    needed: &[u64],
    inboxes: &StageInboxes,
    wid: usize,
) -> ExchangeOverride {
    let ex_map: HashMap<u64, Vec<RowVector>> = {
        let mut guard = inboxes.lock();
        needed
            .iter()
            .map(|&eid| (eid, read_exchange(&mut guard, (wid, eid), eid)))
            .collect()
    };
    let ex_arc = Arc::new(ex_map);
    Arc::new(move |node| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = node {
            Some(ex_arc.get(exchange_id).cloned().unwrap_or_default())
        } else {
            None
        }
    })
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use goose_types::DataType;
    use goose_types::Field;
    use goose_types::Schema;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::Vector;

    use super::*;
    use crate::memory_pool::MemoryPool;

    #[test]
    fn in_process_hash_exchange_observes_parent_cancel_during_bucket_scan() {
        let config = ExecutionConfig::default();
        let catalog = HashMap::new();
        let parent = AtomicBool::new(false);
        let mut ctx = ExecutionContext::local(&config, &catalog);
        ctx.parent_cancelled = Some(&parent);
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
            vec![Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_fn(64_000, |i| i as i64),
                nulls: None,
            }))],
        )
        .unwrap();
        let workers = 256;
        let by = Partitioning::Hash(vec![goose_ir::col("k")], workers);
        let pool = MemoryPool::new(512 << 10);
        let compiled = CompiledPartitioning::new(&by).with_pool(Some(&pool));
        let polls = Cell::new(0);
        let inboxes = StageInboxes::default();
        let error = route_batches(
            &compiled,
            workers,
            1,
            &inboxes,
            std::iter::once(batch),
            &|| {
                polls.set(polls.get() + 1);
                if polls.get() == 5 {
                    parent.store(true, Ordering::Release);
                }
                ctx.check_cancelled()
            },
        )
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::Cancelled);
        assert_eq!(polls.get(), 5);
        assert!(inboxes.lock().is_empty());
        drop(compiled);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
