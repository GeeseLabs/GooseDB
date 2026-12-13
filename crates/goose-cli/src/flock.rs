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

//! Managed local Flock pool supervision and physical resource profile resolution.

mod managed;
mod profile;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ProvisioningPlan;
use goose_control::WorkerProvisioner;
use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use goose_exec::distributed::transport::RpcAuthToken;
use parking_lot::Mutex;

pub(crate) use self::managed::handle_command;
pub(crate) use self::managed::lookup_live;
use self::profile::NodeLimits;

// The CLI owns all registrations on its private loopback server. Workers use
// the same RPC path as external nodes and leave only after the pool confirms
// they are draining with no active leases or tasks.
struct LocalWorkers {
    control: ControlPlane,
    auth: RpcAuthToken,
    limits: NodeLimits,
    spill_dir: PathBuf,
    workers: Mutex<BTreeMap<String, WorkerNode>>,
}

impl LocalWorkers {
    fn apply(&self, plan: &ProvisioningPlan) -> exn::Result<(), ControlError> {
        let mut workers = self.workers.lock();
        for w in &plan.workers {
            if w.releasable
                && workers
                    .get(&w.worker_id)
                    .is_some_and(|n| n.active_tasks() == 0)
            {
                workers.remove(&w.worker_id);
            }
        }
        for (id, worker) in workers.iter() {
            if self
                .control
                .cluster
                .heartbeat(id, worker.active_tasks(), None)
                .is_err()
            {
                self.control.register_worker(
                    id.clone(),
                    worker.addr(),
                    None,
                    worker.cpu_cores(),
                )?;
            }
        }
        while workers.len() < plan.desired_workers {
            let id = format!("local-{}", goose_io::new_run_id());
            let config = ExecutionConfig::default()
                .with_num_drivers(self.limits.threads)
                .with_memory_limit_bytes(self.limits.memory_bytes);
            let worker = WorkerNode::start_with_storage_and_token(
                "127.0.0.1:0",
                config,
                goose_io::io_storage_provider_with_spill_dir(Some(self.spill_dir.clone())),
                Some(self.auth.clone()),
            )
            .map_err(ControlError::from_distributed)?;
            self.control
                .register_worker(id.clone(), worker.addr(), None, worker.cpu_cores())?;
            workers.insert(id, worker);
        }
        Ok(())
    }
}

struct LocalProvisioner(Arc<LocalWorkers>);

impl WorkerProvisioner for LocalProvisioner {
    fn name(&self) -> &'static str {
        "local"
    }

    fn poll_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(1))
    }

    fn reconcile<'a>(
        &'a self,
        plan: &'a ProvisioningPlan,
    ) -> goose_io::BoxFuture<'a, exn::Result<(), ControlError>> {
        let state = self.0.clone();
        let plan = plan.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || state.apply(&plan))
                .await
                .map_err(|err| ControlError::internal(format!("Local worker task failed: {err}")))?
        })
    }
}

#[cfg(test)]
mod tests {
    use goose_io::auth::generate_dev_token;

    use super::*;

    #[test]
    fn local_workers_register_at_the_requested_width_and_drain() {
        let secret = generate_dev_token().unwrap();
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(goose_control::MemoryJobStore::new(1)),
                goose_control::JobOptions {
                    cluster_auth: goose_control::BearerToken::new(secret.clone())
                        .unwrap()
                        .into(),
                    ..Default::default()
                },
            )
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let nodes = LocalWorkers {
            control: control.clone(),
            auth: RpcAuthToken::new(secret),
            limits: NodeLimits {
                threads: 1,
                memory_bytes: Some(128 << 20),
            },
            spill_dir: dir.path().join("spill"),
            workers: Mutex::default(),
        };
        let mut plan = ProvisioningPlan {
            coordinator_id: String::new(),
            desired_workers: 1,
            min_workers: 0,
            max_workers: 1,
            workers: vec![],
            coordinator_http_url: None,
            shuffle_uri: None,
        };
        nodes.apply(&plan).unwrap();
        nodes.apply(&plan).unwrap();
        let active = control.cluster.healthy_workers();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].cpu_cores, 1);
        let id = active[0].worker_id.clone();
        let generation = active[0].generation;
        control.cluster.drain_worker(&id).unwrap();
        plan.desired_workers = 0;
        plan.workers.push(goose_control::PoolWorker {
            worker_id: id,
            generation,
            state: goose_control::WorkerLifecycleState::Draining,
            releasable: true,
        });
        nodes.apply(&plan).unwrap();
        assert!(nodes.workers.lock().is_empty());
    }
}
