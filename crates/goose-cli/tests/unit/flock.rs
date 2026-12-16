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

use std::sync::Arc;

use api::flock::profile::NodeLimits;
use api::flock::*;
use goose_cli::test_utils as api;
use goose_control::ControlPlane;
use goose_control::ProvisioningPlan;
use goose_exec::distributed::transport::RpcAuthToken;
use goose_io::auth::generate_dev_token;
use parking_lot::Mutex;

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
