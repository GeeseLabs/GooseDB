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
use std::collections::HashSet;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;

use goose_common::ErrorCode;
use parking_lot::Mutex;
use parking_lot::RwLock;

use super::Coordinator;
use super::NEXT_DISTRIBUTED_ID;
use crate::distributed::DistributedError;
use crate::distributed::protocol::ScanCreditEndpoint;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::TUNNEL_COORDINATOR_ADDR;
use crate::distributed::transport::is_tunnel_addr;
use crate::distributed::transport::start_listener_with_auth;
use crate::distributed::transport::tunnel_coordinator_addr;
struct ScanLedger {
    budget: goose_vector::ScanByteBudget,
    workers: RwLock<Option<HashSet<String>>>,
    leased_by_worker: Mutex<HashMap<String, u64>>,
    #[cfg(test)]
    requests: std::sync::atomic::AtomicU64,
}
type CreditJobs = Arc<RwLock<HashMap<u64, Arc<ScanLedger>>>>;

pub(super) struct CreditServer {
    pub(super) endpoint: ScanCreditEndpoint,
    jobs: CreditJobs,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

pub(super) struct CreditJob {
    pub(super) server: Arc<CreditServer>,
    pub(super) stage_limit: Option<u64>,
    id: u64,
    job: Arc<ScanLedger>,
}

impl CreditJob {
    pub(super) fn open_message(
        job_id: u64,
        job: Option<&CreditJob>,
        addr: &str,
    ) -> Result<WireMessage, DistributedError> {
        let budget = goose_vector::ScanByteBudget::current();
        let read_limits = budget.read_limits().cloned().unwrap_or_default();
        if !budget.requires_scan_credit() {
            return Ok(WireMessage::OpenJob {
                profile_shuffle: crate::metrics::shuffle::enabled(),
                job_id,
                scan_credit: None,
                read_limits,
            });
        }
        let job = job.ok_or_else(|| {
            DistributedError::transport(
                "A distributed scan limit requires a reachable coordinator callback",
            )
        })?;
        job.job
            .workers
            .write()
            .as_mut()
            .expect("registered credit job")
            .insert(addr.to_owned());
        let endpoint = if is_tunnel_addr(addr) {
            ScanCreditEndpoint {
                addr: tunnel_coordinator_addr(addr),
                instance: job.server.endpoint.instance,
            }
        } else {
            job.server.endpoint.clone()
        };
        Ok(WireMessage::OpenJob {
            profile_shuffle: crate::metrics::shuffle::enabled(),
            job_id,
            scan_credit: Some((addr.into(), endpoint)),
            read_limits,
        })
    }
}
fn charge(msg: WireMessage, jobs: &CreditJobs) -> WireMessage {
    let WireMessage::ChargeScanBytes {
        job_id,
        worker,
        bytes,
        desired_bytes,
        refund_bytes,
    } = msg
    else {
        return WireMessage::error(ErrorCode::Internal, "Expected scan credit request");
    };
    let Some(job) = jobs.read().get(&job_id).cloned() else {
        return WireMessage::error(ErrorCode::Cancelled, "Scan budget is closed");
    };
    // Hold the per-job read guard until the debit has settled. Closing a ledger
    // fences both admitted debits and delayed RPCs which already found this job.
    let state = job.workers.read();
    let Some(workers) = state.as_ref() else {
        return WireMessage::error(ErrorCode::Cancelled, "Scan budget is closed");
    };
    if !workers.contains(&worker) {
        return WireMessage::error(ErrorCode::AccessDenied, "Unregistered scan reader");
    }
    #[cfg(test)]
    job.requests.fetch_add(1, Ordering::Relaxed);
    let mut leases = job.leased_by_worker.lock();
    let leased = leases.entry(worker).or_default();
    if refund_bytes > 0 {
        let refund = refund_bytes.min(*leased);
        *leased -= refund;
        job.budget.refund(refund);
    }
    if bytes == 0 && desired_bytes == 0 {
        return WireMessage::ScanCreditGranted { granted_bytes: 0 };
    }
    // Unused leases are returned only at ClearJob. With multiple workers,
    // even a small speculative grant can strand the last bytes on an idle peer.
    let target = if workers.len() == 1 {
        desired_bytes
    } else {
        bytes
    };
    match job.budget.lease_up_to(bytes, target) {
        Ok(granted_bytes) => {
            *leased = leased.saturating_add(granted_bytes);
            WireMessage::ScanCreditGranted { granted_bytes }
        }
        Err(e) => WireMessage::error(e.code, e.message),
    }
}
fn is_loopback_worker_addr(addr: &str) -> bool {
    addr.starts_with("127.0.0.1:") || addr.starts_with("localhost:") || addr.starts_with("[::1]:")
}

impl Drop for CreditJob {
    fn drop(&mut self) {
        self.server.jobs.write().remove(&self.id);
        crate::ExecGlobalContext::current()
            .rpc_pool()
            .unregister_tunnel_credit(self.id);
        self.job.workers.write().take();
    }
}

impl Coordinator {
    fn insert_credit_job(
        &self,
        bind: Option<(&str, &str)>,
        job_id: u64,
        keys: &[String],
    ) -> exn::Result<CreditJob, DistributedError> {
        let mut servers = self.credit_servers.lock();
        let key = bind.map_or_else(|| TUNNEL_COORDINATOR_ADDR.to_owned(), |(b, _)| b.to_owned());
        let server = match servers.entry(key) {
            std::collections::hash_map::Entry::Occupied(e) => Arc::clone(e.get()),
            std::collections::hash_map::Entry::Vacant(e) => {
                let created = match bind {
                    Some((bind_addr, host)) => {
                        CreditServer::start(bind_addr, host, self.auth.lock().clone())?
                    }
                    None => CreditServer::start_tunnel_only(),
                };
                Arc::clone(e.insert(Arc::new(created)))
            }
        };
        let job = Arc::new(ScanLedger {
            budget: goose_vector::ScanByteBudget::current(),
            workers: RwLock::new(Some(keys.iter().cloned().collect())),
            leased_by_worker: Mutex::default(),
            #[cfg(test)]
            requests: Default::default(),
        });
        server.jobs.write().insert(job_id, job.clone());
        let jobs_ref = Arc::clone(&server.jobs);
        crate::ExecGlobalContext::current()
            .rpc_pool()
            .register_tunnel_credit(job_id, Arc::new(move |msg| charge(msg, &jobs_ref)));
        Ok(CreditJob {
            server,
            stage_limit: job.budget.remaining(),
            id: job_id,
            job,
        })
    }

    /// Whether every candidate can reach a shared coordinator ledger.
    pub fn supports_scan_credit(&self, workers: &[String]) -> bool {
        self.advertise_host.is_some()
            || workers
                .iter()
                .all(|addr| is_loopback_worker_addr(addr) || is_tunnel_addr(addr))
    }

    pub(super) fn register_credit_job(
        &self,
        job_id: u64,
        worker_addrs: &[String],
    ) -> exn::Result<Option<CreditJob>, DistributedError> {
        if worker_addrs.iter().all(|a| is_tunnel_addr(a)) {
            return self.insert_credit_job(None, job_id, worker_addrs).map(Some);
        }
        let needs_advertise = worker_addrs
            .iter()
            .any(|a| !is_loopback_worker_addr(a) && !is_tunnel_addr(a));
        let host = if !needs_advertise {
            "127.0.0.1"
        } else {
            let Some(host) = self.advertise_host.as_deref() else {
                return Ok(None);
            };
            host
        };
        let bind = if !needs_advertise {
            "127.0.0.1:0"
        } else if host
            .trim_matches(['[', ']'])
            .parse::<std::net::Ipv6Addr>()
            .is_ok()
        {
            "[::]:0"
        } else {
            "0.0.0.0:0"
        };
        self.insert_credit_job(Some((bind, host)), job_id, worker_addrs)
            .map(Some)
    }
}
impl CreditServer {
    fn start_tunnel_only() -> Self {
        Self {
            endpoint: ScanCreditEndpoint {
                addr: TUNNEL_COORDINATOR_ADDR.to_owned(),
                instance: NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed),
            },
            jobs: CreditJobs::default(),
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
        }
    }

    fn start(
        bind_addr: &str,
        host: &str,
        auth: Option<crate::distributed::transport::RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        let listener = TcpListener::bind(bind_addr).map_err(|e| {
            DistributedError::transport(format!(
                "Failed to bind scan credit listener on {bind_addr}: {e}"
            ))
        })?;
        let port = listener
            .local_addr()
            .map_err(|e| {
                DistributedError::transport(format!(
                    "Failed to inspect scan credit listener address: {e}"
                ))
            })?
            .port();
        let endpoint = ScanCreditEndpoint {
            addr: match host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
                Ok(ip) => std::net::SocketAddr::new(ip, port).to_string(),
                Err(_) => format!("{host}:{port}"),
            },
            instance: NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed),
        };
        let shutdown = Arc::new(AtomicBool::new(false));
        let jobs = CreditJobs::default();
        let registered = Arc::clone(&jobs);
        let respond = move |msg| charge(msg, &registered);
        let handle = start_listener_with_auth(listener, Arc::clone(&shutdown), true, auth, respond)
            .map_err(|e| {
                DistributedError::transport(format!(
                    "Failed to start scan credit listener thread: {e}"
                ))
            })?;
        Ok(Self {
            endpoint,
            jobs,
            shutdown,
            handle: Some(handle),
        })
    }
}

impl Drop for CreditServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            h.thread().unpark();
            let _ = h.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distributed::transport::send_rpc;
    use crate::distributed::transport::send_scan_charge;

    #[test]
    fn worker_shares_one_refill_and_refunds_on_clear() {
        let budget = goose_vector::ScanByteBudget::new(Some(8 << 20));
        let _scope = budget.enter();
        let worker = super::super::WorkerNode::start("127.0.0.1:0", Default::default()).unwrap();
        let addr = worker.addr();
        let id = super::super::next_distributed_job_id();
        let job = Coordinator::default()
            .register_credit_job(id, std::slice::from_ref(&addr))
            .unwrap()
            .unwrap();
        let open = CreditJob::open_message(id, Some(&job), &addr).unwrap();
        send_rpc(&addr, &open).unwrap();
        let charge = worker.state.inbox.scan_charge(id).unwrap();
        for _ in 0..100 {
            charge(1024).unwrap();
        }
        assert_eq!(job.job.requests.load(Ordering::Relaxed), 1);
        assert_eq!(budget.charged_bytes(), Some(4 << 20));
        // A repeated admission and a denied refill must preserve the unused balance.
        send_rpc(&addr, &open).unwrap();
        let charge = worker.state.inbox.scan_charge(id).unwrap();
        assert_eq!(charge(8 << 20).unwrap_err().code, ErrorCode::InvalidSql);
        send_rpc(&addr, &WireMessage::ClearJob { job_id: id }).unwrap();
        assert_eq!(budget.charged_bytes(), Some(100 * 1024));
    }

    #[test]
    fn remote_authority_debits_only_consumed_credit_and_can_deny_refills() {
        for limit in [None, Some(1024)] {
            let remote = goose_vector::ScanByteBudget::new(Some(4));
            let authority = remote.clone();
            let parent = goose_vector::ScanByteBudget::tracked(limit)
                .with_remote_charge(Some(Arc::new(move |n| authority.charge(n))));
            let budget = parent.tracked_child(None, None);
            let _scope = budget.enter();
            let worker =
                super::super::WorkerNode::start("127.0.0.1:0", Default::default()).unwrap();
            let addr = worker.addr();
            let id = super::super::next_distributed_job_id();
            let job = Coordinator::default()
                .register_credit_job(id, std::slice::from_ref(&addr))
                .unwrap()
                .unwrap();
            let open = CreditJob::open_message(id, Some(&job), &addr).unwrap();
            send_rpc(&addr, &open).unwrap();
            let charge = worker.state.inbox.scan_charge(id).unwrap();
            charge(3).unwrap();
            assert!(charge(2).unwrap_err().message.contains("max_scan_bytes 4"));
            charge(1).unwrap();
            send_rpc(&addr, &WireMessage::ClearJob { job_id: id }).unwrap();
            assert_eq!(remote.charged_bytes(), Some(4));
            assert_eq!(parent.charged_bytes(), limit.map(|_| 4));
        }
    }

    #[test]
    fn closing_job_drains_inflight_charges_before_restoring_checkpoint() {
        let budget = goose_vector::ScanByteBudget::tracked(Some(12));
        let _scope = budget.enter();
        let checkpoint = budget.checkpoint();
        let coord = Coordinator::default();
        let worker = "127.0.0.1:31";
        let id = super::super::next_distributed_job_id();
        let job = coord
            .register_credit_job(id, &[worker.into()])
            .unwrap()
            .unwrap();
        let server = job.server.clone();
        let msg = || WireMessage::ChargeScanBytes {
            job_id: id,
            worker: worker.into(),
            bytes: 8,
            desired_bytes: 8,
            refund_bytes: 0,
        };
        std::thread::scope(|scope| {
            let ledger = job.job.clone();
            let gate = ledger.leased_by_worker.lock();
            let debit = scope.spawn(|| charge(msg(), &server.jobs));
            while ledger.requests.load(Ordering::Relaxed) == 0 {
                std::thread::yield_now();
            }
            let close = scope.spawn(move || drop(job));
            while server.jobs.read().contains_key(&id) {
                std::thread::yield_now();
            }
            assert!(!close.is_finished());
            drop(gate);
            assert!(matches!(
                debit.join().unwrap(),
                WireMessage::ScanCreditGranted { granted_bytes: 8 }
            ));
            close.join().unwrap();
        });
        budget.restore_checkpoint(&checkpoint);
        assert!(matches!(
            charge(msg(), &server.jobs),
            WireMessage::Error {
                code: ErrorCode::Cancelled,
                ..
            }
        ));
        assert_eq!(budget.charged_bytes(), Some(0));
    }

    #[test]
    fn concurrent_workers_can_spend_the_exact_ceiling_before_settlement() {
        let budget = goose_vector::ScanByteBudget::new(Some(3_000_003));
        let _scope = budget.enter();
        let workers = ["127.0.0.1:31".to_owned(), "127.0.0.1:32".to_owned()];
        let id = super::super::next_distributed_job_id();
        let job = Coordinator::default()
            .register_credit_job(id, &workers)
            .unwrap()
            .unwrap();
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let endpoint = &job.server.endpoint;
            let barrier = &barrier;
            for (worker, total) in workers.iter().zip([3, 3_000_000]) {
                scope.spawn(move || {
                    let request = |bytes| WireMessage::ChargeScanBytes {
                        job_id: id,
                        worker: worker.clone(),
                        bytes,
                        desired_bytes: 4 << 20,
                        refund_bytes: 0,
                    };
                    let grant = send_scan_charge(endpoint, &request(3));
                    barrier.wait();
                    let granted = grant.unwrap();
                    if granted < total {
                        send_scan_charge(endpoint, &request(total - granted)).unwrap();
                    }
                });
            }
        });
        assert_eq!(budget.remaining(), Some(0));
    }

    #[test]
    fn workers_share_budget_until_the_job_is_closed() {
        let budget = goose_vector::ScanByteBudget::new(Some(7));
        let _scope = budget.enter();
        let coord = Coordinator::default();
        let worker = "127.0.0.1:31";
        let other = "127.0.0.1:32";
        let id = super::super::next_distributed_job_id();
        let job = coord
            .register_credit_job(id, &[worker.into(), other.into()])
            .unwrap()
            .unwrap();
        let endpoint = job.server.endpoint.clone();
        let direct = |source: &str, bytes, refund_bytes| {
            let msg = WireMessage::ChargeScanBytes {
                job_id: id,
                worker: source.into(),
                bytes,
                desired_bytes: if bytes == 0 { 0 } else { u64::MAX },
                refund_bytes,
            };
            send_scan_charge(&endpoint, &msg)
        };
        assert_eq!(
            direct("unregistered", 1, 0).unwrap_err().code,
            ErrorCode::AccessDenied
        );
        assert_eq!(direct(worker, 1, 0).unwrap(), 1);
        assert_eq!(direct(other, 6, 0).unwrap(), 6);
        assert_eq!(
            direct(worker, 1, 0).unwrap_err().message,
            "Decompressed scan exceeds max_scan_bytes 7"
        );
        assert_eq!(budget.remaining(), Some(0));
        assert_eq!(direct(worker, 0, u64::MAX).unwrap(), 0);
        assert_eq!(direct(worker, 0, u64::MAX).unwrap(), 0);
        assert_eq!(budget.charged_bytes(), Some(6));
        drop(job);
        assert_eq!(direct(other, 0, 0).unwrap_err().code, ErrorCode::Cancelled);
    }
}
