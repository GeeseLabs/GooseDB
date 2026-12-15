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
use std::sync::Barrier;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_exec::ExecutionConfig;
use goose_exec::MemoryPool;
use goose_exec::distributed::DistributedError;
use goose_exec::distributed::WorkerNode;
use goose_exec::distributed::event_dag::DEFAULT_EVENT_DAG_CONCURRENCY;
use goose_exec::distributed::event_dag::EventDagExecutor;
use goose_exec::distributed::event_dag::EventDagNode;
use goose_exec::distributed::partition_store::ExchangeDirectory;
use goose_exec::distributed::protocol::RpcLane;
use goose_exec::distributed::protocol::WireMessage;
use goose_exec::distributed::pull_stream::PullShuffleConfig;
use goose_exec::distributed::transport::DataLaneShuffleFetcher;
use goose_exec::distributed::work_lease::ControlLaneWorkLeaseFetcher;
use goose_exec::distributed::work_lease::DynamicWorkLeaseClient;
use goose_exec::distributed::work_lease::LeaseConfig;
use goose_exec::distributed::work_lease::LeaseGrant;
use goose_exec::distributed::work_lease::ResultPartitionPager;
use goose_exec::distributed::work_lease::STATIC_LEASE_THRESHOLD;
use goose_exec::distributed::work_lease::WorkLeaseFetcher;
use goose_exec::distributed::work_lease::WorkLeaseQueue;
use goose_exec::distributed::work_lease::WorkLeaseServer;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::RowVectorChunkEncoder;
use parking_lot::Mutex;

use crate::common::make_batch;

struct PanicLeaseFetcher;

impl WorkLeaseFetcher<u32> for PanicLeaseFetcher {
    fn fetch_lease(&self, worker_id: u32) -> exn::Result<LeaseGrant<u32>, goose_exec::ExecError> {
        panic!("unexpected dynamic lease RPC from worker {worker_id} on static stage");
    }
}

fn encode_batch(batch: &RowVector) -> Arc<Vec<u8>> {
    let mut enc = RowVectorChunkEncoder::default();
    enc.try_push(batch).unwrap();
    Arc::new(enc.finish_maybe_compressed(false))
}

#[test]
fn gss_static_small_stage_issues_zero_lease_rpcs() {
    let cfg = LeaseConfig::default();
    let units: Vec<(usize, u32)> = (0..STATIC_LEASE_THRESHOLD as u32)
        .map(|id| (id as usize % 4, id))
        .collect();
    let queue = WorkLeaseQueue::new(units, 4, cfg);
    assert!(queue.should_assign_statically());

    let (initial, is_static) = queue.take_initial_assignments();
    assert!(is_static);
    assert_eq!(initial.len(), 4);

    let cancelled = Arc::new(AtomicBool::new(false));
    let mut seen = Vec::new();
    for (wid, grant) in initial.into_iter().enumerate() {
        let client = DynamicWorkLeaseClient::new(
            wid as u32,
            grant,
            is_static,
            cfg,
            Arc::new(PanicLeaseFetcher),
            cancelled.clone(),
        );
        while let Some(id) = client.next_unit().unwrap() {
            seen.push(id);
        }
        let stats = client.stats();
        assert_eq!(stats.lease_rpcs, 0);
        assert_eq!(stats.async_prefetches, 0);
    }
    seen.sort_unstable();
    assert_eq!(seen, (0..STATIC_LEASE_THRESHOLD as u32).collect::<Vec<_>>());
    let q_stats = queue.stats();
    assert!(q_stats.initial_static);
    assert_eq!(q_stats.dynamic_rpcs, 0);
    assert_eq!(q_stats.stolen_units, 0);
    assert_eq!(q_stats.local_affinity_units, STATIC_LEASE_THRESHOLD as u64);
}

#[test]
fn gss_100k_splits_stays_under_1000_rpcs_and_decays_to_1_to_4_tail() {
    let cfg = LeaseConfig::default();
    let total = 100_000usize;
    for num_workers in [2usize, 4, 8, 16, 32, 64] {
        let queue = WorkLeaseQueue::new(
            (0..total as u32).map(|id| (id as usize % num_workers, id)),
            num_workers,
            cfg,
        );
        assert!(!queue.should_assign_statically());
        let (initial, is_static) = queue.take_initial_assignments();
        assert!(!is_static);

        let mut granted_count = 0usize;
        let mut seen = vec![false; total];
        for g in initial {
            assert!(!g.is_empty());
            for id in g {
                assert!(!seen[id as usize], "duplicate initial split {id}");
                seen[id as usize] = true;
                granted_count += 1;
            }
        }

        let mut last_non_empty_sizes = Vec::new();
        let mut wid = 0usize;
        loop {
            let grant = queue.lease_for_worker(wid);
            wid = (wid + 1) % num_workers;
            if grant.units.is_empty() {
                assert!(grant.exhausted);
                break;
            }
            last_non_empty_sizes.push(grant.units.len());
            for id in grant.units {
                assert!(!seen[id as usize], "duplicate dynamic split {id}");
                seen[id as usize] = true;
                granted_count += 1;
            }
            if grant.exhausted {
                break;
            }
        }

        assert_eq!(granted_count, total);
        let stats = queue.stats();
        assert_eq!(stats.remaining_units, 0);
        assert!(
            stats.dynamic_rpcs < 1_000,
            "W={num_workers}: 100k splits used {} dynamic RPCs (limit < 1000)",
            stats.dynamic_rpcs
        );
        // Final tail grant must decay into 1..=4 splits to eliminate stragglers.
        let tail_min = *last_non_empty_sizes.last().unwrap();
        assert!(
            (1..=4).contains(&tail_min),
            "W={num_workers}: expected final tail batch in 1..=4, got {tail_min}"
        );
    }
}

#[test]
fn gss_cache_affinity_and_straggler_work_stealing_over_real_tcp() {
    let server = WorkLeaseServer::start("127.0.0.1:0", None).unwrap();
    let cfg = LeaseConfig::default();
    let total = 400u32;
    let num_workers = 4usize;
    let queue = WorkLeaseQueue::new(
        (0..total).map(|id| (id as usize % num_workers, id)),
        num_workers,
        cfg,
    );
    let _guard = server.registry().register(55, 7, queue.clone());
    let (initial, is_static) = queue.take_initial_assignments();
    assert!(!is_static);

    // Verify wire classification stays strictly on RpcLane::Control.
    let req = WireMessage::LeaseWork {
        job_id: 55,
        stage_id: 7,
        worker_id: 0,
    };
    assert_eq!(req.lane(), RpcLane::Control);
    let reply = WireMessage::WorkLeaseReply {
        unit_ids: vec![1, 2, 3],
        exhausted: false,
    };
    assert_eq!(reply.lane(), RpcLane::Control);
    assert_eq!(
        WireMessage::decode(&req.encode()).unwrap().lane(),
        RpcLane::Control
    );
    assert_eq!(
        WireMessage::decode(&reply.encode()).unwrap().lane(),
        RpcLane::Control
    );

    let cancelled = Arc::new(AtomicBool::new(false));
    let collected = Arc::new(Mutex::new(Vec::<u32>::new()));
    let prefetch_total = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for (wid, init) in initial.into_iter().enumerate() {
        let addr = server.addr().to_owned();
        let cancelled = cancelled.clone();
        let collected = collected.clone();
        let prefetch_total = prefetch_total.clone();
        handles.push(std::thread::spawn(move || {
            let fetcher = ControlLaneWorkLeaseFetcher::new(addr, 55, 7, None);
            let client =
                DynamicWorkLeaseClient::new(wid as u32, init, false, cfg, fetcher, cancelled);
            let mut local = Vec::new();
            while let Some(unit) = client.next_unit().unwrap() {
                local.push(unit);
                // Worker 0 acts as a straggler so fast peers 1..3 steal its tail splits.
                if wid == 0 {
                    std::thread::sleep(Duration::from_millis(2));
                } else {
                    std::thread::sleep(Duration::from_micros(150));
                }
            }
            let stats = client.stats();
            prefetch_total.fetch_add(stats.async_prefetches as usize, Ordering::Relaxed);
            collected.lock().extend(local);
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let mut all = collected.lock().clone();
    all.sort_unstable();
    assert_eq!(all, (0..total).collect::<Vec<_>>());
    let stats = queue.stats();
    assert_eq!(stats.remaining_units, 0);
    assert!(
        stats.stolen_units > 0,
        "fast peers should steal tail units from straggler worker 0"
    );
    assert!(
        stats.local_affinity_units > stats.stolen_units,
        "local affinity units ({}) should dominate stolen units ({})",
        stats.local_affinity_units,
        stats.stolen_units
    );
    assert!(
        prefetch_total.load(Ordering::Relaxed) > 0,
        "30% async prefetch must trigger during dynamic execution"
    );
}

#[test]
fn result_partition_pager_streams_large_select_without_full_buffering() {
    let mut w0 = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let mut w1 = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let job_id = 777u64;
    let cancelled = Arc::new(AtomicBool::new(false));
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]);

    let writer0 = w0
        .partition_store()
        .begin_attempt(job_id, 1, 0, 1, None, cancelled.clone())
        .unwrap();
    let writer1 = w1
        .partition_store()
        .begin_attempt(job_id, 2, 1, 1, None, cancelled.clone())
        .unwrap();

    let total_rows = 4_000usize;
    for chunk in 0..20usize {
        let base0 = (chunk * 100) as i64;
        let b0 = make_batch(
            &schema,
            vec![
                (base0..base0 + 100).map(ScalarValue::Int64).collect(),
                (base0..base0 + 100)
                    .map(|v| ScalarValue::Utf8(format!("row-w0-{v}")))
                    .collect(),
            ],
        );
        writer0.append_wire(0, encode_batch(&b0)).unwrap();
        writer0.add_rows(100);

        let base1 = 2_000 + (chunk * 100) as i64;
        let b1 = make_batch(
            &schema,
            vec![
                (base1..base1 + 100).map(ScalarValue::Int64).collect(),
                (base1..base1 + 100)
                    .map(|v| ScalarValue::Utf8(format!("row-w1-{v}")))
                    .collect(),
            ],
        );
        writer1.append_wire(0, encode_batch(&b1)).unwrap();
        writer1.add_rows(100);
    }
    let t0 = writer0.seal().unwrap();
    let t1 = writer1.seal().unwrap();

    let dir = ExchangeDirectory::from_tables(1, 1, vec![(w0.addr(), t0), (w1.addr(), t1)]).unwrap();
    let pool = MemoryPool::new(16 << 20);
    let cfg = PullShuffleConfig {
        max_inflight_fetch_bytes: 64 * 1024,
        max_batch_fetch_bytes: 32 * 1024,
        prefetch_workers: 0,
        pipelined_wait_ms: 0,
        preserve_order: false,
        pipelined: false,
    };
    let pager = ResultPartitionPager::open(
        job_id,
        &dir,
        pool.clone(),
        DataLaneShuffleFetcher::new(None, Some(pool)),
        None,
        cancelled,
        cfg,
    );

    // Pull pages of 333 rows (forcing mid-batch slicing via `carry` on every page!).
    let mut seen = Vec::with_capacity(total_rows);
    let mut page_count = 0usize;
    loop {
        let page = pager.next_page(333).unwrap();
        if page.is_empty() {
            break;
        }
        let page_rows: usize = page.iter().map(|b| b.active_rows()).sum();
        assert!(page_rows <= 333);
        page_count += 1;
        for batch in page {
            for r in 0..batch.num_rows {
                if let ScalarValue::Int64(v) = batch.columns[0].get_scalar(r) {
                    seen.push(v);
                }
            }
        }
    }
    assert_eq!(page_count, total_rows.div_ceil(333));
    seen.sort_unstable();
    assert_eq!(seen, (0..total_rows as i64).collect::<Vec<_>>());
    assert!(pager.stats().peak_inflight_bytes <= 96 * 1024);

    w0.stop();
    w1.stop();
}

#[test]
fn event_dag_lineage_free_parallelism_dependencies_and_fail_fast() {
    let executor = EventDagExecutor::new(DEFAULT_EVENT_DAG_CONCURRENCY);

    // 1. Six lineage-free heavy branches feeding one final join stage (node 6) must run
    //    concurrently without artificial low-core max_heavy throttling.
    let barrier = Arc::new(Barrier::new(6));
    let completed = Arc::new(Mutex::new(Vec::<usize>::new()));
    let mut nodes: Vec<EventDagNode<&'static str>> = (0..6)
        .map(|_| EventDagNode {
            deps: Vec::new(),
            is_lightweight: false,
            est_bytes: 100 << 20,
            payload: "heavy_branch",
        })
        .collect();
    nodes.push(EventDagNode {
        deps: vec![0, 1, 2, 3, 4, 5],
        is_lightweight: false,
        est_bytes: 10 << 20,
        payload: "root_join",
    });

    let barrier_ref = Arc::clone(&barrier);
    let completed_ref = Arc::clone(&completed);
    let (outputs, stats) = executor
        .run(
            nodes,
            Arc::new(move |idx, label| {
                if idx < 6 {
                    // Only succeeds if all 6 heavy stages are truly executing simultaneously!
                    barrier_ref.wait();
                } else {
                    // Dependencies must all have completed before node 6 launches.
                    let done = completed_ref.lock();
                    for parent in 0..6 {
                        assert!(done.contains(&parent));
                    }
                }
                completed_ref.lock().push(idx);
                Ok(format!("{idx}:{label}"))
            }),
            Arc::new(|| {}),
        )
        .unwrap();
    assert_eq!(outputs.len(), 7);
    assert_eq!(outputs[6], "6:root_join");
    assert_eq!(stats.stages_executed, 7);
    assert!(
        stats.peak_concurrent_stages >= 6,
        "expected >= 6 lineage-free stages in parallel, got {}",
        stats.peak_concurrent_stages
    );
    assert!(!stats.aborted_early);

    // 2. Fail-fast cancellation triggers `on_first_failure` once and unblocks siblings.
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let abort_calls = Arc::new(AtomicUsize::new(0));
    let cancel_ref = Arc::clone(&cancel_flag);
    let abort_calls_ref = Arc::clone(&abort_calls);
    let fail_nodes = vec![
        EventDagNode {
            deps: Vec::new(),
            is_lightweight: true,
            est_bytes: 1,
            payload: true,
        },
        EventDagNode {
            deps: Vec::new(),
            is_lightweight: false,
            est_bytes: 100,
            payload: false,
        },
        EventDagNode {
            deps: vec![0, 1],
            is_lightweight: false,
            est_bytes: 100,
            payload: false,
        },
    ];
    let err = executor
        .run(
            fail_nodes,
            Arc::new(move |idx, should_fail| {
                if should_fail {
                    return Err::<(), DistributedError>(DistributedError::internal(format!(
                        "stage {idx} failed"
                    )));
                }
                while !cancel_ref.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(DistributedError::cancelled("sibling cancelled"))
            }),
            Arc::new(move || {
                abort_calls_ref.fetch_add(1, Ordering::AcqRel);
                cancel_flag.store(true, Ordering::Release);
            }),
        )
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Internal);
    assert!(err.message.contains("stage 0 failed"));
    assert_eq!(abort_calls.load(Ordering::Acquire), 1);

    // 3. Cycle rejection before any execution.
    let cyclic = vec![
        EventDagNode {
            deps: vec![1],
            is_lightweight: false,
            est_bytes: 0,
            payload: (),
        },
        EventDagNode {
            deps: vec![0],
            is_lightweight: false,
            est_bytes: 0,
            payload: (),
        },
    ];
    let cyc_err = executor
        .run(cyclic, Arc::new(|_, _| Ok(())), Arc::new(|| {}))
        .unwrap_err();
    assert_eq!(cyc_err.code, ErrorCode::Internal);
    assert!(cyc_err.message.contains("Cycle"));
}
