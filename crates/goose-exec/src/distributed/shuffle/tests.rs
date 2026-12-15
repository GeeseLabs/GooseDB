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

use std::net::TcpListener;

use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;
use goose_vector::Vector;
use goose_vector::decode_row_vector_chunk;

use super::super::protocol::WireMessage;
use super::super::transport::start_listener;
use super::*;

struct GatedSource {
    inner: goose_vector::MemoryTableSource,
    next: Mutex<std::sync::mpsc::Receiver<()>>,
    reads: AtomicUsize,
}

impl goose_vector::TableSource for GatedSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn schema(&self) -> &Schema {
        self.inner.schema()
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }
    fn plan_morsels(
        &self,
        p: Option<&[usize]>,
        f: &[goose_ir::Expr],
        size: usize,
    ) -> exn::Result<
        (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
        goose_vector::IoError,
    > {
        self.inner.plan_morsels(p, f, size)
    }
    fn read_morsel(
        &self,
        m: &goose_vector::IoMorsel,
        size: usize,
    ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
        if self.reads.fetch_add(1, Ordering::Relaxed) == 1 {
            self.next
                .lock()
                .recv_timeout(std::time::Duration::from_secs(3))
                .map_err(|_| {
                    goose_vector::IoError::transport(
                        "Second morsel reached before first shuffle chunk arrived",
                    )
                })?;
        }
        self.inner.read_morsel(m, size)
    }
}

#[test]
fn blocking_sort_preserves_profile_and_streams_its_ordered_output() {
    use goose_ir::SortExpr;
    use goose_ir::col;

    use crate::ExecutionConfig;
    use crate::ExecutionContext;
    use crate::PhysicalPlan;
    let schema = Schema::new(vec![Field::new("x", DataType::Int32, false)]);
    let plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Values {
            schema,
            rows: [5, 1, 2].map(|v| vec![ScalarValue::Int32(v)]).to_vec(),
        }),
        exprs: vec![SortExpr::new(col("x"), true, false)],
    };
    let cfg = ExecutionConfig::default();
    let catalog = Default::default();
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let mut ex = OutgoingExchange::for_targets(
        2,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        crate::ShuffleWireCompression::Always,
    );
    ex.local_target_idx = Some(0);
    let rows = Mutex::new(Vec::new());
    let (profile, stats) = with_streaming_shuffle(
        &ex,
        1,
        &AtomicBool::new(false),
        |_, b| {
            rows.lock().extend((0..b.num_rows).map(|i| b.get_row(i)));
            Ok(())
        },
        |s| crate::engine::execute_streaming_stage(&plan, &ctx, s),
    )
    .unwrap();
    let output = profile
        .metrics
        .output_schedule
        .as_ref()
        .expect("ordered output");
    assert_eq!((output.admitted, output.active, output.finishes), (1, 1, 1));
    assert_eq!(output.finish_only_runs, 0);
    assert!(output.batches > 0);
    assert!(profile.operator.contains("Sort"));
    assert_eq!(profile.metrics.rows_out, 3);
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].rows, 3);
    assert_eq!(
        rows.into_inner(),
        [1, 2, 5].map(|x| vec![ScalarValue::Int32(x)])
    );
}

#[test]
fn cancellation_after_a_local_deposit_stops_the_next_batch() {
    let mut ex = OutgoingExchange::for_targets(
        2,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        crate::ShuffleWireCompression::Always,
    );
    ex.local_target_idx = Some(0);
    let cancel = AtomicBool::new(false);
    let b = RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap();
    let deposits = AtomicUsize::new(0);
    let error = with_streaming_shuffle(
        &ex,
        1,
        &cancel,
        |_, _| {
            deposits.fetch_add(1, Ordering::Relaxed);
            cancel.store(true, Ordering::Release);
            Ok(())
        },
        |s| {
            let mut w = s.writer();
            w.push(b.clone())?;
            w.push(b)?;
            w.finish()
        },
    )
    .unwrap_err();
    assert!(error.message.contains("cancelled"));
    assert_eq!(deposits.load(Ordering::Relaxed), 1);
}

#[test]
fn a_scan_pushes_before_reading_its_next_morsel() {
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    use crate::ExecutionConfig;
    use crate::ExecutionContext;
    use crate::PhysicalPlan;
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Arc::new(Vector::new_constant(
            ScalarValue::Int32(1),
            16_384,
        ))],
    )
    .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let handle = start_listener(listener, stop.clone(), false, move |msg| {
        if let WireMessage::PushShuffleChunk { .. } = msg {
            let _ = tx.send(());
            WireMessage::PushShuffleAck
        } else {
            WireMessage::error(goose_common::ErrorCode::Internal, "unexpected frame")
        }
    })
    .unwrap();
    let source = Arc::new(GatedSource {
        inner: MemoryTableSource::new("t", schema.clone(), vec![batch.clone(), batch]),
        next: Mutex::new(rx),
        reads: 0.into(),
    });
    let catalog =
        std::collections::HashMap::from([("t".to_owned(), source.clone() as Arc<dyn TableSource>)]);
    let cfg = ExecutionConfig {
        num_drivers: 1,
        morsel_size: 16_384,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema),
    };
    let ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec![addr],
        1,
        None,
        crate::ShuffleWireCompression::Always,
    );
    let (profile, _) = with_streaming_shuffle(
        &ex,
        1,
        &AtomicBool::new(false),
        |_, _| unreachable!(),
        |stream| crate::engine::execute_streaming_stage(&plan, &ctx, stream),
    )
    .unwrap();
    assert_eq!(source.reads.load(Ordering::Relaxed), 2);
    assert_eq!(profile.metrics.rows_out, 32_768);
    stop.store(true, Ordering::Release);
    handle.thread().unpark();
    handle.join().unwrap();
}

#[test]
fn streaming_partial_hashagg_pushes_before_reading_the_next_morsel() {
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::count_star;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    use crate::ExecutionConfig;
    use crate::ExecutionContext;
    use crate::HashAggMode;
    use crate::MemoryPool;
    use crate::PhysicalPlan;

    const ROWS: usize = 16_384;
    const LIMIT: usize = 256 * 1024;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let values = (0..ROWS as i64).map(ScalarValue::Int64).collect::<Vec<_>>();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &values).unwrap(),
        )],
    )
    .unwrap();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let source = Arc::new(GatedSource {
        inner: MemoryTableSource::new("t", schema.clone(), vec![batch.clone(), batch]),
        next: Mutex::new(rx),
        reads: 0.into(),
    });
    let catalog =
        std::collections::HashMap::from([("t".to_owned(), source.clone() as Arc<dyn TableSource>)]);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(256)
        .with_morsel_size(ROWS);
    let pool = MemoryPool::new(LIMIT);
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(Arc::clone(&pool));
    let plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", schema.clone()),
        }),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![count_star().alias("cnt")],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Partial,
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("cnt", DataType::Int64, false),
        ]),
    };
    let mut ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        crate::ShuffleWireCompression::Always,
    );
    ex.local_target_idx = Some(0);
    let sums = Mutex::new(vec![0i64; ROWS]);
    let deposits = AtomicUsize::new(0);
    let (profile, stats) = with_streaming_shuffle(
        &ex,
        1,
        &AtomicBool::new(false),
        |_, b| {
            if deposits.fetch_add(1, Ordering::Relaxed) == 0 {
                assert_eq!(source.reads.load(Ordering::Relaxed), 1);
                tx.send(()).unwrap();
            }
            let mut sums = sums.lock();
            for row in 0..b.num_rows {
                let [ScalarValue::Int64(key), ScalarValue::Int64(count)] = b.get_row(row)[..]
                else {
                    panic!("unexpected aggregate output")
                };
                sums[key as usize] += count;
            }
            Ok(())
        },
        |stream| crate::engine::execute_streaming_stage(&plan, &ctx, stream),
    )
    .unwrap();
    assert!(profile.operator.contains("StreamingPartial"));
    assert_eq!(profile.metrics.rows_in, (2 * ROWS) as u64);
    assert_eq!(stats[0].rows, profile.metrics.rows_out);
    assert!(sums.into_inner().iter().all(|&v| v == 2));
    assert_eq!(source.reads.load(Ordering::Relaxed), 2);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn partial_passthrough_shuffle_preserves_reproducible_bucket_digests_across_attempts() {
    use std::collections::HashMap;

    use goose_ir::AggFunc;
    use goose_ir::Expr;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    use crate::config::ExecutionConfig;
    use crate::engine::ExecutionContext;
    use crate::operators::hash_agg::HashAggMode;
    use crate::planner::PhysicalPlan;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Decimal(10, 2), false),
    ]));
    // 300k distinct rows across 6 chunks (> 256k min threshold).
    let chunk_rows = 50_000usize;
    let batches: Vec<RowVector> = (0..6usize)
        .map(|c| {
            let base = (c * chunk_rows) as i64;
            let ks: Vec<ScalarValue> = (0..chunk_rows)
                .map(|i| ScalarValue::Int64(base + i as i64))
                .collect();
            let vs: Vec<ScalarValue> = (0..chunk_rows)
                .map(|i| ScalarValue::Decimal128((i as i128) * 100 + 5, 10, 2))
                .collect();
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Decimal(10, 2), &vs).unwrap()),
                ],
            )
            .unwrap()
        })
        .collect();
    let table: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new("t", (*schema).clone(), batches));
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([("t".to_string(), table)]);
    let aggr_expr = Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![goose_ir::col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Decimal(38, 2),
    };
    let spec = crate::operators::hash_agg::AggSpec::from_expr(&aggr_expr, &schema).unwrap();
    let mut partial_fields = vec![Field::new("k", DataType::Int64, false)];
    partial_fields.extend(spec.partial_fields(0));
    let partial_schema = Schema::new(partial_fields);
    let plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", (*schema).clone()),
        }),
        group_exprs: vec![goose_ir::col("k")],
        aggr_exprs: vec![aggr_expr],
        mode: HashAggMode::Partial,
        schema: partial_schema,
        default_groups: vec![],
        default_key_positions: vec![],
    };

    let run_attempt = |attempt: u64, drivers: usize| {
        let mut out = OutgoingExchange::for_targets(
            1,
            Partitioning::Hash(vec![goose_ir::col("k")], 4),
            vec!["127.0.0.1:9001".into(), "127.0.0.1:9002".into()],
            4,
            None,
            crate::ShuffleWireCompression::Never,
        );
        out.attempt = Some(attempt);
        let cfg = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_morsel_size(chunk_rows);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let cancelled = AtomicBool::new(false);
        let pool = MemoryPool::unbounded();
        let (profile, stats, _) = with_streaming_shuffle_with_transport(
            &out,
            77,
            &cancelled,
            ShuffleTransport {
                profile: None,
                memory_only: true,
                mux_producers: None,
                stage_limit: usize::MAX,
                pool: &pool,
                retain_local: None,
                retain: Some(&|_, _, _| Ok(())),
                peer_compress: None,
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, _| Ok(()),
            |stream| crate::engine::execute_streaming_stage(&plan, &ctx, stream),
        )
        .unwrap();
        (profile, stats)
    };

    let (p1, s1) = run_attempt(1, 1);
    let (p2, s2) = run_attempt(2, 4);
    for (p, n) in [(&p1, 1), (&p2, 4)] {
        let schedule = p.metrics.output_schedule.as_ref().expect("stream finish");
        assert_eq!(schedule.finish_only_runs, 1);
        assert_eq!(schedule.requested, n);
        assert!(schedule.finishes > 0 && schedule.finishes <= n);
        assert!(schedule.active > 0 && schedule.active <= schedule.admitted);
    }
    assert!(
        p1.operator.contains("PartialPassthrough"),
        "expected PartialPassthrough, got {}",
        p1.operator
    );
    assert!(
        p2.operator.contains("PartialPassthrough"),
        "expected PartialPassthrough, got {}",
        p2.operator
    );
    let summary = |stats: &[BucketStat]| -> Vec<(u16, u64, u64)> {
        stats
            .iter()
            .map(|s| (s.bucket_id, s.rows, s.digest))
            .collect()
    };
    assert_eq!(summary(&s1), summary(&s2));
    assert_eq!(s1.iter().map(|s| s.rows).sum::<u64>(), 300_000);
}

#[test]
fn local_inbox_failure_stops_other_writers_and_preserves_cause() {
    let mut ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        crate::ShuffleWireCompression::Always,
    );
    ex.local_target_idx = Some(0);
    let b = RowVector::new_with_rows(Arc::new(Schema::empty()), vec![], 1).unwrap();
    let deposits = AtomicUsize::new(0);
    let error = with_streaming_shuffle(
        &ex,
        1,
        &AtomicBool::new(false),
        |_, _| {
            deposits.fetch_add(1, Ordering::Relaxed);
            Err(DistributedError::memory_limit("inbox full"))
        },
        |s| {
            assert_eq!(
                s.writer().push(b.clone()).unwrap_err().message,
                "inbox full"
            );
            s.writer().push(b)
        },
    )
    .unwrap_err();
    assert_eq!(error.code, goose_common::ErrorCode::MemoryLimitExceeded);
    assert_eq!(error.message, "inbox full");
    assert_eq!(deposits.load(Ordering::Relaxed), 1);
}

#[test]
fn sparse_string_views_flush_on_wire_bytes() {
    let data = [
        ScalarValue::Utf8("y".repeat(600_000)),
        ScalarValue::Utf8("tiny".into()),
    ];
    let strings = Vector::from_scalars(&DataType::Utf8, &data).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let all = RowVector::new(schema, vec![Arc::new(strings)]).unwrap();
    let small = all.slice(1, 1);
    assert!(small.approx_memory_bytes() > 512 * 1024);
    let mut ex = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["retained".into()],
        1,
        None,
        crate::ShuffleWireCompression::Never,
    );
    ex.attempt = Some(1);
    with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        ShuffleTransport {
            profile: None,
            memory_only: false,
            mux_producers: None,
            stage_limit: usize::MAX,
            pool: &MemoryPool::unbounded(),
            retain_local: None,
            retain: Some(&|_, _, _| Ok(())),
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| unreachable!(),
        |s| {
            let mut writer = s.writer();
            writer.push(small.clone())?;
            writer.push(small)?;
            assert_eq!(writer.chunks[0].rows, 2);
            assert!(writer.charge.bytes() < 1024);
            writer.push(all)?;
            assert_eq!(writer.chunks[0].rows, 0);
            writer.finish()
        },
    )
    .unwrap();
}

#[test]
fn sparse_hash_inputs_batch_within_budget_and_live_push_is_immediate() {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let parent = RowVector::new(
        schema,
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("x".repeat(3 << 20)),
                    ScalarValue::Utf8("a small string outside inline storage".into()),
                ],
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let small = parent.slice(1, 1);
    assert!(small.approx_memory_bytes() > 2 << 20);
    for (overlap, attempt) in [(false, Some(0)), (false, None), (true, None)] {
        let staged = attempt.is_some();
        let mut exchange = OutgoingExchange::for_targets(
            1,
            Partitioning::Hash(vec![goose_ir::col("s")], 1),
            vec!["local".into()],
            64,
            None,
            crate::ShuffleWireCompression::Never,
        );
        exchange.local_target_idx = Some(0);
        exchange.stream_overlap = overlap;
        exchange.attempt = attempt;
        let count = AtomicUsize::new(0);
        with_streaming_shuffle_with_transport(
            &exchange,
            1,
            &AtomicBool::new(false),
            ShuffleTransport {
                profile: None,
                memory_only: false,
                mux_producers: None,
                stage_limit: usize::MAX,
                pool: &MemoryPool::unbounded(),
                retain_local: Some(&|_, _, batch| {
                    count.fetch_add(batch.num_rows, Ordering::Relaxed);
                    Ok(true)
                }),
                retain: None,
                peer_compress: None,
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, batch| {
                count.fetch_add(batch.num_rows, Ordering::Relaxed);
                Ok(())
            },
            |s| {
                let mut w = s.writer();
                w.push(small.clone())?;
                assert_eq!(count.load(Ordering::Relaxed), usize::from(!staged));
                assert_eq!(w.pending_rows, usize::from(staged));
                assert!(w.scatter_charge.bytes() < 16 * 1024);
                w.finish()
            },
        )
        .unwrap();
        assert_eq!(count.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn committed_scatter_forms_dense_decoded_batches_with_replayable_buckets() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let values: Vec<_> = (0..1024).map(ScalarValue::Int32).collect();
    let batch = RowVector::new(
        schema,
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int32, &values).unwrap(),
        )],
    )
    .unwrap();
    let mut exchange = OutgoingExchange::for_targets(
        1,
        Partitioning::Hash(vec![goose_ir::col("v")], 1),
        vec!["retained".into()],
        64,
        None,
        crate::ShuffleWireCompression::Never,
    );
    exchange.attempt = Some(1);
    let run = |limit, memory_only, writers| {
        let driver = std::thread::current().id();
        let pool = MemoryPool::new(limit);
        let decoded = AtomicUsize::new(0);
        let rows = AtomicUsize::new(0);
        let sum = AtomicU64::new(0);
        let (_, stats, _) = with_streaming_shuffle_with_transport(
            &exchange,
            1,
            &AtomicBool::new(false),
            ShuffleTransport {
                profile: None,
                memory_only,
                mux_producers: None,
                stage_limit: limit,
                pool: &pool,
                retain_local: None,
                retain: Some(&|_, _, frame| {
                    if writers == 1 {
                        assert_eq!(std::thread::current().id() == driver, memory_only);
                    }
                    for b in decode_row_vector_chunk(&frame).unwrap() {
                        decoded.fetch_add(1, Ordering::Relaxed);
                        rows.fetch_add(b.num_rows, Ordering::Relaxed);
                        let mut subtotal = 0;
                        for row in 0..b.num_rows {
                            let ScalarValue::Int32(value) = b.columns[0].get_scalar(row) else {
                                panic!("expected an integer");
                            };
                            subtotal += value as u64;
                        }
                        sum.fetch_add(subtotal, Ordering::Relaxed);
                    }
                    Ok(())
                }),
                peer_compress: None,
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, _| unreachable!(),
            |s| {
                assert!(s.concurrent_writers());
                assert_eq!(
                    s.writer_capacity().clamp(1, 2),
                    if limit == 1 << 20 { 1 } else { 2 }
                );
                let write = |_| {
                    let mut writer = s.writer();
                    for _ in 0..128 / writers {
                        writer.push(batch.clone())?;
                    }
                    writer.finish()
                };
                if writers == 1 {
                    return write(0);
                }
                for result in crate::pool::MorselThreadPool::global().map(writers, writers, write) {
                    result?;
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(rows.into_inner(), 128 * 1024);
        assert_eq!(sum.into_inner(), 128 * 1023 * 1024 / 2);
        assert_eq!(pool.reserved_bytes(), 0);
        (
            decoded.into_inner(),
            stats
                .iter()
                .map(|s| (s.bucket_id, s.rows, s.digest))
                .collect::<Vec<_>>(),
        )
    };
    let (dense, expected) = run(128 << 20, true, 1);
    let (narrow, replayed) = run(1 << 20, false, 1);
    assert_eq!(expected.len(), 64);
    assert_eq!(dense, 64);
    assert!(narrow > dense);
    assert_eq!(expected, replayed);
    let (_, parallel) = run(128 << 20, false, 2);
    assert_eq!(expected, parallel);
}

#[test]
fn self_shard_uses_serialized_size_to_admit_zero_copy_replay() {
    let values: Vec<_> = (0..16_384).map(ScalarValue::Int64).collect();
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RowVector::new(
        schema,
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &values).unwrap(),
        )],
    )
    .unwrap();
    assert!(
        goose_vector::GooseFrame::encode_workspace_bound(&batch) > COMMITTED_CHUNK_TARGET_BYTES
    );
    let mut out = OutgoingExchange::for_targets(
        1,
        Partitioning::Single,
        vec!["self".into()],
        1,
        None,
        crate::ShuffleWireCompression::Never,
    );
    out.local_target_idx = Some(0);
    out.attempt = Some(3);
    let cancelled = AtomicBool::new(false);
    let pool = MemoryPool::new(16 << 20);
    let retained = crate::distributed::retained::RetainedFrames::new(pool.clone());
    with_streaming_shuffle_with_transport(
        &out,
        1,
        &cancelled,
        ShuffleTransport {
            profile: None,
            memory_only: true,
            mux_producers: None,
            stage_limit: 4 << 20,
            pool: &pool,
            retain_local: Some(&|bucket, seq, batch| {
                retained.try_write_local(1, 3, bucket, seq, batch, &cancelled)
            }),
            retain: Some(&|_, _, _| unreachable!("self shard fits the decode window")),
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| unreachable!(),
        |s| {
            let mut writer = s.writer();
            writer.push(batch.clone())?;
            writer.finish()
        },
    )
    .unwrap();
    let local = retained.local_batch(1, (3, 0, 0)).unwrap();
    assert!(Arc::ptr_eq(&local.columns[0], &batch.columns[0]));
    let remote = retained.read(1, (3, 0, 0)).unwrap().unwrap();
    assert!(goose_vector::row_vector_chunk_decode_reservation(&remote).unwrap() <= 1 << 20);
    assert_eq!(
        decode_row_vector_chunk(&remote).unwrap()[0].get_row(16_383),
        batch.get_row(16_383)
    );
}

#[test]
fn repeated_small_local_hash_shards_share_a_replay_chunk() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let batch = RowVector::new(
        schema,
        vec![Arc::new(Vector::new_constant(ScalarValue::Int32(7), 64))],
    )
    .unwrap();
    let mut exchange = OutgoingExchange::for_targets(
        1,
        Partitioning::Hash(vec![goose_ir::col("v")], 1),
        vec!["local".into()],
        2,
        None,
        crate::ShuffleWireCompression::Never,
    );
    exchange.local_target_idx = Some(0);
    exchange.attempt = Some(1);
    let raw_rows = AtomicUsize::new(0);
    let wire_rows = AtomicUsize::new(0);
    let (_, stats, _) = with_streaming_shuffle_with_transport(
        &exchange,
        1,
        &AtomicBool::new(false),
        ShuffleTransport {
            profile: None,
            memory_only: false,
            mux_producers: None,
            stage_limit: usize::MAX,
            pool: &MemoryPool::unbounded(),
            retain_local: Some(&|_, seq, b| {
                assert_eq!(seq.fetch_add(1, Ordering::Relaxed), 0);
                raw_rows.fetch_add(b.num_rows, Ordering::Relaxed);
                Ok(true)
            }),
            retain: Some(&|_, seq, frame| {
                assert_eq!(seq, 1);
                let batches = decode_row_vector_chunk(&frame).unwrap();
                for b in batches {
                    assert_eq!(b.get_row(0), vec![ScalarValue::Int32(7)]);
                    wire_rows.fetch_add(b.num_rows, Ordering::Relaxed);
                }
                Ok(())
            }),
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| unreachable!(),
        |s| {
            let mut writer = s.writer();
            for _ in 0..64 {
                writer.push(batch.clone())?;
            }
            writer.finish()
        },
    )
    .unwrap();
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].output.as_ref().unwrap().count, 2);
    assert_eq!(raw_rows.load(Ordering::Relaxed), 64);
    assert_eq!(wire_rows.load(Ordering::Relaxed), 63 * 64);
}

#[test]
fn broadcast_preserves_local_arcs_and_sends_one_shared_chunk_per_remote() {
    let mut addrs = vec!["local-no-socket".to_owned()];
    let mut servers = Vec::new();
    let received = Arc::new(Mutex::new(Vec::new()));
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        addrs.push(listener.local_addr().unwrap().to_string());
        let stop = Arc::new(AtomicBool::new(false));
        let out = Arc::clone(&received);
        let handle = start_listener(listener, Arc::clone(&stop), false, move |msg| match msg {
            WireMessage::PushShuffleChunk { chunk_bytes, .. } => {
                out.lock().push(chunk_bytes);
                WireMessage::PushShuffleAck
            }
            _ => WireMessage::error(goose_common::ErrorCode::Internal, "expected a chunk"),
        })
        .unwrap();
        servers.push((stop, handle));
    }
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
    let col = Arc::new(Vector::new_constant(ScalarValue::Int32(3), 10));
    let b = RowVector::new(schema, vec![col.clone()]).unwrap();
    let mut exchange = OutgoingExchange::for_targets(
        2,
        Partitioning::Broadcast,
        addrs,
        1,
        None,
        crate::ShuffleWireCompression::Never,
    );
    exchange.local_target_idx = Some(0);
    let locals = AtomicUsize::new(0);
    with_streaming_shuffle(
        &exchange,
        4,
        &AtomicBool::new(false),
        |_, local| {
            locals.fetch_add(1, Ordering::Relaxed);
            assert!(Arc::ptr_eq(&local.columns[0], &col));
            Ok(())
        },
        |stream| {
            let mut writer = stream.writer();
            writer.push(b.clone())?;
            writer.push(b)?;
            writer.finish()
        },
    )
    .unwrap();
    let bytes = received.lock();
    assert_eq!(locals.load(Ordering::Relaxed), 2);
    assert_eq!(bytes.len(), 2);
    assert_eq!(bytes[0], bytes[1]);
    assert_eq!(decode_row_vector_chunk(&bytes[0]).unwrap().len(), 2);
    for (stop, h) in servers {
        stop.store(true, Ordering::Release);
        h.thread().unpark();
        h.join().unwrap();
    }
}

#[test]
fn auto_wire_compression_decides_per_peer_bucket_and_skips_local() {
    goose_io::ensure_wire_chunk_compression();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let n = 4_096usize;
    let ks: Vec<_> = (0..n as i64).map(ScalarValue::Int64).collect();
    let ss: Vec<_> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "highly_compressible_payload_{:02}_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                i % 4
            ))
        })
        .collect();
    let batch = RowVector::new(
        schema,
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &ks).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Utf8, &ss).unwrap()),
        ],
    )
    .unwrap();

    let addrs = vec![
        "10.0.0.1:9001".to_string(),
        "10.0.0.2:9001".to_string(),
        "10.0.1.3:9001".to_string(),
    ];
    let mut ex = OutgoingExchange::for_targets(
        11,
        Partitioning::Hash(vec![goose_ir::col("k")], 3),
        addrs.clone(),
        3,
        None,
        crate::ShuffleWireCompression::Auto,
    );
    ex.local_target_idx = Some(0);
    ex.attempt = Some(1);

    let frames = Mutex::new(std::collections::HashMap::<u16, Vec<Arc<Vec<u8>>>>::new());
    let peer_compress = |addr: &str| addr == "10.0.1.3:9001";
    with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        ShuffleTransport {
            profile: None,
            memory_only: true,
            mux_producers: None,
            stage_limit: usize::MAX,
            pool: &MemoryPool::unbounded(),
            retain_local: None,
            retain: Some(&|bucket, _, bytes| {
                frames.lock().entry(bucket).or_default().push(bytes);
                Ok(())
            }),
            peer_compress: Some(&peer_compress),
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| unreachable!(),
        |s| {
            let mut w = s.writer();
            w.push(batch.clone())?;
            w.finish()
        },
    )
    .unwrap();

    let frames = frames.into_inner();
    let is_compressed =
        |frame: &[u8]| (u32::from_le_bytes(frame[..4].try_into().unwrap()) & 0x8000_0000) != 0;
    // Bucket 0 (local) and bucket 1 (fast peer 10.0.0.2) stay uncompressed.
    assert!(frames[&0].iter().all(|f| !is_compressed(f)));
    assert!(frames[&1].iter().all(|f| !is_compressed(f)));
    // Bucket 2 (slow peer 10.0.1.3) is compressed via LZ4 and strictly smaller.
    assert!(frames[&2].iter().all(|f| is_compressed(f)));
    let fast_bytes: usize = frames[&1].iter().map(|f| f.len()).sum();
    let slow_bytes: usize = frames[&2].iter().map(|f| f.len()).sum();
    assert!(
        slow_bytes * 2 < fast_bytes,
        "slow={slow_bytes} fast={fast_bytes}"
    );

    // Broadcast under Auto compresses when any remote peer is slow, and skips when all are
    // fast.
    for (slow_remote, expect_compressed) in [(true, true), (false, false)] {
        let mut bcast = OutgoingExchange::for_targets(
            12,
            Partitioning::Broadcast,
            addrs.clone(),
            1,
            None,
            crate::ShuffleWireCompression::Auto,
        );
        bcast.local_target_idx = Some(0);
        bcast.attempt = Some(2);
        let out = Mutex::new(Vec::<Arc<Vec<u8>>>::new());
        let pred = |addr: &str| slow_remote && addr == "10.0.1.3:9001";
        with_streaming_shuffle_with_transport(
            &bcast,
            1,
            &AtomicBool::new(false),
            ShuffleTransport {
                profile: None,
                memory_only: true,
                mux_producers: None,
                stage_limit: usize::MAX,
                pool: &MemoryPool::unbounded(),
                retain_local: None,
                retain: Some(&|_, _, bytes| {
                    out.lock().push(bytes);
                    Ok(())
                }),
                peer_compress: Some(&pred),
                producer_worker_id: 0,
                shuffle_store: None,
            },
            |_, _| unreachable!(),
            |s| {
                let mut w = s.writer();
                w.push(batch.clone())?;
                w.finish()
            },
        )
        .unwrap();
        let out = out.into_inner();
        assert!(!out.is_empty());
        assert!(out.iter().all(|f| is_compressed(f) == expect_compressed));
    }
}

#[test]
fn scatter_deduplicates_shared_dictionary_slabs_and_compacts_remote_frames() {
    // 8,000 long strings (~500 KiB shared dictionary slab) referenced across 16 small batches
    // hashed into 16 buckets. Without shared-slab deduplication, charging the 500 KiB slab per
    // batch would overflow a tight scatter pool and flush every batch individually; with
    // deduplication + dictionary-preserving concat + compacted GooseFrame encoding, all 16
    // batches stage together and encode compactly as dictionaries.
    let dict_vals: Vec<ScalarValue> = (0..8_000)
        .map(|i| ScalarValue::Utf8(format!("shared_product_dictionary_label_{i:05}_payload")))
        .collect();
    let shared_dict = Arc::new(Vector::from_scalars(&DataType::Utf8, &dict_vals).unwrap());
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int32, false),
    ]));
    let mut batches = Vec::new();
    for b in 0..16u32 {
        // Only 32 distinct keys across all 16 batches so every bucket has high repetition.
        let indices: Vec<u32> = (0..256).map(|r| ((r + b) % 32) * 200).collect();
        let vals: Vec<i32> = (0..256).map(|r| (b * 256 + r) as i32).collect();
        let k_col = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&indices),
            values: Arc::clone(&shared_dict),
            nulls: None,
        }));
        let v_col = Arc::new(Vector::Flat(goose_vector::FlatVector::Int32 {
            values: goose_vector::AlignedBuffer::from_slice(&vals),
            nulls: None,
        }));
        batches.push(RowVector::new(Arc::clone(&schema), vec![k_col, v_col]).unwrap());
    }

    let mut exchange = OutgoingExchange::for_targets(
        9,
        Partitioning::Hash(vec![goose_ir::col("k")], 16),
        vec!["worker-0".into(), "worker-1".into()],
        16,
        None,
        crate::ShuffleWireCompression::Never,
    );
    exchange.attempt = Some(1);
    exchange.local_target_idx = Some(0);
    let retained_frames: Mutex<Vec<Arc<Vec<u8>>>> = Mutex::new(Vec::new());
    let retain = |_: u16, _: u64, bytes: Arc<Vec<u8>>| {
        retained_frames.lock().push(bytes);
        Ok(())
    };
    // Pool sized so scatter_pool (limit/8 = 8 MiB, scatter limit = 4 MiB) easily fits the
    // 500 KiB shared dict ONCE plus 16 batches of indices, whereas 16× naive dict charging
    // (~8 MiB + flattened workspace) would have flushed prematurely.
    let pool = MemoryPool::new(64 << 20);
    with_streaming_shuffle_with_transport(
        &exchange,
        10,
        &AtomicBool::new(false),
        ShuffleTransport {
            profile: None,
            memory_only: true,
            mux_producers: None,
            stage_limit: 64 << 20,
            pool: &pool,
            retain_local: None,
            retain: Some(&retain),
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| Ok(()),
        |stream| {
            let mut writer = stream.writer();
            for batch in batches {
                writer.push(batch)?;
            }
            // All 16 batches (4096 rows < target 65536) must stay staged together before
            // finish.
            assert_eq!(writer.pending.len(), 16);
            writer.finish()
        },
    )
    .unwrap();

    let frames = retained_frames.into_inner();
    assert!(!frames.is_empty());
    let mut total_rows = 0usize;
    let mut saw_dict = false;
    for frame in &frames {
        for decoded in decode_row_vector_chunk(frame).unwrap() {
            total_rows += decoded.num_rows;
            if let Vector::Dictionary(d) = decoded.column(0).as_ref() {
                saw_dict = true;
                assert!(
                    d.values.len() <= 32,
                    "expected compacted per-bucket dictionary <= 32 entries, got {}",
                    d.values.len()
                );
            }
        }
    }
    assert_eq!(total_rows, 16 * 256);
    assert!(
        saw_dict,
        "expected remote shuffle frames to preserve compacted dictionary encoding"
    );
}

#[test]
fn large_filter_keys_share_one_bloom_across_concurrent_drivers() {
    const DRIVERS: i64 = 4;
    const PER_DRIVER: i64 = 20_000;
    const LARGE: usize = DIRECT_BLOOM_MIN_WORDS * 2;
    const SMALL: usize = 64;
    let mut ex = OutgoingExchange::for_targets(
        3,
        Partitioning::Single,
        vec!["local".into()],
        1,
        None,
        crate::ShuffleWireCompression::Never,
    );
    ex.local_target_idx = Some(0);
    ex.filter_keys = vec![(0, LARGE as u32), (1, SMALL as u32), (2, LARGE as u32)];
    let schema = Arc::new(Schema::new(vec![
        Field::new("wide", DataType::Int64, false),
        Field::new("narrow", DataType::Int64, false),
        Field::new("few", DataType::Int64, false),
    ]));
    let wide = |d: i64, i: i64| (d * PER_DRIVER + i) * 7_919 - 3_000_000;
    let narrow = |d: i64, i: i64| 1_000 + d * 100 + i % 5;
    let few = |d: i64| 5_000 + d * 1_000;
    let pool = MemoryPool::unbounded();
    let ((), stats, _) = with_streaming_shuffle_with_transport(
        &ex,
        1,
        &AtomicBool::new(false),
        ShuffleTransport {
            profile: None,
            memory_only: false,
            mux_producers: None,
            stage_limit: usize::MAX,
            pool: &pool,
            retain_local: None,
            retain: None,
            peer_compress: None,
            producer_worker_id: 0,
            shuffle_store: None,
        },
        |_, _| Ok(()),
        |s| {
            // Shared Blooms and the merged small ring are charged once.
            let summary = pool.reserved_bytes();
            assert!(summary >= (2 * LARGE + SMALL + 2 * EXACT_REPLAY_KEYS) * 8);
            let barrier = std::sync::Barrier::new(DRIVERS as usize);
            std::thread::scope(|scope| {
                for d in 0..DRIVERS {
                    let (barrier, pool) = (&barrier, &pool);
                    let schema = schema.clone();
                    scope.spawn(move || {
                        let mut writer = s.writer();
                        barrier.wait();
                        // Each driver holds its small exact ring and observed keys only.
                        assert_eq!(
                            pool.reserved_bytes() - summary,
                            DRIVERS as usize * (SMALL + 2 * EXACT_REPLAY_KEYS) * 8
                        );
                        barrier.wait();
                        let column = |values: Vec<i64>| {
                            Arc::new(
                                Vector::from_scalars(
                                    &DataType::Int64,
                                    &values
                                        .into_iter()
                                        .map(ScalarValue::Int64)
                                        .collect::<Vec<_>>(),
                                )
                                .unwrap(),
                            )
                        };
                        for chunk in (0..PER_DRIVER).collect::<Vec<_>>().chunks(4_096) {
                            let batch = RowVector::new(
                                schema.clone(),
                                vec![
                                    column(chunk.iter().map(|&i| wide(d, i)).collect()),
                                    column(chunk.iter().map(|&i| narrow(d, i)).collect()),
                                    column(chunk.iter().map(|_| few(d)).collect()),
                                ],
                            )
                            .unwrap();
                            writer.push(batch).unwrap();
                        }
                        writer.finish().unwrap();
                    });
                }
            });
            Ok(())
        },
    )
    .unwrap();
    let ranges = &stats[0].key_ranges;
    assert_eq!(ranges.len(), 3);
    // A shared Bloom that observed few keys replays them into an exact ring.
    let (slot, tiny) = &ranges[2];
    assert_eq!(*slot, 2);
    assert!(!tiny.is_bloom);
    let set = tiny.clone().into_scan_set(2).unwrap();
    assert!(!set.is_bloom);
    assert_eq!(set.words.len(), 48);
    let decoded: Vec<i64> = (set.base..=set.max)
        .filter(|&n| {
            let offset = (n - set.base) as usize;
            set.words[offset / 64] & (1 << (offset % 64)) != 0
        })
        .collect();
    assert_eq!(decoded, (0..DRIVERS).map(few).collect::<Vec<_>>());
    let (slot, large) = &ranges[0];
    assert_eq!(*slot, 0);
    assert!(large.is_bloom);
    assert_eq!(large.words.len(), LARGE);
    assert_eq!(large.min, wide(0, 0));
    assert_eq!(large.max, wide(DRIVERS - 1, PER_DRIVER - 1));
    let mut mask = 0u64;
    let bloom = goose_vector::BloomFilter::from_blocks(Arc::new(large.words.clone()));
    for d in 0..DRIVERS {
        for i in 0..PER_DRIVER {
            let key = wide(d, i);
            mask |= 1 << (key as u64 & 63);
            assert!(bloom.might_contain_hash(goose_common::hash::hash_u64(key as u64)));
        }
    }
    assert_eq!(large.mask, mask);
    let (slot, small) = &ranges[1];
    assert_eq!(*slot, 1);
    assert!(!small.is_bloom);
    assert_eq!((small.min, small.max), (1_000, narrow(DRIVERS - 1, 4)));
    let set = small.clone().into_scan_set(1).unwrap();
    assert!(!set.is_bloom);
    let decoded: Vec<i64> = (set.base..=set.max)
        .filter(|&n| {
            let offset = (n - set.base) as usize;
            set.words[offset / 64] & (1 << (offset % 64)) != 0
        })
        .collect();
    let expected: Vec<i64> = (0..DRIVERS)
        .flat_map(|d| (0..5).map(move |i| narrow(d, i)))
        .collect();
    assert_eq!(decoded, expected);
}

/// Takes at most one batch from `stream` every simulated millisecond until it ends,
/// with `poll_batch`, which never waits on the host.
fn consume_every_ms(
    runtime: &goose_common::runtime::SimRuntime,
    stream: Arc<dyn crate::ExchangeBatchStream>,
    rows: Arc<Mutex<Vec<Vec<ScalarValue>>>>,
) {
    use goose_common::runtime::EventKind;
    use goose_common::runtime::SimEvent;
    match stream.poll_batch() {
        Ok(std::task::Poll::Ready(None)) | Err(_) => return,
        Ok(std::task::Poll::Ready(Some(batch))) => {
            let batch = batch.compact();
            rows.lock()
                .extend((0..batch.num_rows).map(|i| batch.get_row(i)));
        }
        Ok(std::task::Poll::Pending) => {}
    }
    runtime.schedule_after(
        1_000_000,
        SimEvent::new(EventKind::Workload, "consumer", 0),
        move |runtime| consume_every_ms(runtime, stream, rows),
    );
}

/// A simulated stage writing into a real worker inbox through a one-byte credit
/// window, consumed by `consume_every_ms`.
struct InboxStage {
    runtime: Arc<goose_common::runtime::SimRuntime>,
    inbox: Arc<super::super::inbox::WorkerInbox>,
    rows: Arc<Mutex<Vec<Vec<ScalarValue>>>>,
    /// Drivers inside inbox admission. While a simulated driver runs, every other one
    /// counted here is suspended waiting for credit.
    admitting: Arc<AtomicUsize>,
}

const INBOX_JOB: u64 = 1;
const INBOX_EXCHANGE: u64 = 7;

impl InboxStage {
    /// Opens the exchange and schedules the consumer's first poll one millisecond in.
    fn open(runtime: &Arc<goose_common::runtime::SimRuntime>) -> Self {
        let inbox = Arc::new(super::super::inbox::WorkerInbox::default());
        inbox.open(INBOX_JOB);
        // A one-byte window admits a single chunk until the consumer takes it.
        inbox
            .open_stream_exchange(INBOX_JOB, INBOX_EXCHANGE, 1, 1)
            .unwrap();
        let stream = inbox
            .open_stream(
                INBOX_JOB,
                INBOX_EXCHANGE,
                None,
                false,
                MemoryPool::unbounded(),
            )
            .unwrap();
        let rows = Arc::new(Mutex::new(Vec::new()));
        let consumer = rows.clone();
        runtime.schedule_after(
            1_000_000,
            goose_common::runtime::SimEvent::new(
                goose_common::runtime::EventKind::Workload,
                "consumer",
                0,
            ),
            move |runtime| consume_every_ms(runtime, stream, consumer),
        );
        Self {
            runtime: runtime.clone(),
            inbox,
            rows,
            admitting: Arc::default(),
        }
    }

    /// Runs `plan` as a local streaming stage into the inbox, finishes the producer and
    /// lets the consumer drain the exchange.
    fn run(
        &self,
        plan: &crate::PhysicalPlan,
        ctx: &crate::ExecutionContext<'_>,
    ) -> Result<(crate::ExecutionProfileNode, Vec<BucketStat>), DistributedError> {
        let mut ex = OutgoingExchange::for_targets(
            INBOX_EXCHANGE,
            Partitioning::Single,
            vec!["local".into()],
            1,
            None,
            crate::ShuffleWireCompression::Always,
        );
        ex.local_target_idx = Some(0);
        let staged = with_streaming_shuffle(
            &ex,
            INBOX_JOB,
            &AtomicBool::new(false),
            |bucket, batch| {
                self.admitting.fetch_add(1, Ordering::AcqRel);
                let pushed = self.inbox.push_local(
                    INBOX_JOB,
                    INBOX_EXCHANGE,
                    bucket,
                    vec![batch],
                    usize::MAX,
                );
                self.admitting.fetch_sub(1, Ordering::AcqRel);
                pushed
            },
            |s| crate::engine::execute_streaming_stage(plan, ctx, s),
        );
        if staged.is_ok() {
            self.inbox
                .finish_stream_producer(INBOX_JOB, INBOX_EXCHANGE, 0)
                .unwrap();
            self.runtime.run_until_idle().unwrap();
        }
        staged
    }

    fn rows(&self) -> Vec<Vec<ScalarValue>> {
        self.rows.lock().clone()
    }
}

/// Runs `test` on its own thread inside a fresh simulation. A regression that waits on
/// a host condition variable only the simulated consumer could signal never returns;
/// the watchdog reports it as a failure instead of hanging the suite.
fn simulated_with_watchdog<T: Send + 'static>(
    seed: u64,
    test: impl FnOnce(&Arc<goose_common::runtime::SimRuntime>) -> T + Send + 'static,
) -> T {
    simulated_with_config(goose_common::runtime::SimConfig::new(seed), test)
}

/// [`simulated_with_watchdog`] with a runtime built from `config`, such as one that
/// injects faults or limits its event budget.
fn simulated_with_config<T: Send + 'static>(
    config: goose_common::runtime::SimConfig,
    test: impl FnOnce(&Arc<goose_common::runtime::SimRuntime>) -> T + Send + 'static,
) -> T {
    let (done, outcome) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = goose_common::runtime::SimRuntime::new(config);
        let context = goose_common::GlobalContext::isolated()
            .simulation(runtime.clone())
            .parallelism(2)
            .build();
        let _entered = context.enter();
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(60_000)).enter();
        let _ = done.send(test(&runtime));
    });
    outcome
        .recv_timeout(std::time::Duration::from_secs(60))
        .expect("the simulated stage waited on the host or panicked")
}

#[test]
fn a_simulated_blocking_sort_releases_each_frame_on_the_virtual_consumer() {
    use goose_ir::SortExpr;
    use goose_ir::col;

    use crate::ExecutionConfig;
    use crate::ExecutionContext;
    use crate::PhysicalPlan;

    const ROWS: i32 = 24;
    let (admitted, batches, rows, now, failure) = simulated_with_watchdog(31, |runtime| {
        let stage = InboxStage::open(runtime);
        let schema = Schema::new(vec![Field::new("x", DataType::Int32, false)]);
        // A blocking root: the sort emits its ordered result in two-row batches.
        let plan = PhysicalPlan::Sort {
            input: Box::new(PhysicalPlan::Values {
                schema,
                rows: (0..ROWS)
                    .rev()
                    .map(|v| vec![ScalarValue::Int32(v)])
                    .collect(),
            }),
            exprs: vec![SortExpr::new(col("x"), true, false)],
        };
        let cfg = ExecutionConfig::default().with_batch_size(2);
        let catalog = Default::default();
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (profile, _) = stage.run(&plan, &ctx).unwrap();
        let schedule = profile
            .metrics
            .output_schedule
            .expect("blocking-root output");
        (
            schedule.admitted,
            schedule.batches,
            stage.rows(),
            runtime.now_ns(),
            runtime.failure(),
        )
    });
    assert!(failure.is_none(), "{failure:?}");
    assert_eq!(admitted, 1);
    assert!(batches > 1, "{batches}");
    assert_eq!(
        rows,
        (0..ROWS)
            .map(|v| vec![ScalarValue::Int32(v)])
            .collect::<Vec<_>>()
    );
    // The first frame is admitted at once; each later one waits for the consumer's next
    // millisecond.
    assert!(now >= (batches - 1) * 1_000_000, "{now}");
}

/// Reads two nullable `Int32` columns, so outer-join rows compare without the null's type.
fn int32_pairs(rows: &[Vec<ScalarValue>]) -> Vec<(Option<i32>, Option<i32>)> {
    let value = |v: &ScalarValue| match v {
        ScalarValue::Int32(v) => Some(*v),
        v if v.is_null() => None,
        v => panic!("unexpected value {v:?}"),
    };
    let mut pairs: Vec<_> = rows
        .iter()
        .map(|row| (value(&row[0]), value(&row[1])))
        .collect();
    pairs.sort_unstable();
    pairs
}

#[test]
fn simulated_unmatched_build_rows_suspend_on_the_virtual_consumer() {
    use goose_ir::JoinType;
    use goose_ir::col;

    use crate::ExecutionConfig;
    use crate::ExecutionContext;
    use crate::PhysicalPlan;

    const BUILD: i32 = 24;
    const BATCH: usize = 2;
    // Probe keys 0 and 1 match; -1 has no build row and survives only a FULL join.
    const PROBE: [i32; 3] = [-1, 0, 1];
    const UNMATCHED_BATCHES: u64 = (BUILD as u64 - 2).div_ceil(BATCH as u64);
    for (seed, join_type) in [(37, JoinType::Right), (41, JoinType::Full)] {
        let (rows, now, failure) = simulated_with_watchdog(seed, move |runtime| {
            let stage = InboxStage::open(runtime);
            let side = |name: &str, keys: Vec<i32>| PhysicalPlan::Values {
                schema: Schema::new(vec![Field::new(name, DataType::Int32, false)]),
                rows: keys
                    .into_iter()
                    .map(|k| vec![ScalarValue::Int32(k)])
                    .collect(),
            };
            // Every build row past the probe keys reaches the exchange only after the
            // probe drivers returned, in two-row batches.
            let plan = PhysicalPlan::HashJoin {
                build_side: crate::planner::BuildSide::Right,
                left: Box::new(side("p", PROBE.to_vec())),
                right: Box::new(side("b", (0..BUILD).collect())),
                join_type,
                on: vec![(col("p"), col("b"))],
                null_equals_null: vec![],
                filter: None,
                schema: Schema::new(vec![
                    Field::new("p", DataType::Int32, true),
                    Field::new("b", DataType::Int32, true),
                ]),
                output_projection: None,
            };
            let cfg = ExecutionConfig::default().with_batch_size(BATCH);
            let catalog = Default::default();
            let ctx = ExecutionContext::local(&cfg, &catalog);
            stage.run(&plan, &ctx).unwrap();
            (stage.rows(), runtime.now_ns(), runtime.failure())
        });
        assert!(failure.is_none(), "{join_type:?}: {failure:?}");
        let mut expected: Vec<_> = (0..BUILD)
            .map(|k| ((k < 2).then_some(k), Some(k)))
            .collect();
        if join_type == JoinType::Full {
            expected.push((Some(-1), None));
        }
        expected.sort_unstable();
        assert_eq!(int32_pairs(&rows), expected, "{join_type:?}");
        // Each unmatched batch after the first waits for the consumer's next millisecond.
        assert!(
            now >= (UNMATCHED_BATCHES - 1) * 1_000_000,
            "{join_type:?}: {now}"
        );
    }
}

#[test]
fn a_simulated_streaming_partial_releases_its_final_flush_on_the_virtual_consumer() {
    use goose_ir::col;
    use goose_ir::count_star;

    use crate::ExecutionConfig;
    use crate::ExecutionContext;
    use crate::HashAggMode;
    use crate::PhysicalPlan;

    const GROUPS: i32 = 24;
    let (operator, batches, rows, now, failure) = simulated_with_watchdog(43, |runtime| {
        let stage = InboxStage::open(runtime);
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]);
        // Every key arrives twice; an unbounded pool keeps all groups until the final
        // flush, which emits them in two-row batches after the drivers returned.
        let plan = PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Values {
                schema: schema.clone(),
                rows: (0..2 * GROUPS)
                    .map(|v| vec![ScalarValue::Int32(v % GROUPS)])
                    .collect(),
            }),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![count_star().alias("cnt")],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Partial,
            schema: Schema::new(vec![
                schema.field(0).clone(),
                Field::new("cnt", DataType::Int64, false),
            ]),
        };
        let cfg = ExecutionConfig::default().with_batch_size(2);
        let catalog = Default::default();
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (profile, _) = stage.run(&plan, &ctx).unwrap();
        (
            profile.operator,
            profile.metrics.batches_out,
            stage.rows(),
            runtime.now_ns(),
            runtime.failure(),
        )
    });
    assert!(failure.is_none(), "{failure:?}");
    assert!(operator.contains("StreamingPartial"), "{operator}");
    assert!(batches > 1, "{batches}");
    // Drivers may each hold part of a group; the partial counts add up per key.
    let mut counts = vec![0i64; GROUPS as usize];
    for row in &rows {
        let [ScalarValue::Int32(key), ScalarValue::Int64(count)] = row[..] else {
            panic!("unexpected aggregate output {row:?}")
        };
        counts[key as usize] += count;
    }
    assert!(counts.iter().all(|&c| c == 2), "{counts:?}");
    // Each flushed batch after the first waits for the consumer's next millisecond.
    assert!(now >= (batches - 1) * 1_000_000, "{now}");
}

const SPLIT_BATCHES: usize = 256;
const SPLIT_ROWS: usize = 2;

/// One of the two splits of [`SplitSource`].
#[derive(Debug)]
struct Split {
    failing: bool,
}

impl goose_vector::CustomMorsel for Split {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn estimated_rows(&self) -> usize {
        SPLIT_BATCHES * SPLIT_ROWS
    }
}

/// Emits two-row batches. The failing split emits one, then fails with a storage
/// error the first time it runs while its sibling waits in inbox admission.
struct SplitCursor {
    schema: Arc<Schema>,
    failing: bool,
    emitted: usize,
    admitting: Arc<AtomicUsize>,
}

impl goose_vector::MorselBatchCursor for SplitCursor {
    fn poll_next_batch(&mut self) -> exn::Result<goose_vector::MorselPoll, goose_vector::IoError> {
        if self.failing && self.emitted != 0 && self.admitting.load(Ordering::Acquire) != 0 {
            exn::bail!(goose_vector::IoError::data_corruption(
                "storage failed while a sibling waited for credit"
            ));
        }
        if self.emitted == SPLIT_BATCHES {
            return Ok(goose_vector::MorselPoll::Done);
        }
        self.emitted += 1;
        let value = ScalarValue::Int32(self.emitted as i32);
        let column = Vector::from_scalars(&DataType::Int32, &vec![value; SPLIT_ROWS]).unwrap();
        Ok(goose_vector::MorselPoll::Batch(
            RowVector::new(self.schema.clone(), vec![Arc::new(column)]).unwrap(),
        ))
    }
}

/// A table of two splits for two scan drivers; one of them fails mid-scan.
struct SplitSource {
    schema: Schema,
    admitting: Arc<AtomicUsize>,
}

impl goose_vector::TableSource for SplitSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        "split"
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
    ) -> exn::Result<
        (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
        goose_vector::IoError,
    > {
        let morsels = [false, true]
            .map(|failing| goose_vector::IoMorsel::custom(Split { failing }))
            .to_vec();
        Ok((morsels, goose_vector::ScanPlanStats::default()))
    }
    fn open_morsel_cursor(
        &self,
        morsel: &goose_vector::IoMorsel,
        _batch_size: usize,
        _max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, goose_vector::IoError> {
        let split = morsel.downcast_custom::<Split>().expect("a split");
        Ok(Some(Box::new(SplitCursor {
            schema: Arc::new(self.schema.clone()),
            failing: split.failing,
            emitted: 0,
            admitting: self.admitting.clone(),
        })))
    }
    fn read_morsel(
        &self,
        _morsel: &goose_vector::IoMorsel,
        _batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
        unreachable!("the scan uses open_morsel_cursor")
    }
}

#[test]
fn a_storage_error_survives_the_retirement_of_a_sibling_waiting_for_credit() {
    use goose_ir::TableScanSpec;
    use goose_vector::TableSource;

    use crate::ExecutionConfig;
    use crate::ExecutionContext;
    use crate::PhysicalPlan;

    for seed in [47, 53, 59] {
        let (error, failure) = simulated_with_watchdog(seed, |runtime| {
            let stage = InboxStage::open(runtime);
            let schema = Schema::new(vec![Field::new("v", DataType::Int32, false)]);
            let source = Arc::new(SplitSource {
                schema: schema.clone(),
                admitting: stage.admitting.clone(),
            });
            let catalog = std::collections::HashMap::from([(
                "split".to_owned(),
                source as Arc<dyn TableSource>,
            )]);
            let plan = PhysicalPlan::Scan {
                spec: TableScanSpec::new("split", schema),
            };
            let cfg = ExecutionConfig::default()
                .with_num_drivers(2)
                .with_batch_size(SPLIT_ROWS);
            let ctx = ExecutionContext::local(&cfg, &catalog);
            // The scope retires the waiting sibling, whose admission then stops.
            let error = stage
                .run(&plan, &ctx)
                .expect_err("the failing split fails the stage");
            (error, runtime.failure())
        });
        assert!(failure.is_none(), "seed {seed}: {failure:?}");
        assert_eq!(
            error.code,
            goose_common::ErrorCode::DataCorruption,
            "seed {seed}: {}",
            error.message
        );
        assert!(
            error.message.contains("storage failed"),
            "seed {seed}: {}",
            error.message
        );
    }
}

/// A batch of `rows` consecutive `Int64` values from `start` in its own allocation.
fn int64_batch(start: i64, rows: usize) -> RowVector {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let values: Vec<_> = (start..).take(rows).map(ScalarValue::Int64).collect();
    let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    RowVector::new(schema, vec![Arc::new(column)]).unwrap()
}

#[test]
fn an_event_budget_exhausted_inside_inbox_admission_leaves_no_ledger_charge() {
    use std::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;

    use goose_common::runtime::FailureKind;
    use goose_common::runtime::FaultPoint;
    use goose_common::runtime::SimConfig;
    use goose_common::runtime::SimFailure;

    let pool = MemoryPool::new(1 << 20);
    let inbox = Arc::new(super::super::inbox::WorkerInbox::with_pool(pool.clone()));
    inbox.open(INBOX_JOB);
    let batch = int64_batch(0, 64);
    // A chunk queued before the simulation holds the slab the next admission shares.
    inbox
        .push_local(
            INBOX_JOB,
            INBOX_EXCHANGE,
            0,
            vec![batch.slice(0, 32)],
            usize::MAX,
        )
        .unwrap();
    let queued = (
        inbox.tracked_bytes(),
        inbox.tracked_allocations_len(),
        pool.reserved_bytes(),
    );
    assert!(queued.0 > 0 && queued.1 > 0, "{queued:?}");
    // Every reservation fires a fault, and recording it exhausts the event budget, so
    // the physical reservation of the next chunk unwinds out of admission.
    let config = SimConfig::new(61)
        .fault(FaultPoint::MemoryReserve, 1_000_000)
        .max_events(0);
    let (kind, unwound, cleared) = simulated_with_config(config, {
        let (inbox, pool) = (inbox.clone(), pool.clone());
        move |_| {
            let payload = catch_unwind(AssertUnwindSafe(|| {
                inbox.push_local(
                    INBOX_JOB,
                    INBOX_EXCHANGE,
                    0,
                    vec![batch.slice(32, 32)],
                    usize::MAX,
                )
            }))
            .expect_err("an exhausted event budget unwinds");
            let kind = payload
                .downcast::<SimFailure>()
                .expect("a simulation failure")
                .kind;
            let unwound = (
                inbox.tracked_bytes(),
                inbox.tracked_allocations_len(),
                pool.reserved_bytes(),
            );
            inbox.clear(INBOX_JOB).unwrap();
            let cleared = (
                inbox.tracked_bytes(),
                inbox.tracked_allocations_len(),
                pool.reserved_bytes(),
            );
            (kind, unwound, cleared)
        }
    });
    assert_eq!(kind, FailureKind::Livelock);
    // The unwound admission left exactly the queued chunk's charge behind.
    assert_eq!(unwound, queued);
    assert_eq!(cleared, (0, 0, 0));
}

#[test]
fn a_simulated_credit_wait_outside_a_continuation_fails_instead_of_waiting_on_the_host() {
    let error = simulated_with_watchdog(67, |_| {
        let inbox = super::super::inbox::WorkerInbox::default();
        inbox.open(INBOX_JOB);
        inbox
            .open_stream_exchange(INBOX_JOB, INBOX_EXCHANGE, 1, 1)
            .unwrap();
        let push = |start| {
            inbox.push_local(
                INBOX_JOB,
                INBOX_EXCHANGE,
                0,
                vec![int64_batch(start, 8)],
                usize::MAX,
            )
        };
        push(0).unwrap();
        // The window is full and no continuation can suspend: only the simulated
        // consumer could return credit, and it never runs while this thread waits.
        push(8).unwrap_err()
    });
    assert_eq!(
        error.code,
        goose_common::ErrorCode::Internal,
        "{}",
        error.message
    );
    assert!(
        error.message.contains("outside a cooperative continuation"),
        "{}",
        error.message
    );
}

#[test]
fn a_simulated_capacity_wait_times_out_on_the_virtual_clock() {
    let timeout = crate::distributed::transport::FRAME_TIMEOUT.as_nanos() as u64;
    let (error, waited, failure) = simulated_with_watchdog(71, |runtime| {
        // Room for one 8 KiB chunk, and an unlimited window: the second chunk waits for
        // backing memory that no consumer ever returns.
        let pool = MemoryPool::new(12 << 10);
        let inbox = super::super::inbox::WorkerInbox::with_pool(pool);
        inbox.open(INBOX_JOB);
        inbox
            .open_stream_exchange(INBOX_JOB, INBOX_EXCHANGE, 1, usize::MAX)
            .unwrap();
        let started = runtime.now_ns();
        let error = crate::pool::credit::cooperative(|| {
            for start in [0, 1024] {
                inbox
                    .push_local(
                        INBOX_JOB,
                        INBOX_EXCHANGE,
                        0,
                        vec![int64_batch(start, 1024)],
                        usize::MAX,
                    )
                    .map_err(ExecError::from)?;
            }
            Ok(())
        })
        .unwrap_err();
        (
            (error.code, error.message.clone()),
            runtime.now_ns() - started,
            runtime.failure(),
        )
    });
    assert!(failure.is_none(), "{failure:?}");
    let (code, message) = error;
    assert_eq!(
        code,
        goose_common::ErrorCode::MemoryLimitExceeded,
        "{message}"
    );
    assert!(message.contains("No additional capacity"), "{message}");
    // The scheduler wakes the blocked driver at the frame timeout, well before the
    // query deadline.
    assert!(
        (timeout..timeout + 1_000_000_000).contains(&waited),
        "{waited}"
    );
}
