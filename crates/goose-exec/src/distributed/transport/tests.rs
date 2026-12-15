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

use std::io::Read;
use std::io::Write;
use std::io::{self};
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use fastant::Instant;
use parking_lot::Mutex;

use super::client::*;
use super::framing::*;
use super::listener::*;
use super::*;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::WireMessage;

#[test]
fn root_delivery_error_is_recorded_before_stopping_the_worker() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let recorded = AtomicBool::new(false);
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (mut socket, _) = listener.accept().unwrap();
            read_frame(&mut socket).unwrap();
            let row = goose_vector::RowVector::new_with_rows(
                Arc::new(goose_ir::Schema::empty()),
                Vec::new(),
                1,
            )
            .unwrap();
            write_frame(
                &mut socket,
                &WireMessage::StageResultBatch {
                    bytes: goose_vector::encode_row_vector_chunk(&[row]).into(),
                },
            )
            .unwrap();
            assert!(matches!(
                read_frame(&mut socket).unwrap(),
                WireMessage::StopResultStream
            ));
            assert!(recorded.load(Ordering::Acquire));
        });
        let sink: crate::engine::RootOutput =
            Arc::new(|_| Err(crate::ExecError::transport("output closed").into()));
        let error = send_result_stage(
            &addr,
            &WireMessage::ping(),
            &sink,
            crate::MemoryPool::unbounded(),
            |error| {
                assert_eq!(error.code, goose_ir::ErrorCode::Transport);
                assert_eq!(error.message, "output closed");
                assert!(!recorded.swap(true, Ordering::AcqRel));
            },
        )
        .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Transport);
        worker.join().unwrap();
    });
}

#[test]
fn failed_root_reply_cannot_be_checked_out_for_the_next_rpc() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = thread::spawn(move || {
        let (mut failed, _) = listener.accept().unwrap();
        read_frame(&mut failed).unwrap();
        write_frame(
            &mut failed,
            &WireMessage::error(goose_ir::ErrorCode::Cancelled, "root closed"),
        )
        .unwrap();
        failed
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        assert_eq!(failed.read(&mut [0]).unwrap(), 0);
        let (mut fresh, _) = listener.accept().unwrap();
        assert!(matches!(
            read_frame(&mut fresh).unwrap(),
            WireMessage::Ping { .. }
        ));
        write_frame(&mut fresh, &WireMessage::Ack).unwrap();
    });
    let sink: crate::engine::RootOutput = Arc::new(|_| Ok(()));
    let error = send_result_stage(
        &addr,
        &WireMessage::ping(),
        &sink,
        crate::MemoryPool::unbounded(),
        |_| panic!("worker reply failed before result delivery"),
    )
    .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    assert!(matches!(
        send_rpc(&addr, &WireMessage::ping()).unwrap(),
        WireMessage::Ack
    ));
    server.join().unwrap();
}

#[test]
fn credit_listener_accepts_charges_and_rejects_frames_over_16_kib() {
    use std::sync::atomic::AtomicUsize;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(AtomicUsize::new(0));
    let received = seen.clone();
    let server = start_listener(listener, shutdown.clone(), true, move |message| {
        assert!(matches!(
            message,
            WireMessage::ChargeScanBytes { bytes: 1024, .. }
        ));
        received.fetch_add(1, Ordering::Relaxed);
        WireMessage::ScanCreditGranted {
            granted_bytes: 2048,
        }
    })
    .unwrap();
    let mut socket = TcpStream::connect(addr).unwrap();
    let report = WireMessage::ChargeScanBytes {
        job_id: 1,
        worker: "reader".into(),
        bytes: 1024,
        desired_bytes: 4096,
        refund_bytes: 0,
    };
    let valid = write_frame(&mut socket, &report).and_then(|()| read_frame(&mut socket));

    let mut oversized = TcpStream::connect(addr).unwrap();
    oversized
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    oversized
        .write_all(&(16 * 1024u32 + 1).to_le_bytes())
        .unwrap();
    let capped = match oversized.read(&mut [0]) {
        Ok(0) => true,
        Err(error) => error.kind() == io::ErrorKind::ConnectionReset,
        Ok(_) => false,
    };
    shutdown.store(true, Ordering::Release);
    server.thread().unpark();
    server.join().unwrap();
    assert!(matches!(
        valid,
        Ok(WireMessage::ScanCreditGranted {
            granted_bytes: 2048
        })
    ));
    assert!(
        capped,
        "oversized frame length should close the connection without reading its body"
    );
    assert_eq!(seen.load(Ordering::Relaxed), 1);
}

#[test]
fn cleanup_rpcs_survive_an_expired_query_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        for _ in 0..2 {
            let request = read_frame(&mut socket).unwrap();
            assert!(matches!(
                request,
                WireMessage::CancelJob { job_id: 42 } | WireMessage::ClearJob { job_id: 42 }
            ));
            write_frame(&mut socket, &WireMessage::Ack).unwrap();
        }
    });
    let _scope = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    for message in [
        WireMessage::CancelJob { job_id: 42 },
        WireMessage::ClearJob { job_id: 42 },
    ] {
        assert!(matches!(
            send_rpc_typed(&addr.to_string(), &message).unwrap(),
            WireMessage::Ack
        ));
    }
    let error = send_rpc_typed(&addr.to_string(), &WireMessage::ping()).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    peer.join().unwrap();
}

#[test]
fn direct_rpc_auth_precedes_requests_and_limits_pool_reuse() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let token = RpcAuthToken::new("fixture-worker-token");
    let server = start_listener_with_auth(
        listener,
        shutdown.clone(),
        false,
        Some(token.clone().with_additional(["previous-fixture-token"])),
        |_| WireMessage::Ack,
    )
    .unwrap();
    let send = || send_rpc(&addr, &WireMessage::ping());
    let assert_denied = || assert_eq!(send().unwrap_err().code, goose_ir::ErrorCode::AuthRequired);
    assert_denied();
    {
        let _scope = RpcAuthScope::enter(Some(&token));
        for _ in 0..2 {
            assert!(matches!(send().unwrap(), WireMessage::Ack));
        }
    }
    assert_denied();
    {
        let previous = RpcAuthToken::new("previous-fixture-token");
        let _scope = RpcAuthScope::enter(Some(&previous));
        assert!(matches!(send().unwrap(), WireMessage::Ack));
    }
    {
        let wrong = RpcAuthToken::new("different-fixture-token");
        let _scope = RpcAuthScope::enter(Some(&wrong));
        assert_denied();
    }
    shutdown.store(true, Ordering::Release);
    server.thread().unpark();
    server.join().unwrap();
}

#[test]
fn stage_rpc_stops_waiting_for_a_silent_worker_at_the_query_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let msg = WireMessage::RunStage {
        stream_results: false,
        job_id: 1,
        stage_id: 1,
        worker_id: 0,
        num_workers: 1,
        plan: crate::PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: goose_ir::Schema::empty(),
        },
        stage_scans: vec![],
        outgoing: None,
        incoming_shuffle: None,
        incoming_object_store_exchanges: vec![],
        incoming_exchanges: vec![],
        split_policy: None,
        memory_limit_bytes: None,
        deadline: goose_vector::QueryDeadline::after_ms(Some(40)),
        query_deadline: goose_vector::QueryDeadline::after_ms(Some(40)),
        tenant: goose_ir::TenantTag::current(),
        max_scan_bytes: None,
    };
    // The listener accepts connections in its backlog but sends no response.
    let t = Instant::now();
    let error = send_rpc_typed(&addr, &msg).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    assert!(t.elapsed() < Duration::from_secs(1));
}

#[test]
fn transport_pools_scale_with_cpu() {
    assert_eq!(pool_sizes(1), (4, 4));
    assert_eq!(pool_sizes(8), (16, 8));
    assert_eq!(pool_sizes(24), (32, 24));
    assert_eq!(pool_sizes(96), (32, 32));
    assert_eq!(pool_sizes(256), (32, 32));
}

#[test]
fn bulk_shuffle_frames_use_the_transfer_budget() {
    for tag in [
        WireMessage::PUSH_SHUFFLE_CHUNK_TAG,
        WireMessage::RESTORE_EXCHANGE_CHUNKS_TAG,
        WireMessage::CREDITED_CHUNK_TAG,
        WireMessage::COMMITTED_CHUNK_TAG,
        WireMessage::COMMITTED_CHUNKS_TAG,
    ] {
        assert_eq!(frame_timeout(Some(tag)), TRANSFER_TIMEOUT);
    }
    assert_eq!(frame_timeout(None), FRAME_TIMEOUT);
    assert_eq!(
        frame_timeout(Some(WireMessage::ping().encode()[0])),
        FRAME_TIMEOUT
    );
    for msg in [
        WireMessage::ReadCommittedChunk {
            route: None,
            job: 1,
            attempt: 0,
            bucket: 0,
            seq: 0,
            feedback: None,
        },
        WireMessage::ReadCommittedChunks {
            route: None,
            job: 1,
            keys: vec![(0, 0, 0), (0, 0, 1)],
            feedback: None,
        },
        WireMessage::RestoreExchangeChunks {
            job_id: 1,
            exchange_id: 0,
            chunks: vec![(0, vec![1]), (1, vec![2])],
        },
        push_chunk(64),
    ] {
        assert_eq!(reply_timeout(&msg), TRANSFER_TIMEOUT);
        assert_eq!(request_write_timeout(&msg), TRANSFER_TIMEOUT);
    }
    assert_eq!(reply_timeout(&WireMessage::ping()), FRAME_TIMEOUT);
    // Control requests keep the control frame budget for their write, whatever their reply
    // may take.
    for msg in [WireMessage::ping(), WireMessage::CancelJob { job_id: 1 }] {
        assert_eq!(request_write_timeout(&msg), FRAME_TIMEOUT);
    }
    assert_eq!(
        reply_timeout(&WireMessage::CancelJob { job_id: 1 }),
        FRAME_TIMEOUT
    );
    assert!(TRANSFER_TIMEOUT > FRAME_TIMEOUT);
}

fn push_chunk(bytes: usize) -> WireMessage {
    WireMessage::PushShuffleChunk {
        job_id: 1,
        exchange_id: 2,
        bucket_id: 3,
        chunk_bytes: vec![7; bytes],
    }
}

fn frame_bytes(msg: &WireMessage) -> Vec<u8> {
    let payload = msg.encode();
    let mut frame = (payload.len() as u32).to_le_bytes().to_vec();
    frame.extend_from_slice(&payload);
    frame
}

/// A connected client and server socket pair.
fn socket_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    (client, server)
}

#[test]
fn only_shuffle_transfer_headers_get_the_transfer_deadline() {
    let header = |tag| FrameHeader {
        len: 64,
        tag,
        deadline: Instant::now() + Duration::from_millis(100),
    };
    for tag in [
        WireMessage::PUSH_SHUFFLE_CHUNK_TAG,
        WireMessage::RESTORE_EXCHANGE_CHUNKS_TAG,
        WireMessage::CREDITED_CHUNK_TAG,
        WireMessage::COMMITTED_CHUNK_TAG,
        WireMessage::COMMITTED_CHUNKS_TAG,
    ] {
        let extended = header(tag).with_transfer_deadline().unwrap();
        let left = extended.deadline.saturating_duration_since(Instant::now());
        assert!(left > TRANSFER_TIMEOUT - Duration::from_secs(5), "{tag}");
    }
    // Results, health, credit and control frames keep the deadline their caller chose.
    for tag in [
        WireMessage::RESULT_BATCH_TAG,
        WireMessage::ping().encode()[0],
        WireMessage::CancelJob { job_id: 1 }.encode()[0],
    ] {
        let original = header(tag);
        let kept = original.with_transfer_deadline().unwrap();
        assert!(kept.deadline == original.deadline, "{tag}");
    }
}

#[test]
fn reading_a_header_does_not_extend_its_deadline() {
    let (mut client, mut server) = socket_pair();
    client.write_all(&frame_bytes(&push_chunk(64))).unwrap();
    let before = Instant::now();
    let header = TimeoutCache::default()
        .read_header(&mut server, MAX_FRAME_BYTES, Duration::from_millis(100))
        .unwrap();
    assert!(header.deadline <= before + Duration::from_secs(1));
}

#[test]
fn the_transfer_deadline_is_capped_by_the_query_deadline() {
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(200)).enter();
    let header = FrameHeader {
        len: 64,
        tag: WireMessage::PUSH_SHUFFLE_CHUNK_TAG,
        deadline: Instant::now(),
    };
    let extended = header.with_transfer_deadline().unwrap();
    assert!(extended.deadline <= Instant::now() + Duration::from_millis(200));
    assert!(
        deadline_after(TRANSFER_TIMEOUT).unwrap() <= Instant::now() + Duration::from_millis(200)
    );
    // A header read under a longer budget does not carry it past the query deadline.
    let outer = FrameHeader {
        len: 64,
        tag: WireMessage::PUSH_SHUFFLE_CHUNK_TAG,
        deadline: Instant::now() + Duration::from_secs(600),
    };
    let capped = outer.with_transfer_deadline().unwrap();
    assert!(capped.deadline <= Instant::now() + Duration::from_millis(200));
}

#[test]
fn the_transfer_deadline_never_exceeds_the_transfer_budget() {
    let header = FrameHeader {
        len: 64,
        tag: WireMessage::CREDITED_CHUNK_TAG,
        deadline: Instant::now() + Duration::from_secs(600),
    };
    let capped = header.with_transfer_deadline().unwrap();
    assert!(capped.deadline <= Instant::now() + TRANSFER_TIMEOUT);
}

#[test]
fn an_expired_query_deadline_fails_the_transfer_deadline_at_once() {
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    let header = FrameHeader {
        len: 64,
        tag: WireMessage::PUSH_SHUFFLE_CHUNK_TAG,
        deadline: Instant::now() + Duration::from_secs(600),
    };
    let error = header
        .with_transfer_deadline()
        .err()
        .expect("no budget is left");
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
}

#[test]
fn an_expired_query_deadline_stops_a_partial_body_and_releases_its_memory() {
    let (mut client, mut server) = socket_pair();
    let frame = frame_bytes(&push_chunk(4096));
    // The header and half the body arrive; the rest never does.
    client.write_all(&frame[..frame.len() / 2]).unwrap();
    let pool = crate::MemoryPool::new(1 << 20);
    let mut timeouts = TimeoutCache::default();
    let header = timeouts
        .read_header(&mut server, MAX_FRAME_BYTES, TRANSFER_TIMEOUT)
        .unwrap();
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(100)).enter();
    let started = Instant::now();
    let error = timeouts
        .read_body_in(&mut server, header, Some(&pool))
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(!is_transient_failure(&error));
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() >= 4096);
}

#[test]
fn an_interrupted_partial_body_fails_as_cancelled_and_releases_its_memory() {
    let (mut client, mut server) = socket_pair();
    let frame = frame_bytes(&push_chunk(4096));
    client.write_all(&frame[..frame.len() / 2]).unwrap();
    let pool = crate::MemoryPool::new(1 << 20);
    let mut timeouts = TimeoutCache::default();
    let header = timeouts
        .read_header(&mut server, MAX_FRAME_BYTES, TRANSFER_TIMEOUT)
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (blocked, waiting) = std::sync::mpsc::channel();
    thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let _interrupt = InterruptScope::enter(&[&stop]);
            blocked.send(()).unwrap();
            timeouts.read_body_in(&mut server, header, Some(&pool))
        });
        waiting.recv().unwrap();
        let started = Instant::now();
        stop.store(true, Ordering::Release);
        let error = reader.join().unwrap().unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert!(started.elapsed() < Duration::from_secs(5));
    });
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn a_peer_closing_mid_body_is_a_transient_failure() {
    let (mut client, mut server) = socket_pair();
    let frame = frame_bytes(&push_chunk(4096));
    client.write_all(&frame[..frame.len() / 2]).unwrap();
    drop(client);
    let pool = crate::MemoryPool::new(1 << 20);
    let mut timeouts = TimeoutCache::default();
    let header = timeouts
        .read_header(&mut server, MAX_FRAME_BYTES, TRANSFER_TIMEOUT)
        .unwrap();
    let error = timeouts
        .read_body_in(&mut server, header, Some(&pool))
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Transport);
    assert!(is_transient_failure(&error));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn a_partial_header_times_out_as_a_transient_failure() {
    let (mut client, mut server) = socket_pair();
    client.write_all(&[9, 0]).unwrap();
    let error = TimeoutCache::default()
        .read_header(&mut server, MAX_FRAME_BYTES, Duration::from_millis(50))
        .err()
        .expect("a partial header must not decode");
    assert_eq!(error.code, goose_ir::ErrorCode::Transport);
    assert!(is_transient_failure(&error));
}

#[test]
fn transient_failures_exclude_peer_replies_cancellation_and_local_errors() {
    use crate::distributed::DistributedError;
    for kind in [
        io::ErrorKind::TimedOut,
        io::ErrorKind::WouldBlock,
        io::ErrorKind::UnexpectedEof,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::BrokenPipe,
    ] {
        assert!(
            is_transient_failure(&link_error("TCP read", io::Error::from(kind))),
            "{kind:?}"
        );
    }
    // A local failure that a fresh connection cannot fix.
    assert!(!is_transient_failure(&link_error(
        "TCP connect",
        io::Error::new(io::ErrorKind::InvalidInput, "invalid address")
    )));
    // A transport error without an I/O cause, even with a timeout-like message.
    assert!(!is_transient_failure(&exn::Exn::new(
        DistributedError::transport("TCP read payload error: timed out")
    )));
    assert!(!is_transient_failure(&exn::Exn::new(
        DistributedError::cancelled("Query deadline expired")
    )));
    let reply = unwrap_rpc_response(
        "worker",
        WireMessage::error(
            goose_ir::ErrorCode::Transport,
            "Committed producer output is unavailable",
        ),
    )
    .unwrap_err();
    assert!(!is_transient_failure(&reply));
    // Oversized frames and unresolvable addresses are permanent.
    let (mut client, mut server) = socket_pair();
    client.write_all(&frame_bytes(&push_chunk(4096))).unwrap();
    let oversized = TimeoutCache::default()
        .read_header(&mut server, 64, TRANSFER_TIMEOUT)
        .err()
        .expect("an oversized frame must be rejected");
    assert!(!is_transient_failure(&oversized));
    let unresolvable = send_rpc_typed("not-an-address", &WireMessage::ping()).unwrap_err();
    assert!(!is_transient_failure(&unresolvable));
}

/// How long a test waits for a step that should take milliseconds, so a regression fails
/// the test instead of hanging it.
const TEST_STEP: Duration = Duration::from_secs(10);

#[test]
fn an_interrupt_scope_stops_a_blocked_reply_wait() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let (requested, waiting) = std::sync::mpsc::channel();
    let (observed, release) = std::sync::mpsc::channel::<()>();
    thread::scope(|scope| {
        // Owned by the scope body, so a failed assertion drops it and frees the server.
        let observed = observed;
        let server = scope.spawn(move || {
            // Read the request but never reply. The connection stays open until the test
            // has seen the cancellation, so only the interrupt can end the wait.
            let mut peer = accept_within(&listener, TEST_STEP).expect("the RPC connects");
            let request = read_frame(&mut peer).unwrap();
            assert!(matches!(request, WireMessage::Ping { .. }));
            requested.send(()).unwrap();
            let _ = release.recv_timeout(TEST_STEP);
            drop(peer);
        });
        let rpc = scope.spawn(|| {
            // A backstop: a broken interrupt fails the assertions below instead of hanging.
            let _backstop = goose_vector::QueryDeadline::after_ms(Some(30_000)).enter();
            let _interrupt = InterruptScope::enter(&[&stop]);
            send_rpc_typed(&addr, &WireMessage::ping())
        });
        waiting
            .recv_timeout(TEST_STEP)
            .expect("the server reads the request");
        let started = Instant::now();
        stop.store(true, Ordering::Release);
        let error = rpc.join().unwrap().unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert!(!is_transient_failure(&error));
        drop(observed);
        server.join().unwrap();
    });
}

#[test]
fn listener_credit_and_transfer_pools_are_bounded_separately() {
    assert_eq!(credit_pool_size(1), 4);
    assert_eq!(credit_pool_size(8), 8);
    assert_eq!(credit_pool_size(64), 16);
    assert_eq!(credit_pool_size(256), 16);
    assert_eq!(pool_sizes(256).1, 32);
}

#[test]
fn split_listener_addresses_are_scoped_to_the_job() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let pool = ConnectionPool::default();
    let first = pool
        .checkout(&addr, &ConnectionScope::current(Some(1)))
        .unwrap();
    let local = first.local_addr().unwrap();
    let (_old, _) = listener.accept().unwrap();
    pool.release(&addr, ConnectionScope::current(Some(1)), first);
    assert_ne!(
        pool.checkout(&addr, &ConnectionScope::current(Some(2)))
            .unwrap()
            .local_addr()
            .unwrap(),
        local
    );
    assert_eq!(
        pool.checkout(&addr, &ConnectionScope::current(Some(1)))
            .unwrap()
            .local_addr()
            .unwrap(),
        local
    );
}

#[test]
fn reused_socket_closed_for_writing_retries_on_a_fresh_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let scope = ConnectionScope::default();
    let pool = ConnectionPool::default();
    let old = pool.checkout(&addr, &scope).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    old.shutdown(std::net::Shutdown::Write).unwrap();
    pool.release(&addr, scope.clone(), old);
    let ping = WireMessage::ping();
    let (prefix, body) = ping.payload_parts();
    let deadline = Instant::now() + FRAME_TIMEOUT;
    let (_fresh, reused, _) = pool
        .send_request(&addr, &scope, &prefix, body, deadline)
        .unwrap();
    assert!(!reused);
    assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    let (mut peer, _) = listener.accept().unwrap();
    assert!(matches!(
        read_frame(&mut peer).unwrap(),
        WireMessage::Ping { .. }
    ));
}

#[test]
fn checkout_reuses_live_socket_and_discards_clean_eof() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let pool = ConnectionPool::default();
    let stream = pool
        .checkout(&addr, &ConnectionScope::current(None))
        .unwrap();
    let local = stream.local_addr().unwrap();
    let (peer, _) = listener.accept().unwrap();
    pool.release(&addr, ConnectionScope::current(None), stream);
    let stream = pool
        .checkout(&addr, &ConnectionScope::current(None))
        .unwrap();
    assert_eq!(stream.local_addr().unwrap(), local);
    drop(peer);
    stream
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    assert_eq!(stream.peek(&mut [0]).unwrap(), 0);
    pool.release(&addr, ConnectionScope::current(None), stream);
    assert_ne!(
        pool.checkout(&addr, &ConnectionScope::current(None))
            .unwrap()
            .local_addr()
            .unwrap(),
        local
    );
}

#[test]
fn shuffle_saturation_preserves_control_frames_and_recovers_on_the_same_socket() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
    host.set_extension(scheduler.clone());
    let _host = host.enter();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    let bulk = WireMessage::PushShuffleChunk {
        job_id: 1,
        exchange_id: 2,
        bucket_id: 0,
        chunk_bytes: vec![42; 8192],
    };
    {
        let _slot = scheduler
            .network
            .try_acquire(&goose_ir::TenantTag::default(), 1)
            .unwrap();
        {
            let _deadline = goose_vector::QueryDeadline::after_ms(Some(50)).enter();
            assert_eq!(
                write_frame(&mut client, &bulk).unwrap_err().code,
                goose_ir::ErrorCode::Cancelled
            );
        }
        write_frame(&mut client, &WireMessage::ping()).unwrap();
        assert!(matches!(
            read_frame(&mut peer).unwrap(),
            WireMessage::Ping { .. }
        ));
        write_frame(&mut client, &WireMessage::CancelJob { job_id: 1 }).unwrap();
        assert!(matches!(
            read_frame(&mut peer).unwrap(),
            WireMessage::CancelJob { job_id: 1 }
        ));
    }
    write_frame(&mut client, &bulk).unwrap();
    assert!(
        matches!(read_frame(&mut peer).unwrap(), WireMessage::PushShuffleChunk {chunk_bytes,..} if chunk_bytes.len()==8192)
    );
    assert_eq!(scheduler.network.available(), 1);
}

#[test]
fn worker_serves_control_requests_while_bulk_replies_wait_for_network_admission() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
    host.set_extension(scheduler.clone());
    let _host = host.enter();
    let tag = goose_ir::TenantTag::default();
    let slot = scheduler.network.try_acquire(&tag, 1).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let node = start_listener(listener, shutdown.clone(), false, |msg| match msg {
        WireMessage::ReadCommittedChunk { .. } => WireMessage::CommittedChunk {
            bytes: vec![9; 4096].into(),
        },
        _ => WireMessage::Ack,
    })
    .unwrap();
    let request = WireMessage::ReadCommittedChunk {
        route: None,
        job: 1,
        attempt: 0,
        bucket: 0,
        seq: 0,
        feedback: None,
    };
    let mut clients = Vec::new();
    for _ in 0..pool_sizes(host_cpus()).0 + 2 {
        let mut stream = TcpStream::connect(addr).unwrap();
        write_frame(&mut stream, &request).unwrap();
        clients.push(stream);
    }
    let until = Instant::now() + Duration::from_secs(5);
    while scheduler.network.statistics().queued < pool_sizes(host_cpus()).1 {
        assert!(Instant::now() < until, "bulk handlers did not saturate");
        thread::yield_now();
    }
    let mut control = TcpStream::connect(addr).unwrap();
    for msg in [WireMessage::ping(), WireMessage::CancelJob { job_id: 1 }] {
        write_frame(&mut control, &msg).unwrap();
        assert!(matches!(
            read_frame_bounded(&mut control, MAX_FRAME_BYTES, Duration::from_secs(2)).unwrap(),
            WireMessage::Ack
        ));
    }
    drop(slot);
    for mut stream in clients {
        assert!(
            matches!(read_frame(&mut stream).unwrap(), WireMessage::CommittedChunk { bytes } if bytes.len()==4096)
        );
    }
    shutdown.store(true, Ordering::Release);
    node.join().unwrap();
    assert_eq!(scheduler.network.available(), 1);
    assert_eq!(scheduler.network_receive.available(), 1);
}

#[test]
fn incoming_shuffle_waits_off_the_control_rpc_pool() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
    host.set_extension(scheduler.clone());
    let _host = host.enter();
    let slot = scheduler
        .network_receive
        .try_acquire(&goose_ir::TenantTag::default(), 1)
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let node = start_listener(listener, shutdown.clone(), false, |_| WireMessage::Ack).unwrap();
    let mut clients = Vec::new();
    for _ in 0..pool_sizes(host_cpus()).0 + 2 {
        let mut s = TcpStream::connect(addr).unwrap();
        write_frame(
            &mut s,
            &WireMessage::PushShuffleChunk {
                job_id: 1,
                exchange_id: 0,
                bucket_id: 0,
                chunk_bytes: vec![1; 1024],
            },
        )
        .unwrap();
        clients.push(s);
    }
    let mut control = TcpStream::connect(addr).unwrap();
    for msg in [WireMessage::ping(), WireMessage::CancelJob { job_id: 1 }] {
        write_frame(&mut control, &msg).unwrap();
        assert!(matches!(
            read_frame_bounded(&mut control, 4096, Duration::from_secs(2)).unwrap(),
            WireMessage::Ack
        ));
    }
    drop(slot);
    for mut stream in clients {
        assert!(matches!(read_frame(&mut stream).unwrap(), WireMessage::Ack));
    }
    shutdown.store(true, Ordering::Release);
    node.join().unwrap();
}

#[test]
fn refused_restore_frame_leaves_next_chunk_readable() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _host = host.enter();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    let pool = crate::ExecGlobalContext::current().receive_pool();
    let limit = pool.limit_bytes();
    let mut charge = crate::MemoryReservation::new(Some(pool), "test restore admission");
    charge.try_resize(limit - 128).unwrap();
    write_frame(
        &mut client,
        &WireMessage::RestoreExchangeChunks {
            job_id: 1,
            exchange_id: 2,
            chunks: vec![(1, vec![42; 80]), (2, vec![43; 80])],
        },
    )
    .unwrap();
    let mut tc = TimeoutCache::default();
    let header = tc
        .read_header(&mut peer, MAX_FRAME_BYTES, FRAME_TIMEOUT)
        .unwrap();
    let job = tc.read_transfer_job(&mut peer, &header).unwrap().unwrap();
    assert_eq!(job, 1);
    assert!(
        read_transfer_request(&mut peer, &mut tc, header, job)
            .unwrap()
            .is_none()
    );
    write_frame(
        &mut client,
        &WireMessage::PushShuffleChunk {
            job_id: 1,
            exchange_id: 2,
            bucket_id: 1,
            chunk_bytes: vec![42; 80],
        },
    )
    .unwrap();
    assert!(matches!(
        read_frame(&mut peer).unwrap(),
        WireMessage::PushShuffleChunk { bucket_id: 1, .. }
    ));
}

#[test]
fn restore_exchange_chunks_batches_and_retries_only_unaccepted_suffix() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let accepted = Arc::new(Mutex::new(Vec::new()));
    let seen = accepted.clone();
    let handle = start_listener(listener, shutdown.clone(), false, move |msg| {
        let mut seen = seen.lock();
        match msg {
            WireMessage::RestoreExchangeChunks {
                job_id: 1,
                exchange_id: 2,
                chunks,
            } => {
                // The first 256 chunks fit the count limit. Reject its last two.
                if seen.is_empty() {
                    assert_eq!(chunks.len(), 256);
                    seen.extend(chunks.into_iter().take(254));
                    WireMessage::RestoredPrefix { count: 254 }
                } else {
                    assert_eq!(chunks.len(), 2);
                    seen.extend(chunks);
                    WireMessage::PushShuffleAck
                }
            }
            WireMessage::PushShuffleChunk {
                job_id: 1,
                exchange_id: 2,
                bucket_id,
                chunk_bytes,
            } => {
                seen.push((bucket_id, chunk_bytes));
                WireMessage::PushShuffleAck
            }
            _ => WireMessage::error(goose_ir::ErrorCode::Internal, "Unexpected restore request"),
        }
    })
    .unwrap();
    let mut chunks: Vec<_> = (0..258u16)
        .map(|i| (i % 16, i.to_le_bytes().to_vec()))
        .collect();
    // An oversized singleton keeps the original vectored transport.
    chunks.push((3, vec![1; 1024 * 1024]));
    restore_exchange_chunks(&addr, 1, 2, chunks.clone(), &shutdown).unwrap();
    assert_eq!(*accepted.lock(), chunks);
    shutdown.store(true, Ordering::Release);
    handle.thread().unpark();
    handle.join().unwrap();
}

#[test]
fn push_chunk_vectored_round_trips_wire_message_push_shuffle_chunk() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    type ReceivedChunk = (u64, u64, u16, Vec<u8>);
    let received: Arc<Mutex<Option<ReceivedChunk>>> = Arc::new(Mutex::new(None));
    let rx = Arc::clone(&received);
    let handle = start_listener(
        listener,
        Arc::clone(&shutdown),
        false,
        move |msg| match msg {
            WireMessage::PushShuffleChunk {
                job_id,
                exchange_id,
                bucket_id,
                chunk_bytes,
            } => {
                *rx.lock() = Some((job_id, exchange_id, bucket_id, chunk_bytes));
                WireMessage::PushShuffleAck
            }
            other => WireMessage::error(
                goose_ir::ErrorCode::Internal,
                format!("unexpected message: {other:?}"),
            ),
        },
    )
    .unwrap();

    let payload: Vec<u8> = (0..(1024 * 1024 + 37)).map(|i| (i % 251) as u8).collect();
    push_chunk_vectored(&addr, 0x0123_4567_89ab_cdef, 42, 19, &payload).unwrap();
    let (job_id, exchange_id, bucket_id, got) = received.lock().take().expect("missing chunk");
    assert_eq!(job_id, 0x0123_4567_89ab_cdef);
    assert_eq!(exchange_id, 42);
    assert_eq!(bucket_id, 19);
    assert_eq!(got, payload);

    shutdown.store(true, Ordering::Release);
    handle.thread().unpark();
    handle.join().unwrap();
}

#[test]
fn bounded_worker_rpc_pool_handles_burst_above_pool_size_and_joins_cleanly() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let handle = start_listener(listener, Arc::clone(&shutdown), false, |msg| match msg {
        WireMessage::Ping { .. } => WireMessage::Pong {
            instance_id: 1,
            cpu_cores: 4,
            slot_capacity: 8,
            active_tasks: 0,
        },
        other => WireMessage::error(
            goose_ir::ErrorCode::Internal,
            format!("unexpected message: {other:?}"),
        ),
    })
    .unwrap();

    // Fire more concurrent TCP connections than RPC threads to verify
    // burst queueing without deadlocking or spawning unbounded threads.
    let burst = pool_sizes(host_cpus()).0 + 56;
    let ok_count = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..burst {
            let addr = &addr;
            let ok_count = &ok_count;
            s.spawn(move || {
                let mut stream = connect(addr).unwrap();
                write_frame(&mut stream, &WireMessage::ping()).unwrap();
                let resp = read_frame(&mut stream).unwrap();
                assert!(matches!(resp, WireMessage::Pong { cpu_cores: 4, .. }));
                ok_count.fetch_add(1, Ordering::Relaxed);
            });
        }
    });
    assert_eq!(ok_count.load(Ordering::Relaxed), burst);

    let t0 = Instant::now();
    shutdown.store(true, Ordering::Release);
    handle.thread().unpark();
    handle.join().unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "bounded RPC pool listener must join cleanly on shutdown"
    );
}

#[test]
fn stage_pool_prevents_shuffle_deadlock_above_rpc_pool_size() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let addr_for_handler = addr.clone();
    let shutdown = Arc::new(AtomicBool::new(false));
    let pushed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pushed_handler = Arc::clone(&pushed);
    let handle = start_listener(
        listener,
        Arc::clone(&shutdown),
        false,
        move |msg| match msg {
            WireMessage::RunStage { job_id, .. } => {
                // Blocking stage pushes shuffle data back into the SAME worker listener.
                // Because RunStage runs on the separate stage-execution pool, fast leaf
                // PushShuffleChunk RPCs never deadlock behind 64+ active stages.
                if let Err(e) = push_chunk_vectored(&addr_for_handler, job_id, 1, 0, b"chunk") {
                    return WireMessage::error(e.code, e.message.clone());
                }
                WireMessage::Ack
            }
            WireMessage::PushShuffleChunk { .. } => {
                pushed_handler.fetch_add(1, Ordering::Relaxed);
                WireMessage::PushShuffleAck
            }
            other => WireMessage::error(
                goose_ir::ErrorCode::Internal,
                format!("unexpected message: {other:?}"),
            ),
        },
    )
    .unwrap();

    let burst = pool_sizes(host_cpus()).0 + 24;
    let ok_count = std::sync::atomic::AtomicUsize::new(0);
    let empty_plan = crate::planner::PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: goose_ir::Schema::empty(),
    };
    std::thread::scope(|s| {
        for i in 0..burst {
            let addr = &addr;
            let ok_count = &ok_count;
            let plan = empty_plan.clone();
            s.spawn(move || {
                let mut stream = connect(addr).unwrap();
                write_frame(
                    &mut stream,
                    &WireMessage::RunStage {
                        stream_results: false,
                        job_id: i as u64 + 1,
                        stage_id: 1,
                        worker_id: 0,
                        num_workers: 1,
                        plan,
                        stage_scans: Vec::new(),
                        outgoing: None,
                        incoming_shuffle: None,
                        incoming_object_store_exchanges: Vec::new(),
                        incoming_exchanges: Vec::new(),
                        deadline: Default::default(),
                        query_deadline: Default::default(),
                        tenant: goose_ir::TenantTag::current(),
                        max_scan_bytes: None,
                        split_policy: None,
                        memory_limit_bytes: None,
                    },
                )
                .unwrap();
                let resp = read_frame(&mut stream).unwrap();
                assert!(matches!(resp, WireMessage::Ack), "unexpected: {resp:?}");
                ok_count.fetch_add(1, Ordering::Relaxed);
            });
        }
    });
    assert_eq!(ok_count.load(Ordering::Relaxed), burst);
    assert_eq!(pushed.load(Ordering::Relaxed), burst);

    let t0 = Instant::now();
    shutdown.store(true, Ordering::Release);
    handle.thread().unpark();
    handle.join().unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "worker listener with stage pool must join cleanly on shutdown"
    );
}

#[test]
fn unserved_silent_connection_times_out_within_initial_window() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let handle =
        start_listener(listener, Arc::clone(&shutdown), true, |_| WireMessage::Ack).unwrap();

    let mut silent = connect(&addr).unwrap();
    silent
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let t0 = Instant::now();
    let mut buf = [0u8; 1];
    let n = silent.read(&mut buf).unwrap();
    assert_eq!(n, 0, "silent unserved socket should be closed with EOF");
    assert!(
        t0.elapsed() < Duration::from_secs(4),
        "unserved split connection must not hold thread for 60s (took {:?})",
        t0.elapsed()
    );

    shutdown.store(true, Ordering::Release);
    handle.thread().unpark();
    handle.join().unwrap();
}

#[test]
fn reused_keepalive_connection_is_not_delayed_by_silent_idle_peers() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let handle = start_listener(listener, Arc::clone(&shutdown), false, |msg| match msg {
        WireMessage::Ping { .. } => WireMessage::Ack,
        WireMessage::PushShuffleChunk { .. } => WireMessage::PushShuffleAck,
        other => WireMessage::error(
            goose_ir::ErrorCode::Internal,
            format!("unexpected message: {other:?}"),
        ),
    })
    .unwrap();

    // Keep more silent keep-alive sockets open than RPC worker threads so any timed peek
    // loop on idle connections would stall every subsequent round-trip on the active socket.
    let silent_count = pool_sizes(host_cpus()).0 + 16;
    let mut silent_peers = Vec::with_capacity(silent_count);
    for _ in 0..silent_count {
        let mut stream = connect(&addr).unwrap();
        stream.set_nodelay(true).unwrap();
        write_frame(&mut stream, &WireMessage::ping()).unwrap();
        assert!(matches!(read_frame(&mut stream).unwrap(), WireMessage::Ack));
        silent_peers.push(stream);
    }

    let mut active = connect(&addr).unwrap();
    active.set_nodelay(true).unwrap();
    let chunk = WireMessage::PushShuffleChunk {
        job_id: 7,
        exchange_id: 2,
        bucket_id: 3,
        chunk_bytes: vec![11; 640],
    };
    let t0 = Instant::now();
    for _ in 0..200 {
        write_frame(&mut active, &chunk).unwrap();
        assert!(matches!(
            read_frame(&mut active).unwrap(),
            WireMessage::PushShuffleAck
        ));
    }
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "200 sequential reused-socket shuffle pushes took {elapsed:?} with {silent_count} silent peers"
    );

    let t_stop = Instant::now();
    shutdown.store(true, Ordering::Release);
    handle.join().unwrap();
    assert!(
        t_stop.elapsed() < Duration::from_secs(1),
        "listener with silent keep-alive peers must shut down promptly without unpark"
    );
    drop(active);
    drop(silent_peers);
}

#[test]
fn pull_committed_chunks_set_nodelay_and_complete_without_nagle_stalls() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let single_chunk = crate::distributed::protocol::ChunkPayload::from(vec![0x5Au8; 256]);
    let batch_chunk = crate::distributed::protocol::ChunkPayload::from(vec![0xA5u8; 64]);
    let single_srv = single_chunk.clone();
    let batch_srv = batch_chunk.clone();
    let handle = start_listener(
        listener,
        Arc::clone(&shutdown),
        false,
        move |msg| match msg {
            WireMessage::ReadCommittedChunk { .. } => WireMessage::CommittedChunk {
                bytes: single_srv.clone(),
            },
            WireMessage::ReadCommittedChunks { keys, .. } => WireMessage::CommittedChunks {
                chunks: vec![batch_srv.clone(); keys.len()],
                send_profile: None,
            },
            other => WireMessage::error(
                goose_ir::ErrorCode::Internal,
                format!("unexpected message: {other:?}"),
            ),
        },
    )
    .unwrap();

    let mut client = connect(&addr).unwrap();
    assert!(
        client.nodelay().unwrap(),
        "connect() must enable TCP_NODELAY"
    );

    let t0 = Instant::now();
    for seq in 0..50u64 {
        write_frame(
            &mut client,
            &WireMessage::ReadCommittedChunk {
                route: None,
                job: 1,
                attempt: 1,
                bucket: 0,
                seq,
                feedback: None,
            },
        )
        .unwrap();
        match read_frame(&mut client).unwrap() {
            WireMessage::CommittedChunk { bytes } => assert_eq!(bytes.len(), 256),
            other => panic!("unexpected response: {other:?}"),
        }
    }
    for batch_len in [16usize, 64usize] {
        let keys: Vec<(u64, u16, u64)> = (0..batch_len as u64).map(|s| (1, 0, s)).collect();
        for _ in 0..25 {
            write_frame(
                &mut client,
                &WireMessage::ReadCommittedChunks {
                    route: None,
                    job: 1,
                    keys: keys.clone(),
                    feedback: None,
                },
            )
            .unwrap();
            match read_frame(&mut client).unwrap() {
                WireMessage::CommittedChunks { chunks, .. } => {
                    assert_eq!(chunks.len(), batch_len);
                    assert_eq!(chunks[0].len(), 64);
                }
                other => panic!("unexpected response: {other:?}"),
            }
        }
    }
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "100 sequential single/batch committed chunk pulls took {elapsed:?} (possible Nagle/Delayed-ACK stall)"
    );

    shutdown.store(true, Ordering::Release);
    drop(client);
    handle.join().unwrap();
}

fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client.set_nodelay(true).unwrap();
    let (server, _) = listener.accept().unwrap();
    (client, server)
}

#[test]
fn timeout_cache_reuses_socket_settings_across_frames() {
    let (mut client, mut server) = tcp_pair();
    let writer_handle = thread::spawn(move || {
        let mut tx = TimeoutCache::default();
        for i in 0..64u64 {
            tx.write_frame(
                &mut client,
                &WireMessage::MuxGrantCredit {
                    stream: crate::distributed::protocol::ShuffleStreamId {
                        job: 1,
                        exchange: 2,
                        producer: 3,
                    },
                    credit_bytes: 1024,
                    acked_seq: i,
                },
            )
            .unwrap();
        }
        tx.write_sets
    });

    let mut rx = TimeoutCache::default();
    for i in 0..64u64 {
        let header = match rx
            .read_header_with_poll(&mut server, Duration::from_secs(5), 256, FRAME_TIMEOUT)
            .unwrap()
        {
            PollHeader::Frame(h) => h,
            _ => panic!("expected frame {i}"),
        };
        let msg = rx.read_body(&mut server, header).unwrap();
        assert!(matches!(
            msg,
            WireMessage::MuxGrantCredit { acked_seq, .. } if acked_seq == i
        ));
    }
    let write_sets = writer_handle.join().unwrap();
    assert_eq!(write_sets, 1, "expected 1 SO_SNDTIMEO across 64 writes");
    assert_eq!(
        rx.read_sets, 1,
        "expected 1 SO_RCVTIMEO across 64 poll+reads"
    );
}

#[test]
fn timeout_cache_extends_poll_timeout_for_an_incomplete_header() {
    let (mut client, mut server) = tcp_pair();
    let payload = WireMessage::MuxPing.encode();
    let len = (payload.len() as u32).to_le_bytes();
    client.write_all(&len[..2]).unwrap();

    // Wait for the reader to switch from the short poll to the frame deadline.
    // A fixed pause could let the writer finish before the reader even started.
    #[cfg(unix)]
    let socket = server.try_clone().unwrap();
    #[cfg(windows)]
    let reader_ready = std::sync::Arc::new(std::sync::Barrier::new(2));
    #[cfg(windows)]
    let writer_ready = std::sync::Arc::clone(&reader_ready);
    let writer = thread::spawn(move || {
        #[cfg(unix)]
        {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !socket
                .read_timeout()
                .unwrap()
                .is_some_and(|t| t > Duration::from_secs(1))
            {
                assert!(
                    Instant::now() < deadline,
                    "frame timeout was never installed"
                );
                thread::park_timeout(Duration::from_millis(1));
            }
        }
        #[cfg(windows)]
        {
            // Winsock stores SO_RCVTIMEO per duplicated socket handle, so a
            // cloned handle cannot observe the reader's updated timeout. Sync
            // on the barrier right before the reader starts, then wait well
            // past the 15ms poll timeout so the reader must install
            // FRAME_TIMEOUT to avoid failing with TimedOut.
            writer_ready.wait();
            let resume_at = Instant::now() + Duration::from_millis(150);
            while let Some(remaining) = resume_at.checked_duration_since(Instant::now()) {
                thread::park_timeout(remaining);
            }
        }
        client.write_all(&len[2..]).unwrap();
        client.write_all(&payload).unwrap();
    });
    let mut rx = TimeoutCache::default();
    #[cfg(windows)]
    reader_ready.wait();
    let PollHeader::Frame(header) = rx
        .read_header_with_poll(&mut server, Duration::from_millis(15), 256, FRAME_TIMEOUT)
        .unwrap()
    else {
        panic!("expected a complete frame");
    };
    assert!(
        rx.read_sets >= 2,
        "expected both poll timeout and extended frame timeout to be installed"
    );
    assert!(matches!(
        rx.read_body(&mut server, header).unwrap(),
        WireMessage::MuxPing
    ));
    writer.join().unwrap();
}

#[test]
fn timeout_cache_shortens_a_long_socket_timeout_for_a_nearer_deadline() {
    let (_client, mut server) = tcp_pair();
    let mut rx = TimeoutCache::default();
    rx.ensure_read_timeout(&server, Duration::from_secs(5))
        .unwrap();
    let err = rx
        .read_header(&mut server, 256, Duration::from_millis(30))
        .err()
        .expect("short deadline must time out");
    assert_eq!(err.code, goose_ir::ErrorCode::Transport);
    // The OS rounds socket timeouts to its timer resolution.
    assert!(server.read_timeout().unwrap().unwrap() < Duration::from_secs(1));
}

#[test]
fn zero_frame_length_is_corruption_even_when_the_peer_closes_before_the_tag() {
    let (mut client, mut server) = tcp_pair();
    client.write_all(&0u32.to_le_bytes()).unwrap();
    drop(client);
    let corrupt = TimeoutCache::default()
        .read_header(&mut server, 256, Duration::from_secs(5))
        .err()
        .expect("zero-length frame must fail");
    assert_eq!(corrupt.code, goose_ir::ErrorCode::DataCorruption);
}

#[test]
fn send_rpc_typed_timed_reports_connection_reuse_and_linux_kernel_rtt() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stopped = Arc::new(AtomicBool::new(false));
    let worker = start_listener(listener, stopped.clone(), false, |req| match req {
        WireMessage::Ping { .. } => WireMessage::Pong {
            instance_id: 1,
            cpu_cores: 1,
            slot_capacity: 1,
            active_tasks: 0,
        },
        other => WireMessage::error(
            goose_ir::ErrorCode::Internal,
            format!("unexpected {other:?}"),
        ),
    })
    .unwrap();

    let (resp1, t1) = send_rpc_typed_timed(&addr, &WireMessage::ping()).unwrap();
    assert!(matches!(resp1, WireMessage::Pong { .. }));
    assert!(
        !t1.reused,
        "first RPC on a fresh endpoint must not be reused"
    );
    assert!(t1.rpc_ns > 0);

    let (resp2, t2) = send_rpc_typed_timed(&addr, &WireMessage::ping()).unwrap();
    assert!(matches!(resp2, WireMessage::Pong { .. }));
    assert!(t2.reused, "second RPC should reuse the pooled connection");
    assert!(t2.rpc_ns > 0);

    #[cfg(target_os = "linux")]
    {
        let rtt1 = t1
            .kernel_rtt_ns
            .expect("Linux TCP_INFO should report kernel RTT on first RPC");
        let rtt2 = t2
            .kernel_rtt_ns
            .expect("Linux TCP_INFO should report kernel RTT on reused RPC");
        assert!(
            rtt1 > 0 && rtt1 < 1_500_000,
            "loopback kernel RTT should be well under 1.5 ms, got {rtt1} ns"
        );
        assert!(
            rtt2 > 0 && rtt2 < 1_500_000,
            "loopback kernel RTT should be well under 1.5 ms, got {rtt2} ns"
        );
    }

    stopped.store(true, Ordering::Release);
    worker.thread().unpark();
    worker.join().unwrap();
}

#[test]
fn idle_pool_retains_four_sockets_per_peer_across_64_peers() {
    let host = goose_ir::GlobalContext::isolated().build();
    let _host = host.enter();
    const PEERS: usize = 64;
    let now = Instant::now();
    let scope = ConnectionScope::default;
    let mut idle: Vec<IdleEntry<usize>> = Vec::new();
    for round in 0..4 {
        for peer in 0..PEERS {
            let id = round * PEERS + peer;
            assert!(retain_idle(
                &mut idle,
                &format!("w{peer}:7000"),
                scope(),
                now,
                id
            ));
        }
    }
    // Rotating through every peer keeps all 256 sockets without FIFO eviction.
    assert_eq!(idle.len(), MAX_IDLE_CONNECTIONS);
    assert!(idle.iter().enumerate().all(|(i, entry)| entry.3 == i));
    for peer in 0..PEERS {
        let addr = format!("w{peer}:7000");
        assert_eq!(idle.iter().filter(|entry| entry.0 == addr).count(), 4);
    }
    // A new endpoint evicts the oldest socket at the global cap.
    assert!(retain_idle(&mut idle, "new:7000", scope(), now, usize::MAX));
    assert_eq!(idle.len(), MAX_IDLE_CONNECTIONS);
    assert_eq!(idle[0].3, 1);
    assert_eq!(idle.last().map(|entry| entry.3), Some(usize::MAX));
}

#[test]
fn idle_pool_caps_one_peer_and_expires_stale_sockets() {
    let start = Instant::now();
    let mut idle: Vec<IdleEntry<usize>> = Vec::new();
    for id in 0..MAX_IDLE_PER_PEER {
        assert!(retain_idle(
            &mut idle,
            "hot:1",
            ConnectionScope::default(),
            start,
            id
        ));
    }
    assert!(!retain_idle(
        &mut idle,
        "hot:1",
        ConnectionScope::default(),
        start,
        99
    ));
    assert!(retain_idle(
        &mut idle,
        "hot:1",
        ConnectionScope::current(Some(7)),
        start,
        100
    ));
    assert_eq!(idle.len(), MAX_IDLE_PER_PEER);
    let later = start + IDLE_CONNECTION_TTL + Duration::from_millis(1);
    assert!(retain_idle(
        &mut idle,
        "cold:1",
        ConnectionScope::default(),
        later,
        101
    ));
    assert_eq!(idle.len(), 1);
    assert_eq!(idle[0].3, 101);
}

#[test]
fn rpc_reply_in_query_pool_succeeds_when_process_receive_pool_is_full() {
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(1 << 30))
        .build();
    let _host = host.enter();
    let process_pool = crate::ExecGlobalContext::current().receive_pool();
    assert_eq!(process_pool.limit_bytes(), MAX_FRAME_BYTES);
    let mut pinned = crate::MemoryReservation::new(Some(process_pool.clone()), "fill process");
    pinned.try_resize(process_pool.limit_bytes()).unwrap();

    let payload = vec![7u8; MAX_SPLIT_FRAME_BYTES + 1024];
    let serve_once = |payload: Vec<u8>| {
        let reply_msg = WireMessage::CommittedChunk {
            bytes: super::super::protocol::ChunkPayload::from(payload),
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut tc = TimeoutCache::default();
            let req = tc
                .read_frame_bounded(&mut stream, MAX_FRAME_BYTES, FRAME_TIMEOUT)
                .unwrap();
            assert!(matches!(req, WireMessage::Ping { .. }));
            tc.write_frame(&mut stream, &reply_msg).unwrap();
        });
        (addr, handle)
    };

    let (addr1, server1) = serve_once(payload.clone());
    let query_pool = crate::MemoryPool::new(4 * MAX_FRAME_BYTES);
    let got = send_rpc_typed_in_pool(&addr1, &WireMessage::ping(), &query_pool).unwrap();
    assert!(matches!(got, WireMessage::CommittedChunk { bytes } if bytes.len() == payload.len()));
    assert_eq!(query_pool.reserved_bytes(), 0);
    server1.join().unwrap();

    // Use a fresh endpoint so the pooled keep-alive socket from `addr1` cannot race
    // server-side close (`ErrorCode::Transport`) before reading the oversized reply.
    let (addr2, server2) = serve_once(payload);
    let err = send_rpc_typed(&addr2, &WireMessage::ping()).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    drop(pinned);
    server2.join().unwrap();
}

#[test]
fn process_receive_pool_scales_with_host_memory_up_to_four_frames() {
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(16 << 30))
        .build();
    let _host = host.enter();
    assert_eq!(
        crate::ExecGlobalContext::current()
            .receive_pool()
            .limit_bytes(),
        4 * MAX_FRAME_BYTES
    );
}

#[test]
fn a_spent_attempt_deadline_fails_at_once_without_connecting() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let ping = WireMessage::ping();
    let (prefix, body) = ping.payload_parts();
    let error = ConnectionPool::default()
        .send_request(
            &addr,
            &ConnectionScope::default(),
            &prefix,
            body,
            Instant::now(),
        )
        .err()
        .expect("no time is left");
    assert_eq!(error.code, goose_ir::ErrorCode::Transport);
    assert!(is_transient_failure(&error));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock,
        "a spent deadline must not connect"
    );
    assert!(remaining_before(Instant::now(), "Reply").is_err());
    let left = remaining_before(Instant::now() + Duration::from_secs(1), "Reply").unwrap();
    assert!(left > Duration::ZERO && left <= Duration::from_secs(1));
    // The query deadline caps the attempt deadline.
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
    let error = remaining_before(Instant::now() + Duration::from_secs(1), "Reply").unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
}

#[test]
fn connecting_and_authenticating_stay_within_the_attempt_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (done, finished) = std::sync::mpsc::channel::<()>();
    thread::scope(|scope| {
        // Owned by the scope body, so a failed assertion drops it and frees the server.
        let done = done;
        let server = scope.spawn(move || {
            // Accept the connection but never answer its authentication.
            let peer = accept_within(&listener, TEST_STEP);
            let _ = finished.recv_timeout(TEST_STEP);
            drop(peer);
        });
        let token = RpcAuthToken::new("test-token");
        let _auth = RpcAuthScope::enter(Some(&token));
        let ping = WireMessage::ping();
        let (prefix, body) = ping.payload_parts();
        let started = Instant::now();
        let error = ConnectionPool::default()
            .send_request(
                &addr,
                &ConnectionScope::current(None),
                &prefix,
                body,
                Instant::now() + Duration::from_millis(200),
            )
            .err()
            .expect("authentication cannot finish");
        // Well within the connect timeout the authentication would otherwise get.
        assert!(started.elapsed() < CONNECT_TIMEOUT / 2);
        assert!(is_transient_failure(&error));
        drop(done);
        server.join().unwrap();
    });
}

#[test]
fn cancelling_a_job_stops_its_blocked_reply_and_releases_the_payload() {
    struct Charged {
        bytes: Vec<u8>,
        _charge: crate::MemoryReservation,
    }
    impl AsRef<[u8]> for Charged {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    const REPLY_BYTES: usize = 64 << 20;
    let pool = crate::MemoryPool::new(2 * REPLY_BYTES);
    let cancelled = Arc::new(AtomicBool::new(false));
    let shutdown = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let job_cancelled = Arc::clone(&cancelled);
    let scopes: TransferScopes = Arc::new(move |job| {
        (job == 7).then(|| {
            (
                Arc::clone(&job_cancelled),
                goose_vector::QueryDeadline::default(),
            )
        })
    });
    let (replied, reply_ready) = std::sync::mpsc::channel();
    let reply_pool = pool.clone();
    let server = start_stage_listener(
        listener,
        shutdown.clone(),
        false,
        None,
        None,
        Some(scopes),
        move |msg, _| {
            assert!(matches!(
                msg,
                WireMessage::ReadCommittedChunk { job: 7, .. }
            ));
            let mut charge = crate::MemoryReservation::new(Some(reply_pool.clone()), "reply");
            charge.try_grow(REPLY_BYTES).unwrap();
            let _ = replied.send(());
            WireMessage::CommittedChunk {
                bytes: ChunkPayload::from_owner(Charged {
                    bytes: vec![1; REPLY_BYTES],
                    _charge: charge,
                }),
            }
        },
    )
    .unwrap();
    let mut client = TcpStream::connect(addr).unwrap();
    write_frame(
        &mut client,
        &WireMessage::ReadCommittedChunk {
            route: None,
            job: 7,
            attempt: 0,
            bucket: 0,
            seq: 0,
            feedback: None,
        },
    )
    .unwrap();
    let mut listener = ListenerGuard(shutdown, Some(server));
    reply_ready.recv_timeout(TEST_STEP).unwrap();
    assert_eq!(pool.reserved_bytes(), REPLY_BYTES);
    // Wait until the reply is actually on the wire, so the cancellation stops a write in
    // progress rather than one that has not started.
    client.set_read_timeout(Some(TEST_STEP)).unwrap();
    let mut received = vec![0; 64 << 10];
    let mut total = client.read(&mut received).unwrap();
    assert!(total > 0, "the reply has started");
    // The client reads no further, so the reply write blocks once the socket buffers fill.
    cancelled.store(true, Ordering::Release);
    let started = Instant::now();
    while pool.reserved_bytes() != 0 {
        assert!(
            started.elapsed() < TEST_STEP,
            "a cancelled job's reply must stop well before the transfer timeout"
        );
        thread::sleep(Duration::from_millis(1));
    }
    // The reply was cut short: the connection ends before the whole payload arrived.
    loop {
        match client.read(&mut received) {
            Ok(0) | Err(_) => break,
            Ok(read) => total += read,
        }
    }
    assert!(
        total < REPLY_BYTES,
        "the cancelled reply was not sent in full"
    );
    drop(client);
    let server = listener.1.take().unwrap();
    listener.0.store(true, Ordering::Release);
    server.thread().unpark();
    server.join().unwrap();
}

/// Stops a listener however the test ends, so a failed assertion cannot leave it serving.
struct ListenerGuard(Arc<AtomicBool>, Option<thread::JoinHandle<()>>);

impl Drop for ListenerGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
        if let Some(server) = self.1.take() {
            server.thread().unpark();
            let _ = server.join();
        }
    }
}

fn test_push(job_id: u64) -> WireMessage {
    WireMessage::PushShuffleChunk {
        job_id,
        exchange_id: 2,
        bucket_id: 1,
        chunk_bytes: vec![5; 64],
    }
}

/// A stage listener whose shuffle transfers resolve their job through `scopes`. It records
/// every message it handles and acknowledges each.
fn scoped_listener(
    scopes: TransferScopes,
) -> (String, Arc<Mutex<Vec<WireMessage>>>, ListenerGuard) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let handled = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&handled);
    let server = start_stage_listener(
        listener,
        shutdown.clone(),
        false,
        None,
        None,
        Some(scopes),
        move |msg, _| {
            seen.lock().push(msg);
            WireMessage::PushShuffleAck
        },
    )
    .unwrap();
    (addr, handled, ListenerGuard(shutdown, Some(server)))
}

fn expect_cancelled(reply: WireMessage) {
    match reply {
        WireMessage::Error { code, .. } => assert_eq!(code, goose_ir::ErrorCode::Cancelled),
        other => panic!("expected a cancellation reply, got {other:?}"),
    }
}

#[test]
fn a_truncated_transfer_job_id_fails_at_once_instead_of_spinning() {
    let frame = frame_bytes(&test_push(7));
    // Every length of the job ID short of its eight bytes, then end of stream.
    for have in 0..8 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut peer = accept_within(&listener, TEST_STEP).unwrap();
        client.write_all(&frame[..5 + have]).unwrap();
        client.shutdown(std::net::Shutdown::Write).unwrap();
        let mut tc = TimeoutCache::default();
        let header = tc
            .read_header(&mut peer, MAX_FRAME_BYTES, FRAME_TIMEOUT)
            .unwrap();
        let started = Instant::now();
        let error = tc.read_transfer_job(&mut peer, &header).unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5), "{have} bytes");
        assert_eq!(error.code, goose_ir::ErrorCode::Transport, "{have} bytes");
    }
    // Through the listener, the connection closes promptly and no transfer is handled.
    let scopes: TransferScopes = Arc::new(|job| {
        (job == 7).then(|| (Arc::default(), goose_vector::QueryDeadline::default()))
    });
    let (addr, handled, _listener) = scoped_listener(scopes);
    for have in 0..8 {
        let mut client = TcpStream::connect(&addr).unwrap();
        client.write_all(&frame[..5 + have]).unwrap();
        client.shutdown(std::net::Shutdown::Write).unwrap();
        client.set_read_timeout(Some(TEST_STEP)).unwrap();
        let started = Instant::now();
        let mut rest = Vec::new();
        match client.read_to_end(&mut rest) {
            Ok(_) => {}
            Err(error) => assert_ne!(error.kind(), io::ErrorKind::WouldBlock, "{have} bytes"),
        }
        assert!(started.elapsed() < Duration::from_secs(5), "{have} bytes");
    }
    assert!(handled.lock().is_empty());
    // The listener still serves a whole transfer.
    let mut client = TcpStream::connect(&addr).unwrap();
    write_frame(&mut client, &test_push(7)).unwrap();
    assert!(matches!(
        read_frame(&mut client).unwrap(),
        WireMessage::PushShuffleAck
    ));
    assert_eq!(handled.lock().len(), 1);
}

#[test]
fn transfers_of_stopped_or_absent_jobs_get_an_error_reply() {
    // Job 7 is cancelled, job 9 is past its query deadline and job 8 is gone. Each reply
    // reports that, although the job scope it belongs to has already stopped.
    let scopes: TransferScopes = Arc::new(|job| match job {
        7 => Some((
            Arc::new(AtomicBool::new(true)),
            goose_vector::QueryDeadline::default(),
        )),
        9 => Some((
            Arc::default(),
            goose_vector::QueryDeadline::after_ms(Some(0)),
        )),
        _ => None,
    });
    let (addr, handled, _listener) = scoped_listener(scopes);
    for job in [7, 9] {
        let mut client = TcpStream::connect(&addr).unwrap();
        write_frame(&mut client, &test_push(job)).unwrap();
        expect_cancelled(read_frame(&mut client).unwrap());
    }
    // A job the worker does not know is reported as lost, like the inbox does.
    let mut client = TcpStream::connect(&addr).unwrap();
    write_frame(&mut client, &test_push(8)).unwrap();
    match read_frame(&mut client).unwrap() {
        WireMessage::Error { code, message, .. } => {
            assert_eq!(code, goose_ir::ErrorCode::Transport);
            assert!(message.contains("missing"), "{message}");
        }
        other => panic!("expected a lost-job reply, got {other:?}"),
    }
    assert!(handled.lock().is_empty());
}

#[test]
fn a_transfer_keeps_the_job_generation_it_arrived_in() {
    let generation = Arc::new(Mutex::new(Arc::new(AtomicBool::new(false))));
    let (resolved, arrived) = std::sync::mpsc::channel();
    let current = Arc::clone(&generation);
    let resolved = Mutex::new(resolved);
    let scopes: TransferScopes = Arc::new(move |job| {
        let scope = (job == 7).then(|| {
            (
                Arc::clone(&current.lock()),
                goose_vector::QueryDeadline::default(),
            )
        });
        let _ = resolved.lock().send(());
        scope
    });
    let (addr, handled, _listener) = scoped_listener(scopes);
    // Everything but the end of the body: the transfer has arrived and resolved its job.
    let frame = frame_bytes(&test_push(7));
    let mut client = TcpStream::connect(&addr).unwrap();
    client.write_all(&frame[..frame.len() - 10]).unwrap();
    arrived
        .recv_timeout(TEST_STEP)
        .expect("the transfer resolves its job on arrival");
    // The job is cleared and started again under the same ID before the transfer runs.
    {
        let mut generation = generation.lock();
        generation.store(true, Ordering::Release);
        *generation = Arc::new(AtomicBool::new(false));
    }
    // The transfer still belongs to the cleared generation: it is refused without its body.
    expect_cancelled(read_frame(&mut client).unwrap());
    assert!(handled.lock().is_empty());
    // A transfer that arrives in the new generation is handled.
    let mut client = TcpStream::connect(&addr).unwrap();
    write_frame(&mut client, &test_push(7)).unwrap();
    assert!(matches!(
        read_frame(&mut client).unwrap(),
        WireMessage::PushShuffleAck
    ));
    assert_eq!(handled.lock().len(), 1);
}

#[test]
fn a_transfer_waiting_for_admission_holds_no_connection() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
    host.set_extension(scheduler.clone());
    let _host = host.enter();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let push = test_push(1);
    let (prefix, body) = push.payload_parts();
    let pool = ConnectionPool::default();
    {
        let _slot = scheduler
            .network
            .try_acquire(&goose_ir::TenantTag::default(), 1)
            .unwrap();
        let error = pool
            .send_request(
                &addr,
                &ConnectionScope::default(),
                &prefix,
                body,
                Instant::now() + Duration::from_millis(200),
            )
            .err()
            .expect("admission is never granted");
        assert!(error.message.contains("admission"), "{error:?}");
        listener.set_nonblocking(true).unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock,
            "no connection is taken before admission"
        );
    }
    // Once admitted, the request connects and is sent.
    let (conn, reused, _) = pool
        .send_request(
            &addr,
            &ConnectionScope::default(),
            &prefix,
            body,
            Instant::now() + TEST_STEP,
        )
        .unwrap();
    assert!(!reused);
    let mut peer = accept_within(&listener, TEST_STEP).unwrap();
    assert!(matches!(
        read_frame(&mut peer).unwrap(),
        WireMessage::PushShuffleChunk { job_id: 1, .. }
    ));
    drop(conn);
    assert_eq!(scheduler.network.available(), 1);
}

#[test]
fn an_abandonable_wait_ends_at_its_deadline_or_interrupt() {
    // The operation outlives every wait below; it ends on its own once released.
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let blocked = Arc::new(Mutex::new(blocked));
    let op = |blocked: &Arc<Mutex<std::sync::mpsc::Receiver<()>>>| {
        let blocked = Arc::clone(blocked);
        move || {
            let _ = blocked.lock().recv_timeout(TEST_STEP);
            Ok(())
        }
    };
    let started = Instant::now();
    let error =
        run_abandonable(Instant::now() + Duration::from_millis(100), op(&blocked)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(started.elapsed() < Duration::from_secs(5));
    let stop = Arc::new(AtomicBool::new(false));
    thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let _interrupt = InterruptScope::enter(&[&stop]);
            run_abandonable(Instant::now() + 3 * TEST_STEP, op(&blocked))
        });
        let started = Instant::now();
        stop.store(true, Ordering::Release);
        assert!(waiter.join().unwrap().is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
    });
    drop(release);
    assert_eq!(
        run_abandonable(Instant::now() + TEST_STEP, || Ok(5)).unwrap(),
        5
    );
}

#[test]
fn cancelling_a_push_stops_its_admission_wait_without_connecting() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
    host.set_extension(scheduler.clone());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let slot = scheduler
        .network
        .try_acquire(&goose_ir::TenantTag::default(), 1)
        .unwrap();
    let cancelled = Arc::new(AtomicBool::new(false));
    thread::scope(|scope| {
        let push = scope.spawn(|| {
            let _host = host.enter();
            push_chunk_blocking(&addr, 1, 2, 0, &[7; 4096], Some(&cancelled))
        });
        let waiting = Instant::now();
        while scheduler.network.statistics().queued == 0 {
            assert!(
                waiting.elapsed() < TEST_STEP,
                "the push queues for admission"
            );
            thread::yield_now();
        }
        let started = Instant::now();
        cancelled.store(true, Ordering::Release);
        let error = push.join().unwrap().unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    });
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock,
        "a push cancelled in admission never connects"
    );
    drop(slot);
    assert_eq!(scheduler.network.available(), 1);
}

#[test]
fn cancelling_a_push_stops_its_acknowledgement_wait() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let cancelled = Arc::new(AtomicBool::new(false));
    let (received, waiting) = std::sync::mpsc::channel();
    let (finished, release) = std::sync::mpsc::channel::<()>();
    thread::scope(|scope| {
        // Owned by the scope body, so a failed assertion drops it and frees the server.
        let finished = finished;
        scope.spawn(move || {
            // Read the push but never acknowledge it.
            let Ok(mut peer) = accept_within(&listener, TEST_STEP) else {
                return;
            };
            let _ = read_frame(&mut peer);
            let _ = received.send(());
            let _ = release.recv_timeout(TEST_STEP);
        });
        let push = scope.spawn(|| {
            let _backstop = goose_vector::QueryDeadline::after_ms(Some(30_000)).enter();
            push_chunk_blocking(&addr, 1, 2, 0, &[7; 4096], Some(&cancelled))
        });
        waiting
            .recv_timeout(TEST_STEP)
            .expect("the push reaches its peer");
        let started = Instant::now();
        cancelled.store(true, Ordering::Release);
        let error = push.join().unwrap().unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        drop(finished);
    });
}

#[test]
fn a_stalled_transfer_body_fails_at_its_idle_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let mut peer = accept_within(&listener, TEST_STEP).unwrap();
    let mut tc = TimeoutCache::default();
    let mut body = [0; 64];
    // Bytes that keep arriving within the idle limit are read in full.
    thread::scope(|scope| {
        scope.spawn(|| {
            for part in [[1; 16]; 4] {
                client.write_all(&part).unwrap();
                thread::sleep(Duration::from_millis(20));
            }
        });
        tc.read_exact_progressing(
            &mut peer,
            &mut body,
            Instant::now() + TEST_STEP,
            Duration::from_millis(500),
        )
        .unwrap();
    });
    assert_eq!(body, [1; 64]);
    // A peer that stops sending fails the read at the idle limit, long before the overall
    // deadline.
    client.write_all(&[2; 8]).unwrap();
    let started = Instant::now();
    let error = tc
        .read_exact_progressing(
            &mut peer,
            &mut body,
            Instant::now() + 6 * TEST_STEP,
            Duration::from_millis(100),
        )
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(started.elapsed() < TEST_STEP);
    drop(client);
}
