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

//! Multiplexed logical RPC tunnel over worker-initiated bidirectional transport streams.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_vector::QueryDeadline;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::CONNECT_TIMEOUT;
use super::MAX_FRAME_BYTES;
use super::RpcTiming;
use super::client::ResultReceiver;
use crate::distributed::DistributedError;
use crate::distributed::protocol::WireMessage;
use crate::distributed::result_stream;

/// Logical address scheme for workers connected via an outbound control-plane channel.
pub const TUNNEL_ADDR_PREFIX: &str = "tunnel://";
/// Prefix of the logical coordinator endpoint used by tunnel workers for scan-credit RPCs.
pub const TUNNEL_COORDINATOR_ADDR: &str = "tunnel://coordinator";

/// Builds the worker-scoped coordinator tunnel address for bidirectional scan-credit RPCs.
pub fn tunnel_coordinator_addr(worker_addr: &str) -> String {
    format!("{TUNNEL_COORDINATOR_ADDR}#{worker_addr}")
}

/// Binary tunnel frame kinds carried inside each multiplexed transport message.
pub const TUNNEL_FRAME_REQUEST: u8 = 0;
pub const TUNNEL_FRAME_REPLY: u8 = 1;
pub const TUNNEL_FRAME_CONTROL: u8 = 2;

const TUNNEL_HEADER_BYTES: usize = 9;
const MAX_INFLIGHT_CALLS: usize = 4096;

/// Returns `true` when `addr` refers to a worker-initiated control tunnel rather than a TCP socket.
pub fn is_tunnel_addr(addr: &str) -> bool {
    addr.starts_with(TUNNEL_ADDR_PREFIX)
}

/// Encodes a `[call_id: u64 LE][kind: u8][payload]` tunnel frame.
pub fn encode_tunnel_frame(call_id: u64, kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(TUNNEL_HEADER_BYTES + payload.len());
    out.extend_from_slice(&call_id.to_le_bytes());
    out.push(kind);
    out.extend_from_slice(payload);
    out
}

/// Decodes a `[call_id: u64 LE][kind: u8][payload]` tunnel frame.
pub fn decode_tunnel_frame(frame: &[u8]) -> exn::Result<(u64, u8, &[u8]), DistributedError> {
    if frame.len() < TUNNEL_HEADER_BYTES {
        exn::bail!(DistributedError::transport(
            "Truncated control tunnel frame"
        ));
    }
    let call_id = u64::from_le_bytes(frame[..8].try_into().expect("8-byte call_id"));
    let kind = frame[8];
    Ok((call_id, kind, &frame[TUNNEL_HEADER_BYTES..]))
}

/// Callback pushing an encoded tunnel frame onto the underlying async transport writer.
pub type TunnelSender = Arc<dyn Fn(Vec<u8>) -> bool + Send + Sync>;

#[derive(Default)]
struct PendingState {
    queue: VecDeque<Vec<u8>>,
    closed: Option<String>,
}

/// Synchronization cell for one logical in-flight tunnel RPC or streaming call.
#[derive(Default)]
pub struct PendingCall {
    state: Mutex<PendingState>,
    wake: Condvar,
}

impl PendingCall {
    pub fn push(&self, payload: Vec<u8>) {
        let mut state = self.state.lock();
        if state.closed.is_none() {
            state.queue.push_back(payload);
            self.wake.notify_one();
        }
    }

    pub fn close(&self, reason: String) {
        let mut state = self.state.lock();
        state.closed.get_or_insert(reason);
        self.wake.notify_all();
    }

    fn recv_before(
        &self,
        deadline: Instant,
        cancelled: Option<&AtomicBool>,
    ) -> exn::Result<Vec<u8>, DistributedError> {
        let mut state = self.state.lock();
        loop {
            if let Some(payload) = state.queue.pop_front() {
                return Ok(payload);
            }
            if let Some(reason) = &state.closed {
                exn::bail!(DistributedError::transport(reason.clone()));
            }
            if cancelled.is_some_and(|c| c.load(Ordering::Acquire))
                || QueryDeadline::current().remaining_ms() == Some(0)
            {
                exn::bail!(DistributedError::cancelled("Control tunnel call cancelled"));
            }
            let now = Instant::now();
            if now >= deadline {
                exn::bail!(DistributedError::transport(
                    "Timed out waiting for worker response over control tunnel"
                ));
            }
            let remaining = deadline.saturating_duration_since(now);
            let wait = remaining.min(Duration::from_millis(50));
            self.wake.wait_for(&mut state, wait);
        }
    }
}

/// Worker-side streaming channel used by `result_stream::sender` over a control tunnel.
pub(crate) struct TunnelResultChannel {
    call_id: u64,
    send_tx: TunnelSender,
    rx: Arc<PendingCall>,
}

impl TunnelResultChannel {
    pub(crate) fn new(call_id: u64, send_tx: TunnelSender, rx: Arc<PendingCall>) -> Self {
        Self {
            call_id,
            send_tx,
            rx,
        }
    }

    pub(crate) fn send_batch(&self, msg: &WireMessage) -> exn::Result<(), DistributedError> {
        let payload = msg.encode();
        if payload.len() > MAX_FRAME_BYTES {
            exn::bail!(DistributedError::transport(format!(
                "Tunnel frame exceeds {MAX_FRAME_BYTES} bytes"
            )));
        }
        let frame = encode_tunnel_frame(self.call_id, TUNNEL_FRAME_REPLY, &payload);
        if !(self.send_tx)(frame) {
            exn::bail!(DistributedError::cancelled(
                "Root result consumer disconnected"
            ));
        }
        Ok(())
    }

    pub(crate) fn wait_credit(&self, cancelled: &AtomicBool) -> exn::Result<(), DistributedError> {
        let deadline = Instant::now() + Duration::from_secs(30);
        let bytes = self.rx.recv_before(deadline, Some(cancelled))?;
        match WireMessage::decode(&bytes)? {
            WireMessage::ResultCredit => Ok(()),
            WireMessage::StopResultStream => {
                exn::bail!(DistributedError::cancelled("Root result consumer stopped"))
            }
            _ => exn::bail!(DistributedError::data_corruption(
                "Unexpected root result acknowledgement"
            )),
        }
    }
}

#[derive(Default)]
struct SessionState {
    pending: HashMap<u64, Arc<PendingCall>>,
    closed: Option<String>,
}

/// Coordinator-side multiplexed RPC session backed by one worker-initiated WebSocket channel.
pub struct TunnelSession {
    next_call_id: AtomicU64,
    send_tx: TunnelSender,
    state: Mutex<SessionState>,
}

struct PendingGuard<'a> {
    session: &'a TunnelSession,
    call_id: u64,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.session.state.lock().pending.remove(&self.call_id);
    }
}

impl TunnelSession {
    /// Creates a coordinator-side session (odd call IDs: 1, 3, 5, ...).
    pub fn new(send_tx: TunnelSender) -> Arc<Self> {
        Arc::new(Self {
            next_call_id: AtomicU64::new(1),
            send_tx,
            state: Mutex::new(SessionState::default()),
        })
    }

    /// Creates a worker-side outbound session to the coordinator (even call IDs: 2, 4, 6, ...).
    pub fn new_worker_client(send_tx: TunnelSender) -> Arc<Self> {
        Arc::new(Self {
            next_call_id: AtomicU64::new(2),
            send_tx,
            state: Mutex::new(SessionState::default()),
        })
    }

    /// Delivers a reply or streaming frame sent by the worker for `call_id`.
    pub fn deliver_reply(&self, call_id: u64, payload: Vec<u8>) {
        let target = self.state.lock().pending.get(&call_id).cloned();
        if let Some(call) = target {
            call.push(payload);
        }
    }

    /// Closes this session and wakes every in-flight RPC immediately.
    pub fn close(&self, reason: impl Into<String>) {
        let reason = reason.into();
        let waiters: Vec<_> = {
            let mut state = self.state.lock();
            state.closed.get_or_insert_with(|| reason.clone());
            state.pending.drain().map(|(_, call)| call).collect()
        };
        for call in waiters {
            call.close(reason.clone());
        }
    }

    pub fn is_closed(&self) -> bool {
        self.state.lock().closed.is_some()
    }

    /// Sends a `WireMessage::ping()` over the tunnel and waits for `WireMessage::Pong`.
    pub(super) fn probe(&self, addr: &str) -> exn::Result<(), DistributedError> {
        let payload = WireMessage::ping().encode();
        let (reply, _) = self.call_rpc(addr, &payload, CONNECT_TIMEOUT, None, None)?;
        match reply {
            WireMessage::Pong { .. } => Ok(()),
            WireMessage::Error {
                code,
                message,
                report,
            } => {
                let mut err = DistributedError::new(code, message);
                if let Some(rep) = report {
                    err = err.with_report(*rep);
                }
                Err(err.into())
            }
            _ => exn::bail!(DistributedError::transport(
                "Unexpected health check response"
            )),
        }
    }

    pub(super) fn call_rpc(
        &self,
        addr: &str,
        payload: &[u8],
        timeout: Duration,
        mut output: Option<ResultReceiver<'_>>,
        receive_pool: Option<&Arc<crate::MemoryPool>>,
    ) -> exn::Result<(WireMessage, RpcTiming), DistributedError> {
        if payload.len() > MAX_FRAME_BYTES {
            exn::bail!(DistributedError::transport(format!(
                "Worker {addr}: RPC frame exceeds {MAX_FRAME_BYTES} bytes"
            )));
        }
        let call_id = self.next_call_id.fetch_add(2, Ordering::Relaxed);
        let pending = Arc::new(PendingCall::default());
        {
            let mut state = self.state.lock();
            if let Some(reason) = &state.closed {
                exn::bail!(DistributedError::transport(format!(
                    "Worker {addr}: {reason}"
                )));
            }
            if state.pending.len() >= MAX_INFLIGHT_CALLS {
                exn::bail!(DistributedError::new(
                    goose_ir::ErrorCode::QuotaExceeded,
                    format!("Worker {addr}: too many concurrent tunnel RPCs")
                ));
            }
            state.pending.insert(call_id, Arc::clone(&pending));
        }
        let _guard = PendingGuard {
            session: self,
            call_id,
        };

        let started = Instant::now();
        let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REQUEST, payload);
        if !(self.send_tx)(frame) {
            exn::bail!(DistributedError::transport(format!(
                "Worker {addr}: control tunnel closed"
            )));
        }

        let effective_timeout = QueryDeadline::current().cap(timeout);
        if effective_timeout.is_zero() {
            exn::bail!(DistributedError::new(
                goose_ir::ErrorCode::Cancelled,
                "Query deadline expired"
            ));
        }
        let deadline = Instant::now() + effective_timeout;

        loop {
            let raw = pending
                .recv_before(deadline, None)
                .map_err(|e| super::client::prefix_worker_error(addr, e))?;
            if raw.len() > MAX_FRAME_BYTES {
                exn::bail!(DistributedError::transport(format!(
                    "Worker {addr}: tunnel reply exceeds {MAX_FRAME_BYTES} bytes"
                )));
            }
            let reservation = if let Some(pool) =
                receive_pool.or_else(|| output.as_ref().map(|receiver| &receiver.pool))
            {
                let mut res =
                    crate::MemoryReservation::new(Some(Arc::clone(pool)), "Tunnel RPC reply");
                res.try_grow(raw.len())
                    .map_err(DistributedError::from_exec)?;
                Some(res)
            } else {
                None
            };
            let mut membership = crate::MemoryReservation::new(
                reservation.as_ref().and_then(|r| r.pool().cloned()),
                "Tunnel RPC membership",
            );
            let reply = WireMessage::decode_charged(&raw, Some(&mut membership))
                .map_err(|e| super::client::prefix_worker_error(addr, e))?;
            let WireMessage::StageResultBatch { bytes } = reply else {
                let rpc_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                return Ok((
                    reply,
                    RpcTiming {
                        rpc_ns,
                        reused: true,
                        kernel_rtt_ns: None,
                    },
                ));
            };
            let Some(receiver) = output.as_mut() else {
                exn::bail!(DistributedError::data_corruption(
                    "Unrequested result stream"
                ));
            };
            if let Err(err) =
                result_stream::deliver(receiver.sink, Arc::clone(&receiver.pool), bytes)
            {
                (receiver.on_failure)(&err);
                let stop = encode_tunnel_frame(
                    call_id,
                    TUNNEL_FRAME_REPLY,
                    &WireMessage::StopResultStream.encode(),
                );
                let _ = (self.send_tx)(stop);
                return Err(err);
            }
            let credit = encode_tunnel_frame(
                call_id,
                TUNNEL_FRAME_REPLY,
                &WireMessage::ResultCredit.encode(),
            );
            if !(self.send_tx)(credit) {
                exn::bail!(DistributedError::transport(format!(
                    "Worker {addr}: control tunnel closed while streaming results"
                )));
            }
        }
    }
}

/// Registers a coordinator-side worker control tunnel in the current execution context's RPC pool.
pub fn register_worker_tunnel(addr: String, session: Arc<TunnelSession>) {
    crate::ExecGlobalContext::current()
        .rpc_pool()
        .register_tunnel(addr, session);
}

/// Unregisters a coordinator-side worker control tunnel if the registered session matches
/// `session`.
pub fn unregister_worker_tunnel(addr: &str, session: &Arc<TunnelSession>) {
    crate::ExecGlobalContext::current()
        .rpc_pool()
        .unregister_tunnel(addr, session);
}

/// Dispatches an inbound worker-initiated RPC (such as `ChargeScanBytes`) arriving on the
/// coordinator side of a worker control tunnel.
pub fn dispatch_coordinator_tunnel_request(
    expected_worker_addr: &str,
    call_id: u64,
    payload: &[u8],
) -> Vec<u8> {
    let reply = match WireMessage::decode(payload) {
        Ok(WireMessage::ChargeScanBytes {
            job_id,
            worker,
            bytes,
            desired_bytes,
            refund_bytes,
        }) => {
            if worker != expected_worker_addr {
                WireMessage::error(
                    goose_ir::ErrorCode::AccessDenied,
                    "Scan credit worker identity does not match tunnel",
                )
            } else {
                crate::ExecGlobalContext::current()
                    .rpc_pool()
                    .dispatch_tunnel_credit(
                        job_id,
                        WireMessage::ChargeScanBytes {
                            job_id,
                            worker,
                            bytes,
                            desired_bytes,
                            refund_bytes,
                        },
                    )
            }
        }
        Ok(_) => WireMessage::error(
            goose_ir::ErrorCode::AccessDenied,
            "Unsupported worker-initiated tunnel RPC",
        ),
        Err(e) => WireMessage::error(e.code, e.message.clone()),
    };
    encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode())
}
