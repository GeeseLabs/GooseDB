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

//! Dedicated worker data-plane fetch server for pull-based `ShufflePartition` transfers.
//!
//! When a peer opens a persistent data-lane socket (`WireMessage::OpenDataChannel`), the
//! worker listener hands the socket off immediately to [`DataFetchServer`]. All subsequent
//! `FetchShuffleChunk` requests and spill reads execute inside this server's bounded
//! [`StageSessions`] pool — physically isolated from control-plane heartbeats (`Ping`),
//! `CancelJob`, `WorkLease`, and stage launch traffic.

use std::collections::HashMap;
use std::net::Shutdown;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use parking_lot::Mutex;

use super::FRAME_TIMEOUT;
use super::MAX_FRAME_BYTES;
use super::framing::PollHeader;
use super::framing::TimeoutCache;
use super::framing::host_cpus;
use crate::distributed::DistributedError;
use crate::distributed::partition_store::ShufflePartitionStore;
use crate::distributed::protocol::WireMessage;
use crate::distributed::stage_sessions::StageSessions;

const MAX_DATA_CONNECTIONS: usize = 256;
const DATA_POLL_INTERVAL: Duration = Duration::from_millis(100);
const DATA_IDLE_TIMEOUT_NS: u64 = 60_000_000_000;

struct ActiveConnection {
    id: u64,
    socket: TcpStream,
    shutdown: Arc<AtomicBool>,
}

/// Dedicated server pool handling persistent `RpcLane::Data` pull-shuffle sockets.
pub(crate) struct DataFetchServer {
    next_conn_id: AtomicU64,
    active_sockets: Arc<Mutex<HashMap<u64, TcpStream>>>,
    sessions: Arc<StageSessions<ActiveConnection>>,
}

impl DataFetchServer {
    /// Creates a new isolated data-plane server serving `store`.
    pub(crate) fn new(store: Arc<ShufflePartitionStore>) -> Arc<Self> {
        let warm = host_cpus().clamp(4, 16);
        let active_sockets: Arc<Mutex<HashMap<u64, TcpStream>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let sockets_ref = Arc::clone(&active_sockets);
        let sessions =
            StageSessions::new(MAX_DATA_CONNECTIONS, warm, move |conn: ActiveConnection| {
                serve_data_connection(&store, conn.socket, &conn.shutdown);
                sockets_ref.lock().remove(&conn.id);
            });
        Arc::new(Self {
            next_conn_id: AtomicU64::new(1),
            active_sockets,
            sessions,
        })
    }

    /// Accepts a freshly upgraded `OpenDataChannel` socket onto the isolated data lane.
    pub(super) fn accept(&self, socket: TcpStream, shutdown: Arc<AtomicBool>) {
        if shutdown.load(Ordering::Acquire) {
            return;
        }
        let Ok(control_clone) = socket.try_clone() else {
            return;
        };
        let id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        self.active_sockets.lock().insert(id, control_clone);
        let conn = ActiveConnection {
            id,
            socket,
            shutdown,
        };
        if let Err(mut rejected) = self.sessions.push(conn) {
            self.active_sockets.lock().remove(&id);
            let mut tc = TimeoutCache::default();
            let _ = tc.write_frame(
                &mut rejected.socket,
                &WireMessage::error(
                    ErrorCode::QuotaExceeded,
                    "Worker data fetch pool is saturated",
                ),
            );
            let _ = rejected.socket.shutdown(Shutdown::Both);
        }
    }

    /// Shuts down every active data-plane socket and joins all data-plane worker threads.
    pub(super) fn close(&self) {
        let sockets: Vec<TcpStream> = self.active_sockets.lock().drain().map(|(_, s)| s).collect();
        for socket in sockets {
            let _ = socket.shutdown(Shutdown::Both);
        }
        self.sessions.close();
    }
}

fn serve_data_connection(
    store: &ShufflePartitionStore,
    mut socket: TcpStream,
    shutdown: &AtomicBool,
) {
    let mut timeouts = TimeoutCache::default();
    if timeouts
        .write_frame(&mut socket, &WireMessage::OpenDataChannelAck)
        .is_err()
    {
        let _ = socket.shutdown(Shutdown::Both);
        return;
    }

    let mut last_activity_ns = GlobalContext::current().monotonic_ns();
    while !shutdown.load(Ordering::Acquire) {
        let header = match timeouts.read_header_with_poll(
            &mut socket,
            DATA_POLL_INTERVAL,
            MAX_FRAME_BYTES,
            FRAME_TIMEOUT,
        ) {
            Ok(PollHeader::Eof) => break,
            Ok(PollHeader::Idle) => {
                let now_ns = GlobalContext::current().monotonic_ns();
                if now_ns.saturating_sub(last_activity_ns) >= DATA_IDLE_TIMEOUT_NS {
                    break;
                }
                continue;
            }
            Ok(PollHeader::Frame(h)) => h,
            Err(_) => break,
        };

        let msg = match timeouts.read_body(&mut socket, header) {
            Ok(msg) => msg,
            Err(err) => {
                let _ = timeouts
                    .write_frame(&mut socket, &WireMessage::from_distributed((*err).clone()));
                break;
            }
        };

        let reply = match msg {
            WireMessage::FetchShuffleChunk { req } => match store.fetch_chunks(req) {
                Ok(resp) => WireMessage::FetchShuffleChunkReply { resp },
                Err(err) => WireMessage::from_distributed(err),
            },
            other => WireMessage::from_distributed(DistributedError::new(
                ErrorCode::DataCorruption,
                format!("Unexpected message on data fetch channel: {other:?}"),
            )),
        };

        if timeouts.write_frame(&mut socket, &reply).is_err() {
            break;
        }
        last_activity_ns = GlobalContext::current().monotonic_ns();
    }
    let _ = socket.shutdown(Shutdown::Both);
}
