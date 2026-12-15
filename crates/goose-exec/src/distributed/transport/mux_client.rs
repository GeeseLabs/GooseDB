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

//! Per-peer duplex TX/RX owners, shared by concurrent jobs and stages.
use std::collections::HashMap;
use std::collections::VecDeque;
use std::io;
use std::net::Shutdown;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;

use fastant::Instant;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::client::ConnectionScope;
use super::client::remaining_before;
use super::framing::deadline_after;
use super::framing::link_error;
use super::framing::time_remaining;
use super::*;
use crate::distributed::DistributedError;
use crate::distributed::protocol::ShuffleStreamId;
use crate::distributed::protocol::WireMessage;
use crate::distributed::shuffle::Frame;
use crate::metrics::shuffle::ShuffleMetric as M;
use crate::metrics::shuffle::{self};

#[derive(Clone)]
struct Owner {
    profile: Option<shuffle::PeerCounters>,
    receiver: u32,
    host: Arc<goose_ir::GlobalContext>,
    tenant: goose_ir::TenantTag,
    /// The opening query's deadline. A stream past it is reset and its frames are not sent.
    deadline: goose_vector::QueryDeadline,
    /// Set when the stream is reset or dropped. It interrupts the admission and the write
    /// of a frame for the stream.
    stopped: Arc<AtomicBool>,
}
// One producer can wait on any destination. Publish a reset before advancing
// the same generation that drivers sample before offering a frame.
#[derive(Default)]
pub(in crate::distributed) struct MuxSignal {
    credit: Arc<crate::pool::DriverSignal>,
    failure: std::sync::OnceLock<DistributedError>,
}

struct Flow {
    signal: Arc<MuxSignal>,
    credit_blocked: Option<Instant>,
    producers: u16,
    owner: Owner,
    queue: VecDeque<Frame>,
    flight: VecDeque<Frame>,
    /// When each frame in `flight` was sent; the oldest bounds the wait for acknowledgement.
    flight_sent: VecDeque<Instant>,
    bytes: usize,
    limit: usize,
    window: i64,
    credit: i64,
    sent: u64,
    acked: u64,
    managed: Option<bool>,
    requested: bool,
    opened: bool,
    closing: bool,
    finish_sent: bool,
    /// When the stream started waiting for a reply to its open or finish request.
    waiting_since: Option<Instant>,
    done: bool,
    error: Option<DistributedError>,
}
impl Flow {
    fn reset(&mut self, error: DistributedError) {
        self.owner.stopped.store(true, Ordering::Release);
        self.signal.failure.get_or_init(|| error.clone());
        self.error.get_or_insert(error);
        self.signal.credit.notify();
        self.queue.clear();
        self.flight.clear();
        self.flight_sent.clear();
        self.bytes = 0;
        self.waiting_since = None;
    }

    /// Since when the stream has waited for the oldest reply still due, if any.
    fn waiting(&self) -> Option<Instant> {
        self.flight_sent
            .front()
            .copied()
            .into_iter()
            .chain(self.waiting_since)
            .min()
    }
}
#[derive(Default)]
struct State {
    streams: HashMap<ShuffleStreamId, Flow>,
    ready: VecDeque<ShuffleStreamId>,
    abort: VecDeque<ShuffleStreamId>,
    heartbeat: Option<Instant>,
    failed: Option<DistributedError>,
}
/// One connection to a peer, shared by the shuffle streams of every job sending to it.
pub(super) struct Peer {
    state: Mutex<State>,
    wake: Condvar,
    /// How long a stream waits for an acknowledgement, and the connection for a heartbeat
    /// reply. The receiver answers both from the thread that admits chunks, which can spill,
    /// so this matches the transfer budget rather than the control frame timeout.
    liveness: Duration,
}

/// How often the writer checks stream and heartbeat deadlines while it has nothing to send,
/// so they expire even when no reply arrives.
const TIMER_TICK: Duration = Duration::from_millis(100);

#[cfg(test)]
thread_local! {
    static LIVENESS: std::cell::Cell<Option<Duration>> = const { std::cell::Cell::new(None) };
}

fn peer_liveness() -> Duration {
    #[cfg(test)]
    if let Some(liveness) = LIVENESS.get() {
        return liveness;
    }
    TRANSFER_TIMEOUT
}

impl Peer {
    fn new(liveness: Duration) -> Self {
        Self {
            state: Mutex::default(),
            wake: Condvar::new(),
            liveness,
        }
    }
}

pub(in crate::distributed) struct MuxStream {
    peer: Arc<Peer>,
    signal: Arc<MuxSignal>,
    id: ShuffleStreamId,
}
impl MuxStream {
    pub(in crate::distributed) fn credit_signal(&self) -> &Arc<crate::pool::DriverSignal> {
        &self.signal.credit
    }

    #[cfg(test)]
    pub(in crate::distributed) fn open(
        addr: &str,
        id: ShuffleStreamId,
        producers: u16,
        limit: usize,
    ) -> Result<Self, DistributedError> {
        Self::open_profiled(addr, id, producers, 0, None, limit, Arc::default())
    }

    /// Opens a stream whose connection, if this opens it, waits `liveness` for
    /// acknowledgements and heartbeat replies.
    #[cfg(test)]
    pub(in crate::distributed) fn open_with_liveness(
        addr: &str,
        id: ShuffleStreamId,
        limit: usize,
        liveness: Duration,
    ) -> Result<Self, DistributedError> {
        LIVENESS.set(Some(liveness));
        let stream = Self::open(addr, id, 1, limit);
        LIVENESS.set(None);
        stream
    }

    pub(in crate::distributed) fn open_profiled(
        addr: &str,
        id: ShuffleStreamId,
        producers: u16,
        receiver: u32,
        profile: Option<shuffle::PeerCounters>,
        limit: usize,
        signal: Arc<MuxSignal>,
    ) -> Result<Self, DistributedError> {
        let pool = crate::ExecGlobalContext::current().rpc_pool();
        let owner = ConnectionScope::current(None);
        let mut peers = pool.mux.lock();
        peers.retain(|(_, _, p)| p.state.lock().failed.is_none());
        let peer = if let Some((_, _, p)) = peers
            .iter()
            .find(|(a, s, _)| a == addr && s.matches(&owner))
        {
            p.clone()
        } else {
            if peers.len() >= 256 {
                return Err(DistributedError::memory_limit(
                    "Too many active shuffle peers",
                ));
            }
            let peer = Arc::new(Peer::new(peer_liveness()));
            let p = peer.clone();
            let address = addr.to_owned();
            let auth = owner.clone();
            thread::Builder::new()
                .name("goose-shuffle-mux-tx".into())
                .spawn(crate::global::with_current(move || {
                    let run = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        p.run(&address, &auth)
                    }))
                    .unwrap_or_else(|_| {
                        Err(DistributedError::internal("Shuffle peer panicked").into())
                    });
                    p.fail(run.err().map_or_else(
                        || DistributedError::transport("Shuffle peer closed"),
                        |e| (*e).clone(),
                    ));
                }))
                .map_err(|e| frame_error("Start shuffle channel", e))?;
            peers.push((addr.to_owned(), owner, peer.clone()));
            peer
        };
        let mut state = peer.state.lock();
        if let Some(error) = &state.failed {
            return Err(error.clone());
        }
        if state.streams.len() >= 4096 || state.streams.contains_key(&id) {
            return Err(DistributedError::internal(
                "Duplicate or excessive shuffle streams",
            ));
        }
        state.streams.insert(
            id,
            Flow {
                signal: signal.clone(),
                producers,
                credit_blocked: None,
                owner: Owner {
                    receiver,
                    profile,
                    host: goose_ir::GlobalContext::current(),
                    tenant: goose_ir::TenantTag::current(),
                    deadline: goose_vector::QueryDeadline::current(),
                    stopped: Arc::default(),
                },
                queue: VecDeque::new(),
                flight: VecDeque::new(),
                flight_sent: VecDeque::new(),
                bytes: 0,
                limit,
                window: 0,
                credit: 0,
                sent: 0,
                acked: 0,
                managed: None,
                requested: false,
                opened: false,
                closing: false,
                finish_sent: false,
                waiting_since: None,
                done: false,
                error: None,
            },
        );
        state.ready.push_back(id);
        peer.wake.notify_one();
        drop(state);
        Ok(Self { peer, signal, id })
    }
    pub(in crate::distributed) fn offer(&self, frame: &Frame) -> Result<bool, DistributedError> {
        let mut state = self.peer.state.lock();
        let flow = state.streams.get_mut(&self.id).expect("live stream");
        if let Some(error) = self.signal.failure.get() {
            return Err(error.clone());
        }
        if frame.bytes.len() > MAX_FRAME_BYTES - 33 {
            return Err(DistributedError::transport(
                "Shuffle frame exceeds maximum size",
            ));
        }
        let bytes = flow.bytes.saturating_add(frame.bytes.capacity());
        if (!flow.queue.is_empty() || !flow.flight.is_empty())
            && (bytes > flow.limit || flow.queue.len() + flow.flight.len() >= 128)
        {
            return Ok(false);
        }
        flow.bytes = bytes;
        flow.queue.push_back(frame.clone());
        self.peer.wake.notify_one();
        Ok(true)
    }
    pub(in crate::distributed) fn outstanding(&self) -> Result<bool, DistributedError> {
        let state = self.peer.state.lock();
        let f = state.streams.get(&self.id).expect("live stream");
        if let Some(error) = f.error.as_ref().or(state.failed.as_ref()) {
            return Err(error.clone());
        }
        Ok(f.bytes > 0)
    }
    pub(in crate::distributed) fn finish(&self) -> Result<bool, DistributedError> {
        let mut state = self.peer.state.lock();
        let peer_error = state.failed.clone();
        let f = state.streams.get_mut(&self.id).expect("live stream");
        if let Some(error) = f.error.as_ref().or(peer_error.as_ref()) {
            return Err(error.clone());
        }
        f.closing = true;
        self.peer.wake.notify_one();
        Ok(f.done)
    }
    pub(in crate::distributed) fn wait_finished(
        &self,
        cancelled: &AtomicBool,
    ) -> Result<(), DistributedError> {
        let signal = self.credit_signal();
        loop {
            let observed = signal.generation();
            if let Some(error) = self.signal.failure.get() {
                return Err(error.clone());
            }
            if self.peer.state.lock().streams[&self.id].done {
                return Ok(());
            }
            if cancelled.load(Ordering::Acquire)
                || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                return Err(DistributedError::cancelled(
                    "Shuffle cancelled while waiting for completion",
                ));
            }
            let ticket = crate::pool::DriverTicket::new(signal, observed);
            crate::pool::DriverBlock::OutputCredit(Some(ticket)).wait_local();
        }
    }
}
impl Drop for MuxStream {
    fn drop(&mut self) {
        let mut state = self.peer.state.lock();
        let removed = state.streams.remove(&self.id);
        if let Some(f) = &removed {
            f.owner.stopped.store(true, Ordering::Release);
        }
        if removed.is_some_and(|f| f.opened && !f.done && f.error.is_none()) {
            state.abort.push_back(self.id);
        }
        state.ready.retain(|k| *k != self.id);
        self.peer.wake.notify_all();
    }
}
enum Send {
    Control(Box<WireMessage>),
    Chunk(Owner, ShuffleStreamId, u64, Frame),
}
impl State {
    /// Resets every stream past its query deadline or waiting longer than `liveness` for an
    /// acknowledgement, and queues aborts for the opened ones. Returns whether any was reset.
    fn expire(&mut self, liveness: Duration) -> bool {
        let State { streams, abort, .. } = self;
        let mut reset = false;
        for (id, f) in streams.iter_mut() {
            if f.error.is_some() || f.done {
                continue;
            }
            let error = if f.owner.deadline.remaining_ms() == Some(0) {
                DistributedError::cancelled("Query deadline expired")
            } else if f.waiting().is_some_and(|t| t.elapsed() >= liveness) {
                DistributedError::transport("Shuffle peer did not acknowledge a frame")
            } else {
                continue;
            };
            f.reset(error);
            if f.opened {
                abort.push_back(*id);
            }
            reset = true;
        }
        reset
    }

    fn next(&mut self) -> Option<Send> {
        if let Some(stream) = self.abort.pop_front() {
            return Some(Send::Control(Box::new(WireMessage::MuxStreamAbort {
                stream,
            })));
        }
        for _ in 0..self.ready.len() {
            let id = self.ready.pop_front()?;
            let f = self.streams.get_mut(&id)?;
            self.ready.push_back(id);
            if f.error.is_some() || f.finish_sent {
                continue;
            }
            if !f.opened {
                f.opened = true;
                f.waiting_since = Some(Instant::now());
                return Some(Send::Control(Box::new(WireMessage::MuxStreamOpen {
                    stream: id,
                    producers: f.producers,
                    receiver: f.owner.receiver,
                })));
            }
            if let Some(frame) = f.queue.front() {
                let cost = (size_of::<Vec<u8>>() + frame.bytes.len()) as i64;
                if f.credit >= cost
                    || (f.managed == Some(false)
                        && f.credit > 0
                        && f.credit == f.window
                        && f.flight.is_empty())
                {
                    let frame = f.queue.pop_front().expect("front");
                    f.flight_sent.push_back(Instant::now());
                    f.credit -= cost;
                    let seq = f.sent;
                    f.sent += 1;
                    f.flight.push_back(frame.clone());
                    return Some(Send::Chunk(f.owner.clone(), id, seq, frame));
                }
                if f.owner.profile.is_some() {
                    f.credit_blocked.get_or_insert_with(Instant::now);
                }
                if f.managed == Some(true) && !f.requested {
                    f.requested = true;
                    let mut queued = 0usize;
                    for frame in &f.queue {
                        let next = queued + size_of::<Vec<u8>>() + frame.bytes.len();
                        if next > MAX_FRAME_BYTES {
                            break;
                        }
                        queued = next;
                    }
                    return Some(Send::Control(Box::new(WireMessage::MuxGrantCredit {
                        stream: id,
                        credit_bytes: queued as u64,
                        acked_seq: cost as u64,
                    })));
                }
            } else if f.closing && f.managed.is_some() {
                f.finish_sent = true;
                f.waiting_since.get_or_insert_with(Instant::now);
                return Some(Send::Control(Box::new(WireMessage::MuxStreamFinish {
                    stream: id,
                    sequence: f.sent,
                })));
            }
        }
        None
    }
}
impl Peer {
    fn fail(&self, err: DistributedError) {
        let mut state = self.state.lock();
        for f in state.streams.values_mut() {
            f.reset(err.clone());
        }
        state.failed.get_or_insert(err);
        drop(state);
        self.wake.notify_all();
    }
    fn run(
        self: &Arc<Self>,
        addr: &str,
        owner: &ConnectionScope,
    ) -> exn::Result<(), DistributedError> {
        let pool = crate::ExecGlobalContext::current().rpc_pool();
        // A peer that accepts the connection but never answers fails the streams waiting
        // on it within this deadline.
        let handshake = Instant::now() + self.liveness.min(FRAME_TIMEOUT);
        let mut socket = pool.checkout_before(addr, owner, handshake)?;
        let mut timeouts = TimeoutCache::default();
        timeouts.write_frame_before(&mut socket, &WireMessage::OpenShuffleMux, handshake)?;
        // Waiting for the reply wakes every tick, so the queued streams' deadlines expire
        // and their frames are released while the handshake is pending.
        let reply = loop {
            let wait = remaining_before(handshake, "Shuffle mux handshake")?;
            match timeouts.read_header_with_poll(
                &mut socket,
                wait.min(TIMER_TICK),
                MAX_FRAME_BYTES,
                wait,
            )? {
                PollHeader::Eof => {
                    exn::bail!(DistributedError::transport(
                        "Shuffle mux handshake failed: the peer closed the connection"
                    ))
                }
                PollHeader::Idle => self.expire(),
                PollHeader::Frame(header) => break timeouts.read_body(&mut socket, header)?,
            }
        };
        if !matches!(reply, WireMessage::OpenShuffleMuxAck) {
            exn::bail!(DistributedError::transport("Shuffle mux handshake failed"));
        }
        let mut rx = socket
            .try_clone()
            .map_err(|e| frame_error("Shuffle socket clone", e))?;
        thread::scope(|scope| {
            scope.spawn(crate::global::with_current(|| {
                let read =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.read(&mut rx)))
                        .unwrap_or_else(|_| {
                            Err(DistributedError::internal("Shuffle receiver panicked").into())
                        });
                if let Err(e) = read {
                    self.fail((*e).clone());
                }
                let _ = rx.shutdown(Shutdown::Both);
            }));
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.write(&mut socket)))
                    .unwrap_or_else(|_| {
                        Err(DistributedError::internal("Shuffle writer panicked").into())
                    });
            let _ = socket.shutdown(Shutdown::Both);
            result
        })
    }
    fn write(&self, socket: &mut TcpStream) -> exn::Result<(), DistributedError> {
        let mut state = self.state.lock();
        let mut last = Instant::now();
        let mut last_probe = Instant::now();
        let mut last_expiry = Instant::now();
        let mut timeouts = TimeoutCache::default();
        loop {
            if let Some(e) = &state.failed {
                exn::bail!(e.clone());
            }
            let now = Instant::now();
            if heartbeat_overdue(self.heartbeat_deadline(&state)) {
                exn::bail!(heartbeat_timed_out());
            }
            // Stream deadlines expire here too, so a reader blocked on a slow frame or a
            // silent peer cannot hold them open.
            if now.saturating_duration_since(last_expiry) >= TIMER_TICK {
                last_expiry = now;
                state.expire(self.liveness);
            }
            // Probe while frames wait for credit or acknowledgement. A peer that does not
            // answer within `liveness` fails every stream on this connection.
            let probe = state.heartbeat.is_none()
                && last_probe.elapsed() >= Duration::from_secs(2)
                && state
                    .streams
                    .values()
                    .any(|f| f.error.is_none() && (!f.queue.is_empty() || f.waiting().is_some()));
            let send = if probe {
                last_probe = now;
                state.heartbeat = Some(now);
                Some(Send::Control(Box::new(WireMessage::MuxPing)))
            } else {
                state.next()
            };
            let Some(send) = send else {
                if state.streams.is_empty() && last.elapsed() >= Duration::from_secs(5) {
                    state.failed = Some(DistributedError::transport("Idle shuffle peer closed"));
                    return Ok(());
                }
                self.wake.wait_for(&mut state, TIMER_TICK);
                continue;
            };
            drop(state);
            last = Instant::now();
            match send {
                Send::Control(msg) => {
                    let (prefix, body) = msg.payload_parts();
                    let length = super::framing::payload_length(&prefix, body)?;
                    let mut bytes = Vec::with_capacity(4 + length);
                    bytes.extend_from_slice(&(length as u32).to_le_bytes());
                    bytes.extend_from_slice(&prefix);
                    bytes.extend_from_slice(body);
                    let mut written = 0usize;
                    let budget = deadline_after(FRAME_TIMEOUT)?;
                    self.under_heartbeat(budget, |deadline| {
                        timeouts.write_vectored_before(
                            socket,
                            &bytes[written..],
                            &[],
                            deadline,
                            &mut written,
                        )
                    })?
                    .map_err(|e| link_error("Mux control write", e))?;
                }
                Send::Chunk(owner, id, seq, frame) => {
                    self.write_chunk(socket, &mut timeouts, owner, id, seq, frame)?;
                }
            }
            state = self.state.lock();
        }
    }

    /// The reply deadline of the outstanding heartbeat, if one is outstanding.
    fn heartbeat_deadline(&self, state: &State) -> Option<Instant> {
        state.heartbeat.map(|sent| sent + self.liveness)
    }

    /// Runs the socket wait `step` before `budget` and the reply deadline of the heartbeat
    /// outstanding when it starts. A step that times out because of a heartbeat that has been
    /// answered since runs again under the rest of its own budget; one that times out with the
    /// heartbeat overdue fails the connection.
    fn under_heartbeat<T>(
        &self,
        budget: Instant,
        mut step: impl FnMut(Instant) -> io::Result<T>,
    ) -> exn::Result<io::Result<T>, DistributedError> {
        loop {
            let beat = self.heartbeat_deadline(&self.state.lock());
            let result = step(beat.map_or(budget, |beat| budget.min(beat)));
            match &result {
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                    ) && !interrupted() =>
                {
                    let current = self.heartbeat_deadline(&self.state.lock());
                    if heartbeat_overdue(current) {
                        exn::bail!(heartbeat_timed_out());
                    }
                    if current != beat && Instant::now() < budget {
                        continue;
                    }
                }
                _ => {}
            }
            return Ok(result);
        }
    }

    /// Admits and writes one frame of stream `id`. A stream that expires or stops before the
    /// first byte is written fails alone. A partial write, a socket error or an overdue
    /// heartbeat fails the connection.
    fn write_chunk(
        &self,
        socket: &mut TcpStream,
        timeouts: &mut TimeoutCache,
        owner: Owner,
        id: ShuffleStreamId,
        seq: u64,
        frame: Frame,
    ) -> exn::Result<(), DistributedError> {
        let _host = owner.host.enter();
        let _tenant = owner.tenant.enter();
        // The owning query's deadline and the stream's lifetime bound admission and the write.
        let _deadline = owner.deadline.enter();
        let _stopped = InterruptScope::enter(&[&owner.stopped]);
        let started = owner.profile.as_ref().and_then(|_| shuffle::cpu_now());
        let len = 33 + frame.bytes.len();
        let mut h = [0u8; 37];
        h[..4].copy_from_slice(&(len as u32).to_le_bytes());
        h[4] = WireMessage::CREDITED_CHUNK_TAG;
        h[5..13].copy_from_slice(&id.job.to_le_bytes());
        h[13..21].copy_from_slice(&id.exchange.to_le_bytes());
        h[21..23].copy_from_slice(&id.producer.to_le_bytes());
        h[23..31].copy_from_slice(&seq.to_le_bytes());
        h[31..33].copy_from_slice(&frame.bucket.to_le_bytes());
        h[33..].copy_from_slice(&(frame.bytes.len() as u32).to_le_bytes());
        let mut written = 0usize;
        let write = deadline_after(TRANSFER_TIMEOUT).and_then(|budget| {
            loop {
                let beat = self.heartbeat_deadline(&self.state.lock());
                let admission = beat.map_or(budget, |beat| budget.min(beat));
                let attempt = with_scheduled_write(Some(h[4]), len, admission, || {
                    // Admission may have waited. Send only for a stream that still wants this
                    // frame, and only while time is left.
                    let live = self
                        .state
                        .lock()
                        .streams
                        .get(&id)
                        .is_some_and(|f| f.error.is_none());
                    if !live {
                        return Ok(None);
                    }
                    time_remaining(budget).map_err(|e| link_error("Mux shuffle write", e))?;
                    self.under_heartbeat(budget, |deadline| {
                        let (head, body) = if written < h.len() {
                            (&h[written..], &frame.bytes[..])
                        } else {
                            (&[][..], &frame.bytes[written - h.len()..])
                        };
                        timeouts.write_vectored_before(socket, head, body, deadline, &mut written)
                    })
                    .map(Some)
                });
                match attempt {
                    // Admission waited out a heartbeat that has been answered since: keep waiting
                    // within the frame's own budget.
                    Err(_)
                        if !interrupted() && Instant::now() < budget && {
                            let current = self.heartbeat_deadline(&self.state.lock());
                            !heartbeat_overdue(current) && current != beat
                        } => {}
                    other => break other,
                }
            }
        });
        let heartbeat_overdue_now =
            || heartbeat_overdue(self.heartbeat_deadline(&self.state.lock()));
        let error = match write {
            Ok(None) => return Ok(()),
            Ok(Some(Ok(()))) => {
                if let Some(peer) = &owner.profile {
                    shuffle::record(
                        peer,
                        &[
                            (M::SentFrames, 1),
                            (M::SentBytes, frame.bytes.len() as u64),
                            (M::SentWireBytes, (len + 4) as u64),
                            shuffle::cpu_delta(M::SendCpuNs, started),
                        ],
                    );
                }
                return Ok(());
            }
            Ok(Some(Err(error))) => {
                let unsent = written == 0
                    && (interrupted()
                        || matches!(
                            error.kind(),
                            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                        ));
                if heartbeat_overdue_now() {
                    exn::bail!(heartbeat_timed_out());
                }
                if !unsent {
                    // A partly written frame or a failed socket leaves the connection unusable.
                    exn::bail!(frame_error("Mux shuffle write", error));
                }
                frame_error("Mux shuffle write", error)
            }
            Err(error) => {
                if heartbeat_overdue_now() {
                    exn::bail!(heartbeat_timed_out());
                }
                if written != 0 {
                    exn::bail!(error);
                }
                (*error).clone()
            }
        };
        // Nothing of the frame reached the socket: fail only this stream.
        let mut state = self.state.lock();
        if let Some(f) = state.streams.get_mut(&id)
            && f.error.is_none()
        {
            f.reset(error);
            state.abort.push_back(id);
        }
        drop(state);
        self.wake.notify_one();
        Ok(())
    }

    fn read(&self, socket: &mut TcpStream) -> exn::Result<(), DistributedError> {
        let mut timeouts = TimeoutCache::default();
        loop {
            let header = match timeouts.read_header_with_poll(
                socket,
                Duration::from_millis(250),
                256,
                FRAME_TIMEOUT,
            )? {
                PollHeader::Eof => {
                    exn::bail!(DistributedError::transport("Shuffle peer disconnected"))
                }
                PollHeader::Idle => {
                    self.expire();
                    continue;
                }
                PollHeader::Frame(h) => h,
            };
            let msg = timeouts.read_body(socket, header)?;
            let mut state = self.state.lock();
            // Expire overdue streams before applying the reply: an acknowledgement that
            // arrives after a stream's deadline must not revive it, and replies for other
            // streams must not hide an overdue one. Expired streams ignore later replies.
            state.expire(self.liveness);
            match msg {
                WireMessage::MuxGrantCredit {
                    stream,
                    credit_bytes,
                    acked_seq,
                } => {
                    if let Some(f) = state.streams.get_mut(&stream).filter(|f| f.error.is_none()) {
                        if acked_seq < f.acked
                            || acked_seq > f.sent
                            || credit_bytes > i64::MAX as u64
                        {
                            exn::bail!(DistributedError::data_corruption(
                                "Invalid shuffle acknowledgement"
                            ));
                        }
                        let managed = *f.managed.get_or_insert_with(|| {
                            f.window = credit_bytes as i64;
                            credit_bytes == 0
                        });
                        if managed && credit_bytes > 0 {
                            f.requested = false;
                        }
                        let bound = if managed {
                            MAX_FRAME_BYTES as i64
                        } else {
                            f.window
                        };
                        f.credit = f
                            .credit
                            .checked_add(credit_bytes as i64)
                            .filter(|c| *c <= bound)
                            .ok_or_else(|| {
                                DistributedError::data_corruption("Excess shuffle credit")
                            })?;
                        let ready = f.queue.front().is_some_and(|frame| {
                            let cost = (size_of::<Vec<u8>>() + frame.bytes.len()) as i64;
                            f.credit >= cost
                                || (!managed
                                    && f.credit > 0
                                    && f.credit == f.window
                                    && acked_seq == f.sent)
                        });
                        if let (true, Some(peer), Some(_)) =
                            (ready, &f.owner.profile, f.credit_blocked)
                        {
                            let start = f.credit_blocked.take().expect("credit timer");
                            shuffle::record(
                                peer,
                                &[(M::CreditWaitNs, start.elapsed().as_nanos() as u64)],
                            );
                        }
                        // The open request is answered. Each frame keeps the time it was sent,
                        // so a later acknowledgement never extends an earlier frame's wait.
                        if !f.finish_sent {
                            f.waiting_since = None;
                        }
                        while f.acked < acked_seq {
                            let frame = f.flight.pop_front().expect("validated sequence");
                            f.flight_sent.pop_front();
                            f.bytes -= frame.bytes.capacity();
                            f.acked += 1;
                        }
                        f.signal.credit.notify();
                    }
                }
                WireMessage::MuxStreamFinishAck { stream } => {
                    if let Some(f) = state.streams.get_mut(&stream).filter(|f| f.error.is_none()) {
                        if !f.finish_sent {
                            exn::bail!(DistributedError::data_corruption(
                                "Unexpected shuffle finish"
                            ));
                        }
                        f.flight.clear();
                        f.flight_sent.clear();
                        f.bytes = 0;
                        f.acked = f.sent;
                        f.done = true;
                        f.waiting_since = None;
                        f.signal.credit.notify();
                    }
                }
                WireMessage::MuxStreamReset { stream, code } => {
                    if let Some(f) = state.streams.get_mut(&stream) {
                        f.reset(DistributedError::new(code, "Remote shuffle stream reset"));
                    }
                }
                WireMessage::MuxPong => {
                    state.heartbeat = None;
                }
                _ => exn::bail!(DistributedError::data_corruption(
                    "Unexpected shuffle response"
                )),
            }
            drop(state);
            self.wake.notify_one();
        }
    }

    fn expire(&self) {
        if self.state.lock().expire(self.liveness) {
            self.wake.notify_one();
        }
    }
}

fn heartbeat_overdue(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|deadline| Instant::now() >= deadline)
}

fn heartbeat_timed_out() -> DistributedError {
    DistributedError::transport("Shuffle peer heartbeat timed out")
}
