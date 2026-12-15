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

//! Wire frame I/O, deadline-aware socket timeout caching, and vectored reads/writes.

use std::io::IoSlice;
use std::io::Read;
use std::io::Write;
use std::io::{self};
use std::net::TcpStream;
use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::time::Duration;

use exn::Exn;
use fastant::Instant;

use super::CONNECT_TIMEOUT;
use super::FRAME_TIMEOUT;
use super::MAX_FRAME_BYTES;
use super::MAX_SPLIT_FRAME_BYTES;
use super::TRANSFER_IDLE_TIMEOUT;
use super::TRANSFER_TIMEOUT;
use crate::distributed::DistributedError;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::WireMessage;

/// RPC/stage threads and bulk transfer threads for a host with `cpus` threads.
pub(in super::super) fn pool_sizes(cpus: usize) -> (usize, usize) {
    (cpus.saturating_mul(2).clamp(4, 32), cpus.clamp(4, 32))
}

/// Request threads of a scan-credit listener. Credit RPCs are small and short, so they do
/// not grow with the shuffle transfer pool.
pub(super) fn credit_pool_size(cpus: usize) -> usize {
    cpus.clamp(4, 16)
}

/// A shuffle transfer frame may wait behind spill I/O, so it gets [`TRANSFER_TIMEOUT`].
pub(super) fn frame_timeout(tag: Option<u8>) -> Duration {
    if tag.is_some_and(is_shuffle_transfer_tag) {
        TRANSFER_TIMEOUT
    } else {
        FRAME_TIMEOUT
    }
}

pub(in super::super) use goose_vector::io_scheduler::INTERRUPT_POLL;
pub(in super::super) use goose_vector::io_scheduler::InterruptScope;
pub(in super::super) use goose_vector::io_scheduler::interrupted;
use goose_vector::io_scheduler::interruptible;

/// The longest single blocking wait before rechecking the deadline and interrupt flags.
fn wait_slice(remaining: Duration) -> Duration {
    if interruptible() {
        remaining.min(INTERRUPT_POLL)
    } else {
        remaining
    }
}

/// A socket failure that a retry on a fresh connection may resolve. Other local errors,
/// such as an unresolvable address or an oversized frame, are permanent.
fn is_transient_io(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::TimedOut
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::NotConnected
            | io::ErrorKind::WriteZero
    )
}

/// Whether `error` came from a socket failure of this process that a retry may resolve,
/// such as an expired frame deadline or a reset connection. The failure is recorded as the
/// `io::Error` cause of the transport error (see [`link_error`]). A peer's error reply,
/// cancellation and permanent local errors carry no such cause.
pub(in super::super) fn is_transient_failure(error: &Exn<DistributedError>) -> bool {
    fn has_transient_io(frame: &exn::Frame) -> bool {
        frame
            .error()
            .downcast_ref::<io::Error>()
            .is_some_and(is_transient_io)
            || frame.children().iter().any(has_transient_io)
    }
    error.code == goose_ir::ErrorCode::Transport && has_transient_io(error.frame())
}

pub(in super::super) fn host_cpus() -> usize {
    goose_ir::GlobalContext::current().available_parallelism()
}

pub(in super::super) fn rpc_timeout(max: Duration) -> exn::Result<Duration, DistributedError> {
    let timeout = goose_vector::QueryDeadline::current().cap(max);
    if timeout.is_zero() {
        exn::bail!(DistributedError::cancelled("Query deadline expired"));
    }
    Ok(timeout)
}

/// The absolute deadline `max` from now, capped by the query deadline.
pub(in super::super) fn deadline_after(max: Duration) -> exn::Result<Instant, DistributedError> {
    Ok(Instant::now() + rpc_timeout(max)?)
}

pub(in super::super) fn frame_error(context: &str, error: io::Error) -> DistributedError {
    reported_error(context, &error)
}

fn reported_error(context: &str, error: &io::Error) -> DistributedError {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
        DistributedError::cancelled("Query deadline expired")
    } else if interrupted() {
        DistributedError::cancelled("Transfer cancelled")
    } else {
        DistributedError::transport(format!("{context}: {error}"))
    }
}

/// Like [`frame_error`], but keeps a transient socket failure as the `io::Error` cause so
/// [`is_transient_failure`] can recognize it.
pub(in super::super) fn link_error(context: &str, error: io::Error) -> Exn<DistributedError> {
    let reported = reported_error(context, &error);
    if reported.code == goose_ir::ErrorCode::Transport && is_transient_io(&error) {
        Exn::new(error).raise(reported)
    } else {
        Exn::new(reported)
    }
}

pub(in super::super) fn time_remaining(deadline: Instant) -> io::Result<Duration> {
    if interrupted() {
        return Err(io::Error::other("Transfer interrupted"));
    }
    let remaining = goose_vector::QueryDeadline::current()
        .cap(deadline.saturating_duration_since(Instant::now()));
    if remaining.is_zero() {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "TCP frame deadline expired",
        ))
    } else {
        Ok(remaining)
    }
}

/// Hysteresis applied when caching `SO_RCVTIMEO` / `SO_SNDTIMEO` for long deadlines so
/// consecutive RPCs with the same nominal timeout (`FRAME_TIMEOUT`) reuse the cached
/// kernel timeout with zero `setsockopt` syscalls, while still guaranteeing reads/writes
/// never block past the caller's deadline.
const TIMEOUT_CACHE_SLACK: Duration = Duration::from_millis(50);
const TIMEOUT_CACHE_SLACK_MIN: Duration = Duration::from_millis(100);

/// Per-socket cache of `SO_RCVTIMEO` / `SO_SNDTIMEO` to avoid redundant `setsockopt`
/// syscalls on hot TCP loops while strictly preserving deadline and poll-interval semantics.
#[derive(Default, Clone, Copy, Debug)]
pub(in super::super) struct TimeoutCache {
    read: Option<Duration>,
    write: Option<Duration>,
    #[cfg(test)]
    pub(super) read_sets: usize,
    #[cfg(test)]
    pub(super) write_sets: usize,
}

pub(in super::super) enum PollHeader {
    Eof,
    Idle,
    Frame(FrameHeader),
}

impl TimeoutCache {
    #[inline]
    fn cached_target(remaining: Duration) -> Duration {
        if remaining > TIMEOUT_CACHE_SLACK_MIN {
            remaining - TIMEOUT_CACHE_SLACK
        } else {
            remaining
        }
    }

    #[inline]
    fn set_read(&mut self, stream: &TcpStream, timeout: Duration) -> io::Result<()> {
        stream.set_read_timeout(Some(timeout))?;
        self.read = Some(timeout);
        #[cfg(test)]
        {
            self.read_sets += 1;
        }
        Ok(())
    }

    #[inline]
    fn set_write(&mut self, stream: &TcpStream, timeout: Duration) -> io::Result<()> {
        stream.set_write_timeout(Some(timeout))?;
        self.write = Some(timeout);
        #[cfg(test)]
        {
            self.write_sets += 1;
        }
        Ok(())
    }

    pub(in super::super) fn ensure_read_timeout(
        &mut self,
        stream: &TcpStream,
        desired: Duration,
    ) -> io::Result<()> {
        if self.read != Some(desired) {
            self.set_read(stream, desired)?;
        }
        Ok(())
    }

    #[inline]
    fn ensure_read_within(&mut self, stream: &TcpStream, remaining: Duration) -> io::Result<()> {
        let remaining = wait_slice(remaining);
        if self.read.is_none_or(|cached| cached > remaining) {
            self.set_read(stream, Self::cached_target(remaining))?;
        }
        Ok(())
    }

    #[inline]
    fn ensure_write_within(&mut self, stream: &TcpStream, remaining: Duration) -> io::Result<()> {
        let remaining = wait_slice(remaining);
        if self.write.is_none_or(|cached| cached > remaining) {
            self.set_write(stream, Self::cached_target(remaining))?;
        }
        Ok(())
    }

    /// Reads the job ID that starts the body of a pushed or restored chunk after `header`.
    /// `Ok(None)` for other frames. The ID arrives with the header, so it gets at most
    /// [`FRAME_TIMEOUT`]; a truncated ID fails at once when the peer closes.
    pub(super) fn read_transfer_job(
        &mut self,
        stream: &mut TcpStream,
        header: &FrameHeader,
    ) -> exn::Result<Option<u64>, DistributedError> {
        if !matches!(
            header.tag,
            WireMessage::PUSH_SHUFFLE_CHUNK_TAG | WireMessage::RESTORE_EXCHANGE_CHUNKS_TAG
        ) {
            return Ok(None);
        }
        if header.len < 9 {
            exn::bail!(DistributedError::data_corruption(
                "Truncated shuffle transfer header"
            ));
        }
        let mut job = [0u8; 8];
        let deadline = header.deadline.min(Instant::now() + FRAME_TIMEOUT);
        self.read_exact_before(stream, &mut job, deadline)
            .map_err(|e| link_error("TCP read shuffle job", e))?;
        Ok(Some(u64::from_le_bytes(job)))
    }

    pub(in super::super) fn read_exact_before(
        &mut self,
        stream: &mut TcpStream,
        mut buf: &mut [u8],
        deadline: Instant,
    ) -> io::Result<()> {
        while !buf.is_empty() {
            let n = self.read_some_before(stream, buf, deadline)?;
            buf = &mut buf[n..];
        }
        Ok(())
    }

    /// Like [`Self::read_exact_before`] for a transfer body that is being sent: besides the
    /// overall `deadline`, each wait for the next byte gets at most `idle`, so a peer that
    /// stops sending fails the read long before the transfer budget runs out.
    pub(in super::super) fn read_exact_progressing(
        &mut self,
        stream: &mut TcpStream,
        mut buf: &mut [u8],
        deadline: Instant,
        idle: Duration,
    ) -> io::Result<()> {
        while !buf.is_empty() {
            let progress = Instant::now() + idle;
            let n = self
                .read_some_before(stream, buf, deadline.min(progress))
                .map_err(|e| {
                    if e.kind() == io::ErrorKind::TimedOut && Instant::now() < deadline {
                        io::Error::new(io::ErrorKind::TimedOut, "TCP transfer stalled")
                    } else {
                        e
                    }
                })?;
            buf = &mut buf[n..];
        }
        Ok(())
    }

    /// Reads at least one byte into the non-empty `buf` before `deadline`.
    fn read_some_before(
        &mut self,
        stream: &mut TcpStream,
        buf: &mut [u8],
        deadline: Instant,
    ) -> io::Result<usize> {
        loop {
            let remaining = time_remaining(deadline)?;
            self.ensure_read_within(stream, remaining)?;
            match stream.read(buf) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "Incomplete TCP frame",
                    ));
                }
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    // If the socket woke early on a shorter cached timeout (e.g. a poll timeout
                    // or hysteresis slack), widen to the remaining deadline and retry.
                    if self.read.is_some_and(|cached| cached < remaining) {
                        let next_rem = time_remaining(deadline)?;
                        self.set_read(stream, Self::cached_target(wait_slice(next_rem)))?;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn write_slices_before(
        &mut self,
        stream: &mut TcpStream,
        slices: &mut [&[u8]],
        deadline: Instant,
    ) -> io::Result<()> {
        // Cap each socket write so cancellation and deadlines are observed on platforms
        // (notably Windows Winsock) that otherwise buffer an entire large single send().
        const MAX_WRITE_CHUNK: usize = 256 << 10;
        let mut idx = 0usize;
        while idx < slices.len() {
            if slices[idx].is_empty() {
                idx += 1;
                continue;
            }
            let remaining = time_remaining(deadline)?;
            self.ensure_write_within(stream, remaining)?;
            let mut io_slices = [IoSlice::new(&[]); 160];
            let mut count = 0usize;
            let mut budget = MAX_WRITE_CHUNK;
            for src in &slices[idx..] {
                if count == io_slices.len() || budget == 0 {
                    break;
                }
                if src.is_empty() {
                    continue;
                }
                let take = src.len().min(budget);
                io_slices[count] = IoSlice::new(&src[..take]);
                count += 1;
                budget -= take;
            }
            match stream.write_vectored(&io_slices[..count]) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero)),
                Ok(mut n) => {
                    while n > 0 && idx < slices.len() {
                        if n >= slices[idx].len() {
                            n -= slices[idx].len();
                            slices[idx] = &[];
                            idx += 1;
                        } else {
                            slices[idx] = &slices[idx][n..];
                            n = 0;
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if self.write.is_some_and(|cached| cached < remaining) {
                        let next_rem = time_remaining(deadline)?;
                        self.set_write(stream, Self::cached_target(wait_slice(next_rem)))?;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Writes `a` then `b` before `deadline`, adding the bytes written to `written`, so a
    /// caller can tell a write that never started from a partial one.
    pub(in super::super) fn write_vectored_before(
        &mut self,
        stream: &mut TcpStream,
        mut a: &[u8],
        mut b: &[u8],
        deadline: Instant,
        written: &mut usize,
    ) -> io::Result<()> {
        // Cap each socket write so cancellation and deadlines are observed on platforms
        // (notably Windows Winsock) that otherwise buffer an entire large single send().
        const MAX_WRITE_CHUNK: usize = 256 << 10;
        while !a.is_empty() || !b.is_empty() {
            let remaining = time_remaining(deadline)?;
            self.ensure_write_within(stream, remaining)?;
            let result = if a.is_empty() {
                let len = b.len().min(MAX_WRITE_CHUNK);
                stream.write(&b[..len])
            } else if b.is_empty() {
                let len = a.len().min(MAX_WRITE_CHUNK);
                stream.write(&a[..len])
            } else {
                let a_len = a.len().min(MAX_WRITE_CHUNK);
                let b_len = b.len().min(MAX_WRITE_CHUNK.saturating_sub(a_len));
                if b_len == 0 {
                    stream.write(&a[..a_len])
                } else {
                    stream.write_vectored(&[IoSlice::new(&a[..a_len]), IoSlice::new(&b[..b_len])])
                }
            };
            match result {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero)),
                Ok(n) => {
                    *written += n;
                    if n >= a.len() {
                        let rem = n - a.len();
                        a = &[];
                        b = &b[rem..];
                    } else {
                        a = &a[n..];
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if self.write.is_some_and(|cached| cached < remaining) {
                        let next_rem = time_remaining(deadline)?;
                        self.set_write(stream, Self::cached_target(wait_slice(next_rem)))?;
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Reads the 4-byte length and 1-byte tag in a single `read()` fast path while preserving
    /// exact length validation before requesting the tag byte when a truncated 4-byte header
    /// arrives.
    fn finish_header(
        &mut self,
        stream: &mut TcpStream,
        mut hdr: [u8; 5],
        have: usize,
        max_bytes: usize,
        deadline: Instant,
    ) -> exn::Result<FrameHeader, DistributedError> {
        if have < 4 {
            self.read_exact_before(stream, &mut hdr[have..4], deadline)
                .map_err(|e| link_error("TCP read frame length error", e))?;
        }
        let len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
        if len == 0 || len > max_bytes {
            exn::bail!(DistributedError::data_corruption(format!(
                "TCP frame length {len} is outside the 1..={max_bytes} byte limit"
            )));
        }
        if have < 5 {
            self.read_exact_before(stream, &mut hdr[4..5], deadline)
                .map_err(|e| link_error("TCP read message tag", e))?;
        }
        Ok(FrameHeader {
            len,
            tag: hdr[4],
            deadline,
        })
    }

    pub(in super::super) fn read_header(
        &mut self,
        stream: &mut TcpStream,
        max_bytes: usize,
        timeout: Duration,
    ) -> exn::Result<FrameHeader, DistributedError> {
        let deadline = Instant::now() + rpc_timeout(timeout)?;
        let mut hdr = [0u8; 5];
        let have = loop {
            let remaining = time_remaining(deadline)
                .map_err(|e| link_error("TCP read frame length error", e))?;
            self.ensure_read_within(stream, remaining)
                .map_err(|e| link_error("TCP read frame length error", e))?;
            match stream.read(&mut hdr) {
                Ok(0) => {
                    exn::bail!(link_error(
                        "TCP read frame length error",
                        io::Error::new(io::ErrorKind::UnexpectedEof, "Incomplete TCP frame"),
                    ));
                }
                Ok(n) => break n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if self.read.is_some_and(|cached| cached < remaining) {
                        let next_rem = time_remaining(deadline)
                            .map_err(|err| link_error("TCP read frame length error", err))?;
                        self.set_read(stream, Self::cached_target(wait_slice(next_rem)))
                            .map_err(|err| link_error("TCP read frame length error", err))?;
                        continue;
                    }
                    exn::bail!(link_error("TCP read frame length error", e));
                }
                Err(e) => exn::bail!(link_error("TCP read frame length error", e)),
            }
        };
        self.finish_header(stream, hdr, have, max_bytes, deadline)
    }

    /// Polls for the next frame using `poll_timeout` without a separate `MSG_PEEK` syscall,
    /// reading the 5-byte `(len, tag)` prefix directly when data is ready.
    pub(in super::super) fn read_header_with_poll(
        &mut self,
        stream: &mut TcpStream,
        poll_timeout: Duration,
        max_bytes: usize,
        frame_timeout: Duration,
    ) -> exn::Result<PollHeader, DistributedError> {
        self.ensure_read_timeout(stream, poll_timeout)
            .map_err(|e| link_error("Mux poll", e))?;
        let mut hdr = [0u8; 5];
        match stream.read(&mut hdr) {
            Ok(0) => Ok(PollHeader::Eof),
            Ok(n) => {
                let deadline = Instant::now() + rpc_timeout(frame_timeout)?;
                self.finish_header(stream, hdr, n, max_bytes, deadline)
                    .map(PollHeader::Frame)
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(PollHeader::Idle)
            }
            Err(e) => exn::bail!(link_error("Mux read", e)),
        }
    }

    pub(in super::super) fn discard_frame_body(
        &mut self,
        stream: &mut TcpStream,
        header: FrameHeader,
    ) -> io::Result<()> {
        let mut scratch = [0; MAX_SPLIT_FRAME_BYTES];
        let mut left = header.len - 1;
        while left > 0 {
            let n = left.min(scratch.len());
            self.read_exact_before(stream, &mut scratch[..n], header.deadline)?;
            left -= n;
        }
        Ok(())
    }

    pub(in super::super) fn read_body(
        &mut self,
        stream: &mut TcpStream,
        header: FrameHeader,
    ) -> exn::Result<WireMessage, DistributedError> {
        self.read_body_in(stream, header, None)
    }

    pub(in super::super) fn read_body_in(
        &mut self,
        stream: &mut TcpStream,
        header: FrameHeader,
        receive_pool: Option<&Arc<crate::MemoryPool>>,
    ) -> exn::Result<WireMessage, DistributedError> {
        let FrameHeader { len, tag, deadline } = header;
        let pool = receive_pool
            .cloned()
            .unwrap_or_else(|| crate::ExecGlobalContext::current().receive_pool());
        let mut charge = crate::MemoryReservation::new(Some(pool), "TCP receive");
        if let Err(error) = charge.try_resize(len) {
            // Small control messages must still run when data has filled the pool.
            if len <= MAX_SPLIT_FRAME_BYTES && !is_bulk_tag(tag) {
                let mut scratch = [0; MAX_SPLIT_FRAME_BYTES];
                scratch[0] = tag;
                self.read_exact_before(stream, &mut scratch[1..len], deadline)
                    .map_err(|e| link_error("TCP read payload error", e))?;
                return WireMessage::decode(&scratch[..len]);
            }
            self.discard_frame_body(stream, header)
                .map_err(|e| link_error("TCP read payload error", e))?;
            return Err(DistributedError::from_exec(error));
        }
        self.read_admitted_body(stream, header, charge)
    }

    pub(super) fn read_admitted_body(
        &mut self,
        stream: &mut TcpStream,
        header: FrameHeader,
        charge: crate::MemoryReservation,
    ) -> exn::Result<WireMessage, DistributedError> {
        let FrameHeader { len, tag, deadline } = header;
        let receive = || {
            let mut bytes = vec![0; len];
            bytes[0] = tag;
            self.read_exact_progressing(stream, &mut bytes[1..], deadline, TRANSFER_IDLE_TIMEOUT)
                .map_err(|e| link_error("TCP read payload error", e))?;
            Ok(bytes)
        };
        let bytes = with_scheduled_transfer(Some(tag), len, Direction::Receive, deadline, receive)?;
        WireMessage::decode_owned(ReceivedFrame {
            bytes,
            _charge: charge,
        })
    }

    pub(in super::super) fn read_frame_bounded(
        &mut self,
        stream: &mut TcpStream,
        max_bytes: usize,
        timeout: Duration,
    ) -> exn::Result<WireMessage, DistributedError> {
        self.read_frame_bounded_in(stream, max_bytes, timeout, None)
    }

    pub(in super::super) fn read_frame_bounded_in(
        &mut self,
        stream: &mut TcpStream,
        max_bytes: usize,
        timeout: Duration,
        receive_pool: Option<&Arc<crate::MemoryPool>>,
    ) -> exn::Result<WireMessage, DistributedError> {
        let frame = self.read_header(stream, max_bytes, timeout)?;
        self.read_body_in(stream, frame, receive_pool)
    }

    fn write_committed_chunks_vectored(
        &mut self,
        stream: &mut TcpStream,
        chunks: &[ChunkPayload],
        deadline: Instant,
    ) -> exn::Result<(usize, usize), DistributedError> {
        let mut payload_bytes = 0usize;
        let mut frame_len = 1usize + 4usize; // tag + count
        let mut chunk_lens = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            let len = chunk.len();
            payload_bytes = payload_bytes.saturating_add(len);
            frame_len = frame_len.saturating_add(4).saturating_add(len);
            chunk_lens.push((len as u32).to_le_bytes());
        }
        if frame_len > MAX_FRAME_BYTES {
            exn::bail!(DistributedError::transport(format!(
                "TCP frame exceeds {MAX_FRAME_BYTES} bytes"
            )));
        }
        let mut header = [0u8; 9];
        header[0..4].copy_from_slice(&(frame_len as u32).to_le_bytes());
        header[4] = WireMessage::COMMITTED_CHUNKS_TAG;
        header[5..9].copy_from_slice(&(chunks.len() as u32).to_le_bytes());
        let mut slices: Vec<&[u8]> = Vec::with_capacity(1 + chunks.len() * 2);
        slices.push(&header);
        for (len_bytes, chunk) in chunk_lens.iter().zip(chunks.iter()) {
            slices.push(len_bytes);
            if !chunk.is_empty() {
                slices.push(chunk);
            }
        }
        let tag = Some(WireMessage::COMMITTED_CHUNKS_TAG);
        with_scheduled_write(tag, frame_len, deadline, || {
            self.write_slices_before(stream, &mut slices, deadline)
                .map_err(|e| link_error("TCP write payload error", e))
        })?;
        Ok((payload_bytes, 4 + frame_len))
    }

    fn write_payload_parts(
        &mut self,
        stream: &mut TcpStream,
        prefix: &[u8],
        body: &[u8],
        deadline: Instant,
    ) -> exn::Result<(), DistributedError> {
        let length = payload_length(prefix, body)?;
        with_scheduled_write(prefix.first().copied(), length, deadline, || {
            self.write_admitted_payload_parts(stream, prefix, body, &mut false, deadline)
        })
    }

    /// Writes a frame whose transfer admission the caller holds. `disconnected_before_write`
    /// tells whether the peer had closed the socket before any byte was written.
    pub(super) fn write_admitted_payload_parts(
        &mut self,
        stream: &mut TcpStream,
        prefix: &[u8],
        body: &[u8],
        disconnected_before_write: &mut bool,
        deadline: Instant,
    ) -> exn::Result<(), DistributedError> {
        let length = payload_length(prefix, body)?;
        let len = (length as u32).to_le_bytes();
        let mut slices: [&[u8]; 3] = [&len, prefix, body];
        self.write_slices_before(stream, &mut slices, deadline)
            .map_err(|e| {
                *disconnected_before_write = slices[0].len() == len.len()
                    && matches!(
                        e.kind(),
                        io::ErrorKind::BrokenPipe
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::ConnectionAborted
                            | io::ErrorKind::NotConnected
                            | io::ErrorKind::WriteZero
                    );
                link_error("TCP write payload error", e)
            })
    }

    fn write_fetch_reply_vectored(
        &mut self,
        stream: &mut TcpStream,
        resp: &crate::distributed::partition_store::FetchChunkResponse,
        deadline: Instant,
    ) -> exn::Result<(), DistributedError> {
        let mut frame_len = 1usize + 8usize + 1usize + 4usize; // tag + next_offset + status + count
        let mut chunk_lens = Vec::with_capacity(resp.chunks.len());
        for chunk in &resp.chunks {
            let len = chunk.len();
            frame_len = frame_len.saturating_add(4).saturating_add(len);
            chunk_lens.push((len as u32).to_le_bytes());
        }
        if frame_len > MAX_FRAME_BYTES {
            exn::bail!(DistributedError::transport(format!(
                "TCP frame exceeds {MAX_FRAME_BYTES} bytes"
            )));
        }
        let mut header = [0u8; 18];
        header[0..4].copy_from_slice(&(frame_len as u32).to_le_bytes());
        header[4] = WireMessage::FETCH_SHUFFLE_CHUNK_REPLY_TAG;
        header[5..13].copy_from_slice(&resp.next_offset.to_le_bytes());
        header[13] = resp.status.to_wire();
        header[14..18].copy_from_slice(&(resp.chunks.len() as u32).to_le_bytes());
        let mut slices: Vec<&[u8]> = Vec::with_capacity(1 + resp.chunks.len() * 2);
        slices.push(&header);
        for (len_bytes, chunk) in chunk_lens.iter().zip(resp.chunks.iter()) {
            slices.push(len_bytes);
            if !chunk.is_empty() {
                slices.push(chunk);
            }
        }
        let tag = Some(WireMessage::FETCH_SHUFFLE_CHUNK_REPLY_TAG);
        with_scheduled_write(tag, frame_len, deadline, || {
            self.write_slices_before(stream, &mut slices, deadline)
                .map_err(|e| link_error("TCP write payload error", e))
        })
    }

    /// Writes `msg` within the frame timeout of its tag, capped by the query deadline.
    pub(in super::super) fn write_frame(
        &mut self,
        stream: &mut TcpStream,
        msg: &WireMessage,
    ) -> exn::Result<(), DistributedError> {
        self.write_frame_within(stream, msg, None)
    }

    /// Writes `msg`, including its transfer admission, before `deadline`.
    pub(in super::super) fn write_frame_before(
        &mut self,
        stream: &mut TcpStream,
        msg: &WireMessage,
        deadline: Instant,
    ) -> exn::Result<(), DistributedError> {
        self.write_frame_within(stream, msg, Some(deadline))
    }

    fn write_frame_within(
        &mut self,
        stream: &mut TcpStream,
        msg: &WireMessage,
        deadline: Option<Instant>,
    ) -> exn::Result<(), DistributedError> {
        use crate::metrics::shuffle::ShuffleMetric as M;
        use crate::metrics::shuffle::{self};
        if let WireMessage::FetchShuffleChunkReply { resp } = msg {
            let deadline = match deadline {
                Some(deadline) => deadline,
                None => deadline_after(TRANSFER_TIMEOUT)?,
            };
            return self.write_fetch_reply_vectored(stream, resp, deadline);
        }
        if let WireMessage::CommittedChunks {
            chunks,
            send_profile,
        } = msg
        {
            let peer = send_profile.as_ref();
            let start = peer.and_then(|_| shuffle::cpu_now());
            let deadline = match deadline {
                Some(deadline) => deadline,
                None => deadline_after(TRANSFER_TIMEOUT)?,
            };
            let (payload_bytes, wire_bytes) =
                self.write_committed_chunks_vectored(stream, chunks, deadline)?;
            if let Some(peer) = peer {
                shuffle::record(
                    peer,
                    &[
                        (M::SentFrames, chunks.len() as u64),
                        (M::SentBytes, payload_bytes as u64),
                        (M::SentWireBytes, wire_bytes as u64),
                        shuffle::cpu_delta(M::PullSendCpuNs, start),
                    ],
                );
            }
            return Ok(());
        }
        let peer = match msg {
            WireMessage::CommittedChunk { bytes } => bytes.send_profile.as_ref(),
            _ => None,
        };
        let start = peer.and_then(|_| shuffle::cpu_now());
        let (prefix, body) = msg.payload_parts();
        let deadline = match deadline {
            Some(deadline) => deadline,
            None => deadline_after(frame_timeout(prefix.first().copied()))?,
        };
        self.write_payload_parts(stream, &prefix, body, deadline)?;
        if let Some(peer) = peer {
            shuffle::record(
                peer,
                &[
                    (M::SentFrames, 1),
                    (M::SentBytes, body.len() as u64),
                    (M::SentWireBytes, (4 + prefix.len() + body.len()) as u64),
                    shuffle::cpu_delta(M::PullSendCpuNs, start),
                ],
            );
        }
        Ok(())
    }
}

/// The length of a frame of `prefix` and `body`, which must fit [`MAX_FRAME_BYTES`].
pub(super) fn payload_length(prefix: &[u8], body: &[u8]) -> exn::Result<usize, DistributedError> {
    let length = prefix.len().saturating_add(body.len());
    if length > MAX_FRAME_BYTES {
        exn::bail!(DistributedError::transport(format!(
            "TCP frame exceeds {MAX_FRAME_BYTES} bytes"
        )));
    }
    Ok(length)
}

pub fn write_frame(stream: &mut TcpStream, msg: &WireMessage) -> exn::Result<(), DistributedError> {
    TimeoutCache::default().write_frame(stream, msg)
}

/// Admits and runs a bulk write before `deadline`, which bounds both the wait for
/// admission and the write.
pub(in super::super) fn with_scheduled_write<T>(
    tag: Option<u8>,
    bytes: usize,
    deadline: Instant,
    write: impl FnOnce() -> exn::Result<T, DistributedError>,
) -> exn::Result<T, DistributedError> {
    with_scheduled_transfer(tag, bytes, Direction::Send, deadline, write)
}

pub(super) fn is_bulk_tag(tag: u8) -> bool {
    matches!(
        tag,
        WireMessage::PUSH_SHUFFLE_CHUNK_TAG
            | WireMessage::RESTORE_EXCHANGE_CHUNKS_TAG
            | WireMessage::CREDITED_CHUNK_TAG
            | WireMessage::COMMITTED_CHUNK_TAG
            | WireMessage::COMMITTED_CHUNKS_TAG
            | WireMessage::RESULT_BATCH_TAG
    )
}

/// Shuffle data frames, whose bodies may be produced from or admitted behind spill files.
/// Other frames keep the deadline their caller chose.
pub(super) fn is_shuffle_transfer_tag(tag: u8) -> bool {
    is_bulk_tag(tag) && tag != WireMessage::RESULT_BATCH_TAG
}

#[derive(Clone, Copy)]
pub(super) enum Direction {
    Send,
    Receive,
}

/// Admits a bulk transfer in its direction's queue, then runs it. One absolute `deadline`
/// bounds the admission wait and the transfer. Receive admission is independent, so a
/// worker can drain incoming data while every outbound transfer is busy.
pub(super) fn with_scheduled_transfer<T>(
    tag: Option<u8>,
    bytes: usize,
    direction: Direction,
    deadline: Instant,
    transfer: impl FnOnce() -> exn::Result<T, DistributedError>,
) -> exn::Result<T, DistributedError> {
    if !tag.is_some_and(is_bulk_tag) {
        return transfer();
    }
    let host = goose_vector::io_scheduler::HostIoScheduler::current();
    let queue = match direction {
        Direction::Send => &host.network,
        Direction::Receive => &host.network_receive,
    };
    let remaining =
        time_remaining(deadline).map_err(|e| link_error("TCP transfer admission", e))?;
    let millis = u64::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
    let admission = goose_vector::QueryDeadline::after_ms(Some(millis));
    let tenant = goose_ir::TenantTag::current();
    let permit = if interruptible() {
        queue.acquire_blocking_interruptible(
            &tenant,
            bytes as u64,
            admission,
            INTERRUPT_POLL,
            interrupted,
        )
    } else {
        queue.acquire_blocking(&tenant, bytes as u64, admission)
    };
    let _transfer = permit.map_err(|_| {
        link_error(
            "TCP transfer admission timed out",
            io::Error::from(io::ErrorKind::TimedOut),
        )
    })?;
    transfer()
}

pub fn read_frame(stream: &mut TcpStream) -> exn::Result<WireMessage, DistributedError> {
    read_frame_bounded(stream, MAX_FRAME_BYTES, FRAME_TIMEOUT)
}

pub(crate) fn read_frame_bounded(
    stream: &mut TcpStream,
    max_bytes: usize,
    timeout: Duration,
) -> exn::Result<WireMessage, DistributedError> {
    TimeoutCache::default().read_frame_bounded(stream, max_bytes, timeout)
}

#[derive(Clone, Copy)]
pub(in super::super) struct FrameHeader {
    pub(in super::super) len: usize,
    pub(in super::super) tag: u8,
    pub(in super::super) deadline: Instant,
}

impl FrameHeader {
    /// Sets the deadline of a shuffle transfer frame to [`TRANSFER_TIMEOUT`] from now, capped
    /// by the query deadline, whatever budget read the header. That deadline bounds the rest
    /// of the request: queueing, admission, reading the body, handling and replying. Call it
    /// only where a shuffle transfer is expected; other frames keep their deadline.
    pub(in super::super) fn with_transfer_deadline(
        mut self,
    ) -> exn::Result<Self, DistributedError> {
        if is_shuffle_transfer_tag(self.tag) {
            self.deadline = deadline_after(TRANSFER_TIMEOUT)?;
        }
        Ok(self)
    }
}

pub(super) struct ReceivedFrame {
    bytes: Vec<u8>,
    _charge: crate::MemoryReservation,
}

impl AsRef<[u8]> for ReceivedFrame {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Reads the rest of a pushed or restored chunk frame after its job ID, straight into each
/// chunk's own buffer: no frame-sized buffer is allocated and no chunk is copied. One charge
/// covers the body while it is read. A combined restore may exceed the receive pool even when
/// its individual chunks fit; it is consumed and refused with `None`.
pub(super) fn read_transfer_request(
    stream: &mut TcpStream,
    timeouts: &mut TimeoutCache,
    header: FrameHeader,
    job_id: u64,
) -> exn::Result<Option<WireMessage>, DistributedError> {
    let corrupt = |message: &str| Exn::new(DistributedError::data_corruption(message));
    let restore = match header.tag {
        WireMessage::PUSH_SHUFFLE_CHUNK_TAG => false,
        WireMessage::RESTORE_EXCHANGE_CHUNKS_TAG => true,
        _ => return Err(corrupt("Unexpected shuffle transfer frame")),
    };
    if restore && header.len > WireMessage::MAX_RESTORE_BYTES {
        return Err(corrupt("Oversized exchange restore batch"));
    }
    // The tag and the job ID are read already.
    let body = header
        .len
        .checked_sub(9)
        .ok_or_else(|| corrupt("Truncated shuffle transfer header"))?;
    let pool = crate::ExecGlobalContext::current().receive_pool();
    let mut charge = crate::MemoryReservation::new(Some(pool), "TCP receive");
    if let Err(error) = charge.try_resize(body) {
        let mut scratch = [0; MAX_SPLIT_FRAME_BYTES];
        let mut left = body;
        while left > 0 {
            let n = left.min(scratch.len());
            timeouts
                .read_exact_before(stream, &mut scratch[..n], header.deadline)
                .map_err(|e| link_error("TCP read payload error", e))?;
            left -= n;
        }
        return if restore {
            Ok(None)
        } else {
            Err(DistributedError::from_exec(error))
        };
    }
    let receive = || {
        let mut left = body;
        let mut read = |buf: &mut [u8]| -> exn::Result<(), DistributedError> {
            if buf.len() > left {
                exn::bail!(DistributedError::data_corruption(
                    "Shuffle transfer exceeds its frame"
                ));
            }
            timeouts
                .read_exact_progressing(stream, buf, header.deadline, TRANSFER_IDLE_TIMEOUT)
                .map_err(|e| link_error("TCP read payload error", e))?;
            left -= buf.len();
            Ok(())
        };
        let chunk = |read: &mut dyn FnMut(&mut [u8]) -> exn::Result<(), DistributedError>| {
            let mut head = [0u8; 6];
            read(&mut head)?;
            let bucket = u16::from_le_bytes([head[0], head[1]]);
            let len = u32::from_le_bytes([head[2], head[3], head[4], head[5]]) as usize;
            let mut bytes = vec![0; len.min(header.len)];
            if bytes.len() != len {
                exn::bail!(DistributedError::data_corruption(
                    "Shuffle chunk exceeds its frame"
                ));
            }
            read(&mut bytes)?;
            Ok::<_, Exn<DistributedError>>((bucket, bytes))
        };
        let mut exchange = [0u8; 8];
        read(&mut exchange)?;
        let exchange_id = u64::from_le_bytes(exchange);
        let message = if restore {
            let mut count = [0u8; 4];
            read(&mut count)?;
            let count = u32::from_le_bytes(count) as usize;
            if count > WireMessage::MAX_RESTORE_CHUNKS {
                exn::bail!(DistributedError::data_corruption(
                    "Oversized exchange restore batch"
                ));
            }
            let mut chunks = Vec::with_capacity(count);
            for _ in 0..count {
                chunks.push(chunk(&mut read)?);
            }
            WireMessage::RestoreExchangeChunks {
                job_id,
                exchange_id,
                chunks,
            }
        } else {
            let (bucket_id, chunk_bytes) = chunk(&mut read)?;
            WireMessage::PushShuffleChunk {
                job_id,
                exchange_id,
                bucket_id,
                chunk_bytes,
            }
        };
        if left != 0 {
            exn::bail!(DistributedError::data_corruption(
                "Trailing bytes in shuffle transfer"
            ));
        }
        Ok(Some(message))
    };
    let message = with_scheduled_transfer(
        Some(header.tag),
        header.len,
        Direction::Receive,
        header.deadline,
        receive,
    );
    drop(charge);
    message
}

pub(in super::super) fn connect(addr: &str) -> io::Result<TcpStream> {
    connect_before(addr, Instant::now() + CONNECT_TIMEOUT)
}

/// Connects within [`CONNECT_TIMEOUT`], `deadline` and the query deadline, whichever ends
/// first. Resolving a host name and, under an [`InterruptScope`], connecting run on a helper
/// thread, so both end at the deadline or an interrupt even when the system call does not.
pub(in super::super) fn connect_before(addr: &str, deadline: Instant) -> io::Result<TcpStream> {
    let deadline = deadline.min(Instant::now() + CONNECT_TIMEOUT);
    time_remaining(deadline)?;
    let addresses: Vec<std::net::SocketAddr> = match addr.parse() {
        Ok(address) => vec![address],
        Err(_) => {
            let host = addr.to_owned();
            run_abandonable(deadline, move || {
                host.to_socket_addrs().map(Iterator::collect)
            })?
        }
    };
    let mut last_error = None;
    for address in addresses {
        let timeout = time_remaining(deadline)?;
        let connected = if interruptible() {
            run_abandonable(deadline, move || {
                TcpStream::connect_timeout(&address, timeout)
            })
        } else {
            TcpStream::connect_timeout(&address, timeout)
        };
        match connected {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                return Ok(stream);
            }
            // The deadline or an interrupt ends every remaining attempt too.
            Err(e) if time_remaining(deadline).is_err() => return Err(e),
            Err(e) => last_error = Some(e),
        }
    }
    Err(last_error
        .unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no resolved address")))
}

/// Runs the blocking `op` on a helper thread and waits for it until `deadline`, waking every
/// [`INTERRUPT_POLL`] under an [`InterruptScope`]. A caller that stops waiting abandons `op`,
/// which finishes on its own and drops its result.
pub(super) fn run_abandonable<T: Send + 'static>(
    deadline: Instant,
    op: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("goose-connect".into())
        .spawn(move || {
            let _ = tx.send(op());
        })?;
    loop {
        let remaining = time_remaining(deadline)?;
        match rx.recv_timeout(wait_slice(remaining)) {
            Ok(result) => return result,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                return Err(io::Error::other(
                    "Connection attempt ended without a result",
                ));
            }
        }
    }
}
