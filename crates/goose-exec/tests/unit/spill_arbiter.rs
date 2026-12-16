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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_exec::error::ExecError;
use goose_exec::test_utils::spill_arbiter::*;
use goose_ir::ErrorCode;

struct Victim {
    held: usize,
    written: u64,
    growth: usize,
    fail_after_write: bool,
    calls: AtomicUsize,
}

impl Victim {
    fn new(held: usize, written: u64) -> Self {
        Self {
            held,
            written,
            growth: 0,
            fail_after_write: false,
            calls: 0.into(),
        }
    }
}

impl SpillConsumer for Victim {
    fn reclaimable_bytes(&self) -> usize {
        self.held
    }

    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        work.record(self.written, 0, self.growth)?;
        if self.fail_after_write {
            exn::bail!(ExecError::memory_limit_exceeded(
                "could not encode second partial group"
            ));
        }
        Ok(self.held)
    }
}

fn denied() -> exn::Result<(), ExecError> {
    exn::bail!(ExecError::memory_limit_exceeded("blocked frame admission"))
}

#[test]
fn partial_spill_failure_is_terminal_even_for_memory_errors() {
    let arbiter = Arc::new(SpillArbiter::new(4096));
    let first = Arc::new(Victim {
        fail_after_write: true,
        ..Victim::new(1024, 80)
    });
    let second = Arc::new(Victim::new(1024, 40));
    let _first = arbiter.register(&first);
    let _second = arbiter.register(&second);
    let err = arbiter.retry(denied, || Ok(())).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert!(err.to_string().contains("second partial group"));
    assert_eq!(arbiter.arbitration.lock().written, 80);
    assert_eq!(first.calls.load(Ordering::SeqCst), 1);
    assert_eq!(second.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn registered_empty_and_cancelled_consumers_are_not_spilled() {
    let arbiter = Arc::new(SpillArbiter::new(4096));
    let empty = Arc::new(Victim::new(0, 5));
    let _empty = arbiter.register(&empty);
    assert_eq!(
        arbiter.retry(denied, || Ok(())).unwrap_err().code,
        ErrorCode::MemoryLimitExceeded
    );
    let live = Arc::new(Victim::new(64, 50));
    let _live = arbiter.register(&live);
    let result = arbiter.retry(denied, || {
        Err(exn::Exn::new(ExecError::cancelled("cancel")))
    });
    assert_eq!(result.unwrap_err().code, ErrorCode::Cancelled);
    assert_eq!(arbiter.arbitration.lock().stalled_attempts, 0);
}

/// Admit one replay frame per spill of `victim`, stopping at the first error.
fn replay_frames(arbiter: &SpillArbiter, victim: &Victim, frames: usize) -> Option<String> {
    (0..frames).find_map(|frame| {
        arbiter
            .retry(
                || {
                    if victim.calls.load(Ordering::SeqCst) > frame {
                        Ok(())
                    } else {
                        denied()
                    }
                },
                || Ok(()),
            )
            .err()
            .map(|error| error.to_string())
    })
}

#[test]
fn productive_evictions_stream_beyond_the_byte_budget() {
    // Each eviction writes one byte and returns 64: far more than the budget
    // passes through disk, but every write was repaid by released memory.
    let arbiter = Arc::new(SpillArbiter::new(80));
    let victim = Arc::new(Victim::new(64, 1));
    let _registration = arbiter.register(&victim);
    assert_eq!(replay_frames(&arbiter, &victim, 800), None);
    let usage = arbiter.arbitration.lock();
    assert_eq!((usage.stalled_attempts, usage.written), (0, 0));
}

#[test]
fn forced_io_is_bounded_across_distinct_replay_frames() {
    // Each eviction writes 30 bytes to release one: the excess accumulates.
    let arbiter = Arc::new(SpillArbiter::new(80));
    let victim = Arc::new(Victim::new(1, 30));
    let _registration = arbiter.register(&victim);
    let error = replay_frames(&arbiter, &victim, 80).expect("thrashing must exhaust the budget");
    assert!(error.contains("forced spill"), "{error}");
    assert!(victim.calls.load(Ordering::SeqCst) <= 3);
    assert_eq!(arbiter.arbitration.lock().stalled_attempts, 0);

    // Writer growth that retains the released charge is not progress either.
    let arbiter = Arc::new(SpillArbiter::new(80));
    let victim = Arc::new(Victim {
        growth: 64,
        ..Victim::new(64, 30)
    });
    let _registration = arbiter.register(&victim);
    let error = replay_frames(&arbiter, &victim, 80).expect("retained writes must count");
    assert!(error.contains("forced spill"), "{error}");
}

#[test]
fn writer_growth_does_not_prevent_retrying_a_frame_or_other_victims() {
    let arbiter = Arc::new(SpillArbiter::new(4096));
    let first = Arc::new(Victim {
        growth: 1024,
        ..Victim::new(900, 2)
    });
    let second = Arc::new(Victim::new(100, 1));
    let _first = arbiter.register(&first);
    let _second = arbiter.register(&second);
    arbiter
        .retry(
            || {
                if second.calls.load(Ordering::SeqCst) > 0 {
                    Ok(())
                } else {
                    denied()
                }
            },
            || Ok(()),
        )
        .unwrap();
    assert_eq!(first.calls.load(Ordering::SeqCst), 1);
    assert_eq!(second.calls.load(Ordering::SeqCst), 1);

    let zero = Arc::new(SpillArbiter::new(4096));
    let _registered = zero.register(&first);
    for _ in 0..MAX_STALLED_SPILLS {
        assert!(zero.retry(denied, || Ok(())).is_err());
    }
    assert!(
        zero.retry(denied, || Ok(()))
            .unwrap_err()
            .to_string()
            .contains("stalled attempts")
    );
}
