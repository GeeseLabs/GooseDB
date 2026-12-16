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
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_common::runtime::*;

fn run(seed: u64) -> (u64, Vec<u64>) {
    let runtime = SimRuntime::new(SimConfig::new(seed).fault(FaultPoint::Named("disk"), 250_000));
    let order = Arc::new(Mutex::new(Vec::new()));
    for i in 0..8 {
        let delay = runtime.below(EntropyDomain::Workload, 1_000);
        let order = order.clone();
        runtime.schedule_after(
            delay,
            SimEvent::new(EventKind::Workload, "test", i),
            move |rt| {
                order.lock().unwrap().push(i);
                if rt.inject(FaultPoint::Named("disk")).unwrap() {
                    order.lock().unwrap().push(100 + i);
                }
            },
        );
    }
    runtime.run_until_idle().unwrap();
    let order = order.lock().unwrap().clone();
    (runtime.trace_digest(), order)
}

#[test]
fn same_seed_replays_the_same_trace() {
    assert_eq!(run(7), run(7));
    assert_ne!(run(7).0, run(8).0);
}

#[test]
fn events_fire_in_deadline_order_across_a_day_without_sleeping() {
    const HOUR: u64 = 3_600_000_000_000;
    let runtime = SimRuntime::from_seed(1);
    let fired = Arc::new(Mutex::new(Vec::new()));
    for (at, tag) in [(24 * HOUR, 3), (HOUR, 1), (HOUR, 2), (0, 0)] {
        let fired = fired.clone();
        runtime.schedule_at(at, SimEvent::new(EventKind::Timer, "t", tag), move |rt| {
            fired.lock().unwrap().push((rt.now_ns(), tag));
        });
    }
    let cancelled = runtime.schedule_at(2 * HOUR, SimEvent::new(EventKind::Timer, "x", 9), |_| {
        unreachable!("cancelled timers never run")
    });
    assert!(runtime.cancel(cancelled));
    assert_eq!(runtime.run_until_idle().unwrap(), 4);
    assert_eq!(
        *fired.lock().unwrap(),
        [(0, 0), (HOUR, 1), (HOUR, 2), (24 * HOUR, 3)]
    );
    assert_eq!(runtime.now_ns(), 24 * HOUR);
}

#[test]
fn event_budget_reports_a_livelock_with_replay_details() {
    let runtime = SimRuntime::new(SimConfig::new(5).max_events(3));
    let counter = Arc::new(AtomicU64::new(0));
    fn reschedule(rt: &SimRuntime, counter: Arc<AtomicU64>) {
        counter.fetch_add(1, Ordering::Relaxed);
        rt.schedule_after(10, SimEvent::new(EventKind::Timer, "spin", 0), move |rt| {
            reschedule(rt, counter)
        });
    }
    reschedule(&runtime, counter.clone());
    let failure = runtime.run_until_idle().unwrap_err();
    assert_eq!(failure.kind, FailureKind::Livelock);
    assert_eq!(failure.seed, 5);
    assert_eq!(failure.virtual_ns, 40);
    assert_eq!(
        failure.event,
        Some(SimEvent::new(EventKind::Timer, "spin", 0))
    );
    assert_eq!(runtime.failure(), Some(*failure));
}

#[test]
fn an_exhausted_budget_in_a_fault_decision_fails_the_run() {
    let runtime = SimRuntime::new(
        SimConfig::new(6)
            .max_events(2)
            .fault(FaultPoint::Named("always"), 1_000_000),
    );
    runtime.schedule_at(5, SimEvent::new(EventKind::Workload, "probe", 0), |rt| {
        assert_eq!(rt.inject(FaultPoint::Named("always")), Ok(true));
        // The third event exceeds the budget; the caller here ignores the error.
        let _ = rt.inject(FaultPoint::Named("always"));
    });
    let failure = runtime.run_until_idle().unwrap_err();
    assert_eq!(failure.kind, FailureKind::Livelock);
    assert_eq!(failure.fault, Some("always"));
    assert_eq!(
        runtime.run_due_events().unwrap_err().kind,
        FailureKind::Livelock
    );
    assert_eq!(runtime.inject(FaultPoint::Named("absent")), Ok(false));
}

/// Calls back into the runtime when dropped, as a captured guard might.
struct Reenter {
    runtime: std::sync::Weak<SimRuntime>,
    other: Option<TimerId>,
    dropped: Arc<AtomicU64>,
}

impl Drop for Reenter {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.upgrade() {
            if let Some(other) = self.other {
                runtime.cancel(other);
            }
            let _ = runtime.record(SimEvent::new(EventKind::Workload, "drop", 0));
            runtime.schedule_after(1, SimEvent::new(EventKind::Timer, "drop", 1), |_| {});
        }
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn dropping_a_cancelled_or_failed_action_may_call_back_into_the_runtime() {
    let dropped = Arc::new(AtomicU64::new(0));
    let runtime = SimRuntime::from_seed(4);
    let other = runtime.schedule_at(50, SimEvent::new(EventKind::Timer, "other", 0), |_| {});
    let guard = Reenter {
        runtime: Arc::downgrade(&runtime),
        other: Some(other),
        dropped: dropped.clone(),
    };
    let cancelled = runtime.schedule_at(10, SimEvent::new(EventKind::Timer, "x", 0), move |_| {
        drop(guard);
    });
    assert!(runtime.cancel(cancelled));
    assert_eq!(dropped.load(Ordering::Relaxed), 1);
    assert!(
        !runtime.cancel(other),
        "the guard cancelled it while dropping"
    );

    // An event over budget is dropped without running, after the lock is released.
    let runtime = SimRuntime::new(SimConfig::new(4).max_events(0));
    let guard = Reenter {
        runtime: Arc::downgrade(&runtime),
        other: None,
        dropped: dropped.clone(),
    };
    runtime.schedule_at(20, SimEvent::new(EventKind::Timer, "y", 0), move |_| {
        drop(guard);
        unreachable!("an event over budget never runs");
    });
    let failure = runtime.run_until_idle().unwrap_err();
    assert_eq!(failure.kind, FailureKind::Livelock);
    assert_eq!(dropped.load(Ordering::Relaxed), 2);
}

#[test]
fn clearing_pending_timers_drops_actions_outside_the_lock() {
    let dropped = Arc::new(AtomicU64::new(0));
    let runtime = SimRuntime::from_seed(8);
    for at in [30, 10] {
        let guard = Reenter {
            runtime: Arc::downgrade(&runtime),
            other: None,
            dropped: dropped.clone(),
        };
        // A strong capture forms the cycle that clearing must break.
        let captured = runtime.clone();
        runtime.schedule_at(at, SimEvent::new(EventKind::Timer, "held", at), move |_| {
            drop((guard, captured));
            unreachable!("cleared timers never run");
        });
    }
    assert_eq!(runtime.pending_events(), 2);
    assert_eq!(Arc::strong_count(&runtime), 3);
    let digest = runtime.trace_digest();
    // Each guard calls back into the runtime while dropping, which would deadlock
    // if the lock were held, and schedules one more event that is cleared too.
    assert_eq!(runtime.clear_pending_timers(), 4);
    assert_eq!(dropped.load(Ordering::Relaxed), 2);
    assert_eq!(runtime.pending_events(), 0);
    assert_eq!(Arc::strong_count(&runtime), 1);
    assert_ne!(runtime.trace_digest(), digest, "the guards recorded events");
    assert_eq!(runtime.clear_pending_timers(), 0);
    assert_eq!(runtime.run_until_idle(), Ok(0));
}

/// Schedules another event each time it is dropped, forever.
struct Rearm(std::sync::Weak<SimRuntime>);

impl Drop for Rearm {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.upgrade() {
            let next = Rearm(Arc::downgrade(&runtime));
            runtime.schedule_after(1, SimEvent::new(EventKind::Timer, "rearm", 0), move |_| {
                drop(next)
            });
        }
    }
}

#[test]
fn clearing_bounds_drops_that_keep_rearming() {
    let runtime = SimRuntime::from_seed(9);
    let first = Rearm(Arc::downgrade(&runtime));
    runtime.schedule_at(5, SimEvent::new(EventKind::Timer, "rearm", 0), move |_| {
        drop(first)
    });
    assert_eq!(runtime.clear_pending_timers(), 16);
    let failure = runtime.failure().expect("rearming fails the run");
    assert_eq!(failure.kind, FailureKind::Livelock);
    assert!(failure.invariant.contains("kept scheduling"), "{failure}");
    assert_eq!(runtime.pending_events(), 1);
}

#[test]
fn delivered_events_count_across_every_caller() {
    let runtime = SimRuntime::from_seed(10);
    assert_eq!(runtime.events_delivered(), 0);
    for at in [1, 2, 3] {
        runtime.schedule_at(at, SimEvent::new(EventKind::Timer, "t", at), |_| {});
    }
    let cancelled = runtime.schedule_at(4, SimEvent::new(EventKind::Timer, "t", 4), |_| {});
    runtime.cancel(cancelled);
    runtime.advance_to(2);
    assert_eq!(runtime.run_due_events(), Ok(2));
    assert_eq!(runtime.events_delivered(), 2);
    assert_eq!(runtime.run_until_idle(), Ok(1));
    assert_eq!(runtime.events_delivered(), 3);
}

#[test]
fn a_directly_built_configuration_is_normalized() {
    let mut config = SimConfig::new(11);
    config.quantum_units = (9, 3);
    config.unit_ns = 0;
    let runtime = SimRuntime::new(config);
    assert_eq!(runtime.config().quantum_units, (9, 9));
    assert_eq!(runtime.unit_ns(), 1);
    assert_eq!(runtime.quantum_units(), 9);
    let mut config = SimConfig::new(11);
    config.quantum_units = (0, 0);
    assert_eq!(SimRuntime::new(config).config().quantum_units, (1, 1));
}

#[test]
fn sequences_count_independently_per_domain() {
    let runtime = SimRuntime::from_seed(2);
    assert_eq!(runtime.next_sequence(EntropyDomain::Ids), 1);
    assert_eq!(runtime.next_sequence(EntropyDomain::Scheduler), 1);
    assert_eq!(runtime.next_sequence(EntropyDomain::Scheduler), 2);
    assert_eq!(runtime.next_sequence(EntropyDomain::Ids), 2);
}
