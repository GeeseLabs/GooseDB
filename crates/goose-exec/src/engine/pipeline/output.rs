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

//! Schedule work exposed by an output boundary. Only the adapters at the bottom
//! know how to pull a batch or close a writer. The scheduler owns concurrency,
//! cancellation between units, credit checkpoints and phase accounting.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_common::GlobalContext;
use parking_lot::Mutex;

use crate::distributed::shuffle::StreamingShuffle;
use crate::engine::ExecutionContext;
use crate::engine::ProfileStart;
use crate::engine::steps::DriverSink;
use crate::error::ExecError;
use crate::metrics::OutputSchedule;
use crate::pool::credit;
use crate::spill_buffer::BatchStream;

struct Admission {
    requested: usize,
    units: usize,
    finish_only: bool,
    ordered: bool,
    concurrent: bool,
    capacity: usize,
}

impl Admission {
    fn schedule(&self) -> OutputSchedule {
        let wanted = self.requested.min(self.units).max(1);
        let lanes = if self.ordered || !self.concurrent {
            1
        } else {
            wanted.min(self.capacity.max(1))
        };
        OutputSchedule {
            runs: 1,
            finish_only_runs: u64::from(self.finish_only),
            requested: self.requested.max(1) as u64,
            admitted: lanes as u64,
            ordered_runs: u64::from(self.ordered && wanted > 1),
            exchange_limited_runs: u64::from(!self.ordered && !self.concurrent && wanted > 1),
            memory_limited_runs: u64::from(!self.ordered && self.concurrent && lanes < wanted),
            ..Default::default()
        }
    }
}

#[derive(Default)]
struct DriverStats {
    batches: u64,
    finishes: u64,
    finish_wall_ns: u64,
    finish_cpu_ns: u64,
    cpu_ns: Option<u64>,
}

impl DriverStats {
    fn finish(
        &mut self,
        close: impl FnOnce() -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let host = GlobalContext::current();
        let cpu = host.thread_cpu_time_ns();
        let start = ProfileStart::now();
        close()?;
        self.finishes += 1;
        self.finish_wall_ns += start.elapsed_ns();
        match cpu.and_then(|v| host.thread_cpu_time_ns()?.checked_sub(v)) {
            Some(ns) => self.finish_cpu_ns += ns,
            None => self.cpu_ns = None,
        }
        Ok(())
    }
}

fn schedule<S, T>(
    admission: Admission,
    open: impl Fn() -> S + Sync,
    next: impl Fn() -> exn::Result<Option<T>, ExecError> + Sync,
    consume: impl Fn(&mut S, T) -> exn::Result<(), ExecError> + Sync,
    close: impl Fn(S) -> exn::Result<(), ExecError> + Sync,
) -> exn::Result<OutputSchedule, ExecError> {
    let mut summary = admission.schedule();
    let stopped = AtomicBool::new(false);
    let start = ProfileStart::now();
    let work = |stats: &mut DriverStats| -> exn::Result<(), ExecError> {
        let mut state = open();
        while !stopped.load(Ordering::Acquire) {
            let Some(item) = next()? else {
                if !admission.finish_only && !stopped.load(Ordering::Acquire) {
                    stats.finish(|| close(state))?;
                }
                break;
            };
            if admission.finish_only {
                stats.finish(|| consume(&mut state, item))?;
            } else {
                consume(&mut state, item)?;
                stats.batches += 1;
            }
            credit::checkpoint(None)?;
        }
        Ok(())
    };
    let run = |_| -> exn::Result<DriverStats, ExecError> {
        let host = GlobalContext::current();
        let mut stats = DriverStats {
            cpu_ns: host.thread_cpu_time_ns(),
            ..Default::default()
        };
        if !stopped.load(Ordering::Acquire) {
            work(&mut stats).inspect_err(|_| stopped.store(true, Ordering::Release))?;
        }
        stats.cpu_ns = stats
            .cpu_ns
            .and_then(|t| host.thread_cpu_time_ns()?.checked_sub(t));
        Ok(stats)
    };
    // Only retained, unordered hash output enters the pool. Its publication
    // either runs inline or has independent senders. A live stream stays on
    // its caller and keeps any enclosing credit continuation. Under a simulation
    // a lane without one gets its own, so exhausted exchange credit suspends it
    // as a blocked driver instead of waiting on the only thread.
    let results = if summary.admitted == 1 {
        vec![credit::cooperative(|| run(0))?]
    } else {
        let count = summary.admitted as usize;
        crate::pool::MorselThreadPool::global()
            .map(count, count, run)
            .into_iter()
            .collect::<exn::Result<Vec<_>, ExecError>>()?
    };
    summary.wall_ns = start.elapsed_ns();
    for s in results {
        summary.active += u64::from(s.batches > 0 || (admission.finish_only && s.finishes > 0));
        summary.batches += s.batches;
        summary.finishes += s.finishes;
        summary.finish_wall_ns += s.finish_wall_ns;
        if let Some(ns) = s.cpu_ns {
            summary.cpu_samples += 1;
            summary.cpu_ns += ns;
            summary.finish_cpu_ns += s.finish_cpu_ns;
        }
    }
    Ok(summary)
}

/// Hash exchanges may consume an unordered result in any batch order. Pull
/// sources such as an external sort must preserve their ordered cursor.
pub(in crate::engine) fn drain(
    rows: &BatchStream,
    ordered: bool,
    stream: &StreamingShuffle<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<OutputSchedule, ExecError> {
    let admission = Admission {
        requested: ctx.config.num_drivers,
        units: rows.num_batches(),
        finish_only: false,
        ordered,
        concurrent: stream.concurrent_writers(),
        capacity: stream.writer_capacity(),
    };
    schedule(
        admission,
        || stream.writer(),
        || rows.next_charged_batch_checking(None, "Shuffle root", &|| ctx.check_cancelled()),
        |writer, (batch, _charge)| {
            ctx.check_cancelled()?;
            writer.push(batch)
        },
        |writer| writer.finish(),
    )
}

/// All unmatched join rows have been emitted. Transfer each writer exactly
/// once; a single lane consumes in driver order when the edge requires it.
pub(super) fn finish_stream(
    sinks: Vec<DriverSink<'_>>,
    ordered: bool,
    stream: &StreamingShuffle<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<OutputSchedule, ExecError> {
    let admission = Admission {
        requested: ctx.config.num_drivers,
        units: sinks.len(),
        finish_only: true,
        ordered,
        concurrent: stream.concurrent_writers(),
        capacity: stream.writer_capacity(),
    };
    let pending = Mutex::new(sinks.into_iter());
    schedule(
        admission,
        || (),
        || {
            ctx.check_cancelled()?;
            Ok(pending.lock().next())
        },
        |(), sink| match sink {
            DriverSink::Stream(writer) => writer.finish(),
            _ => Err(ExecError::internal("Unexpected shuffle sink").into()),
        },
        |()| Ok(()),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    fn parallel() -> Admission {
        Admission {
            requested: 4,
            units: 1024,
            finish_only: false,
            ordered: false,
            concurrent: true,
            capacity: 4,
        }
    }

    #[test]
    fn constraints_are_independent_and_explain_serial_output() {
        let ordered = Admission {
            ordered: true,
            ..parallel()
        }
        .schedule();
        assert_eq!((ordered.admitted, ordered.ordered_runs), (1, 1));
        assert!(ordered.to_string().contains("cpu_ms=unavailable"));
        let live = Admission {
            concurrent: false,
            ..parallel()
        }
        .schedule();
        assert_eq!((live.admitted, live.exchange_limited_runs), (1, 1));
        let tight = Admission {
            capacity: 0,
            ..parallel()
        }
        .schedule();
        assert_eq!((tight.admitted, tight.memory_limited_runs), (1, 1));
        let tiny = Admission {
            units: 2,
            ..parallel()
        }
        .schedule();
        assert_eq!((tiny.admitted, tiny.memory_limited_runs), (2, 0));
        let mut combined = ordered;
        for s in [live, tight, tiny] {
            combined.merge(&s);
        }
        assert_eq!(
            (combined.runs, combined.admitted, combined.requested),
            (4, 5, 16)
        );
        assert_eq!(
            (
                combined.ordered_runs,
                combined.exchange_limited_runs,
                combined.memory_limited_runs
            ),
            (1, 1, 1)
        );
    }

    #[test]
    fn each_batch_and_each_driver_finish_are_owned_once() {
        for units in [0, 1, 1024] {
            let pending = Mutex::new(0..units);
            let received = Mutex::new(Vec::new());
            let stats = schedule(
                Admission {
                    units,
                    ..parallel()
                },
                Vec::new,
                || Ok(pending.lock().next()),
                |items, v| {
                    items.push(v);
                    Ok(())
                },
                |items| {
                    received.lock().extend(items);
                    Ok(())
                },
            )
            .unwrap();
            let mut items = received.into_inner();
            items.sort_unstable();
            assert_eq!(items, (0..units).collect::<Vec<_>>());
            assert_eq!(stats.batches, units as u64);
            assert_eq!(stats.admitted, units.clamp(1, 4) as u64);
            assert_eq!(stats.finishes, stats.admitted);
            assert!(stats.active <= stats.admitted);
            assert_eq!(stats.active == 0, units == 0);
            assert!(stats.finish_cpu_ns <= stats.cpu_ns);
        }
    }

    #[test]
    fn simulated_single_lane_output_suspends_on_credit_instead_of_waiting() {
        use std::sync::Arc;

        use goose_common::runtime::EventKind;
        use goose_common::runtime::SimConfig;
        use goose_common::runtime::SimEvent;
        use goose_common::runtime::SimRuntime;

        use crate::pool::DriverSignal;
        use crate::pool::DriverTicket;
        use crate::pool::credit::CreditWait;

        const MS: u64 = 1_000_000;
        /// One credit, returned by the simulated consumer every millisecond.
        #[derive(Default)]
        struct Credit {
            available: AtomicBool,
            signal: Arc<DriverSignal>,
        }
        fn consume(runtime: &SimRuntime, credit: Arc<Credit>, left: usize) {
            credit.available.store(true, Ordering::Release);
            credit.signal.notify();
            if left > 1 {
                runtime.schedule_after(
                    MS,
                    SimEvent::new(EventKind::Workload, "consumer", 0),
                    move |runtime| consume(runtime, credit, left - 1),
                );
            }
        }

        let runtime = SimRuntime::new(SimConfig::new(32));
        let context = GlobalContext::isolated()
            .simulation(runtime.clone())
            .parallelism(2)
            .build();
        let _entered = context.enter();
        let credit = Arc::new(Credit::default());
        let units = 6;
        runtime.schedule_at(MS, SimEvent::new(EventKind::Workload, "consumer", 0), {
            let credit = credit.clone();
            move |runtime| consume(runtime, credit, units)
        });
        let pending = Mutex::new(0..units);
        let sent_at = Mutex::new(Vec::new());
        // An ordered output runs on one lane, as a blocking root's does.
        let stats = schedule(
            Admission {
                units,
                ordered: true,
                ..parallel()
            },
            || (),
            || Ok(pending.lock().next()),
            |(), _| loop {
                let observed = credit.signal.generation();
                if credit.available.swap(false, Ordering::AcqRel) {
                    sent_at.lock().push(runtime.now_ns());
                    return Ok(());
                }
                let ticket = DriverTicket::new(&credit.signal, observed);
                match credit::wait_for_credit(Some(ticket)) {
                    CreditWait::Resumed => {}
                    CreditWait::Blocking => panic!("simulated output waited on the host"),
                    CreditWait::Stopped => {
                        exn::bail!(ExecError::cancelled("output stopped"))
                    }
                }
            },
            |()| Ok(()),
        )
        .unwrap();
        assert_eq!((stats.admitted, stats.batches), (1, units as u64));
        let sent_at = sent_at.into_inner();
        for (i, at) in sent_at.iter().enumerate() {
            let due = (i as u64 + 1) * MS;
            assert!((due..due + MS / 10).contains(at), "{sent_at:?}");
        }
        assert!(runtime.failure().is_none());
    }

    #[test]
    fn exhausted_or_failed_work_does_not_run_more_steps() {
        let next = AtomicUsize::new(0);
        let error = schedule(
            parallel(),
            || (),
            || Ok(Some(next.fetch_add(1, Ordering::Relaxed))),
            |(), i| {
                if i == 0 {
                    Err(ExecError::internal("output failure").into())
                } else {
                    Ok(())
                }
            },
            |()| panic!("failed output must not be closed"),
        )
        .unwrap_err();
        assert!(format!("{error:?}").contains("output failure"));
        let pending = Mutex::new(0..12);
        let seen = Mutex::new(Vec::new());
        let stats = schedule(
            Admission {
                ordered: true,
                finish_only: true,
                ..parallel()
            },
            || (),
            || Ok(pending.lock().next()),
            |(), i| {
                seen.lock().push(i);
                Ok(())
            },
            |()| panic!("already closed"),
        )
        .unwrap();
        assert_eq!(seen.into_inner(), (0..12).collect::<Vec<_>>());
        assert_eq!((stats.finishes, stats.active, stats.admitted), (12, 1, 1));
    }
}
