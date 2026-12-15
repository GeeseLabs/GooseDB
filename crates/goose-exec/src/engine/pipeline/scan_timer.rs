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

use goose_common::GlobalContext;

use crate::engine::ProfileStart;
use crate::metrics::ScanTiming;

// Shift the sampled interval across morsels. Typical short morsels get at most
// one pair of CPU clock reads; long morsels get one pair per 32 intervals.
const INTERVAL_STRIDE: u64 = 32;

pub(super) struct ScanReadTimer {
    phase: u64,
    /// Under a simulation runtime this is virtual time, so a simulated profile
    /// never carries a host timestamp.
    since: ProfileStart,
    cpu_start: Option<u64>,
    pub(super) timing: ScanTiming,
}

impl ScanReadTimer {
    pub(super) fn new(sequence: u64) -> Self {
        let phase = sequence.wrapping_mul(13);
        Self {
            phase,
            since: ProfileStart::now(),
            cpu_start: Self::sample_cpu(phase),
            timing: ScanTiming::default(),
        }
    }

    fn sample_cpu(phase: u64) -> Option<u64> {
        if phase.is_multiple_of(INTERVAL_STRIDE) {
            GlobalContext::current().thread_cpu_time_ns()
        } else {
            None
        }
    }

    pub(super) fn start(&mut self) {
        self.since = ProfileStart::now();
        self.cpu_start = Self::sample_cpu(self.phase);
    }

    pub(super) fn stop(&mut self) -> u64 {
        let wall_ns = self.since.elapsed_ns();
        self.timing.read_intervals += 1;
        if self.phase.is_multiple_of(INTERVAL_STRIDE) {
            let cpu = self.cpu_start.take().and_then(|start| {
                GlobalContext::current()
                    .thread_cpu_time_ns()?
                    .checked_sub(start)
            });
            if let Some(ns) = cpu {
                self.timing.cpu_samples += 1;
                self.timing.sampled_cpu_ns += ns;
                self.timing.sampled_wall_ns += wall_ns;
            } else {
                self.timing.unavailable_samples += 1;
            }
        }
        self.phase = self.phase.wrapping_add(1);
        wall_ns
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OperatorMetrics;

    #[test]
    fn hermetic_clock_never_attributes_elapsed_time_to_cpu() {
        let host = GlobalContext::isolated().build();
        let _host = host.enter();
        let metrics = OperatorMetrics::new_arc();
        for seq in 0..INTERVAL_STRIDE {
            let mut timer = ScanReadTimer::new(seq);
            for _ in 0..3 {
                timer.stop();
                timer.start();
            }
            metrics.record_scan_timing(&timer.timing);
        }
        let timing = metrics.snapshot().scan_timing;
        assert_eq!(timing.read_intervals, INTERVAL_STRIDE * 3);
        assert_eq!(timing.unavailable_samples, 3);
        assert_eq!(timing.cpu_samples, 0);
        assert_eq!(timing.sampled_cpu_ns, 0);
        assert_eq!(timing.sampled_wall_ns, 0);
        assert!(timing.summary().contains("cpu_ms=unavailable"));
    }

    #[test]
    fn simulated_scan_intervals_report_only_virtual_time() {
        let runtime = goose_common::runtime::SimRuntime::from_seed(7);
        let context = GlobalContext::isolated()
            .simulation(runtime.clone())
            .build();
        let _entered = context.enter();
        let mut timer = ScanReadTimer::new(0);
        runtime.advance_by(1_500);
        assert_eq!(timer.stop(), 1_500);
        timer.start();
        // An interval without virtual progress is empty however long the host takes.
        std::thread::sleep(std::time::Duration::from_millis(2));
        assert_eq!(timer.stop(), 0);
        assert_eq!(timer.timing.read_intervals, 2);
        assert_eq!(timer.timing.cpu_samples, 1);
        assert_eq!(timer.timing.sampled_wall_ns, 1_500);
        assert_eq!(timer.timing.sampled_cpu_ns, 1_500);

        let started = ProfileStart::now();
        assert!(matches!(started, ProfileStart::Virtual(_)));
        runtime.advance_by(250);
        assert_eq!(started.elapsed_ns(), 250);
    }

    #[test]
    fn sampled_native_intervals_exclude_batch_consumer_and_merge_as_totals() {
        let mut snapshot = crate::MetricsSnapshot::default();
        let available = GlobalContext::current().thread_cpu_time_ns().is_some();
        for _ in 0..2 {
            let mut timer = ScanReadTimer::new(0);
            std::thread::sleep(std::time::Duration::from_millis(3));
            let elapsed = timer.stop();
            let expected = if available { elapsed } else { 0 };
            assert_eq!(timer.timing.sampled_wall_ns, expected);
            // The downstream callback never invokes the timer.
            let before = timer.timing;
            std::thread::sleep(std::time::Duration::from_millis(2));
            timer.start();
            timer.stop(); // adjacent interval is unsampled
            assert_eq!(timer.timing.sampled_wall_ns, before.sampled_wall_ns);
            assert_eq!(timer.timing.sampled_cpu_ns, before.sampled_cpu_ns);
            let metrics = OperatorMetrics::new_arc();
            metrics.record_scan_timing(&timer.timing);
            metrics.record_claim_ns(7);
            snapshot.merge_from(&metrics.snapshot());
        }
        assert_eq!(snapshot.scan_timing.read_intervals, 4);
        assert_eq!(
            snapshot.scan_timing.cpu_samples,
            if available { 2 } else { 0 }
        );
        assert_eq!(snapshot.scan_timing.claim_calls, 2);
        assert_eq!(snapshot.scan_timing.claim_ns, 14);
    }
}
