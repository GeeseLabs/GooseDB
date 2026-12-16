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

use goose_ir::GlobalContext;

use crate::engine::ProfileStart;
use crate::metrics::ScanTiming;

// Shift the sampled interval across morsels. Typical short morsels get at most
// one pair of CPU clock reads; long morsels get one pair per 32 intervals.
pub const INTERVAL_STRIDE: u64 = 32;

pub struct ScanReadTimer {
    phase: u64,
    /// Under a simulation runtime this is virtual time, so a simulated profile
    /// never carries a host timestamp.
    since: ProfileStart,
    cpu_start: Option<u64>,
    pub timing: ScanTiming,
}

impl ScanReadTimer {
    pub fn new(sequence: u64) -> Self {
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

    pub fn start(&mut self) {
        self.since = ProfileStart::now();
        self.cpu_start = Self::sample_cpu(self.phase);
    }

    pub fn stop(&mut self) -> u64 {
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
