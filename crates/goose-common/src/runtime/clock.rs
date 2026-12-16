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

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

/// A monotonic nanosecond clock. Readings never decrease for one clock instance.
pub trait Clock: Send + Sync + 'static {
    /// Nanoseconds elapsed since the clock's origin.
    fn now_ns(&self) -> u64;
}

/// Virtual monotonic time. It moves only when its owner advances it, so a
/// simulation can skip hours of idle time without sleeping.
#[derive(Debug, Default)]
pub struct SimClock {
    now: AtomicU64,
}

impl SimClock {
    pub fn new(start_ns: u64) -> Self {
        Self {
            now: AtomicU64::new(start_ns),
        }
    }

    /// Moves the clock forward to `at_ns`. An earlier target leaves it unchanged.
    /// Returns the reading after the call.
    pub fn advance_to(&self, at_ns: u64) -> u64 {
        self.now.fetch_max(at_ns, Ordering::AcqRel).max(at_ns)
    }

    /// Moves the clock forward by `delta_ns`, saturating at `u64::MAX`.
    pub fn advance_by(&self, delta_ns: u64) -> u64 {
        let mut current = self.now.load(Ordering::Acquire);
        loop {
            let next = current.saturating_add(delta_ns);
            match self
                .now
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return next,
                Err(actual) => current = actual,
            }
        }
    }
}

impl Clock for SimClock {
    fn now_ns(&self) -> u64 {
        self.now.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn virtual_clock_only_moves_forward() {
        let clock = SimClock::new(10);
        assert_eq!(clock.advance_to(5), 10);
        assert_eq!(clock.advance_to(25), 25);
        assert_eq!(clock.advance_by(5), 30);
        assert_eq!(clock.advance_by(u64::MAX), u64::MAX);
        assert_eq!(clock.now_ns(), u64::MAX);
    }
}
