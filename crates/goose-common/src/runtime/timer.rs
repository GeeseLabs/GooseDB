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

use std::collections::BTreeMap;

/// A scheduled entry. Timers fire in `(deadline_ns, seq)` order, so two timers with
/// the same deadline fire in the order they were scheduled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerId {
    pub deadline_ns: u64,
    pub seq: u64,
}

/// Ordered timers keyed by deadline and insertion sequence.
#[derive(Debug)]
pub struct TimerWheel<T> {
    entries: BTreeMap<TimerId, T>,
    next_seq: u64,
}

impl<T> Default for TimerWheel<T> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            next_seq: 0,
        }
    }
}

impl<T> TimerWheel<T> {
    pub fn schedule(&mut self, deadline_ns: u64, item: T) -> TimerId {
        let id = TimerId {
            deadline_ns,
            seq: self.next_seq,
        };
        // One timer per nanosecond for centuries would not exhaust the sequence; if it
        // ever does, reusing a sequence would silently reorder timers, so stop instead.
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .expect("timer sequence exhausted");
        self.entries.insert(id, item);
        id
    }

    /// Removes a pending timer. Returns `None` when it already fired or was cancelled.
    pub fn cancel(&mut self, id: TimerId) -> Option<T> {
        self.entries.remove(&id)
    }

    pub fn next_deadline(&self) -> Option<u64> {
        self.entries.keys().next().map(|id| id.deadline_ns)
    }

    /// Removes the earliest timer whose deadline is at or before `now_ns`.
    pub fn pop_due(&mut self, now_ns: u64) -> Option<(TimerId, T)> {
        let first = self.entries.first_key_value()?.0;
        if first.deadline_ns > now_ns {
            return None;
        }
        self.entries.pop_first()
    }

    /// Removes every pending timer in firing order. The sequence keeps counting, so
    /// an identifier issued before the call never names a later timer.
    pub fn take_all(&mut self) -> Vec<(TimerId, T)> {
        std::mem::take(&mut self.entries).into_iter().collect()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&TimerId, &T)> {
        self.entries.iter()
    }
}
