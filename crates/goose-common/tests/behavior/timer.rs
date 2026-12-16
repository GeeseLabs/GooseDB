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

use goose_common::runtime::*;

#[test]
fn timers_fire_by_deadline_then_sequence() {
    let mut wheel = TimerWheel::default();
    let late = wheel.schedule(30, "late");
    wheel.schedule(10, "first");
    let cancelled = wheel.schedule(10, "cancelled");
    wheel.schedule(10, "second");
    assert_eq!(wheel.cancel(cancelled), Some("cancelled"));
    assert_eq!(wheel.cancel(cancelled), None);
    assert_eq!(wheel.next_deadline(), Some(10));
    assert!(wheel.pop_due(9).is_none());
    let fired: Vec<_> = std::iter::from_fn(|| wheel.pop_due(20))
        .map(|(id, item)| (id.deadline_ns, id.seq, item))
        .collect();
    assert_eq!(fired, [(10, 1, "first"), (10, 3, "second")]);
    assert_eq!(wheel.len(), 1);
    assert_eq!(wheel.pop_due(u64::MAX).map(|(id, _)| id), Some(late));
    assert!(wheel.is_empty());

    let early = wheel.schedule(5, "early");
    let later = wheel.schedule(50, "later");
    let taken: Vec<_> = wheel.take_all().into_iter().map(|(id, _)| id).collect();
    assert_eq!(taken, [early, later]);
    assert!(wheel.is_empty());
    assert_eq!(wheel.cancel(early), None);
    assert!(wheel.schedule(5, "next").seq > later.seq);
}
