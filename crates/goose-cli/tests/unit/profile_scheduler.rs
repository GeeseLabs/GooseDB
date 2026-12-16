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

use api::profile::scheduler::Snapshot;
use api::profile::scheduler::linux::*;
use goose_cli::test_utils as api;

#[test]
fn counters_preserve_identity_and_availability() {
    let stat = "7 (odd ) name) R 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22";
    let sample = |stat: &str, status: &str, sched: &str| Snapshot {
        threads: Some(BTreeMap::from([(7, thread(stat, status, sched))])),
        ..Snapshot::default()
    };
    let a = sample(stat, "voluntary_ctxt_switches:\t40", "18 4 1");
    let b = sample(
        stat,
        "voluntary_ctxt_switches:\t44\nnonvoluntary_ctxt_switches:\t2",
        "29 6 2",
    );
    let diff = b.thread_since(&a, Some(7)).unwrap();
    assert_eq!((diff.cpu_ns, diff.runqueue_ns), (Some(11), Some(2)));
    assert_eq!(
        (diff.voluntary_switches, diff.involuntary_switches),
        (Some(4), None)
    );
    let empty = Snapshot {
        threads: Some(BTreeMap::new()),
        ..Snapshot::default()
    };
    assert_eq!(
        b.thread_since(&empty, Some(7)).unwrap().major_faults,
        Some(12)
    );
    assert!(empty.thread_since(&b, Some(7)).is_none());
    assert!(
        sample("", "", "29 6 2")
            .thread_since(&empty, Some(7))
            .is_none()
    );
    assert!(
        sample(&stat.replace("21 22", "21 23"), "", "")
            .thread_since(&b, Some(7))
            .is_none()
    );
}

#[test]
fn steal_is_reported_only_for_the_observed_affinity() {
    let stat = "cpu 0 0 0 0 0 0 0 99\ncpu0 0 0 0 0 0 0 0 40\ncpu1 0 0 0 0 0 0 0 41\ncpu2 0 0 0 0 0 0 0 42\ncpu3 0 0 0 0 0 0 0 43";
    let sample = |mask, stat: &str| Snapshot {
        steal_ticks: steal(&format!("Cpus_allowed_list:\t{mask}"), stat),
        ticks_per_second: Some(100),
        ..Snapshot::default()
    };
    let start = sample("0,2-3", stat);
    let end = sample("0,2-3", &stat.replace("0 42", "0 49"));
    assert_eq!(
        end.steal_since(&start).unwrap().ticks_by_cpu,
        BTreeMap::from([(0, Some(0)), (2, Some(7)), (3, Some(0))])
    );
    assert!(sample("0-3", stat).steal_since(&start).is_none());
    assert!(sample("0-4", stat).steal_ticks.is_none());
}
