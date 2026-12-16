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

use api::profile::export::charts::Bar;
use api::profile::export::charts::Lane;
use api::profile::export::timeline::*;
use goose_cli::test_utils as api;

#[test]
fn merging_windows_twice_retains_exclusive_durations_and_counts() {
    let event = |start, width, state: &str| Bar {
        start,
        width,
        label: "Scan".into(),
        category: state.into(),
        ..Bar::default()
    };
    let source = || Lane {
        name: "thread 1".into(),
        bars: vec![
            event(11., 2., "compute"),
            event(1., 2., "compute"),
            event(5., 1., "exchange input"),
        ],
    };
    let mut direct = source();
    compact(&mut direct, 16.);
    let mut incremental = source();
    compact(&mut incremental, 8.);
    compact(&mut incremental, 16.);
    assert_eq!(
        serde_json::to_vec(&direct).unwrap(),
        serde_json::to_vec(&incremental).unwrap()
    );
    let bar = &direct.bars[0];
    let bucket = bar.bucket.as_ref().unwrap();
    assert_eq!((bar.start, bar.width, bucket.count), (1., 12., 3));
    assert_eq!(bucket.states["compute"], 4.);
    assert_eq!(bucket.states["exchange input"], 1.);
}
