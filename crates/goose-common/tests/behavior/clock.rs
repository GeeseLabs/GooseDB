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
fn virtual_clock_only_moves_forward() {
    let clock = SimClock::new(10);
    assert_eq!(clock.advance_to(5), 10);
    assert_eq!(clock.advance_to(25), 25);
    assert_eq!(clock.advance_by(5), 30);
    assert_eq!(clock.advance_by(u64::MAX), u64::MAX);
    assert_eq!(clock.now_ns(), u64::MAX);
}
