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

use std::collections::HashMap;

use super::*;

fn placement(
    weights: &[(u64, u128)],
    ring: &[u64],
    shared_cache: bool,
) -> (HashMap<u64, u64>, Vec<u128>) {
    let mut ranges = weights.to_vec();
    assign(&mut ranges, ring, shared_cache);
    let assigned: HashMap<_, _> = ranges
        .into_iter()
        .map(|(key, slot)| (key, ring[slot as usize]))
        .collect();
    let mut load = vec![0; ring.len()];
    for (key, bytes) in weights {
        load[ring.iter().position(|id| *id == assigned[key]).unwrap()] += *bytes;
    }
    (assigned, load)
}

#[test]
fn shared_page_cache_balances_large_and_small_ranges_across_worker_orders() {
    let ranges = [(3, 1), (8, 1), (1, 7), (5, 5), (6, 1), (7, 1)];
    let (owners, load) = placement(&ranges, &[19, 31], true);
    assert_eq!(load, [8, 8]);
    assert_eq!(owners, placement(&ranges, &[31, 19], true).0);
}

#[test]
fn range_affinity_is_byte_bounded_and_restores_the_same_cache_owners() {
    let workers = [31, 26, 19, 63];
    let equal: Vec<_> = (0..1024).map(|i| (i, 4096)).collect();
    let (ids, load) = placement(&equal, &workers, false);
    assert!(load.iter().all(|n| *n <= 1_310_720));
    let mut reversed = equal.clone();
    reversed.reverse();
    assert_eq!(ids, placement(&reversed, &[63, 19, 26, 31], false).0);
    let survivors = placement(&equal, &workers[1..], false).0;
    assert!(
        ids.iter()
            .all(|(key, id)| *id == workers[0] || survivors[key] == *id)
    );
    let mixed: Vec<_> = (0..128).map(|i| (i, 1 + u128::from(i).pow(2))).collect();
    let total: u128 = mixed.iter().map(|(_, bytes)| *bytes).sum();
    assert!(
        placement(&mixed, &workers, false)
            .1
            .iter()
            .all(|n| *n <= (5 * total).div_ceil(16))
    );
    let (_, load) = placement(&[(7, 9999), (8, 1), (9, 1)], &workers, false);
    assert_eq!(*load.iter().max().unwrap(), 9999);
}
