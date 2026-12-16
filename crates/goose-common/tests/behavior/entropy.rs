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
fn splitmix_matches_the_reference_sequence() {
    // Reference outputs of SplitMix64 seeded with 0.
    let mut rng = SplitMix64::new(0);
    assert_eq!(rng.next_u64(), 0xe220_a839_7b1d_cdaf);
    assert_eq!(rng.next_u64(), 0x6e78_9e6a_a1b9_65f4);
    assert_eq!(rng.next_u64(), 0x06c4_5d18_8009_454f);
    assert_eq!(SplitMix64::mix(7), goose_common::sample_bits(7));
}

#[test]
fn domains_are_separated_and_stable() {
    let seeds: Vec<_> = [
        EntropyDomain::Scheduler,
        EntropyDomain::Hash,
        EntropyDomain::Ids,
        EntropyDomain::Faults,
        EntropyDomain::Network,
        EntropyDomain::Storage,
        EntropyDomain::Workload,
        EntropyDomain::Named("custom"),
    ]
    .into_iter()
    .map(|domain| domain.derive_seed(42))
    .collect();
    for (i, a) in seeds.iter().enumerate() {
        for b in &seeds[i + 1..] {
            assert_ne!(a, b);
        }
    }
    assert_eq!(
        EntropyDomain::Hash.derive_seed(42),
        EntropyDomain::Named("hash").derive_seed(42)
    );
    let mut rng = SplitMix64::new(1);
    assert!((0..1000).all(|_| rng.below(7) < 7));
    assert_eq!(rng.below(0), 0);
    assert!(!rng.chance(0));
    assert!(rng.chance(1_000_000));
}
