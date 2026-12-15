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

//! XXH3 for query keys, filters, routing and process-local hash tables.
use std::hash::BuildHasher;
use std::hash::Hash;
use std::sync::LazyLock;

pub use hashcrew::xxhash::Xxh3_64;
use hashcrew::xxhash::Xxh3_64Builder;
pub use hashcrew::xxhash::xxh3_64 as hash_bytes;
pub use hashcrew::xxhash::xxh3_64_with_seed as hash_bytes_with_seed;

/// Workers encode integer keys identically regardless of host endianness.
#[inline]
pub fn hash_u64(value: u64) -> u64 {
    hash_bytes(&value.to_le_bytes())
}

/// Use the value's canonical Rust Hash implementation, including typed Variant semantics.
pub fn hash_value(value: impl Hash) -> u64 {
    let mut hasher = Xxh3_64::new();
    value.hash(&mut hasher);
    hasher.digest()
}

/// Seed for process-local tables: random per process, or derived from the master seed
/// when the calling thread runs under a simulation runtime.
fn ambient_seed() -> Option<u64> {
    if !crate::runtime::simulation_installed() {
        return None;
    }
    crate::GlobalContext::current()
        .simulation()
        .map(|runtime| runtime.hash_seed())
}

fn process_builder() -> &'static Xxh3_64Builder {
    static BUILDER: LazyLock<Xxh3_64Builder> = LazyLock::new(|| {
        Xxh3_64Builder::with_seed(
            crate::GlobalContext::global().entropy_u64(crate::runtime::EntropyDomain::Hash),
        )
    });
    &BUILDER
}

fn seeded_hasher(seed: Option<u64>) -> Xxh3_64 {
    match seed {
        None => process_builder().build_hasher(),
        Some(seed) => {
            // Deriving the XXH3 secret is costly, so keep the last simulation seed's builder.
            thread_local! {
                static SEEDED: std::cell::Cell<Option<(u64, Xxh3_64Builder)>> =
                    const { std::cell::Cell::new(None) };
            }
            SEEDED.with(|cached| {
                let builder = match cached.get() {
                    Some((cached_seed, builder)) if cached_seed == seed => builder,
                    _ => {
                        let builder = Xxh3_64Builder::with_seed(seed);
                        cached.set(Some((seed, builder)));
                        builder
                    }
                };
                builder.build_hasher()
            })
        }
    }
}

/// Hashes with the process seed, which never changes for the life of the process.
/// A map, probe table or fingerprint built under one context therefore agrees with
/// lookups from any other context, including one with a simulation runtime. Being a
/// unit value it cannot carry a simulation seed, so use it only where the seed never
/// reaches a result (lookups and equality). Tables whose iteration order is observable
/// use [`TableHashState`], which captures a simulation's seed at construction.
#[derive(Clone, Copy, Debug, Default)]
pub struct TableHashBuilder;

impl BuildHasher for TableHashBuilder {
    type Hasher = Xxh3_64;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        process_builder().build_hasher()
    }
}

/// Table hasher captured at construction: the process seed, or the simulation seed
/// when the table was created under a simulation runtime. A table never changes
/// hashers after construction, even if it moves to another thread or context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableHashState {
    /// Zero selects the process seed; simulation seeds are never zero.
    seed: u64,
}

impl Default for TableHashState {
    fn default() -> Self {
        Self {
            seed: ambient_seed().unwrap_or(0),
        }
    }
}

impl BuildHasher for TableHashState {
    type Hasher = Xxh3_64;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        seeded_hasher((self.seed != 0).then_some(self.seed))
    }
}

pub type TableMap<K, V> = std::collections::HashMap<K, V, TableHashState>;
pub type TableSet<K> = std::collections::HashSet<K, TableHashState>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_keys_match_the_xxh3_reference_bytes() {
        assert_eq!(hash_bytes(b""), 0x2d06_8005_38d3_94c2);
        assert_eq!(hash_bytes(b"abc"), 0x78af_5f94_892f_3950);
        assert_eq!(hash_u64(42), 0xd5a6_f8c8_38df_27c8);
        assert_eq!(hash_u64(u64::MAX), 0x5111_c7e4_7d78_4413);
    }

    #[test]
    fn simulated_tables_hash_by_seed_and_keep_their_hasher() {
        use crate::GlobalContext;
        use crate::runtime::SimRuntime;

        let digest = |seed: u64| {
            let context = GlobalContext::isolated()
                .simulation(SimRuntime::from_seed(seed))
                .build();
            let _entered = context.enter();
            let table: TableSet<u64> = (0..64).collect();
            let order: Vec<_> = table.iter().copied().collect();
            (TableHashState::default().hash_one(42_u64), order, table)
        };
        let (first, order, table) = digest(9);
        let (second, replay, _) = digest(9);
        assert_eq!(first, second);
        assert_eq!(order, replay);
        assert_ne!(first, digest(10).0);
        // The table was built under the simulation and is probed outside it.
        assert!((0..64).all(|key| table.contains(&key)));
        assert_eq!(table.iter().copied().collect::<Vec<_>>(), order);
        assert_eq!(TableHashState::default(), TableHashState { seed: 0 });
    }

    #[test]
    fn unit_builder_maps_keep_their_keys_across_context_boundaries() {
        use std::collections::HashMap;

        use crate::GlobalContext;
        use crate::runtime::SimRuntime;

        let simulated = |seed: u64| {
            GlobalContext::isolated()
                .simulation(SimRuntime::from_seed(seed))
                .build()
        };
        let fingerprint = TableHashBuilder.hash_one("token");
        let mut outside: HashMap<u64, u64, TableHashBuilder> = HashMap::default();
        outside.extend((0..256).map(|key| (key, key * 2)));
        let inside = {
            let context = simulated(9);
            let _entered = context.enter();
            // Built outside, probed inside two different runtimes.
            assert!((0..256).all(|key| outside.get(&key) == Some(&(key * 2))));
            assert_eq!(TableHashBuilder.hash_one("token"), fingerprint);
            let mut inside: HashMap<u64, u64, TableHashBuilder> = HashMap::default();
            inside.extend((0..256).map(|key| (key, key + 1)));
            inside
        };
        {
            let context = simulated(10);
            let _entered = context.enter();
            assert!((0..256).all(|key| inside.get(&key) == Some(&(key + 1))));
            assert_eq!(TableHashBuilder.hash_one("token"), fingerprint);
        }
        // Built inside a runtime, probed outside after it ended.
        assert!((0..256).all(|key| inside.get(&key) == Some(&(key + 1))));
        assert_eq!(TableHashBuilder.hash_one("token"), fingerprint);
    }
}
