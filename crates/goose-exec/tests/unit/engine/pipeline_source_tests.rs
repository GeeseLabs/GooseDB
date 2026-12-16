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

use super::*;

/// Each worker computes its whole files independently; together the owners partition
/// the listing, and each worker's bytes stay within the placement slack.
#[test]
fn whole_file_affinity_partitions_listing_across_workers() {
    let names: Vec<String> = (0..256)
        .map(|i| format!("s3://warehouse/t/data/{i:05}.goose"))
        .collect();
    let files: Vec<(&str, u64)> = names
        .iter()
        .enumerate()
        .map(|(i, name)| (name.as_str(), 1_000 + (i as u64 * 7_919) % 9_000))
        .collect();
    let total: u128 = files.iter().map(|&(_, bytes)| u128::from(bytes)).sum();
    let ring = [31, 26, 19, 63, 7, 12, 44, 90];
    for shared_cache in [false, true] {
        let mut owners = vec![0; files.len()];
        let mut loads = vec![0_u128; ring.len()];
        for (shard, load) in loads.iter_mut().enumerate() {
            let owned = owned_whole_files(&files, &ring, shard, shared_cache, None)
                .unwrap()
                .expect("small files are placed whole");
            for (index, _) in owned.iter().enumerate().filter(|(_, own)| **own) {
                owners[index] += 1;
                *load += u128::from(files[index].1);
            }
        }
        assert!(owners.iter().all(|&count| count == 1), "{shared_cache}");
        let ceiling = (total * 5).div_ceil(4 * ring.len() as u128);
        assert!(
            loads.iter().all(|&load| 0 < load && load <= ceiling),
            "{shared_cache}: {loads:?} over {ceiling}"
        );
    }
    // The owners follow the files, not their listing order.
    let mut reversed = files.clone();
    reversed.reverse();
    let forward = owned_whole_files(&files, &ring, 3, false, None)
        .unwrap()
        .unwrap();
    let backward = owned_whole_files(&reversed, &ring, 3, false, None)
        .unwrap()
        .unwrap();
    assert!(forward.iter().eq(backward.iter().rev()));
}

/// A listing with fewer files than workers, or with one file over twice a worker's
/// average share, is declined.
#[test]
fn whole_file_affinity_declines_uneven_listings() {
    let ring = [5, 9, 13];
    assert!(
        owned_whole_files(&[], &ring, 0, false, None)
            .unwrap()
            .is_none()
    );
    let few = [("a", 10), ("b", 10)];
    assert!(
        owned_whole_files(&few, &ring, 0, false, None)
            .unwrap()
            .is_none()
    );
    let names: Vec<String> = (0..64).map(|i| format!("f{i}")).collect();
    let mut skewed: Vec<(&str, u64)> = names.iter().map(|name| (name.as_str(), 10)).collect();
    // 2,000 of 2,630 bytes is over twice the 877-byte share of each of three workers.
    skewed[0].1 = 2_000;
    assert!(
        owned_whole_files(&skewed, &ring, 0, false, None)
            .unwrap()
            .is_none()
    );
    skewed[0].1 = 10;
    assert!(
        owned_whole_files(&skewed, &ring, 0, false, None)
            .unwrap()
            .is_some()
    );
}

/// Two equal files per worker are placed whole: 32 workers each own exactly two of 64
/// files, so no worker opens another worker's footer.
#[test]
fn whole_file_affinity_places_two_equal_files_per_worker() {
    let names: Vec<String> = (0..64)
        .map(|i| format!("s3://warehouse/t/data/{i:05}.parquet"))
        .collect();
    let files: Vec<(&str, u64)> = names.iter().map(|name| (name.as_str(), 1 << 30)).collect();
    let ring: Vec<u64> = (0..32).map(|i| 1_000 + i * 37).collect();
    for shared_cache in [false, true] {
        let mut owners = vec![0; files.len()];
        for shard in 0..ring.len() {
            let owned = owned_whole_files(&files, &ring, shard, shared_cache, None)
                .unwrap()
                .expect("64 equal files are placed whole on 32 workers");
            assert_eq!(owned.iter().filter(|&&own| own).count(), 2, "{shard}");
            for (index, _) in owned.iter().enumerate().filter(|(_, own)| **own) {
                owners[index] += 1;
            }
        }
        assert!(owners.iter().all(|&count| count == 1), "{shared_cache}");
    }
}
