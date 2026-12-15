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

use divan::Bencher;
use divan::counter::ItemsCount;
use goose_common::hash::hash_u64;

const EMPTY_BUCKET: u32 = u32::MAX;

fn scalar(keys: &[u64], build: &[u64], buckets: &[u32], links: &[u32]) -> u64 {
    let mask = buckets.len() - 1;
    let mut hits_cnt = 0u64;
    for &key in keys {
        let mut hit = buckets[hash_u64(key) as usize & mask];
        while hit != EMPTY_BUCKET {
            let i = hit as usize;
            if build[i] == key {
                hits_cnt += 1;
                break;
            }
            hit = links[i];
        }
    }

    hits_cnt
}

fn block<const B: usize>(keys: &[u64], build: &[u64], buckets: &[u32], links: &[u32]) -> u64 {
    let mask = buckets.len() - 1;
    let mut hits_cnt = 0u64;
    let mut slots_buf = [0usize; B];
    let mut hits_buf = [EMPTY_BUCKET; B];
    let mut base = 0usize;
    while base < keys.len() {
        let count = (keys.len() - base).min(B);
        let chunk = &keys[base..base + count];
        for k in 0..count {
            slots_buf[k] = hash_u64(chunk[k]) as usize & mask;
        }
        for k in 0..count {
            hits_buf[k] = buckets[slots_buf[k]];
        }
        for k in 0..count {
            let mut hit = hits_buf[k];
            let key = chunk[k];
            while hit != EMPTY_BUCKET {
                let i = hit as usize;
                if build[i] == key {
                    hits_cnt += 1;
                    break;
                }
                hit = links[i];
            }
        }
        base += count;
    }
    hits_cnt
}

#[derive(Clone, Copy, Debug)]
enum Distribution {
    RareHits,
    Anti,
    AllHits,
}

#[divan::bench(
    consts = [0, 32, 64],
    args = [Distribution::RareHits, Distribution::Anti, Distribution::AllHits],
    sample_count = 3,
    sample_size = 1,
)]
fn packed_rows<const BLOCK: usize>(bencher: Bencher, distribution: Distribution) {
    let rows: usize = if super::smoke() { 10_003 } else { 20_000_000 };
    let slots = (rows * 2).next_power_of_two();
    let mask = slots - 1;
    let mut build = Vec::with_capacity(rows);
    let mut buckets = vec![EMPTY_BUCKET; slots];
    let mut links = vec![EMPTY_BUCKET; rows];
    for i in 0..rows as u64 {
        let key = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (i >> 7);
        build.push(key);
        let slot = hash_u64(key) as usize & mask;
        links[i as usize] = buckets[slot];
        buckets[slot] = i as u32;
    }

    let keys: Vec<_> = (0..rows as u64)
        .map(|i| match distribution {
            Distribution::RareHits if i % 5000 == 0 => build[i as usize],
            Distribution::RareHits => (i + 1_000_000_000).wrapping_mul(0xBF58_476D_1CE4_E5B9),
            Distribution::Anti if i % 10 == 0 => build[(i as usize * 7) % rows],
            Distribution::Anti => (i + 2_000_000_000).wrapping_mul(0x94D0_49BB_1331_11EB),
            Distribution::AllHits => build[(i as usize).wrapping_mul(2_654_435_761) % rows],
        })
        .collect();
    let run = || {
        if BLOCK == 0 {
            scalar(&keys, &build, &buckets, &links)
        } else {
            block::<BLOCK>(&keys, &build, &buckets, &links)
        }
    };
    if BLOCK != 0 {
        assert_eq!(run(), scalar(&keys, &build, &buckets, &links));
    }
    bencher.counter(ItemsCount::new(rows)).bench_local(run);
}
