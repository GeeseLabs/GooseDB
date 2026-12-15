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

//! Replay deterministic runs of ten rows per key across 16 drivers.

use std::fmt;
use std::sync::Arc;

use divan::Bencher;
use divan::counter::ItemsCount;
use fastant::Instant;
use goose_common::GlobalContext;
use goose_exec::MemoryPool;
use goose_exec::bench_support::Aggregation;
use goose_ir::col;
use goose_ir::sum;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;

const DRIVERS: usize = 16;
const ROWS: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Layout {
    Basket,
    SevenDays,
    Dense,
    Sparse,
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    Partitioned,
    Preaggregate,
    Compact8MiB,
    Compact16MiB,
    Default,
}

#[derive(Clone, Copy)]
struct Workload {
    layout: Layout,
    keys: usize,
    sums: usize,
    batches: usize,
    groups: usize,
}

impl fmt::Display for Workload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?}_{}keys_{}sums_{}groups",
            self.layout, self.keys, self.sums, self.groups
        )
    }
}

impl Workload {
    fn sparse(self) -> bool {
        matches!(self.layout, Layout::SevenDays | Layout::Sparse)
    }

    fn precision(self) -> u8 {
        if self.layout == Layout::Basket { 15 } else { 7 }
    }

    fn data(self, schema: Arc<Schema>, driver: usize) -> (Vec<RowVector>, Bitmap) {
        let mut rng =
            0x9E37_79B9_7F4A_7C15u64 ^ ((driver as u64 + 1).wrapping_mul(0xBF58_476D_1CE4_E5B9));
        let mut seen = MutableBitmap::new_all_unset(self.groups);
        let mut batches = Vec::with_capacity(self.batches);
        for _ in 0..self.batches {
            let mut keys: Vec<_> = (0..self.keys)
                .map(|_| MutableBuffer::<i32>::with_capacity(ROWS))
                .collect();
            let mut values: Vec<_> = (0..self.sums)
                .map(|_| MutableBuffer::<i128>::with_capacity(ROWS))
                .collect();
            let mut valid: Vec<_> = (0..self.sums)
                .map(|_| self.sparse().then(|| MutableBitmap::new_all_unset(ROWS)))
                .collect();
            let mut group = 0;
            let mut day = 0;
            for row in 0..ROWS {
                if row % 10 == 0 {
                    rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                    group = if self.layout == Layout::Basket {
                        ((rng >> 32) as usize) % self.groups
                    } else {
                        ((rng >> 33) as usize) % self.groups
                    };
                    day = ((rng >> 29) as usize) % self.sums;
                    seen.set(group);
                }
                let (first, second) = match self.layout {
                    Layout::Basket => (group / 2, 2001 + group % 2),
                    Layout::SevenDays => (group / 400, group % 400),
                    _ if self.keys == 2 => (group / 1024, group % 1024),
                    _ => (group, 0),
                };
                keys[0].push(first as i32);
                if self.keys == 2 {
                    keys[1].push(second as i32);
                }
                for (i, (data, mask)) in values.iter_mut().zip(&mut valid).enumerate() {
                    if let Some(mask) = mask {
                        if i == day {
                            mask.set(row);
                        }
                        data.push(if i == day { 1234 } else { 0 });
                    } else {
                        data.push(if self.layout == Layout::Basket {
                            12345
                        } else {
                            1234 + i as i128
                        });
                    }
                }
            }
            let mut columns = Vec::with_capacity(self.keys + self.sums);
            for key in keys {
                columns.push(Arc::new(Vector::Flat(FlatVector::Int32 {
                    values: key.freeze(),
                    nulls: None,
                })));
            }
            for (data, mask) in values.into_iter().zip(valid) {
                columns.push(Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: data.freeze(),
                    precision: self.precision(),
                    scale: 2,
                    nulls: mask.map(MutableBitmap::freeze),
                })));
            }
            batches.push(RowVector::new_with_rows(schema.clone(), columns, ROWS).unwrap());
        }
        (batches, seen.freeze())
    }

    fn measure(mut self, bencher: Bencher, mode: Mode) {
        if super::smoke() {
            self.batches = 1;
        }
        let mut fields = Vec::new();
        let mut keys = Vec::new();
        for k in 0..self.keys {
            let name = format!("k{k}");
            fields.push(Field::new(name.clone(), DataType::Int32, false));
            keys.push(col(name));
        }
        let mut output = fields.clone();
        let mut aggregates = Vec::new();
        for i in 0..self.sums {
            let name = format!("d{i}");
            fields.push(Field::new(
                name.clone(),
                DataType::Decimal(self.precision(), 2),
                self.sparse(),
            ));
            output.push(Field::new(format!("s{i}"), DataType::Decimal(38, 2), true));
            aggregates.push(sum(col(name)));
        }
        let schema = Arc::new(Schema::new(fields));
        let output = Arc::new(Schema::new(output));
        let (data, seen): (Vec<_>, Vec<_>) = std::thread::scope(|s| {
            let handles: Vec<_> = (0..DRIVERS)
                .map(|driver| {
                    let schema = schema.clone();
                    s.spawn(move || self.data(schema, driver))
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).unzip()
        });
        let expected = seen
            .into_iter()
            .reduce(|a, b| a.bitwise_or(&b))
            .unwrap()
            .count_ones();
        let repeats = if self.layout == Layout::SevenDays {
            4
        } else {
            1
        };
        let trigger = if matches!(mode, Mode::Partitioned) {
            "0"
        } else {
            "32768"
        };
        let host = GlobalContext::isolated().env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", trigger);
        let host = match mode {
            Mode::Default => host,
            Mode::Compact8MiB => host.env("GOOSE_HASH_AGG_PREAGG_COMPACT_BYTES", "8388608"),
            Mode::Compact16MiB => host.env("GOOSE_HASH_AGG_PREAGG_COMPACT_BYTES", "16777216"),
            _ => host.env("GOOSE_HASH_AGG_PREAGG_COMPACT_BYTES", "0"),
        }
        .build();
        let report = super::enabled("GOOSE_BENCH_STATS");
        let _guard = host.enter();
        let setup = || {
            let pool = (self.layout != Layout::Basket).then(MemoryPool::unbounded);
            let agg = Aggregation::new(
                keys.clone(),
                &aggregates,
                &schema,
                output.clone(),
                DRIVERS,
                pool.clone(),
            );
            (agg, pool)
        };
        let mut stats = None;
        bencher
            .counter(ItemsCount::new(DRIVERS * self.batches * ROWS * repeats))
            .with_inputs(setup)
            .bench_local_refs(|(agg, pool)| {
                let agg = &*agg;
                let start = report.then(Instant::now);
                let states = std::thread::scope(|s| {
                    let handles: Vec<_> = data
                        .iter()
                        .map(|batches| {
                            s.spawn(move || {
                                let mut driver = agg.driver();
                                for _ in 0..repeats {
                                    for batch in batches {
                                        agg.ingest(&mut driver, batch);
                                    }
                                }
                                driver.finish_ingest();
                                driver
                            })
                        })
                        .collect();
                    handles.into_iter().map(|h| h.join().unwrap()).collect()
                });
                let ingested = report.then(Instant::now);
                let out = agg.finalize(states, ROWS);
                if let (Some(start), Some(ingested)) = (start, ingested) {
                    stats = Some((
                        ingested - start,
                        ingested.elapsed(),
                        pool.as_ref().map(|p| p.peak_bytes()),
                        agg.note(),
                    ));
                }
                assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), expected);
                out
            });
        if let Some((ingest, finalize, peak, note)) = stats {
            eprintln!(
                "{self} {mode:?} groups={expected} ingest={ingest:?} finalize={finalize:?} peak_bytes={peak:?} note={note:?}"
            );
        }
    }
}

#[divan::bench(ignore, sample_count = 1, sample_size = 1, args = [Mode::Partitioned, Mode::Default])]
fn ds04(bencher: Bencher, mode: Mode) {
    Workload {
        layout: Layout::Basket,
        keys: 2,
        sums: 1,
        batches: 488,
        groups: 2_000_000,
    }
    .measure(bencher, mode);
}

#[divan::bench(ignore, sample_count = 1, sample_size = 1, args = [Mode::Partitioned, Mode::Preaggregate, Mode::Compact16MiB])]
fn ds59(bencher: Bencher, mode: Mode) {
    Workload {
        layout: Layout::SevenDays,
        keys: 2,
        sums: 7,
        batches: 488,
        groups: 104_000,
    }
    .measure(bencher, mode);
}

// Solve (1 - exp(-x)) / x = target for x = baskets / groups.
fn groups_for_ratio(baskets: usize, percent: usize) -> usize {
    let (mut lo, mut hi) = (1e-6f64, 20.0f64);
    for _ in 0..64 {
        let mid = (lo + hi) / 2.0;
        if (1.0 - (-mid).exp()) / mid > percent as f64 / 100.0 {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    (baskets as f64 / ((lo + hi) / 2.0)).round().max(1.0) as usize
}

fn widths() -> Vec<Workload> {
    let mut cases = Vec::new();
    for groups in [150_000, 220_000, 368_448] {
        cases.push(Workload {
            layout: Layout::Dense,
            keys: 2,
            sums: 1,
            batches: 4395,
            groups,
        });
    }
    for ratio in (30..=95).step_by(5) {
        cases.push(Workload {
            layout: Layout::Dense,
            keys: 1,
            sums: 1,
            batches: 1953,
            groups: groups_for_ratio(450_000, ratio),
        });
        cases.push(Workload {
            layout: Layout::Sparse,
            keys: 2,
            sums: 7,
            batches: 732,
            groups: groups_for_ratio(80_000, ratio),
        });
    }
    for (sums, batches) in [
        (1, 1465),
        (2, 1024),
        (3, 1024),
        (4, 768),
        (5, 768),
        (7, 732),
    ] {
        for ratio in [50, 70, 90] {
            cases.push(Workload {
                layout: Layout::Dense,
                keys: 2,
                sums,
                batches,
                groups: groups_for_ratio(batches * ROWS / 10, ratio),
            });
        }
    }
    cases
}

#[divan::bench(ignore, sample_count = 1, sample_size = 1, args = widths(), consts = [0, 1, 2])]
fn width<const STRATEGY: usize>(bencher: Bencher, case: Workload) {
    let mode = [Mode::Partitioned, Mode::Preaggregate, Mode::Compact8MiB][STRATEGY];
    case.measure(bencher, mode);
}
