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

//! Primary-key cutoff shared by every driver of one global TopN.
//!
//! A driver that retains `fetch` rows publishes the primary key of its worst row. Every row
//! of the global result sorts at or before that value, so a row or a storage split whose
//! best primary key sorts strictly after it cannot reach the result. The published value
//! only ever tightens, and one driver holding `fetch` rows is enough to publish it.

use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use goose_ir::SortExpr;
use goose_value::ScalarValue;
use goose_vector::SplitSortBounds;
use parking_lot::Mutex;

use super::compare_scalars_with_sort;
use super::scalar_slice_bytes;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

/// One published cutoff value with the memory charged for it. Readers share it through an
/// `Arc`, so the charge lasts until the last reader drops its copy, even after a tighter
/// value replaces it.
pub(crate) struct PublishedCutoff {
    value: ScalarValue,
    _charge: MemoryReservation,
}

impl PublishedCutoff {
    pub(crate) fn value(&self) -> &ScalarValue {
        &self.value
    }
}

pub(crate) struct TopNCutoff {
    /// The TopN ordering; the first key is the one published.
    order: Vec<SortExpr>,
    /// Rows equal on the primary key can still differ on a later key.
    ties: bool,
    memory_pool: Option<Arc<MemoryPool>>,
    value: Mutex<Option<Arc<PublishedCutoff>>>,
    /// Incremented on every publication so readers can skip unchanged values.
    version: AtomicU64,
    pruned_splits: AtomicU64,
}

/// The best primary key a split can hold, borrowed from its bounds.
enum Best<'a> {
    Unknown,
    Empty,
    Null,
    Value(&'a ScalarValue),
}

impl TopNCutoff {
    pub(crate) fn new(
        order: &[SortExpr],
        fetch: usize,
        memory_pool: Option<Arc<MemoryPool>>,
    ) -> Option<Arc<Self>> {
        (!order.is_empty() && fetch > 0).then(|| {
            Arc::new(Self {
                order: order.to_vec(),
                ties: order.len() > 1,
                memory_pool,
                value: Mutex::new(None),
                version: AtomicU64::new(0),
                pruned_splits: AtomicU64::new(0),
            })
        })
    }

    pub(crate) fn primary(&self) -> &SortExpr {
        &self.order[0]
    }

    pub(crate) fn order(&self) -> &[SortExpr] {
        &self.order
    }

    pub(crate) fn memory_pool(&self) -> Option<&Arc<MemoryPool>> {
        self.memory_pool.as_ref()
    }

    /// Whether a row whose primary key compares as `order` to the cutoff is excluded.
    #[inline]
    pub(crate) fn excludes_order(&self, order: Ordering) -> bool {
        order.is_gt() || (order.is_eq() && !self.ties)
    }

    /// Tighten the cutoff to the worst primary key among `fetch` retained rows. Each value
    /// is charged before it is copied; a value whose charge is refused is not published,
    /// since the cutoff only prunes work.
    pub(crate) fn publish(&self, worst: &ScalarValue) {
        let mut slot = self.value.lock();
        if slot
            .as_deref()
            .is_some_and(|current| self.compare(worst, &current.value) != Some(Ordering::Less))
        {
            return;
        }
        let mut charge = MemoryReservation::new(self.memory_pool.clone(), "TopNCutoff");
        if charge
            .try_grow(scalar_slice_bytes(std::slice::from_ref(worst)))
            .is_err()
        {
            return;
        }
        *slot = Some(Arc::new(PublishedCutoff {
            value: worst.clone(),
            _charge: charge,
        }));
        self.version
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn version(&self) -> u64 {
        self.version.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn current(&self) -> Option<Arc<PublishedCutoff>> {
        self.value.lock().clone()
    }

    /// Drops the published value once every driver has finished ingesting, so its charge
    /// is released as soon as no driver still holds it and cannot crowd out the final
    /// merge. Nothing is pruned by a retired cutoff.
    pub(crate) fn retire(&self) {
        let retired = self.value.lock().take();
        self.version
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        drop(retired);
    }

    /// The best primary key any row of a split can have, borrowed from its bounds.
    fn best<'a>(&self, bounds: Option<&'a SplitSortBounds>) -> Best<'a> {
        let Some(bounds) = bounds else {
            return Best::Unknown;
        };
        let primary = self.primary();
        match &bounds.values {
            _ if bounds.may_contain_nulls && primary.nulls_first => Best::Null,
            Some((min, max)) => Best::Value(if primary.asc { min } else { max }),
            None if bounds.may_contain_nulls => Best::Null,
            None => Best::Empty,
        }
    }

    /// Schedules splits by their best possible primary key, moved out of their bounds.
    /// Splits with unknown bounds come first because they can never be skipped.
    pub(crate) fn split_order(&self, bounds: Option<SplitSortBounds>) -> SplitRank {
        let primary = self.primary();
        match bounds {
            None => SplitRank::Unknown,
            Some(bounds) => match bounds.values {
                _ if bounds.may_contain_nulls && primary.nulls_first => {
                    SplitRank::Best(ScalarValue::Null(primary.expr.get_type()))
                }
                Some((min, max)) => SplitRank::Best(if primary.asc { min } else { max }),
                None if bounds.may_contain_nulls => {
                    SplitRank::Best(ScalarValue::Null(primary.expr.get_type()))
                }
                None => SplitRank::Empty,
            },
        }
    }

    pub(crate) fn rank_cmp(&self, a: &SplitRank, b: &SplitRank) -> Ordering {
        match (a, b) {
            (SplitRank::Best(x), SplitRank::Best(y)) => {
                self.compare(x, y).unwrap_or(Ordering::Equal)
            }
            _ => a.class().cmp(&b.class()),
        }
    }

    /// Whether no row of a split with these bounds can reach the result. Unknown bounds
    /// return before the published value is read; nothing is copied.
    pub(crate) fn dominates(&self, bounds: Option<&SplitSortBounds>) -> bool {
        let best = self.best(bounds);
        if matches!(best, Best::Unknown) || self.version() == 0 {
            return false;
        }
        let Some(cutoff) = self.current() else {
            return false;
        };
        let cutoff = &cutoff.value;
        let order = match best {
            Best::Unknown => return false,
            Best::Empty => return true,
            Best::Null if cutoff.is_null() => Some(Ordering::Equal),
            Best::Null if self.primary().nulls_first => Some(Ordering::Less),
            Best::Null => Some(Ordering::Greater),
            Best::Value(value) => self.compare(value, cutoff),
        };
        order.is_some_and(|order| self.excludes_order(order))
    }

    /// [`Self::dominates`] for a split ranked by [`Self::split_order`].
    pub(crate) fn dominates_rank(&self, rank: &SplitRank) -> bool {
        if self.version() == 0 {
            return false;
        }
        match rank {
            SplitRank::Unknown => false,
            SplitRank::Empty => true,
            SplitRank::Best(best) => self.current().is_some_and(|cutoff| {
                self.compare(best, &cutoff.value)
                    .is_some_and(|order| self.excludes_order(order))
            }),
        }
    }

    /// [`Self::dominates`], counting each split it skips.
    pub(crate) fn excludes_split(&self, bounds: Option<&SplitSortBounds>) -> bool {
        let excluded = self.dominates(bounds);
        if excluded {
            self.pruned_splits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        excluded
    }

    pub(crate) fn pruned_splits(&self) -> u64 {
        self.pruned_splits
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// SQL order of two primary keys, or `None` when their types cannot be compared exactly.
    fn compare(&self, a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
        (a.is_null() || b.is_null() || a.data_type() == b.data_type())
            .then(|| compare_scalars_with_sort(a, b, self.primary()))
    }
}

/// Scheduling class of one storage split under a TopN cutoff.
pub(crate) enum SplitRank {
    Unknown,
    Best(ScalarValue),
    Empty,
}

impl SplitRank {
    fn class(&self) -> u8 {
        match self {
            Self::Unknown => 0,
            Self::Best(_) => 1,
            Self::Empty => 2,
        }
    }
}

#[cfg(test)]
mod tests {
    use goose_types::DataType;
    use goose_types::Field;

    use super::*;

    fn order(asc: bool, nulls_first: bool, keys: usize) -> Vec<SortExpr> {
        let field = Field::new("k", DataType::Int64, true);
        let other = Field::new("t", DataType::Int64, true);
        let mut exprs = vec![SortExpr::new(goose_ir::col_ref(&field), asc, nulls_first)];
        if keys > 1 {
            exprs.push(SortExpr::new(goose_ir::col_ref(&other), true, false));
        }
        exprs
    }

    fn bounds(lo: i64, hi: i64, nulls: bool) -> SplitSortBounds {
        SplitSortBounds {
            values: Some((ScalarValue::Int64(lo), ScalarValue::Int64(hi))),
            may_contain_nulls: nulls,
        }
    }

    #[test]
    fn topn_cutoff_only_tightens_and_respects_direction() {
        let cutoff = TopNCutoff::new(&order(false, false, 1), 10, None).unwrap();
        cutoff.publish(&ScalarValue::Int64(50));
        cutoff.publish(&ScalarValue::Int64(40));
        assert_eq!(cutoff.current().unwrap().value(), &ScalarValue::Int64(50));
        cutoff.publish(&ScalarValue::Int64(70));
        assert_eq!(cutoff.current().unwrap().value(), &ScalarValue::Int64(70));
        assert_eq!(cutoff.version(), 2);
        // DESC: the best value of a split is its maximum.
        assert!(cutoff.excludes_split(Some(&bounds(0, 69, false))));
        // A single key cannot improve on an equal value.
        assert!(cutoff.excludes_split(Some(&bounds(0, 70, false))));
        assert!(!cutoff.excludes_split(Some(&bounds(0, 71, false))));
        assert!(!cutoff.excludes_split(None));
        assert_eq!(cutoff.pruned_splits(), 2);
        assert!(TopNCutoff::new(&order(true, false, 1), 0, None).is_none());
    }

    #[test]
    fn topn_cutoff_keeps_ties_on_secondary_keys_nulls_and_nan() {
        let tied = TopNCutoff::new(&order(true, false, 2), 3, None).unwrap();
        assert!(!tied.excludes_split(Some(&bounds(9, 9, false))));
        tied.publish(&ScalarValue::Int64(5));
        assert!(!tied.excludes_split(Some(&bounds(5, 9, false))));
        assert!(tied.excludes_split(Some(&bounds(6, 9, false))));
        // NULLS LAST: a NULL-only split is worse than any value.
        let nulls_only = SplitSortBounds {
            values: None,
            may_contain_nulls: true,
        };
        assert!(tied.excludes_split(Some(&nulls_only)));

        // NULLS FIRST: a split that may hold NULLs can always win.
        let first = TopNCutoff::new(&order(true, true, 1), 3, None).unwrap();
        first.publish(&ScalarValue::Int64(1));
        assert!(!first.excludes_split(Some(&bounds(100, 200, true))));
        assert!(first.excludes_split(Some(&bounds(100, 200, false))));

        // NaN sorts above every value, so a DESC split whose maximum is NaN stays.
        let field = Field::new("f", DataType::Float64, true);
        let desc = [SortExpr::new(goose_ir::col_ref(&field), false, false)];
        let floats = TopNCutoff::new(&desc, 1, None).unwrap();
        floats.publish(&ScalarValue::Float64(f64::INFINITY));
        let nan = SplitSortBounds {
            values: Some((ScalarValue::Float64(0.0), ScalarValue::Float64(f64::NAN))),
            may_contain_nulls: false,
        };
        assert!(!floats.excludes_split(Some(&nan)));
        let finite = SplitSortBounds {
            values: Some((ScalarValue::Float64(0.0), ScalarValue::Float64(1.0))),
            may_contain_nulls: false,
        };
        assert!(floats.excludes_split(Some(&finite)));
        // Bounds of another type are never compared.
        let other = bounds(0, 1, false);
        assert!(!floats.excludes_split(Some(&other)));
    }

    #[test]
    fn topn_split_order_puts_unknown_bounds_first_then_best_values() {
        let cutoff = TopNCutoff::new(&order(false, false, 1), 5, None).unwrap();
        let mut ranks = [
            Some(bounds(0, 10, false)),
            None,
            Some(bounds(0, 30, false)),
            Some(SplitSortBounds {
                values: None,
                may_contain_nulls: false,
            }),
            Some(bounds(0, 20, false)),
        ]
        .iter()
        .enumerate()
        .map(|(i, b)| (i, cutoff.split_order(b.clone())))
        .collect::<Vec<_>>();
        ranks.sort_by(|a, b| cutoff.rank_cmp(&a.1, &b.1));
        let order: Vec<_> = ranks.iter().map(|(i, _)| *i).collect();
        assert_eq!(order, vec![1, 2, 4, 0, 3]);
    }

    #[test]
    fn topn_cutoff_orders_signed_zeros_and_infinities_and_charges_its_value() {
        let field = Field::new("f", DataType::Float64, true);
        let asc = [SortExpr::new(goose_ir::col_ref(&field), true, false)];
        let split = |lo: f64, hi: f64| SplitSortBounds {
            values: Some((ScalarValue::Float64(lo), ScalarValue::Float64(hi))),
            may_contain_nulls: false,
        };
        let pool = MemoryPool::new(1 << 20);
        let cutoff = TopNCutoff::new(&asc, 4, Some(pool.clone())).unwrap();
        cutoff.publish(&ScalarValue::Float64(0.0));
        assert!(pool.reserved_bytes() > 0);
        // -0.0 equals 0.0 in SQL order, so neither improves on the other.
        assert!(cutoff.excludes_split(Some(&split(-0.0, 5.0))));
        assert!(!cutoff.excludes_split(Some(&split(-1.0, 5.0))));
        assert!(!cutoff.excludes_split(Some(&split(f64::NEG_INFINITY, f64::NAN))));
        assert!(cutoff.excludes_split(Some(&split(f64::INFINITY, f64::NAN))));
        let version = cutoff.version();
        cutoff.publish(&ScalarValue::Float64(-0.0));
        assert_eq!(cutoff.version(), version);
        cutoff.publish(&ScalarValue::Float64(f64::NEG_INFINITY));
        assert_eq!(cutoff.version(), version + 1);
        assert!(cutoff.excludes_split(Some(&split(f64::MIN, 0.0))));
        assert!(cutoff.excludes_split(Some(&split(f64::NEG_INFINITY, 0.0))));
        drop(cutoff);
        assert_eq!(pool.reserved_bytes(), 0);

        // A value whose copy cannot be charged is never published.
        let tiny = MemoryPool::new(1);
        let refused = TopNCutoff::new(&asc, 4, Some(tiny.clone())).unwrap();
        refused.publish(&ScalarValue::Float64(1.0));
        assert_eq!(refused.version(), 0);
        assert!(refused.current().is_none());
        assert!(!refused.excludes_split(Some(&split(5.0, 6.0))));
        assert_eq!(tiny.reserved_bytes(), 0);
        assert!(TopNCutoff::new(&[], 4, None).is_none());
    }

    /// A driver still holding an older cutoff keeps that value's charge alive after a
    /// smaller, tighter value replaces it; the last reader releases it.
    #[test]
    fn topn_cutoff_older_value_keeps_its_charge_until_its_last_reader_drops() {
        let field = Field::new("s", DataType::Utf8, true);
        let asc = [SortExpr::new(goose_ir::col_ref(&field), true, false)];
        let pool = MemoryPool::new(1 << 20);
        let cutoff = TopNCutoff::new(&asc, 2, Some(pool.clone())).unwrap();
        let long = ScalarValue::Utf8("z".repeat(4_096));
        let short = ScalarValue::Utf8("a".to_owned());
        let long_bytes = scalar_slice_bytes(std::slice::from_ref(&long));
        let short_bytes = scalar_slice_bytes(std::slice::from_ref(&short));
        cutoff.publish(&long);
        let held = cutoff.current().unwrap();
        assert_eq!(pool.reserved_bytes(), long_bytes);
        cutoff.publish(&short);
        assert_eq!(cutoff.current().unwrap().value(), &short);
        assert_eq!(held.value(), &long);
        assert_eq!(pool.reserved_bytes(), long_bytes + short_bytes);
        let reader = Arc::clone(&held);
        drop(held);
        assert_eq!(pool.reserved_bytes(), long_bytes + short_bytes);
        drop(reader);
        assert_eq!(pool.reserved_bytes(), short_bytes);
        drop(cutoff);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
