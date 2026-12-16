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

use std::sync::Arc;

use goose_exec::memory_pool::MemoryPool;
use goose_exec::test_utils::operators::sort::cutoff::*;
use goose_exec::test_utils::operators::sort::scalar_slice_bytes;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::SortExpr;
use goose_vector::SplitSortBounds;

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
