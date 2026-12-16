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

use goose_exec::test_utils::operators::hash_agg::moments::*;
use goose_ir::AggFunc;
use goose_ir::ScalarValue;

#[test]
fn partial_states_align_distinct_exact_origins_and_read_floating_states() {
    let mut left = Moments::default();
    let mut right = Moments::default();
    let x = ScalarValue::Int64(1 << 53);
    let next = ScalarValue::Int64((1 << 53) + 1);
    let y = ScalarValue::Decimal128(999999999999999999999998, 25, 2);
    let smaller = ScalarValue::Decimal128(999999999999999999999996, 25, 2);
    left.add_values(&x, &y);
    right.add_values(&next, &smaller);
    let mut merged = Moments::decode(&left.encode()).unwrap();
    let partial = Moments::decode(&right.encode()).unwrap();
    assert!(merged.merge(&partial));
    assert_eq!(merged.finish(AggFunc::VarPop), Some(0.25));
    // The two points are perfectly anti-correlated; the fixed two-state merge and
    // `xy / sqrt(xx) / sqrt(yy)` round to one ULP above -1.
    assert_eq!(merged.finish(AggFunc::Corr), Some(-0.9999999999999999));
    let mut floating = Moments::default();
    floating.add(1.0, 2.0);
    let bytes = floating.encode();
    assert_eq!(bytes.len(), 48);
    assert_eq!(
        Moments::decode(&bytes).unwrap().finish(AggFunc::VarPop),
        Some(0.0)
    );
}

#[test]
fn merging_singletons_keeps_large_representable_variance() {
    let mut left = Moments::default();
    let mut right = Moments::default();
    left.add(-8e153, -8e153);
    right.add(8e153, 8e153);
    assert!(left.merge(&right));
    let variance = left.finish(AggFunc::VarPop).unwrap();
    assert_eq!(variance, 6.4e307);
}
