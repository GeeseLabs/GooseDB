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

use goose_ir::BinaryOp;
use goose_ir::ScalarValue;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::decoder::test_utils::compiled_pred::*;

#[test]
fn intersect_integer_bounds_before_decoding() {
    let cmp = |op, n| EarlyPredicate::Cmp {
        op,
        lit: ScalarValue::Int64(n),
    };
    let p = [
        cmp(BinaryOp::GtEq, 3),
        cmp(BinaryOp::Lt, 9),
        cmp(BinaryOp::Gt, 4),
    ];
    assert!(matches!(
        CompiledI32::compile(&p),
        Some(CompiledI32::SingleBetween { lo: 5, hi: 8 })
    ));
    assert!(matches!(
        CompiledI64::compile(&p),
        Some(CompiledI64::SingleBetween { lo: 5, hi: 8 })
    ));
    for p in [
        [cmp(BinaryOp::Gt, i64::MAX), cmp(BinaryOp::LtEq, i64::MAX)],
        [cmp(BinaryOp::Lt, i64::MIN), cmp(BinaryOp::GtEq, i64::MIN)],
    ] {
        assert!(matches!(
            CompiledI64::compile(&p),
            Some(CompiledI64::AlwaysFalse)
        ));
    }
    let p = [
        cmp(BinaryOp::Gt, i32::MAX as i64),
        cmp(BinaryOp::LtEq, i64::MAX),
    ];
    assert!(matches!(
        CompiledI32::compile(&p),
        Some(CompiledI32::AlwaysFalse)
    ));
    assert!(matches!(
        CompiledI64::compile(&p),
        Some(CompiledI64::SingleBetween { .. })
    ));
}
