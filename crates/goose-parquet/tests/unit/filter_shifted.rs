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
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::filter::test_utils::Shift;

#[test]
fn bounds_must_prove_both_endpoints_and_the_inverse_representable() {
    let e = binary(
        lit(5i64),
        BinaryOp::Lt,
        binary(col("k"), BinaryOp::Add, lit(2i64)),
    );
    let mut s = Shift::parse(&e).unwrap();
    s.arithmetic_type = &DataType::Int64;
    assert!(matches!(
        s.invert(
            &ScalarValue::Int64(-8),
            &ScalarValue::Int64(9),
            &DataType::Int64
        ),
        Some(EarlyPredicate::Cmp {
            op: BinaryOp::Gt,
            lit: ScalarValue::Int64(3)
        })
    ));
    assert!(
        s.invert(
            &ScalarValue::Int64(0),
            &ScalarValue::Int64(i64::MAX),
            &DataType::Int64
        )
        .is_none()
    );
    s.delta = -2;
    assert!(
        s.invert(
            &ScalarValue::Int64(i64::MIN),
            &ScalarValue::Int64(0),
            &DataType::Int64
        )
        .is_none()
    );
    s.bound = i128::from(i64::MAX);
    assert!(
        s.invert(
            &ScalarValue::Int64(0),
            &ScalarValue::Int64(10),
            &DataType::Int64
        )
        .is_none()
    );
}
