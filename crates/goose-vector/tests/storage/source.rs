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

use goose_ir::Schema;
use goose_vector::*;
#[test]
fn memory_bounds_ignore_nulls_and_cover_all_batches() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Vector;

    for ty in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ] {
        let schema = Schema::new(vec![Field::new("x", ty.clone(), true)]);
        let batch = |n| {
            let values = [
                ScalarValue::Null(ty.clone()),
                ScalarValue::from_integer(n, &ty).unwrap(),
            ];
            RowVector::new(
                Arc::new(schema.clone()),
                vec![Vector::from_scalars(&ty, &values).unwrap()],
            )
            .unwrap()
        };
        let lo = if ty.is_signed_integer() { -7 } else { 1 };
        let hi = if ty == DataType::UInt64 {
            i128::from(u64::MAX)
        } else {
            99
        };
        let table = MemoryTableSource::new("t", schema.clone(), vec![batch(hi), batch(lo)]);
        assert_eq!(table.integer_bounds("x"), Some((lo, hi)));
        assert_eq!(table.integer_bounds("other"), None);
        let nulls =
            RowVector::new(Arc::new(schema.clone()), vec![Vector::new_null(ty, 2)]).unwrap();
        assert_eq!(
            MemoryTableSource::new("t", schema, vec![nulls]).integer_bounds("x"),
            None
        );
    }
}
