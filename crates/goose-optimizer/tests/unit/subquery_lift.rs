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

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_optimizer::test_utils::subquery::*;

#[test]
fn scalar_key_visits_inherited_wide_schemas_once() {
    const N: usize = 4096;
    let schema = Schema::new(
        (0..N)
            .map(|i| Field::new(format!("k{i}"), DataType::Int64, false))
            .collect(),
    );
    let output = schema.project(&[0]).unwrap();
    let mut plan = LogicalPlan::Values {
        schema,
        rows: vec![],
    };
    for _ in 0..N {
        plan = LogicalPlan::Limit {
            input: Box::new(plan),
            skip: 0,
            fetch: Some(1),
        };
    }
    let scalar = Expr::ScalarSubquery(Box::new(LogicalPlan::Project {
        input: Box::new(plan),
        exprs: vec![col_ref(output.field(0))],
        schema: output,
    }));
    TEST_IDENTITY_PLANS.set(0);
    TEST_IDENTITY_SCHEMAS.set(0);
    TEST_IDENTITY_FIELDS.set(0);
    let (_, identity) = subquery_key(&scalar);
    assert_eq!(TEST_IDENTITY_PLANS.get(), N + 2);
    assert_eq!(TEST_IDENTITY_SCHEMAS.get(), 2);
    assert_eq!(TEST_IDENTITY_FIELDS.get(), N + 1);
    assert_eq!(identity.schema_field_count(), N + 1);
}

#[test]
fn scalar_key_records_each_schema_and_literal_once() {
    let key = |f: f32, decimal| {
        let plan = LogicalPlan::Project {
            input: Box::new(LogicalPlan::Values {
                schema: Schema::new(vec![Field::new("d", DataType::Decimal(5, 1), false)]),
                rows: vec![vec![decimal]],
            }),
            exprs: vec![lit(f)],
            schema: Schema::new(vec![Field::new("f", DataType::Float32, false)]),
        };
        subquery_key(&Expr::ScalarSubquery(Box::new(plan)))
    };
    let original = key(-0.0, ScalarValue::Decimal128(10, 5, 1));
    assert_eq!(original.1.schema_count(), 2);
    assert_eq!(original.1.literal_count(), 2);
    assert!(original == key(-0.0, ScalarValue::Decimal128(10, 5, 1)));
    assert!(original != key(0.0, ScalarValue::Decimal128(10, 5, 1)));
    assert!(original != key(-0.0, ScalarValue::Decimal128(1, 5, 0)));
}
