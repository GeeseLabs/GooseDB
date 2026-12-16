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

use goose_exec::filter_sample::MAX_SAMPLE_ROWS;
use goose_exec::filter_sample::normalize_sample_filters;
use goose_exec::filter_sample::sample_filter_selectivity;
use goose_exec::filter_sample::sample_predicate_key;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col_typed;
use goose_ir::lit;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::Vector;

fn compare(name: &str, op: BinaryOp, value: i64) -> Expr {
    binary(col_typed(None, name, DataType::Int64), op, lit(value))
}

/// Two copies of `i % 10`, so equal literals match together and differing ones never do.
fn correlated(rows: i64, batch: i64) -> MemoryTableSource {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]);
    let batches = (0..rows / batch)
        .map(|chunk| {
            let values: Vec<_> = (chunk * batch..(chunk + 1) * batch)
                .map(|i| ScalarValue::Int64(i % 10))
                .collect();
            let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
            RowVector::new(Arc::new(schema.clone()), vec![column.clone(), column]).unwrap()
        })
        .collect();
    MemoryTableSource::new("t", schema, batches)
}

#[test]
fn measures_the_joint_fraction_of_correlated_columns() {
    let source = correlated(200_000, 10_000);
    let both = binary(
        compare("a", BinaryOp::Eq, 3),
        BinaryOp::And,
        compare("b", BinaryOp::Eq, 3),
    );
    let sample = sample_filter_selectivity(&source, &normalize_sample_filters(&[both])).unwrap();
    assert!(sample.sampled_rows <= MAX_SAMPLE_ROWS as u64, "{sample:?}");
    assert!((0.09..=0.11).contains(&sample.fraction), "{sample:?}");
    let disjoint = [compare("a", BinaryOp::Eq, 3), compare("b", BinaryOp::Eq, 4)];
    let none = sample_filter_selectivity(&source, &normalize_sample_filters(&disjoint)).unwrap();
    assert_eq!(none.matched_rows, 0);
    assert!(none.fraction < 1e-3, "{none:?}");
}

#[test]
fn rejects_unknown_columns_and_orders_terms() {
    let source = correlated(20_000, 10_000);
    assert!(sample_filter_selectivity(&source, &[compare("z", BinaryOp::Eq, 1)]).is_none());
    let (b, a) = (compare("b", BinaryOp::Eq, 1), compare("a", BinaryOp::Gt, 0));
    let left = normalize_sample_filters(&[binary(b.clone(), BinaryOp::And, a.clone())]);
    let right = normalize_sample_filters(&[a, b]);
    assert_eq!(left, right);
    assert_eq!(sample_predicate_key(&left), sample_predicate_key(&right));
}
