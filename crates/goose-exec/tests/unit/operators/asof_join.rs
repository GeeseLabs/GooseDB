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
use goose_exec::test_utils::operators::asof_join::*;
use goose_exec::test_utils::spill_buffer::BatchStream;
use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn asof_cursor_adopts_evaluated_keys_at_the_live_byte_limit() {
    let schema = Schema::new(vec![goose_ir::Field::new("t", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::new_constant(ScalarValue::Int64(1), 1)],
    )
    .unwrap();
    let run = |limit| {
        let mut cursor = Cursor::new(
            BatchStream::from_references(vec![batch.clone()]),
            vec![goose_ir::lit("k".repeat(64 << 10))],
            goose_ir::col("t"),
            schema.clone(),
        );
        // Isolate adoption from the one-time program admission.
        drop(cursor.keys.eval(&batch).unwrap());
        let pool = MemoryPool::new(limit);
        assert!(cursor.ensure_batch(Some(pool.clone()), &|| Ok(())).unwrap());
        let live = pool.reserved_bytes();
        assert!(live >= 64 << 10);
        assert_eq!(pool.peak_bytes(), live);
        drop(cursor);
        assert_eq!(pool.reserved_bytes(), 0);
        live
    };
    let live = run(1 << 20);
    assert_eq!(run(live), live);
}

#[test]
fn computed_asof_cursors_match_interpreted_predecessors() {
    use goose_exec::test_utils::expr_eval::eval_expr;
    use goose_ir::BinaryOp;
    use goose_ir::Field;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;

    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let group = binary(col("x"), BinaryOp::IntDiv, lit(10_i64));
    let time = binary(col("x"), BinaryOp::Add, lit(1_i64));
    let side = |values: &[i64]| {
        let values = values
            .iter()
            .copied()
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        let groups = eval_expr(&group, &batch).unwrap();
        let times = eval_expr(&time, &batch).unwrap();
        let rows = values
            .into_iter()
            .enumerate()
            .map(|(i, v)| (groups.get_scalar(i), times.get_scalar(i), v))
            .collect::<Vec<_>>();
        let input =
            BatchStream::from_references((0..batch.num_rows).map(|i| batch.slice(i, 1)).collect());
        (
            Cursor::new(input, vec![group.clone()], time.clone(), schema.clone()),
            rows,
        )
    };
    let (left, probes) = side(&[1, 4, 11, 15]);
    let (right, build) = side(&[2, 3, 10, 12, 14]);
    let mut merge = AsofMerge {
        left,
        right,
        best: None,
        pool: None,
        batch_size: 2,
        output_schema: Arc::new(schema.clone()),
        left_columns: vec![],
        right_columns: vec![0],
        right_types: vec![DataType::Int64],
        join_type: AsofJoinType::Left,
        match_op: AsofMatchOp::GtEq,
    };
    for (group, time, _) in probes {
        let expected = build
            .iter()
            .rev()
            .find(|(g, t, _)| *g == group && cmp_value(t, &time).unwrap().is_le())
            .map_or(ScalarValue::Null(DataType::Int64), |row| row.2.clone());
        assert_eq!(
            merge.next(&|| Ok(())).unwrap().unwrap().get_row(0),
            [expected]
        );
    }
}
