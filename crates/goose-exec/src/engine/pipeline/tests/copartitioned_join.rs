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

//! Tests for co-partitioned `HashAgg`-to-`HashJoin` execution.

use std::sync::Arc;

use goose_io::DiskSpillRuntime;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::config::ExecutionConfig;
use crate::engine::ExecutionContext;
use crate::engine::execute_node;
use crate::memory_pool::MemoryPool;
use crate::metrics::ExecutionProfileNode;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

fn collect_sorted_rows(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> (Vec<Vec<ScalarValue>>, ExecutionProfileNode) {
    let (batches, profile) = execute_node(plan, ctx, &mut None).expect("execute_node");
    let mut rows = Vec::new();
    for batch in batches {
        let n = batch.active_rows();
        let ncols = batch.schema.len();
        for r in 0..n {
            let mut row = Vec::with_capacity(ncols);
            for c in 0..ncols {
                row.push(batch.column(c).get_scalar(r));
            }
            rows.push(row);
        }
    }
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    (rows, profile)
}

fn has_operator_substr(node: &ExecutionProfileNode, needle: &str) -> bool {
    node.operator.contains(needle) || node.children.iter().any(|c| has_operator_substr(c, needle))
}

fn sum_expr(col_name: &str) -> Expr {
    Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![goose_ir::col(col_name)],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
    }
}

fn make_agg_join(
    left_rows: Vec<Vec<ScalarValue>>,
    right_rows: Vec<Vec<ScalarValue>>,
    key_types: &[DataType],
    join_type: JoinType,
    null_equals_null: Vec<bool>,
    reverse_right_keys: bool,
    with_sum: bool,
) -> PhysicalPlan {
    let build_side_plan = |prefix: &str, rows: Vec<Vec<ScalarValue>>, reverse: bool| {
        let mut in_fields: Vec<Field> = key_types
            .iter()
            .enumerate()
            .map(|(i, dt)| Field::new(format!("{prefix}_k{i}"), dt.clone(), true))
            .collect();
        if with_sum {
            in_fields.push(Field::new(format!("{prefix}_v"), DataType::Int64, true));
        }
        let in_schema = Schema::new(in_fields);
        let values = PhysicalPlan::Values {
            schema: in_schema.clone(),
            rows,
        };
        let key_indices: Vec<usize> = if reverse {
            (0..key_types.len()).rev().collect()
        } else {
            (0..key_types.len()).collect()
        };
        let group_exprs: Vec<Expr> = key_indices
            .iter()
            .map(|&i| goose_ir::col(format!("{prefix}_k{i}")))
            .collect();
        let mut agg_fields: Vec<Field> = key_indices
            .iter()
            .map(|&i| Field::new(format!("{prefix}_k{i}"), key_types[i].clone(), true))
            .collect();
        let aggr_exprs = if with_sum {
            agg_fields.push(Field::new(format!("{prefix}_s"), DataType::Int64, true));
            vec![sum_expr(&format!("{prefix}_v"))]
        } else {
            vec![]
        };
        let agg_schema = Schema::new(agg_fields);
        let agg = PhysicalPlan::HashAgg {
            input: Box::new(values),
            group_exprs,
            aggr_exprs,
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: agg_schema,
        };
        if reverse {
            let mut proj_exprs: Vec<Expr> = (0..key_types.len())
                .map(|i| goose_ir::col(format!("{prefix}_k{i}")))
                .collect();
            let mut proj_fields: Vec<Field> = key_types
                .iter()
                .enumerate()
                .map(|(i, dt)| Field::new(format!("{prefix}_k{i}"), dt.clone(), true))
                .collect();
            if with_sum {
                proj_exprs.push(goose_ir::col(format!("{prefix}_s")));
                proj_fields.push(Field::new(format!("{prefix}_s"), DataType::Int64, true));
            }
            PhysicalPlan::Project {
                input: Box::new(agg),
                exprs: proj_exprs,
                schema: Schema::new(proj_fields),
            }
        } else {
            agg
        }
    };

    let left = build_side_plan("l", left_rows, false);
    let right = build_side_plan("r", right_rows, reverse_right_keys);
    let on: Vec<(Expr, Expr)> = (0..key_types.len())
        .map(|i| {
            (
                goose_ir::col(format!("l_k{i}")),
                goose_ir::col(format!("r_k{i}")),
            )
        })
        .collect();
    let out_fields = match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti => left.schema().fields,
        JoinType::RightSemi => right.schema().fields,
        _ => {
            let mut f = left.schema().fields;
            f.extend(right.schema().fields);
            f
        }
    };
    PhysicalPlan::HashJoin {
        left: Box::new(left),
        right: Box::new(right),
        build_side: Default::default(),
        join_type,
        on,
        filter: None,
        null_equals_null,
        schema: Schema::new(out_fields),
        output_projection: None,
    }
}

/// Reference execution via standard HashJoin (forces non-candidate by adding a trivial `1 = 1`
/// residual filter, which is semantically identical for all join types).
fn make_reference_plan(plan: &PhysicalPlan) -> PhysicalPlan {
    let PhysicalPlan::HashJoin {
        left,
        right,
        build_side,
        join_type,
        on,
        null_equals_null,
        schema,
        output_projection,
        ..
    } = plan
    else {
        unreachable!()
    };
    PhysicalPlan::HashJoin {
        left: left.clone(),
        right: right.clone(),
        build_side: build_side.clone(),
        join_type: *join_type,
        on: on.clone(),
        filter: Some(Expr::Literal(ScalarValue::Boolean(true))),
        null_equals_null: null_equals_null.clone(),
        schema: schema.clone(),
        output_projection: output_projection.clone(),
    }
}

#[test]
fn copartitioned_all_join_types_i64_including_out_of_index_and_nulls() {
    // Populate >= 80 dense keys [0..80] so right I64KeyStore builds its direct-mapped `index`,
    // plus sparse outlier keys (10_000_000, -5_000_000) outside `index`'s range, plus NULLs.
    let mut left_rows = Vec::new();
    let mut right_rows = Vec::new();
    for k in 0..90i64 {
        left_rows.push(vec![ScalarValue::Int64(k), ScalarValue::Int64(1)]);
        left_rows.push(vec![ScalarValue::Int64(k), ScalarValue::Int64(2)]);
    }
    for k in 20..110i64 {
        right_rows.push(vec![ScalarValue::Int64(k), ScalarValue::Int64(10)]);
    }
    // Outliers outside dense index range on both sides
    left_rows.push(vec![ScalarValue::Int64(10_000_000), ScalarValue::Int64(7)]);
    right_rows.push(vec![ScalarValue::Int64(10_000_000), ScalarValue::Int64(9)]);
    left_rows.push(vec![ScalarValue::Int64(-5_000_000), ScalarValue::Int64(4)]);
    right_rows.push(vec![ScalarValue::Int64(-7_000_000), ScalarValue::Int64(5)]);
    // NULL keys on both sides
    left_rows.push(vec![
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Int64(100),
    ]);
    right_rows.push(vec![
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Int64(200),
    ]);

    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 16,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);

    let join_types = [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
    ];
    for &jt in &join_types {
        for &null_eq in &[false, true] {
            let plan = make_agg_join(
                left_rows.clone(),
                right_rows.clone(),
                &[DataType::Int64],
                jt,
                vec![null_eq],
                false,
                true,
            );
            let ref_plan = make_reference_plan(&plan);
            let (got, profile) = collect_sorted_rows(&plan, &ctx);
            let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
            assert!(
                has_operator_substr(&profile, "co-partitioned"),
                "expected co-partitioned profile for {jt:?}"
            );
            assert_eq!(got, expected, "mismatch for I64 {jt:?} null_eq={null_eq}");
        }
    }
}

#[test]
fn copartitioned_utf8_inline_and_out_of_line_with_nulls() {
    let make_str = |i: usize, long: bool| -> ScalarValue {
        if long {
            ScalarValue::Utf8(format!("long_out_of_line_key_prefix_{i:06}"))
        } else {
            ScalarValue::Utf8(format!("k{i}"))
        }
    };
    let mut left_rows = Vec::new();
    let mut right_rows = Vec::new();
    for i in 0..40 {
        left_rows.push(vec![make_str(i, i % 2 == 0), ScalarValue::Int64(i as i64)]);
    }
    for i in 15..55 {
        right_rows.push(vec![
            make_str(i, i % 2 == 0),
            ScalarValue::Int64((i * 10) as i64),
        ]);
    }
    left_rows.push(vec![
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Int64(1),
    ]);
    right_rows.push(vec![
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Int64(2),
    ]);

    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 8,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);

    for &jt in &[
        JoinType::Inner,
        JoinType::Full,
        JoinType::Left,
        JoinType::Right,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
    ] {
        for &null_eq in &[false, true] {
            let plan = make_agg_join(
                left_rows.clone(),
                right_rows.clone(),
                &[DataType::Utf8],
                jt,
                vec![null_eq],
                false,
                true,
            );
            let ref_plan = make_reference_plan(&plan);
            let (got, profile) = collect_sorted_rows(&plan, &ctx);
            let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
            assert!(has_operator_substr(&profile, "co-partitioned"));
            assert_eq!(got, expected, "mismatch for Utf8 {jt:?} null_eq={null_eq}");
        }
    }
}

#[test]
fn copartitioned_multi_key_packed_and_columns_reordered_and_mixed_nulls() {
    // 1) PackedSmall (Int32, Int32) with right keys reversed via Project + mixed null_equals_null.
    let mut l_int = Vec::new();
    let mut r_int = Vec::new();
    for i in 0..50i32 {
        l_int.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Int32(i % 7),
            ScalarValue::Int64(1),
        ]);
    }
    for i in 20..70i32 {
        r_int.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Int32(i % 7),
            ScalarValue::Int64(3),
        ]);
    }
    // NULL in col 0, NULL in col 1, NULL in both
    for (a, b) in [
        (ScalarValue::Null(DataType::Int32), ScalarValue::Int32(5)),
        (ScalarValue::Int32(999), ScalarValue::Null(DataType::Int32)),
        (
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Null(DataType::Int32),
        ),
    ] {
        l_int.push(vec![a.clone(), b.clone(), ScalarValue::Int64(11)]);
        r_int.push(vec![a, b, ScalarValue::Int64(22)]);
    }

    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 16,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);

    for null_eq in [vec![false, false], vec![true, false], vec![true, true]] {
        let plan = make_agg_join(
            l_int.clone(),
            r_int.clone(),
            &[DataType::Int32, DataType::Int32],
            JoinType::Full,
            null_eq.clone(),
            true,
            true,
        );
        let ref_plan = make_reference_plan(&plan);
        let (got, profile) = collect_sorted_rows(&plan, &ctx);
        let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
        assert!(has_operator_substr(&profile, "co-partitioned"));
        assert_eq!(got, expected, "PackedSmall mismatch null_eq={null_eq:?}");
    }

    // 2) Columns / non-static-packed (Int32, Utf8) with reordered right keys.
    let mut l_mix = Vec::new();
    let mut r_mix = Vec::new();
    for i in 0..30i32 {
        l_mix.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Utf8(format!("multi_col_long_value_{i:04}")),
        ]);
    }
    for i in 10..40i32 {
        r_mix.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Utf8(format!("multi_col_long_value_{i:04}")),
        ]);
    }
    l_mix.push(vec![
        ScalarValue::Int32(500),
        ScalarValue::Null(DataType::Utf8),
    ]);
    r_mix.push(vec![
        ScalarValue::Int32(500),
        ScalarValue::Null(DataType::Utf8),
    ]);

    for null_eq in [vec![false, false], vec![false, true]] {
        let plan = make_agg_join(
            l_mix.clone(),
            r_mix.clone(),
            &[DataType::Int32, DataType::Utf8],
            JoinType::Full,
            null_eq.clone(),
            true,
            false,
        );
        let ref_plan = make_reference_plan(&plan);
        let (got, profile) = collect_sorted_rows(&plan, &ctx);
        let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
        assert!(has_operator_substr(&profile, "co-partitioned"));
        assert_eq!(
            got, expected,
            "Row (Int32, Utf8) mismatch null_eq={null_eq:?}"
        );
    }
}

#[test]
fn copartitioned_empty_sides_and_distinct() {
    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 16,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);

    let some_rows = vec![
        vec![ScalarValue::Int64(1)],
        vec![ScalarValue::Int64(1)],
        vec![ScalarValue::Int64(2)],
    ];
    for (l, r) in [
        (vec![], some_rows.clone()),
        (some_rows.clone(), vec![]),
        (vec![], vec![]),
    ] {
        for &jt in &[
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftAnti,
        ] {
            let plan = make_agg_join(
                l.clone(),
                r.clone(),
                &[DataType::Int64],
                jt,
                vec![false],
                false,
                false,
            );
            let ref_plan = make_reference_plan(&plan);
            let (got, _) = collect_sorted_rows(&plan, &ctx);
            let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
            assert_eq!(got, expected, "empty-side mismatch for {jt:?}");
        }
    }

    // Distinct(partial=false) on both sides
    let l_schema = Schema::new(vec![Field::new("lk", DataType::Int64, true)]);
    let r_schema = Schema::new(vec![Field::new("rk", DataType::Int64, true)]);
    let left = PhysicalPlan::Distinct {
        input: Box::new(PhysicalPlan::Values {
            schema: l_schema.clone(),
            rows: vec![
                vec![ScalarValue::Int64(1)],
                vec![ScalarValue::Int64(1)],
                vec![ScalarValue::Int64(2)],
            ],
        }),
        partial: false,
    };
    let right = PhysicalPlan::Distinct {
        input: Box::new(PhysicalPlan::Values {
            schema: r_schema.clone(),
            rows: vec![
                vec![ScalarValue::Int64(2)],
                vec![ScalarValue::Int64(3)],
                vec![ScalarValue::Int64(3)],
            ],
        }),
        partial: false,
    };
    let plan = PhysicalPlan::HashJoin {
        left: Box::new(left),
        right: Box::new(right),
        build_side: Default::default(),
        join_type: JoinType::Full,
        on: vec![(goose_ir::col("lk"), goose_ir::col("rk"))],
        filter: None,
        null_equals_null: vec![false],
        schema: Schema::new(vec![l_schema.field(0).clone(), r_schema.field(0).clone()]),
        output_projection: None,
    };
    let ref_plan = make_reference_plan(&plan);
    let (got, profile) = collect_sorted_rows(&plan, &ctx);
    let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
    assert!(has_operator_substr(&profile, "co-partitioned"));
    assert_eq!(got, expected);
}

#[test]
fn copartitioned_tight_pool_falls_back_cleanly_with_exact_parity() {
    let pad = "x".repeat(4096);
    let mut left_rows = Vec::new();
    let mut right_rows = Vec::new();
    for i in 0..3500i32 {
        left_rows.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Utf8(format!("spill_payload_key_{i:06}_{pad}")),
        ]);
    }
    for i in 1000..4500i32 {
        right_rows.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Utf8(format!("spill_payload_key_{i:06}_{pad}")),
        ]);
    }
    let plan = make_agg_join(
        left_rows,
        right_rows,
        &[DataType::Int32, DataType::Utf8],
        JoinType::Full,
        vec![false, false],
        true,
        false,
    );
    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 1,
        batch_size: 64,
        ..Default::default()
    };
    let unbounded = ExecutionContext::local(&config, &catalog);
    let (expected, unbounded_profile) = collect_sorted_rows(&plan, &unbounded);
    assert!(has_operator_substr(&unbounded_profile, "co-partitioned"));

    // Tight bounded pool (16 MiB) + spill runtime forces the `grace-spill` fallback without OOM
    // and must match unbounded results row-for-row.
    let dir = tempfile::tempdir().expect("tempdir");
    let pool = MemoryPool::new(16 << 20);
    let spill = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let mut bounded = ExecutionContext::local(&config, &catalog);
    bounded.memory_pool = Some(pool);
    bounded.spill_runtime = Some(spill);
    let (got, bounded_profile) = collect_sorted_rows(&plan, &bounded);
    assert!(
        has_operator_substr(&bounded_profile, "grace-spill"),
        "expected grace-spill fallback under tight 16 MiB pool, got: {}",
        bounded_profile.operator
    );
    assert_eq!(got, expected);
}
