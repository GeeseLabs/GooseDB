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

use goose_io::DiskSpillRuntime;
use goose_ir::col;
use goose_types::Field;
use goose_value::ScalarValue::Int64;

use super::*;

fn schema(names: &[&str]) -> Schema {
    Schema::new(
        names
            .iter()
            .map(|&name| Field::new(name, DataType::Int64, true))
            .collect(),
    )
}
fn exchange(id: u64, names: &[&str]) -> Box<PhysicalPlan> {
    Box::new(PhysicalPlan::ExchangeSource {
        exchange_id: id,
        schema: schema(names),
        has_filter_or_reduction: true,
        estimated_base_rows: None,
    })
}
fn plan() -> PhysicalPlan {
    let agg = |func| Expr::Aggregate {
        func,
        args: vec![col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
    };
    PhysicalPlan::HashJoin {
        left: exchange(1, &["k"]),
        right: Box::new(PhysicalPlan::HashAgg {
            input: exchange(2, &["p", "low", "high"]),
            group_exprs: vec![col("p")],
            aggr_exprs: vec![agg(AggFunc::Min), agg(AggFunc::Max)],
            mode: HashAggMode::Final,
            schema: schema(&["p", "lo", "hi"]),
            default_key_positions: vec![],
            default_groups: vec![],
        }),
        build_side: BuildSide::Right,
        join_type: JoinType::Inner,
        on: vec![(col("k"), col("p"))],
        null_equals_null: vec![false],
        output_projection: None,
        filter: None,
        schema: schema(&["k", "p", "lo", "hi"]),
    }
}

fn batch(schema: &Schema, cols: &[&[Option<i64>]]) -> RowVector {
    let cols = cols
        .iter()
        .map(|values| {
            let values: Vec<_> = values
                .iter()
                .map(|&v| v.map_or(ScalarValue::Null(DataType::Int64), Int64))
                .collect();
            Arc::new(Vector::from_scalars(&DataType::Int64, &values).unwrap())
        })
        .collect();
    RowVector::new(Arc::new(schema.clone()), cols).unwrap()
}

fn run(extra: usize, budget: usize, paired: bool) -> (Vec<Vec<ScalarValue>>, String, u64) {
    let tmp = tempfile::tempdir().unwrap();
    let rt = Arc::new(DiskSpillRuntime::new(tmp.path().to_path_buf()));
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let pool = MemoryPool::new(budget);
    let catalog = HashMap::new();
    let mut ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(rt);
    ctx.paired_exchanges = paired.then_some([2, 1]);
    let opened = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let observed = opened.clone();
    ctx.exchange_override = Some(Arc::new(move |node| {
        let PhysicalPlan::ExchangeSource {
            exchange_id,
            schema,
            ..
        } = node
        else {
            return None;
        };
        assert_eq!(observed[*exchange_id as usize - 1].fetch_add(1, Relaxed), 0);
        if *exchange_id == 1 {
            let mut second = vec![Some(0), Some(2), Some(4)];
            second.extend(std::iter::repeat_n(Some(99), extra));
            Some(vec![
                batch(schema, &[&[Some(0), Some(1), None, Some(3)]]),
                batch(schema, &[&second]),
            ])
        } else {
            let a = Some(i64::MIN);
            let b = Some(i64::MAX);
            let first = batch(
                schema,
                &[
                    &[Some(0), Some(1), Some(2), None],
                    &[Some(8), None, b, a],
                    &[Some(8), None, b, b],
                ],
            );
            let second = batch(
                schema,
                &[&[Some(0), Some(3), Some(42)], &[a, a, a], &[b, a, b]],
            );
            Some(vec![first, second])
        }
    }));
    let (batches, profile) = execute_node(&plan(), &ctx, &mut None).unwrap();
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|b| b.active_indices().map(|i| b.get_row(i)))
        .collect();
    rows.sort_unstable();
    assert!(opened.iter().all(|n| n.load(Relaxed) == 1));
    assert_eq!(pool.reserved_bytes(), 0);
    (
        rows,
        profile.operator,
        profile.children[0].metrics.spilled_bytes,
    )
}

#[test]
fn merge_partial_extrema_only_for_candidates_and_keep_null_groups() {
    let (rows, name, _) = run(0, 4 << 20, true);
    assert!(name.contains("candidate extrema"), "{name}");
    let extremes = vec![Int64(0), Int64(0), Int64(i64::MIN), Int64(i64::MAX)];
    let null = ScalarValue::Null(DataType::Int64);
    assert_eq!(
        rows,
        vec![
            extremes.clone(),
            extremes,
            vec![Int64(1), Int64(1), null.clone(), null],
            vec![Int64(2), Int64(2), Int64(i64::MAX), Int64(i64::MAX)],
            vec![Int64(3), Int64(3), Int64(i64::MIN), Int64(i64::MIN)],
        ]
    );
    let (ordinary, original, _) = run(0, 4 << 20, false);
    assert!(!original.contains("candidate extrema"));
    assert_eq!(rows, ordinary);
}

#[test]
fn index_refusal_after_second_batch_replays_prefix_once() {
    let (expected, _, _) = run(0, 4 << 20, false);
    // A second batch takes the worst-case candidate index past the pool allowance.
    // It repeats key zero from the first batch and carries non-matching filler.
    let (rows, name, spilled) = run(16_384, 4 << 20, true);
    assert!(!name.contains("candidate extrema"), "{name}");
    assert!(spilled > 0);
    assert_eq!(rows, expected);
}
