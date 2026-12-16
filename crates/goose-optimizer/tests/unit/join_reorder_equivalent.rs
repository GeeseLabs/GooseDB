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

use std::collections::BTreeSet;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::stats::CardinalityEstimate;
use goose_optimizer::test_utils::join_reorder::EquiEdge;
use goose_optimizer::test_utils::join_reorder::equivalent::*;
use goose_optimizer::test_utils::join_reorder::subset_estimates;

fn scans(types: [DataType; 3]) -> Vec<LogicalPlan> {
    types
        .into_iter()
        .enumerate()
        .map(|(i, dt)| {
            LogicalPlan::TableScan(TableScanSpec::new(
                format!("t{i}"),
                Schema::new(vec![
                    Field::new(format!("k{i}"), dt, true).with_id(goose_ir::next_column_id()),
                ]),
            ))
        })
        .collect()
}

fn path(leaves: &[LogicalPlan], pairs: &[(usize, usize)]) -> Vec<EquiEdge> {
    pairs
        .iter()
        .map(|&(a, b)| EquiEdge {
            left_leaf: a,
            right_leaf: b,
            left_expr: col_ref(leaves[a].schema().field(0)),
            right_expr: col_ref(leaves[b].schema().field(0)),
        })
        .collect()
}

#[test]
fn equivalent_bases_share_connected_fanout_estimates() {
    let leaves = scans([DataType::Int64, DataType::Int64, DataType::Int64]);
    let estimates = [CardinalityEstimate {
        base_rows: 100.,
        est_rows: 100.,
    }; 3];
    let chain = path(&leaves, &[(0, 1), (1, 2)]);
    let star = path(&leaves, &[(0, 2), (1, 2)]);
    let (cn, mut cr) = subset_estimates(&estimates, &chain);
    let (sn, mut sr) = subset_estimates(&estimates, &star);
    // The chain sees a real M:N segment that the PK-centered spelling hides.
    cr[7] = 8_000.;
    sr[7] = 100.;
    // {0,2} is disconnected in the chain. Its Cartesian estimate is irrelevant.
    cr[5] = 1_000_000.;
    sr[5] = 60.;
    let joined = common_rows(&[(chain, cn, cr), (star, sn, sr)], |_, _| {});
    assert_eq!((joined[5], joined[7]), (60., 8_000.));
}

#[test]
fn independent_domains_keep_single_changes_before_bounded_combinations() {
    let schema = Schema::new(
        (0..5)
            .map(|i| Field::new(format!("k{i}"), DataType::Int64, false))
            .collect(),
    );
    let leaves: Vec<_> = (0..3)
        .map(|_| LogicalPlan::Values {
            schema: schema.with_global_ids(),
            rows: vec![],
        })
        .collect();
    for (count, expected) in [(0, 0), (1, 2), (2, 8), (5, 8)] {
        let mut edges: Vec<_> = (0..count)
            .flat_map(|slot| {
                [(0, 1), (1, 2)].map(|(a, b)| EquiEdge {
                    left_leaf: a,
                    right_leaf: b,
                    left_expr: col_ref(leaves[a].schema_ref().field(slot)),
                    right_expr: col_ref(leaves[b].schema_ref().field(slot)),
                })
            })
            .collect();
        let alternatives = bases(&leaves, &mut edges);
        assert_eq!(alternatives.len(), expected);
        let centers: Vec<_> = alternatives
            .iter()
            .map(|basis| {
                basis
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|pair| {
                        (0..3)
                            .find(|&i| pair.iter().all(|e| i == e.left_leaf || i == e.right_leaf))
                            .unwrap()
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        let single: Vec<_> = (0..count)
            .flat_map(|i| {
                [0, 2].map(move |center| {
                    let mut v = vec![1; count];
                    v[i] = center;
                    v
                })
            })
            .take(expected)
            .collect();
        assert!(centers.starts_with(&single));
        assert_eq!(centers.iter().collect::<BTreeSet<_>>().len(), expected);
        if count == 2 {
            assert_eq!(
                centers[4..],
                [vec![0, 0], vec![0, 2], vec![2, 0], vec![2, 2]]
            );
        }
    }
}

#[test]
fn triangle_bases_preserve_only_independent_predicates() {
    let leaves = scans([DataType::Int64, DataType::Int64, DataType::Int64]);
    for pairs in [vec![(0, 1), (1, 2)], vec![(2, 0), (1, 0), (2, 1)]] {
        let mut input = path(&leaves, &pairs);
        let candidates = bases(&leaves, &mut input);
        assert_eq!(candidates.len(), 2);
        let mut layouts = BTreeSet::new();
        for basis in std::iter::once(input).chain(candidates) {
            assert_eq!(basis.len(), 2);
            assert_eq!(
                goose_optimizer::test_utils::join_reorder::components(3, basis.clone()).len(),
                1
            );
            layouts.insert(
                basis
                    .iter()
                    .map(|e| (e.left_leaf.min(e.right_leaf), e.left_leaf.max(e.right_leaf)))
                    .collect::<BTreeSet<_>>(),
            );
        }
        assert_eq!(layouts.len(), 3);
    }
    for types in [
        [DataType::Int32, DataType::Int64, DataType::Int64],
        [DataType::Float64, DataType::Float64, DataType::Float64],
        [DataType::Variant, DataType::Variant, DataType::Variant],
        [
            DataType::Decimal(9, 2),
            DataType::Decimal(9, 3),
            DataType::Decimal(9, 2),
        ],
    ] {
        let leaves = scans(types);
        let mut edges = path(&leaves, &[(0, 1), (1, 2)]);
        assert!(bases(&leaves, &mut edges).is_empty());
        assert_eq!(edges.len(), 2);
    }
}
