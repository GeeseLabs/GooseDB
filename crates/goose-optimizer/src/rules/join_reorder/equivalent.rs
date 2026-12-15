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

//! Equivalent predicate bases for small, ordinary inner-join components.
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::*;

type Slot = (usize, usize);

fn classes(schemas: &[Schema], edges: &[EquiEdge]) -> Vec<(Vec<Slot>, BTreeSet<usize>)> {
    let mut neighbors = BTreeMap::<Slot, Vec<(Slot, usize)>>::new();
    for (i, edge) in edges.iter().enumerate() {
        let left = &schemas[edge.left_leaf];
        let right = &schemas[edge.right_leaf];
        let (Some(a), Some(b)) = (
            goose_ir::properties::column_slot(&edge.left_expr, left),
            goose_ir::properties::column_slot(&edge.right_expr, right),
        ) else {
            continue;
        };
        let dt = &left.field(a).data_type;
        if dt != &right.field(b).data_type
            || *dt == goose_types::DataType::Null
            || !super::super::equivalence::is_substitutable_eq_type(dt)
        {
            continue;
        }
        let (a, b) = ((edge.left_leaf, a), (edge.right_leaf, b));
        neighbors.entry(a).or_default().push((b, i));
        neighbors.entry(b).or_default().push((a, i));
    }
    let mut assigned = BTreeSet::new();
    let mut classes = Vec::new();
    for &start in neighbors.keys() {
        if !assigned.insert(start) {
            continue;
        }
        let mut members = vec![start];
        let mut originals = BTreeSet::new();
        let mut next = 0;
        while next < members.len() {
            for &(slot, i) in &neighbors[&members[next]] {
                originals.insert(i);
                if assigned.insert(slot) {
                    members.push(slot);
                }
            }
            next += 1;
        }
        members.sort_unstable();
        classes.push((members, originals));
    }
    classes
}

pub(super) fn domain_sizes(
    leaves: &[LogicalPlan],
    edges: &[EquiEdge],
    estimates: &[CardinalityEstimate],
) -> HashMap<(usize, ColumnId), f64> {
    let schemas: Vec<_> = leaves.iter().map(LogicalPlan::schema).collect();
    let mut sizes = HashMap::new();
    for (members, _) in classes(&schemas, edges) {
        let smallest = members
            .iter()
            .map(|&(i, _)| estimates[i].base_rows)
            .fold(f64::INFINITY, f64::min);
        for (i, slot) in members {
            let id = schemas[i].field(slot).column_id();
            if id.is_bound() {
                sizes.insert((i, id), smallest);
            }
        }
    }
    sizes
}

/// A connected tree of ordinary equalities imposes exactly the same constraint
/// as its clique, including rejection of NULLs. Vary its center for costing;
/// never add a third predicate to a three-column equality chain.
pub(super) fn bases(leaves: &[LogicalPlan], edges: &mut Vec<EquiEdge>) -> Vec<Vec<EquiEdge>> {
    prepare_bases(leaves, edges, None)
}
pub(super) fn prepare_bases(
    leaves: &[LogicalPlan],
    edges: &mut Vec<EquiEdge>,
    admission: Option<&[CardinalityEstimate]>,
) -> Vec<Vec<EquiEdge>> {
    const MAX_BASES: usize = 8;
    if !(3..=8).contains(&leaves.len()) || !(2..=24).contains(&edges.len()) {
        return Vec::new();
    }
    let schemas: Vec<_> = leaves.iter().map(LogicalPlan::schema).collect();
    let mut used = BTreeSet::new();
    let mut domains = Vec::new();
    let classes = classes(&schemas, edges);
    if classes.iter().map(|(_, edges)| edges.len()).sum::<usize>() != edges.len() {
        return Vec::new();
    }
    for (members, originals) in classes {
        // Two keys on one leaf can imply a row-level filter within that leaf.
        // This rule only varies predicates between separate inputs.
        if members.len() < 3 || members.windows(2).any(|w| w[0].0 == w[1].0) {
            continue;
        }
        let star = |(center, col): Slot| {
            members
                .iter()
                .filter(|&&(leaf, _)| leaf != center)
                .map(|&(leaf, other)| EquiEdge {
                    left_leaf: center,
                    right_leaf: leaf,
                    left_expr: col_ref(schemas[center].field(col)),
                    right_expr: col_ref(schemas[leaf].field(other)),
                })
                .collect::<Vec<_>>()
        };
        let basis: Vec<_> = if let Some(ests) = admission {
            let center = members
                .iter()
                .min_by(|a, b| {
                    ests[a.0]
                        .est_rows
                        .total_cmp(&ests[b.0].est_rows)
                        .then_with(|| {
                            admission_leaf(&leaves[a.0]).cmp(&admission_leaf(&leaves[b.0]))
                        })
                })
                .unwrap();
            star(*center)
        } else if originals.len() == members.len() - 1 {
            originals.iter().map(|&i| edges[i].clone()).collect()
        } else {
            // The user supplied a redundant cycle. Keep a spanning tree.
            star(members[0])
        };
        let choices = members
            .iter()
            .filter(|_| admission.is_none())
            .filter(|&&(leaf, _)| {
                !basis
                    .iter()
                    .all(|e| e.left_leaf == leaf || e.right_leaf == leaf)
            })
            .copied()
            .map(star)
            .collect::<Vec<_>>();
        used.extend(originals);
        domains.push(std::iter::once(basis).chain(choices).collect::<Vec<_>>());
    }
    if domains.is_empty() {
        return Vec::new();
    }
    let fixed: Vec<_> = edges
        .iter()
        .enumerate()
        .filter(|(i, _)| !used.contains(i))
        .map(|(_, e)| e.clone())
        .collect();
    let build = |choices: &[usize]| {
        let mut result = fixed.clone();
        for (domain, &choice) in domains.iter().zip(choices) {
            result.extend_from_slice(&domain[choice]);
        }
        result
    };
    // Breadth first keeps the existing single-domain alternatives ahead of
    // combinations. Increasing domain indices give each assignment one path.
    let mut assignments = vec![(vec![0; domains.len()], 0)];
    let mut parent = 0;
    'search: while parent < assignments.len() {
        for (i, domain) in domains.iter().enumerate().skip(assignments[parent].1) {
            for choice in 1..domain.len() {
                let mut selected = assignments[parent].0.clone();
                selected[i] = choice;
                assignments.push((selected, i + 1));
                if assignments.len() == MAX_BASES + 1 {
                    break 'search;
                }
            }
        }
        parent += 1;
    }
    *edges = build(&assignments[0].0);
    assignments.iter().skip(1).map(|(v, _)| build(v)).collect()
}

pub(super) fn reachable(set: usize, neighbors: &[usize]) -> bool {
    let mut reached = 1 << set.trailing_zeros();
    loop {
        let next = reached | (neighbors[reached] & set);
        if next == reached {
            break;
        }
        reached = next;
    }
    reached == set
}

pub(super) fn common_rows(
    graphs: &[(Vec<EquiEdge>, Vec<usize>, Vec<f64>)],
    mut chosen: impl FnMut(usize, usize),
) -> Vec<f64> {
    let mut common = vec![0_f64; graphs[0].2.len()];
    for (basis, (_, neighbors, rows)) in graphs.iter().enumerate() {
        for set in 1..rows.len() {
            if rows[set] > common[set] && reachable(set, neighbors) {
                common[set] = rows[set];
                chosen(basis, set);
            }
        }
    }
    common
}

#[cfg(test)]
mod tests {
    use goose_ir::TableScanSpec;
    use goose_types::DataType;
    use goose_types::Field;

    use super::*;

    fn scans(types: [DataType; 3]) -> Vec<LogicalPlan> {
        types
            .into_iter()
            .enumerate()
            .map(|(i, dt)| {
                LogicalPlan::TableScan(TableScanSpec::new(
                    format!("t{i}"),
                    Schema::new(vec![
                        Field::new(format!("k{i}"), dt, true)
                            .with_id(goose_types::next_column_id()),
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
                                .find(|&i| {
                                    pair.iter().all(|e| i == e.left_leaf || i == e.right_leaf)
                                })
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
                assert_eq!(super::super::components(3, basis.clone()).len(), 1);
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
}
