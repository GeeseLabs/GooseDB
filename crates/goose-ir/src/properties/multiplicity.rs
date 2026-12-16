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

//! Upper and lower row counts and candidate keys proven by relational multiplicity.
use super::LogicalProperties as Facts;
use super::equal_key_slots;
use super::is_substitutable_eq_type;
use super::non_null_domain;
use super::nullable_domain;
use crate::BinaryOp;
use crate::Expr;
use crate::JoinType;
use crate::Schema;

fn product(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(0), _) | (_, Some(0)) => Some(0),
        (Some(a), Some(b)) => a.checked_mul(b),
        _ => None,
    }
}

fn tighter(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => a.or(b),
    }
}

fn append_side(out: &mut Facts, side: Facts, offset: usize, nullable: bool) {
    if nullable {
        for (i, d) in side.domains {
            out.record_domain(offset + i, nullable_domain(&d));
        }
    } else {
        out.non_null
            .extend(side.non_null.into_iter().map(|i| offset + i));
        out.domains
            .extend(side.domains.into_iter().map(|(i, d)| (offset + i, d)));
        out.constants
            .extend(side.constants.into_iter().map(|(i, v)| (offset + i, v)));
        out.equivalences.extend(
            side.equivalences
                .into_iter()
                .map(|c| c.into_iter().map(|i| offset + i).collect()),
        );
    }
}

fn null_safe_key_slots(residual: Option<&Expr>, ls: &Schema, rs: &Schema) -> Vec<(usize, usize)> {
    let Some(expr) = residual else {
        return Vec::new();
    };
    crate::split_conjunction(expr.clone())
        .into_iter()
        .filter_map(|term| {
            let Expr::BinaryExpr {
                left,
                op: BinaryOp::IsNotDistinctFrom,
                right,
                ..
            } = &term
            else {
                return None;
            };
            super::equal_slots(left, right, ls, rs)
                .or_else(|| super::equal_slots(right, left, ls, rs))
        })
        .collect()
}

fn semi(
    mut out: Facts,
    other: Facts,
    schema: &Schema,
    keys: impl Iterator<Item = (usize, usize)>,
    null_safe_keys: impl Iterator<Item = (usize, usize)>,
) -> Facts {
    out.min_rows = 0;
    out.ordering.clear();
    if other.is_contradictory() {
        out.max_rows = Some(0);
    }
    for (a, b) in keys {
        let dt = &schema.field(a).data_type;
        let mut d = non_null_domain(dt);
        if is_substitutable_eq_type(dt)
            && let Some(other) = other.domain(b)
        {
            d = d.intersect(other);
        }
        out.tighten_domain(a, d);
    }
    for (a, b) in null_safe_keys {
        let dt = &schema.field(a).data_type;
        if is_substitutable_eq_type(dt) {
            out.tighten_domain(a, other.domain_or_all(b, dt));
        }
    }
    out.propagate_equivalences();
    out
}

/// Joining on a unique key can copy a row at most once. A coercion may
/// collapse distinct input keys, so only equal-type direct key pairs count.
pub(super) fn join(
    kind: JoinType,
    on: &[(Expr, Expr)],
    residual: Option<&Expr>,
    (ls, rs): (&Schema, &Schema),
    schema: &Schema,
    mut l: Facts,
    r: Facts,
) -> Facts {
    use JoinType::*;
    l.ordering.clear();
    match kind {
        LeftSemi => {
            return semi(
                l,
                r,
                ls,
                equal_key_slots(on, &[], ls, rs),
                null_safe_key_slots(residual, ls, rs).into_iter(),
            );
        }
        RightSemi => {
            return semi(
                r,
                l,
                rs,
                equal_key_slots(on, &[], ls, rs).map(|(a, b)| (b, a)),
                null_safe_key_slots(residual, ls, rs)
                    .into_iter()
                    .map(|(a, b)| (b, a)),
            );
        }
        LeftAnti => {
            l.min_rows = 0;
            return l;
        }
        LeftMark | LeftMarkIn => return l,
        Single => {
            // A correlated probe may miss even on a nonempty build. Only expose payload
            // slots present in the output schema, excluding hidden correlation keys.
            let nullable = r.min_rows == 0 || !on.is_empty() || residual.is_some();
            for (i, field) in schema.fields.iter().skip(ls.len()).enumerate() {
                let d = r.domain_or_all(i, &field.data_type);
                l.record_domain(ls.len() + i, if nullable { nullable_domain(&d) } else { d });
            }
            return l;
        }
        Full => {
            let mut out = Facts {
                min_rows: l.min_rows.max(r.min_rows),
                ..Facts::default()
            };
            append_side(&mut out, l, 0, true);
            append_side(&mut out, r, ls.len(), true);
            return out;
        }
        _ => {}
    }
    let (lk, rk): (Vec<_>, Vec<_>) = equal_key_slots(on, &[], ls, rs).unzip();
    let one_left = l.unique_on(&lk);
    let one_right = r.unique_on(&rk);
    let mut max_rows = product(
        l.max_rows.map(|n| if kind == Right { n.max(1) } else { n }),
        r.max_rows.map(|n| if kind == Left { n.max(1) } else { n }),
    );
    let mut keys = Vec::new();
    if one_right && kind != Right {
        max_rows = tighter(max_rows, l.max_rows);
        keys.extend(l.candidate_keys().map(<[usize]>::to_vec));
    }
    if one_left && kind != Left {
        max_rows = tighter(max_rows, r.max_rows);
        keys.extend(
            r.candidate_keys()
                .map(|key| key.iter().map(|i| i + ls.len()).collect()),
        );
    }
    if matches!(kind, Inner | Cross) && !one_left && !one_right {
        for a in l.candidate_keys() {
            for b in r.candidate_keys() {
                keys.push(
                    a.iter()
                        .copied()
                        .chain(b.iter().map(|i| i + ls.len()))
                        .collect(),
                );
            }
        }
    }
    let min_rows = match kind {
        Left => l.min_rows,
        Right => r.min_rows,
        _ if on.is_empty() && residual.is_none() => l.min_rows.saturating_mul(r.min_rows),
        _ => 0,
    };
    let mut result = Facts {
        min_rows,
        max_rows,
        ..Facts::default()
    };
    append_side(&mut result, l, 0, kind == Right);
    append_side(&mut result, r, ls.len(), kind == Left);
    if matches!(kind, Inner | Cross) {
        for (a, b) in lk.into_iter().zip(rk) {
            result.add_equivalence(a, ls.len() + b, &ls.field(a).data_type);
        }
        if let Some(pred) = residual {
            result.apply_filter_predicate(pred, &ls.merge(rs));
        } else {
            result.propagate_equivalences();
        }
    }
    result.set_candidate_keys(keys);
    result
}

pub(super) fn union(inputs: impl Iterator<Item = Facts>, schema: &Schema) -> Facts {
    let inputs: Vec<_> = inputs.collect();
    let mut min_rows = inputs.first().map_or(0, |p| p.min_rows);
    let mut max_rows = inputs.first().map_or(Some(0), |p| p.max_rows);
    for input in inputs.iter().skip(1) {
        min_rows = min_rows.saturating_add(input.min_rows);
        max_rows = max_rows
            .zip(input.max_rows)
            .and_then(|(a, b)| a.checked_add(b));
    }
    let mut out = Facts {
        min_rows,
        max_rows,
        ..Facts::default()
    };
    for (i, f) in schema.fields.iter().enumerate() {
        let dt = &f.data_type;
        let domain = super::union_domains(
            dt,
            inputs
                .iter()
                .filter(|p| !p.is_contradictory())
                .map(|p| p.domain_or_all(i, dt)),
        );
        out.record_domain(i, domain);
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::CteDef;
    use crate::DataType;
    use crate::Field;
    use crate::LogicalPlan;
    use crate::ScalarValue;
    use crate::SortExpr;
    use crate::col;
    use crate::domain::ProvenDomain;

    fn values(name: &str, keys: &[Option<i64>], distinct: bool) -> LogicalPlan {
        let input = LogicalPlan::Values {
            schema: Schema::new(vec![Field::new(name, DataType::Int64, true)]),
            rows: keys
                .iter()
                .map(|key| vec![key.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)])
                .collect(),
        };
        if distinct {
            LogicalPlan::distinct(input)
        } else {
            input
        }
    }

    #[test]
    fn join_domains_follow_matching_and_null_extension() {
        use JoinType::*;
        let left = values("l", &[Some(1), Some(2)], false);
        let join = |join_type, keys: &[Option<i64>], on: bool| {
            let right = values("r", keys, false);
            let schema = match join_type {
                LeftSemi | LeftAnti => left.schema(),
                RightSemi => right.schema(),
                _ => left.schema().merge(&right.schema()),
            };
            Facts::derive(&LogicalPlan::Join {
                left: Box::new(left.clone()),
                right: Box::new(right),
                kind: join_type.into(),
                schema,
                on: if on {
                    vec![(col("l"), col("r"))]
                } else {
                    vec![]
                },
                filter: None,
            })
        };
        let keys = &[Some(2), Some(3)];
        let inner = join(Inner, keys, true);
        assert_eq!(inner.equivalences, vec![vec![0, 1]]);
        for i in 0..2 {
            assert!(inner.is_non_null(i));
            assert_eq!(inner.constants[&i], ScalarValue::Int64(2));
        }
        assert!(join(Inner, &[Some(3)], true).is_contradictory());
        for kind in [Left, Right, Full] {
            let p = join(kind, keys, true);
            for (i, preserved) in [kind == Left, kind == Right].into_iter().enumerate() {
                assert_eq!(p.is_non_null(i), preserved);
                assert_eq!(p.domain(i).unwrap().may_be_null(), !preserved);
            }
            assert!(p.equivalences.is_empty());
        }
        for kind in [LeftSemi, RightSemi] {
            assert_eq!(join(kind, keys, true).constants[&0], ScalarValue::Int64(2));
        }
        assert_eq!(
            join(LeftAnti, keys, true).domains,
            Facts::derive(&left).domains
        );
        assert!(join(Single, &[Some(1)], false).is_non_null(1));
        assert!(!join(Single, &[Some(1)], true).is_non_null(1));
        assert_eq!(
            join(Single, &[], false).domain(1),
            Some(&ProvenDomain::null_only(DataType::Int64))
        );
    }

    #[test]
    fn set_domains_ignore_dead_union_inputs_and_match_nulls() {
        let a = values("x", &[Some(1), Some(2)], true);
        let b = values("x", &[Some(2), Some(4), None], false);
        let schema = a.schema();
        let dead = LogicalPlan::Limit {
            input: Box::new(b.clone()),
            skip: 0,
            fetch: Some(0),
        };
        let union = |inputs| {
            Facts::derive(&LogicalPlan::Union {
                inputs,
                schema: schema.clone(),
            })
        };
        let p = union(vec![a.clone(), dead.clone()]);
        assert!(p.is_non_null(0));
        assert_eq!(p.domains, Facts::derive(&a).domains);
        assert!(union(vec![dead]).domain(0).unwrap().is_empty());
        let p = union(vec![a.clone(), b.clone()]);
        assert!(!p.is_non_null(0));
        assert_eq!(p.domain(0).unwrap().ranges().len(), 2);
        let null_safe_join = |join_type: JoinType, left: LogicalPlan, right: LogicalPlan| {
            let ls = left.schema();
            let rs = right.schema();
            Facts::derive(&LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                kind: join_type.into(),
                on: vec![],
                filter: Some(crate::binary(
                    crate::col_ref(ls.field(0)),
                    BinaryOp::IsNotDistinctFrom,
                    crate::col_ref(rs.field(0)),
                )),
                schema: ls,
            })
        };
        let p = null_safe_join(JoinType::LeftSemi, a.clone(), b.clone());
        assert_eq!(p.constants[&0], ScalarValue::Int64(2));
        assert_eq!(
            null_safe_join(JoinType::LeftAnti, a.clone(), b.clone()).domains,
            Facts::derive(&a).domains
        );
        let p = null_safe_join(JoinType::LeftSemi, b, values("x", &[None], false));
        assert!(!p.is_non_null(0) && !p.is_contradictory());
    }

    #[test]
    fn join_bounds_and_uniqueness_hold_on_null_and_duplicate_bags() {
        let bags: &[&[Option<i64>]] = &[
            &[],
            &[None],
            &[Some(1)],
            &[Some(0), Some(0)],
            &[None, None, Some(0), Some(1)],
        ];
        for (unique_left, unique_right) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            for &a in bags {
                for &b in bags {
                    let left = values("l", a, unique_left);
                    let right = values("r", b, unique_right);
                    let schema = left.schema().merge(&right.schema());
                    let effective = |list: &[Option<i64>], distinct| {
                        let mut keys = list.to_vec();
                        if distinct {
                            keys.sort();
                            keys.dedup();
                        }
                        keys
                    };
                    let a = effective(a, unique_left);
                    let b = effective(b, unique_right);
                    for kind in [
                        JoinType::Inner,
                        JoinType::Left,
                        JoinType::Right,
                        JoinType::Full,
                    ] {
                        let plan = LogicalPlan::Join {
                            left: Box::new(left.clone()),
                            right: Box::new(right.clone()),
                            kind: kind.into(),
                            on: vec![(col("l"), col("r"))],
                            filter: None,
                            schema: schema.clone(),
                        };
                        let mut rows = vec![];
                        for &x in &a {
                            let mut matched = false;
                            for &y in &b {
                                if x.is_some() && x == y {
                                    matched = true;
                                    rows.push([x, y]);
                                }
                            }
                            if !matched && matches!(kind, JoinType::Left | JoinType::Full) {
                                rows.push([x, None]);
                            }
                        }
                        if matches!(kind, JoinType::Right | JoinType::Full) {
                            for &y in &b {
                                if y.is_none() || !a.contains(&y) {
                                    rows.push([None, y]);
                                }
                            }
                        }
                        let p = Facts::derive(&plan);
                        assert!(
                            p.min_rows <= rows.len() && p.max_rows.is_none_or(|n| rows.len() <= n)
                        );
                        for key in p.candidate_keys() {
                            let projected: BTreeSet<_> = rows
                                .iter()
                                .map(|r| key.iter().map(|&i| r[i]).collect::<Vec<_>>())
                                .collect();
                            assert_eq!(projected.len(), rows.len());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn set_multiplicity_and_materialization_across_scoped_ctes() {
        let v = values("v", &[Some(1), Some(1), Some(1)], false);
        let u = values("v", &[Some(2)], false);
        let schema = v.schema();
        let plans = vec![v.clone(), u.clone()];
        let union_all = LogicalPlan::Union {
            inputs: plans.clone(),
            schema: schema.clone(),
        };
        let p_all = Facts::derive(&union_all);
        assert_eq!(
            (p_all.min_rows, p_all.max_rows, p_all.unique_on(&[0])),
            (4, Some(4), false)
        );
        let p_distinct = Facts::derive(&LogicalPlan::distinct(union_all));
        assert_eq!(
            (
                p_distinct.min_rows,
                p_distinct.max_rows,
                p_distinct.unique_on(&[0])
            ),
            (1, Some(4), true)
        );
        let null_safe_semi = LogicalPlan::Join {
            left: Box::new(v.clone()),
            right: Box::new(u.clone()),
            kind: JoinType::LeftSemi.into(),
            on: vec![],
            filter: Some(crate::binary(
                col("v"),
                BinaryOp::IsNotDistinctFrom,
                col("v"),
            )),
            schema: schema.clone(),
        };
        let p_semi = Facts::derive(&null_safe_semi);
        assert_eq!(
            (p_semi.min_rows, p_semi.max_rows, p_semi.unique_on(&[0])),
            (0, Some(0), true)
        );
        let p_anti_distinct = Facts::derive(&LogicalPlan::distinct(LogicalPlan::Join {
            left: Box::new(v.clone()),
            right: Box::new(u),
            kind: JoinType::LeftAnti.into(),
            on: vec![],
            filter: Some(crate::binary(
                col("v"),
                BinaryOp::IsNotDistinctFrom,
                col("v"),
            )),
            schema: schema.clone(),
        }));
        assert_eq!(
            (
                p_anti_distinct.min_rows,
                p_anti_distinct.max_rows,
                p_anti_distinct.unique_on(&[0])
            ),
            (0, Some(3), true)
        );
        let reference = |id| LogicalPlan::CteRef {
            id,
            schema: schema.clone(),
        };
        let sort = LogicalPlan::Sort {
            input: Box::new(v),
            exprs: vec![SortExpr::new(col("v"), true, false)],
        };
        let plan = LogicalPlan::WithCtes {
            ctes: vec![
                CteDef {
                    materialized: false,
                    id: 1,
                    plan: sort,
                },
                CteDef {
                    materialized: false,
                    id: 2,
                    plan: reference(1),
                },
            ],
            body: Box::new(reference(2)),
        };
        let p = Facts::derive(&plan);
        assert_eq!((p.min_rows, p.max_rows), (3, Some(3)));
        assert!(p.ordering.is_empty());
        assert!(p.is_non_null(0));
        assert_eq!(
            p.domain(0).unwrap().singleton_literal(),
            Some(ScalarValue::Int64(1))
        );
        assert!(p.infallible);
        let cyclic = std::collections::HashMap::from([(1, reference(2)), (2, reference(1))]);
        assert!(!crate::properties::evaluation_is_infallible(
            &reference(1),
            &cyclic
        ));
        assert_eq!(Facts::with_ctes(&reference(1), &cyclic).max_rows, None);
    }
}
