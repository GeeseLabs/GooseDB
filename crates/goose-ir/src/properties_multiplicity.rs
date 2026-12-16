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
