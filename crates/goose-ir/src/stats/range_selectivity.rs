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

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::HashSet;

use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;

use super::ColumnStatistics;
use super::Estimate;
use super::Provenance;
use crate::BinaryOp;
use crate::Expr;
use crate::domain::DomainCut as Cut;
use crate::domain::ObservedDomain;
use crate::domain::ProvenDomain;
use crate::properties::MAX_DOMAIN_RANGES;
use crate::properties::widen_domain;

/// Estimates conjunctions using column statistics and a fallback for terms without usable
/// statistics. Returns `None` when the caller can use its existing estimate for all terms.
pub fn estimate_filter_selectivity(
    filters: &[Expr],
    schema: &Schema,
    column_stats: impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    fallback: impl Fn(&Expr) -> f64,
) -> Option<f64> {
    with_frequency(filters, schema, column_stats, |_, _| None, fallback)
}

fn with_frequency(
    filters: &[Expr],
    schema: &Schema,
    column_stats: impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    frequency: impl Fn(&Field, &ScalarValue) -> Option<f64>,
    fallback: impl Fn(&Expr) -> f64,
) -> Option<f64> {
    conjunction_fraction(filters, schema, &column_stats, &frequency, |e| {
        (fallback(e), Provenance::PredicateDefault)
    })
    .map(|x| x.0)
}

/// Add branch estimates only when a common column equals a different non-NULL
/// literal in every arm. Disjointness is proven; selectivity inside each arm
/// still uses the existing estimates for conjunctions.
fn disjoint_branch_fraction(
    term: &Expr,
    schema: &Schema,
    column_stats: &impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    frequency: &impl Fn(&Field, &ScalarValue) -> Option<f64>,
) -> Option<(f64, Provenance)> {
    let arms = super::bounds::disjunction_arms(term);
    if arms.len() < 2 {
        return None;
    }
    let mut discriminators = BTreeMap::<usize, HashSet<ScalarValue>>::new();
    for (i, arm) in arms.iter().enumerate() {
        let mut points = BTreeMap::new();
        for term in crate::split_conjunction((*arm).clone()) {
            if let Some((i, d)) = ProvenDomain::from_predicate(&term, schema)
                && let Some(value) = d.singleton_literal()
            {
                points.insert(i, value);
            }
        }
        if i == 0 {
            discriminators.extend(points.into_iter().map(|(k, v)| (k, HashSet::from([v]))));
        } else {
            discriminators.retain(|k, values| points.remove(k).is_some_and(|v| values.insert(v)));
        }
        if discriminators.is_empty() {
            return None;
        }
    }
    let mut sum = 0.0;
    let mut source = None;
    for arm in arms {
        let mut missing = false;
        let (fraction, origin) = conjunction_fraction(
            std::slice::from_ref(arm),
            schema,
            column_stats,
            frequency,
            |_| {
                missing = true;
                (1.0, Provenance::PredicateDefault)
            },
        )?;
        sum += fraction;
        source = Some(origin.combine(source));
        if missing {
            return None;
        }
    }
    Some((sum.min(1.0), source?))
}

pub(super) fn conjunction_fraction(
    filters: &[Expr],
    schema: &Schema,
    column_stats: &impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    frequency: &impl Fn(&Field, &ScalarValue) -> Option<f64>,
    mut fallback: impl FnMut(&Expr) -> (f64, Provenance),
) -> Option<(f64, Provenance)> {
    let mut seen = HashSet::new();
    let mut columns = BTreeMap::<usize, (ColumnDistribution, ProvenDomain)>::new();
    let mut remaining = Vec::new();
    for term in filters.iter().cloned().flat_map(crate::split_conjunction) {
        if !seen.insert(term.clone()) {
            continue;
        }
        let estimated =
            ProvenDomain::from_predicate(&term, schema).and_then(|(index, condition)| {
                let field = schema.field(index);
                let condition = widen_domain(condition, MAX_DOMAIN_RANGES);
                let literal = super::literal_domain(&term, &field.name).is_some();
                if let Some((dist, previous)) = columns.get_mut(&index) {
                    if !dist.supports(&condition) {
                        return None;
                    }
                    *previous = widen_domain(previous.intersect(&condition), MAX_DOMAIN_RANGES);
                    dist.literal |= literal;
                } else {
                    let (stats, rows) = column_stats(field)?;
                    let mut dist = ColumnDistribution::new(stats, rows, field);
                    dist.literal = literal;
                    if !dist.supports(&condition) {
                        return None;
                    }
                    columns.insert(index, (dist, condition));
                }
                Some(())
            });
        if estimated.is_none() {
            remaining.push(term);
        }
    }
    let mut covered: HashSet<_> = columns
        .keys()
        .map(|&idx| schema.field(idx).column_id())
        .filter(|id| id.is_bound())
        .collect();
    let mut used_stats = !columns.is_empty();
    let mut other = 1.0;
    let mut source = None;
    for term in &remaining {
        let mut refs = HashSet::new();
        term.referenced_ids_in(schema, &mut refs);
        if let Some((fraction, origin)) = refs
            .is_disjoint(&covered)
            .then(|| disjoint_branch_fraction(term, schema, column_stats, frequency))
            .flatten()
        {
            covered.extend(refs);
            source = Some(origin.combine(source));
            other *= fraction;
            used_stats = true;
        } else {
            let (rate, origin) = fallback(term);
            source = Some(origin.combine(source));
            other *= rate;
        }
    }
    if !used_stats {
        return None;
    }
    for (index, (dist, condition)) in columns {
        let (rate, origin) = dist.selectivity(&condition, |v| frequency(schema.field(index), v));
        other *= rate;
        source = Some(origin.combine(source));
    }
    Some((other.clamp(0.0, 1.0), source?))
}

/// Fold a union of two overlapping closed numeric intervals using the same
/// lossless endpoint conversion and three-valued calculus as selectivity.
pub fn merge_closed_ranges(left: &Expr, right: &Expr, schema: &Schema) -> Option<Expr> {
    fn exact_number(dt: &DataType) -> bool {
        dt.is_integer() || matches!(dt, DataType::Decimal(..))
    }
    let arm = |expr: &Expr| {
        let comparison = |e: &Expr| matches!(e, Expr::BinaryExpr { op, .. } if op.is_comparison());
        match expr {
            Expr::Between { negated: false, .. } => {}
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } if comparison(left) && comparison(right) => {}
            _ => return None,
        }
        let domain = ProvenDomain::from_predicate(expr, schema)?;
        // A successful parse here proves that every operand is a column or literal.
        // Non-null exact numbers make the predicate two-valued away from a null key.
        let mut unsupported = |e: &Expr| matches!(e, Expr::Literal(v) if v.is_null() || !exact_number(&v.data_type()));
        (!expr.any_expr(&mut unsupported)).then_some(domain)
    };
    let ((i, a), (j, b)) = (arm(left)?, arm(right)?);
    let field = schema.field(i);
    if i != j || a.intersect(&b).is_empty() || !exact_number(&field.data_type) {
        return None;
    }
    let ranges = a.union(&b);
    let [range] = ranges.ranges() else {
        return None;
    };
    let (Cut::Before(lo), Cut::After(hi)) = (range.start(), range.end()) else {
        return None;
    };
    let mut column = crate::properties::resolved_col_ref(schema, i)?;
    // A unique bound ID fixes the slot independently of its display qualifier.
    // For ID-less fields only the spelling checked above is safe.
    if let Expr::Column { id, qualifier, .. } = &mut column
        && id.is_bound()
    {
        qualifier.clone_from(&field.qualifier);
    }
    Some(Expr::Between {
        expr: Box::new(column),
        low: Box::new(Expr::Literal(lo.clone())),
        high: Box::new(Expr::Literal(hi.clone())),
        negated: false,
    })
}

struct ColumnDistribution {
    bounds: Option<(ScalarValue, ScalarValue)>,
    observed: ObservedDomain,
    distinct: Option<Estimate<u64>>,
    nan_fraction: Option<f64>,
    default_nulls: bool,
    literal: bool,
    null_fraction: f64,
}

impl ColumnDistribution {
    fn new(stats: ColumnStatistics, rows: f64, field: &Field) -> Self {
        let observed = ObservedDomain::from_stats(&field.data_type, &stats, rows as u64);
        let bounds = stats.min_value.zip(stats.max_value).filter(|(lo, hi)| {
            lo.data_type() == field.data_type
                && hi.data_type() == field.data_type
                && lo
                    .sql_partial_cmp(hi)
                    .is_some_and(|ordering| !ordering.is_gt())
                && position(lo, lo, hi).is_some()
        });
        let null_fraction = if field.nullable {
            stats
                .null_count
                .filter(|_| rows.is_finite() && rows > 0.0)
                .map_or(0.05, |nulls| (nulls as f64 / rows).clamp(0.0, 1.0))
        } else {
            0.0
        };
        Self {
            bounds,
            observed,
            nan_fraction: stats
                .nan_count
                .map(|n| (n as f64 / rows.max(1.0)).min(1.0 - null_fraction)),
            distinct: stats.distinct_count.filter(|n| n.point().is_some()),
            default_nulls: field.nullable && stats.null_count.is_none(),
            literal: false,
            null_fraction,
        }
    }

    fn supports(&self, d: &ProvenDomain) -> bool {
        self.bounds.is_some()
            || self.observed.ranges().is_empty()
            || d.ranges().is_empty()
            || d.ranges() == ProvenDomain::all(d.data_type().clone()).ranges()
    }

    fn point_mass(&self, lo: &ScalarValue, hi: &ScalarValue) -> f64 {
        if lo.sql_partial_cmp(hi).is_some_and(Ordering::is_eq) {
            return 1.0;
        }
        self.distinct
            .map_or(0.05, |n| 1.0 / n.costing_value().max(2) as f64)
    }

    fn range_mass(&self, start: &Cut, end: &Cut) -> f64 {
        // The observed domain has already clipped both endpoints.
        let Some((lo, hi)) = &self.bounds else {
            return 1.0;
        };
        let start = start.value().unwrap_or(lo);
        let end = end.value().unwrap_or(hi);
        if let Some((min, max)) = discrete(lo).zip(discrete(hi)) {
            let span = discrete(start).unwrap().abs_diff(discrete(end).unwrap());
            return (span as f64 + 1.0) / (min.abs_diff(max) as f64 + 1.0);
        }
        if start.sql_partial_cmp(end).is_some_and(Ordering::is_eq) {
            return self.point_mass(lo, hi);
        }

        // A point has its own estimate. Adding that mass at every inclusive cut
        // would make the interpolation non-monotonic across nearby values.
        let ratio = |value: &ScalarValue| {
            if value.sql_partial_cmp(lo).is_some_and(Ordering::is_eq) {
                0.0
            } else if value.sql_partial_cmp(hi).is_some_and(Ordering::is_eq) {
                1.0
            } else {
                position(value, lo, hi).unwrap_or_default().clamp(0.0, 1.0)
            }
        };
        (ratio(end) - ratio(start)).max(f64::MIN_POSITIVE)
    }

    fn selectivity(
        &self,
        condition: &ProvenDomain,
        frequency: impl Fn(&ScalarValue) -> Option<f64>,
    ) -> (f64, Provenance) {
        let selected = self.observed.intersect(&condition.to_observed());
        let nulls = if selected.may_be_null() {
            self.null_fraction
        } else {
            0.0
        };
        let mut source: Option<Provenance> = None;
        let mut mass = 0.0;
        let ordinary_fraction =
            (1.0 - self.null_fraction - self.nan_fraction.unwrap_or(0.0)).max(0.0);
        for r in selected.ranges() {
            if let Some(v) = r.exact_point()
                && let Some(f) = frequency(v)
            {
                source = Some(Provenance::Distribution.combine(source));
                mass += f;
                continue;
            }
            if self.literal
                && r.exact_point().is_some()
                && let Some(ndv) = self.distinct
            {
                let has_known_nan = self.nan_fraction.is_some_and(|f| f > 0.0);
                let ordinary_ndv = if has_known_nan {
                    ndv.costing_value().saturating_sub(1).max(1)
                } else {
                    ndv.costing_value().max(1)
                };
                source = Some(ndv.source().combine(source));
                mass += ordinary_fraction / ordinary_ndv as f64;
                continue;
            }
            let range_source = if r.exact_point().is_some()
                && self
                    .bounds
                    .as_ref()
                    .is_some_and(|(lo, hi)| lo != hi && discrete(lo).is_none())
            {
                self.distinct
                    .map_or(Provenance::MixedDefault, Estimate::source)
            } else {
                Provenance::Distribution
            };
            source = Some(range_source.combine(source));
            mass += self.range_mass(r.start(), r.end()) * ordinary_fraction;
        }
        let mut source = source.unwrap_or(Provenance::Distribution);
        if selected.may_be_nan() {
            // With no count, retain a possible match above the numeric maximum.
            mass += self.nan_fraction.unwrap_or_else(|| {
                if mass == 0.0 {
                    source = Provenance::MixedDefault;
                    0.05
                } else {
                    0.0
                }
            });
        }
        if self.default_nulls && !selected.is_empty() {
            source = Provenance::MixedDefault;
        }
        (
            (mass.min(1.0 - self.null_fraction) + nulls).clamp(0.0, 1.0),
            source,
        )
    }
}

fn discrete(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Decimal128(n, ..) => Some(*n),
        ScalarValue::Date32(n) => Some(i128::from(*n)),
        ScalarValue::TimestampMicros(n) => Some(i128::from(*n)),
        n => n.as_integer(),
    }
}

fn position(value: &ScalarValue, lo: &ScalarValue, hi: &ScalarValue) -> Option<f64> {
    if let (Some(x), Some(lo), Some(hi)) = (discrete(value), discrete(lo), discrete(hi)) {
        let span = lo.abs_diff(hi).max(1);
        return Some(lo.abs_diff(x) as f64 / span as f64);
    }
    match (value, lo, hi) {
        (ScalarValue::Float32(x), ScalarValue::Float32(lo), ScalarValue::Float32(hi)) => Some(
            float_fraction(f64::from(*x), f64::from(*lo), f64::from(*hi)),
        ),
        (ScalarValue::Float64(x), ScalarValue::Float64(lo), ScalarValue::Float64(hi)) => {
            Some(float_fraction(*x, *lo, *hi))
        }
        (ScalarValue::Utf8(x), ScalarValue::Utf8(lo), ScalarValue::Utf8(hi)) => {
            let common = lo
                .bytes()
                .zip(hi.bytes())
                .take_while(|(a, b)| a == b)
                .count();
            let prefix_value = |s: &str| {
                let mut bytes = [0; 8];
                for (slot, byte) in bytes.iter_mut().zip(s.bytes().skip(common)) {
                    *slot = byte;
                }
                u64::from_be_bytes(bytes)
            };
            let (x, low, high) = (prefix_value(x), prefix_value(lo), prefix_value(hi));
            Some(x.saturating_sub(low) as f64 / high.saturating_sub(low).max(1) as f64)
        }
        _ => None,
    }
}

fn float_fraction(value: f64, lo: f64, hi: f64) -> f64 {
    let finite = |n: f64| n.clamp(-f64::MAX, f64::MAX);
    let (value, lo, hi) = (finite(value), finite(lo), finite(hi));
    let span = hi - lo;
    if span.is_infinite() {
        (value * 0.5 - lo * 0.5) / (hi * 0.5 - lo * 0.5)
    } else if span > 0.0 {
        (value - lo) / span
    } else if value == hi {
        1.0
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binary;
    use crate::col_ref;

    fn estimate(
        filters: &[Expr],
        field: &Field,
        lo: ScalarValue,
        hi: ScalarValue,
        null_count: u64,
    ) -> f64 {
        estimate_filter_selectivity(
            filters,
            &Schema::new(vec![field.clone()]),
            |_| {
                Some((
                    ColumnStatistics {
                        min_value: Some(lo.clone()),
                        max_value: Some(hi.clone()),
                        null_count: Some(null_count),
                        nan_count: None,
                        distinct_count: Some(crate::stats::Estimate::Exact {
                            value: 100,
                            source: crate::stats::Provenance::Catalog,
                        }),
                    },
                    100.0,
                ))
            },
            |_| 0.5,
        )
        .unwrap()
    }

    #[test]
    fn mixed_disjunctions_require_disjoint_arms_and_statistics() {
        let a = Field::new("a", DataType::Int64, true).with_id(goose_types::next_column_id());
        let b = Field::new("b", DataType::Int64, true).with_id(goose_types::next_column_id());
        let schema = Schema::new(vec![a.clone(), b.clone()]);
        let eq = |f, v: i64| binary(col_ref(f), BinaryOp::Eq, crate::lit(v));
        let arm = |key| binary(eq(&a, key), BinaryOp::And, eq(&b, 1));
        let expr = |key| binary(eq(&a, 1), BinaryOp::Or, arm(key));
        let column = |_: &Field| {
            Some((
                ColumnStatistics {
                    min_value: Some(ScalarValue::Int64(1)),
                    max_value: Some(ScalarValue::Int64(10)),
                    distinct_count: None,
                    null_count: Some(0),
                    nan_count: None,
                },
                100.0,
            ))
        };
        let frequencies = |_: &Field, _: &ScalarValue| Some(0.1);
        let (fraction, _) =
            disjoint_branch_fraction(&expr(2), &schema, &column, &frequencies).unwrap();
        // P(a = 1) + P(a = 2) * P(b = 1) over disjoint arms: 0.1 + 0.1 * 0.1.
        assert_eq!(fraction, 0.11000000000000001);
        assert_eq!(
            disjoint_branch_fraction(&expr(1), &schema, &column, &frequencies),
            None
        );
        assert_eq!(
            disjoint_branch_fraction(
                &expr(2),
                &schema,
                &|f| (f.name == "a").then(|| column(f).unwrap()),
                &frequencies
            ),
            None
        );
        // Works inside a multi-conjunct filter when other conjuncts touch disjoint columns.
        let c = Field::new("c", DataType::Int64, true).with_id(goose_types::next_column_id());
        let wide_schema = Schema::new(vec![a.clone(), b.clone(), c.clone()]);
        let combined = with_frequency(
            &[eq(&c, 5), expr(2)],
            &wide_schema,
            column,
            frequencies,
            |_| 0.5,
        )
        .unwrap();
        assert_eq!(combined, 0.011000000000000003);
        // Overlapping outer column does not double-count via disjoint_branch_fraction.
        let overlapping = with_frequency(
            &[eq(&a, 1), expr(2)],
            &wide_schema,
            column,
            frequencies,
            |_| 0.5,
        )
        .unwrap();
        assert_eq!(overlapping, 0.05);
        // Two disjoint OR terms sharing a column do not multiply both via
        // disjoint_branch_fraction; the second falls back to avoid double-counting `a`.
        let second_or = binary(
            eq(&a, 1),
            BinaryOp::Or,
            binary(eq(&a, 2), BinaryOp::And, eq(&c, 5)),
        );
        let shared_ors = with_frequency(
            &[expr(2), second_or],
            &wide_schema,
            column,
            frequencies,
            |_| 0.5,
        )
        .unwrap();
        assert_eq!(shared_ors, 0.05500000000000001);
        // Nullable OR arm (a = 1 OR a IS NULL) cannot prove disjointness.
        let nullable_arm = binary(eq(&a, 1), BinaryOp::Or, Expr::IsNull(Box::new(col_ref(&a))));
        let with_nullable = binary(nullable_arm, BinaryOp::Or, arm(2));
        assert_eq!(
            disjoint_branch_fraction(&with_nullable, &schema, &column, &frequencies),
            None
        );
    }

    #[test]
    fn source_frequencies_cover_distinct_in_list_members_and_null_truth() {
        let field = Field::new("k", DataType::Int64, true);
        let schema = Schema::new(vec![field.clone()]);
        let filter = |negated| Expr::InList {
            expr: Box::new(col_ref(&field)),
            list: vec![
                crate::lit(2_i64),
                crate::lit(7_i64),
                crate::lit(2_i64),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
            ],
            negated,
        };
        let estimate = |expr| {
            with_frequency(
                &[expr],
                &schema,
                |_| {
                    Some((
                        ColumnStatistics {
                            min_value: Some(ScalarValue::Int64(1)),
                            max_value: Some(ScalarValue::Int64(9)),
                            distinct_count: None,
                            null_count: Some(20),
                            nan_count: None,
                        },
                        100.0,
                    ))
                },
                |_, v| match v {
                    ScalarValue::Int64(2) => Some(0.50),
                    ScalarValue::Int64(7) => Some(0.125),
                    _ => None,
                },
                |_| panic!("unhandled literal list"),
            )
            .unwrap()
        };
        assert_eq!(estimate(filter(false)), 0.625);
        assert_eq!(estimate(filter(true)), 0.0);
        assert_eq!(
            estimate(binary(
                filter(false),
                BinaryOp::Or,
                crate::is_null(col_ref(&field))
            )),
            0.825
        );
    }

    #[test]
    fn overlapping_closed_ranges_preserve_exact_endpoints_and_column_identity() {
        let field = Field::new("k", DataType::Decimal(16, 2), true);
        let schema = Schema::new(vec![field.clone(), Field::new("x", DataType::Int64, true)]);
        let k = col_ref(&field);
        let between = |key: &Expr, lo, hi| Expr::Between {
            expr: Box::new(key.clone()),
            low: Box::new(Expr::Literal(lo)),
            high: Box::new(Expr::Literal(hi)),
            negated: false,
        };
        let dec = |x| ScalarValue::Decimal128(x, 16, 2);
        let a = between(&k, dec(100), dec(1100));
        let b = binary(k.clone(), BinaryOp::GtEq, crate::lit(10_i64)).and(binary(
            k.clone(),
            BinaryOp::LtEq,
            crate::lit(20_i64),
        ));
        assert_eq!(
            merge_closed_ranges(&a, &b, &schema),
            Some(between(&k, dec(100), dec(2000)))
        );
        for (lo, hi) in [
            (dec(1101), dec(1200)),
            (ScalarValue::Null(DataType::Int64), dec(1500)),
            (ScalarValue::Float64(8.0), ScalarValue::Float64(12.0)),
            (ScalarValue::Decimal128(10999, 16, 3), dec(1500)),
        ] {
            assert!(merge_closed_ranges(&a, &between(&k, lo, hi), &schema).is_none());
        }
        let other = between(
            &col_ref(schema.field(1)),
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
        );
        assert!(merge_closed_ranges(&a, &other, &schema).is_none());
    }

    #[test]
    fn intersects_stacked_bounds_and_unions_disjoint_ranges_with_nulls() {
        let field = Field::new("k", DataType::Int64, true);
        let col = col_ref(&field);
        let formats = |n| Expr::Literal(ScalarValue::Int64(n));
        let est = |filters: &[Expr]| {
            estimate(
                filters,
                &field,
                ScalarValue::Int64(0),
                ScalarValue::Int64(9),
                20,
            )
        };
        let bound = col.clone().gte(formats(3));
        assert_eq!(
            est(&[bound.clone(), col.clone().lte(formats(5)), bound]),
            0.24
        );
        assert_eq!(
            est(&[col.clone().gte(formats(5)), col.clone().lt(formats(5))]),
            0.0
        );
        let union = binary(
            col.clone().lt(formats(2)),
            BinaryOp::Or,
            col.clone().gte(formats(8)),
        );
        assert_eq!(est(&[union]), 0.32000000000000006);
        let null_or_high = binary(
            Expr::IsNull(Box::new(col.clone())),
            BinaryOp::Or,
            col.clone().gte(formats(8)),
        );
        assert_eq!(est(&[null_or_high]), 0.36000000000000004);
        let not_between = Expr::Between {
            expr: Box::new(col.clone()),
            negated: true,
            low: Box::new(formats(2)),
            high: Box::new(Expr::Literal(ScalarValue::Null(DataType::Int64))),
        };
        assert_eq!(est(&[not_between]), 0.16000000000000003);
        assert_eq!(est(&[Expr::IsNull(Box::new(col))]), 0.2);
    }

    #[test]
    fn retains_discrete_point_mass_at_uint64_limit() {
        let field = Field::new("k", DataType::UInt64, false);
        let col = col_ref(&field);
        let lit = |n| Expr::Literal(ScalarValue::UInt64(n));
        let pred = [col.clone().gt(lit(u64::MAX - 1)), col.lte(lit(u64::MAX))];
        let sel = estimate(
            &pred,
            &field,
            ScalarValue::UInt64(0),
            ScalarValue::UInt64(u64::MAX),
            0,
        );
        assert!(sel > 0.0 && sel == 1.0 / (u64::MAX as f64 + 1.0));
    }

    #[test]
    fn float_extrema_and_long_string_prefixes_are_bounded() {
        let floating = Field::new("f", DataType::Float64, false);
        let filters = [col_ref(&floating).lt(Expr::Literal(ScalarValue::Float64(0.0)))];
        for (lo, hi) in [(-f64::MAX, f64::MAX), (f64::NEG_INFINITY, f64::INFINITY)] {
            let est = estimate(
                &filters,
                &floating,
                ScalarValue::Float64(lo),
                ScalarValue::Float64(hi),
                0,
            );
            assert_eq!(est, 0.5);
        }
        let text = Field::new("s", DataType::Utf8, false);
        let val = |tail| ScalarValue::Utf8(format!("prefix-shared-by-every-key-{tail}"));
        let filter = col_ref(&text).lt(Expr::Literal(val("m")));
        let est = estimate(&[filter], &text, val("a"), val("z"), 0);
        assert_eq!(est, 0.48);
    }

    fn distribution(
        lo: &ScalarValue,
        hi: &ScalarValue,
        distinct: Option<u64>,
    ) -> ColumnDistribution {
        ColumnDistribution::new(
            ColumnStatistics {
                min_value: Some(lo.clone()),
                max_value: Some(hi.clone()),
                distinct_count: distinct.map(|value| Estimate::Exact {
                    value,
                    source: Provenance::Catalog,
                }),
                ..Default::default()
            },
            100.,
            &Field::new("k", lo.data_type(), false),
        )
    }

    #[test]
    fn open_continuous_intervals_keep_their_mass_at_any_point_estimate() {
        let number = ScalarValue::Float64;
        let text = |value: &str| ScalarValue::Utf8(value.to_owned());
        for (lo, hi, a, b) in [
            (number(0.0), number(1000.0), number(100.0), number(150.0)),
            (text("a"), text("z"), text("m"), text("n")),
        ] {
            for distinct in [None, Some(2)] {
                let distribution = distribution(&lo, &hi, distinct);
                let a_before = Cut::Before(a.clone());
                let a_after = Cut::After(a.clone());
                let b_before = Cut::Before(b.clone());
                let mass = distribution.range_mass(&a_after, &b_before);
                assert!(mass > 0.0);
                assert!(mass <= distribution.range_mass(&Cut::Start, &b_before));
                assert!(
                    distribution.range_mass(&Cut::Start, &a_after)
                        <= distribution.range_mass(&Cut::Start, &b_before)
                );
                assert_eq!(
                    distribution.range_mass(&a_before, &a_after),
                    distinct.map_or(0.05, |n| 1.0 / n as f64)
                );
            }
        }
    }

    #[test]
    fn full_string_range_has_unit_mass_when_endpoint_keys_share_interpolation_bytes() {
        let lo = ScalarValue::Utf8("a".into());
        let hi = ScalarValue::Utf8("a\0".into());
        let distribution = distribution(&lo, &hi, Some(2));
        assert_eq!(
            distribution.range_mass(&Cut::Before(lo), &Cut::After(hi)),
            1.0
        );
    }
}
