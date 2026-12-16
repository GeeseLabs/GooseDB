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

//! Propagates committed exchange keys through passthrough scan columns.
use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_vector::TableSource;

use crate::distributed::protocol::KeyRange;
use crate::planner::PhysicalPlan;
use crate::planner::properties::LineageUse;
use crate::planner::properties::join_exprs_are_infallible;
use crate::planner::properties::probe_columns;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterKind {
    Equality,
    RangeBound(BinaryOp),
}

pub fn all_slots(
    probe: &PhysicalPlan,
    build: &PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
) -> Vec<(usize, usize)> {
    if !on
        .iter()
        .all(|(l, r)| l.is_infallible() && r.is_infallible())
    {
        return Vec::new();
    }
    let (left, right) = (probe.schema(), build.schema());
    goose_ir::properties::equal_key_slots(on, null_safe, &left, &right)
        .filter(|&(l, _)| matches!(left.field(l).data_type, DataType::Int32 | DataType::Int64))
        .collect()
}

fn unwrap_bound_col<'a>(e: &Expr, schema: &'a goose_ir::Schema) -> Option<(usize, &'a DataType)> {
    fn unwrap_col(expr: &Expr, schema: &goose_ir::Schema) -> Option<usize> {
        match expr {
            Expr::Alias { expr, .. } => unwrap_col(expr, schema),
            Expr::Cast { expr, data_type } => {
                let source = expr.data_type(schema).ok()?;
                if source.is_integer()
                    && data_type.is_integer()
                    && source.is_signed_integer() == data_type.is_signed_integer()
                    && source.nominal_byte_width() <= data_type.nominal_byte_width()
                {
                    unwrap_col(expr, schema)
                } else {
                    None
                }
            }
            _ => goose_ir::properties::direct_slot(expr, schema),
        }
    }
    let idx = unwrap_col(e, schema)?;
    let ty = &schema.field(idx).data_type;
    matches!(
        ty,
        DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::TimestampMicros
    )
    .then_some((idx, ty))
}

fn compatible_bound_types(left_ty: &DataType, right_ty: &DataType) -> bool {
    matches!(
        (left_ty, right_ty),
        (
            DataType::Int32 | DataType::Int64,
            DataType::Int32 | DataType::Int64
        ) | (DataType::Date32, DataType::Date32)
            | (DataType::TimestampMicros, DataType::TimestampMicros)
    )
}

/// Extracts top-level conjunctive residual inequalities `left_col <op> right_col`
/// (`Lt`, `LtEq`, `Gt`, `GtEq`) over integer/date/timestamp columns when all join
/// predicates are proven infallible.
pub fn residual_bounds(
    left: &PhysicalPlan,
    right: &PhysicalPlan,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
) -> Vec<(usize, usize, BinaryOp)> {
    let Some(filter) = filter else {
        return Vec::new();
    };
    let (ls, rs) = (left.schema(), right.schema());
    if !join_exprs_are_infallible(on, Some(filter), &ls, &rs) {
        return Vec::new();
    }
    let combined = ls.merge(&rs);
    let left_len = ls.len();
    fn collect(
        expr: &Expr,
        combined: &goose_ir::Schema,
        left_len: usize,
        out: &mut Vec<(usize, usize, BinaryOp)>,
    ) {
        match expr {
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => {
                collect(left, combined, left_len, out);
                collect(right, combined, left_len, out);
            }
            Expr::BinaryExpr {
                left,
                op: op @ (BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq),
                right,
                ..
            } => {
                let (Some((a_idx, a_ty)), Some((b_idx, b_ty))) = (
                    unwrap_bound_col(left, combined),
                    unwrap_bound_col(right, combined),
                ) else {
                    return;
                };
                if !compatible_bound_types(a_ty, b_ty) {
                    return;
                }
                match (a_idx < left_len, b_idx < left_len) {
                    (true, false) => out.push((a_idx, b_idx - left_len, *op)),
                    (false, true) => out.push((
                        b_idx,
                        a_idx - left_len,
                        op.flip_comparison().expect("inequality"),
                    )),
                    _ => {}
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    collect(filter, &combined, left_len, &mut out);
    out
}

/// Price a second join after a committed domain has reduced its scan. A wide
/// Bloom may admit extra keys: use its bit occupancy as a conservative floor
/// on the fraction of rows priced. No execution decision treats this as exact.
pub(super) fn committed_scan_rows(
    producer: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<f64> {
    let PhysicalPlan::Exchange { input, .. } = producer else {
        return None;
    };
    let PhysicalPlan::Scan { spec } = input.as_ref() else {
        return None;
    };
    filtered_scan_rows(spec, catalog)
}

pub(super) fn applied_scan_rows<'a>(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    mut domains: impl Iterator<Item = &'a ScanDomain>,
) -> Option<f64> {
    let membership = filtered_scan_rows(spec, catalog);
    let Some(first) = domains.next() else {
        return membership;
    };
    if first.mask == 0 || domains.any(|d| d.mask == 0) {
        return Some(0.);
    }
    // A narrow committed range is represented only by scan predicates.
    crate::planner::cardinality::estimated_scan_rows(spec, catalog)
        .into_iter()
        .chain(membership)
        .reduce(f64::min)
}

/// Rows passing the most selective scan membership.
fn filtered_scan_rows(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<f64> {
    let source = catalog.get(&spec.table_name)?;
    let rows = source
        .estimated_row_count()
        .map(goose_ir::stats::Estimate::costing_value)? as f64;
    spec.key_sets
        .iter()
        .filter_map(|set| {
            let domain = source
                .estimated_distinct_count(&spec.schema.fields.get(set.slot)?.name)?
                .max(1);
            let occupied: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
            let bits = set.words.len().checked_mul(64)? as u64;
            let mut fraction = occupied as f64 / domain as f64;
            if set.is_bloom || set.max.abs_diff(set.base) >= bits {
                fraction = fraction.max(occupied as f64 / bits.max(1) as f64);
            }
            Some(rows * fraction.min(1.))
        })
        .reduce(f64::min)
}

/// A completed exchange can prune a grouped peer before its partial aggregate.
pub fn grouped_target(
    left: &mut PhysicalPlan,
    right: &mut PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<super::stage_join::JoinEdge> {
    let (ls, rs) = (left.schema(), right.schema());
    if !on
        .iter()
        .all(|(l, r)| l.is_infallible() && r.is_infallible())
    {
        return None;
    }
    let (target, columns) = crate::planner::filter_lineage::partial_group_targets(right, catalog)?;
    let source = catalog.get(&target.table_name)?;
    for (l, r) in goose_ir::properties::equal_key_slots(on, null_safe, &ls, &rs) {
        let Some(Some(column)) = columns.get(r).copied() else {
            continue;
        };
        if !matches!(
            target.schema.field(column).data_type,
            DataType::Int32 | DataType::Int64
        ) {
            continue;
        }
        let Some(domain) = source
            .estimated_distinct_count(&target.schema.field(column).name)
            .or_else(|| {
                source
                    .estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value)
            })
        else {
            continue;
        };
        let selective = |rows| crate::planner::build_side::selective(rows, domain as f64);
        let semi = semi_key_build(left, l);
        let observed = matches!(semi, Some(PhysicalPlan::Exchange { partitioning: Partitioning::Broadcast, input }) if crate::planner::cardinality::plan_has_filter_or_reduction(input));
        if observed
            || semi
                .and_then(|input| {
                    crate::planner::cardinality::estimated_filter_rows(input, catalog)
                })
                .is_some_and(selective)
            || probe_columns(left, l, true, false, catalog)
                .iter()
                .any(|(spec, _)| {
                    !spec.filters.is_empty()
                        && crate::planner::cardinality::estimated_scan_rows(spec, catalog)
                            .is_some_and(selective)
                })
        {
            let slot = u32::try_from(l).ok()?;
            let mut edge = super::stage_join::JoinEdge::new(
                true,
                vec![super::stage_join::FilterKeySpec {
                    slot,
                    want_membership: true,
                }],
                vec![super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(target),
                    column,
                    producer_slot: slot,
                    kind: FilterKind::Equality,
                }],
                false,
                true,
            );
            if observed {
                // The semi-join already needs the filtered broadcast. Its committed
                // row count bounds the distinct matching keys without guessing the
                // selectivity of the build predicate.
                edge.observed_limit =
                    Some(domain as f64 / crate::planner::build_side::FILTER_RATIO as f64);
            }
            return Some(edge);
        }
    }
    None
}

// A semi-join can emit only matching keys of its build. This prices a
// dependency; only the completed producer's actual output is published.
fn semi_key_build(plan: &PhysicalPlan, slot: usize) -> Option<&PhysicalPlan> {
    let PhysicalPlan::Exchange { input, .. } = plan else {
        return None;
    };
    let PhysicalPlan::HashJoin {
        join_type: goose_ir::JoinType::LeftSemi,
        left,
        right,
        on,
        null_equals_null,
        output_projection,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    let (ls, rs) = (left.schema(), right.schema());
    let (slot, _) =
        crate::planner::properties::join_input_slots(slot, ls.len(), output_projection.as_ref());
    let slot = slot?;
    if !goose_ir::properties::equal_key_slots(on, null_equals_null, &ls, &rs)
        .any(|(i, _)| i == slot)
    {
        return None;
    }
    Some(right)
}

/// Only earlier probe-side exchanges need a broadcast producer's committed key
/// summary. A scan in the same stage already gets the worker's local filter.
pub(super) fn broadcast_targets(
    left: &mut PhysicalPlan,
    right: &PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
    filter: Option<&Expr>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<(
    Vec<super::stage_join::FilterKeySpec>,
    Vec<super::stage_join::ScanTarget>,
)> {
    if !crate::planner::cardinality::plan_has_filter_or_reduction(right) {
        return None;
    }
    let eq_slots = all_slots(left, right, on, null_safe);
    let bounds = residual_bounds(left, right, on, filter);
    if eq_slots.is_empty() && bounds.is_empty() {
        return None;
    }
    let rows = crate::planner::cardinality::estimated_filter_rows(right, catalog)?;
    let mut keys = Vec::new();
    let mut targets = Vec::new();
    for (l, r) in eq_slots {
        let Ok(prod) = u32::try_from(r) else {
            continue;
        };
        let build_rows = crate::planner::cardinality::published_probe_keys(right, r, catalog)
            .map_or(rows, |k| k.min(rows));
        let mut found = probe_columns(left, l, true, true, catalog);
        retain_selective_targets(&mut found, build_rows, catalog);
        if !found.is_empty() && super::stage_join::register_filter_key(&mut keys, prod, true) {
            for (spec, column) in found {
                targets.push(super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::Equality,
                });
            }
        }
    }
    for (l, r, op) in bounds {
        let Ok(prod) = u32::try_from(r) else {
            continue;
        };
        let found = probe_columns(left, l, true, true, catalog);
        if !found.is_empty() && super::stage_join::register_filter_key(&mut keys, prod, false) {
            for (spec, column) in found {
                targets.push(super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::RangeBound(op),
                });
            }
        }
    }
    (!targets.is_empty()).then_some((keys, targets))
}

/// A statically broadcast build can contain expensive earlier shuffles. Price
/// their reachable scans before adding a stage for a much smaller probe.
pub(super) fn reversed_broadcast_targets(
    probe: &PhysicalPlan,
    build: &mut PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
    filter: Option<&Expr>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    min_shuffle_bytes: u64,
) -> Option<(
    u32,
    Vec<super::stage_join::FilterKeySpec>,
    Vec<super::stage_join::ScanTarget>,
)> {
    if !crate::planner::properties::ProbeScope::Sharded.safe(probe)
        || !crate::planner::cardinality::plan_has_filter_or_reduction(probe)
    {
        return None;
    }
    let eq_slots = all_slots(probe, build, on, null_safe);
    let &(primary_l, _) = eq_slots.first()?;
    let primary_slot = u32::try_from(primary_l).ok()?;
    let bounds = residual_bounds(probe, build, on, filter);
    let probe_rows = crate::planner::cardinality::estimated_filter_rows(probe, catalog)?;
    let probe_bytes = probe_rows * probe.schema().nominal_row_bytes() as f64;
    let PhysicalPlan::Exchange {
        input,
        partitioning: Partitioning::Broadcast,
    } = build
    else {
        return None;
    };
    let mut keys = Vec::new();
    let mut targets = Vec::new();
    for (l, r) in eq_slots {
        let Ok(prod) = u32::try_from(l) else {
            continue;
        };
        let mut found = probe_columns(input, r, true, true, catalog);
        found.retain(|(spec, slot)| {
            let Some(source) = catalog.get(&spec.table_name) else {
                return false;
            };
            let Some(rows) = crate::planner::cardinality::estimated_scan_rows(spec, catalog) else {
                return false;
            };
            let domain = source
                .estimated_distinct_count(&spec.schema.field(*slot).name)
                .map_or(rows, |ndv| ndv as f64);
            let shuffle_bytes = rows * spec.projected_schema().nominal_row_bytes() as f64;
            probe_rows * 2. < domain
                && crate::planner::build_side::selective(probe_bytes, shuffle_bytes)
                && shuffle_bytes >= min_shuffle_bytes as f64
        });
        if !found.is_empty() && super::stage_join::register_filter_key(&mut keys, prod, true) {
            for (spec, column) in found {
                targets.push(super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::Equality,
                });
            }
        }
    }
    if targets.is_empty() {
        return None;
    }
    for (l, r, op) in bounds {
        let Ok(prod) = u32::try_from(l) else {
            continue;
        };
        let flipped = op.flip_comparison().expect("inequality");
        let found = probe_columns(input, r, true, true, catalog);
        if !found.is_empty() && super::stage_join::register_filter_key(&mut keys, prod, false) {
            for (spec, column) in found {
                targets.push(super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::RangeBound(flipped),
                });
            }
        }
    }
    Some((primary_slot, keys, targets))
}

/// When the producer is unfiltered, its row count compared with the scan key
/// domain estimates whether collecting membership can discard many probe rows.
pub(super) fn retain_selective_targets(
    targets: &mut Vec<(&mut TableScanSpec, usize)>,
    build_rows: f64,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) {
    targets.retain(|(spec, slot)| {
        catalog
            .get(&spec.table_name)
            .and_then(|s| {
                s.estimated_distinct_count(&spec.schema.field(*slot).name)
                    .or_else(|| {
                        s.estimated_row_count()
                            .map(goose_ir::stats::Estimate::costing_value)
                    })
            })
            .is_some_and(|domain| crate::planner::build_side::selective(build_rows, domain as f64))
    });
}

/// The input which supplied the published values bounds their distinct count,
/// even when joining a few probe rows produces many matching build keys.
pub fn key_source_exchange(plan: &PhysicalPlan, slot: usize) -> Option<u64> {
    let (source, _) =
        crate::planner::properties::filter_origin(plan, slot, LineageUse::ExchangeSource)?;
    match source {
        PhysicalPlan::ExchangeSource { exchange_id, .. } => Some(*exchange_id),
        _ => None,
    }
}

pub struct ScanDomain {
    min: i64,
    max: i64,
    mask: u64,
    pub set: Option<goose_ir::ScanKeySet>,
}

impl From<KeyRange> for ScanDomain {
    fn from(key: KeyRange) -> Self {
        Self {
            min: key.min,
            max: key.max,
            mask: key.mask,
            set: key.into_scan_set(0),
        }
    }
}

/// Bloom probes per key (`BloomFilter::insert_block_hash`).
const BLOOM_PROBES: f64 = 3.0;
/// A Bloom holding at least this fraction of the target column's distinct values
/// rejects too few rows to pay for its per-row probe.
const USELESS_BLOOM_KEY_FRACTION: f64 = 0.85;

/// Estimated fraction of target rows a membership passes, and whether it is worth
/// probing. `target_ndv` is the distinct count of the scanned column, when known.
pub fn pass_rate(set: &goose_ir::ScanKeySet, target_ndv: Option<u64>) -> (f64, bool) {
    let ones: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
    let bits = (set.words.len() as u64).saturating_mul(64).max(1);
    let span = set.max.abs_diff(set.base).saturating_add(1);
    if !(set.is_bloom || span > bits) {
        return (ones as f64 / span.min(bits) as f64, true);
    }
    let p = ones as f64 / bits as f64;
    let false_positive = p.powi(3);
    let Some(ndv) = target_ndv.filter(|&n| n > 0) else {
        return (false_positive, true);
    };
    // Expected fill after n distinct inserts is 1 - exp(-k n / m); invert it.
    let keys = -(bits as f64 / BLOOM_PROBES) * (1.0 - p).max(1e-9).ln();
    let ndv = ndv as f64;
    (
        (keys / ndv).min(1.0).max(false_positive),
        keys < USELESS_BLOOM_KEY_FRACTION * ndv,
    )
}

impl ScanDomain {
    pub fn attach_kind(
        &self,
        spec: &mut TableScanSpec,
        slot: usize,
        kind: FilterKind,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) {
        match kind {
            FilterKind::Equality => self.attach(spec, slot, catalog),
            FilterKind::RangeBound(op) => {
                apply_range_bound(spec, slot, op, self.min, self.max, self.mask);
            }
        }
    }

    /// Every published range remains conjunctive. A scan keeps at most one
    /// membership per column, the most selective on a collision, and the most
    /// selective ones within the exchange key and word limits.
    pub fn attach(
        &self,
        spec: &mut TableScanSpec,
        slot: usize,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) {
        apply(spec, slot, self.min, self.max, self.mask);
        let Some(set) = &self.set else {
            return;
        };
        let source = catalog.get(&spec.table_name);
        let rate = |set: &goose_ir::ScanKeySet| {
            let ndv = source.and_then(|source| {
                source.estimated_distinct_count(&spec.schema.field(set.slot).name)
            });
            pass_rate(set, ndv)
        };
        let mut mapped = set.clone();
        mapped.slot = slot;
        let (new_rate, useful) = rate(&mapped);
        if !useful {
            return;
        }
        let mut sets = std::mem::take(&mut spec.key_sets);
        match sets.iter_mut().find(|old| old.slot == slot) {
            Some(old) if rate(old).0 <= new_rate => {}
            Some(old) => *old = mapped,
            None => sets.push(mapped),
        }
        let words =
            |sets: &[goose_ir::ScanKeySet]| -> usize { sets.iter().map(|s| s.words.len()).sum() };
        while sets.len() > KeyRange::MAX_FILTER_KEYS || words(&sets) > KeyRange::MAX_WORDS {
            let worst = (0..sets.len())
                .max_by(|&a, &b| rate(&sets[a]).0.total_cmp(&rate(&sets[b]).0))
                .expect("over a limit implies a membership");
            sets.swap_remove(worst);
        }
        spec.key_sets = sets;
    }
}

pub fn apply(spec: &mut TableScanSpec, slot: usize, min: i64, max: i64, mask: u64) {
    let field = spec.schema.field(slot);
    let column = col_ref(field);
    let val = |n| {
        lit(if field.data_type == DataType::Int32 {
            ScalarValue::Int32(n as i32)
        } else {
            ScalarValue::Int64(n)
        })
    };
    // In a wide range, distinct integers can share a mask bit. Use it only to reject
    // absent residues. Keep the range separate so file readers can prune row groups.
    if max.abs_diff(min) >= 64 && (1..=8).contains(&mask.count_ones()) {
        spec.filters.push(Expr::InList {
            expr: Box::new(binary(column.clone(), BinaryOp::BitAnd, val(63))),
            list: (0..64).filter(|n| mask & (1 << n) != 0).map(val).collect(),
            negated: false,
        });
    }
    let predicate = if mask == 0 {
        lit(false)
    } else if min == max {
        binary(column, BinaryOp::Eq, val(min))
    } else if max.abs_diff(min) < 64 && u64::from(mask.count_ones()) <= max.abs_diff(min) / 2 {
        Expr::InList {
            expr: Box::new(column),
            list: (min..=max)
                .filter(|n| mask & (1 << (*n as u64 & 63)) != 0)
                .map(val)
                .collect(),
            negated: false,
        }
    } else {
        binary(
            binary(column.clone(), BinaryOp::GtEq, val(min)),
            BinaryOp::And,
            binary(column, BinaryOp::LtEq, val(max)),
        )
    };
    spec.filters.push(predicate);
}

fn apply_range_bound(
    spec: &mut TableScanSpec,
    slot: usize,
    op: BinaryOp,
    min: i64,
    max: i64,
    mask: u64,
) {
    if mask == 0 {
        spec.filters.push(lit(false));
        return;
    }
    let field = spec.schema.field(slot);
    let (dom_min, dom_max) = match field.data_type {
        DataType::Int32 | DataType::Date32 => (i32::MIN as i128, i32::MAX as i128),
        DataType::Int64 | DataType::TimestampMicros => (i64::MIN as i128, i64::MAX as i128),
        _ => return,
    };
    let (lo_128, hi_128) = match op {
        BinaryOp::Lt => (dom_min, (max as i128) - 1),
        BinaryOp::LtEq => (dom_min, max as i128),
        BinaryOp::Gt => ((min as i128) + 1, dom_max),
        BinaryOp::GtEq => (min as i128, dom_max),
        _ => return,
    };
    let lo = lo_128.max(dom_min);
    let hi = hi_128.min(dom_max);
    if lo > hi {
        spec.filters.push(lit(false));
        return;
    }
    if lo == dom_min && hi == dom_max {
        return;
    }
    let column = col_ref(field);
    let val = |n: i64| {
        lit(match field.data_type {
            DataType::Int32 => ScalarValue::Int32(n as i32),
            DataType::Int64 => ScalarValue::Int64(n),
            DataType::Date32 => ScalarValue::Date32(n as i32),
            DataType::TimestampMicros => ScalarValue::TimestampMicros(n),
            _ => unreachable!(),
        })
    };
    let predicate = match op {
        BinaryOp::Lt | BinaryOp::LtEq => binary(column, BinaryOp::LtEq, val(hi as i64)),
        BinaryOp::Gt | BinaryOp::GtEq => binary(column, BinaryOp::GtEq, val(lo as i64)),
        _ => return,
    };
    spec.filters.push(predicate);
}
