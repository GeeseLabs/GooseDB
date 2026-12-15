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

//! Proven output properties. Cardinality estimates and statistics are deliberately
//! excluded: these facts may authorize changes to the rows a plan produces.

mod multiplicity;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use goose_types::DataType;
use goose_types::Schema;
use goose_value::ScalarValue;

use crate::BinaryOp;
use crate::Expr;
use crate::LogicalPlan;
use crate::SortExpr;
use crate::UnaryOp;
use crate::WindowFunc;
use crate::domain::DomainCut;
pub use crate::domain::NumericBound;
use crate::domain::ProvenDomain;
use crate::domain::ValueDomain;
use crate::domain::ValueRange;

/// Maximum fragmentation carried between successive property updates.
pub const MAX_DOMAIN_RANGES: usize = 64;
const MAX_BATCH_UNION_RANGES: usize = MAX_DOMAIN_RANGES * 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OrderKey {
    pub slot: usize,
    pub ascending: bool,
    pub nulls_first: bool,
}

// Optimizer tests link the IR as a dependency without cfg(test).
#[cfg(any(test, debug_assertions))]
std::thread_local! {
    #[doc(hidden)]
    pub static TEST_SLOT_FIELDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
std::thread_local! {
    static TEST_EQUIVALENCE_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Bind a column exactly as evaluation does, using authoritative [`goose_types::ColumnId`] when
/// bound and rejecting ambiguous bare name matches when unbound.
pub fn column_slot(e: &Expr, schema: &Schema) -> Option<usize> {
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = e
    else {
        return None;
    };
    #[cfg(any(test, debug_assertions))]
    TEST_SLOT_FIELDS.set(TEST_SLOT_FIELDS.get() + schema.len());
    let i = schema.resolve_column(*id, qualifier.as_deref(), name)?;
    if id.is_bound() && schema.fields[i].id == Some(*id) {
        let dup = schema.fields[i + 1..].iter().any(|f| f.id == Some(*id));
        return (!dup).then_some(i);
    }
    let ambiguous = if let Some(q) = qualifier.as_deref() {
        schema.fields[i + 1..].iter().any(|f| {
            (f.qualifier.as_deref() == Some(q) && f.name == *name)
                || f.name
                    .strip_prefix(q)
                    .and_then(|rest| rest.strip_prefix('.'))
                    == Some(name.as_str())
        })
    } else {
        let field = &schema.fields[i].name;
        schema.fields[i + 1..].iter().any(|f| &f.name == field)
    };
    (!ambiguous).then_some(i)
}

/// Index the first match used by evaluation and whether it is unique enough
/// for a rewrite. A duplicate bound ID must never fall back to a name lookup.
pub struct SchemaSlotIndex<'a> {
    schema: &'a Schema,
    by_id: HashMap<goose_types::ColumnId, IndexedSlot>,
    by_name: HashMap<&'a str, IndexedSlot>,
    by_qualified: HashMap<(&'a str, &'a str), IndexedSlot>,
}

#[derive(Clone, Copy)]
struct IndexedSlot {
    first: usize,
    unique: bool,
}

impl<'a> SchemaSlotIndex<'a> {
    pub fn new(schema: &'a Schema) -> Self {
        #[cfg(any(test, debug_assertions))]
        TEST_SLOT_FIELDS.set(TEST_SLOT_FIELDS.get() + schema.len());
        let mut by_id = HashMap::new();
        let mut by_name = HashMap::with_capacity(schema.len());
        let mut by_qualified = HashMap::new();
        for (first, field) in schema.fields.iter().enumerate() {
            let slot = IndexedSlot {
                first,
                unique: true,
            };
            let duplicate = |s: &mut IndexedSlot| s.unique = false;
            if field.column_id().is_bound() {
                by_id
                    .entry(field.column_id())
                    .and_modify(duplicate)
                    .or_insert(slot);
            }
            let name = field.name.as_str();
            by_name.entry(name).and_modify(duplicate).or_insert(slot);
            if let Some(q) = field.qualifier.as_deref() {
                by_qualified
                    .entry((q, name))
                    .and_modify(duplicate)
                    .or_insert(slot);
            }
        }
        Self {
            schema,
            by_id,
            by_name,
            by_qualified,
        }
    }

    pub fn schema(&self) -> &'a Schema {
        self.schema
    }

    pub fn first_by_key(&self, key: &goose_types::ColumnKey) -> Option<usize> {
        match key {
            goose_types::ColumnKey::Id(id) => self.by_id.get(id),
            goose_types::ColumnKey::Name(name) => self.by_name.get(name.as_str()),
        }
        .map(|s| s.first)
    }

    fn lookup(
        &self,
        id: goose_types::ColumnId,
        qualifier: Option<&str>,
        name: &str,
    ) -> Option<IndexedSlot> {
        #[cfg(any(test, debug_assertions))]
        TEST_SLOT_FIELDS.set(TEST_SLOT_FIELDS.get() + 1);
        if id.is_bound()
            && let Some(slot) = self.by_id.get(&id)
        {
            return Some(*slot);
        }
        let slot = if let Some(q) = qualifier {
            // Evaluation also accepts a literal dotted field name. Probe it
            // here so index construction never hashes every possible split.
            let dotted = [q, name].join(".");
            let qualified = self.by_qualified.get(&(q, name));
            let literal = self.by_name.get(dotted.as_str());
            match (qualified, literal) {
                (Some(a), Some(b)) => IndexedSlot {
                    first: a.first.min(b.first),
                    unique: a.unique && b.unique && a.first == b.first,
                },
                _ => *qualified.or(literal)?,
            }
        } else {
            *self.by_name.get(name)?
        };
        (!id.is_bound() || self.schema.field(slot.first).id.is_none()).then_some(slot)
    }

    /// Same first match as [`Schema::resolve_column`], including ID-less fallback.
    pub fn resolve_column(
        &self,
        id: goose_types::ColumnId,
        qualifier: Option<&str>,
        name: &str,
    ) -> Option<usize> {
        self.lookup(id, qualifier, name).map(|slot| slot.first)
    }

    /// Indexed equivalent of [`column_slot`].
    pub fn unique_slot(&self, expr: &Expr) -> Option<usize> {
        let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = expr
        else {
            return None;
        };
        let slot = self.lookup(*id, qualifier.as_deref(), name)?;
        slot.unique.then_some(slot.first)
    }

    pub fn resolved_col_ref(&self, i: usize) -> Option<Expr> {
        checked_col_ref(self.schema, i, |e| self.unique_slot(e))
    }
}

/// Source positions for materialized reads, matching physical layout restoration.
/// A repeated source cannot be inverted to a unique output position.
pub fn cte_replay_slots(producer: &Schema, consumer: &Schema) -> Vec<Option<usize>> {
    if producer == consumer {
        return (0..consumer.len()).map(Some).collect();
    }
    if producer.len() == consumer.len()
        && producer.fields.iter().zip(&consumer.fields).all(|(p, c)| {
            c.column_id().is_bound()
                && p.name == c.name
                && p.data_type == c.data_type
                && p.nullable == c.nullable
        })
    {
        let fresh = if producer.len() <= 16 {
            consumer
                .fields
                .iter()
                .all(|c| producer.index_of_id(c.column_id()).is_none())
        } else {
            let producer_ids: std::collections::HashSet<_> =
                producer.fields.iter().filter_map(|f| f.id).collect();
            consumer
                .fields
                .iter()
                .all(|c| !producer_ids.contains(&c.column_id()))
        };
        if fresh {
            return (0..consumer.len()).map(Some).collect();
        }
    }
    let index = SchemaSlotIndex::new(producer);
    let mut slots = Vec::with_capacity(consumer.len());
    let mut first = vec![None; producer.len()];
    for field in &consumer.fields {
        let source = index
            .lookup(field.column_id(), None, &field.name)
            .filter(|s| s.unique && producer.field(s.first).data_type == field.data_type)
            .map(|s| s.first)
            .filter(|&i| {
                if let Some(previous) = first[i] {
                    slots[previous] = None;
                    return false;
                }
                first[i] = Some(slots.len());
                true
            });
        slots.push(source);
    }
    slots
}

/// Build a reference only when it resolves uniquely back to the requested slot.
/// Keep the usual bare spelling when possible and qualify ID-less name collisions.
pub fn resolved_col_ref(schema: &Schema, i: usize) -> Option<Expr> {
    checked_col_ref(schema, i, |e| column_slot(e, schema))
}

fn checked_col_ref(
    schema: &Schema,
    i: usize,
    resolve: impl Fn(&Expr) -> Option<usize>,
) -> Option<Expr> {
    let field = schema.fields.get(i)?;
    let bare = crate::col_ref(field);
    if resolve(&bare) == Some(i) {
        return Some(bare);
    }
    if field.column_id().is_bound() {
        return None;
    }
    let qualified = crate::col_typed(
        Some(field.qualifier.clone()?),
        &field.name,
        field.data_type.clone(),
    );
    (resolve(&qualified) == Some(i)).then_some(qualified)
}

/// Bind through aliases only. Computed or ambiguous columns have no direct slot.
pub fn direct_slot(expr: &Expr, schema: &Schema) -> Option<usize> {
    column_slot(unalias(expr), schema)
}

// Amortize the index over repeated references in a wide projection. Small
// projections can use a bounded number of direct schema scans.
fn projection_resolver<'a>(
    input: &'a Schema,
    width: usize,
) -> impl Fn(&Expr) -> Option<usize> + 'a {
    let index = (width > 8 && input.len() > 16).then(|| SchemaSlotIndex::new(input));
    move |e| match &index {
        Some(index) => index.unique_slot(e),
        None => column_slot(e, input),
    }
}

/// Map input slots to their first representation-preserving projected outputs.
/// Binding proceeds only as far as the requested keys, shared across all proofs.
pub fn projected_slots<'a>(
    exprs: &'a [Expr],
    input: &'a Schema,
    output: &'a Schema,
) -> impl FnMut(usize) -> Option<usize> + 'a {
    let mut positions = None;
    let resolve = std::cell::LazyCell::new(move || projection_resolver(input, exprs.len()));
    let mut remaining = exprs.iter().zip(&output.fields).enumerate();
    move |wanted| {
        let positions = positions.get_or_insert_with(|| vec![None; input.len()]);
        if positions.get(wanted)?.is_none() {
            for (out, (expr, field)) in remaining.by_ref() {
                if let Some(i) =
                    resolve(unalias(expr)).filter(|&i| input.field(i).data_type == field.data_type)
                {
                    positions[i].get_or_insert(out);
                    if i == wanted {
                        break;
                    }
                }
            }
        }
        positions[wanted]
    }
}

/// Only equal physical types can share a partition or a built key filter.
pub fn equal_slots(left: &Expr, right: &Expr, ls: &Schema, rs: &Schema) -> Option<(usize, usize)> {
    let (l, r) = (direct_slot(left, ls)?, direct_slot(right, rs)?);
    (ls.field(l).data_type == rs.field(r).data_type).then_some((l, r))
}

/// Runtime membership accepts only ordinary equalities. Cardinality and
/// partitioning callers may pass an empty mask to include null-safe pairs.
pub fn equal_key_slots<'a>(
    on: &'a [(Expr, Expr)],
    null_safe: &'a [bool],
    ls: &'a Schema,
    rs: &'a Schema,
) -> impl Iterator<Item = (usize, usize)> + 'a {
    on.iter()
        .enumerate()
        .filter(|(i, _)| null_safe.get(*i) != Some(&true))
        .filter_map(|(_, (l, r))| equal_slots(l, r, ls, rs))
}

/// SQL equality preserves exact representation for these types.
pub fn is_substitutable_eq_type(ty: &DataType) -> bool {
    !ty.is_float() && *ty != DataType::Variant
}

/// Scalar result of an aggregate over exactly one row, when its typed expression
/// preserves the aggregate's NULL and numeric semantics.
pub fn singleton_aggregate_expr(mut agg: &Expr, schema: &Schema) -> Option<Expr> {
    use crate::AggFunc;
    while let Expr::Alias { expr, .. } = agg {
        agg = expr;
    }
    let Expr::Aggregate {
        func,
        args,
        filter: None,
        order_by,
        data_type,
        ..
    } = agg
    else {
        return None;
    };
    if !order_by.is_empty() {
        return None;
    }
    let scalar_input = |e: &Expr| match e {
        Expr::ScalarFunction {
            func: crate::ScalarFunc::Coalesce,
            args,
            ..
        } => {
            args.iter()
                .all(|arg| column_slot(arg, schema).is_some() || matches!(arg, Expr::Literal(_)))
                && e.is_infallible_with(
                    Some(schema),
                    false,
                    &|f| f == crate::ScalarFunc::Coalesce,
                    None,
                )
        }
        _ => column_slot(e, schema).is_some(),
    };
    let value = match (*func, args.as_slice()) {
        (AggFunc::Count, []) => crate::lit(1_i64),
        (AggFunc::Count, [col]) if column_slot(col, schema).is_some() => Expr::Case {
            operand: None,
            when_then: vec![(Expr::IsNull(Box::new(col.clone())), crate::lit(0_i64))],
            else_expr: Some(Box::new(crate::lit(1_i64))),
            data_type: DataType::Int64,
        },
        (AggFunc::Min | AggFunc::Max, [col])
            if column_slot(col, schema).is_some() && is_substitutable_eq_type(data_type) =>
        {
            col.clone()
        }
        (AggFunc::Sum, [col])
            if scalar_input(col)
                && (data_type.is_integer() || matches!(data_type, DataType::Decimal(..))) =>
        {
            crate::cast(col.clone(), data_type.clone())
        }
        _ => return None,
    };
    Some(value)
}

pub fn expression_constant<'a>(
    expr: &'a Expr,
    schema: &Schema,
    constants: &'a HashMap<usize, ScalarValue>,
) -> Option<&'a ScalarValue> {
    resolved_constant(expr, schema, constants, |e| column_slot(e, schema))
}

fn resolved_constant<'a>(
    expr: &'a Expr,
    schema: &Schema,
    constants: &'a HashMap<usize, ScalarValue>,
    resolve: impl FnOnce(&Expr) -> Option<usize>,
) -> Option<&'a ScalarValue> {
    let value = match unalias(expr) {
        Expr::Literal(v) => v,
        _ if constants.is_empty() => return None,
        other => {
            let slot = resolve(other)?;
            let value = constants.get(&slot)?;
            if value.data_type() != schema.field(slot).data_type {
                return None;
            }
            value
        }
    };
    (!value.is_null() && is_substitutable_eq_type(&value.data_type())).then_some(value)
}

fn unalias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias { expr: inner, .. } = expr {
        expr = inner;
    }
    expr
}

fn non_null_domain(dt: &DataType) -> ProvenDomain {
    ProvenDomain::null_only(dt.clone()).complement()
}

fn nullable_domain(d: &ProvenDomain) -> ProvenDomain {
    d.union(&ProvenDomain::null_only(d.data_type().clone()))
}

fn extend_hull(hull: &mut Option<(DomainCut, DomainCut)>, start: &DomainCut, end: &DomainCut) {
    match hull {
        Some((lo, hi)) => {
            if start.cmp_cut(lo).is_lt() {
                *lo = start.clone();
            }
            if end.cmp_cut(hi).is_gt() {
                *hi = end.clone();
            }
        }
        None => *hull = Some((start.clone(), end.clone())),
    }
}

/// Retain the outer bounds and NULL and NaN membership when there are too many
/// ranges to carry through subsequent intersections.
pub fn widen_domain(d: ProvenDomain, max_ranges: usize) -> ProvenDomain {
    let ranges = d.ranges();
    if ranges.len() <= max_ranges {
        return d;
    }
    let Some(hull) = ValueRange::new(
        ranges.first().expect("non-empty").start().clone(),
        ranges.last().expect("non-empty").end().clone(),
    ) else {
        return ProvenDomain::all(d.data_type().clone());
    };
    ValueDomain::try_from_parts(
        d.data_type().clone(),
        vec![hull],
        d.may_be_null(),
        d.may_be_nan(),
    )
    .map(ProvenDomain::new)
    .unwrap_or_else(|_| ProvenDomain::all(d.data_type().clone()))
}

pub(super) fn union_domains(
    dt: &DataType,
    domains: impl IntoIterator<Item = ProvenDomain>,
) -> ProvenDomain {
    let (mut may_be_null, mut may_be_nan) = (false, false);
    let mut ranges = Vec::new();
    let mut hull: Option<(DomainCut, DomainCut)> = None;
    let mut hull_only = false;
    for d in domains {
        if d.data_type() != dt {
            return ProvenDomain::all(dt.clone());
        }
        may_be_null |= d.may_be_null();
        may_be_nan |= d.may_be_nan();
        let src = d.ranges();
        if let (Some(first), Some(last)) = (src.first(), src.last()) {
            extend_hull(&mut hull, first.start(), last.end());
        }
        if !hull_only {
            if ranges.len().saturating_add(src.len()) > MAX_BATCH_UNION_RANGES {
                ranges.clear();
                hull_only = true;
            } else {
                ranges.extend(src.iter().cloned());
            }
        }
    }
    if hull_only {
        let Some((lo, hi)) = hull else {
            return ValueDomain::try_from_parts(dt.clone(), Vec::new(), may_be_null, may_be_nan)
                .map(ProvenDomain::new)
                .unwrap_or_else(|_| ProvenDomain::all(dt.clone()));
        };
        let Some(enclosing) = ValueRange::new(lo, hi) else {
            return ProvenDomain::all(dt.clone());
        };
        return ValueDomain::try_from_parts(dt.clone(), vec![enclosing], may_be_null, may_be_nan)
            .map(ProvenDomain::new)
            .unwrap_or_else(|_| ProvenDomain::all(dt.clone()));
    }
    ValueDomain::try_from_parts(dt.clone(), ranges, may_be_null, may_be_nan)
        .map(ProvenDomain::new)
        .map(|d| widen_domain(d, MAX_DOMAIN_RANGES))
        .unwrap_or_else(|_| ProvenDomain::all(dt.clone()))
}

fn scalar_domain<'a>(
    dt: &DataType,
    values: impl Iterator<Item = &'a ScalarValue>,
) -> Option<ProvenDomain> {
    let (mut null, mut nan) = (false, false);
    let mut ranges = Vec::new();
    let mut hull: Option<(DomainCut, DomainCut)> = None;
    let mut hull_only = false;
    for v in values {
        match v {
            ScalarValue::Null(_) => null = true,
            ScalarValue::Float32(x) if x.is_nan() => nan = true,
            ScalarValue::Float64(x) if x.is_nan() => nan = true,
            _ => {
                let point = ValueRange::point(v.clone())?;
                extend_hull(&mut hull, point.start(), point.end());
                if !hull_only {
                    if ranges.len() >= MAX_BATCH_UNION_RANGES {
                        ranges.clear();
                        hull_only = true;
                    } else {
                        ranges.push(point);
                    }
                }
            }
        }
    }
    if hull_only {
        let (lo, hi) = hull?;
        let enclosing = ValueRange::new(lo, hi)?;
        return ValueDomain::try_from_parts(dt.clone(), vec![enclosing], null, nan)
            .ok()
            .map(ProvenDomain::new);
    }
    ValueDomain::try_from_parts(dt.clone(), ranges, null, nan)
        .ok()
        .map(ProvenDomain::new)
        .map(|d| widen_domain(d, MAX_DOMAIN_RANGES))
}

// Integer ranges normalize to closed endpoints. Reject the entire mapping on any overflow.
fn map_integer(d: &ProvenDomain, dt: &DataType, delta: i128) -> Option<ProvenDomain> {
    if !dt.is_integer() || !d.data_type().is_integer() {
        return None;
    }
    let shift =
        |v: &ScalarValue| ScalarValue::from_integer(v.as_integer()?.checked_add(delta)?, dt).ok();
    let ranges = d
        .ranges()
        .iter()
        .map(|r| ValueRange::closed(shift(r.start().value()?)?, shift(r.end().value()?)?))
        .collect::<Option<_>>()?;
    ValueDomain::try_from_parts(dt.clone(), ranges, d.may_be_null(), false)
        .ok()
        .map(ProvenDomain::new)
}

#[stacksafe::stacksafe]
fn derive_expr_domain(
    expr: &Expr,
    schema: &Schema,
    props: &LogicalProperties,
    resolve: &impl Fn(&Expr) -> Option<usize>,
) -> (bool, Option<ProvenDomain>) {
    let derive = |e: &Expr| derive_expr_domain(e, schema, props, resolve);
    let unknown = (false, None);
    match unalias(expr) {
        e @ Expr::Column { .. } => resolve(e).map_or(unknown, |i| {
            (props.is_non_null(i), props.domain(i).cloned())
        }),
        Expr::Literal(v) => (
            !v.is_null(),
            scalar_domain(&v.data_type(), std::iter::once(v)),
        ),
        Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            data_type,
        } => {
            let (ln, ld) = derive(left);
            let (rn, rd) = derive(right);
            let dt = if *data_type == DataType::Null {
                expr.data_type(schema).unwrap_or(DataType::Null)
            } else {
                data_type.clone()
            };
            let domain = match (unalias(left), op, unalias(right)) {
                (_, BinaryOp::Add, Expr::Literal(v)) => ld.zip(v.as_integer()),
                (Expr::Literal(v), BinaryOp::Add, _) => rd.zip(v.as_integer()),
                (_, BinaryOp::Sub, Expr::Literal(v)) => {
                    ld.zip(v.as_integer().and_then(i128::checked_neg))
                }
                _ => None,
            }
            .and_then(|(d, delta)| map_integer(&d, &dt, delta));
            (ln && rn, domain)
        }
        Expr::Cast { expr, data_type } => {
            let Ok(src) = expr.data_type(schema) else {
                return unknown;
            };
            if src == *data_type {
                return derive(expr);
            }
            if src.is_integer() && data_type.is_integer() && src.widens_to(data_type) {
                let (nn, d) = derive(expr);
                return (nn, d.and_then(|d| map_integer(&d, data_type, 0)));
            }
            unknown
        }
        Expr::Case {
            operand: None,
            when_then,
            else_expr,
            data_type,
        } => {
            let (mut nn, first) = else_expr.as_deref().map_or_else(
                || (false, Some(ProvenDomain::null_only(data_type.clone()))),
                derive,
            );
            let mut branches = Vec::with_capacity(when_then.len() + 1);
            let mut all_known = true;
            if let Some(d) = first.filter(|d| d.data_type() == data_type) {
                branches.push(d);
            } else {
                all_known = false;
            }
            for (_, e) in when_then {
                let (present, d) = derive(e);
                nn &= present;
                if all_known {
                    if let Some(d) = d.filter(|d| d.data_type() == data_type) {
                        branches.push(d);
                    } else {
                        all_known = false;
                    }
                }
            }
            (nn, all_known.then(|| union_domains(data_type, branches)))
        }
        Expr::ScalarFunction {
            func: crate::ScalarFunc::Coalesce,
            args,
            data_type,
        } if !args.is_empty() => {
            let mut branches = Vec::with_capacity(args.len());
            let mut all_known = true;
            for e in args {
                let (nn, d) = derive(e);
                if all_known {
                    if let Some(d) = d.filter(|d| d.data_type() == data_type) {
                        branches.push(d);
                    } else {
                        all_known = false;
                    }
                }
                if nn {
                    return (
                        true,
                        all_known.then(|| {
                            union_domains(data_type, branches)
                                .intersect(&non_null_domain(data_type))
                        }),
                    );
                }
            }
            (false, all_known.then(|| union_domains(data_type, branches)))
        }
        _ => unknown,
    }
}

fn count_domain(lo: i64, max_rows: Option<usize>) -> ProvenDomain {
    let Some(hi) = max_rows.and_then(|n| i64::try_from(n).ok()) else {
        // Without a proven <= i64::MAX row bound, COUNT/rank accumulation via
        // `u64 as i64` is still strictly non-null but its sign is unproven.
        return non_null_domain(&DataType::Int64);
    };
    let ranges = ValueRange::closed(lo.into(), hi.into())
        .into_iter()
        .collect();
    ProvenDomain::new(
        ValueDomain::try_from_parts(DataType::Int64, ranges, false, false)
            .expect("valid count bounds"),
    )
}

impl OrderKey {
    pub fn resolve(key: &SortExpr, schema: &Schema) -> Option<Self> {
        Some(Self {
            slot: direct_slot(&key.expr, schema)?,
            ascending: key.asc,
            nulls_first: key.nulls_first,
        })
    }
    /// The longest leading sequence representable as output columns.
    pub fn prefix(keys: &[SortExpr], schema: &Schema) -> Vec<Self> {
        keys.iter()
            .map_while(|key| Self::resolve(key, schema))
            .collect()
    }

    pub fn satisfies(delivered: &[Self], required: &[SortExpr], schema: &Schema) -> bool {
        !required.is_empty()
            && required.len() <= delivered.len()
            && required
                .iter()
                .zip(delivered)
                .all(|(key, delivered)| Self::resolve(key, schema) == Some(*delivered))
    }

    pub fn remap(
        delivered: &[Self],
        mut output_slot: impl FnMut(usize) -> Option<usize>,
    ) -> Vec<Self> {
        delivered
            .iter()
            .map_while(|key| {
                Some(Self {
                    slot: output_slot(key.slot)?,
                    ..*key
                })
            })
            .collect()
    }
}

/// Nonredundant positional keys proven unique within their caller's scope.
/// An empty key proves at most one row. An empty set carries no proof.
#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct UniqueKeySet(Vec<Vec<usize>>);

impl UniqueKeySet {
    pub fn one(key: Vec<usize>) -> Self {
        Self(vec![key])
    }

    pub fn iter(&self) -> impl Iterator<Item = &[usize]> {
        self.0.iter().map(Vec::as_slice)
    }

    pub fn unique_on(&self, slots: &[usize]) -> bool {
        self.iter().any(|key| key.iter().all(|i| slots.contains(i)))
    }

    /// Extra grouping expressions cannot merge rows already distinguished by
    /// the direct, typed output slots of a candidate key.
    pub fn unique_on_exprs(&self, exprs: &[Expr], schema: &Schema) -> bool {
        self.iter().any(|key| {
            key.iter()
                .all(|&i| exprs.iter().any(|e| direct_slot(e, schema) == Some(i)))
        })
    }

    pub fn remap(&self, mut position: impl FnMut(usize) -> Option<usize>) -> Self {
        Self(
            self.iter()
                .filter_map(|key| key.iter().copied().map(&mut position).collect())
                .collect(),
        )
    }

    fn canonical(mut keys: Vec<Vec<usize>>, constants: &HashMap<usize, ScalarValue>) -> Self {
        for key in &mut keys {
            key.retain(|i| !constants.contains_key(i));
            key.sort_unstable();
            key.dedup();
        }
        keys.sort_unstable_by(|a, b| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
        let mut set = Self::default();
        for key in keys {
            if !set.unique_on(&key) {
                set.0.push(key);
                // Bound the search on wide joins.
                if set.0.len() == 16 {
                    break;
                }
            }
        }
        set
    }
}

#[derive(Default, Debug, Clone)]
pub struct LogicalProperties {
    /// The output layout in which the positional facts below were proved.
    pub schema: Option<Arc<Schema>>,
    pub min_rows: usize,
    pub max_rows: Option<usize>,
    /// All SQL expressions in this subtree are safe on an enlarged evaluation domain.
    pub infallible: bool,
    pub unique_keys: UniqueKeySet,
    /// Non-null, representation-preserving constants keyed by output slot.
    pub constants: HashMap<usize, ScalarValue>,
    /// Slots guaranteed to be non-null on every output row.
    pub non_null: BTreeSet<usize>,
    /// Proven value restrictions, keyed by output slot.
    pub domains: BTreeMap<usize, ProvenDomain>,
    /// Sorted disjoint classes of non-null, representation-preserving equalities.
    pub equivalences: Vec<Vec<usize>>,
    /// Longest proven leading order of direct output slots.
    pub ordering: Vec<OrderKey>,
}

impl LogicalProperties {
    pub fn is_non_null(&self, slot: usize) -> bool {
        self.non_null.contains(&slot)
            || self.domain(slot).is_some_and(ProvenDomain::is_non_null)
            || self.constants.contains_key(&slot)
    }

    pub fn domain(&self, slot: usize) -> Option<&ProvenDomain> {
        self.domains.get(&slot)
    }

    pub fn equivalence_class(&self, slot: usize) -> Option<&[usize]> {
        self.equivalences
            .iter()
            .find(|c| {
                #[cfg(test)]
                TEST_EQUIVALENCE_PROBES.set(TEST_EQUIVALENCE_PROBES.get() + 1);
                c.binary_search(&slot).is_ok()
            })
            .map(Vec::as_slice)
    }

    pub fn is_contradictory(&self) -> bool {
        self.max_rows == Some(0)
    }

    fn domain_or_all(&self, slot: usize, dt: &DataType) -> ProvenDomain {
        self.domain(slot).cloned().unwrap_or_else(|| {
            if let Some(v) = self.constants.get(&slot)
                && let Some(d) = scalar_domain(dt, std::iter::once(v))
            {
                return d;
            }
            if self.is_non_null(slot) {
                non_null_domain(dt)
            } else {
                ProvenDomain::all(dt.clone())
            }
        })
    }

    // Recording expression results never changes the number of rows.
    fn record_domain(&mut self, slot: usize, d: ProvenDomain) {
        let d = widen_domain(d, MAX_DOMAIN_RANGES);
        if d.is_non_null() {
            self.non_null.insert(slot);
        } else if d == ProvenDomain::all(d.data_type().clone()) {
            return;
        }
        if let Some(v) = d.singleton_literal() {
            self.constants.insert(slot, v);
        }
        self.domains.insert(slot, d);
    }

    fn tighten_domain(&mut self, slot: usize, d: ProvenDomain) {
        let mut d = widen_domain(d, MAX_DOMAIN_RANGES);
        if let Some(old) = self.domain(slot) {
            d = old.intersect(&d);
        } else if self.is_non_null(slot) {
            d = d.intersect(&self.domain_or_all(slot, d.data_type()));
        }
        self.record_restriction(slot, d);
    }

    fn record_restriction(&mut self, slot: usize, d: ProvenDomain) {
        if d.is_empty() {
            self.min_rows = 0;
            self.max_rows = Some(0);
            self.constants.remove(&slot);
        }
        self.record_domain(slot, d);
    }

    fn add_equivalence(&mut self, a: usize, b: usize, dt: &DataType) {
        let mut shared = non_null_domain(dt);
        // Float domains canonicalize signed zero and include NaN when both inputs allow it.
        if *dt != DataType::Variant {
            for i in [a, b] {
                if let Some(d) = self.domain(i) {
                    shared = widen_domain(shared.intersect(d), MAX_DOMAIN_RANGES);
                }
            }
        }
        self.tighten_domain(a, shared.clone());
        self.tighten_domain(b, shared);
        if a == b || !is_substitutable_eq_type(dt) {
            return;
        }
        let mut merged = vec![a, b];
        self.equivalences.retain(|class| {
            if class.contains(&a) || class.contains(&b) {
                merged.extend_from_slice(class);
                false
            } else {
                true
            }
        });
        merged.sort_unstable();
        merged.dedup();
        self.equivalences.push(merged);
        self.equivalences.sort_unstable_by_key(|c| c[0]);
    }

    // Intersect each class once after all conjuncts or join keys have been added.
    fn propagate_equivalences(&mut self) {
        let classes = std::mem::take(&mut self.equivalences);
        for class in &classes {
            let domain = class
                .iter()
                .filter_map(|i| self.domains.get(i).cloned())
                .reduce(|a, b| widen_domain(a.intersect(&b), MAX_DOMAIN_RANGES));
            if let Some(d) = domain {
                for &slot in class {
                    self.record_restriction(slot, d.clone());
                }
            }
        }
        self.equivalences = classes;
        let keys = std::mem::take(&mut self.unique_keys);
        self.set_candidate_keys(keys.0);
    }

    pub fn apply_filter_predicate(&mut self, predicate: &Expr, schema: &Schema) {
        self.apply_filter_predicate_with_index(predicate, &SchemaSlotIndex::new(schema));
    }

    pub fn apply_filter_predicate_with_index(
        &mut self,
        predicate: &Expr,
        index: &SchemaSlotIndex<'_>,
    ) {
        let schema = index.schema();
        let direct = |e: &Expr| index.unique_slot(unalias(e));
        for term in crate::split_conjunction(predicate.clone()) {
            let term = unalias(&term);
            // Singleton comparisons also populate constants through record_domain.
            if let Some((i, d)) = ProvenDomain::from_predicate_with_index(term, index) {
                self.tighten_domain(i, d);
            } else if let Expr::BinaryExpr {
                left,
                op: BinaryOp::Eq,
                right,
                ..
            } = term
            {
                if let (Some(a), Some(b)) = (direct(left), direct(right))
                    && schema.field(a).data_type == schema.field(b).data_type
                {
                    self.add_equivalence(a, b, &schema.field(a).data_type);
                }
            } else if let Expr::IsNotNull(inner) = term
                && let Some(i) = direct(inner)
            {
                self.tighten_domain(i, non_null_domain(&schema.field(i).data_type));
            }
        }
        self.propagate_equivalences();
    }

    fn project(&self, exprs: &[Expr], input: &Schema, output: &Schema) -> Self {
        let mut p = Self {
            min_rows: self.min_rows,
            max_rows: self.max_rows,
            ..Self::default()
        };
        let resolve = projection_resolver(input, exprs.len());
        let representatives: HashMap<_, _> = self
            .equivalences
            .iter()
            .flat_map(|class| class.iter().map(|&i| (i, class[0])))
            .collect();
        #[cfg(test)]
        TEST_EQUIVALENCE_PROBES.set(TEST_EQUIVALENCE_PROBES.get() + representatives.len());
        let mut classes = BTreeMap::<usize, Vec<usize>>::new();
        for (i, (expr, f)) in exprs.iter().zip(&output.fields).enumerate() {
            if let Some(v) = resolved_constant(expr, input, &self.constants, &resolve)
                && f.data_type == v.data_type()
            {
                p.constants.insert(i, v.clone());
            }
            let (nn, domain) = derive_expr_domain(expr, input, self, &resolve);
            if let Some(d) = domain.filter(|d| d.data_type() == &f.data_type) {
                p.record_domain(i, d);
            }
            if nn {
                p.non_null.insert(i);
                if is_substitutable_eq_type(&f.data_type)
                    && let Some(src) = resolve(unalias(expr))
                    && input.field(src).data_type == f.data_type
                {
                    #[cfg(test)]
                    TEST_EQUIVALENCE_PROBES.set(TEST_EQUIVALENCE_PROBES.get() + 1);
                    let key = representatives.get(&src).copied().unwrap_or(src);
                    classes.entry(key).or_default().push(i);
                }
            }
        }
        p.equivalences = classes.into_values().filter(|c| c.len() > 1).collect();
        p.equivalences.sort_unstable_by_key(|c| c[0]);
        p
    }

    /// Materialized streams can interleave, and a differing consumer layout
    /// is projected from the producer before any consumer predicate runs.
    pub fn for_cte_consumer(&self, consumer: &Schema) -> Self {
        if let Some(producer) = self.schema.as_deref()
            && producer == consumer
        {
            let mut p = self.clone();
            // Field equality ignores qualifiers. Downstream expressions still
            // bind against the consumer's qualifiers after positional replay.
            if producer
                .fields
                .iter()
                .zip(&consumer.fields)
                .any(|(a, b)| a.qualifier != b.qualifier)
            {
                p.schema = Some(Arc::new(consumer.clone()));
            }
            p.ordering.clear();
            return p;
        }
        let mut p = Self {
            schema: Some(Arc::new(consumer.clone())),
            min_rows: self.min_rows,
            max_rows: self.max_rows,
            ..Self::default()
        };
        let Some(producer) = self.schema.as_deref() else {
            return p;
        };
        let mut outputs = vec![None; producer.len()];
        p.infallible = self.infallible;
        for (out, source) in cte_replay_slots(producer, consumer).into_iter().enumerate() {
            let Some(i) = source else {
                p.infallible = false;
                continue;
            };
            outputs[i] = Some(out);
            if let Some(v) = self.constants.get(&i) {
                p.constants.insert(out, v.clone());
            }
            if self.non_null.contains(&i) {
                p.non_null.insert(out);
            }
            if let Some(d) = self.domain(i) {
                p.domains.insert(out, d.clone());
            }
        }
        let output = |i| outputs[i];
        p.unique_keys = self.unique_keys.remap(output);
        for class in &self.equivalences {
            let mut mapped: Vec<_> = class.iter().copied().filter_map(output).collect();
            if mapped.len() > 1 {
                mapped.sort_unstable();
                p.equivalences.push(mapped);
            }
        }
        p.equivalences.sort_unstable_by_key(|c| c[0]);
        p
    }

    pub fn derive(plan: &LogicalPlan) -> Self {
        Self::with_ctes(plan, &HashMap::new())
    }

    pub fn with_ctes(plan: &LogicalPlan, ctes: &HashMap<u64, LogicalPlan>) -> Self {
        Self::derive_in(plan, ctes, &mut HashMap::new())
    }

    pub fn in_scope(plan: &LogicalPlan, scope: &HashMap<u64, Self>) -> Self {
        Self::derive_in(plan, &HashMap::new(), &mut scope.clone())
    }

    pub fn in_scope_mut(plan: &LogicalPlan, scope: &mut HashMap<u64, Self>) -> Self {
        Self::derive_in(plan, &HashMap::new(), scope)
    }

    #[stacksafe::stacksafe]
    fn derive_in(
        plan: &LogicalPlan,
        ctes: &HashMap<u64, LogicalPlan>,
        scoped: &mut HashMap<u64, Self>,
    ) -> Self {
        match plan {
            LogicalPlan::CteRef { id, schema } => {
                if let Some(p) = scoped.get(id) {
                    return p.for_cte_consumer(schema);
                }
                let p = if let Some(def) = ctes.get(id) {
                    // Unknown for recursive references, including malformed cyclic IR.
                    scoped.insert(*id, Self::default());
                    let p = Self::derive_in(def, ctes, scoped);
                    scoped.remove(id);
                    p
                } else {
                    Self::default()
                };
                p.for_cte_consumer(schema)
            }
            LogicalPlan::WithCtes { ctes: defs, body } => {
                let mut restore = Vec::with_capacity(defs.len());
                let mut safe = true;
                for def in defs {
                    restore.push((def.id, scoped.insert(def.id, Self::default())));
                    let p = Self::derive_in(&def.plan, ctes, scoped);
                    safe &= p.infallible;
                    scoped.insert(def.id, p);
                }
                let mut p = Self::derive_in(body, ctes, scoped);
                p.infallible &= safe;
                for (id, previous) in restore.into_iter().rev() {
                    if let Some(previous) = previous {
                        scoped.insert(id, previous);
                    } else {
                        scoped.remove(&id);
                    }
                }
                p
            }
            _ => Self::from_children(
                plan,
                plan.children()
                    .into_iter()
                    .map(|child| Self::derive_in(child, ctes, scoped))
                    .collect(),
            ),
        }
    }

    /// Derive one node using facts in child order. CTE references are resolved by the caller.
    pub fn from_children(plan: &LogicalPlan, children: Vec<Self>) -> Self {
        let schemas: Vec<_> = children.iter().map_while(|p| p.schema.clone()).collect();
        let refs: Vec<_> = schemas.iter().map(Arc::as_ref).collect();
        Self::from_children_with_schemas(plan, children, &refs)
    }

    /// Derive one node using precomputed child schemas so pass-through nodes (`Sort`, `Filter`,
    /// `Distinct`, `TopN`) never recursively walk down to a leaf to recompute `input.schema()`.
    pub fn from_children_with_schemas(
        plan: &LogicalPlan,
        children: Vec<Self>,
        input_schemas: &[&Schema],
    ) -> Self {
        let safe = children.iter().all(|p| p.infallible) && node_is_infallible(plan, input_schemas);
        let schema = output_schema(
            plan,
            children.last().and_then(|p| p.schema.as_ref()),
            input_schemas.first().copied(),
        );
        let mut facts = Self::from_inputs(plan, children.into_iter(), input_schemas);
        facts.schema = Some(schema);
        facts.infallible = safe;
        facts
    }

    fn from_inputs<'a>(
        plan: &'a LogicalPlan,
        mut children: impl Iterator<Item = Self>,
        input_schemas: &[&'a Schema],
    ) -> Self {
        let mut next = || children.next().expect("logical input facts");
        let child_schema =
            |idx: usize, fallback: &'a LogicalPlan| -> std::borrow::Cow<'a, Schema> {
                match input_schemas.get(idx).copied() {
                    Some(s) => std::borrow::Cow::Borrowed(s),
                    None => fallback.schema_ref(),
                }
            };
        use LogicalPlan::*;
        let exact = |rows| Self {
            min_rows: rows,
            max_rows: Some(rows),
            ..Self::default()
        };
        match plan {
            Values { rows, schema } => {
                let mut p = exact(rows.len());
                if rows.iter().all(|r| r.len() == schema.fields.len()) {
                    for (i, f) in schema.fields.iter().enumerate() {
                        if let Some(d) = scalar_domain(&f.data_type, rows.iter().map(|r| &r[i])) {
                            p.record_domain(i, d);
                        }
                    }
                }
                p
            }
            EmptyRelation {
                produce_one_row,
                schema,
            } => {
                let mut p = exact(usize::from(*produce_one_row));
                if !produce_one_row {
                    for (i, f) in schema.fields.iter().enumerate() {
                        p.record_domain(i, ProvenDomain::empty(f.data_type.clone()));
                    }
                }
                p
            }
            // Scan limits, advisory filters, and inferred schema nullability are not
            // guaranteed enforced constraints; enforcing Filter nodes prove predicates.
            TableScan(_) => Self::default(),
            CteRef { .. } => Self::default(),
            WithCtes { .. } => children.last().unwrap_or_default(),
            Project {
                input,
                exprs,
                schema: output,
            } => {
                let child = next();
                let schema = child_schema(0, input);
                let mut p = child.project(exprs, &schema, output);
                let mut output_slot = projected_slots(exprs, &schema, output);
                p.set_candidate_keys(child.unique_keys.remap(&mut output_slot).0);
                p.ordering = OrderKey::remap(&child.ordering, output_slot);
                p
            }
            Filter { input, predicate } => {
                let mut p = next();
                p.min_rows = 0;
                p.apply_filter_predicate(predicate, &child_schema(0, input));
                p
            }
            Sort { input, exprs } | TopN { input, exprs, .. } => {
                let mut p = next();
                let schema = child_schema(0, input);
                p.ordering = OrderKey::prefix(exprs, &schema);
                if let TopN { fetch, .. } = plan {
                    p.limit(0, Some(*fetch));
                }
                p
            }
            Limit { skip, fetch, .. } => {
                let mut p = next();
                p.limit(*skip, *fetch);
                p
            }
            Distinct { input } => {
                let p = next();
                let width = child_schema(0, input).len();
                Self {
                    min_rows: p.min_rows.min(1),
                    max_rows: p.max_rows,
                    unique_keys: UniqueKeySet::one(
                        (0..width)
                            .filter(|i| !p.constants.contains_key(i))
                            .collect(),
                    ),
                    ordering: Vec::new(),
                    ..p
                }
            }
            Aggregate {
                group_exprs,
                aggr_exprs,
                default_groups,
                input,
                schema,
            } if default_groups.is_empty() => {
                let child = next();
                let input = child_schema(0, input);
                let mut p = if group_exprs.is_empty() {
                    exact(1)
                } else {
                    let mut p = child.project(group_exprs, &input, schema);
                    p.min_rows = p.min_rows.min(1);
                    p.set_candidate_keys(vec![(0..group_exprs.len()).collect()]);
                    p
                };
                for (i, e) in aggr_exprs.iter().enumerate() {
                    let slot = group_exprs.len() + i;
                    let Some(field) = schema.fields.get(slot) else {
                        continue;
                    };
                    let dt = &field.data_type;
                    let Expr::Aggregate {
                        func, args, filter, ..
                    } = unalias(e)
                    else {
                        continue;
                    };
                    match (func, args.as_slice()) {
                        (crate::AggFunc::Count, _) if *dt == DataType::Int64 => {
                            p.record_domain(slot, count_domain(0, child.max_rows));
                        }
                        (crate::AggFunc::Min | crate::AggFunc::Max, [arg]) => {
                            let (nn, d) = derive_expr_domain(arg, &input, &child, &|e| {
                                column_slot(e, &input)
                            });
                            if let Some(d) = d.filter(|d| d.data_type() == dt) {
                                let nullable = child.min_rows == 0 || !nn || filter.is_some();
                                p.record_domain(
                                    slot,
                                    if nullable { nullable_domain(&d) } else { d },
                                );
                            }
                        }
                        _ => {}
                    }
                }
                p
            }
            Join {
                left,
                right,
                join_type,
                on,
                filter,
                schema,
            } => {
                let ls = child_schema(0, left);
                let rs = child_schema(1, right);
                multiplicity::join(
                    *join_type,
                    on,
                    filter.as_ref(),
                    (&ls, &rs),
                    schema,
                    next(),
                    next(),
                )
            }
            Union { all, schema, .. } | SetOperation { all, schema, .. } => {
                let operation = match plan {
                    SetOperation { op, .. } => Some(*op),
                    _ => None,
                };
                multiplicity::set(children, operation, *all, schema)
            }
            AsofJoin { join_type, .. } => {
                let mut p = next();
                p.ordering.clear();
                if *join_type == crate::AsofJoinType::Inner {
                    p.min_rows = 0;
                }
                p
            }
            Window {
                input,
                window_exprs,
                partition_limit,
                ..
            } => {
                let mut p = next();
                p.ordering.clear();
                let start = child_schema(0, input).len();
                let prefix = crate::WindowExpr::prefix_function(window_exprs);
                for (i, w) in window_exprs.iter().enumerate() {
                    if w.func.is_rank() {
                        // A prefix that retains peers may include more rows than the limit.
                        let mut upper = p.max_rows;
                        if prefix == Some(w.func)
                            && let Some(n) = *partition_limit
                        {
                            upper = Some(upper.unwrap_or(n).min(n));
                        }
                        p.record_domain(start + i, count_domain(1, upper));
                    } else if w.func == WindowFunc::Count {
                        p.record_domain(start + i, count_domain(0, p.max_rows));
                    }
                }
                if partition_limit == &Some(0) {
                    p.limit(0, Some(0));
                } else if partition_limit.is_some() {
                    p.min_rows = p.min_rows.min(1);
                }
                p
            }
            _ => Self::default(),
        }
    }

    fn limit(&mut self, skip: usize, fetch: Option<usize>) {
        self.min_rows = self
            .min_rows
            .saturating_sub(skip)
            .min(fetch.unwrap_or(usize::MAX));
        let available = self.max_rows.map(|n| n.saturating_sub(skip));
        self.max_rows = match (available, fetch) {
            (Some(a), Some(b)) => Some(a.min(b)),
            _ => available.or(fetch),
        };
    }

    pub fn candidate_keys(&self) -> impl Iterator<Item = &[usize]> {
        self.unique_keys.iter()
    }

    fn set_candidate_keys(&mut self, keys: Vec<Vec<usize>>) {
        self.unique_keys = UniqueKeySet::canonical(keys, &self.constants);
    }

    pub fn unique_on(&self, slots: &[usize]) -> bool {
        self.max_rows.is_some_and(|n| n <= 1) || self.unique_keys.unique_on(slots)
    }

    pub fn ordered_on(&self, keys: &[SortExpr], schema: &Schema) -> bool {
        let mut ordered = self
            .ordering
            .iter()
            .filter(|k| !self.constants.contains_key(&k.slot));
        !keys.is_empty()
            && keys.iter().all(|e| {
                OrderKey::resolve(e, schema).is_some_and(|k| {
                    self.constants.contains_key(&k.slot) || ordered.next() == Some(&k)
                })
            })
    }
}

/// Transform nodes bottom up using proven properties of their inputs. The rewrite must
/// preserve the original result schema, multiplicities and values.
pub fn rewrite_with_properties(
    plan: LogicalPlan,
    rewrite: &mut impl FnMut(
        LogicalPlan,
        &[LogicalProperties],
    ) -> Result<crate::Transformed<LogicalPlan>, goose_common::IrError>,
) -> Result<crate::Transformed<LogicalPlan>, goose_common::IrError> {
    #[stacksafe::stacksafe]
    fn visit(
        plan: LogicalPlan,
        scope: &HashMap<u64, LogicalProperties>,
        rewrite: &mut impl FnMut(
            LogicalPlan,
            &[LogicalProperties],
        )
            -> Result<crate::Transformed<LogicalPlan>, goose_common::IrError>,
    ) -> Result<(crate::Transformed<LogicalPlan>, LogicalProperties), goose_common::IrError> {
        let mut inputs = Vec::new();
        let mut local = if let LogicalPlan::WithCtes { ctes, .. } = &plan {
            Some((
                ctes.iter().map(|c| c.id).collect::<Vec<_>>().into_iter(),
                scope.clone(),
            ))
        } else {
            None
        };
        let children = crate::map_plan_children(plan, |child| {
            let id = local.as_mut().and_then(|(ids, local)| {
                let id = ids.next()?;
                local.remove(&id);
                Some(id)
            });
            let (changed, facts) = visit(
                child,
                local.as_ref().map_or(scope, |(_, scoped)| scoped),
                rewrite,
            )?;
            if let Some((id, (_, local))) = id.zip(local.as_mut()) {
                local.insert(id, facts.clone());
            }
            inputs.push(facts);
            Ok(changed)
        })?;
        let facts = if let LogicalPlan::CteRef { id, schema } = &children.data {
            scope
                .get(id)
                .unwrap_or(&LogicalProperties::default())
                .for_cte_consumer(schema)
        } else {
            LogicalProperties::from_children(&children.data, inputs.clone())
        };
        let mut result = rewrite(children.data, &inputs)?;
        result.transformed |= children.transformed;
        Ok((result, facts))
    }
    visit(plan, &HashMap::new(), rewrite).map(|(plan, _)| plan)
}

/// SQL expression errors are observable when a rewrite changes an evaluation domain.
pub fn evaluation_is_infallible(plan: &LogicalPlan, ctes: &HashMap<u64, LogicalPlan>) -> bool {
    LogicalProperties::with_ctes(plan, ctes).infallible
}

/// Derive one node's output schema in O(1) from precomputed child schemas.
pub fn plan_schema_from_children(
    plan: &LogicalPlan,
    child_schemas: &[std::rc::Rc<Schema>],
) -> std::rc::Rc<Schema> {
    output_schema(
        plan,
        child_schemas.last(),
        child_schemas.first().map(AsRef::as_ref),
    )
}

fn output_schema<S: Clone + From<Schema>>(
    plan: &LogicalPlan,
    last: Option<&S>,
    input: Option<&Schema>,
) -> S {
    match plan {
        LogicalPlan::Filter { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::TopN { .. }
        | LogicalPlan::Distinct { .. }
        | LogicalPlan::WithCtes { .. } => last.cloned().unwrap_or_else(|| plan.schema().into()),
        LogicalPlan::Unnest { fields, .. } if let Some(input) = input => {
            let mut schema = input.clone();
            schema.fields.extend(fields.iter().cloned());
            schema.into()
        }
        _ => plan.schema().into(),
    }
}

fn node_is_infallible(plan: &LogicalPlan, input_schemas: &[&Schema]) -> bool {
    match plan {
        LogicalPlan::TableScan(s) => s.filters.iter().all(Expr::is_infallible),
        LogicalPlan::Values { .. }
        | LogicalPlan::EmptyRelation { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::Distinct { .. }
        | LogicalPlan::WithCtes { .. } => true,
        LogicalPlan::Filter { predicate, .. } => predicate.is_infallible(),
        LogicalPlan::Project { exprs, .. } => exprs.iter().all(Expr::is_infallible),
        LogicalPlan::Sort { exprs, .. } => exprs.iter().all(|s| s.expr.is_infallible()),
        LogicalPlan::Join {
            left,
            right,
            on,
            filter,
            join_type: crate::JoinType::Inner | crate::JoinType::Cross,
            ..
        } => {
            let ls = match input_schemas.first().copied() {
                Some(s) => std::borrow::Cow::Borrowed(s),
                None => left.schema_ref(),
            };
            let rs = match input_schemas.get(1).copied() {
                Some(s) => std::borrow::Cow::Borrowed(s),
                None => right.schema_ref(),
            };
            on.iter().all(|(a, b)| {
                a.is_infallible()
                    && b.is_infallible()
                    && a.data_type(&ls)
                        .is_ok_and(|ty| b.data_type(&rs).ok().as_ref() == Some(&ty))
            }) && filter.as_ref().is_none_or(Expr::is_infallible)
        }
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            default_groups,
            ..
        } => {
            default_groups.is_empty()
                && group_exprs.iter().all(Expr::is_infallible)
                && aggr_exprs.iter().all(|e| e == &crate::count_star())
        }
        _ => false,
    }
}

pub type ColBound<'a> = &'a dyn Fn(usize) -> Option<NumericBound>;

/// Accept an inclusive interval only if both endpoints fit the declared integer type.
pub fn checked_integer_bound(lo: i128, hi: i128, ty: &DataType) -> Option<NumericBound> {
    (lo <= hi
        && ScalarValue::from_integer(lo, ty).is_ok()
        && ScalarValue::from_integer(hi, ty).is_ok())
    .then_some(NumericBound::Integer(lo, hi))
}

fn integer_arithmetic_bound(
    (a_lo, a_hi): (i128, i128),
    op: BinaryOp,
    (b_lo, b_hi): (i128, i128),
    ty: &DataType,
) -> Option<NumericBound> {
    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv | BinaryOp::Mod)
        && ((b_lo..=b_hi).contains(&0)
            || (ty.is_signed_integer()
                && (b_lo..=b_hi).contains(&-1)
                && (a_lo..=a_hi).contains(&-(1_i128 << (ty.integer_bits()? - 1)))))
    {
        return None;
    }
    let (lo, hi) = match op {
        BinaryOp::Add => (a_lo.checked_add(b_lo)?, a_hi.checked_add(b_hi)?),
        BinaryOp::Sub => (a_lo.checked_sub(b_hi)?, a_hi.checked_sub(b_lo)?),
        BinaryOp::Mod => {
            // Truncating remainder has the dividend's sign.
            let limit = b_lo.checked_abs()?.max(b_hi.checked_abs()?) - 1;
            (a_lo.clamp(-limit, 0), a_hi.clamp(0, limit))
        }
        BinaryOp::Mul | BinaryOp::IntDiv | BinaryOp::Div => {
            // With a fixed divisor sign, truncation preserves the corner extrema.
            let apply = if op == BinaryOp::Mul {
                i128::checked_mul
            } else {
                i128::checked_div
            };
            let corners = [
                apply(a_lo, b_lo)?,
                apply(a_lo, b_hi)?,
                apply(a_hi, b_lo)?,
                apply(a_hi, b_hi)?,
            ];
            (*corners.iter().min()?, *corners.iter().max()?)
        }
        _ => return None,
    };
    checked_integer_bound(lo, hi, ty)
}

/// Evaluate a numeric bound using only proven column domains.
pub fn expr_proven_numeric_bound(
    expr: &Expr,
    schema: &Schema,
    props: &LogicalProperties,
    allow_decimal: bool,
) -> Option<NumericBound> {
    expr_numeric_bound(expr, schema, allow_decimal, &|i| {
        props.domain(i)?.to_numeric_bound()
    })
}

/// Check the entire expression without requesting any column domains.
pub fn expr_supports_numeric_bound(expr: &Expr, schema: &Schema, decimal_types: bool) -> bool {
    numeric_bound_type(expr, schema, decimal_types).is_some()
}

fn bound_result_type(
    declared: &DataType,
    lhs: &DataType,
    op: BinaryOp,
    rhs: &DataType,
) -> Option<DataType> {
    match declared {
        DataType::Null => crate::expr::decimal::arithmetic_type(lhs, op, rhs),
        ty => Some(ty.clone()),
    }
}

// Infer bottom-up so untyped expressions never have to re-type their subtrees.
#[stacksafe::stacksafe]
fn numeric_bound_type(expr: &Expr, schema: &Schema, decimal_types: bool) -> Option<DataType> {
    let child = |e| numeric_bound_type(e, schema, decimal_types);
    match expr {
        Expr::Alias { expr, .. } => child(expr),
        Expr::Literal(v) => {
            literal_bound(v)?;
            Some(v.data_type())
        }
        Expr::Column { .. } => {
            let ty = &schema.field(column_slot(expr, schema)?).data_type;
            (ty.is_integer() || matches!(ty, DataType::Decimal(..))).then(|| ty.clone())
        }
        Expr::Cast { expr, data_type } if data_type.is_integer() => {
            child(expr)?.is_integer().then(|| data_type.clone())
        }
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr,
            data_type,
        } => {
            let ty = child(expr)?;
            (ty.is_signed_integer() && (*data_type == DataType::Null || *data_type == ty))
                .then_some(ty)
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } if op.is_arithmetic() => {
            let lhs = child(left)?;
            let rhs = child(right)?;
            let out = bound_result_type(data_type, &lhs, *op, &rhs)?;
            let decimal_op = matches!(out, DataType::Decimal(..))
                && matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul);
            if !out.is_integer() && !decimal_op {
                return None;
            }
            if decimal_types && decimal_op {
                // Fixed-point projections can set a narrower result precision
                // or combine scales. fixed_arithmetic checks that exact target.
                let fixed = |e: &Expr, ty: &DataType| {
                    matches!(ty, DataType::Decimal(..))
                        || (ty.is_integer() && matches!(e, Expr::Literal(_)))
                };
                if !fixed(left, &lhs) || !fixed(right, &rhs) {
                    return None;
                }
            } else if lhs != out || rhs != out {
                return None;
            }
            Some(out)
        }
        _ => None,
    }
}

fn literal_bound(value: &ScalarValue) -> Option<NumericBound> {
    if let ScalarValue::Decimal128(c, p, s) = value {
        let mag = c.checked_abs()?;
        return (mag < 10_i128.checked_pow((*p).into())?).then_some(NumericBound::Decimal(mag, *s));
    }
    let n = value.as_integer()?;
    checked_integer_bound(n, n, &value.data_type())
}

/// Evaluate a sound numeric bound for `expr` and every intermediate value.
pub fn expr_numeric_bound(
    expr: &Expr,
    schema: &Schema,
    decimal_types: bool,
    col_bound: &impl Fn(usize) -> Option<NumericBound>,
) -> Option<NumericBound> {
    // A lookup can scan an entire in-memory column. Reject unsupported siblings
    // before reading the first column, then evaluate in one more traversal.
    if !expr_supports_numeric_bound(expr, schema, decimal_types) {
        return None;
    }
    Some(expr_numeric_bound_inner(expr, schema, decimal_types, col_bound)?.1)
}

#[stacksafe::stacksafe]
fn expr_numeric_bound_inner(
    expr: &Expr,
    schema: &Schema,
    decimal_types: bool,
    col_bound: &impl Fn(usize) -> Option<NumericBound>,
) -> Option<(DataType, NumericBound)> {
    let child = |e| expr_numeric_bound_inner(e, schema, decimal_types, col_bound);
    let to_dec = |b| match b {
        NumericBound::Decimal(m, s) => Some((m, s)),
        NumericBound::Integer(lo, hi) => Some((lo.checked_abs()?.max(hi.checked_abs()?), 0)),
    };
    match expr {
        Expr::Alias { expr, .. } => child(expr),
        Expr::Literal(v) => Some((v.data_type(), literal_bound(v)?)),
        Expr::Column { .. } => {
            let slot = column_slot(expr, schema)?;
            let ty = &schema.field(slot).data_type;
            let bound = match col_bound(slot) {
                Some(NumericBound::Integer(lo, hi)) if ty.is_integer() => {
                    checked_integer_bound(lo, hi, ty)?
                }
                Some(b @ NumericBound::Decimal(m, s))
                    if m >= 0
                        && matches!(goose_types::decimal::parts(ty), Some((_, ts)) if ts == s) =>
                {
                    b
                }
                _ => {
                    let (p, s) = decimal_types
                        .then(|| goose_types::decimal::parts(ty))
                        .flatten()?;
                    NumericBound::Decimal(10_i128.checked_pow(p.into())? - 1, s)
                }
            };
            Some((ty.clone(), bound))
        }
        Expr::Cast { expr, data_type } => {
            let (_, NumericBound::Integer(lo, hi)) = child(expr)? else {
                return None;
            };
            Some((data_type.clone(), checked_integer_bound(lo, hi, data_type)?))
        }
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr,
            ..
        } => {
            let (ty, NumericBound::Integer(lo, hi)) = child(expr)? else {
                return None;
            };
            let bound = checked_integer_bound(hi.checked_neg()?, lo.checked_neg()?, &ty)?;
            Some((ty, bound))
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let (lhs, lb) = child(left)?;
            let (rhs, rb) = child(right)?;
            let ty = bound_result_type(data_type, &lhs, *op, &rhs)?;
            let bound = match (lb, rb, &ty) {
                (NumericBound::Integer(a, b), NumericBound::Integer(c, d), t) if t.is_integer() => {
                    integer_arithmetic_bound((a, b), *op, (c, d), t)?
                }
                (a, b, DataType::Decimal(p, s)) => {
                    let op = if *op == BinaryOp::Sub {
                        BinaryOp::Add
                    } else {
                        *op
                    };
                    NumericBound::Decimal(
                        crate::expr::decimal::fixed_arithmetic(to_dec(a)?, op, to_dec(b)?, *p, *s)
                            .ok()?,
                        *s,
                    )
                }
                _ => return None,
            };
            Some((ty, bound))
        }
        _ => None,
    }
}

/// Prove that `SUM(input)` into `output` cannot overflow over at most `max_rows` inputs.
pub fn sum_bound(input: &DataType, output: &DataType, max_rows: u64) -> Option<NumericBound> {
    let rows = i128::from(max_rows);
    match (input, output) {
        (_, DataType::Int64) if input.is_signed_integer() => {
            let half = 1_i128 << (input.integer_bits()? - 1);
            checked_integer_bound(
                rows.checked_mul(-half)?,
                rows.checked_mul(half - 1)?,
                output,
            )
        }
        (_, DataType::UInt64) if input.is_unsigned_integer() => {
            let max = (1_i128 << input.integer_bits()?) - 1;
            checked_integer_bound(0, rows.checked_mul(max)?, output)
        }
        (_, DataType::Decimal(out_p, out_s)) => {
            let (in_mag, scale) = match input {
                DataType::Decimal(p, s) => (10_u128.checked_pow(u32::from(*p))? - 1, *s),
                _ if input.is_signed_integer() => (1_u128 << (input.integer_bits()? - 1), 0),
                _ if input.is_unsigned_integer() => ((1_u128 << input.integer_bits()?) - 1, 0),
                _ => return None,
            };
            let out_mag = (*out_s == scale)
                .then(|| 10_u128.checked_pow(u32::from(*out_p)).map(|v| v - 1))
                .flatten()?;
            let total = u128::from(max_rows).checked_mul(in_mag)?;
            (total <= out_mag).then_some(NumericBound::Decimal(total as i128, *out_s))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use goose_types::DataType;
    use goose_types::Field;
    use goose_value::ScalarValue;

    use super::*;
    use crate::TableScanSpec;
    use crate::col;
    use crate::lit;

    fn integers(names: &[&str]) -> Schema {
        Schema::new(
            names
                .iter()
                .map(|&n| Field::new(n, DataType::Int64, true))
                .collect(),
        )
    }

    fn bounds(p: &LogicalProperties, i: usize, lo: i128, hi: i128) {
        assert_eq!(
            p.domain(i).unwrap().to_numeric_bound(),
            Some(NumericBound::Integer(lo, hi))
        );
    }

    #[test]
    fn indexed_slot_resolution_matches_schema_scans() {
        use goose_types::ColumnId;
        let mut schema = integers(&["x", "x", "a.x", "a.b.x", "y", "y", "z"]);
        schema.fields[0].qualifier = Some("a".into());
        schema.fields[1].qualifier = Some("b".into());
        schema.fields[1].id = Some(ColumnId::UNBOUND);
        schema.fields[4].id = Some(ColumnId(7));
        schema.fields[5].id = Some(ColumnId(7));
        schema.fields[6].id = Some(ColumnId(8));
        let index = SchemaSlotIndex::new(&schema);
        for id in [ColumnId::UNBOUND, ColumnId(7), ColumnId(8), ColumnId(99)] {
            for q in [None, Some("a"), Some("b"), Some("a.b")] {
                for name in ["x", "b.x", "a.x", "y", "z", "missing"] {
                    let e = crate::col_with_id(id, q.map(str::to_owned), name, DataType::Int64);
                    assert_eq!(
                        index.resolve_column(id, q, name),
                        schema.resolve_column(id, q, name)
                    );
                    assert_eq!(index.unique_slot(&e), column_slot(&e, &schema), "{e:?}");
                }
            }
        }
        for i in 0..=schema.len() {
            assert_eq!(index.resolved_col_ref(i), resolved_col_ref(&schema, i));
        }
    }

    #[test]
    fn dotted_names_have_one_index_entry_and_preserve_first_match() {
        let name = "x.".repeat(8192);
        let (q, suffix) = name.split_once('.').unwrap();
        let reference = crate::qualified_col(q, suffix);
        let literal = integers(&[&name]);
        let index = SchemaSlotIndex::new(&literal);
        assert_eq!(index.by_name.len(), 1);
        assert!(index.by_qualified.is_empty());
        assert_eq!(index.unique_slot(&col(&name)), Some(0));
        assert_eq!(index.unique_slot(&reference), Some(0));
        let qualified = Field::new(suffix, DataType::Int64, false).with_qualifier(q);
        let mut schema = literal.merge(&Schema::new(vec![qualified]));
        for _ in 0..2 {
            let index = SchemaSlotIndex::new(&schema);
            assert_eq!(index.by_qualified.len(), 1);
            assert_eq!(
                index.resolve_column(goose_types::ColumnId::UNBOUND, Some(q), suffix),
                Some(0)
            );
            assert_eq!(index.unique_slot(&reference), None);
            schema.fields.swap(0, 1);
        }
    }

    #[test]
    fn consecutive_wide_projections_index_equivalence_classes_once() {
        const CLASSES: usize = 2048;
        let schema = |width| {
            Schema::new(
                (0..width)
                    .map(|i| Field::new(format!("v{i}"), DataType::Int64, false))
                    .collect(),
            )
        };
        let input = schema(CLASSES);
        let output = schema(2 * CLASSES);
        let props = LogicalProperties {
            non_null: (0..CLASSES).collect(),
            ..Default::default()
        };
        let repeated: Vec<_> = (0..output.len())
            .map(|i| crate::col_ref(input.field(i / 2)))
            .collect();
        let pairs = props.project(&repeated, &input, &output);
        assert_eq!(pairs.equivalences.len(), CLASSES);
        let reversed: Vec<_> = output.fields.iter().rev().map(crate::col_ref).collect();
        TEST_EQUIVALENCE_PROBES.set(0);
        let projected = pairs.project(&reversed, &output, &output);
        assert_eq!(projected.equivalences, pairs.equivalences);
        let probes = TEST_EQUIVALENCE_PROBES.get();
        assert!(
            (output.len()..=2 * output.len()).contains(&probes),
            "{probes} probes"
        );
    }

    #[test]
    fn deriving_narrowed_values_properties_indexes_the_input_once() {
        const WIDTH: usize = 4096;
        let input = Schema::new(
            (0..WIDTH)
                .map(|i| Field::new(format!("v{i}"), DataType::Int64, false))
                .collect(),
        );
        let schema = input
            .project(&(0..WIDTH).step_by(2).collect::<Vec<_>>())
            .unwrap();
        let projection = LogicalPlan::Project {
            exprs: schema.fields.iter().map(crate::col_ref).collect(),
            schema,
            input: Box::new(LogicalPlan::Values {
                schema: input,
                rows: vec![(0..WIDTH as i64).map(ScalarValue::Int64).collect()],
            }),
        };
        TEST_SLOT_FIELDS.set(0);
        let props = LogicalProperties::derive(&projection);
        assert_eq!(props.constants.len(), WIDTH / 2);
        // One index build and at most three probes per retained field for
        // constants, domains and equivalence classes.
        let fields = TEST_SLOT_FIELDS.get();
        assert!(
            (WIDTH..=WIDTH + 3 * WIDTH / 2).contains(&fields),
            "{fields} fields"
        );
    }

    #[test]
    fn cte_replay_remaps_only_unambiguous_typed_facts() {
        let producer = integers(&["k", "n", "m"]);
        let mut facts = LogicalProperties::derive(&LogicalPlan::Values {
            schema: producer.clone(),
            rows: [[7, 1, 1], [7, 2, 2]]
                .map(|r| r.map(ScalarValue::Int64).to_vec())
                .to_vec(),
        });
        facts.unique_keys = UniqueKeySet::one(vec![1]);
        facts.equivalences = vec![vec![1, 2]];
        facts.ordering = vec![OrderKey {
            slot: 1,
            ascending: true,
            nulls_first: false,
        }];
        let mut consumer = producer.project(&[2, 0, 1]).unwrap();
        consumer.fields[0].id = Some(goose_types::ColumnId(17));
        let p = facts.for_cte_consumer(&consumer);
        assert!(p.infallible && p.ordering.is_empty());
        assert_eq!(p.constants.get(&1), Some(&ScalarValue::Int64(7)));
        assert_eq!(p.non_null, BTreeSet::from([0, 1, 2]));
        assert_eq!(p.equivalences, [vec![0, 2]]);
        assert!(p.unique_on(&[2]) && !p.unique_on(&[1]));
        bounds(&p, 0, 1, 2);
        assert_eq!(p.schema.as_deref(), Some(&consumer));

        for invalid in [
            integers(&["n", "n"]),
            integers(&["missing"]),
            Schema::new(vec![Field::new("n", DataType::Utf8, false)]),
        ] {
            let p = facts.for_cte_consumer(&invalid);
            assert!(!p.infallible && p.domains.is_empty() && !p.unique_on(&[0, 1]));
        }
        facts.schema = Some(Arc::new(integers(&["k", "n", "n"])));
        assert!(!facts.for_cte_consumer(&integers(&["n"])).infallible);
        facts.schema = None;
        let unknown = facts.for_cte_consumer(&consumer);
        assert_eq!((unknown.min_rows, unknown.max_rows), (2, Some(2)));
        assert!(!unknown.infallible && unknown.constants.is_empty() && unknown.non_null.is_empty());
        assert!(unknown.domains.is_empty() && unknown.equivalences.is_empty());
        assert!(unknown.ordering.is_empty() && unknown.candidate_keys().next().is_none());
    }

    #[test]
    fn scan_and_filter_intersect_equal_columns() {
        let mut schema = integers(&["a", "b", "c"]);
        schema.fields[2].nullable = false;
        let mut scan = TableScanSpec::new("t", schema);
        let eq = col("a").eq(col("b"));
        let range = eq
            .clone()
            .and(col("a").gte(lit(5_i64)))
            .and(col("b").lte(lit(10_i64)));
        let filter = |predicate| {
            LogicalProperties::derive(&LogicalPlan::Filter {
                input: Box::new(LogicalPlan::TableScan(scan.clone())),
                predicate,
            })
        };
        let p = filter(range.clone());
        bounds(&p, 0, 5, 10);
        assert_eq!(p.domain(0), p.domain(1));
        assert!(
            filter(
                eq.and(col("a").gt(lit(10_i64)))
                    .and(col("b").lt(lit(5_i64)))
            )
            .is_contradictory()
        );
        // Advisory scan filters and schema nullable=false flags are NOT proven constraints.
        scan.filters.push(range.clone());
        let scan_props = LogicalProperties::derive(&LogicalPlan::TableScan(scan.clone()));
        assert!(scan_props.non_null.is_empty());
        assert!(scan_props.domains.is_empty());
        assert!(scan_props.constants.is_empty());
        assert!(scan_props.equivalences.is_empty());

        // Enforcing Filter establishes proofs that propagate into Aggregate.
        let enforced = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(scan.clone())),
            predicate: range.and(crate::is_not_null(col("c"))),
        };
        let grouped = LogicalProperties::derive(&LogicalPlan::Aggregate {
            input: Box::new(enforced.clone()),
            group_exprs: vec![col("b"), col("c"), col("a")],
            aggr_exprs: vec![crate::count_star()],
            default_groups: vec![],
            schema: integers(&["b", "c", "a", "n"]),
        });
        assert_eq!(grouped.equivalences, vec![vec![0, 2]]);
        bounds(&grouped, 2, 5, 10);
        assert!(grouped.is_non_null(1));
        assert!(grouped.is_non_null(3));
        // Unbounded COUNT(*) proves non-null without assuming <= i64::MAX sign safety.
        assert_eq!(
            grouped.domain(3).unwrap().to_numeric_bound(),
            Some(NumericBound::Integer(
                i128::from(i64::MIN),
                i128::from(i64::MAX)
            ))
        );

        let const_filter = LogicalPlan::Filter {
            input: Box::new(enforced),
            predicate: col("b").eq(lit(7_i64)),
        };
        let p = LogicalProperties::derive(&const_filter);
        assert_eq!(p.constants[&0], ScalarValue::Int64(7));
        let impossible = LogicalPlan::Filter {
            input: Box::new(const_filter),
            predicate: crate::is_null(col("a")),
        };
        assert!(LogicalProperties::derive(&impossible).is_contradictory());
    }

    #[test]
    fn doubling_cte_union_widens_ranges_within_budget_and_preserves_null_nan() {
        let schema = integers(&["x"]);
        let mut ctes = vec![crate::CteDef {
            materialized: false,
            id: 0,
            plan: LogicalPlan::Values {
                schema: schema.clone(),
                rows: vec![vec![0_i64.into()]],
            },
        }];
        for k in 1..=25u64 {
            let prev = LogicalPlan::CteRef {
                id: k - 1,
                schema: schema.clone(),
            };
            let shifted = LogicalPlan::Project {
                input: Box::new(prev.clone()),
                exprs: vec![(col("x") + lit(1_i64 << k)).alias("x")],
                schema: schema.clone(),
            };
            ctes.push(crate::CteDef {
                materialized: false,
                id: k,
                plan: LogicalPlan::Union {
                    inputs: vec![prev, shifted],
                    all: true,
                    schema: schema.clone(),
                },
            });
        }
        let body = LogicalPlan::CteRef {
            id: 25,
            schema: schema.clone(),
        };
        let p = LogicalProperties::derive(&LogicalPlan::WithCtes {
            ctes,
            body: Box::new(body),
        });
        assert!(p.is_non_null(0));
        let d = p.domain(0).unwrap();
        assert!(d.ranges().len() <= MAX_DOMAIN_RANGES);
        assert_eq!(
            d.to_numeric_bound(),
            Some(NumericBound::Integer(0, (1_i128 << 26) - 2))
        );

        // Widening a >MAX_DOMAIN_RANGES float domain preserves NULL and NaN membership.
        let f_schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        let mut rows: Vec<Vec<ScalarValue>> = (0..=(MAX_DOMAIN_RANGES as i64 + 10))
            .map(|i| vec![ScalarValue::Float64((i * 2) as f64)])
            .collect();
        rows.push(vec![ScalarValue::Null(DataType::Float64)]);
        rows.push(vec![ScalarValue::Float64(f64::NAN)]);
        let fp = LogicalProperties::derive(&LogicalPlan::Values {
            schema: f_schema,
            rows,
        });
        let fd = fp.domain(0).unwrap();
        assert_eq!(fd.ranges().len(), 1);
        assert!(fd.may_be_null());
        assert!(fd.may_be_nan());
    }

    #[test]
    fn malformed_values_row_widths_fail_conservatively_without_panicking() {
        let p = LogicalProperties::derive(&LogicalPlan::Values {
            schema: integers(&["a", "b"]),
            rows: vec![vec![1_i64.into()], vec![]],
        });
        assert_eq!((p.min_rows, p.max_rows), (2, Some(2)));
        assert!(p.domains.is_empty());
        assert!(p.non_null.is_empty());
    }

    #[test]
    fn float_equality_never_substitutes_representations() {
        let schema = Schema::new(
            ["a", "b"]
                .map(|n| Field::new(n, DataType::Float64, true))
                .into(),
        );
        for (a, b) in [(-0.0, 0.0), (f64::NAN, f64::NAN)] {
            let p = LogicalProperties::derive(&LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Values {
                    schema: schema.clone(),
                    rows: vec![vec![a.into(), b.into()]],
                }),
                predicate: col("a").eq(col("b")).and(col("a").eq(lit(a))),
            });
            assert!(!p.is_contradictory());
            assert!(p.is_non_null(1));
            assert_eq!(p.domain(0).unwrap().may_be_nan(), a.is_nan());
            assert!(p.constants.is_empty() && p.equivalences.is_empty());
        }
    }

    #[test]
    fn projected_domains_preserve_gaps_and_check_each_endpoint() {
        let mut schema = integers(&["x", "big", "small", "missing"]);
        schema.fields[2].data_type = DataType::Int32;
        let input = LogicalPlan::Values {
            schema,
            rows: [1_i32, 4]
                .map(|n| {
                    vec![
                        i64::from(n).into(),
                        i64::MAX.into(),
                        n.into(),
                        ScalarValue::Null(DataType::Int64),
                    ]
                })
                .into(),
        };
        let shift = col("x") + lit(5_i64);
        assert_eq!(
            expr_proven_numeric_bound(
                &shift,
                &input.schema(),
                &LogicalProperties::derive(&input),
                false
            ),
            Some(NumericBound::Integer(6, 9))
        );
        let p = LogicalProperties::derive(&LogicalPlan::Project {
            input: Box::new(input),
            exprs: vec![
                col("x"),
                col("x").alias("y"),
                lit(3_i64),
                shift,
                col("big") + lit(5_i64),
                crate::cast(col("small"), DataType::Int64),
                Expr::Case {
                    operand: None,
                    when_then: vec![(col("x").gt(lit(2_i64)), lit(8_i64))],
                    else_expr: Some(Box::new(lit(2_i64))),
                    data_type: DataType::Int64,
                },
                crate::scalar_fn(
                    crate::ScalarFunc::Coalesce,
                    vec![col("missing"), lit(6_i64), lit(9_i64)],
                ),
                col("missing"),
                col("missing"),
            ],
            schema: integers(&[
                "x", "y", "lit", "shift", "overflow", "wide", "case", "coalesce", "m", "n",
            ]),
        });
        assert_eq!(p.equivalences, vec![vec![0, 1]]);
        assert_eq!(p.constants[&2], ScalarValue::Int64(3));
        bounds(&p, 3, 6, 9);
        assert_eq!(p.domain(3).unwrap().ranges().len(), 2);
        assert!(p.domain(4).is_none() && p.is_non_null(4));
        bounds(&p, 5, 1, 4);
        bounds(&p, 6, 2, 8);
        assert!(p.is_non_null(6) && p.is_non_null(7));
        assert_eq!(p.constants[&7], ScalarValue::Int64(6));
        assert!(!p.is_non_null(8));
        assert_eq!(p.min_rows, 2);
    }

    #[test]
    fn aggregate_and_window_domains_use_input_cardinality() {
        let input = LogicalPlan::Values {
            schema: integers(&["x"]),
            rows: vec![vec![3_i64.into()], vec![8_i64.into()]],
        };
        let aggregate = |input| {
            LogicalProperties::derive(&LogicalPlan::Aggregate {
                input: Box::new(input),
                group_exprs: vec![],
                default_groups: vec![],
                aggr_exprs: vec![
                    crate::count_star().alias("n"),
                    crate::min(col("x")),
                    crate::max(col("x")),
                ],
                schema: integers(&["n", "lo", "hi"]),
            })
        };
        let p = aggregate(input.clone());
        assert_eq!((p.min_rows, p.max_rows), (1, Some(1)));
        bounds(&p, 0, 0, 2);
        assert!(p.is_non_null(0) && p.is_non_null(1) && p.is_non_null(2));
        bounds(&p, 1, 3, 8);
        let p = aggregate(LogicalPlan::Filter {
            input: Box::new(input.clone()),
            predicate: col("x").gt(lit(0_i64)),
        });
        bounds(&p, 2, 3, 8);
        assert!(!p.is_non_null(1) && !p.is_non_null(2));
        let p = aggregate(LogicalPlan::EmptyRelation {
            schema: input.schema(),
            produce_one_row: false,
        });
        assert_eq!(p.min_rows, 1);
        assert_eq!(p.constants[&0], ScalarValue::Int64(0));
        assert_eq!(p.domain(1), Some(&ProvenDomain::null_only(DataType::Int64)));
        let window_exprs = [WindowFunc::RowNumber, WindowFunc::Rank, WindowFunc::Count]
            .map(|func| crate::WindowExpr {
                func,
                args: vec![],
                partition_by: vec![],
                order_by: vec![],
                frame: None,
                filter: None,
                output_name: format!("{func:?}"),
                data_type: DataType::Int64,
            })
            .into();
        let p = LogicalProperties::derive(&LogicalPlan::Window {
            input: Box::new(input),
            window_exprs,
            partition_limit: Some(1),
            schema: integers(&["x", "rn", "rank", "n"]),
        });
        assert_eq!(p.non_null.len(), 4);
        bounds(&p, 1, 1, 2);
        bounds(&p, 2, 1, 1);
        bounds(&p, 3, 0, 2);
    }

    #[test]
    fn bounds_keys_and_null_order_survive_only_proven_operators() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let mut scan = TableScanSpec::new("t", schema.clone());
        scan.limit = Some(1);
        assert!(!LogicalProperties::derive(&LogicalPlan::TableScan(scan)).unique_on(&[]));
        let values = LogicalPlan::Values {
            rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
            schema: schema.clone(),
        };
        let one = LogicalPlan::Limit {
            input: Box::new(values.clone()),
            skip: 1,
            fetch: Some(1),
        };
        let p = LogicalProperties::derive(&one);
        assert_eq!((p.min_rows, p.max_rows), (1, Some(1)));
        let distinct = LogicalPlan::Distinct {
            input: Box::new(values),
        };
        let sort = LogicalPlan::Sort {
            input: Box::new(distinct),
            exprs: vec![SortExpr::new(col("k"), false, true)],
        };
        let name = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let copy = LogicalPlan::Project {
            input: Box::new(sort.clone()),
            exprs: vec![col("k").alias("v")],
            schema: name.clone(),
        };
        let p = LogicalProperties::derive(&copy);
        assert!(p.unique_on(&[0]));
        assert!(p.ordered_on(&[SortExpr::new(col("v"), false, true)], &name));
        assert!(!p.ordered_on(&[SortExpr::new(col("v"), false, false)], &name));
        let duplicate = LogicalPlan::Project {
            input: Box::new(sort.clone()),
            exprs: vec![
                lit(3_i64),
                col("k").alias("first"),
                col("k").alias("second"),
            ],
            schema: Schema::new(
                ["literal", "first", "second"]
                    .map(|name| Field::new(name, DataType::Int64, true))
                    .into(),
            ),
        };
        let facts = LogicalProperties::derive(&duplicate);
        assert_eq!(facts.candidate_keys().next(), Some([1].as_slice()));
        assert_eq!(facts.ordering[0].slot, 1);
        assert_eq!(facts.constants.get(&0), Some(&ScalarValue::Int64(3)));
        let replaced = LogicalPlan::Project {
            input: Box::new(sort),
            exprs: vec![lit(1i64)],
            schema: name,
        };
        let p = LogicalProperties::derive(&replaced);
        assert!(!p.unique_on(&[0]));
        assert!(p.ordering.is_empty());
    }

    #[test]
    fn checked_integer_arithmetic_intervals() {
        use BinaryOp::Div;
        use BinaryOp::IntDiv;
        use BinaryOp::Mod;
        use BinaryOp::Mul;
        use NumericBound::Integer;
        let schema = integers(&["x", "y"]);
        let bound = |a, op, b| {
            let expr = crate::binary(col("x"), op, col("y"));
            expr_numeric_bound(&expr, &schema, false, &|i| Some([a, b][i]))
        };
        let pos = Integer(3, 8);
        let neg = Integer(-9, -2);
        let mixed = Integer(-7, 13);
        for (a, op, b, expected) in [
            (pos, Mul, pos, Integer(9, 64)),
            (neg, Mul, neg, Integer(4, 81)),
            (pos, Mul, neg, Integer(-72, -6)),
            (mixed, Mul, neg, Integer(-117, 63)),
            (mixed, Mul, mixed, Integer(-91, 169)),
            (pos, Mod, neg, Integer(0, 8)),
            (neg, Mod, pos, Integer(-7, 0)),
            (mixed, Mod, neg, Integer(-7, 8)),
            (mixed, Mod, Integer(1, 1), Integer(0, 0)),
            (pos, IntDiv, pos, Integer(0, 2)),
            (neg, IntDiv, neg, Integer(0, 4)),
            (neg, IntDiv, pos, Integer(-3, 0)),
            (mixed, IntDiv, neg, Integer(-6, 3)),
            (mixed, IntDiv, pos, Integer(-2, 4)),
        ] {
            assert_eq!(bound(a, op, b), Some(expected));
        }
        // SQL / returns Float64 even for integer inputs.
        assert_eq!(bound(pos, Div, pos), None);
        let min = i128::from(i64::MIN);
        let max = i128::from(i64::MAX);
        assert_eq!(bound(Integer(0, max), Mul, Integer(2, 2)), None);
        for op in [Mod, IntDiv] {
            for divisor in [Integer(0, 0), Integer(-1, 1), Integer(-3, 0), Integer(0, 3)] {
                assert_eq!(bound(pos, op, divisor), None);
            }
            assert_eq!(bound(Integer(min, 0), op, Integer(-1, -1)), None);
        }
        let negate = |a| {
            expr_numeric_bound(
                &crate::unary(UnaryOp::Neg, col("x")),
                &schema,
                false,
                &|_| Some(a),
            )
        };
        assert_eq!(negate(pos), Some(Integer(-8, -3)));
        assert_eq!(negate(neg), Some(Integer(2, 9)));
        assert_eq!(negate(mixed), Some(Integer(-13, 7)));
        assert_eq!(negate(Integer(min, max)), None);
        assert_eq!(
            expr_numeric_bound(
                &crate::unary(UnaryOp::Neg, lit(0_u64)),
                &schema,
                false,
                &|_| None
            ),
            None
        );
    }

    #[test]
    fn unsupported_arithmetic_skips_operand_domains() {
        let schema = Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int32, false),
            Field::new("d", DataType::Decimal(12, 2), false),
            Field::new("f", DataType::Float32, false),
        ]);
        let widened = col("d") * col("d");
        assert_eq!(
            expr_numeric_bound(&widened, &schema, false, &|_| panic!("unexpected lookup")),
            None
        );
        assert_eq!(
            expr_numeric_bound(&widened, &schema, true, &|_| None),
            Some(NumericBound::Decimal((10_i128.pow(12) - 1).pow(2), 4))
        );
        for expr in [
            crate::binary(col("x"), BinaryOp::Div, col("x")),
            col("x")
                + crate::cast(
                    crate::binary(col("x"), BinaryOp::Div, col("x")),
                    DataType::Int64,
                ),
            col("x") + col("y"),
            col("f") * col("f"),
            crate::unary(UnaryOp::Neg, col("f")),
            crate::binary(col("d"), BinaryOp::Mod, col("d")),
            col("d") + col("x"),
        ] {
            assert_eq!(
                expr_numeric_bound(&expr, &schema, true, &|_| panic!(
                    "unexpected lookup for {expr}"
                )),
                None
            );
        }
    }

    #[test]
    fn integer_intervals_respect_operand_widths() {
        use BinaryOp::IntDiv;
        use BinaryOp::Mod;
        use BinaryOp::Mul;
        use NumericBound::Integer;
        for ty in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
        ] {
            let min = -(1_i128 << (ty.integer_bits().unwrap() - 1));
            let schema = Schema::new(vec![Field::new("a", ty.clone(), true)]);
            let neg = crate::unary(UnaryOp::Neg, col("a"));
            for lo in [min - 1, min] {
                assert_eq!(
                    expr_numeric_bound(&neg, &schema, false, &|_| Some(Integer(lo, 0))),
                    None
                );
                for op in [IntDiv, Mod, Mul] {
                    assert_eq!(integer_arithmetic_bound((lo, 0), op, (-2, -1), &ty), None);
                    assert_eq!(integer_arithmetic_bound((lo, 0), op, (-1, -1), &ty), None);
                }
            }
            assert_eq!(
                integer_arithmetic_bound((min, -min - 1), IntDiv, (min, min), &ty),
                Some(Integer(0, 1))
            );
            assert_eq!(
                integer_arithmetic_bound((min, -min - 1), Mod, (min, min), &ty),
                Some(Integer(min + 1, -min - 1))
            );
        }
        for ty in [
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
        ] {
            let max = (1_i128 << ty.integer_bits().unwrap()) - 1;
            assert_eq!(integer_arithmetic_bound((0, max), Mul, (1, 2), &ty), None);
            assert_eq!(
                integer_arithmetic_bound((max, max), Mul, (max, max), &ty),
                None
            );
            assert_eq!(
                integer_arithmetic_bound((0, max), Mul, (1, 1), &ty),
                Some(Integer(0, max))
            );
        }
    }

    #[test]
    fn int8_interval_proofs_cover_every_checked_scalar_result() {
        use BinaryOp::IntDiv;
        use BinaryOp::Mod;
        use BinaryOp::Mul;
        use NumericBound::Integer;
        let schema = Schema::new(vec![Field::new("a", DataType::Int8, true)]);
        let neg = crate::unary(UnaryOp::Neg, col("a"));
        // Cover every scalar pair and every pair inside blocks spanning both signs,
        // zero and the signed endpoints.
        let intervals = (i8::MIN..=i8::MAX)
            .map(|v| (v, v))
            .chain([
                (i8::MIN, -1),
                (-127, -2),
                (-7, 9),
                (0, 127),
                (1, 127),
                (i8::MIN, i8::MAX),
            ])
            .collect::<Vec<_>>();
        let wide = |(l, h): (i8, i8)| (i128::from(l), i128::from(h));
        for &a in &intervals {
            let (lo, hi) = wide(a);
            let bound = expr_numeric_bound(&neg, &schema, false, &|_| Some(Integer(lo, hi)));
            if let Some(Integer(l, h)) = bound {
                for x in a.0..=a.1 {
                    assert!((l..=h).contains(&i128::from(x.checked_neg().unwrap())));
                }
            } else {
                assert_eq!(a.0, i8::MIN);
            }
            for &b in &intervals {
                for op in [Mul, IntDiv, Mod] {
                    let bound = integer_arithmetic_bound(wide(a), op, wide(b), &DataType::Int8);
                    let mut total = true;
                    for x in a.0..=a.1 {
                        for y in b.0..=b.1 {
                            let value = match op {
                                Mul => x.checked_mul(y),
                                IntDiv => x.checked_div(y),
                                Mod => x.checked_rem(y),
                                _ => unreachable!(),
                            };
                            total &= value.is_some();
                            if let Some(Integer(l, h)) = bound {
                                assert!((l..=h).contains(&i128::from(value.unwrap())));
                            }
                        }
                    }
                    assert_eq!(bound.is_some(), total, "{a:?} {op:?} {b:?}");
                }
            }
        }
    }

    #[test]
    fn numeric_bounds_prove_fitting_and_reject_overflow() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("u", DataType::UInt16, false),
            Field::new("d", DataType::Decimal(38, 2), true),
        ]);
        let a = crate::col_typed(None, "a", DataType::Int32);
        let u = crate::col_typed(None, "u", DataType::UInt16);
        let d = crate::col_typed(None, "d", DataType::Decimal(38, 2));
        let bound_a = |lo, hi| move |slot| (slot == 0).then_some(NumericBound::Integer(lo, hi));

        let expr = (a.clone() + Expr::Literal(ScalarValue::Int32(10)))
            - Expr::Literal(ScalarValue::Int32(3));
        assert_eq!(
            expr_numeric_bound(&expr, &schema, false, &bound_a(-5, 20)),
            Some(NumericBound::Integer(2, 27))
        );
        assert_eq!(
            expr_numeric_bound(
                &(a.clone() + Expr::Literal(ScalarValue::Int32(1))),
                &schema,
                false,
                &bound_a(0, i128::from(i32::MAX)),
            ),
            None
        );
        assert_eq!(
            expr_numeric_bound(
                &(u - Expr::Literal(ScalarValue::UInt16(5))),
                &schema,
                false,
                &|slot| (slot == 1).then_some(NumericBound::Integer(3, 10)),
            ),
            None
        );
        let narrowed = Expr::Cast {
            expr: Box::new(a),
            data_type: DataType::Int16,
        };
        assert_eq!(
            expr_numeric_bound(&narrowed, &schema, false, &bound_a(-100, 100)),
            Some(NumericBound::Integer(-100, 100))
        );
        assert_eq!(
            expr_numeric_bound(
                &narrowed,
                &schema,
                false,
                &bound_a(0, i128::from(i16::MAX) + 1)
            ),
            None
        );

        let scaled = d.clone() * Expr::Literal(ScalarValue::Int32(-5));
        assert_eq!(
            expr_numeric_bound(&scaled, &schema, true, &|slot| {
                (slot == 2).then_some(NumericBound::Decimal(1000, 2))
            }),
            Some(NumericBound::Decimal(5000, 2))
        );
        assert_eq!(expr_numeric_bound(&scaled, &schema, true, &|_| None), None);

        let half = d * Expr::Literal(ScalarValue::Decimal128(5, 1, 1));
        let lookup = |slot: usize| (slot == 2).then_some(NumericBound::Decimal(1_000_000, 2));
        assert!(half.is_infallible_with(
            Some(&schema),
            false,
            &|_| false,
            Some((true, Some(&lookup))),
        ));
        assert!(!half.is_infallible_with(Some(&schema), false, &|_| false, None));

        assert_eq!(
            sum_bound(
                &DataType::Decimal(15, 2),
                &DataType::Decimal(38, 2),
                6_000_000
            ),
            Some(NumericBound::Decimal(5_999_999_999_999_994_000_000, 2))
        );
        assert_eq!(
            sum_bound(&DataType::Decimal(38, 2), &DataType::Decimal(38, 2), 2),
            None
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, 0),
            Some(NumericBound::Integer(0, 0))
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, 1),
            Some(NumericBound::Integer(
                i128::from(i32::MIN),
                i128::from(i32::MAX)
            ))
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, 1_u64 << 32),
            Some(NumericBound::Integer(
                i128::from(i64::MIN),
                i128::from(i32::MAX) * (1_i128 << 32)
            ))
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, (1_u64 << 32) + 1),
            None
        );
        assert_eq!(
            sum_bound(&DataType::Int64, &DataType::Int64, 1),
            Some(NumericBound::Integer(
                i128::from(i64::MIN),
                i128::from(i64::MAX)
            ))
        );
        assert_eq!(sum_bound(&DataType::Int64, &DataType::Int64, 2), None);
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 0),
            Some(NumericBound::Integer(0, 0))
        );
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 1),
            Some(NumericBound::Integer(0, i128::from(u32::MAX)))
        );
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 1 + (1_u64 << 32)),
            Some(NumericBound::Integer(0, i128::from(u64::MAX)))
        );
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 2 + (1_u64 << 32)),
            None
        );
        assert_eq!(
            sum_bound(&DataType::UInt64, &DataType::UInt64, 1),
            Some(NumericBound::Integer(0, i128::from(u64::MAX)))
        );
        assert_eq!(sum_bound(&DataType::UInt64, &DataType::UInt64, 2), None);
        assert_eq!(sum_bound(&DataType::Int32, &DataType::UInt64, 1), None);
        assert_eq!(sum_bound(&DataType::UInt32, &DataType::Int64, 1), None);
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Decimal(38, 0), 1_000_000_000),
            Some(NumericBound::Decimal(2_147_483_648_000_000_000, 0))
        );
        assert_eq!(
            sum_bound(&DataType::Float64, &DataType::Decimal(38, 0), 1),
            None
        );
    }
}
