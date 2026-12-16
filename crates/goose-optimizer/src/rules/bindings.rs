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

//! Positional column binding and expression identity for optimizer rewrites.
use std::borrow::Borrow;
use std::borrow::Cow;
use std::collections::HashMap;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::Transformed;
use goose_ir::col_with_id;
use goose_ir::combine_conjunction;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::transform_expr_up_infallible;
use goose_ir::transform_expr_up_opt;
use goose_ir::transform_plan_exprs_opt;

pub(super) fn column_id(e: &Expr) -> Option<ColumnId> {
    if let Expr::Column { id, .. } = e
        && id.is_bound()
    {
        Some(*id)
    } else {
        None
    }
}

pub(super) fn unalias(e: &Expr) -> &Expr {
    if let Expr::Alias { expr, .. } = e {
        expr
    } else {
        e
    }
}

pub(super) fn expr_has_subquery_or_outer(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| {
        matches!(
            node,
            Expr::Exists { .. }
                | Expr::InSubquery { .. }
                | Expr::ScalarSubquery(_)
                | Expr::OuterColumn { .. }
        )
    })
}

pub(super) fn wrap_filter(input: LogicalPlan, predicates: Vec<Expr>) -> LogicalPlan {
    match combine_conjunction(predicates) {
        Some(predicate) => LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        },
        None => input,
    }
}

pub(super) fn push_child_filter(child: &mut LogicalPlan, predicates: Vec<Expr>) -> bool {
    let Some(predicate) = combine_conjunction(predicates) else {
        return false;
    };
    let inner = child.take();
    *child = LogicalPlan::Filter {
        input: Box::new(inner),
        predicate,
    };
    true
}

pub(super) fn substitute_by_id(expr: Expr, replacements: &HashMap<ColumnId, Expr>) -> Expr {
    if replacements.is_empty() {
        return expr;
    }
    transform_expr_up_infallible(expr, &mut |e| {
        if let Expr::Column { id, .. } = &e
            && id.is_bound()
            && let Some(replacement) = replacements.get(id)
        {
            return Transformed::yes(replacement.clone());
        }
        Transformed::no(e)
    })
    .data
}

// The IR crate is built as a dependency in optimizer tests. Count full
// schema scans at their width and indexed probes at unit cost here too.
#[cfg(test)]
std::thread_local! {
    pub(super) static TEST_SLOT_FIELDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn count_slot_fields(_n: usize) {
    #[cfg(test)]
    TEST_SLOT_FIELDS.set(TEST_SLOT_FIELDS.get() + _n);
}

pub(super) fn slot(e: &Expr, schema: &Schema) -> Option<usize> {
    count_slot_fields(schema.len());
    goose_ir::properties::column_slot(e, schema)
}

pub(super) fn resolved_col_ref(schema: &Schema, i: usize) -> Option<Expr> {
    count_slot_fields(schema.len());
    goose_ir::properties::resolved_col_ref(schema, i)
}

/// Return the only slot referenced, rejecting unresolved or mixed inputs.
pub(super) fn single_slot(expr: &Expr, resolve: impl Fn(&Expr) -> Option<usize>) -> Option<usize> {
    let mut found = None;
    let invalid = expr.any_expr(&mut |e| {
        if !matches!(e, Expr::Column { .. }) {
            return false;
        }
        let Some(i) = resolve(e) else { return true };
        found.replace(i).is_some_and(|prior| prior != i)
    });
    (!invalid).then_some(found).flatten()
}

pub(super) fn map_columns(e: &Expr, mut map: impl FnMut(&Expr) -> Option<Expr>) -> Option<Expr> {
    transform_expr_up_opt(e.clone(), &mut |e| match &e {
        Expr::Column { .. } => Some(Transformed::yes(map(&e)?)),
        Expr::OuterColumn { .. }
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::ScalarSubquery(_)
        | Expr::WindowFunction(_) => None,
        _ => Some(Transformed::no(e)),
    })
    .map(|r| r.data)
}

/// Canonicalizes column references to dense positional [`ColumnId`] slots (`1..=N`) with empty
/// display names so structural equality never relies on stringified slot indices.
/// Only use these IDs for comparisons. A join's right input starts after its left input.
pub(super) fn positional_key(e: &Expr, s: &Schema, start: usize) -> Option<Expr> {
    map_columns(e, |c| positional_column(s, slot(c, s)?, start))
}

fn positional_column(s: &Schema, idx: usize, start: usize) -> Option<Expr> {
    let pos_id = ColumnId(u32::try_from(start + idx + 1).ok()?);
    Some(col_with_id(
        pos_id,
        None,
        String::new(),
        s.field(idx).data_type.clone(),
    ))
}

/// Hash by structural identity, then verify cached types and literal encodings.
/// Only resolved slots can participate in a rewrite within a schema.
#[derive(Eq)]
pub(super) struct ExprKey<T: Borrow<Expr> = Expr>(T);

impl ExprKey {
    /// Preserve original names, qualifiers, cached types and literal encodings.
    pub(super) fn unbound(e: &Expr) -> Option<Self> {
        (!e.contains_subquery()).then(|| Self(e.clone()))
    }

    pub(super) fn new(e: &Expr, schema: &Schema) -> Option<Self> {
        positional_key(e, schema, 0).map(Self)
    }

    pub(super) fn with_index(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<Self> {
        map_columns(e, |c| {
            count_slot_fields(1);
            positional_column(index.schema(), index.unique_slot(c)?, 0)
        })
        .map(Self)
    }
}

impl<'a> ExprKey<Cow<'a, Expr>> {
    pub(super) fn borrowed(e: &'a Expr) -> Option<Self> {
        (!e.contains_subquery()).then_some(Self(Cow::Borrowed(e)))
    }

    pub(super) fn into_owned(self) -> ExprKey<Cow<'static, Expr>> {
        ExprKey(Cow::Owned(self.0.into_owned()))
    }
}

impl<T: Borrow<Expr>> std::hash::Hash for ExprKey<T> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.borrow().hash(state);
    }
}

impl<T: Borrow<Expr>> PartialEq for ExprKey<T> {
    fn eq(&self, other: &Self) -> bool {
        same_physical_expr(self.0.borrow(), other.0.borrow())
    }
}

pub(super) fn same_in_schema(a: &Expr, b: &Expr, schema: &Schema) -> bool {
    ExprKey::new(a, schema)
        .zip(ExprKey::new(b, schema))
        .is_some_and(|(a, b)| a == b)
}

/// Structural equality ignores cached types, bound names and some literal encodings.
/// Walk equal trees in the same order to compare those details too.
pub(super) fn same_physical_expr(a: &Expr, b: &Expr) -> bool {
    use ScalarValue::*;
    if a != b {
        return false;
    }
    let mut nodes = Vec::new();
    a.any_expr(&mut |e| {
        nodes.push(e);
        false
    });
    let mut nodes = nodes.into_iter();
    !b.any_expr(&mut |b| {
        let a = nodes.next().unwrap();
        a.get_type() != b.get_type()
            || match (a, b) {
                (
                    Expr::Column {
                        id,
                        qualifier,
                        name,
                        ..
                    },
                    Expr::Column {
                        id: i,
                        qualifier: q,
                        name: n,
                        ..
                    },
                )
                | (
                    Expr::OuterColumn {
                        id,
                        qualifier,
                        name,
                        ..
                    },
                    Expr::OuterColumn {
                        id: i,
                        qualifier: q,
                        name: n,
                        ..
                    },
                ) => (id, qualifier, name) != (i, q, n),
                (Expr::Literal(x), Expr::Literal(y)) => match (x, y) {
                    (Float32(x), Float32(y)) => x.to_bits() != y.to_bits(),
                    (Float64(x), Float64(y)) => x.to_bits() != y.to_bits(),
                    (Decimal128(v, p, s), Decimal128(w, q, t)) => (v, p, s) != (w, q, t),
                    (Variant(x), Variant(y)) => x.as_bytes() != y.as_bytes(),
                    _ => x != y,
                },
                _ => false,
            }
    })
}

// Structural plan equality can equate different observable encodings.
fn is_repr_sensitive(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Float32(x) => *x == 0.0 || x.is_nan(),
        ScalarValue::Float64(x) => *x == 0.0 || x.is_nan(),
        ScalarValue::Decimal128(..) | ScalarValue::Variant(_) => true,
        _ => false,
    }
}

fn canonical_expr(e: &Expr, s: &Schema) -> Option<Expr> {
    // Positional binding already rejects nested query scopes.
    let e = positional_key(e, s, 0)?;
    transform_expr_up_opt(e, &mut |mut e| match &mut e {
        Expr::Literal(v) if is_repr_sensitive(v) => None,
        Expr::Alias { expr, .. } => Some(Transformed::yes(expr.take())),
        _ => Some(Transformed::no(e)),
    })
    .map(|r| r.data)
}

/// Ordering by all input fields makes truncation deterministic even with
/// duplicates: equal ordering tuples have identical observable payloads.
fn orders_full_rows(keys: &[SortExpr], input: &Schema) -> bool {
    (0..input.len()).all(|i| keys.iter().any(|s| slot(&s.expr, input) == Some(i)))
}

/// Scan filters bind to the full input before projection.
pub(super) fn scan_schema(s: &goose_ir::TableScanSpec) -> Schema {
    let mut full = s.schema.clone();
    for f in &mut full.fields {
        if f.qualifier.is_none() {
            f.qualifier = Some(s.table_name.clone());
        }
    }
    full
}

/// An ID absent from a projected scan can still name a different, hidden field
/// in the full scan. Only copy a predicate when both lookups agree.
pub(super) fn same_scan_slots(
    e: &Expr,
    projected: &Schema,
    full: &Schema,
    indices: &[usize],
) -> bool {
    !e.any_expr(&mut |c| {
        matches!(c, Expr::Column { .. })
            && slot(c, projected)
                .and_then(|i| indices.get(i))
                .is_none_or(|&i| slot(c, full) != Some(i))
    })
}

/// A structural equality key only. Its columns name positions, not SQL identifiers.
pub(super) fn canonical(p: &LogicalPlan) -> Option<LogicalPlan> {
    use LogicalPlan::*;
    let input_schema = match p {
        TableScan(s) if s.limit.is_none() => scan_schema(s),
        Values { rows, .. } if rows.iter().flatten().any(is_repr_sensitive) => return None,
        CteRef { .. } | Values { .. } => return Some(p.clone()),
        WithCtes { .. } => return None,
        Aggregate { default_groups, .. }
            if default_groups.iter().flatten().any(is_repr_sensitive) =>
        {
            return None;
        }
        Limit { input, .. }
            if matches!(&**input, Values { .. })
                || matches!(&**input, Sort { input, exprs } if orders_full_rows(exprs, &input.schema())) =>
        {
            input.schema()
        }
        Sort { input, .. } => input.schema(),
        Filter { input, .. }
        | Project { input, .. }
        | Aggregate { input, .. }
        | Window { input, .. } => input.schema(),
        Join { left, right, .. } => left.schema().merge(&right.schema()),
        Union { .. } => Schema::empty(),
        _ => return None,
    };
    let children = p
        .children()
        .into_iter()
        .map(canonical)
        .collect::<Option<Vec<_>>>()?;
    let mut key = p.with_new_children(children).ok()?;
    if let Join {
        kind, condition, ..
    } = &mut key
    {
        let Join { left, right, .. } = p else {
            unreachable!()
        };
        let (ls, rs) = (left.schema(), right.schema());
        match kind {
            goose_ir::JoinKind::Regular(_) => {}
            goose_ir::JoinKind::Asof(spec) => {
                spec.left_time = canonical_expr(&spec.left_time, &ls)?;
                spec.right_time = canonical_expr(&spec.right_time, &rs)?;
            }
            goose_ir::JoinKind::MarkIn(spec) => {
                spec.left_expr = canonical_expr(&spec.left_expr, &ls)?;
                spec.right_expr = canonical_expr(&spec.right_expr, &rs)?;
            }
        }
        if let Some(e) = condition {
            *e = canonical_expr(e, &input_schema)?;
        }
    } else {
        key = transform_plan_exprs_opt(key, &mut |e| {
            canonical_expr(&e, &input_schema).map(Transformed::yes)
        })?
        .data;
    }
    if let Window { window_exprs, .. } = &mut key {
        for (i, w) in window_exprs.iter_mut().enumerate() {
            w.output_name = i.to_string();
        }
    }
    if let TableScan(s) = &mut key {
        for (i, f) in s.schema.fields.iter_mut().enumerate() {
            f.id = Some(ColumnId((i + 1) as u32));
        }
        return Some(key);
    }
    let schema = match &mut key {
        Project { schema, .. }
        | Aggregate { schema, .. }
        | Window { schema, .. }
        | Join { schema, .. }
        | Union { schema, .. } => schema,
        _ => return Some(key),
    };
    for (i, f) in schema.fields.iter_mut().enumerate() {
        f.id = Some(ColumnId((i + 1) as u32));
        f.name.clear();
    }
    Some(key)
}
pub(super) fn total(e: &Expr, s: &Schema) -> bool {
    goose_function::expr_is_infallible(e, Some(s))
}

pub(crate) fn split_join_condition_infallible(
    condition: Option<&Expr>,
    left_schema: &Schema,
    right_schema: &Schema,
) -> (Vec<(Expr, Expr)>, Option<Expr>) {
    let merged = left_schema.merge(right_schema);
    goose_ir::split_join_condition_with(condition, left_schema, right_schema, |c| total(c, &merged))
}
