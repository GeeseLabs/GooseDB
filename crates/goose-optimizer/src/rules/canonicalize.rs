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

//! Plan and scalar expression canonicalization.
//!
//! Normalizes scalar expressions and logical plan structure into a single
//! deterministic canonical representation so downstream rules (equivalence
//! propagation, predicate pushdown, common-subplan sharing, join reordering)
//! match equivalent forms without duplicating algebraic case analysis:
//!
//! - Constants on the right of comparisons and same-type numeric `+` / `*`
//! - Deterministic ordering and deduplication of contiguous infallible `AND` / `OR` / `+` / `*`
//!   operands (preserving short-circuit barriers)
//! - Unified `IN` / `BETWEEN` / `OR`-equality chains (sorted/deduplicated literal lists, singleton
//!   `IN`/`BETWEEN` -> `=`/`!=`, empty/all-NULL `IN`)
//! - Disjunction common-factor extraction (`(a AND b) OR (a AND c) -> a AND (b OR c)`)
//! - Bounded exact-integer linear arithmetic folding (strictly guarding float
//!   `-0.0`/`NaN`/non-associativity, signed/unsigned integer overflow, and three-valued `NULL`
//!   semantics)
//! - Plan-level canonical form (stacked `Filter` merging, literal `Filter` elimination, no-op
//!   `Limit`, exact-schema identity `Project`, canonical `TableScan.filters`, and canonical `Join`
//!   conditions)

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;

use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::binary;
use goose_ir::lit;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::NumericBound;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::direct_slot;
use goose_ir::properties::expr_numeric_bound;
use goose_ir::properties::rewrite_with_properties;
use goose_ir::split_conjunction;
use goose_ir::transform_plan_exprs;

use super::bindings::ExprKey;
use super::bindings::same_physical_expr;
use super::bindings::scan_schema;
use super::bindings::slot;
use super::bindings::total;
use crate::OptimizerRule;
use crate::SUBTREE_CANONICALIZE;

/// Canonicalizes scalar expressions and logical plan shapes into a deterministic
/// normal form while strictly preserving error, overflow, float, and three-valued
/// `NULL` semantics.
pub struct Canonicalize;

impl OptimizerRule for Canonicalize {
    fn name(&self) -> &'static str {
        "Canonicalize"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let res = rewrite_with_properties(plan, &mut |node, children| {
            let child_refs: Vec<&LogicalProperties> = children.iter().collect();
            canonicalize_plan_node(node, &child_refs, None, ScopeId::EMPTY)
        })?;
        Ok((res.data, res.transformed))
    }

    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), IrError> {
        let (res, _, _) = memo.rewrite_with_properties(
            plan,
            ScopeId::EMPTY,
            Some(SUBTREE_CANONICALIZE),
            &mut |node, children, memo, scope| {
                let child_refs: Vec<&LogicalProperties> =
                    children.iter().map(Arc::as_ref).collect();
                canonicalize_plan_node(node, &child_refs, Some(memo), scope)
            },
        )?;
        Ok((res.data, res.transformed))
    }
}

/// Input schema against which a plan node's own expressions bind.
pub(crate) fn node_expr_schema(plan: &LogicalPlan) -> Schema {
    match plan {
        LogicalPlan::TableScan(spec) => scan_schema(spec),
        LogicalPlan::Join { left, right, .. } => left.schema().merge(&right.schema()),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Unnest { input, .. } => input.schema(),
        _ => plan.schema(),
    }
}

fn node_expr_schema_cow<'c>(
    plan: &LogicalPlan,
    children: &'c [&LogicalProperties],
) -> std::borrow::Cow<'c, Schema> {
    match plan {
        LogicalPlan::TableScan(spec) => std::borrow::Cow::Owned(scan_schema(spec)),
        LogicalPlan::Join { left, right, .. } => {
            let ls = children
                .first()
                .and_then(|p| p.schema.as_deref())
                .map(std::borrow::Cow::Borrowed)
                .unwrap_or_else(|| std::borrow::Cow::Owned(left.schema()));
            let rs = children
                .get(1)
                .and_then(|p| p.schema.as_deref())
                .map(std::borrow::Cow::Borrowed)
                .unwrap_or_else(|| std::borrow::Cow::Owned(right.schema()));
            std::borrow::Cow::Owned(ls.merge(&rs))
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Unnest { input, .. } => children
            .first()
            .and_then(|p| p.schema.as_deref())
            .map(std::borrow::Cow::Borrowed)
            .unwrap_or_else(|| std::borrow::Cow::Owned(input.schema())),
        _ => std::borrow::Cow::Owned(plan.schema()),
    }
}

fn canonicalize_plan_node(
    mut node: LogicalPlan,
    children: &[&LogicalProperties],
    memo: Option<&mut PlanMemo>,
    scope: ScopeId,
) -> Result<Transformed<LogicalPlan>, IrError> {
    let mut changed = false;

    if !matches!(
        node,
        LogicalPlan::Limit { .. }
            | LogicalPlan::WithCtes { .. }
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::Union { .. }
            | LogicalPlan::Values { .. }
    ) {
        let schema = node_expr_schema_cow(&node, children);
        let child_props = (children.len() == 1).then(|| children[0]);
        let col_bounds = |col_slot: usize| -> Option<NumericBound> {
            child_props?.domain(col_slot)?.to_numeric_bound()
        };
        let bounds_fn: Option<&dyn Fn(usize) -> Option<NumericBound>> =
            child_props.map(|_| &col_bounds as &dyn Fn(usize) -> Option<NumericBound>);
        let expr_res = transform_plan_exprs(node, &mut |expr| {
            canonicalize_expr(expr, &schema, bounds_fn)
        })?;
        node = expr_res.data;
        changed |= expr_res.transformed;
    }

    match &mut node {
        LogicalPlan::TableScan(spec) => {
            let schema = scan_schema(spec);
            if canonicalize_scan_filters(&mut spec.filters, &schema)? {
                changed = true;
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            if let LogicalPlan::Filter {
                input: inner,
                predicate: prior,
            } = input.as_mut()
            {
                let inner_plan = inner.take();
                let combined = prior.take().and(predicate.take());
                let inner_props = match memo {
                    Some(memo) => memo.properties(&inner_plan, scope),
                    None => Arc::new(LogicalProperties::derive(&inner_plan)),
                };
                let inner_schema = inner_props
                    .schema
                    .as_deref()
                    .map(std::borrow::Cow::Borrowed)
                    .unwrap_or_else(|| inner_plan.schema_ref());
                let col_bounds = |col_slot: usize| -> Option<NumericBound> {
                    inner_props.domain(col_slot)?.to_numeric_bound()
                };
                let canon = canonicalize_expr(combined, &inner_schema, Some(&col_bounds))?;
                **input = inner_plan;
                *predicate = canon.data;
                changed = true;
            }
            if matches!(predicate, Expr::Literal(ScalarValue::Boolean(true))) {
                return Ok(Transformed::yes(input.take()));
            }
            if matches!(
                predicate,
                Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_))
            ) {
                return Ok(Transformed::yes(LogicalPlan::empty(input.schema())));
            }
            if is_contradictory_filter_between(predicate, &input.schema_ref()) {
                return Ok(Transformed::yes(LogicalPlan::empty(input.schema())));
            }
        }
        LogicalPlan::Limit {
            input,
            skip: 0,
            fetch: None,
        } => {
            return Ok(Transformed::yes(input.take()));
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            if is_exact_identity_project(input, exprs, schema) {
                return Ok(Transformed::yes(input.take()));
            }
        }
        LogicalPlan::Join {
            kind: JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            condition,
            ..
        } if matches!(
            condition.as_ref(),
            Some(Expr::Literal(ScalarValue::Boolean(true)))
        ) =>
        {
            *condition = None;
            changed = true;
        }
        _ => {}
    }

    Ok(Transformed {
        data: node,
        transformed: changed,
    })
}

fn is_exact_identity_project(input: &LogicalPlan, exprs: &[Expr], schema: &Schema) -> bool {
    let input_schema = input.schema_ref();
    exprs.len() == input_schema.len()
        && *schema == *input_schema
        && exprs.iter().enumerate().all(|(i, e)| {
            schema.field(i).qualifier == input_schema.field(i).qualifier
                && direct_slot(e, &input_schema) == Some(i)
        })
}

fn is_contradictory_filter_between(predicate: &Expr, schema: &Schema) -> bool {
    let Expr::Between {
        expr,
        low,
        high,
        negated: false,
    } = predicate
    else {
        return false;
    };
    let (Expr::Literal(lo), Expr::Literal(hi)) = (low.as_ref(), high.as_ref()) else {
        return false;
    };
    if lo.is_null() || hi.is_null() || lo.data_type() != hi.data_type() {
        return false;
    }
    let Ok(expr_ty) = expr.data_type(schema) else {
        return false;
    };
    compatible_cmp_types(&expr_ty, &lo.data_type()) && total(expr, schema) && lo > hi
}

fn canonicalize_scan_filters(filters: &mut Vec<Expr>, schema: &Schema) -> Result<bool, IrError> {
    if filters.is_empty() {
        return Ok(false);
    }
    let original = filters.clone();
    let mut flat = Vec::with_capacity(filters.len());
    for f in filters.drain(..) {
        for part in split_conjunction(f) {
            if !matches!(part, Expr::Literal(ScalarValue::Boolean(true))) {
                flat.push(part);
            }
        }
    }
    let index = SchemaSlotIndex::new(schema);
    canonicalize_conjunct_list(&mut flat, schema, &index);
    *filters = flat;
    let changed = filters.len() != original.len()
        || filters
            .iter()
            .zip(&original)
            .any(|(a, b)| !same_physical_expr(a, b));
    Ok(changed)
}

/// Canonicalizes a single scalar expression against `schema`.
///
/// When `col_bounds` is supplied, opposite-sign bounded integer linear
/// arithmetic chains such as `(x + 10) - 3` can also merge when the inner
/// arithmetic operation is proven not to overflow.
pub(crate) fn canonicalize_expr(
    expr: Expr,
    schema: &Schema,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Result<Transformed<Expr>, IrError> {
    let index = SchemaSlotIndex::new(schema);
    canonicalize_expr_with_index(expr, schema, &index, col_bounds)
}

pub(super) fn canonicalize_expr_with_index(
    expr: Expr,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Result<Transformed<Expr>, IrError> {
    let mut changed = false;
    let mut cur = expr;

    for _ in 0..4 {
        let pass = canonicalize_expr_walk(cur, schema, index, col_bounds)?;
        cur = pass.data;
        changed |= pass.transformed;

        if !contains_or(&cur) {
            break;
        }
        let folded = super::disjunction::fold_equalities(cur, schema);
        let factored = super::predicate_pushdown::factor_predicate(folded.data, Some(schema));
        let post_changed = folded.transformed || factored.transformed;
        cur = factored.data;
        changed |= post_changed;
        if !post_changed {
            break;
        }
    }

    Ok(Transformed {
        data: cur,
        transformed: changed,
    })
}

fn contains_or(expr: &Expr) -> bool {
    expr.any_expr(&mut |e| {
        matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Or,
                ..
            }
        )
    })
}

#[stacksafe::stacksafe]
fn canonicalize_expr_walk(
    expr: Expr,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Result<Transformed<Expr>, IrError> {
    // Handle an entire AND / OR chain in one flat O(K log K) pass rather than
    // re-flattening and re-sorting at every internal spine node.
    if let Expr::BinaryExpr {
        op: logical_op @ (BinaryOp::And | BinaryOp::Or),
        ..
    } = &expr
    {
        let logical_op = *logical_op;
        let was_left_assoc = is_left_associative_chain(&expr, logical_op);
        let mut raw_terms = Vec::new();
        flatten_logical_op(expr, logical_op, &mut raw_terms);
        let mut terms = Vec::with_capacity(raw_terms.len());
        let mut child_changed = false;
        for term in raw_terms {
            let res = canonicalize_expr_walk(term, schema, index, col_bounds)?;
            child_changed |= res.transformed;
            flatten_logical_op(res.data, logical_op, &mut terms);
        }
        let list_changed = canonicalize_conjunct_list(&mut terms, schema, index);
        let rebuilt = terms
            .into_iter()
            .reduce(|acc, rhs| binary(acc, logical_op, rhs))
            .expect("logical chain is non-empty");
        return Ok(Transformed {
            data: rebuilt,
            transformed: !was_left_assoc || child_changed || list_changed,
        });
    }

    let mapped = goose_ir::try_map_expr_children(expr, |child| {
        canonicalize_expr_walk(child, schema, index, col_bounds)
    })?;
    let mut node = mapped.data;
    let mut node_changed = mapped.transformed;

    match &mut node {
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            if normalize_binary_orientation(left, op, right, schema, index) {
                node_changed = true;
            }
            if matches!(*op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul)
                && let Some(folded) =
                    fold_bounded_linear_arith(left, *op, right, data_type, schema, col_bounds)
            {
                return Ok(Transformed::yes(folded));
            }
        }
        Expr::InList {
            expr: target,
            list,
            negated,
        } => {
            if let Some(replacement) = canonicalize_in_list(target, list, *negated, schema) {
                return Ok(Transformed::yes(replacement));
            }
            if normalize_literal_in_list(list) {
                node_changed = true;
            }
            if let Some(replacement) = canonicalize_in_list(target, list, *negated, schema) {
                return Ok(Transformed::yes(replacement));
            }
        }
        Expr::Between {
            expr: target,
            low,
            high,
            negated,
        } => {
            if let Some(replacement) = canonicalize_between(target, low, high, *negated, schema) {
                return Ok(Transformed::yes(replacement));
            }
        }
        _ => {}
    }

    Ok(Transformed {
        data: node,
        transformed: node_changed,
    })
}

fn flip_comparison(op: BinaryOp) -> Option<BinaryOp> {
    Some(match op {
        BinaryOp::Eq => BinaryOp::Eq,
        BinaryOp::NotEq => BinaryOp::NotEq,
        BinaryOp::IsDistinctFrom => BinaryOp::IsDistinctFrom,
        BinaryOp::IsNotDistinctFrom => BinaryOp::IsNotDistinctFrom,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        _ => return None,
    })
}

fn is_same_numeric_type(left: &Expr, right: &Expr, schema: &Schema) -> bool {
    match (left.data_type(schema), right.data_type(schema)) {
        (Ok(l), Ok(r)) => l == r && l.is_numeric(),
        _ => false,
    }
}

fn normalize_binary_orientation(
    left: &mut Box<Expr>,
    op: &mut BinaryOp,
    right: &mut Box<Expr>,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
) -> bool {
    if let Some(flipped) = flip_comparison(*op) {
        if matches!(left.as_ref(), Expr::Literal(_)) && !matches!(right.as_ref(), Expr::Literal(_))
        {
            std::mem::swap(left, right);
            *op = flipped;
            return true;
        }
        return false;
    }
    if matches!(*op, BinaryOp::Add | BinaryOp::Mul) && is_same_numeric_type(left, right, schema) {
        // Putting a literal on the right never changes evaluation errors because a
        // literal cannot fail; swapping two non-literals requires both to be safe.
        if matches!(left.as_ref(), Expr::Literal(_)) && !matches!(right.as_ref(), Expr::Literal(_))
        {
            std::mem::swap(left, right);
            return true;
        }
        if !matches!(left.as_ref(), Expr::Literal(_))
            && !matches!(right.as_ref(), Expr::Literal(_))
            && is_reorder_safe(left, schema)
            && is_reorder_safe(right, schema)
            && cmp_expr_with_index(left, right, index) == Ordering::Greater
        {
            std::mem::swap(left, right);
            return true;
        }
    }
    false
}

/// Exact integer value extracted from a non-null integer literal matching `dt`.
fn scalar_to_i128(val: &ScalarValue, dt: &DataType) -> Option<i128> {
    if val.data_type() != *dt {
        return None;
    }
    match val {
        ScalarValue::Int8(v) => Some(i128::from(*v)),
        ScalarValue::Int16(v) => Some(i128::from(*v)),
        ScalarValue::Int32(v) => Some(i128::from(*v)),
        ScalarValue::Int64(v) => Some(i128::from(*v)),
        ScalarValue::UInt8(v) => Some(i128::from(*v)),
        ScalarValue::UInt16(v) => Some(i128::from(*v)),
        ScalarValue::UInt32(v) => Some(i128::from(*v)),
        ScalarValue::UInt64(v) => Some(i128::from(*v)),
        _ => None,
    }
}

fn i128_to_scalar(dt: &DataType, value: i128) -> Option<ScalarValue> {
    match dt {
        DataType::Int8 => i8::try_from(value).ok().map(ScalarValue::Int8),
        DataType::Int16 => i16::try_from(value).ok().map(ScalarValue::Int16),
        DataType::Int32 => i32::try_from(value).ok().map(ScalarValue::Int32),
        DataType::Int64 => i64::try_from(value).ok().map(ScalarValue::Int64),
        DataType::UInt8 => u8::try_from(value).ok().map(ScalarValue::UInt8),
        DataType::UInt16 => u16::try_from(value).ok().map(ScalarValue::UInt16),
        DataType::UInt32 => u32::try_from(value).ok().map(ScalarValue::UInt32),
        DataType::UInt64 => u64::try_from(value).ok().map(ScalarValue::UInt64),
        _ => None,
    }
}

fn exact_int_type(expr: &Expr, schema: &Schema) -> Option<DataType> {
    let dt = expr.data_type(schema).ok()?;
    dt.is_integer().then_some(dt)
}

fn make_typed_binary(left: Expr, op: BinaryOp, right: Expr, data_type: DataType) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type,
    }
}

fn fold_bounded_linear_arith(
    left: &mut Expr,
    op: BinaryOp,
    right: &Expr,
    data_type: &DataType,
    schema: &Schema,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> Option<Expr> {
    let Expr::Literal(rhs_val) = right else {
        return None;
    };
    let dt = exact_int_type(left, schema)?;
    if *data_type != DataType::Null && *data_type != dt {
        return None;
    }
    let c2 = scalar_to_i128(rhs_val, &dt)?;
    let out_ty = data_type.clone();

    // Exact integer identities (never applied to floats, preserving -0.0 / NaN).
    match (op, c2) {
        (BinaryOp::Add | BinaryOp::Sub, 0) | (BinaryOp::Mul, 1) => {
            return Some(left.take());
        }
        _ => {}
    }

    let inner_bounded = inner_arith_bounded(left, schema, col_bounds);
    let Expr::BinaryExpr {
        left: inner_left,
        op: inner_op,
        right: inner_right,
        data_type: inner_ty,
    } = left
    else {
        return None;
    };
    let inner_op = *inner_op;
    let Expr::Literal(lhs_val) = inner_right.as_ref() else {
        return None;
    };
    if exact_int_type(inner_left, schema).as_ref() != Some(&dt) {
        return None;
    }
    if *inner_ty != DataType::Null && *inner_ty != dt {
        return None;
    }
    let c1 = scalar_to_i128(lhs_val, &dt)?;

    match (inner_op, op) {
        (BinaryOp::Add | BinaryOp::Sub, BinaryOp::Add | BinaryOp::Sub) => {
            let d1 = if inner_op == BinaryOp::Add { c1 } else { -c1 };
            let d2 = if op == BinaryOp::Add { c2 } else { -c2 };
            let same_sign = (d1 >= 0 && d2 >= 0) || (d1 <= 0 && d2 <= 0);
            if !same_sign && !inner_bounded {
                return None;
            }
            let combined = d1.checked_add(d2)?;
            if combined == 0 {
                // Only reachable for opposite signs (guarded by inner_bounded above),
                // or d1 == 0 && d2 == 0. Preserves NULL (NULL + 0 == NULL).
                return Some(inner_left.take());
            }
            if combined > 0 {
                let lit_val = i128_to_scalar(&dt, combined)?;
                return Some(make_typed_binary(
                    inner_left.take(),
                    BinaryOp::Add,
                    Expr::Literal(lit_val),
                    out_ty,
                ));
            }
            // Prefer `x - |combined|` when inner was Sub or dt is unsigned; otherwise
            // `x + combined` if representable.
            if (inner_op == BinaryOp::Sub || !dt.is_signed_integer())
                && let Some(pos) = combined.checked_neg().and_then(|v| i128_to_scalar(&dt, v))
            {
                return Some(make_typed_binary(
                    inner_left.take(),
                    BinaryOp::Sub,
                    Expr::Literal(pos),
                    out_ty,
                ));
            }
            if let Some(neg) = i128_to_scalar(&dt, combined) {
                return Some(make_typed_binary(
                    inner_left.take(),
                    BinaryOp::Add,
                    Expr::Literal(neg),
                    out_ty,
                ));
            }
            if let Some(pos) = combined.checked_neg().and_then(|v| i128_to_scalar(&dt, v)) {
                return Some(make_typed_binary(
                    inner_left.take(),
                    BinaryOp::Sub,
                    Expr::Literal(pos),
                    out_ty,
                ));
            }
            None
        }
        (BinaryOp::Mul, BinaryOp::Mul) => {
            // Never fold x * 0 (NULL * 0 is NULL, and a prior overflow on x * c1
            // must not be erased unless inner multiplication is proven bounded).
            if c1 == 0 || c2 == 0 {
                return None;
            }
            let both_pos = c1 > 0 && c2 > 0;
            if !both_pos && !inner_bounded {
                return None;
            }
            let prod = c1.checked_mul(c2)?;
            if prod == 1 {
                return Some(inner_left.take());
            }
            let lit_val = i128_to_scalar(&dt, prod)?;
            Some(make_typed_binary(
                inner_left.take(),
                BinaryOp::Mul,
                Expr::Literal(lit_val),
                out_ty,
            ))
        }
        _ => None,
    }
}

fn inner_arith_bounded(
    inner: &Expr,
    schema: &Schema,
    col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
) -> bool {
    let lookup = |s: usize| col_bounds.and_then(|f| f(s));
    matches!(
        expr_numeric_bound(inner, schema, false, &lookup),
        Some(NumericBound::Integer(..))
    )
}

#[stacksafe::stacksafe]
fn flatten_logical_op(mut expr: Expr, op: BinaryOp, out: &mut Vec<Expr>) {
    if let Expr::BinaryExpr {
        left,
        op: inner_op,
        right,
        ..
    } = &mut expr
        && *inner_op == op
    {
        let l = left.take();
        let r = right.take();
        flatten_logical_op(l, op, out);
        flatten_logical_op(r, op, out);
    } else {
        out.push(expr);
    }
}

fn is_left_associative_chain(expr: &Expr, op: BinaryOp) -> bool {
    match expr {
        Expr::BinaryExpr {
            left,
            op: inner_op,
            right,
            ..
        } if *inner_op == op => {
            !matches!(right.as_ref(), Expr::BinaryExpr { op: rop, .. } if *rop == op)
                && is_left_associative_chain(left, op)
        }
        _ => true,
    }
}

fn canonicalize_conjunct_list(
    terms: &mut Vec<Expr>,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
) -> bool {
    if terms.len() <= 1 {
        return false;
    }
    let original = terms.clone();
    let mut out: Vec<Expr> = Vec::with_capacity(terms.len());
    let mut seen_keys: HashSet<ExprKey> = HashSet::new();
    let mut seen_fallback: Vec<Expr> = Vec::new();
    let mut run: Vec<Expr> = Vec::new();

    let flush_run = |run: &mut Vec<Expr>,
                     seen_keys: &mut HashSet<ExprKey>,
                     seen_fallback: &mut Vec<Expr>,
                     out: &mut Vec<Expr>| {
        if run.is_empty() {
            return;
        }
        run.sort_by(|a, b| cmp_expr_with_index(a, b, index));
        for item in run.drain(..) {
            if let Some(key) = ExprKey::with_index(&item, index) {
                if !seen_keys.insert(key) {
                    continue;
                }
            } else if seen_fallback
                .iter()
                .any(|prev| same_physical_expr(prev, &item))
            {
                continue;
            } else {
                seen_fallback.push(item.clone());
            }
            out.push(item);
        }
    };

    for item in terms.drain(..) {
        if is_reorder_safe(&item, schema) {
            run.push(item);
        } else {
            flush_run(&mut run, &mut seen_keys, &mut seen_fallback, &mut out);
            out.push(item);
        }
    }
    flush_run(&mut run, &mut seen_keys, &mut seen_fallback, &mut out);
    *terms = out;
    terms.len() != original.len()
        || terms
            .iter()
            .zip(&original)
            .any(|(a, b)| !same_physical_expr(a, b))
}

fn compatible_cmp_types(a: &DataType, b: &DataType) -> bool {
    a == b || (a.is_numeric() && b.is_numeric())
}

fn normalize_literal_in_list(list: &mut Vec<Expr>) -> bool {
    if list.is_empty() || !list.iter().all(|e| matches!(e, Expr::Literal(_))) {
        return false;
    }
    let original = list.clone();
    let mut non_nulls: Vec<ScalarValue> = Vec::with_capacity(list.len());
    let mut first_null: Option<ScalarValue> = None;
    for mut item in list.drain(..) {
        let Expr::Literal(val) = &mut item else {
            unreachable!()
        };
        let val = std::mem::replace(val, ScalarValue::Null(DataType::Null));
        if val.is_null() {
            if first_null.is_none() {
                first_null = Some(val);
            }
        } else {
            non_nulls.push(val);
        }
    }
    non_nulls.sort_by(cmp_scalar_exact);
    let mut deduped: Vec<ScalarValue> = Vec::with_capacity(non_nulls.len());
    for val in non_nulls {
        if deduped
            .last()
            .is_some_and(|prev| prev.data_type() == val.data_type() && *prev == val)
        {
            continue;
        }
        deduped.push(val);
    }
    for val in deduped {
        list.push(Expr::Literal(val));
    }
    if let Some(null_val) = first_null {
        list.push(Expr::Literal(null_val));
    }
    list.len() != original.len()
        || list
            .iter()
            .zip(&original)
            .any(|(a, b)| !same_physical_expr(a, b))
}

fn canonicalize_in_list(
    target: &mut Expr,
    list: &[Expr],
    negated: bool,
    schema: &Schema,
) -> Option<Expr> {
    if list.is_empty() {
        return total(target, schema).then(|| lit(negated));
    }
    if list
        .iter()
        .all(|item| matches!(item, Expr::Literal(v) if v.is_null()))
    {
        return total(target, schema).then(|| Expr::Literal(ScalarValue::Null(DataType::Boolean)));
    }
    if let [Expr::Literal(v)] = list
        && !v.is_null()
        && let Ok(target_ty) = target.data_type(schema)
        && compatible_cmp_types(&target_ty, &v.data_type())
    {
        let op = if negated {
            BinaryOp::NotEq
        } else {
            BinaryOp::Eq
        };
        return Some(binary(target.take(), op, Expr::Literal(v.clone())));
    }
    None
}

fn expr_definitely_not_null(expr: &Expr, schema: &Schema) -> bool {
    match expr {
        Expr::Literal(v) => !v.is_null(),
        Expr::Column { .. } => slot(expr, schema).is_some_and(|i| !schema.field(i).nullable),
        Expr::Alias { expr, .. } => expr_definitely_not_null(expr, schema),
        _ => false,
    }
}

fn small_literal(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Utf8(text) => text.len() <= goose_function::MAX_STRING_BYTES,
        ScalarValue::Variant(value) => value.as_bytes().len() <= goose_function::MAX_STRING_BYTES,
        _ => true,
    }
}

fn canonicalize_between(
    target: &mut Expr,
    low: &Expr,
    high: &Expr,
    negated: bool,
    schema: &Schema,
) -> Option<Expr> {
    if let (Expr::Literal(tv), Expr::Literal(lo), Expr::Literal(hi)) = (target as &Expr, low, high)
        && small_literal(tv)
        && small_literal(lo)
        && small_literal(hi)
    {
        let node = Expr::Between {
            expr: Box::new(Expr::Literal(tv.clone())),
            low: Box::new(Expr::Literal(lo.clone())),
            high: Box::new(Expr::Literal(hi.clone())),
            negated,
        };
        if let Some(val) = FuncRegistry::get()
            .eval_constant_expr(&node)
            .filter(small_literal)
        {
            return Some(Expr::Literal(val));
        }
    }
    let (Expr::Literal(lo), Expr::Literal(hi)) = (low, high) else {
        return None;
    };
    if lo.is_null() || hi.is_null() {
        return None;
    }
    let target_ty = target.data_type(schema).ok()?;
    if !compatible_cmp_types(&target_ty, &lo.data_type())
        || !compatible_cmp_types(&target_ty, &hi.data_type())
    {
        return None;
    }
    if same_physical_expr(low, high) {
        let op = if negated {
            BinaryOp::NotEq
        } else {
            BinaryOp::Eq
        };
        return Some(binary(target.take(), op, low.clone()));
    }
    if lo.data_type() == hi.data_type()
        && lo > hi
        && total(target, schema)
        && expr_definitely_not_null(target, schema)
    {
        return Some(lit(negated));
    }
    None
}

/// Whether `expr` can safely be reordered or deduplicated within an associative/
/// commutative chain without changing short-circuit error or subquery semantics.
pub(crate) fn is_reorder_safe(expr: &Expr, schema: &Schema) -> bool {
    total(expr, schema)
        && !expr.any_expr(&mut |e| {
            matches!(
                e,
                Expr::ScalarSubquery(_)
                    | Expr::Exists { .. }
                    | Expr::InSubquery { .. }
                    | Expr::OuterColumn { .. }
                    | Expr::WindowFunction(_)
                    | Expr::Aggregate { .. }
                    | Expr::Grouping(_)
                    | Expr::Wildcard { .. }
                    | Expr::ScalarFunction {
                        func: ScalarFunc::Unnest,
                        ..
                    }
            )
        })
}

fn cmp_scalar_exact(a: &ScalarValue, b: &ScalarValue) -> Ordering {
    a.cmp(b).then_with(|| match (a, b) {
        (ScalarValue::Float32(x), ScalarValue::Float32(y)) => x.to_bits().cmp(&y.to_bits()),
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => x.to_bits().cmp(&y.to_bits()),
        (ScalarValue::Decimal128(va, pa, sa), ScalarValue::Decimal128(vb, pb, sb)) => {
            (pa, sa, va).cmp(&(pb, sb, vb))
        }
        _ => Ordering::Equal,
    })
}

fn expr_kind_rank(e: &Expr) -> u8 {
    match e {
        Expr::Column { .. } => 0,
        Expr::OuterColumn { .. } => 1,
        Expr::BinaryExpr { .. } => 2,
        Expr::UnaryExpr { .. } => 3,
        Expr::IsNull(_) => 4,
        Expr::IsNotNull(_) => 5,
        Expr::Between { .. } => 6,
        Expr::InList { .. } => 7,
        Expr::Cast { .. } => 8,
        Expr::TryCast { .. } => 9,
        Expr::Try(_) => 10,
        Expr::Case { .. } => 11,
        Expr::ScalarFunction { .. } => 12,
        Expr::Aggregate { .. } => 13,
        Expr::WindowFunction(_) => 14,
        Expr::Grouping(_) => 15,
        Expr::Alias { .. } => 16,
        Expr::ScalarSubquery(_) => 17,
        Expr::Exists { .. } => 18,
        Expr::InSubquery { .. } => 19,
        Expr::Wildcard { .. } => 20,
        Expr::Literal(_) => 21,
    }
}

fn cmp_expr_slices(a: &[Expr], b: &[Expr], index: &SchemaSlotIndex<'_>) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let ord = cmp_expr_with_index(x, y, index);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

fn cmp_opt_expr(a: Option<&Expr>, b: Option<&Expr>, index: &SchemaSlotIndex<'_>) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(x), Some(y)) => cmp_expr_with_index(x, y, index),
    }
}

/// Total, deterministic structural ordering on expressions against `schema`,
/// completely independent of process-global `ColumnId` allocation.
#[cfg(feature = "test-utils")]
pub(crate) fn cmp_expr_canonical(a: &Expr, b: &Expr, schema: &Schema) -> Ordering {
    let index = SchemaSlotIndex::new(schema);
    cmp_expr_with_index(a, b, &index)
}

#[stacksafe::stacksafe]
fn cmp_expr_with_index(a: &Expr, b: &Expr, index: &SchemaSlotIndex<'_>) -> Ordering {
    let ord = expr_kind_rank(a).cmp(&expr_kind_rank(b));
    if ord != Ordering::Equal {
        return ord;
    }
    match (a, b) {
        (
            Expr::Column {
                qualifier: qa,
                name: na,
                data_type: ta,
                ..
            },
            Expr::Column {
                qualifier: qb,
                name: nb,
                data_type: tb,
                ..
            },
        ) => {
            // Order by column identity `(name, qualifier, data_type)` before schema slot
            // so canonical expression order stays invariant across `JoinReorder` input swaps
            // and `ProjectionPruning` column drops, using slot only to break ties.
            let sa = index.unique_slot(a);
            let sb = index.unique_slot(b);
            na.cmp(nb)
                .then_with(|| qa.cmp(qb))
                .then_with(|| ta.cmp(tb))
                .then_with(|| sa.cmp(&sb))
        }
        (
            Expr::OuterColumn {
                depth: da,
                qualifier: qa,
                name: na,
                data_type: ta,
                nullable: nla,
                ..
            },
            Expr::OuterColumn {
                depth: db,
                qualifier: qb,
                name: nb,
                data_type: tb,
                nullable: nlb,
                ..
            },
        ) => (da, na, qa, ta, nla).cmp(&(db, nb, qb, tb, nlb)),
        (Expr::Literal(va), Expr::Literal(vb)) => cmp_scalar_exact(va, vb),
        (
            Expr::BinaryExpr {
                left: la,
                op: oa,
                right: ra,
                data_type: ta,
            },
            Expr::BinaryExpr {
                left: lb,
                op: ob,
                right: rb,
                data_type: tb,
            },
        ) => cmp_expr_with_index(la, lb, index)
            .then_with(|| binary_op_rank(*oa).cmp(&binary_op_rank(*ob)))
            .then_with(|| cmp_expr_with_index(ra, rb, index))
            .then_with(|| ta.cmp(tb)),
        (
            Expr::UnaryExpr {
                op: oa,
                expr: ea,
                data_type: ta,
            },
            Expr::UnaryExpr {
                op: ob,
                expr: eb,
                data_type: tb,
            },
        ) => unary_op_rank(*oa)
            .cmp(&unary_op_rank(*ob))
            .then_with(|| cmp_expr_with_index(ea, eb, index))
            .then_with(|| ta.cmp(tb)),
        (Expr::IsNull(ea), Expr::IsNull(eb))
        | (Expr::IsNotNull(ea), Expr::IsNotNull(eb))
        | (Expr::Try(ea), Expr::Try(eb)) => cmp_expr_with_index(ea, eb, index),
        (
            Expr::Between {
                expr: ea,
                low: la,
                high: ha,
                negated: na,
            },
            Expr::Between {
                expr: eb,
                low: lb,
                high: hb,
                negated: nb,
            },
        ) => na
            .cmp(nb)
            .then_with(|| cmp_expr_with_index(ea, eb, index))
            .then_with(|| cmp_expr_with_index(la, lb, index))
            .then_with(|| cmp_expr_with_index(ha, hb, index)),
        (
            Expr::InList {
                expr: ea,
                list: la,
                negated: na,
            },
            Expr::InList {
                expr: eb,
                list: lb,
                negated: nb,
            },
        ) => na
            .cmp(nb)
            .then_with(|| cmp_expr_with_index(ea, eb, index))
            .then_with(|| cmp_expr_slices(la, lb, index)),
        (
            Expr::Cast {
                expr: ea,
                data_type: ta,
            },
            Expr::Cast {
                expr: eb,
                data_type: tb,
            },
        )
        | (
            Expr::TryCast {
                expr: ea,
                data_type: ta,
            },
            Expr::TryCast {
                expr: eb,
                data_type: tb,
            },
        ) => ta.cmp(tb).then_with(|| cmp_expr_with_index(ea, eb, index)),
        (
            Expr::Case {
                operand: oa,
                when_then: wa,
                else_expr: ea,
                data_type: ta,
            },
            Expr::Case {
                operand: ob,
                when_then: wb,
                else_expr: eb,
                data_type: tb,
            },
        ) => ta
            .cmp(tb)
            .then_with(|| cmp_opt_expr(oa.as_deref(), ob.as_deref(), index))
            .then_with(|| {
                for ((w1, t1), (w2, t2)) in wa.iter().zip(wb.iter()) {
                    let ord = cmp_expr_with_index(w1, w2, index)
                        .then_with(|| cmp_expr_with_index(t1, t2, index));
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                wa.len().cmp(&wb.len())
            })
            .then_with(|| cmp_opt_expr(ea.as_deref(), eb.as_deref(), index)),
        (
            Expr::ScalarFunction {
                func: fa,
                args: aa,
                data_type: ta,
            },
            Expr::ScalarFunction {
                func: fb,
                args: ab,
                data_type: tb,
            },
        ) => fa
            .name()
            .cmp(fb.name())
            .then_with(|| ta.cmp(tb))
            .then_with(|| cmp_expr_slices(aa, ab, index)),
        (Expr::Alias { expr: ea, name: na }, Expr::Alias { expr: eb, name: nb }) => {
            na.cmp(nb).then_with(|| cmp_expr_with_index(ea, eb, index))
        }
        (Expr::Grouping(aa), Expr::Grouping(ab)) => cmp_expr_slices(aa, ab, index),
        (Expr::Wildcard { qualifier: qa }, Expr::Wildcard { qualifier: qb }) => qa.cmp(qb),
        _ => a.to_string().cmp(&b.to_string()),
    }
}

fn binary_op_rank(op: BinaryOp) -> u8 {
    match op {
        // Order equality first, then lower bounds before upper bounds so intervals
        // stay in natural `(x >= lo) AND (x <= hi)` form, then arithmetic, logical, bitwise.
        BinaryOp::Eq => 0,
        BinaryOp::NotEq => 1,
        BinaryOp::IsNotDistinctFrom => 2,
        BinaryOp::IsDistinctFrom => 3,
        BinaryOp::GtEq => 4,
        BinaryOp::Gt => 5,
        BinaryOp::LtEq => 6,
        BinaryOp::Lt => 7,
        BinaryOp::Add => 8,
        BinaryOp::Sub => 9,
        BinaryOp::Mul => 10,
        BinaryOp::Div => 11,
        BinaryOp::IntDiv => 12,
        BinaryOp::Mod => 13,
        BinaryOp::And => 14,
        BinaryOp::Or => 15,
        BinaryOp::BitAnd => 16,
        BinaryOp::BitOr => 17,
        BinaryOp::BitXor => 18,
        BinaryOp::ShiftLeft => 19,
        BinaryOp::ShiftRight => 20,
    }
}

fn unary_op_rank(op: UnaryOp) -> u8 {
    match op {
        UnaryOp::Not => 0,
        UnaryOp::Neg => 1,
        UnaryOp::BitNot => 2,
    }
}

/// Checks whether a single scalar expression satisfies every context-free
/// canonical-form invariant enforced by [`Canonicalize`], returning a diagnostic
/// reason on the first violation.
pub(crate) fn check_expr_canonical(
    expr: &Expr,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
) -> Option<String> {
    if let Some(reason) = check_expr_canonical_node(expr, schema, index, None) {
        return Some(reason);
    }
    if contains_or(expr) {
        if super::disjunction::fold_equalities(expr.clone(), schema).transformed {
            return Some(format!("unfolded OR equality chain in expression: {expr}"));
        }
        if super::predicate_pushdown::factor_predicate(expr.clone(), Some(schema)).transformed {
            return Some(format!("unfactored common conjunct in disjunction: {expr}"));
        }
    }
    None
}

#[stacksafe::stacksafe]
fn check_expr_canonical_node(
    expr: &Expr,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
    parent_logical_op: Option<BinaryOp>,
) -> Option<String> {
    match expr {
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            if flip_comparison(*op).is_some()
                && matches!(left.as_ref(), Expr::Literal(_))
                && !matches!(right.as_ref(), Expr::Literal(_))
            {
                return Some(format!(
                    "literal on LHS of comparison `{op}` (expected constant on RHS): {expr}"
                ));
            }
            if matches!(*op, BinaryOp::Add | BinaryOp::Mul)
                && is_same_numeric_type(left, right, schema)
            {
                if matches!(left.as_ref(), Expr::Literal(_))
                    && !matches!(right.as_ref(), Expr::Literal(_))
                {
                    return Some(format!(
                        "literal on LHS of commutative `{op}` (expected constant on RHS): {expr}"
                    ));
                }
                if !matches!(left.as_ref(), Expr::Literal(_))
                    && !matches!(right.as_ref(), Expr::Literal(_))
                    && is_reorder_safe(left, schema)
                    && is_reorder_safe(right, schema)
                    && cmp_expr_with_index(left, right, index) == Ordering::Greater
                {
                    return Some(format!("out-of-order commutative `{op}` operands: {expr}"));
                }
            }
            if matches!(*op, BinaryOp::And | BinaryOp::Or) {
                if matches!(right.as_ref(), Expr::BinaryExpr { op: rop, .. } if *rop == *op) {
                    return Some(format!(
                        "right-nested `{op}` chain (expected left-associative form): {expr}"
                    ));
                }
                if parent_logical_op != Some(*op) {
                    let mut terms = Vec::new();
                    flatten_logical_op(expr.clone(), *op, &mut terms);
                    let mut normalized = terms.clone();
                    if canonicalize_conjunct_list(&mut normalized, schema, index) {
                        return Some(format!(
                            "non-canonical `{op}` operand ordering or duplicate infallible term: {expr}"
                        ));
                    }
                }
                return check_expr_canonical_node(left, schema, index, Some(*op))
                    .or_else(|| check_expr_canonical_node(right, schema, index, None));
            }
            if matches!(*op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) {
                let mut left_clone = (**left).clone();
                if fold_bounded_linear_arith(&mut left_clone, *op, right, data_type, schema, None)
                    .is_some()
                {
                    return Some(format!(
                        "unfolded exact-integer identity or same-sign linear arithmetic: {expr}"
                    ));
                }
            }
            check_expr_canonical_node(left, schema, index, None)
                .or_else(|| check_expr_canonical_node(right, schema, index, None))
        }
        Expr::InList {
            expr: target,
            list,
            negated,
        } => {
            let mut target_clone = (**target).clone();
            if canonicalize_in_list(&mut target_clone, list, *negated, schema).is_some() {
                return Some(format!("non-canonical IN list (reducible): {expr}"));
            }
            let mut list_clone = list.clone();
            if normalize_literal_in_list(&mut list_clone) {
                return Some(format!("unsorted or duplicate literal IN list: {expr}"));
            }
            check_expr_canonical_node(target, schema, index, None).or_else(|| {
                list.iter()
                    .find_map(|item| check_expr_canonical_node(item, schema, index, None))
            })
        }
        Expr::Between {
            expr: target,
            low,
            high,
            negated,
        } => {
            let mut target_clone = (**target).clone();
            if canonicalize_between(&mut target_clone, low, high, *negated, schema).is_some() {
                return Some(format!("non-canonical BETWEEN (reducible): {expr}"));
            }
            check_expr_canonical_node(target, schema, index, None)
                .or_else(|| check_expr_canonical_node(low, schema, index, None))
                .or_else(|| check_expr_canonical_node(high, schema, index, None))
        }
        Expr::UnaryExpr { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::TryCast { expr: inner, .. }
        | Expr::Try(inner)
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::Alias { expr: inner, .. }
        | Expr::InSubquery { expr: inner, .. } => {
            check_expr_canonical_node(inner, schema, index, None)
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => operand
            .as_deref()
            .and_then(|op| check_expr_canonical_node(op, schema, index, None))
            .or_else(|| {
                when_then.iter().find_map(|(w, t)| {
                    check_expr_canonical_node(w, schema, index, None)
                        .or_else(|| check_expr_canonical_node(t, schema, index, None))
                })
            })
            .or_else(|| {
                else_expr
                    .as_deref()
                    .and_then(|e| check_expr_canonical_node(e, schema, index, None))
            }),
        Expr::ScalarFunction { args, .. } | Expr::Grouping(args) => args
            .iter()
            .find_map(|arg| check_expr_canonical_node(arg, schema, index, None)),
        Expr::Aggregate {
            args,
            filter,
            order_by,
            ..
        } => args
            .iter()
            .find_map(|arg| check_expr_canonical_node(arg, schema, index, None))
            .or_else(|| {
                filter
                    .as_deref()
                    .and_then(|f| check_expr_canonical_node(f, schema, index, None))
            })
            .or_else(|| {
                order_by
                    .iter()
                    .find_map(|s| check_expr_canonical_node(&s.expr, schema, index, None))
            }),
        Expr::WindowFunction(w) => w
            .args
            .iter()
            .find_map(|arg| check_expr_canonical_node(arg, schema, index, None))
            .or_else(|| {
                w.partition_by
                    .iter()
                    .find_map(|p| check_expr_canonical_node(p, schema, index, None))
            })
            .or_else(|| {
                w.order_by
                    .iter()
                    .find_map(|s| check_expr_canonical_node(&s.expr, schema, index, None))
            }),
        Expr::Column { .. }
        | Expr::OuterColumn { .. }
        | Expr::Literal(_)
        | Expr::ScalarSubquery(_)
        | Expr::Exists { .. }
        | Expr::Wildcard { .. } => None,
    }
}

/// Checks plan-level canonical invariants on a single operator node (excluding
/// child recursion, handled by [`crate::verify::verify_canonical`]), returning
/// a diagnostic reason on the first violation.
pub(crate) fn check_plan_node_canonical(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::TableScan(spec) => {
            let schema = scan_schema(spec);
            let mut normalized = spec.filters.clone();
            if canonicalize_scan_filters(&mut normalized, &schema).unwrap_or(false) {
                return Some(format!(
                    "non-canonical TableScan({}) filters: {:?}",
                    spec.table_name,
                    spec.filters
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                ));
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            if matches!(input.as_ref(), LogicalPlan::Filter { .. }) {
                return Some("stacked Filter(Filter(...)) is not canonical".to_owned());
            }
            if matches!(
                predicate,
                Expr::Literal(ScalarValue::Boolean(_) | ScalarValue::Null(_))
            ) {
                return Some(format!(
                    "Filter with literal predicate `{predicate}` is not canonical"
                ));
            }
            if is_contradictory_filter_between(predicate, &input.schema_ref()) {
                return Some(format!(
                    "Filter with contradictory BETWEEN `{predicate}` is not canonical"
                ));
            }
        }
        LogicalPlan::Limit {
            skip: 0,
            fetch: None,
            ..
        } => {
            return Some("no-op Limit(skip=0, fetch=None) is not canonical".to_owned());
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            if is_exact_identity_project(input, exprs, schema) {
                return Some("exact-schema identity Project is not canonical".to_owned());
            }
        }
        LogicalPlan::Join {
            kind: JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            condition: Some(Expr::Literal(ScalarValue::Boolean(true))),
            ..
        } => {
            return Some(
                "Inner/Cross Join with literal `true` condition is not canonical".to_owned(),
            );
        }
        _ => {}
    }

    if !matches!(
        plan,
        LogicalPlan::Limit { .. }
            | LogicalPlan::WithCtes { .. }
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::Union { .. }
            | LogicalPlan::Values { .. }
    ) {
        let schema = node_expr_schema(plan);
        let index = SchemaSlotIndex::new(&schema);
        if let Some(err) = check_plan_direct_exprs(plan, &schema, &index) {
            return Some(err);
        }
    }

    None
}

fn check_plan_direct_exprs(
    plan: &LogicalPlan,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
) -> Option<String> {
    let check = |expr: &Expr| check_expr_canonical(expr, schema, index);
    match plan {
        LogicalPlan::TableScan(spec) => spec.filters.iter().find_map(check),
        LogicalPlan::Filter { predicate, .. } => check(predicate),
        LogicalPlan::Project { exprs, .. } => exprs.iter().find_map(check),
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            ..
        } => group_exprs.iter().chain(aggr_exprs).find_map(check),
        LogicalPlan::Join {
            kind, condition, ..
        } => {
            let kind_err = match kind {
                JoinKind::Regular(_) => None,
                JoinKind::Asof(asof) => check(&asof.left_time).or_else(|| check(&asof.right_time)),
                JoinKind::MarkIn(mark_in) => {
                    check(&mark_in.left_expr).or_else(|| check(&mark_in.right_expr))
                }
            };
            kind_err.or_else(|| condition.as_ref().and_then(check))
        }
        LogicalPlan::Sort { exprs, .. } => exprs.iter().find_map(|k| check(&k.expr)),
        LogicalPlan::Window { window_exprs, .. } => window_exprs.iter().find_map(|w| {
            w.args
                .iter()
                .chain(&w.partition_by)
                .find_map(check)
                .or_else(|| w.order_by.iter().find_map(|k| check(&k.expr)))
                .or_else(|| w.filter.as_deref().and_then(check))
        }),
        LogicalPlan::Unnest {
            exprs, outer_on, ..
        } => exprs.iter().chain(outer_on).find_map(check),
        LogicalPlan::Limit { .. }
        | LogicalPlan::WithCtes { .. }
        | LogicalPlan::CteRef { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::Values { .. } => None,
    }
}
