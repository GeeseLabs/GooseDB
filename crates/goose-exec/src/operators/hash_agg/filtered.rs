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

//! Keep source row numbers through group lookup. A filtered argument can then
//! update ordinary typed accumulators without scattering CASE results into a vector.
use std::ops::Range;

use goose_ir::hash::TableMap;
use goose_vector::SelectivityVector;

use super::shifted_sum::ShiftedSum;
use super::*;
use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_on_rows;
use crate::expr_eval::filter_with;
use crate::expr_eval::simple_predicate;

pub(super) enum Argument {
    GlobalSum(Option<i128>),
    Ordinary(Option<Arc<Vector>>),
    Extended {
        selected: Option<SelectivityVector>,
        value: Value,
        extra: Option<Value>,
        order_keys: Vec<Value>,
    },
    Filtered {
        selected: SelectivityVector,
        value: Value,
        zero: Option<ScalarValue>,
    },
}
pub(super) enum Value {
    Column(Arc<Vector>),
    Literal(ScalarValue),
    Compact {
        vector: Arc<Vector>,
        offsets: Vec<usize>,
    },
}

impl Value {
    pub(super) fn scalar_at(&self, row: usize) -> ScalarValue {
        match self {
            Self::Column(v) => v.get_scalar(row),
            Self::Literal(v) => v.clone(),
            Self::Compact { vector, offsets } => vector.get_scalar(offsets[row]),
        }
    }

    pub(super) fn text_at(&self, row: usize) -> Option<&str> {
        let decoded = match self {
            Self::Column(v) => v.decoded_row(row)?,
            Self::Literal(ScalarValue::Utf8(text)) => return Some(text),
            Self::Literal(_) => return None,
            Self::Compact { vector, offsets } => vector.decoded_row(offsets[row])?,
        };
        match decoded {
            goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, row) => {
                Some(views[row].as_str(buffers))
            }
            goose_vector::DecodedRow::Constant(ScalarValue::Utf8(s)) => Some(s),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn i64_at(&self, row: usize) -> Option<Option<i64>> {
        let decoded = match self {
            Self::Column(v) => match v.decoded_row(row) {
                Some(pair) => pair,
                None => return Some(None),
            },
            Self::Literal(ScalarValue::Int64(v)) => return Some(Some(*v)),
            Self::Literal(ScalarValue::Null(_)) => return Some(None),
            Self::Literal(_) => return None,
            Self::Compact { vector, offsets } => match vector.decoded_row(offsets[row]) {
                Some(pair) => pair,
                None => return Some(None),
            },
        };
        match decoded {
            goose_vector::DecodedRow::Flat(FlatVector::Int64 { values, .. }, row) => {
                Some(Some(values[row]))
            }
            goose_vector::DecodedRow::Constant(ScalarValue::Int64(v)) => Some(Some(*v)),
            goose_vector::DecodedRow::Constant(ScalarValue::Null(_)) => Some(None),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn i32_at(&self, row: usize) -> Option<Option<i32>> {
        let decoded = match self {
            Self::Column(v) => match v.decoded_row(row) {
                Some(pair) => pair,
                None => return Some(None),
            },
            Self::Literal(ScalarValue::Int32(v)) => return Some(Some(*v)),
            Self::Literal(ScalarValue::Null(_)) => return Some(None),
            Self::Literal(_) => return None,
            Self::Compact { vector, offsets } => match vector.decoded_row(offsets[row]) {
                Some(pair) => pair,
                None => return Some(None),
            },
        };
        match decoded {
            goose_vector::DecodedRow::Flat(FlatVector::Int32 { values, .. }, row) => {
                Some(Some(values[row]))
            }
            goose_vector::DecodedRow::Constant(ScalarValue::Int32(v)) => Some(Some(*v)),
            goose_vector::DecodedRow::Constant(ScalarValue::Null(_)) => Some(None),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn exact_f64_at(&self, row: usize) -> Option<Option<f64>> {
        let decoded = match self {
            Self::Column(v) => match v.decoded_row(row) {
                Some(pair) => pair,
                None => return Some(None),
            },
            Self::Literal(ScalarValue::Float64(v)) => return Some(Some(*v)),
            Self::Literal(ScalarValue::Null(_)) => return Some(None),
            Self::Literal(_) => return None,
            Self::Compact { vector, offsets } => match vector.decoded_row(offsets[row]) {
                Some(pair) => pair,
                None => return Some(None),
            },
        };
        match decoded {
            goose_vector::DecodedRow::Flat(FlatVector::Float64 { values, .. }, row) => {
                Some(Some(values[row]))
            }
            goose_vector::DecodedRow::Constant(ScalarValue::Float64(v)) => Some(Some(*v)),
            goose_vector::DecodedRow::Constant(ScalarValue::Null(_)) => Some(None),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn float_f64_at(&self, row: usize) -> Option<Option<f64>> {
        let decoded = match self {
            Self::Column(v) => match v.decoded_row(row) {
                Some(pair) => pair,
                None => return Some(None),
            },
            Self::Literal(ScalarValue::Float64(v)) => return Some(Some(*v)),
            Self::Literal(ScalarValue::Float32(v)) => return Some(Some(f64::from(*v))),
            Self::Literal(ScalarValue::Null(_)) => return Some(None),
            Self::Literal(_) => return None,
            Self::Compact { vector, offsets } => match vector.decoded_row(offsets[row]) {
                Some(pair) => pair,
                None => return Some(None),
            },
        };
        match decoded {
            goose_vector::DecodedRow::Flat(FlatVector::Float64 { values, .. }, row) => {
                Some(Some(values[row]))
            }
            goose_vector::DecodedRow::Flat(FlatVector::Float32 { values, .. }, row) => {
                Some(Some(f64::from(values[row])))
            }
            goose_vector::DecodedRow::Constant(ScalarValue::Float64(v)) => Some(Some(*v)),
            goose_vector::DecodedRow::Constant(ScalarValue::Float32(v)) => {
                Some(Some(f64::from(*v)))
            }
            goose_vector::DecodedRow::Constant(ScalarValue::Null(_)) => Some(None),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn numeric_f64_at(&self, row: usize) -> Option<Option<f64>> {
        let decoded = match self {
            Self::Column(v) => match v.decoded_row(row) {
                Some(pair) => pair,
                None => return Some(None),
            },
            Self::Literal(ScalarValue::Null(_)) => return Some(None),
            Self::Literal(v) => return super::scalar_as_f64(v).map(Some),
            Self::Compact { vector, offsets } => match vector.decoded_row(offsets[row]) {
                Some(pair) => pair,
                None => return Some(None),
            },
        };
        match decoded {
            goose_vector::DecodedRow::Flat(FlatVector::Float64 { values, .. }, row) => {
                Some(Some(values[row]))
            }
            goose_vector::DecodedRow::Flat(FlatVector::Float32 { values, .. }, row) => {
                Some(Some(f64::from(values[row])))
            }
            goose_vector::DecodedRow::Flat(FlatVector::Int64 { values, .. }, row) => {
                Some(Some(values[row] as f64))
            }
            goose_vector::DecodedRow::Flat(FlatVector::Int32 { values, .. }, row) => {
                Some(Some(f64::from(values[row])))
            }
            goose_vector::DecodedRow::Flat(FlatVector::Int16 { values, .. }, row) => {
                Some(Some(f64::from(values[row])))
            }
            goose_vector::DecodedRow::Flat(FlatVector::Int8 { values, .. }, row) => {
                Some(Some(f64::from(values[row])))
            }
            goose_vector::DecodedRow::Flat(FlatVector::UInt64 { values, .. }, row) => {
                Some(Some(values[row] as f64))
            }
            goose_vector::DecodedRow::Flat(FlatVector::UInt32 { values, .. }, row) => {
                Some(Some(f64::from(values[row])))
            }
            goose_vector::DecodedRow::Flat(FlatVector::UInt16 { values, .. }, row) => {
                Some(Some(f64::from(values[row])))
            }
            goose_vector::DecodedRow::Flat(FlatVector::UInt8 { values, .. }, row) => {
                Some(Some(f64::from(values[row])))
            }
            goose_vector::DecodedRow::Constant(ScalarValue::Null(_)) => Some(None),
            goose_vector::DecodedRow::Constant(other) => super::scalar_as_f64(other).map(Some),
            _ => None,
        }
    }
}

fn zero(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Int32(0) | ScalarValue::Int64(0) | ScalarValue::Decimal128(0, ..) => true,
        ScalarValue::Float32(x) => *x == 0.0,
        ScalarValue::Float64(x) => *x == 0.0,
        _ => false,
    }
}

impl AggSpec {
    pub(crate) fn conditional(&self) -> Option<(&Expr, &Expr, Option<&ScalarValue>)> {
        if self.distinct
            || !matches!(
                self.func,
                AggFunc::Sum | AggFunc::Count | AggFunc::Avg | AggFunc::Min | AggFunc::Max
            )
        {
            return None;
        }
        let Expr::Case {
            operand: None,
            when_then,
            else_expr,
            ..
        } = self.arg_expr.as_ref()?
        else {
            return None;
        };
        let [(pred, val)] = when_then.as_slice() else {
            return None;
        };
        let other = match else_expr.as_deref() {
            None | Some(Expr::Literal(ScalarValue::Null(_))) => None,
            Some(Expr::Literal(v)) if self.func == AggFunc::Sum && zero(v) => Some(v),
            _ => return None,
        };
        Some((pred, val, other))
    }
}

pub(super) fn strict_selection(
    expr: &Expr,
    batch: &RowVector,
) -> exn::Result<SelectivityVector, ExecError> {
    strict_selection_with_active(expr, batch, batch.selection.as_ref())
}

fn strict_selection_with_active(
    expr: &Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, ExecError> {
    let selected = active.filter(|s| !s.is_all_selected());
    if selected.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(SelectivityVector::empty(batch.num_rows));
    }
    let rows: Vec<_> = selected
        .into_iter()
        .flat_map(|s| s.iter_selected().map(|r| r as u32))
        .collect();
    let value = if selected.is_some() {
        eval_on_rows(expr, batch, &rows)?
    } else {
        eval_expr(expr, batch)?
    };
    let FlatVector::Boolean { values, nulls, .. } = value.to_flat() else {
        return Ok(SelectivityVector::empty(batch.num_rows));
    };
    let hits = nulls.map_or_else(|| values.clone(), |valid| valid.bitwise_and(&values));
    if selected.is_none() {
        return Ok(SelectivityVector::from_bitmap(hits));
    }
    let mut mask = MutableBitmap::new_all_unset(batch.num_rows);
    for i in hits.iter_set_bits() {
        mask.set(rows[i] as usize);
    }
    Ok(SelectivityVector::from_bitmap(mask.freeze()))
}

fn compact_value(
    expr: &Expr,
    batch: &RowVector,
    selected: &SelectivityVector,
    target: &DataType,
) -> exn::Result<Value, ExecError> {
    let indices: Vec<_> = selected.iter_selected().map(|r| r as u32).collect();
    let mut vector = eval_on_rows(expr, batch, &indices)?;
    if vector.data_type() != *target {
        vector =
            Arc::new(goose_vector::cast_vector(&vector, target).map_err(ExecError::from_vector)?);
    }
    let mut offsets = vec![0; batch.num_rows];
    for (i, &r) in indices.iter().enumerate() {
        offsets[r as usize] = i;
    }
    Ok(Value::Compact { vector, offsets })
}

/// Returns `true` if `expr` cannot fail on `batch.selection` because every fallible
/// sub-expression has already succeeded and been cached on `batch.selection`.
#[stacksafe::stacksafe]
fn is_cached_infallible(expr: &Expr, batch: &RowVector, cache: &[(&Expr, Arc<Vector>)]) -> bool {
    if (expr.is_infallible() && crate::expr_compile::expr_decimal_inputs_in_contract(expr, batch))
        || cache.iter().any(|(key, _)| same_physical_expr(key, expr))
    {
        return true;
    }
    match expr {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_logical() => {
            is_cached_infallible(left, batch, cache) && is_cached_infallible(right, batch, cache)
        }
        Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => is_cached_infallible(expr, batch, cache),
        Expr::Between {
            expr, low, high, ..
        } => {
            is_cached_infallible(expr, batch, cache)
                && is_cached_infallible(low, batch, cache)
                && is_cached_infallible(high, batch, cache)
        }
        Expr::InList { expr, list, .. } => {
            is_cached_infallible(expr, batch, cache)
                && list.iter().all(|e| is_cached_infallible(e, batch, cache))
        }
        _ => false,
    }
}

fn same_physical_scalar(a: &ScalarValue, b: &ScalarValue) -> bool {
    match (a, b) {
        (ScalarValue::Float32(x), ScalarValue::Float32(y)) => x.to_bits() == y.to_bits(),
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => x.to_bits() == y.to_bits(),
        (ScalarValue::Decimal128(x, p1, s1), ScalarValue::Decimal128(y, p2, s2)) => {
            x == y && p1 == p2 && s1 == s2
        }
        (ScalarValue::Variant(x), ScalarValue::Variant(y)) => x.as_bytes() == y.as_bytes(),
        _ => a == b,
    }
}

#[stacksafe::stacksafe]
fn collect_expr_nodes<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    out.push(expr);
    expr.any_child(|child| {
        collect_expr_nodes(child, out);
        false
    });
}

fn same_physical_expr(left: &Expr, right: &Expr) -> bool {
    if left != right {
        return false;
    }
    let mut left_nodes = Vec::new();
    let mut right_nodes = Vec::new();
    collect_expr_nodes(left, &mut left_nodes);
    collect_expr_nodes(right, &mut right_nodes);
    left_nodes.len() == right_nodes.len()
        && left_nodes.into_iter().zip(right_nodes).all(|(l, r)| {
            l.get_type() == r.get_type()
                && match (l, r) {
                    (Expr::Literal(a), Expr::Literal(b)) => same_physical_scalar(a, b),
                    (
                        Expr::Column {
                            id: li,
                            qualifier: lq,
                            name: ln,
                            data_type: lt,
                        },
                        Expr::Column {
                            id: ri,
                            qualifier: rq,
                            name: rn,
                            data_type: rt,
                        },
                    ) => li == ri && lq == rq && ln == rn && lt == rt,
                    _ => true,
                }
        })
}

#[derive(Clone)]
enum CompiledPredicate {
    And(Box<Self>, Box<Self>),
    Leaf {
        program: CompiledProgram,
        use_filter: bool,
    },
}

impl CompiledPredicate {
    #[stacksafe::stacksafe]
    fn compile(expr: &Expr, schema: &Schema) -> Option<Self> {
        if let Expr::BinaryExpr {
            left,
            op: goose_ir::BinaryOp::And,
            right,
            ..
        } = expr
        {
            return Some(Self::And(
                Box::new(Self::compile(left, schema)?),
                Box::new(Self::compile(right, schema)?),
            ));
        }
        let program = ExprCompiler::compile_filter(expr, schema, None).ok()?;
        let use_filter = program.is_infallible() || simple_predicate(expr);
        Some(Self::Leaf {
            program,
            use_filter,
        })
    }

    #[stacksafe::stacksafe]
    fn is_infallible(&self) -> bool {
        match self {
            Self::And(l, r) => l.is_infallible() && r.is_infallible(),
            Self::Leaf { program, .. } => program.is_infallible(),
        }
    }

    #[stacksafe::stacksafe]
    fn is_infallible_for_batch(&self, batch: &RowVector) -> bool {
        match self {
            Self::And(l, r) => l.is_infallible_for_batch(batch) && r.is_infallible_for_batch(batch),
            Self::Leaf { program, .. } => {
                program.is_infallible() && program.matches_batch_schema(batch)
            }
        }
    }
}

#[derive(Clone)]
struct SharedOrdinarySegment {
    program: CompiledProgram,
}

fn eval_compiled_strict_selection(
    program: &CompiledProgram,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> Option<exn::Result<SelectivityVector, ExecError>> {
    let selected = active.filter(|s| !s.is_all_selected());
    if selected.is_some_and(SelectivityVector::is_empty_selection) {
        return Some(Ok(SelectivityVector::empty(batch.num_rows)));
    }
    let rows: Vec<u32> = selected
        .into_iter()
        .flat_map(|s| s.iter_selected().map(|r| r as u32))
        .collect();
    let value = if selected.is_some() {
        match program.try_eval_one_on_rows_trusted(batch, &rows)? {
            Ok(v) => v,
            Err(err) => return Some(Err(err)),
        }
    } else {
        match program.try_eval_one_trusted(batch, None)? {
            Ok(v) => v,
            Err(err) => return Some(Err(err)),
        }
    };
    let hits = goose_vector::select_boolean(&value, true, None)
        .unwrap_or_else(|_| SelectivityVector::empty(value.len()));
    if selected.is_some() {
        let mut out = MutableBitmap::new_all_unset(batch.num_rows);
        for hit in hits.iter_selected() {
            out.set(rows[hit] as usize);
        }
        Some(Ok(SelectivityVector::from_bitmap(out.freeze())))
    } else {
        Some(Ok(hits))
    }
}

struct PredicateEvalCtx<'a, 'b> {
    batch: &'b RowVector,
    masks: &'b mut Vec<(&'a Expr, SelectivityVector)>,
    cache: &'b mut Vec<(&'a Expr, Arc<Vector>)>,
    specs: &'a [AggSpec],
    earlier: &'b [Argument],
}

/// The cache contains masks on the original active domain. A fallible right
/// conjunct still evaluates only on rows selected by its left conjunct.
#[stacksafe::stacksafe]
fn predicate_mask<'a>(
    expr: &'a Expr,
    active: Option<&SelectivityVector>,
    ctx: &mut PredicateEvalCtx<'a, '_>,
    compiled: Option<&CompiledPredicate>,
) -> exn::Result<SelectivityVector, ExecError> {
    let same_mask = match (active, ctx.batch.selection.as_ref()) {
        (None, None) => true,
        (Some(a), Some(b)) => std::ptr::eq(a, b),
        _ => false,
    };
    if same_mask
        && let Some((_, mask)) = ctx
            .masks
            .iter()
            .find(|(key, _)| same_physical_expr(key, expr))
    {
        return Ok(mask.clone());
    }
    if let Expr::BinaryExpr {
        left,
        op: goose_ir::BinaryOp::And,
        right,
        ..
    } = expr
    {
        let (cl, cr) = match compiled {
            Some(CompiledPredicate::And(l, r)) => (Some(l.as_ref()), Some(r.as_ref())),
            _ => (None, None),
        };
        let left_mask = predicate_mask(left, active, ctx, cl)?;
        let mask = if left_mask.active_count() == 0 {
            left_mask
        } else if same_mask
            && (is_cached_infallible(right, ctx.batch, ctx.cache)
                || cr.is_some_and(|c| c.is_infallible_for_batch(ctx.batch)))
        {
            left_mask.intersect(&predicate_mask(right, active, ctx, cr)?)
        } else {
            predicate_mask(right, Some(&left_mask), ctx, cr)?
        };
        if same_mask {
            ctx.masks.push((expr, mask.clone()));
        }
        return Ok(mask);
    }
    if let Some(CompiledPredicate::Leaf {
        program,
        use_filter,
    }) = compiled
    {
        // A narrowed right-hand conjunct (`!same_mask`) matches `filter_with`
        // short-circuit semantics, while a standalone/left non-simple fallible
        // predicate keeps strict 3VL evaluation semantics.
        let evaluated = if *use_filter || !same_mask {
            program.try_eval_filter_trusted(ctx.batch, active)
        } else {
            eval_compiled_strict_selection(program, ctx.batch, active)
        };
        if let Some(result) = evaluated {
            let mask = result?;
            if same_mask {
                ctx.masks.push((expr, mask.clone()));
            }
            return Ok(mask);
        }
    }
    let mask = if !same_mask || simple_predicate(expr) {
        let mut evaluate = |e: &'a Expr, cur_active: Option<&SelectivityVector>| {
            eval_cached_arg(e, ctx.batch, cur_active, ctx.cache, ctx.specs, ctx.earlier)
        };
        filter_with(expr, ctx.batch, active, &mut evaluate)?
    } else {
        strict_selection_with_active(expr, ctx.batch, active)?
    };
    if same_mask {
        ctx.masks.push((expr, mask.clone()));
    }
    Ok(mask)
}

fn eval_cached_arg<'a>(
    e: &'a Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
    cache: &mut Vec<(&'a Expr, Arc<Vector>)>,
    specs: &'a [AggSpec],
    earlier: &[Argument],
) -> exn::Result<Arc<Vector>, ExecError> {
    if let Some((_, value)) = cache.iter().find(|(key, _)| same_physical_expr(key, e)) {
        return Ok(Arc::clone(value));
    }
    let same_mask = match (active, batch.selection.as_ref()) {
        (None, None) => true,
        (Some(a), Some(b)) => std::ptr::eq(a, b),
        _ => false,
    };
    if !same_mask
        && (!e.is_infallible() || !crate::expr_compile::expr_decimal_inputs_in_contract(e, batch))
    {
        return crate::expr_eval::eval_expr_with_active(e, batch, active);
    }
    if matches!(e, Expr::BinaryExpr { .. }) {
        for (spec, arg) in specs.iter().zip(earlier) {
            if let (Some(previous), Argument::Ordinary(Some(v))) = (&spec.arg_expr, arg)
                && crate::expr_eval::same_fixed_point_operand(previous, e)
            {
                return Ok(Arc::clone(v));
            }
        }
    }
    let value = crate::expr_eval::eval_expr_with_active(e, batch, batch.selection.as_ref())?;
    let value = if matches!(value.as_ref(), Vector::Dictionary(_)) {
        Arc::new(Vector::Flat(value.to_flat()))
    } else {
        value
    };
    cache.push((e, Arc::clone(&value)));
    Ok(value)
}

#[derive(Clone)]
enum Program {
    ShiftedSum(ShiftedSum),
    // Reuse the finished vector of a previous unfiltered aggregate in this batch.
    Binary {
        left: Option<usize>,
        right: Option<usize>,
    },
}

#[derive(Clone)]
pub(super) struct PreparedArguments {
    source: std::sync::Weak<Vec<AggSpec>>,
    programs: Vec<Option<Program>>,
    compiled_filters: Vec<Option<CompiledPredicate>>,
    compiled_ordinary_segments: Vec<SharedOrdinarySegment>,
    compiled_ordinary_slot: Vec<Option<(usize, usize)>>,
    compiled_ordinary_fallible: Vec<Option<CompiledProgram>>,
    fused_decimal: Option<super::fused_decimal::FusedDecimalPlan>,
}

impl PreparedArguments {
    pub(super) fn fused_decimal_plan(
        &self,
        specs: &Arc<Vec<AggSpec>>,
    ) -> Option<&super::fused_decimal::FusedDecimalPlan> {
        (self.source.as_ptr() == Arc::as_ptr(specs))
            .then_some(self.fused_decimal.as_ref())
            .flatten()
    }

    pub(super) fn compile(specs: &Arc<Vec<AggSpec>>, global: bool) -> Option<Self> {
        Self::compile_with_schema(specs, global, None)
    }

    pub(super) fn compile_with_schema(
        specs: &Arc<Vec<AggSpec>>,
        global: bool,
        input_schema: Option<&Schema>,
    ) -> Option<Self> {
        let mut completed = TableMap::<&Expr, usize>::default();
        let programs: Vec<_> = specs
            .iter()
            .enumerate()
            .map(|(index, spec)| {
                if spec.filter_expr.is_some() || spec.func.is_extended() {
                    return None;
                }
                if global && let Some(sum) = ShiftedSum::compile(spec) {
                    // A subtotal cannot be reused as a materialized binary operand.
                    return Some(Program::ShiftedSum(sum));
                }
                let expr = spec.arg_expr.as_ref()?;
                let Expr::BinaryExpr {
                    op, left, right, ..
                } = expr
                else {
                    return None;
                };
                if !op.is_arithmetic() {
                    return None;
                }
                // Logical expression equality ignores some binding metadata. Check exact
                // operand identity before reusing the candidate found by the hash table.
                let previous = |child: &Expr| {
                    let (prior, index) = completed.get_key_value(child)?;
                    crate::expr_eval::same_fixed_point_operand(prior, child).then_some(*index)
                };
                let (left, right) = (previous(left), previous(right));
                if index + 1 < specs.len() {
                    completed.insert(expr, index);
                }
                (left.is_some() || right.is_some()).then_some(Program::Binary { left, right })
            })
            .collect();
        let fused_decimal =
            super::fused_decimal::FusedDecimalPlan::compile_with_schema(specs, input_schema);
        let mut compiled_filters = Vec::new();
        let mut compiled_ordinary_fallible = Vec::new();
        let mut compiled_ordinary_segments = Vec::new();
        let mut compiled_ordinary_slot = vec![None; specs.len()];
        if let Some(schema) = input_schema {
            let mut pending_exprs: Vec<Expr> = Vec::new();
            let mut pending_indices: Vec<usize> = Vec::new();
            let flush_segment =
                |pending_exprs: &mut Vec<Expr>,
                 pending_indices: &mut Vec<usize>,
                 segments: &mut Vec<SharedOrdinarySegment>,
                 slots: &mut [Option<(usize, usize)>]| {
                    if pending_exprs.is_empty() {
                        return;
                    }
                    if let Ok(program) = ExprCompiler::compile(pending_exprs, schema, None) {
                        let seg_idx = segments.len();
                        for (out_idx, &spec_idx) in pending_indices.iter().enumerate() {
                            slots[spec_idx] = Some((seg_idx, out_idx));
                        }
                        segments.push(SharedOrdinarySegment { program });
                    }
                    pending_exprs.clear();
                    pending_indices.clear();
                };
            for (index, spec) in specs.iter().enumerate() {
                let predicate = spec
                    .filter_expr
                    .as_ref()
                    .or_else(|| spec.conditional().map(|c| c.0));
                let compiled_pred = predicate.and_then(|p| CompiledPredicate::compile(p, schema));
                let pred_fallible = predicate.is_some()
                    && compiled_pred.as_ref().is_none_or(|c| !c.is_infallible());
                compiled_filters.push(compiled_pred);
                let ordinary = spec.arg_expr.as_ref().filter(|expr| {
                    predicate.is_none()
                        && !spec.func.is_extended()
                        && !matches!(programs[index], Some(Program::ShiftedSum(_)))
                        && (spec.distinct
                            || !spec.order_by.is_empty()
                            || !matches!(expr, Expr::Column { .. }))
                });
                let conditional_fallible = spec.conditional().is_some_and(|(_, val, _)| {
                    pred_fallible || !goose_function::expr_is_infallible(val, Some(schema))
                });
                let filter_arg_fallible = spec.filter_expr.is_some()
                    && (pred_fallible
                        || spec
                            .arg_expr
                            .as_ref()
                            .is_some_and(|e| !goose_function::expr_is_infallible(e, Some(schema))));
                // Flush before any spec that may itself fail so later shared segments
                // never execute ahead of an earlier spec's error (even under out-of-contract
                // decimal inputs). Preserve `Program::Binary` for fallible arithmetic so
                // chained specs reuse earlier materialized operands and fused decimal products.
                let mut barrier = filter_arg_fallible
                    || conditional_fallible
                    || spec.func.is_extended()
                    || (programs[index].is_some()
                        && spec
                            .arg_expr
                            .as_ref()
                            .is_some_and(|e| !goose_function::expr_is_infallible(e, Some(schema))));
                let fallible_prog = match ordinary {
                    Some(expr) => match ExprCompiler::compile_one(expr, schema, None) {
                        Ok(program) if program.is_infallible() && !barrier => {
                            pending_indices.push(index);
                            pending_exprs.push(expr.clone());
                            None
                        }
                        Ok(program) if program.is_infallible() => {
                            flush_segment(
                                &mut pending_exprs,
                                &mut pending_indices,
                                &mut compiled_ordinary_segments,
                                &mut compiled_ordinary_slot,
                            );
                            pending_indices.push(index);
                            pending_exprs.push(expr.clone());
                            None
                        }
                        Ok(program) => {
                            barrier = true;
                            programs[index].is_none().then_some(program)
                        }
                        Err(_) => {
                            barrier = true;
                            None
                        }
                    },
                    None => None,
                };
                if barrier {
                    flush_segment(
                        &mut pending_exprs,
                        &mut pending_indices,
                        &mut compiled_ordinary_segments,
                        &mut compiled_ordinary_slot,
                    );
                }
                compiled_ordinary_fallible.push(fallible_prog);
            }
            flush_segment(
                &mut pending_exprs,
                &mut pending_indices,
                &mut compiled_ordinary_segments,
                &mut compiled_ordinary_slot,
            );
        }
        (programs.iter().any(Option::is_some)
            || fused_decimal.is_some()
            || compiled_filters.iter().any(Option::is_some)
            || !compiled_ordinary_segments.is_empty()
            || compiled_ordinary_fallible.iter().any(Option::is_some))
        .then(|| Self {
            source: Arc::downgrade(specs),
            programs,
            compiled_filters,
            compiled_ordinary_segments,
            compiled_ordinary_slot,
            compiled_ordinary_fallible,
            fused_decimal,
        })
    }
}

pub(super) fn arguments_for_execution(
    specs: &Arc<Vec<AggSpec>>,
    batch: &RowVector,
    prepared: Option<&PreparedArguments>,
    allow_narrow_decimal: bool,
) -> exn::Result<Vec<Argument>, ExecError> {
    // Rebinding for external aggregation replaces the argument list. Arc::make_mut
    // dissociates this weak reference even when there is only one strong owner.
    let prepared = prepared.filter(|p| p.source.as_ptr() == Arc::as_ptr(specs));
    arguments_with_programs(specs, batch, prepared, allow_narrow_decimal)
}

pub(super) fn arguments(
    specs: &[AggSpec],
    batch: &RowVector,
) -> exn::Result<Vec<Argument>, ExecError> {
    arguments_with_programs(specs, batch, None, true)
}

fn arguments_with_programs<'a>(
    specs: &'a [AggSpec],
    batch: &RowVector,
    prepared: Option<&PreparedArguments>,
    allow_narrow_decimal: bool,
) -> exn::Result<Vec<Argument>, ExecError> {
    let segment_count = prepared.map_or(0, |p| p.compiled_ordinary_segments.len());
    let mut segment_values: Vec<Option<Option<Vec<Arc<Vector>>>>> = vec![None; segment_count];
    let mut subtotals = TableMap::default();
    let mut masks = Vec::new();
    let mut cache: Vec<(&Expr, Arc<Vector>)> = Vec::new();
    let mut build = |index: usize,
                     spec: &'a AggSpec,
                     earlier: &[Argument]|
     -> exn::Result<Argument, ExecError> {
        let filter = prepared.and_then(|p| p.compiled_filters.get(index)?.as_ref());
        let selected = spec
            .filter_expr
            .as_ref()
            .map(|pred| {
                let mut ctx = PredicateEvalCtx {
                    batch,
                    masks: &mut masks,
                    cache: &mut cache,
                    specs,
                    earlier,
                };
                predicate_mask(pred, batch.selection.as_ref(), &mut ctx, filter)
            })
            .transpose()?;
        // DISTINCT extended aggregates deduplicate the argument tuple, so they need the
        // extra argument and sort keys as well.
        let extended = spec.func.is_extended() && !spec.has_int_centered_stddev_state();
        if extended || selected.is_some() {
            let value = |expr: Option<&Expr>, dt: &DataType| match (expr, &selected) {
                (None, _) => Ok(Value::Literal(ScalarValue::Int64(1))),
                (Some(_), Some(mask)) if mask.active_count() == 0 => {
                    Ok(Value::Literal(ScalarValue::Null(dt.clone())))
                }
                (Some(Expr::Literal(v)), _) => Ok(Value::Literal(v.clone())),
                (Some(expr), Some(mask)) => compact_value(expr, batch, mask, dt),
                (Some(expr), None) => {
                    crate::expr_eval::eval_expr_with_active(expr, batch, batch.selection.as_ref())
                        .map(Value::Column)
                }
            };
            let arg = value(spec.arg_expr.as_ref(), &spec.input_type)?;
            if extended {
                let extra = spec
                    .extra_arg
                    .as_ref()
                    .map(|expr| value(Some(expr), &spec.extra_type))
                    .transpose()?;
                let order_keys = if matches!(spec.func, AggFunc::Mode | AggFunc::PercentileDisc)
                    && spec.order_by.len() == 1
                {
                    Vec::new()
                } else {
                    spec.ordering()
                        .iter()
                        .map(|s| value(Some(&s.expr), &s.expr.get_type()))
                        .collect::<exn::Result<_, ExecError>>()?
                };
                return Ok(Argument::Extended {
                    order_keys,
                    selected,
                    value: arg,
                    extra,
                });
            }
            return Ok(Argument::Filtered {
                selected: selected.unwrap(),
                value: arg,
                zero: None,
            });
        }

        if let Some((pred, expr, other)) = spec.conditional() {
            // A speculative comparison may fail on an inactive row. The ordinary CASE
            // evaluator retries strictly on the active subset and retains its diagnostics.
            let selection = {
                let mut ctx = PredicateEvalCtx {
                    batch,
                    masks: &mut masks,
                    cache: &mut cache,
                    specs,
                    earlier,
                };
                predicate_mask(pred, batch.selection.as_ref(), &mut ctx, filter)
            };
            if let Ok(selected) = selection {
                let hits = selected.active_count();
                let zero = other
                    .filter(|_| hits < batch.active_rows())
                    .map(|v| v.cast_to(&spec.input_type))
                    .transpose()
                    .map_err(ExecError::from)?;
                let value = if hits == 0 {
                    Value::Literal(ScalarValue::Null(spec.input_type.clone()))
                } else if let Expr::Literal(v) = expr {
                    Value::Literal(v.cast_to(&spec.input_type).map_err(ExecError::from)?)
                } else {
                    let reusable = simple_predicate(expr)
                        && expr.data_type(&batch.schema).map_err(ExecError::from)?
                            == spec.input_type;
                    match reusable
                        .then(|| {
                            eval_cached_arg(
                                expr,
                                batch,
                                batch.selection.as_ref(),
                                &mut cache,
                                specs,
                                earlier,
                            )
                        })
                        .transpose()
                    {
                        Ok(Some(v)) => Value::Column(v),
                        _ => compact_value(expr, batch, &selected, &spec.input_type)?,
                    }
                };
                return Ok(Argument::Filtered {
                    selected,
                    value,
                    zero,
                });
            }
        }
        if let Some(expr @ Expr::BinaryExpr { .. }) = &spec.arg_expr
            && let Some((_, value)) = cache
                .iter()
                .find(|(key, _)| crate::expr_eval::same_fixed_point_operand(key, expr))
        {
            return Ok(Argument::Ordinary(Some(Arc::clone(value))));
        }
        if let Some((seg_idx, out_idx)) =
            prepared.and_then(|p| p.compiled_ordinary_slot.get(index).copied().flatten())
        {
            let cached = &mut segment_values[seg_idx];
            let values = match cached {
                Some(v) => v.as_ref(),
                None => {
                    let seg = &prepared
                        .expect("segment prepared")
                        .compiled_ordinary_segments[seg_idx];
                    let computed = match seg.program.try_eval_trusted(batch) {
                        Some(res) => Some(res?),
                        None => None,
                    };
                    cached.insert(computed).as_ref()
                }
            };
            if let Some(values) = values {
                return Ok(Argument::Ordinary(Some(Arc::clone(&values[out_idx]))));
            }
        }
        if let Some(result) = prepared
            .and_then(|p| p.compiled_ordinary_fallible.get(index)?.as_ref())
            .and_then(|program| program.try_eval_one_trusted(batch, batch.selection.as_ref()))
        {
            return Ok(Argument::Ordinary(Some(result?)));
        }
        match prepared.and_then(|p| p.programs[index].as_ref()) {
            Some(Program::ShiftedSum(sum)) => {
                if let Some(value) = sum.evaluate(batch, &mut subtotals) {
                    return Ok(Argument::GlobalSum(value));
                }
            }
            Some(Program::Binary { left, right }) => {
                let Some(Expr::BinaryExpr {
                    op,
                    left: l,
                    right: r,
                    data_type,
                }) = spec.arg_expr.as_ref()
                else {
                    unreachable!()
                };
                if *op == goose_ir::BinaryOp::Mul && matches!(data_type, DataType::Decimal(..)) {
                    let previous = |index: Option<usize>| match earlier.get(index?)? {
                        Argument::Ordinary(Some(v)) => Some(v.as_ref()),
                        _ => None,
                    };
                    if let Some(v) = crate::expr_eval::adjusted_decimal_product(
                        [l, r],
                        [previous(*left), previous(*right)],
                        data_type,
                        batch,
                        batch.selection.as_ref(),
                    ) {
                        return Ok(Argument::Ordinary(Some(Arc::new(v))));
                    }
                }
                let load = |index: Option<usize>, expr: &Expr| match index {
                    None => eval_expr(expr, batch),
                    Some(index) => match &earlier[index] {
                        Argument::Ordinary(Some(v)) => Ok(Arc::clone(v)),
                        _ => unreachable!("shared unfiltered arithmetic argument"),
                    },
                };
                let (l, r) = (load(*left, l)?, load(*right, r)?);
                let result = goose_function::FuncRegistry::get()
                    .eval_binary(*op, &l, &r, batch.selection.as_ref(), data_type)
                    .map_err(ExecError::from_function)?;
                return Ok(Argument::Ordinary(Some(Arc::new(result))));
            }
            None => {}
        }
        if !spec.distinct
            && spec.order_by.is_empty()
            && let Some(Expr::Column {
                id,
                qualifier,
                name,
                ..
            }) = spec.arg_expr.as_ref()
            && matches!(
                spec.func,
                AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max | AggFunc::Count
            )
            && let Some(idx) = batch.schema.resolve_column(*id, qualifier.as_deref(), name)
        {
            let schema_dt = &batch.schema.field(idx).data_type;
            let col_vec = &batch.columns[idx];
            let is_narrow_dec = matches!(schema_dt, DataType::Decimal(1..=18, _))
                && col_vec.data_type() == DataType::Int64;
            let passthrough_ok = !is_narrow_dec
                || (allow_narrow_decimal
                    && (spec.func == AggFunc::Count
                        || (super::numeric::NumericAcc::new(spec).is_some()
                            && spec.input_type == *schema_dt)));
            if passthrough_ok {
                return Ok(Argument::Ordinary(Some(Arc::clone(col_vec))));
            }
        }
        Ok(Argument::Ordinary(
            spec.arg_expr
                .as_ref()
                .map(|e| eval_expr(e, batch))
                .transpose()?,
        ))
    };
    let mut arguments = Vec::with_capacity(specs.len());
    for (index, spec) in specs.iter().enumerate() {
        arguments.push(build(index, spec, &arguments)?);
    }
    Ok(arguments)
}

/// Candidates only. The vectors must still be identical when both arguments have
/// been evaluated on this batch, including after spill rebinding.
pub(super) fn decimal_pairs(specs: &[AggSpec]) -> Vec<(usize, usize)> {
    if !specs.iter().any(|s| s.func == AggFunc::Avg)
        || !specs.iter().any(|s| s.func == AggFunc::Sum)
    {
        return Vec::new();
    }
    let mut pending = TableMap::<&Expr, usize>::default();
    let mut pairs = Vec::new();
    for (i, spec) in specs.iter().enumerate() {
        if !matches!(spec.func, AggFunc::Sum | AggFunc::Avg)
            || !matches!(spec.input_type, DataType::Decimal(1..=18, _))
            || spec.distinct
            || spec.filter_expr.is_some()
            || !spec.order_by.is_empty()
        {
            continue;
        }
        let Some(column @ Expr::Column { .. }) = &spec.arg_expr else {
            continue;
        };
        if let Some(j) = pending
            .get(column)
            .copied()
            .filter(|&j| specs[j].func != spec.func && specs[j].input_type == spec.input_type)
        {
            pending.remove(column);
            pairs.push(if spec.func == AggFunc::Sum {
                (i, j)
            } else {
                (j, i)
            });
        } else {
            pending.insert(column, i);
        }
    }
    pairs
}

fn update_decimal_pairs(
    accs: &mut ColumnarAccs,
    gids: &[u32],
    rows: &[usize],
    args: &[Argument],
) -> (Vec<bool>, Option<numeric::DecimalGroupCounts>) {
    let mut handled = Vec::new();
    let mut group_counts = None;
    for &(sum, avg) in &accs.decimal_pairs {
        let (Argument::Ordinary(Some(a)), Argument::Ordinary(Some(b))) = (&args[sum], &args[avg])
        else {
            continue;
        };
        if !Arc::ptr_eq(a, b) {
            continue;
        }
        let Vector::Flat(flat) = a.as_ref() else {
            continue;
        };
        let Ok([TypedAccCol::Numeric(sum_col), TypedAccCol::Numeric(avg_col)]) =
            accs.cols.get_disjoint_mut([sum, avg])
        else {
            continue;
        };
        if let Some(counts) = sum_col.update_decimal_pair(avg_col, flat, gids, rows) {
            // With no NULLs, this argument counted every selected group ID.
            if group_counts.is_none() && flat.nulls().is_none() {
                group_counts = Some(counts);
            }
            if handled.is_empty() {
                handled.resize(args.len(), false);
            }
            handled[sum] = true;
            handled[avg] = true;
        }
    }
    (handled, group_counts)
}

// Argument evaluation has completed, including any errors in later rows.
// With no grouping keys a decisive value applies to all remaining input.
fn update_global_value(
    state: &mut extended::ExtendedAgg,
    func: AggFunc,
    value: &Value,
    selected: Option<&SelectivityVector>,
    n: usize,
    rows: &[usize],
) {
    if state.is_decided() {
        return;
    }
    if rows.is_empty()
        && selected.is_none()
        && func != AggFunc::AnyValue
        && let Value::Column(column) = value
        && let Vector::Flat(FlatVector::Boolean { values, nulls, len }) = column.as_ref()
        && *len == n
    {
        if let Some(result) = reduce_bools(values, nulls.as_ref(), func == AggFunc::BoolAnd) {
            state.add(&ScalarValue::Boolean(result), None);
        }
        return;
    }
    for i in 0..n {
        let row = if rows.is_empty() { i } else { rows[i] };
        if selected.is_none_or(|mask| mask.is_selected(row)) {
            state.add(&value.scalar_at(row), None);
            if state.is_decided() {
                break;
            }
        }
    }
}

/// Reduce a whole boolean column without materializing a scalar per row.
/// A word with no valid lanes contributes nothing, including at the tail.
fn reduce_bools(values: &Bitmap, nulls: Option<&Bitmap>, and: bool) -> Option<bool> {
    let Some(valid) = nulls else {
        return (!values.is_empty()).then(|| {
            if and {
                values.all_set()
            } else {
                values.any_set()
            }
        });
    };
    let mut seen = false;
    for word in 0..valid.num_words() {
        let mask = valid.get_word(word);
        seen |= mask != 0;
        let bits = values.get_word(word);
        let decisive = if and { !bits } else { bits };
        if decisive & mask != 0 {
            return Some(!and);
        }
    }
    seen.then_some(and)
}

/// Work done by ARG_MIN / ARG_MAX updates on the current thread. Tests read
/// these counts to check that losing rows never materialize scalars.
#[cfg(test)]
pub(super) mod arg_stats {
    use std::cell::Cell;

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(in crate::operators::hash_agg) struct ArgStats {
        /// Candidate rows ranked by borrowed typed ordering keys.
        pub ranked_rows: u64,
        /// Batch scans of an ordering key.
        pub scans: u64,
        /// Accumulators that reused another accumulator's batch scan.
        pub shared_scans: u64,
        /// Group states replaced by a strictly better row.
        pub updates: u64,
        /// `Value::scalar_at` calls while updating ARG_MIN / ARG_MAX.
        pub scalar_at: u64,
        /// Ordering keys materialized as scalars.
        pub key_scalars: u64,
        /// Probe steps spent mapping group IDs to window-local groups.
        pub probes: u64,
        /// Windows whose colliding group IDs fell back to row-at-a-time updates.
        pub probe_fallbacks: u64,
        /// Candidate rows offered to their group's state one at a time.
        pub unranked_rows: u64,
        /// The most ranking scratch one batch update allocated, in bytes.
        pub scratch_bytes: u64,
    }

    thread_local! {
        static STATS: Cell<ArgStats> = Cell::new(ArgStats::default());
    }

    pub(in crate::operators::hash_agg) fn record(update: impl FnOnce(&mut ArgStats)) {
        STATS.with(|stats| {
            let mut next = stats.get();
            update(&mut next);
            stats.set(next);
        });
    }

    pub(in crate::operators::hash_agg) fn take() -> ArgStats {
        STATS.with(Cell::take)
    }
}

/// Rows ranked per window. Every ARG_MIN / ARG_MAX scratch buffer holds at most
/// one entry per window row, so the scratch has a fixed bound for any batch size
/// and any number of groups. Callers reserve [`arg_scratch_bytes`] for it.
pub(super) const ARG_WINDOW: usize = 1024;

/// Probe steps a window may spend mapping its group IDs before it falls back
/// to row-at-a-time updates. Half-full linear probing averages under two steps.
pub(super) const ARG_PROBE_BUDGET: usize = 8;

/// Whether [`update_with`] ranks `spec` with typed keys when it may allocate
/// ranking scratch.
fn ranks(spec: &AggSpec) -> bool {
    matches!(spec.func, AggFunc::ArgMin | AggFunc::ArgMax) && !spec.distinct
}

/// The bytes [`update_with`] allocates to rank the ARG_MIN / ARG_MAX
/// accumulators among `specs` over `rows` input rows: one entry per ranked
/// accumulator, plus the window buffers of [`BatchGroups`] and one winner per
/// window row when `grouped`. A global aggregate keeps its single winner on the
/// stack. Callers that cannot reserve these bytes pass `rank_args = false`,
/// which updates the same accumulators row at a time without any scratch.
pub(super) fn arg_scratch_bytes(specs: &[AggSpec], rows: usize, grouped: bool) -> usize {
    let count = specs.iter().filter(|s| ranks(s)).count();
    if count == 0 || rows == 0 {
        return 0;
    }
    let inputs = count * size_of::<ArgInput<'static>>();
    if !grouped {
        return inputs;
    }
    let window = rows.min(ARG_WINDOW);
    inputs + BatchGroups::bytes(window) + window * size_of::<Option<(usize, usize)>>()
}

/// Input positions of one batch and the table group of each.
#[derive(Clone, Copy)]
struct BatchRows<'a> {
    n: usize,
    gids: Option<&'a [u32]>,
    rows: &'a [usize],
}

impl BatchRows<'_> {
    fn row(&self, position: usize) -> usize {
        if self.rows.is_empty() {
            position
        } else {
            self.rows[position]
        }
    }

    fn group(&self, position: usize) -> usize {
        self.gids.map_or(0, |gids| gids[position] as usize)
    }
}

/// Dense window-local indexes of the groups one window touches. The buffers
/// are sized once per batch for its largest window and reused by every window.
struct BatchGroups {
    /// Open-addressing slots holding window-local groups; u32::MAX when empty.
    probe: Vec<u32>,
    /// Window-local group of each window position.
    local: Vec<u32>,
    /// Table group of each window-local group, unless indexed directly.
    groups: Vec<u32>,
    /// A table with no more groups than the window indexes them directly.
    direct: bool,
    /// The number of window-local groups.
    width: usize,
}

impl BatchGroups {
    /// Probe slots for a window of `rows` rows, at load factor <= 1/2.
    fn slots(rows: usize) -> usize {
        (rows * 2).next_power_of_two().max(2)
    }

    /// The bytes [`Self::with_window`] allocates.
    fn bytes(window: usize) -> usize {
        (Self::slots(window) + 2 * window) * size_of::<u32>()
    }

    fn with_window(window: usize) -> Self {
        Self {
            probe: Vec::with_capacity(Self::slots(window)),
            local: Vec::with_capacity(window),
            groups: Vec::with_capacity(window),
            direct: true,
            width: 0,
        }
    }

    #[cfg(test)]
    fn allocated(&self) -> usize {
        (self.probe.capacity() + self.local.capacity() + self.groups.capacity()) * size_of::<u32>()
    }

    /// The table group of window-local group `local`.
    fn group(&self, local: usize) -> usize {
        if self.direct {
            local
        } else {
            self.groups[local] as usize
        }
    }

    /// Maps the group IDs of one window in first-seen order. Returns false
    /// when colliding IDs exhaust the probe budget.
    fn map(&mut self, gids: &[u32], table_groups: usize) -> bool {
        self.local.clear();
        self.direct = table_groups <= gids.len();
        if self.direct {
            self.local.extend_from_slice(gids);
            self.width = table_groups;
            return true;
        }
        let slots = Self::slots(gids.len());
        let bits = slots.trailing_zeros();
        self.probe.clear();
        self.probe.resize(slots, u32::MAX);
        self.groups.clear();
        let budget = gids.len() * ARG_PROBE_BUDGET;
        let mut spent = 0;
        for &gid in gids {
            let hash = u64::from(gid).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut at = (hash >> (64 - bits)) as usize;
            loop {
                if spent == budget {
                    #[cfg(test)]
                    arg_stats::record(|s| s.probes += spent as u64);
                    return false;
                }
                spent += 1;
                match self.probe[at] {
                    u32::MAX => {
                        let index = self.groups.len() as u32;
                        self.probe[at] = index;
                        self.local.push(index);
                        self.groups.push(gid);
                        break;
                    }
                    index if self.groups[index as usize] == gid => {
                        self.local.push(index);
                        break;
                    }
                    _ => at = (at + 1) & (slots - 1),
                }
            }
        }
        #[cfg(test)]
        arg_stats::record(|s| s.probes += spent as u64);
        self.width = self.groups.len();
        true
    }
}

/// The rows of one window whose payload and ordering key are both non-NULL.
struct Candidates<'a> {
    batch: BatchRows<'a>,
    window: std::ops::Range<usize>,
    selected: Option<&'a SelectivityVector>,
    /// A NULL literal payload or ordering key admits no row.
    none: bool,
    payload_nulls: Option<(&'a Vector, Option<&'a [usize]>)>,
    /// None for a literal key; otherwise the key vector and compacted offsets.
    order: Option<(&'a Vector, Option<&'a [usize]>)>,
    flat_valid: Option<Option<&'a Bitmap>>,
}

impl<'a> Candidates<'a> {
    fn new(input: &ArgInput<'a>, batch: BatchRows<'a>, window: std::ops::Range<usize>) -> Self {
        let source = |value: &'a Value| match value {
            Value::Literal(_) => None,
            Value::Column(v) => Some((v.as_ref(), None)),
            Value::Compact { vector, offsets } => Some((vector.as_ref(), Some(offsets.as_slice()))),
        };
        let literal_null = |value: &Value| matches!(value, Value::Literal(v) if v.is_null());
        let order = source(input.order);
        Self {
            batch,
            window,
            selected: input.selected,
            none: literal_null(input.value) || literal_null(input.order),
            payload_nulls: source(input.value).filter(|(v, _)| v.may_have_nulls()),
            order,
            flat_valid: match order {
                Some((Vector::Flat(flat), _)) => Some(flat.nulls()),
                _ => None,
            },
        }
    }

    /// The key index of `position`, or None when the row does not qualify.
    /// Dictionary keys index their values.
    #[inline]
    fn index(&self, position: usize) -> Option<usize> {
        let row = self.batch.row(position);
        if self.selected.is_some_and(|mask| !mask.is_selected(row))
            || self
                .payload_nulls
                .is_some_and(|(v, at)| v.is_null(at.map_or(row, |at| at[row])))
        {
            return None;
        }
        let Some((order, offsets)) = self.order else {
            return Some(0);
        };
        let at = offsets.map_or(row, |offsets| offsets[row]);
        match self.flat_valid {
            Some(valid) => valid.is_none_or(|bits| bits.is_set(at)).then_some(at),
            None => order.decoded_row(at).map(|row| match row {
                goose_vector::DecodedRow::Flat(_, index) => index,
                goose_vector::DecodedRow::Constant(_) => 0,
            }),
        }
    }
}

/// ARG_MIN / ARG_MAX ordering keys borrowed from one batch. Comparisons agree
/// with `ScalarValue` order, so they match the per-row scalar path exactly.
trait RankKeys {
    /// Keeps the first strictly best `(position, key index)` of each
    /// window-local group.
    fn rank(
        &self,
        candidates: &Candidates<'_>,
        groups: Option<&BatchGroups>,
        min: bool,
        best: &mut [Option<(usize, usize)>],
    );

    /// Whether key `index` strictly beats a group's current key. None when the
    /// state holds a different kind of scalar.
    fn beats(&self, index: usize, current: &ScalarValue, min: bool) -> Option<bool>;

    fn scalar(&self, index: usize) -> ScalarValue;

    /// Whether every row has the same key, so a global aggregate keeps the
    /// first candidate of a batch.
    fn is_constant(&self) -> bool;
}

struct Keys<T, K, C, M> {
    key: K,
    cmp: C,
    make: M,
    constant: bool,
    _key: std::marker::PhantomData<fn() -> T>,
}

impl<T, K, C, M> RankKeys for Keys<T, K, C, M>
where
    T: Ord,
    K: Fn(usize) -> T,
    C: Fn(usize, &ScalarValue) -> Option<std::cmp::Ordering>,
    M: Fn(usize) -> ScalarValue,
{
    fn rank(
        &self,
        candidates: &Candidates<'_>,
        groups: Option<&BatchGroups>,
        min: bool,
        best: &mut [Option<(usize, usize)>],
    ) {
        if candidates.none {
            return;
        }
        let start = candidates.window.start;
        for position in candidates.window.clone() {
            let Some(index) = candidates.index(position) else {
                continue;
            };
            #[cfg(test)]
            arg_stats::record(|s| s.ranked_rows += 1);
            let local = groups.map_or(0, |g| g.local[position - start] as usize);
            let slot = &mut best[local];
            let next = (self.key)(index);
            // Strict comparisons keep the first row on ties in both directions.
            if slot.is_none_or(|(_, prev)| {
                let prev = (self.key)(prev);
                if min { next < prev } else { next > prev }
            }) {
                *slot = Some((position, index));
            }
            // A later row ties a constant key, so a global ranking stops here.
            if self.constant && groups.is_none() {
                break;
            }
        }
    }

    fn beats(&self, index: usize, current: &ScalarValue, min: bool) -> Option<bool> {
        (self.cmp)(index, current).map(|order| if min { order.is_lt() } else { order.is_gt() })
    }

    fn scalar(&self, index: usize) -> ScalarValue {
        (self.make)(index)
    }

    fn is_constant(&self) -> bool {
        self.constant
    }
}

/// Passes typed keys to `visit` without boxing them.
fn keys<T: Ord, R>(
    key: impl Fn(usize) -> T,
    cmp: impl Fn(usize, &ScalarValue) -> Option<std::cmp::Ordering>,
    make: impl Fn(usize) -> ScalarValue,
    visit: impl FnOnce(&dyn RankKeys) -> R,
) -> R {
    visit(&Keys {
        key,
        cmp,
        make,
        constant: false,
        _key: std::marker::PhantomData,
    })
}

fn constant_keys<R>(value: &ScalarValue, visit: impl FnOnce(&dyn RankKeys) -> R) -> R {
    visit(&Keys {
        key: move |_: usize| value,
        cmp: move |_: usize, s: &ScalarValue| Some(value.cmp(s)),
        make: move |_: usize| value.clone(),
        constant: true,
        _key: std::marker::PhantomData,
    })
}

/// Passes the keys of the base vector of a (possibly dictionary-encoded)
/// ordering key to `visit`. The keys borrow the batch and allocate nothing.
fn with_order_keys<R>(order: &Value, visit: impl FnOnce(&dyn RankKeys) -> R) -> R {
    use goose_ir::types::OrderedF32;
    use goose_ir::types::OrderedF64;

    let base = match order {
        Value::Literal(value) => return constant_keys(value, visit),
        Value::Column(vector) | Value::Compact { vector, .. } => vector.as_ref(),
    };
    let flat = match base {
        Vector::Flat(flat) => flat,
        Vector::Dictionary(dict) => dict.values.as_ref(),
        Vector::Constant(c) => return constant_keys(c.value(), visit),
    };
    let make = move |i| flat.get_scalar(i);
    goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Date32, TimestampMicros] {
        match flat {
            #(FlatVector::Kind { values, .. } => keys(
                move |i| values[i],
                move |i, s| match s {
                    ScalarValue::Kind(v) => Some(values[i].cmp(v)),
                    _ => None,
                },
                make,
                visit,
            ),)*
            FlatVector::Decimal128 { values, scale, .. } => keys(
                move |i| values[i],
                move |i, s| match s {
                    ScalarValue::Decimal128(v, _, t) => {
                        Some(goose_ir::decimal::compare(values[i], *scale, *v, *t))
                    }
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Boolean { values, .. } => keys(
                move |i| values.is_set(i),
                move |i, s| match s {
                    ScalarValue::Boolean(v) => Some(values.is_set(i).cmp(v)),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Float32 { values, .. } => keys(
                move |i| OrderedF32(values[i]),
                move |i, s| match s {
                    ScalarValue::Float32(v) => Some(OrderedF32(values[i]).cmp(&OrderedF32(*v))),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Float64 { values, .. } => keys(
                move |i| OrderedF64(values[i]),
                move |i, s| match s {
                    ScalarValue::Float64(v) => Some(OrderedF64(values[i]).cmp(&OrderedF64(*v))),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Utf8 { views, buffers, .. } => keys(
                move |i| views[i].as_str(buffers),
                move |i, s| match s {
                    ScalarValue::Utf8(v) => Some(views[i].as_str(buffers).cmp(v.as_str())),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Binary { views, buffers, .. } => keys(
                move |i| views[i].0.as_bytes(buffers),
                move |i, s| match s {
                    ScalarValue::Binary(v) => Some(views[i].0.as_bytes(buffers).cmp(v.as_slice())),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Variant { slices, arena, .. } => keys(
                move |i| slices[i].as_variant(arena.as_slice()),
                move |i, s| match s {
                    ScalarValue::Variant(v) => {
                        Some(slices[i].as_variant(arena.as_slice()).cmp(&v.as_ref()))
                    }
                    _ => None,
                },
                make,
                visit,
            ),
        }
    })
}

/// One ARG_MIN / ARG_MAX accumulator of a batch.
struct ArgInput<'a> {
    column: usize,
    min: bool,
    input_type: &'a DataType,
    value: &'a Value,
    order: &'a Value,
    selected: Option<&'a SelectivityVector>,
    /// Accumulators with the same key rank the batch once together.
    share: Option<(usize, bool)>,
}

impl<'a> ArgInput<'a> {
    fn new(
        column: usize,
        spec: &'a AggSpec,
        value: &'a Value,
        order: &'a Value,
        selected: Option<&'a SelectivityVector>,
    ) -> Self {
        let min = spec.func == AggFunc::ArgMin;
        // Accumulators share one ranking when their payloads have no NULLs in
        // the batch and no filter, because their winners then depend only on
        // the ordering key vector and the direction.
        let payload_valid = match value {
            Value::Column(v) => !v.may_have_nulls(),
            Value::Literal(v) => !v.is_null(),
            Value::Compact { .. } => false,
        };
        let share = match order {
            Value::Column(order) if payload_valid && selected.is_none() => {
                Some((Arc::as_ptr(order).addr(), min))
            }
            _ => None,
        };
        Self {
            column,
            min,
            input_type: &spec.input_type,
            value,
            order,
            selected,
            share,
        }
    }

    /// Orders the accumulators that share a ranking next to each other. Every
    /// other accumulator has a key of its own.
    fn cluster_key(&self) -> (bool, usize, bool, usize) {
        match self.share {
            Some((key, min)) => (false, key, min, 0),
            None => (true, 0, false, self.column),
        }
    }

    /// Replaces the state of `group` when the row at `position` strictly beats
    /// it. Only a winner materializes its payload and key, and only a changed
    /// state adjusts the tracked memory.
    fn apply(
        &self,
        col: &mut TypedAccCol,
        keys: &dyn RankKeys,
        group: usize,
        (position, index): (usize, usize),
        batch: BatchRows<'_>,
    ) {
        let TypedAccCol::Fallback(slots) = col else {
            unreachable!("ARG_MIN and ARG_MAX keep row states")
        };
        let typed = match &(**slots)[group] {
            AggSlot::Extended(state) => match state.arg_order() {
                Some(None) => Some(true),
                Some(Some(current)) => keys.beats(index, current, self.min),
                None => None,
            },
            _ => None,
        };
        let row = batch.row(position);
        match typed {
            Some(false) => {}
            Some(true) => slots.update(group, |slot| {
                let AggSlot::Extended(state) = slot else {
                    unreachable!("checked above")
                };
                #[cfg(test)]
                arg_stats::record(|s| {
                    s.updates += 1;
                    s.scalar_at += 1;
                    s.key_scalars += 1;
                });
                state.set_arg_winner(self.value.scalar_at(row), keys.scalar(index));
            }),
            None => self.add_row(col, group, row),
        }
    }

    /// The scalar path for a state of another scalar kind.
    fn add_row(&self, col: &mut TypedAccCol, group: usize, row: usize) {
        let TypedAccCol::Fallback(slots) = col else {
            unreachable!("ARG_MIN and ARG_MAX keep row states")
        };
        slots.update(group, |slot| match slot {
            AggSlot::Extended(state) => {
                state.add_input(self.value, Some(self.order), row, self.input_type)
            }
            other => other.add_row(
                self.value.scalar_at(row),
                Some(self.order.scalar_at(row)),
                Vec::new(),
            ),
        });
    }

    /// Offers each candidate row in `positions` to its group's state, one at
    /// a time and without scratch. Rows outside the filter are skipped before
    /// their compacted payload or key is read, keys are compared borrowed, and
    /// only a row that beats the state materializes its payload and key.
    fn update_rows(&self, col: &mut TypedAccCol, batch: BatchRows<'_>, positions: Range<usize>) {
        with_order_keys(self.order, |keys| {
            let candidates = Candidates::new(self, batch, positions.clone());
            if candidates.none {
                return;
            }
            for position in positions {
                let Some(index) = candidates.index(position) else {
                    continue;
                };
                #[cfg(test)]
                arg_stats::record(|s| s.unranked_rows += 1);
                self.apply(col, keys, batch.group(position), (position, index), batch);
                // A later row ties a constant key, so a global state is settled.
                if keys.is_constant() && batch.gids.is_none() {
                    break;
                }
            }
        });
    }
}

/// The runs of sorted `inputs` that share one ranking.
fn clusters<'s>(inputs: &'s [ArgInput<'_>]) -> impl Iterator<Item = Range<usize>> + 's {
    let mut start = 0;
    std::iter::from_fn(move || {
        let lead = inputs.get(start)?;
        let len = match lead.share {
            Some(_) => inputs[start..]
                .iter()
                .take_while(|input| input.share == lead.share)
                .count(),
            None => 1,
        };
        start += len;
        Some(start - len..start)
    })
}

/// Ranks `window` once for the accumulators `members` and offers each
/// window-local group's winner to every member. `best` starts empty.
fn rank_cluster(
    cols: &mut [TypedAccCol],
    members: &[ArgInput<'_>],
    batch: BatchRows<'_>,
    window: Range<usize>,
    groups: Option<&BatchGroups>,
    best: &mut [Option<(usize, usize)>],
) {
    let lead = &members[0];
    with_order_keys(lead.order, |keys| {
        keys.rank(
            &Candidates::new(lead, batch, window),
            groups,
            lead.min,
            best,
        );
        #[cfg(test)]
        arg_stats::record(|s| {
            s.scans += 1;
            s.shared_scans += (members.len() - 1) as u64;
        });
        for input in members {
            let col = &mut cols[input.column];
            for (local, winner) in best.iter().enumerate() {
                if let Some(winner) = *winner {
                    let group = groups.map_or(0, |g| g.group(local));
                    input.apply(col, keys, group, winner, batch);
                }
            }
        }
    });
}

/// Updates every ARG_MIN / ARG_MAX accumulator of one batch. A global
/// aggregate ranks the batch into one winner on the stack. A grouped one ranks
/// window by window into buffers that [`arg_scratch_bytes`] accounts for.
fn update_arg_extrema(
    cols: &mut [TypedAccCol],
    inputs: &mut Vec<ArgInput<'_>>,
    batch: BatchRows<'_>,
) {
    if inputs.is_empty() || batch.n == 0 {
        return;
    }
    // An unstable sort allocates nothing; only shared rankings have equal keys.
    inputs.sort_unstable_by_key(ArgInput::cluster_key);
    #[cfg(test)]
    let inputs_bytes = inputs.capacity() * size_of::<ArgInput<'_>>();
    let Some(gids) = batch.gids else {
        #[cfg(test)]
        arg_stats::record(|s| s.scratch_bytes = s.scratch_bytes.max(inputs_bytes as u64));
        for members in clusters(inputs) {
            rank_cluster(cols, &inputs[members], batch, 0..batch.n, None, &mut [None]);
        }
        return;
    };
    let table_groups = match &cols[inputs[0].column] {
        TypedAccCol::Fallback(slots) => slots.len(),
        _ => unreachable!("ARG_MIN and ARG_MAX keep row states"),
    };
    let window_rows = batch.n.min(ARG_WINDOW);
    let mut groups = BatchGroups::with_window(window_rows);
    let mut best = Vec::with_capacity(window_rows);
    #[cfg(test)]
    arg_stats::record(|s| {
        let winners = best.capacity() * size_of::<Option<(usize, usize)>>();
        let bytes = (inputs_bytes + groups.allocated() + winners) as u64;
        s.scratch_bytes = s.scratch_bytes.max(bytes);
    });
    for start in (0..batch.n).step_by(ARG_WINDOW) {
        let window = start..(start + ARG_WINDOW).min(batch.n);
        if !groups.map(&gids[window.clone()], table_groups) {
            #[cfg(test)]
            arg_stats::record(|s| s.probe_fallbacks += 1);
            for input in inputs.iter() {
                input.update_rows(&mut cols[input.column], batch, window.clone());
            }
            continue;
        }
        for members in clusters(inputs) {
            best.clear();
            best.resize(groups.width, None);
            let members = &inputs[members];
            rank_cluster(
                cols,
                members,
                batch,
                window.clone(),
                Some(&groups),
                &mut best,
            );
        }
    }
}

/// [`update_with`] ranking without a memory pool, as tests do.
#[cfg(test)]
pub(super) fn update(
    accs: &mut ColumnarAccs,
    n: usize,
    gids: Option<&[u32]>,
    rows: &[usize],
    args: &[Argument],
) {
    update_with(accs, n, gids, rows, args, true);
}

/// Updates the accumulators with one batch. ARG_MIN / ARG_MAX rank the batch
/// with typed keys only when `rank_args` says the caller reserved
/// [`arg_scratch_bytes`]. Otherwise each
/// candidate row is offered to its group's state with borrowed keys, which
/// needs no scratch and materializes only winners.
pub(super) fn update_with(
    accs: &mut ColumnarAccs,
    n: usize,
    gids: Option<&[u32]>,
    rows: &[usize],
    args: &[Argument],
    rank_args: bool,
) {
    let mut matched = Vec::new();
    let mut groups = Vec::new();
    // An empty batch ranks nothing, so it allocates nothing either.
    let rank_args = rank_args && n > 0;
    let mut arg_inputs = if rank_args {
        Vec::with_capacity(accs.specs.iter().filter(|s| ranks(s)).count())
    } else {
        Vec::new()
    };
    let (handled, group_counts) = if let Some(gids) = gids.filter(|_| n >= 512) {
        update_decimal_pairs(accs, gids, rows, args)
    } else {
        (Vec::new(), None)
    };
    for (i, arg) in args.iter().enumerate() {
        if handled.get(i) == Some(&true) {
            continue;
        }
        let col = &mut accs.cols[i];
        let spec = &accs.specs[i];
        let (selected, value, zero) = match arg {
            Argument::GlobalSum(subtotal) => {
                debug_assert!(gids.is_none());
                let TypedAccCol::SumI64 { sums, has_val } = col else {
                    unreachable!("signed SUM state")
                };
                if let Some(value) = subtotal {
                    sums[0] = sums[0].saturating_add(*value);
                    has_val[0] = 1;
                }
                continue;
            }
            Argument::Filtered {
                selected,
                value,
                zero,
            } => (selected, value, zero),
            Argument::Extended {
                order_keys,
                selected,
                value,
                extra,
            } => {
                let TypedAccCol::Fallback(slots) = col else {
                    unreachable!()
                };
                // New groups already have an empty slot. For small group sets,
                // checking all states once can avoid visiting every input row.
                if gids.is_some()
                    && slots.len() < n
                    && matches!(
                        spec.func,
                        AggFunc::AnyValue | AggFunc::BoolAnd | AggFunc::BoolOr
                    )
                    && slots
                        .iter()
                        .all(|slot| matches!(slot, AggSlot::Extended(state) if state.is_decided()))
                {
                    continue;
                }
                if gids.is_none()
                    && order_keys.is_empty()
                    && matches!(
                        spec.func,
                        AggFunc::AnyValue | AggFunc::BoolAnd | AggFunc::BoolOr
                    )
                    && let [AggSlot::Extended(state)] = slots.as_mut_slice()
                {
                    update_global_value(state, spec.func, value, selected.as_ref(), n, rows);
                    continue;
                }
                if ranks(spec)
                    && order_keys.is_empty()
                    && let Some(order) = extra
                {
                    let input = ArgInput::new(i, spec, value, order, selected.as_ref());
                    if rank_args {
                        arg_inputs.push(input);
                    } else {
                        input.update_rows(col, BatchRows { n, gids, rows }, 0..n);
                    }
                    continue;
                }
                for i in 0..n {
                    let row = if rows.is_empty() { i } else { rows[i] };
                    if selected.as_ref().is_some_and(|mask| !mask.is_selected(row)) {
                        continue;
                    }
                    let group = gids.map_or(0, |g| g[i] as usize);
                    if let AggSlot::Extended(state) = &mut slots[group]
                        && (order_keys.is_empty() || !state.needs_order_keys())
                    {
                        state.add_input(value, extra.as_ref(), row, &spec.input_type);
                        continue;
                    }
                    slots[group].add_row(
                        value.scalar_at(row),
                        extra.as_ref().map(|v| v.scalar_at(row)),
                        order_keys.iter().map(|k| k.scalar_at(row)).collect(),
                    );
                }
                continue;
            }
            Argument::Ordinary(v) => {
                match (gids, v, &group_counts, col) {
                    (Some(_), None, Some(seen), TypedAccCol::Count(counts))
                        if spec.arg_expr.is_none() =>
                    {
                        for (count, n) in counts.iter_mut().zip(seen) {
                            *count += n;
                        }
                    }
                    (Some(g), _, _, col) => col.update_grouped(spec, g, rows, v.as_deref()),
                    (None, _, _, col) => col.update_global(spec, n, rows, v.as_deref()),
                }
                continue;
            }
        };
        if let TypedAccCol::SumI64 { sums, has_val } = &mut *col {
            if let Some(groups) = gids {
                if selected.is_empty_selection() && zero.is_some() {
                    for &g in groups {
                        has_val[g as usize] = 1;
                    }
                    continue;
                }
                if matches!(
                    value,
                    Value::Literal(ScalarValue::Int64(1) | ScalarValue::Int32(1))
                ) {
                    if zero.is_some() {
                        for &g in groups {
                            has_val[g as usize] = 1;
                        }
                    }
                    if rows.is_empty() {
                        for r in selected.iter_selected() {
                            let g = groups[r] as usize;
                            sums[g] = sums[g].saturating_add(1);
                            has_val[g] = 1;
                        }
                    } else {
                        for (i, &g) in groups.iter().enumerate() {
                            if selected.is_selected(rows[i]) {
                                let g = g as usize;
                                sums[g] = sums[g].saturating_add(1);
                                has_val[g] = 1;
                            }
                        }
                    }
                    continue;
                }
            } else if matches!(
                value,
                Value::Literal(ScalarValue::Int64(1) | ScalarValue::Int32(1))
            ) || (selected.is_empty_selection() && zero.is_some())
            {
                let hits = selected.active_count();
                sums[0] = sums[0].saturating_add(hits as i128);
                has_val[0] |= u8::from(hits > 0 || (n > 0 && zero.is_some()));
                continue;
            }
        }
        matched.clear();
        groups.clear();
        // Exact SUM needs one zero to mark a nonempty ELSE branch. Floating point
        // retains its input order, including signed zero.
        let single_zero = rows.is_empty()
            && gids.is_none()
            && n == selected.len()
            && matches!(
                zero,
                Some(
                    ScalarValue::Int32(0) | ScalarValue::Int64(0) | ScalarValue::Decimal128(0, ..)
                )
            );
        if let Some(zero) = zero
            .as_ref()
            .filter(|_| single_zero && selected.active_count() < n)
        {
            col.add_scalar_at(0, zero);
        }
        let mut visit = |r: usize, g: u32, hit: bool| {
            if !hit {
                if let Some(zero) = zero {
                    col.add_scalar_at(g as usize, zero);
                }
                return;
            }
            match value {
                Value::Literal(v) => {
                    if let (
                        TypedAccCol::SumI64 { sums, has_val },
                        ScalarValue::Int64(1) | ScalarValue::Int32(1),
                    ) = (&mut *col, v)
                    {
                        sums[g as usize] = sums[g as usize].saturating_add(1);
                        has_val[g as usize] = 1;
                    } else {
                        col.add_scalar_at(g as usize, v);
                    }
                }
                Value::Column(_) => {
                    matched.push(r);
                    if gids.is_some() {
                        groups.push(g);
                    }
                }
                Value::Compact { offsets, .. } => {
                    matched.push(offsets[r]);
                    if gids.is_some() {
                        groups.push(g);
                    }
                }
            }
        };
        if rows.is_empty() && (zero.is_none() || single_zero) {
            for r in selected.iter_selected() {
                visit(r, gids.map_or(0, |g| g[r]), true);
            }
        } else {
            for i in 0..n {
                let r = if rows.is_empty() { i } else { rows[i] };
                visit(r, gids.map_or(0, |g| g[i]), selected.is_selected(r));
            }
        }
        if !matched.is_empty() {
            let (Value::Column(vector) | Value::Compact { vector, .. }) = value else {
                unreachable!()
            };
            if gids.is_some() {
                col.update_grouped(spec, &groups, &matched, Some(vector));
            } else {
                col.update_global(spec, matched.len(), &matched, Some(vector));
            }
        }
    }
    update_arg_extrema(&mut accs.cols, &mut arg_inputs, BatchRows { n, gids, rows });
}

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::sum;
    use goose_vector::SelectivityVector;

    use super::*;
    use crate::operators::tests::scalar_batch;

    #[test]
    fn compiled_filters_and_case_share_one_mask_and_ordinary_outputs_share_vectors() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = scalar_batch(schema.clone(), &[&[0i64.into(), 2i64.into()]]);
        let pred = col("v").gt(lit(0i64));
        let value = goose_ir::cast(col("v"), DataType::Float64);
        let case = Expr::Case {
            operand: None,
            when_then: vec![(pred.clone(), lit(1i64))],
            else_expr: None,
            data_type: DataType::Int64,
        };
        let mut specs = [
            sum(col("v")),
            sum(value.clone()),
            sum(case),
            goose_ir::avg(value),
        ]
        .map(|e| AggSpec::from_expr(&e, &schema).unwrap());
        specs[0].filter_expr = Some(pred);
        let specs = Arc::new(specs.to_vec());
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        assert!(p.compiled_filters[0].is_some() && p.compiled_filters[2].is_some());
        assert_eq!(p.compiled_ordinary_segments.len(), 1);
        assert_eq!(p.compiled_ordinary_segments[0].program.len(), 2);
        let args = arguments_for_execution(&specs, &batch, Some(&p), true).unwrap();
        let mask_id = |arg: &Argument| {
            let Argument::Filtered { selected, .. } = arg else {
                panic!()
            };
            assert_eq!(selected.to_indices(), [1]);
            let mut id = None;
            selected
                .bitmap()
                .unwrap()
                .visit_allocation(&mut |ptr, _| id = Some(ptr));
            id.unwrap()
        };
        assert_eq!(mask_id(&args[0]), mask_id(&args[2]));
        assert!(matches!((&args[1], &args[3]),
            (Argument::Ordinary(Some(a)), Argument::Ordinary(Some(b))) if Arc::ptr_eq(a, b)));
    }

    #[test]
    fn compiled_failures_follow_spec_order() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = scalar_batch(schema.clone(), &[&[0i64.into(), 1i64.into()]]);
        let mut specs = [
            sum(binary(lit(4i64), BinaryOp::IntDiv, col("v"))),
            sum(col("v").add(lit(i64::MAX))),
        ]
        .map(|e| AggSpec::from_expr(&e, &schema).unwrap());
        for code in [
            goose_ir::ErrorCode::DivisionByZero,
            goose_ir::ErrorCode::Overflow,
        ] {
            let current = Arc::new(specs.to_vec());
            let p = PreparedArguments::compile_with_schema(&current, false, Some(&schema)).unwrap();
            assert!(p.compiled_ordinary_fallible.iter().all(Option::is_some));
            let Err(error) = arguments_for_execution(&current, &batch, Some(&p), true) else {
                panic!()
            };
            assert_eq!(error.code, code);
            specs.reverse();
        }
    }

    #[test]
    fn decimal_and_integer_specializations_keep_priority() {
        let dt = DataType::Decimal(8, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("d", dt.clone(), false)]));
        let d = goose_ir::col_ref(schema.field(0));
        let adjusted = d.clone().sub(lit(ScalarValue::Decimal128(100, 8, 2)));
        let specs = Arc::new(
            [sum(d.clone()), sum(d.mul(adjusted))]
                .map(|e| AggSpec::from_expr(&e, &schema).unwrap())
                .to_vec(),
        );
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        assert!(p.fused_decimal_plan(&specs).is_some());
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(250i64.into(), 1))],
        )
        .unwrap();
        let args = arguments_for_execution(&specs, &batch, Some(&p), true).unwrap();
        assert!(matches!(&args[0], Argument::Ordinary(Some(v)) if Arc::ptr_eq(v, batch.column(0))));
        let wide = arguments_for_execution(&specs, &batch, Some(&p), false).unwrap();
        assert!(matches!(&wide[0], Argument::Ordinary(Some(v)) if v.data_type() == dt));

        let schema = Schema::new(vec![
            Field::new("i", DataType::Int32, false),
            Field::new("v", DataType::Int64, false),
        ]);
        let shifted =
            goose_ir::cast(goose_ir::col_ref(schema.field(0)), DataType::Int64).add(lit(1i64));
        let term = |n: i64| goose_ir::col_ref(schema.field(1)).mul(lit(n));
        let specs = Arc::new(
            [sum(shifted), sum(term(3).add(term(7)).sub(term(3)))]
                .map(|e| AggSpec::from_expr(&e, &schema).unwrap())
                .to_vec(),
        );
        let p = PreparedArguments::compile_with_schema(&specs, true, Some(&schema)).unwrap();
        assert!(matches!(p.programs[0], Some(Program::ShiftedSum(_))));
        // Shared integer subexpressions use the compiled DAG of the fallible argument.
        assert!(p.programs[1].is_none());
        assert!(p.compiled_ordinary_segments.is_empty());
        assert!(p.compiled_ordinary_fallible[0].is_none());
        assert!(p.compiled_ordinary_fallible[1].is_some());
    }

    #[test]
    fn non_simple_fallible_filter_preserves_strict_errors() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Boolean, true),
            Field::new("d", DataType::Int64, false),
            Field::new("q", DataType::Boolean, false),
        ]));
        let batch = scalar_batch(
            schema.clone(),
            &[
                &[ScalarValue::Null(DataType::Boolean), true.into()],
                &[0i64.into(), 2i64.into()],
                &[false.into(), true.into()],
            ],
        );
        let pred = col("p")
            .and(binary(lit(8i64), BinaryOp::IntDiv, col("d")).gt(lit(0i64)))
            .or(col("q"));
        let mut spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        spec.filter_expr = Some(pred);
        let specs = Arc::new(vec![spec]);
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        assert!(matches!(
            p.compiled_filters[0],
            Some(CompiledPredicate::Leaf {
                use_filter: false,
                ..
            })
        ));
        let err = arguments_for_execution(&specs, &batch, Some(&p), true)
            .err()
            .expect("NULL AND (8 DIV 0 > 0) OR FALSE must raise DivisionByZero");
        assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);

        // Top-level AND still short-circuits NULL left rows before evaluating fallible right.
        let top_and = col("p").and(binary(lit(8i64), BinaryOp::IntDiv, col("d")).gt(lit(0i64)));
        let mut and_spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        and_spec.filter_expr = Some(top_and);
        let and_specs = Arc::new(vec![and_spec]);
        let p_and =
            PreparedArguments::compile_with_schema(&and_specs, false, Some(&schema)).unwrap();
        assert!(matches!(
            p_and.compiled_filters[0],
            Some(CompiledPredicate::And(..))
        ));
        let args = arguments_for_execution(&and_specs, &batch, Some(&p_and), true).unwrap();
        let Argument::Filtered { selected, .. } = &args[0] else {
            panic!()
        };
        assert_eq!(selected.to_indices(), [1]);
    }

    #[test]
    fn right_conjunct_non_simple_fallible_filter_uses_filter_semantics() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", DataType::Boolean, false),
            Field::new("p", DataType::Boolean, true),
            Field::new("d", DataType::Int64, false),
            Field::new("q", DataType::Boolean, false),
        ]));
        let batch = scalar_batch(
            schema.clone(),
            &[
                &[true.into()],
                &[ScalarValue::Null(DataType::Boolean)],
                &[0i64.into()],
                &[true.into()],
            ],
        );
        let pred = col("g").and(
            col("p")
                .and(binary(lit(8i64), BinaryOp::IntDiv, col("d")).gt(lit(0i64)))
                .or(col("q")),
        );
        let mut spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        spec.filter_expr = Some(pred);
        let specs = Arc::new(vec![spec]);
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        for args in [
            arguments_for_execution(&specs, &batch, Some(&p), true).unwrap(),
            arguments(&specs, &batch).unwrap(),
        ] {
            let Argument::Filtered { selected, .. } = &args[0] else {
                panic!()
            };
            assert_eq!(selected.to_indices(), [0]);
        }

        // Aliased fallible right conjunct consistently short-circuits across both paths.
        let aliased_pred = col("g").and(
            col("p")
                .and(binary(lit(8i64), BinaryOp::IntDiv, col("d")).gt(lit(0i64)))
                .or(col("q"))
                .alias("rhs"),
        );
        let mut aliased_spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        aliased_spec.filter_expr = Some(aliased_pred);
        let aliased_specs = Arc::new(vec![aliased_spec]);
        let p_aliased =
            PreparedArguments::compile_with_schema(&aliased_specs, false, Some(&schema));
        for args in [
            arguments_for_execution(&aliased_specs, &batch, p_aliased.as_ref(), true).unwrap(),
            arguments(&aliased_specs, &batch).unwrap(),
        ] {
            let Argument::Filtered { selected, .. } = &args[0] else {
                panic!()
            };
            assert_eq!(selected.to_indices(), [0]);
        }
    }

    #[test]
    fn out_of_contract_decimal_right_conjunct_is_not_widened() {
        let dec2 = DataType::Decimal(2, 0);
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Boolean, false),
            Field::new("d", dec2.clone(), false),
        ]));
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Arc::new(
                    Vector::from_scalars(&DataType::Boolean, &[true.into(), false.into()]).unwrap(),
                ),
                Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: goose_vector::AlignedBuffer::from_slice(&[1i128, 1000i128]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                })),
            ],
        )
        .unwrap();
        for d_ref in [col("d"), goose_ir::col_typed(None, "d", dec2.clone())] {
            let pred = col("p").and(
                d_ref
                    .clone()
                    .add(d_ref)
                    .gt(lit(ScalarValue::Decimal128(0, 3, 0))),
            );
            let mut spec = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
            spec.filter_expr = Some(pred);
            let specs = Arc::new(vec![spec]);
            let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
            for args in [
                arguments_for_execution(&specs, &batch, Some(&p), true).unwrap(),
                arguments(&specs, &batch).unwrap(),
            ] {
                let Argument::Filtered { selected, .. } = &args[0] else {
                    panic!()
                };
                assert_eq!(selected.to_indices(), [0]);
            }
        }
    }

    #[test]
    fn uncompilable_ordinary_spec_splits_shared_segments() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let mut mid = AggSpec::from_expr(&sum(col("v")), &schema).unwrap();
        let uncompilable = Expr::Column {
            id: goose_ir::ColumnId::UNBOUND,
            qualifier: None,
            name: "missing_col".to_string(),
            data_type: DataType::Int64,
        }
        .add(lit(1i64));
        assert!(ExprCompiler::compile_one(&uncompilable, &schema, None).is_err());
        mid.arg_expr = Some(uncompilable);
        let specs = Arc::new(vec![
            AggSpec::from_expr(&sum(goose_ir::cast(col("v"), DataType::Float64)), &schema).unwrap(),
            mid,
            AggSpec::from_expr(
                &sum(goose_ir::cast(col("v"), DataType::Float64).add(lit(1.0f64))),
                &schema,
            )
            .unwrap(),
        ]);
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        assert_eq!(p.compiled_ordinary_segments.len(), 2);
        assert!(p.compiled_ordinary_fallible[1].is_none());
    }

    #[test]
    fn fallible_barrier_keeps_spec_error_order_under_out_of_contract_decimal() {
        let dec2 = DataType::Decimal(2, 0);
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, false),
            Field::new("d", dec2.clone(), false),
        ]));
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &[0i64.into()]).unwrap()),
                Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: goose_vector::AlignedBuffer::from_slice(&[1000i128]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                })),
            ],
        )
        .unwrap();
        // Three-spec chain: shared infallible spec first, failing division second,
        // overflowing out-of-contract decimal addition third (must be segmented after spec 1).
        let specs = Arc::new(
            [
                sum(goose_ir::cast(col("v"), DataType::Float64)),
                sum(binary(lit(4i64), BinaryOp::IntDiv, col("v"))),
                sum(col("d").add(col("d"))),
            ]
            .map(|e| AggSpec::from_expr(&e, &schema).unwrap())
            .to_vec(),
        );
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        assert_eq!(p.compiled_ordinary_segments.len(), 2);
        let err = arguments_for_execution(&specs, &batch, Some(&p), true)
            .err()
            .expect("earlier division-by-zero must report before later decimal addition");
        assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);
    }

    #[test]
    fn mask_cache_distinguishes_signed_zero_and_column_binding_names() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let batch = scalar_batch(schema.clone(), &[&[1i64.into()], &[8i64.into()]]);
        let neg_zero = goose_ir::cast(lit(-0.0f64), DataType::Utf8).eq(lit("-0"));
        let pos_zero = goose_ir::cast(lit(0.0f64), DataType::Utf8).eq(lit("-0"));
        let mut s1 = AggSpec::from_expr(&sum(col("a")), &schema).unwrap();
        s1.filter_expr = Some(neg_zero);
        let mut s2 = AggSpec::from_expr(&sum(col("a")), &schema).unwrap();
        s2.filter_expr = Some(pos_zero);
        // Same ColumnId(1) against an ID-less schema resolves distinct columns by name.
        let col_a = Expr::Column {
            id: goose_ir::ColumnId(1),
            qualifier: None,
            name: "a".to_string(),
            data_type: DataType::Int64,
        };
        let col_b = Expr::Column {
            id: goose_ir::ColumnId(1),
            qualifier: None,
            name: "b".to_string(),
            data_type: DataType::Int64,
        };
        let mut s3 = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        s3.filter_expr = Some(col_a.gt(lit(5i64)));
        let mut s4 = AggSpec::from_expr(&goose_ir::count_star(), &schema).unwrap();
        s4.filter_expr = Some(col_b.gt(lit(5i64)));
        let specs = Arc::new(vec![s1, s2, s3, s4]);
        let p = PreparedArguments::compile_with_schema(&specs, false, Some(&schema)).unwrap();
        let args = arguments_for_execution(&specs, &batch, Some(&p), true).unwrap();
        let mask = |arg: &Argument| {
            let Argument::Filtered { selected, .. } = arg else {
                panic!()
            };
            selected.to_indices()
        };
        assert_eq!(mask(&args[0]), [0]);
        assert!(mask(&args[1]).is_empty());
        assert!(mask(&args[2]).is_empty());
        assert_eq!(mask(&args[3]), [0]);
    }

    #[test]
    fn batch_extrema_match_scalar_order_and_keep_first_tie() {
        use ScalarValue::*;
        use goose_ir::variant::VariantValue;

        for (lo, hi) in [
            (Boolean(false), Boolean(true)),
            (Int8(i8::MIN), Int8(i8::MAX)),
            (Int16(i16::MIN), Int16(i16::MAX)),
            (Int32(i32::MIN), Int32(i32::MAX)),
            (Int64(i64::MIN), Int64(i64::MAX)),
            (UInt8(0), UInt8(u8::MAX)),
            (UInt16(0), UInt16(u16::MAX)),
            (UInt32(0), UInt32(u32::MAX)),
            (UInt64(0), UInt64(u64::MAX)),
            (Float32(f32::INFINITY), Float32(f32::NAN)),
            (Float64(-0.0), Float64(0.0)),
            (Float64(f64::NEG_INFINITY), Float64(f64::NAN)),
            (Date32(-1), Date32(19_000)),
            (TimestampMicros(i64::MIN), TimestampMicros(0)),
            (Decimal128(-121, 8, 2), Decimal128(42, 8, 2)),
            (Utf8("a long out-of-line key".into()), Utf8("界".into())),
            (Binary(vec![0, 255]), Binary(vec![255, 0])),
            (
                Variant(VariantValue::int(-1)),
                Variant(VariantValue::int(9)),
            ),
        ] {
            let ty = lo.data_type();
            let keys_in = [hi.clone(), Null(ty.clone()), lo.clone(), lo, hi];
            let flat = Vector::from_scalars(&ty, &keys_in).unwrap();
            let constant = Vector::new_constant(keys_in[0].clone(), keys_in.len());
            let dictionary = Vector::Dictionary(goose_vector::DictionaryVector {
                values: Arc::new(flat.to_flat()),
                indices: goose_vector::AlignedBuffer::from_slice(&[2, 4, 1, 0, 3]),
                nulls: Some(Bitmap::from_bools(&[false, true, true, true, true])),
            });
            for mask in 0..32 {
                let values: Vec<_> = (0..5)
                    .map(|i| {
                        if mask & (1 << i) == 0 {
                            Null(DataType::Int64)
                        } else {
                            Int64(i)
                        }
                    })
                    .collect();
                let payload = Value::Column(Arc::new(
                    Vector::from_scalars(&DataType::Int64, &values).unwrap(),
                ));
                for min in [true, false] {
                    for order in [&flat, &dictionary, &constant] {
                        let order_value = Value::Column(Arc::new(order.clone()));
                        with_order_keys(&order_value, |keys| {
                            check_ranking(
                                keys,
                                order,
                                &values,
                                &keys_in,
                                &payload,
                                &order_value,
                                min,
                            )
                        });
                    }
                }
            }
        }
    }

    /// Ranks five rows into two groups and compares every winner with the
    /// first strictly best row in scalar order.
    fn check_ranking(
        keys: &dyn RankKeys,
        order: &Vector,
        values: &[ScalarValue],
        keys_in: &[ScalarValue],
        payload: &Value,
        order_value: &Value,
        min: bool,
    ) {
        let ty = order.data_type();
        let ids = [1, 0, 1, 0, 1];
        // Three table groups index directly; a larger table probes.
        for (gids, table_groups) in [(None, 1), (Some(&ids[..]), 3), (Some(&ids[..]), 1000)] {
            let batch = BatchRows {
                n: 5,
                gids,
                rows: &[],
            };
            let groups = gids.map(|g| {
                let mut groups = BatchGroups::with_window(5);
                assert!(groups.map(g, table_groups));
                groups
            });
            let input = ArgInput {
                column: 0,
                min,
                input_type: &DataType::Int64,
                value: payload,
                order: order_value,
                selected: None,
                share: None,
            };
            let candidates = Candidates::new(&input, batch, 0..5);
            let width = groups.as_ref().map_or(1, |g| g.width);
            let mut best = vec![None; width];
            keys.rank(&candidates, groups.as_ref(), min, &mut best);
            for (local, winner) in best.iter().enumerate() {
                let group = groups.as_ref().map_or(0, |g| g.group(local));
                let expected = (0..5)
                    .filter(|&i| gids.map_or(0, |g| g[i] as usize) == group)
                    .filter(|&i| !values[i].is_null() && !order.is_null(i))
                    .min_by(|&a, &b| {
                        let cmp = order.get_scalar(a).cmp(&order.get_scalar(b));
                        if min { cmp } else { cmp.reverse() }
                    });
                let found = winner.map(|(position, _)| position);
                assert_eq!(found, expected, "{ty:?} {values:?}");
                // Typed comparisons with a group's state follow scalar order.
                let Some((row, index)) = *winner else {
                    continue;
                };
                let key = order.get_scalar(row);
                assert_eq!(keys.scalar(index), key);
                for current in keys_in.iter().filter(|k| !k.is_null()) {
                    let strict = if min { key < *current } else { key > *current };
                    assert_eq!(keys.beats(index, current, min), Some(strict));
                }
            }
        }
    }

    #[test]
    fn batch_groups_keep_first_seen_order_and_bound_colliding_probes() {
        // Large valid IDs map like small ones; repeats reuse their local index.
        let ids = [u32::MAX - 1, 0, u32::MAX - 1, 7, 0, u32::MAX - 2];
        let mut groups = BatchGroups::with_window(ids.len());
        assert!(groups.map(&ids, u32::MAX as usize));
        assert!(!groups.direct);
        assert_eq!(groups.groups, [u32::MAX - 1, 0, 7, u32::MAX - 2]);
        assert_eq!(groups.local, [0, 1, 0, 2, 1, 3]);
        assert_eq!((groups.width, groups.group(3)), (4, u32::MAX as usize - 2));
        // A small table indexes its groups directly.
        let mut direct = BatchGroups::with_window(3);
        assert!(direct.map(&[2, 0, 2], 3));
        assert!(direct.direct);
        assert_eq!(direct.local, [2, 0, 2]);
        assert_eq!((direct.width, direct.group(2)), (3, 2));

        // Distinct IDs that all hash to bucket 0 of a 2,048-slot table make
        // every insert probe the whole cluster.
        let bits = 11;
        let colliding: Vec<u32> = (0..u32::MAX)
            .filter(|&gid| u64::from(gid).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - bits) == 0)
            .take(ARG_WINDOW)
            .collect();
        assert_eq!(colliding.len(), ARG_WINDOW);
        let mut groups = BatchGroups::with_window(ARG_WINDOW);
        arg_stats::take();
        assert!(!groups.map(&colliding, usize::MAX));
        // The walk stops exactly at the budget, long before it would complete.
        let quadratic = ARG_WINDOW * (ARG_WINDOW + 1) / 2;
        let budget = ARG_WINDOW * ARG_PROBE_BUDGET;
        assert!(budget < quadratic / 64);
        assert_eq!(arg_stats::take().probes, budget as u64);
        // The next window reuses the buffers without growing them.
        let spread: Vec<u32> = (0..ARG_WINDOW as u32).map(|g| g * 7919).collect();
        assert!(groups.map(&spread, usize::MAX));
        assert_eq!(groups.groups, spread);
        let probes = arg_stats::take().probes;
        assert!(probes < 2 * ARG_WINDOW as u64, "{probes}");
        assert_eq!(groups.allocated(), BatchGroups::bytes(ARG_WINDOW));
    }

    #[test]
    fn boolean_reductions_ignore_invalid_bits_and_partial_words() {
        for len in [0, 1, 63, 64, 65, 129] {
            for offset in [0, 5] {
                for period in [1, 3, 67] {
                    let bits: Vec<_> = (0..len + offset).map(|i| i % period == 0).collect();
                    let values = Bitmap::from_bools(&bits).slice(offset, len);
                    for valid in [None, Some(false), Some(true)] {
                        let validity = valid.map(|keep| {
                            Bitmap::from_bools(&bits.iter().map(|&v| v == keep).collect::<Vec<_>>())
                                .slice(offset, len)
                        });
                        for and in [false, true] {
                            let expected = bits[offset..]
                                .iter()
                                .copied()
                                .filter(|v| valid.is_none_or(|keep| *v == keep))
                                .reduce(|a, b| if and { a && b } else { a || b });
                            assert_eq!(reduce_bools(&values, validity.as_ref(), and), expected);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn decimal_sum_and_average_share_selected_rows_and_keep_independent_partial_states() {
        let dt = DataType::Decimal(15, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("v", dt.clone(), true)]));
        let column = goose_ir::col_typed(None, "v", dt.clone());
        let specs = Arc::new(
            [goose_ir::avg(column.clone()), goose_ir::sum(column)]
                .map(|e| AggSpec::from_expr(&e, &schema).unwrap())
                .to_vec(),
        );
        let values = (0..2048)
            .map(|r| {
                if r % 7 == 0 || r % 5 == 0 {
                    ScalarValue::Null(dt.clone())
                } else {
                    ScalarValue::Decimal128(i128::from(1000 - r) * 103, 15, 2)
                }
            })
            .collect::<Vec<_>>();
        let batch = scalar_batch(schema, &[&values]);
        let args = arguments(&specs, &batch).unwrap();
        let rows = (0..2048).step_by(2).collect::<Vec<_>>();
        let groups: Vec<u32> = rows.iter().map(|r| (r % 5) as u32).collect();
        for count in [6, 17] {
            let mut paired = ColumnarAccs::new(specs.clone());
            assert_eq!(paired.decimal_pairs, [(1, 0)]);
            let mut separate = ColumnarAccs::new(specs.clone());
            separate.decimal_pairs.clear();
            for _ in 0..count {
                paired.push_group();
                separate.push_group();
            }
            let (applied, group_counts) = update_decimal_pairs(&mut paired, &groups, &rows, &args);
            assert!(group_counts.is_none());
            assert_eq!(applied, if count == 6 { vec![true, true] } else { vec![] });
            if applied.is_empty() {
                update(&mut paired, groups.len(), Some(&groups), &rows, &args);
            }
            update(&mut separate, groups.len(), Some(&groups), &rows, &args);
            for accs in [&mut paired, &mut separate] {
                update(accs, groups.len(), Some(&groups), &[], &args);
            }
            for mode in [HashAggMode::Single, HashAggMode::Partial] {
                let expected = separate.emit_columns(0, count, mode.clone()).unwrap();
                let actual = paired.emit_columns(0, count, mode).unwrap();
                for (a, b) in actual.iter().zip(expected) {
                    for group in 0..count {
                        assert_eq!(a.get_scalar(group), b.get_scalar(group));
                    }
                }
            }
        }
        let mut filtered = specs.as_ref().clone();
        filtered[1].filter_expr = Some(lit(true));
        assert!(decimal_pairs(&filtered).is_empty());
    }

    #[test]
    fn count_star_reuses_only_the_full_selected_group_population() {
        let dt = DataType::Decimal(15, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("v", dt.clone(), true)]));
        let v = goose_ir::col_typed(None, "v", dt.clone());
        let mut specs = [
            goose_ir::count_star(),
            goose_ir::avg(v.clone()),
            goose_ir::sum(v.clone()),
            goose_ir::count(v),
            goose_ir::count_star(),
        ]
        .map(|expr| AggSpec::from_expr(&expr, &schema).unwrap())
        .to_vec();
        specs[4].filter_expr = Some(lit(false));
        let specs = Arc::new(specs);
        let rows = (0..2048).step_by(2).collect::<Vec<_>>();
        for (nullable, groups) in [(false, 5), (true, 5), (false, 17)] {
            let values = (0..2048)
                .map(|r| {
                    if nullable && r % 3 == 0 {
                        ScalarValue::Null(dt.clone())
                    } else {
                        ScalarValue::Decimal128(i128::from(r), 15, 2)
                    }
                })
                .collect::<Vec<_>>();
            let batch = scalar_batch(schema.clone(), &[&values]);
            let args = arguments(&specs, &batch).unwrap();
            let gids = rows.iter().map(|r| (r % groups) as u32).collect::<Vec<_>>();
            let mut actual = ColumnarAccs::new(specs.clone());
            let mut expected = ColumnarAccs::new(specs.clone());
            expected.decimal_pairs.clear();
            for _ in 0..groups {
                actual.push_group();
                expected.push_group();
            }
            for _ in 0..2 {
                update(&mut actual, rows.len(), Some(&gids), &rows, &args);
                update(&mut expected, rows.len(), Some(&gids), &rows, &args);
            }
            for mode in [HashAggMode::Single, HashAggMode::Partial] {
                let lhs = actual.emit_columns(0, groups, mode.clone()).unwrap();
                let rhs = expected.emit_columns(0, groups, mode).unwrap();
                for (a, b) in lhs.iter().zip(rhs) {
                    for g in 0..groups {
                        assert_eq!(a.get_scalar(g), b.get_scalar(g));
                    }
                }
            }
            let (_, seen) = update_decimal_pairs(&mut actual, &gids, &rows, &args);
            if !nullable && groups == 5 {
                let expected = gids.iter().fold([0u64; 16], |mut tally, &g| {
                    tally[g as usize] += 1;
                    tally
                });
                assert_eq!(seen, Some(expected));
            } else {
                assert!(seen.is_none());
            }
        }
    }

    #[test]
    fn shared_arithmetic_operand_keeps_precision_and_filter_domain() {
        let dt = DataType::Decimal(8, 2);
        let schema = Arc::new(Schema::new(vec![Field::new("v", dt.clone(), true)]));
        let price = goose_ir::col_typed(None, "v", dt.clone());
        let calc = binary(price, BinaryOp::Sub, lit(1));
        let outer = binary(calc.clone(), BinaryOp::Mul, calc.clone());
        let mut specs = Arc::new(
            [calc, outer]
                .map(|e| AggSpec::from_expr(&goose_ir::sum(e), &schema).unwrap())
                .to_vec(),
        );
        let prepared = PreparedArguments::compile(&specs, false).unwrap();
        assert!(matches!(
            prepared.programs[1],
            Some(Program::Binary {
                left: Some(0),
                right: Some(0)
            })
        ));
        let values = [
            ScalarValue::Decimal128(375, 8, 2),
            ScalarValue::Null(dt.clone()),
        ];
        let column = Arc::new(Vector::from_scalars(&dt, &values).unwrap());
        let batch = RowVector::new(schema, vec![column]).unwrap();
        let actual = arguments_for_execution(&specs, &batch, Some(&prepared), true).unwrap();
        let reference = arguments(&specs, &batch).unwrap();
        for (a, b) in actual.iter().zip(&reference) {
            let (Argument::Ordinary(Some(a)), Argument::Ordinary(Some(b))) = (a, b) else {
                panic!("ordinary arithmetic")
            };
            assert_eq!(a.data_type(), b.data_type());
            for row in 0..2 {
                assert_eq!(a.get_scalar(row), b.get_scalar(row));
            }
        }
        Arc::make_mut(&mut specs)[0].filter_expr = Some(lit(false));
        assert!(PreparedArguments::compile(&specs, false).is_none());
    }

    #[test]
    fn conditional_updates_match_case_on_dense_selected_partition_and_empty_groups() {
        for ty in [
            DataType::Int64,
            DataType::Float64,
            DataType::Decimal(18, 2),
            DataType::Decimal(38, 2),
        ] {
            let scalar = |v: i64| ScalarValue::Int64(v).cast_to(&ty).unwrap();
            let null = ScalarValue::Null(ty.clone());
            let vals = vec![
                scalar(42),
                null.clone(),
                scalar(9),
                null.clone(),
                scalar(4),
                scalar(5),
                scalar(8),
            ];
            let flags = [
                Some(true),
                Some(true),
                Some(false),
                Some(true),
                None,
                Some(true),
                Some(false),
            ];
            let schema = Arc::new(Schema::new(vec![
                Field::new("p", DataType::Boolean, true),
                Field::new("v", ty.clone(), true),
            ]));
            let batch = scalar_batch(
                schema.clone(),
                &[
                    &flags.map(|v| {
                        v.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean)
                    }),
                    &vals,
                ],
            );
            for selection in [
                None,
                Some(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                    false, true, true, true, true, true, false,
                ]))),
            ] {
                let mut input = batch.clone();
                input.selection = selection;
                for else_val in [None, Some(null.clone()), Some(scalar(0))] {
                    for func in [
                        AggFunc::Count,
                        AggFunc::Sum,
                        AggFunc::Avg,
                        AggFunc::Min,
                        AggFunc::Max,
                    ] {
                        if func != AggFunc::Sum && else_val.as_ref().is_some_and(|v| !v.is_null()) {
                            continue;
                        }
                        for then in [col("v"), lit(1i64)] {
                            let case = Expr::Case {
                                operand: None,
                                when_then: vec![(col("p"), then)],
                                else_expr: else_val.clone().map(|v| Box::new(lit(v))),
                                data_type: DataType::Null,
                            };
                            let spec = AggSpec::from_expr(
                                &Expr::Aggregate {
                                    func,
                                    args: vec![case.clone()],

                                    order_by: Vec::new(),
                                    distinct: false,
                                    filter: None,
                                    data_type: DataType::Null,
                                },
                                &schema,
                            )
                            .unwrap();
                            let specs = Arc::new(vec![spec]);
                            let args = arguments(&specs, &input).unwrap();
                            assert!(matches!(args[0], Argument::Filtered { .. }));
                            let baseline =
                                [Argument::Ordinary(Some(eval_expr(&case, &input).unwrap()))];
                            for global in [false, true] {
                                let mut expected = ColumnarAccs::new(specs.clone());
                                let mut actual = ColumnarAccs::new(specs.clone());
                                for _ in 0..5 {
                                    expected.push_group();
                                    actual.push_group();
                                }
                                let src = [0, 1, 2, 3, 4, 5, 6];
                                let active = src
                                    .iter()
                                    .copied()
                                    .filter(|r| {
                                        input.selection.as_ref().is_none_or(|s| s.is_selected(*r))
                                    })
                                    .collect::<Vec<_>>();
                                let gids = active
                                    .iter()
                                    .map(|r| [3, 0, 1, 2, 2, 3, 1][*r])
                                    .collect::<Vec<_>>();
                                let rows = if input.selection.is_none() {
                                    &[][..]
                                } else {
                                    &active
                                };
                                for (acc, vs) in
                                    [(&mut expected, &baseline[..]), (&mut actual, &args)]
                                {
                                    update(
                                        acc,
                                        active.len(),
                                        (!global).then_some(gids.as_slice()),
                                        rows,
                                        vs,
                                    );
                                }
                                let emit = |acc: &ColumnarAccs| {
                                    let v =
                                        &acc.emit_columns(0, 5, HashAggMode::Single).unwrap()[0];
                                    (0..5).map(|i| v.get_scalar(i)).collect::<Vec<_>>()
                                };
                                assert_eq!(
                                    emit(&actual),
                                    emit(&expected),
                                    "{case} {func:?} {ty:?}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn selected_predicates_skip_inactive_division_and_decimal_overflow() {
        let dt = DataType::Decimal(38, 0);
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", dt.clone(), false),
            Field::new("d", DataType::Int64, false),
        ]));
        let decimal = |v| ScalarValue::Decimal128(v, 38, 0);
        let batch = scalar_batch(
            schema.clone(),
            &[
                &[decimal(10i128.pow(38) - 1), decimal(2)],
                &[0i64.into(), 2i64.into()],
            ],
        );
        for predicate in [
            binary(col("v"), BinaryOp::Add, lit(decimal(1))).eq(lit(decimal(3))),
            binary(lit(4i64), BinaryOp::IntDiv, col("d")).eq(lit(2i64)),
        ] {
            let expr = goose_ir::sum(Expr::Case {
                operand: None,
                when_then: vec![(predicate, lit(1i64))],
                else_expr: None,
                data_type: DataType::Int64,
            });
            let spec = AggSpec::from_expr(&expr, &schema).unwrap();
            let input =
                batch
                    .clone()
                    .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                        false, true,
                    ])));
            let specs = vec![spec];
            let args = arguments(&specs, &input).unwrap();
            let mut acc = ColumnarAccs::new(Arc::new(specs));
            acc.push_group();
            update(&mut acc, 1, None, &[1], &args);
            assert_eq!(
                acc.emit_columns(0, 1, HashAggMode::Single).unwrap()[0].get_scalar(0),
                1i64.into()
            );
        }
    }

    #[test]
    fn conditional_arithmetic_is_lazy_on_errors_and_reuses_the_value_column() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = scalar_batch(schema.clone(), &[&[0i64.into(), 1i64.into(), 2i64.into()]]);
        let expr = |op| binary(col("v"), op, lit(1i64));
        for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
            assert!(simple_predicate(&expr(op)));
        }
        for op in [BinaryOp::IntDiv, BinaryOp::Mod] {
            assert!(!simple_predicate(&expr(op)));
        }
        let arg = |val| {
            goose_ir::sum(Expr::Case {
                operand: None,
                when_then: vec![(expr(BinaryOp::Sub).eq(lit(0i64)), val)],
                else_expr: None,
                data_type: DataType::Int64,
            })
        };
        for ordinary_first in [false, true] {
            let x = binary(goose_ir::col_ref(schema.field(0)), BinaryOp::Add, lit(1i64));
            let mut sums = [arg(x.clone()), goose_ir::sum(x)];
            if ordinary_first {
                sums.swap(0, 1);
            }
            let specs = sums.map(|e| AggSpec::from_expr(&e, &schema).unwrap());
            let inputs = arguments(&specs, &batch).unwrap();
            let (
                Argument::Filtered {
                    value: Value::Column(a),
                    ..
                },
                Argument::Ordinary(Some(b)),
            ) = (
                &inputs[usize::from(ordinary_first)],
                &inputs[usize::from(!ordinary_first)],
            )
            else {
                panic!("expected shared arithmetic")
            };
            assert!(Arc::ptr_eq(a, b));
        }
        let specs = [
            arg(col("v")),
            arg(binary(lit(2i64), BinaryOp::IntDiv, col("v"))),
            arg(col("v")),
        ]
        .iter()
        .map(|e| AggSpec::from_expr(e, &schema).unwrap())
        .collect::<Vec<_>>();
        let inputs = arguments(&specs, &batch).unwrap();
        let (
            Argument::Filtered {
                value: Value::Column(a),
                ..
            },
            Argument::Filtered {
                value: Value::Column(b),
                ..
            },
        ) = (&inputs[0], &inputs[2])
        else {
            panic!()
        };
        assert!(Arc::ptr_eq(a, b));
        let Argument::Filtered {
            value: Value::Compact { vector, .. },
            ..
        } = &inputs[1]
        else {
            panic!()
        };
        assert_eq!(vector.len(), 1);
        assert_eq!(vector.get_scalar(0), 2i64.into());
    }
}

#[cfg(test)]
mod mask_tests {
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::sum;

    use super::*;
    use crate::operators::tests::scalar_batch;
    #[test]
    fn conditional_sums_share_one_payload_and_keep_sparse_group_ids() {
        let dt = DataType::Decimal(10, 2);
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("v", dt.clone(), true),
        ]));
        let names: Vec<ScalarValue> = ["red", "green", "blue", "green", "unlisted", "red"]
            .into_iter()
            .map(Into::into)
            .collect();
        let vals = (0..6)
            .map(|n| {
                if n == 5 {
                    ScalarValue::Null(dt.clone())
                } else {
                    ScalarValue::Decimal128(n + 1, 10, 2)
                }
            })
            .collect::<Vec<_>>();
        let batch = scalar_batch(schema.clone(), &[&names, &vals]).with_selection(
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, false, true, true, true, true,
            ])),
        );
        let specs = Arc::new(
            ["red", "green", "blue"]
                .map(|k| {
                    AggSpec::from_expr(
                        &sum(Expr::Case {
                            operand: None,
                            when_then: vec![(col("s").eq(lit(k)), col("v"))],
                            else_expr: None,
                            data_type: dt.clone(),
                        }),
                        &schema,
                    )
                    .unwrap()
                })
                .to_vec(),
        );

        let routed = arguments(&specs, &batch).unwrap();
        assert!(matches!(routed[0], Argument::Filtered { .. }));
        let ordinary = specs
            .iter()
            .map(|s| {
                Argument::Ordinary(Some(
                    eval_expr(s.arg_expr.as_ref().unwrap(), &batch).unwrap(),
                ))
            })
            .collect::<Vec<_>>();
        let run = |args: &[Argument]| {
            let mut acc = ColumnarAccs::new(specs.clone());
            for _ in 0..3 {
                acc.push_group();
            }
            update(&mut acc, 3, Some(&[1, 0, 1]), &[0, 3, 5], args);
            update(&mut acc, 2, Some(&[2, 2]), &[2, 4], args);
            acc.emit_columns(0, 3, HashAggMode::Single).unwrap()
        };
        let scalars = |cols: Vec<Arc<Vector>>| -> Vec<Vec<ScalarValue>> {
            cols.into_iter()
                .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
                .collect()
        };
        assert_eq!(scalars(run(&routed)), scalars(run(&ordinary)));
    }
    #[test]
    fn equality_masks_respect_selection_nulls_and_duplicate_consumers() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let values = vec![
            "x".into(),
            "y".into(),
            "z".into(),
            ScalarValue::Null(DataType::Utf8),
            "y".into(),
            "other".into(),
        ];
        let batch = scalar_batch(schema.clone(), &[&values]).with_selection(
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, false, true, true, true, true,
            ])),
        );
        let specs = ["x", "y", "z", "y"].map(|k| {
            AggSpec::from_expr(
                &sum(Expr::Case {
                    operand: None,
                    when_then: vec![(lit(k).eq(col("s")), lit(1i64))],
                    else_expr: None,
                    data_type: DataType::Int64,
                }),
                &schema,
            )
            .unwrap()
        });

        let args = arguments(&specs, &batch).unwrap();
        for (arg, want) in args.iter().zip([0, 4, 2, 4]) {
            let Argument::Filtered { selected, .. } = arg else {
                panic!()
            };
            assert_eq!(selected.iter_selected().collect::<Vec<_>>(), vec![want]);
        }
    }

    #[test]
    fn int_ranges_share_expression_and_match_ordinary_case() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;

        let schema = Arc::new(Schema::new(vec![
            Field::new("ship", DataType::Int32, true),
            Field::new("sold", DataType::Int32, true),
        ]));
        let ship = [
            ScalarValue::Int32(20),
            ScalarValue::Int32(45),
            ScalarValue::Int32(75),
            ScalarValue::Int32(110),
            ScalarValue::Int32(180),
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Int32(30),
        ];
        let sold = [
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
        ];
        let batch = scalar_batch(schema.clone(), &[&ship, &sold]);
        let diff = binary(col("ship"), BinaryOp::Sub, col("sold"));
        let mk_case = |pred: Expr, else_zero: bool| {
            sum(Expr::Case {
                operand: None,
                when_then: vec![(pred, lit(1i64))],
                else_expr: else_zero.then(|| Box::new(lit(0i64))),
                data_type: DataType::Int64,
            })
        };
        let preds = [
            binary(diff.clone(), BinaryOp::LtEq, lit(30i32)),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(30i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(60i32)),
            ),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(60i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(90i32)),
            ),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(90i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(120i32)),
            ),
            binary(diff, BinaryOp::Gt, lit(120i32)),
        ];
        for else_zero in [true, false] {
            let specs = Arc::new(
                preds
                    .iter()
                    .map(|p| AggSpec::from_expr(&mk_case(p.clone(), else_zero), &schema).unwrap())
                    .collect::<Vec<_>>(),
            );

            let routed = arguments(&specs, &batch).unwrap();
            assert!(matches!(routed[0], Argument::Filtered { .. }));
            let ordinary = specs
                .iter()
                .map(|s| {
                    Argument::Ordinary(Some(
                        eval_expr(s.arg_expr.as_ref().unwrap(), &batch).unwrap(),
                    ))
                })
                .collect::<Vec<_>>();
            for global in [false, true] {
                let run = |args: &[Argument]| {
                    let mut acc = ColumnarAccs::new(specs.clone());
                    for _ in 0..3 {
                        acc.push_group();
                    }
                    let gids = [0u32, 0, 1, 1, 0, 2, 0];
                    update(&mut acc, 7, (!global).then_some(&gids), &[], args);
                    acc.emit_columns(0, 3, HashAggMode::Single).unwrap()
                };
                let scalars = |cols: Vec<Arc<Vector>>| -> Vec<Vec<ScalarValue>> {
                    cols.into_iter()
                        .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
                        .collect()
                };
                assert_eq!(scalars(run(&routed)), scalars(run(&ordinary)));
            }
        }
    }

    #[test]
    fn filtered_batch_int_ranges_skip_inactive_overflow_and_handle_empty_buckets() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;

        let schema = Arc::new(Schema::new(vec![
            Field::new("ship", DataType::Int32, true),
            Field::new("sold", DataType::Int32, true),
            Field::new("denom", DataType::Int32, true),
        ]));
        // Row 1 is INACTIVE and would overflow `i32::MIN - 1` if evaluated outside
        // `batch.selection`. Row 3 has `denom = 0` (active), guarded by `denom != 0`.
        let ship = [
            ScalarValue::Int32(20),
            ScalarValue::Int32(i32::MIN),
            ScalarValue::Int32(45),
            ScalarValue::Int32(75),
            ScalarValue::Null(DataType::Int32),
        ];
        let sold = [
            ScalarValue::Int32(0),
            ScalarValue::Int32(1),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
        ];
        let denom = [
            ScalarValue::Int32(2),
            ScalarValue::Int32(0),
            ScalarValue::Int32(5),
            ScalarValue::Int32(0),
            ScalarValue::Int32(1),
        ];
        let batch = scalar_batch(schema.clone(), &[&ship, &sold, &denom]).with_selection(
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true, true, true])),
        );
        let diff = binary(col("ship"), BinaryOp::Sub, col("sold"));
        let mk_case = |pred: Expr, else_zero: bool| {
            sum(Expr::Case {
                operand: None,
                when_then: vec![(pred, lit(1i64))],
                else_expr: else_zero.then(|| Box::new(lit(0i64))),
                data_type: DataType::Int64,
            })
        };
        let preds = [
            binary(diff.clone(), BinaryOp::LtEq, lit(30i32)),
            binary(
                binary(diff.clone(), BinaryOp::Gt, lit(30i32)),
                BinaryOp::And,
                binary(diff.clone(), BinaryOp::LtEq, lit(60i32)),
            ),
            // Empty bucket (0 hits) with `ELSE 0` must still mark `has_val = 1`.
            binary(diff, BinaryOp::Gt, lit(120i32)),
            // Guarded division on active rows must NOT cache or fail on row 3 (`denom = 0`).
            binary(
                binary(col("denom"), BinaryOp::NotEq, lit(0i32)),
                BinaryOp::And,
                binary(
                    binary(lit(10i32), BinaryOp::IntDiv, col("denom")),
                    BinaryOp::GtEq,
                    lit(2i32),
                ),
            ),
        ];
        let specs = Arc::new(
            preds
                .iter()
                .map(|p| AggSpec::from_expr(&mk_case(p.clone(), true), &schema).unwrap())
                .collect::<Vec<_>>(),
        );
        let routed = arguments(&specs, &batch).unwrap();
        assert!(
            routed
                .iter()
                .all(|a| matches!(a, Argument::Filtered { .. }))
        );
        let active_rows = [0usize, 2, 3, 4];
        let gids = [0u32, 0, 1, 2];
        let mut acc = ColumnarAccs::new(specs.clone());
        for _ in 0..3 {
            acc.push_group();
        }
        update(
            &mut acc,
            active_rows.len(),
            Some(&gids),
            &active_rows,
            &routed,
        );
        let got: Vec<Vec<ScalarValue>> = acc
            .emit_columns(0, 3, HashAggMode::Single)
            .unwrap()
            .into_iter()
            .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
            .collect();
        // Bucket 0 (<=30): row 0 -> group 0 = 1, group 1 = 0, group 2 = 0
        // Bucket 1 (31..60): row 2 -> group 0 = 1, group 1 = 0, group 2 = 0
        // Bucket 2 (>120, empty): all groups = 0 (not NULL!)
        // Bucket 3 (denom != 0 AND 10/denom >= 2): row 0 (10/2=5), row 2 (10/5=2), row 4 (10/1=10)
        //   -> group 0 = 2, group 1 = 0, group 2 = 1
        assert_eq!(
            got,
            vec![
                vec![1i64.into(), 0i64.into(), 0i64.into()],
                vec![1i64.into(), 0i64.into(), 0i64.into()],
                vec![0i64.into(), 0i64.into(), 0i64.into()],
                vec![2i64.into(), 0i64.into(), 1i64.into()],
            ]
        );
    }
}
