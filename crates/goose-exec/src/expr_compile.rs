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

//! Schema-checked expression programs backed by the vector evaluator.

use std::borrow::Cow;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::ExecError;
use crate::expr_eval;

/// Trusted logical optimizer proofs for the exact compiled input schema and output list.
/// Each nonempty flag vector must match its corresponding list in length and order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompileHints {
    non_null_slots: Vec<bool>,
    infallible_outputs: Vec<bool>,
}

impl CompileHints {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_non_null_slots(
        mut self,
        schema_len: usize,
        slots: impl IntoIterator<Item = usize>,
    ) -> Self {
        self.non_null_slots = vec![false; schema_len];
        for slot in slots {
            if let Some(flag) = self.non_null_slots.get_mut(slot) {
                *flag = true;
            }
        }
        self
    }

    pub fn with_infallible_outputs(mut self, flags: Vec<bool>) -> Self {
        self.infallible_outputs = flags;
        self
    }

    pub fn is_slot_non_null(&self, slot: usize) -> bool {
        self.non_null_slots.get(slot).copied().unwrap_or(false)
    }

    pub fn is_output_infallible(&self, index: usize) -> bool {
        self.infallible_outputs.get(index).copied().unwrap_or(false)
    }

    pub fn non_null_slots(&self) -> &[bool] {
        &self.non_null_slots
    }

    pub fn is_empty(&self) -> bool {
        !self.non_null_slots.contains(&true) && !self.infallible_outputs.contains(&true)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct BoundSlot {
    slot: usize,
    id: ColumnId,
    qualifier: Option<String>,
    name: String,
    data_type: DataType,
}

fn can_widen_same_family_losslessly(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    match (from.integer_bits(), to.integer_bits()) {
        (Some(fb), Some(tb)) => {
            if (from.is_signed_integer() && to.is_signed_integer())
                || (from.is_unsigned_integer() && to.is_unsigned_integer())
            {
                tb >= fb
            } else if from.is_unsigned_integer() && to.is_signed_integer() {
                tb > fb
            } else {
                false
            }
        }
        _ => matches!((from, to), (DataType::Float32, DataType::Float64)),
    }
}

fn check_declared_type(declared: &DataType, actual: &DataType) -> exn::Result<(), ExecError> {
    if *declared != DataType::Null && declared != actual {
        exn::bail!(ExecError::type_mismatch(format!(
            "Declared output type {declared} does not match evaluated type {actual}"
        )));
    }
    Ok(())
}

/// Substitutes already-checked non-literal children with synthetic typed columns so
/// `goose_function::type_check_expr` validates a parent node once without re-typing
/// (and potentially mutating) already-checked subtrees.
struct PlaceholderScope {
    fields: Vec<Field>,
    children: Vec<Expr>,
}

impl PlaceholderScope {
    fn new() -> Self {
        Self {
            fields: Vec::new(),
            children: Vec::new(),
        }
    }

    fn bind_placeholder(&mut self, child: Expr) -> Expr {
        let idx = self.children.len();
        let name = format!("__goose_p{idx}");
        let ty = child.get_type();
        self.fields.push(Field::new(name.clone(), ty.clone(), true));
        self.children.push(child);
        Expr::Column {
            id: ColumnId::UNBOUND,
            qualifier: None,
            name,
            data_type: ty,
        }
    }

    fn bind_checked_literal(&mut self, child: Expr) -> Expr {
        if matches!(child, Expr::Literal(_))
            || matches!(
                &child,
                Expr::UnaryExpr {
                    op: UnaryOp::Neg,
                    expr,
                    ..
                } if matches!(expr.as_ref(), Expr::Literal(_))
            )
        {
            return child;
        }
        self.bind_placeholder(child)
    }

    fn bind(&mut self, raw: &Expr, child: Expr) -> Expr {
        if matches!(raw, Expr::Literal(_))
            || (matches!(
                raw,
                Expr::UnaryExpr {
                    op: UnaryOp::Neg,
                    expr,
                    ..
                } if matches!(expr.as_ref(), Expr::Literal(_))
            ) && matches!(
                &child,
                Expr::UnaryExpr {
                    op: UnaryOp::Neg,
                    expr,
                    ..
                } if matches!(expr.as_ref(), Expr::Literal(_))
            ))
        {
            return child;
        }
        self.bind_placeholder(child)
    }

    fn check_parent(&self, node: Expr) -> exn::Result<Expr, ExecError> {
        let schema = Schema::new(self.fields.clone());
        let checked =
            goose_function::type_check_expr(node, &schema).map_err(ExecError::from_function)?;
        Ok(self.splice(checked))
    }

    fn splice(&self, expr: Expr) -> Expr {
        goose_ir::tree::transform_expr_up_infallible(expr, &mut |node| {
            if let Expr::Column {
                qualifier: None,
                ref name,
                ..
            } = node
                && let Some(rest) = name.strip_prefix("__goose_p")
                && let Ok(idx) = rest.parse::<usize>()
                && let Some(original) = self.children.get(idx)
            {
                return goose_ir::tree::Transformed::yes(original.clone());
            }
            goose_ir::tree::Transformed::no(node)
        })
        .data
    }
}

/// Validates that an expression tree is purely scalar, type-checks every node once against
/// `schema`, preserves supported lossless same-family numeric widening via explicit casts so
/// every evaluation path agrees on one authoritative output type, and rejects invalid literals
/// or mismatched declared types.
#[stacksafe::stacksafe]
fn prepare_scalar_expr(expr: &Expr, schema: &Schema) -> exn::Result<Expr, ExecError> {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            data_type,
        } => {
            let checked = goose_function::type_check_expr(
                Expr::Column {
                    id: *id,
                    qualifier: qualifier.clone(),
                    name: name.clone(),
                    data_type: DataType::Null,
                },
                schema,
            )
            .map_err(ExecError::from_function)?;
            check_declared_type(data_type, &checked.get_type())?;
            Ok(checked)
        }
        Expr::Literal(value) => {
            match value {
                ScalarValue::Decimal128(coeff, p, s) => {
                    goose_ir::decimal::checked_coefficient(*coeff, *p, *s)
                        .map_err(|e| exn::Exn::new(ExecError::from(e)))?;
                }
                ScalarValue::Null(DataType::Decimal(p, s)) => {
                    goose_ir::decimal::decimal_type((*p).into(), (*s).into())
                        .map_err(|e| exn::Exn::new(ExecError::from(e)))?;
                }
                _ => {}
            }
            Ok(Expr::Literal(value.clone()))
        }
        Expr::Alias { expr, name } => Ok(Expr::Alias {
            expr: Box::new(prepare_scalar_expr(expr, schema)?),
            name: name.clone(),
        }),
        Expr::Try(inner) => {
            // `prepare_scalar_expr` already rejects every non-scalar construct and UNNEST;
            // keep the checked inner tree intact without re-running `type_check_expr`.
            // Anchor the inner type with a no-op cast when `Expr::data_type(schema)` would
            // otherwise re-derive a wider type on empty-selection or error-recovery paths
            // (for example, `Int64 * UInt64` bound as `Decimal(20, 0)`).
            let inner = prepare_scalar_expr(inner, schema)?;
            let inner_ty = inner.get_type();
            let anchored = if inner_ty != DataType::Null
                && inner.data_type(schema).ok().as_ref() != Some(&inner_ty)
            {
                Expr::Cast {
                    expr: Box::new(inner),
                    data_type: inner_ty,
                }
            } else {
                inner
            };
            Ok(Expr::Try(Box::new(anchored)))
        }
        Expr::Cast { expr, data_type } => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(expr, prepare_scalar_expr(expr, schema)?);
            scope.check_parent(Expr::Cast {
                expr: Box::new(inner),
                data_type: data_type.clone(),
            })
        }
        Expr::TryCast { expr, data_type } => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(expr, prepare_scalar_expr(expr, schema)?);
            scope.check_parent(Expr::TryCast {
                expr: Box::new(inner),
                data_type: data_type.clone(),
            })
        }
        Expr::UnaryExpr {
            op,
            expr,
            data_type,
        } => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(expr, prepare_scalar_expr(expr, schema)?);
            let checked = scope.check_parent(Expr::UnaryExpr {
                op: *op,
                expr: Box::new(inner),
                data_type: DataType::Null,
            })?;
            if *data_type != goose_ir::unary(*op, (**expr).clone()).get_type() {
                check_declared_type(data_type, &checked.get_type())?;
            }
            Ok(checked)
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let l = prepare_scalar_expr(left, schema)?;
            let r = prepare_scalar_expr(right, schema)?;
            let lt = l.get_type();
            let rt = r.get_type();
            let mut scope = PlaceholderScope::new();
            let lp = scope.bind_checked_literal(l.clone());
            let rp = scope.bind_checked_literal(r.clone());
            let mut native = scope.check_parent(Expr::BinaryExpr {
                left: Box::new(lp),
                op: *op,
                right: Box::new(rp),
                data_type: DataType::Null,
            })?;
            let native_ty = native.get_type();
            if op.is_arithmetic()
                && !matches!(
                    native,
                    Expr::ScalarFunction {
                        func: ScalarFunc::DateAdd,
                        ..
                    }
                )
                && native_ty != DataType::Null
                && !native_ty.is_numeric()
                && !(native_ty == DataType::Date32
                    && matches!(op, BinaryOp::Add | BinaryOp::Sub)
                    && (lt == DataType::Null || rt == DataType::Null))
            {
                exn::bail!(ExecError::type_mismatch(format!(
                    "Arithmetic operator {op} requires numeric operands, got {lt} and {rt}"
                )));
            }
            if op.is_bitwise() && native_ty != DataType::Null && !native_ty.is_integer() {
                exn::bail!(ExecError::type_mismatch(format!(
                    "Bitwise operator {op} requires integer operands, got {lt} and {rt}"
                )));
            }
            let provisional = goose_ir::binary((**left).clone(), *op, (**right).clone()).get_type();
            if *data_type == DataType::Null || *data_type == native_ty || *data_type == provisional
            {
                return Ok(native);
            }
            // Allow explicit lossless widening within the same numeric family (integer -> wider
            // integer, float -> wider float), or genuine non-provisional fixed-point decimal
            // precision annotations matching the native scale (such as already-bound
            // `Int64 * UInt64 -> Decimal(20, 0)`), on ops whose kernel honors the declared output
            // type without altering division-by-zero semantics. Matches with `provisional` above
            // always defer to `native` so every public-builder expression produces identical types
            // and results whether bound before compilation or compiled directly.
            let supports_widening = matches!(
                op,
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Mod
            );
            if supports_widening
                && let (DataType::Decimal(dp, ds), DataType::Decimal(_, ns)) =
                    (data_type, &native_ty)
                && ds == ns
                && goose_ir::decimal::decimal_type((*dp).into(), (*ds).into()).is_ok()
                && let Expr::BinaryExpr {
                    data_type: ref mut out_dt,
                    ..
                } = native
            {
                *out_dt = DataType::Decimal(*dp, *ds);
                return Ok(native);
            }
            if supports_widening
                && can_widen_same_family_losslessly(&native_ty, data_type)
                && can_widen_same_family_losslessly(&lt, data_type)
                && can_widen_same_family_losslessly(&rt, data_type)
            {
                let mut w_scope = PlaceholderScope::new();
                let wl = w_scope.bind_placeholder(goose_function::coerce_to(l, data_type));
                let wr = w_scope.bind_placeholder(goose_function::coerce_to(r, data_type));
                let widened = w_scope.check_parent(Expr::BinaryExpr {
                    left: Box::new(wl),
                    op: *op,
                    right: Box::new(wr),
                    data_type: DataType::Null,
                })?;
                check_declared_type(data_type, &widened.get_type())?;
                return Ok(widened);
            }
            check_declared_type(data_type, &native_ty)?;
            Ok(native)
        }
        Expr::IsNull(inner) => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(inner, prepare_scalar_expr(inner, schema)?);
            scope.check_parent(Expr::IsNull(Box::new(inner)))
        }
        Expr::IsNotNull(inner) => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(inner, prepare_scalar_expr(inner, schema)?);
            scope.check_parent(Expr::IsNotNull(Box::new(inner)))
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let mut scope = PlaceholderScope::new();
            let expr = scope.bind_checked_literal(prepare_scalar_expr(expr, schema)?);
            let low = scope.bind_checked_literal(prepare_scalar_expr(low, schema)?);
            let high = scope.bind_checked_literal(prepare_scalar_expr(high, schema)?);
            scope.check_parent(Expr::Between {
                expr: Box::new(expr),
                negated: *negated,
                low: Box::new(low),
                high: Box::new(high),
            })
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let mut scope = PlaceholderScope::new();
            let expr = scope.bind(expr, prepare_scalar_expr(expr, schema)?);
            let mut items = Vec::with_capacity(list.len());
            for item in list {
                items.push(scope.bind(item, prepare_scalar_expr(item, schema)?));
            }
            scope.check_parent(Expr::InList {
                expr: Box::new(expr),
                list: items,
                negated: *negated,
            })
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => {
            let mut scope = PlaceholderScope::new();
            let operand = operand
                .as_deref()
                .map(|e| {
                    Ok::<_, exn::Exn<ExecError>>(Box::new(
                        scope.bind(e, prepare_scalar_expr(e, schema)?),
                    ))
                })
                .transpose()?;
            let mut branches = Vec::with_capacity(when_then.len());
            for (when, then) in when_then {
                branches.push((
                    scope.bind(when, prepare_scalar_expr(when, schema)?),
                    scope.bind(then, prepare_scalar_expr(then, schema)?),
                ));
            }
            let else_expr = else_expr
                .as_deref()
                .map(|e| {
                    Ok::<_, exn::Exn<ExecError>>(Box::new(
                        scope.bind(e, prepare_scalar_expr(e, schema)?),
                    ))
                })
                .transpose()?;
            let checked = scope.check_parent(Expr::Case {
                operand,
                when_then: branches,
                else_expr,
                data_type: DataType::Null,
            })?;
            check_declared_type(data_type, &checked.get_type())?;
            Ok(checked)
        }
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            if *func == ScalarFunc::Unnest {
                exn::bail!(ExecError::invalid_sql(
                    "Row-expanding function UNNEST is not supported in ExprCompiler"
                ));
            }
            let preserve_raw_literal = goose_function::FuncRegistry::get()
                .scalar(*func)
                .is_some_and(goose_function::ScalarFuncEntry::needs_argument_spans);
            let mut scope = PlaceholderScope::new();
            let mut checked_args = Vec::with_capacity(args.len());
            for arg in args {
                let prepared = prepare_scalar_expr(arg, schema)?;
                checked_args.push(if preserve_raw_literal {
                    scope.bind(arg, prepared)
                } else {
                    scope.bind_checked_literal(prepared)
                });
            }
            let checked = scope.check_parent(Expr::ScalarFunction {
                func: *func,
                args: checked_args,
                data_type: DataType::Null,
            })?;
            if *data_type != goose_ir::scalar_fn(*func, args.clone()).get_type() {
                check_declared_type(data_type, &checked.get_type())?;
            }
            Ok(checked)
        }
        other => exn::bail!(ExecError::invalid_sql(format!(
            "Unsupported expression in ExprCompiler: {other}"
        ))),
    }
}

fn collect_bound_slots(
    expr: &Expr,
    schema: &Schema,
    slots: &mut Vec<BoundSlot>,
) -> exn::Result<(), ExecError> {
    let mut missing = None;
    expr.any_expr(&mut |node| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = node
        {
            match schema.resolve_column(*id, qualifier.as_deref(), name) {
                Some(slot) => {
                    slots.push(BoundSlot {
                        slot,
                        id: *id,
                        qualifier: qualifier.clone(),
                        name: name.clone(),
                        data_type: schema.field(slot).data_type.clone(),
                    });
                }
                None => {
                    missing = Some(format!("Unresolved column {node}"));
                    return true;
                }
            }
        }
        false
    });
    if let Some(msg) = missing {
        exn::bail!(ExecError::invalid_sql(msg));
    }
    Ok(())
}

fn check_native_decimal_precision(
    col: &Vector,
    p: u8,
    s: i8,
    slot: usize,
) -> exn::Result<(), ExecError> {
    let limit = 10_u128.pow(u32::from(p));
    match col {
        Vector::Flat(FlatVector::Decimal128 { values, nulls, .. }) => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                    continue;
                }
                if v.unsigned_abs() >= limit {
                    exn::bail!(ExecError::overflow(format!(
                        "Decimal value at input slot {slot} overflows DECIMAL({p},{s})"
                    )));
                }
            }
            Ok(())
        }
        Vector::Constant(c) => match c.value {
            ScalarValue::Decimal128(v, ..) => {
                if v.unsigned_abs() >= limit {
                    exn::bail!(ExecError::overflow(format!(
                        "Decimal value at input slot {slot} overflows DECIMAL({p},{s})"
                    )));
                }
                Ok(())
            }
            ScalarValue::Null(DataType::Decimal(..)) => Ok(()),
            _ => Ok(()),
        },
        Vector::Dictionary(dict) => {
            check_native_decimal_precision(dict.values.as_ref(), p, s, slot)
        }
        _ => Ok(()),
    }
}

/// Matches native physical columns and `expr_eval`'s physical narrow-decimal widening
/// (`Flat(Int64)`, `Constant(Int64)`, or `Dictionary` backed directly by `Flat(Int64)`), enforcing
/// decimal coefficient precision bounds on both native and narrow storage so out-of-range inputs
/// cannot invalidate infallibility proofs.
fn validate_physical_column(
    col: &Vector,
    expected: &DataType,
    slot: usize,
) -> exn::Result<(), ExecError> {
    if col.data_type() == *expected {
        if let DataType::Decimal(p, s) = *expected {
            check_native_decimal_precision(col, p, s, slot)?;
        }
        return Ok(());
    }
    if let DataType::Decimal(p @ 1..=18, s) = *expected {
        let limit = 10_u64.pow(u32::from(p));
        let check_slice = |values: &[i64], nulls: Option<&goose_vector::Bitmap>| {
            for (i, &v) in values.iter().enumerate() {
                if nulls.is_some_and(|n| !n.is_set(i)) {
                    continue;
                }
                if v.unsigned_abs() >= limit {
                    exn::bail!(ExecError::overflow(format!(
                        "Narrow decimal value at input slot {slot} overflows DECIMAL({p},{s})"
                    )));
                }
            }
            Ok(())
        };
        match col {
            Vector::Flat(FlatVector::Int64 { values, nulls }) => {
                return check_slice(values.as_slice(), nulls.as_ref());
            }
            Vector::Constant(c) => match c.value {
                ScalarValue::Int64(v) => {
                    if v.unsigned_abs() >= limit {
                        exn::bail!(ExecError::overflow(format!(
                            "Narrow decimal value at input slot {slot} overflows DECIMAL({p},{s})"
                        )));
                    }
                    return Ok(());
                }
                ScalarValue::Null(DataType::Int64) => return Ok(()),
                _ => {}
            },
            Vector::Dictionary(dict) => {
                if let Vector::Flat(FlatVector::Int64 { values, nulls }) = dict.values.as_ref() {
                    return check_slice(values.as_slice(), nulls.as_ref());
                }
            }
            _ => {}
        }
    }
    exn::bail!(ExecError::type_mismatch(format!(
        "Expected physical vector compatible with {expected} at input slot {slot}, got {}",
        col.data_type()
    )));
}

fn resolve_active<'a>(
    batch: &'a RowVector,
    active: Option<&'a SelectivityVector>,
) -> exn::Result<Option<Cow<'a, SelectivityVector>>, ExecError> {
    if let Some(sel) = batch.selection.as_ref()
        && sel.len() != batch.num_rows
    {
        exn::bail!(ExecError::invalid_sql(format!(
            "Batch selection length {} does not match row count {}",
            sel.len(),
            batch.num_rows
        )));
    }
    if let Some(mask) = active
        && mask.len() != batch.num_rows
    {
        exn::bail!(ExecError::invalid_sql(format!(
            "Active selection length {} does not match row count {}",
            mask.len(),
            batch.num_rows
        )));
    }
    Ok(match (batch.selection.as_ref(), active) {
        (Some(bs), Some(mask)) if std::ptr::eq(bs, mask) => Some(Cow::Borrowed(bs)),
        (Some(bs), Some(mask)) => Some(Cow::Owned(bs.intersect(mask))),
        (Some(bs), None) => Some(Cow::Borrowed(bs)),
        (None, Some(mask)) => Some(Cow::Borrowed(mask)),
        (None, None) => None,
    })
}

/// Reusable expressions and their output properties for a fixed input schema.
#[derive(Debug, Clone)]
pub struct CompiledProgram {
    input_types: Vec<DataType>,
    bound_slots: Vec<BoundSlot>,
    exprs: Vec<Expr>,
    output_types: Vec<DataType>,
    output_infallible: Vec<bool>,
    all_infallible: bool,
}

impl CompiledProgram {
    pub fn len(&self) -> usize {
        self.exprs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.exprs.is_empty()
    }

    pub fn output_types(&self) -> &[DataType] {
        &self.output_types
    }

    pub fn is_infallible(&self) -> bool {
        self.all_infallible
    }

    pub fn is_output_infallible(&self, index: usize) -> bool {
        self.output_infallible.get(index).copied().unwrap_or(false)
    }

    fn validate_batch(&self, batch: &RowVector) -> exn::Result<(), ExecError> {
        let schema = &batch.schema;
        if schema.fields.len() != self.input_types.len()
            || batch.columns.len() != self.input_types.len()
        {
            exn::bail!(ExecError::type_mismatch(format!(
                "Expected {} input columns, got {} schema fields and {} column vectors",
                self.input_types.len(),
                schema.fields.len(),
                batch.columns.len()
            )));
        }
        for (i, ((field, col), ty)) in schema
            .fields
            .iter()
            .zip(&batch.columns)
            .zip(&self.input_types)
            .enumerate()
        {
            if field.data_type != *ty {
                exn::bail!(ExecError::type_mismatch(format!(
                    "Expected {ty} at input slot {i}, got {}",
                    field.data_type
                )));
            }
            validate_physical_column(col.as_ref(), ty, i)?;
        }
        for b in &self.bound_slots {
            if schema.resolve_column(b.id, b.qualifier.as_deref(), &b.name) != Some(b.slot)
                || schema.field(b.slot).data_type != b.data_type
            {
                exn::bail!(ExecError::type_mismatch(format!(
                    "Column {} no longer matches input slot {}",
                    b.name, b.slot
                )));
            }
        }
        Ok(())
    }

    fn single_expr(&self) -> exn::Result<&Expr, ExecError> {
        let [expr] = self.exprs.as_slice() else {
            exn::bail!(ExecError::internal(format!(
                "Expected one expression, got {}",
                self.len()
            )));
        };
        Ok(expr)
    }

    pub fn eval(&self, batch: &RowVector) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        self.eval_with_active(batch, batch.selection.as_ref())
    }

    pub fn eval_with_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        self.validate_batch(batch)?;
        let effective = resolve_active(batch, active)?;
        self.exprs
            .iter()
            .map(|expr| expr_eval::eval_expr_with_active(expr, batch, effective.as_deref()))
            .collect()
    }

    pub fn eval_one(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Arc<Vector>, ExecError> {
        let expr = self.single_expr()?;
        self.validate_batch(batch)?;
        let effective = resolve_active(batch, active)?;
        expr_eval::eval_expr_with_active(expr, batch, effective.as_deref())
    }

    pub fn eval_filter(&self, batch: &RowVector) -> exn::Result<SelectivityVector, ExecError> {
        self.eval_filter_with_active(batch, batch.selection.as_ref())
    }

    pub fn eval_filter_with_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let predicate = self.single_expr()?;
        if !matches!(
            self.output_types.as_slice(),
            [DataType::Boolean | DataType::Null]
        ) {
            exn::bail!(ExecError::type_mismatch(
                "Filter must return BOOLEAN or NULL"
            ));
        }
        self.validate_batch(batch)?;
        let effective = resolve_active(batch, active)?;
        expr_eval::eval_filter_with_active(predicate, batch, effective.as_deref())
    }
}

/// Resolves expression types and computes infallibility once per program.
pub struct ExprCompiler;

impl ExprCompiler {
    pub fn compile(
        exprs: &[Expr],
        schema: &Schema,
        hints: Option<&CompileHints>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        for field in &schema.fields {
            if let DataType::Decimal(p, s) = field.data_type {
                goose_ir::decimal::decimal_type(p.into(), s.into())
                    .map_err(|e| exn::Exn::new(ExecError::from(e)))?;
            }
        }
        if let Some(hints) = hints {
            if !hints.non_null_slots.is_empty() && hints.non_null_slots.len() != schema.fields.len()
            {
                exn::bail!(ExecError::invalid_sql(
                    "Non-null flags must match input width"
                ));
            }
            if !hints.infallible_outputs.is_empty() && hints.infallible_outputs.len() != exprs.len()
            {
                exn::bail!(ExecError::invalid_sql(
                    "Infallibility flags must match output count"
                ));
            }
        }
        let mut bound_slots = Vec::new();
        let mut checked_exprs = Vec::with_capacity(exprs.len());
        let mut output_types = Vec::with_capacity(exprs.len());
        let mut output_infallible = Vec::with_capacity(exprs.len());
        for (i, expr) in exprs.iter().enumerate() {
            let checked = prepare_scalar_expr(expr, schema)?;
            collect_bound_slots(&checked, schema, &mut bound_slots)?;
            output_types.push(checked.get_type());
            output_infallible.push(
                goose_function::expr_is_infallible(&checked, Some(schema))
                    || hints.is_some_and(|h| h.is_output_infallible(i)),
            );
            checked_exprs.push(checked);
        }
        bound_slots.sort_unstable();
        bound_slots.dedup();
        Ok(CompiledProgram {
            input_types: schema.fields.iter().map(|f| f.data_type.clone()).collect(),
            bound_slots,
            exprs: checked_exprs,
            output_types,
            all_infallible: output_infallible.iter().all(|&flag| flag),
            output_infallible,
        })
    }

    pub fn compile_one(
        expr: &Expr,
        schema: &Schema,
        hints: Option<&CompileHints>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        Self::compile(std::slice::from_ref(expr), schema, hints)
    }

    pub fn compile_filter(
        predicate: &Expr,
        schema: &Schema,
        hints: Option<&CompileHints>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        let program = Self::compile_one(predicate, schema, hints)?;
        if !matches!(program.output_types(), [DataType::Boolean | DataType::Null]) {
            exn::bail!(ExecError::type_mismatch(
                "Filter must return BOOLEAN or NULL"
            ));
        }
        Ok(program)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarFunc;
    use goose_ir::ScalarValue;
    use goose_ir::UnaryOp;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::col_with_id;
    use goose_ir::count_star;
    use goose_ir::is_null;
    use goose_ir::lit;
    use goose_vector::AlignedBuffer;
    use goose_vector::Bitmap;
    use goose_vector::DictionaryVector;

    use super::*;

    fn batch() -> RowVector {
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
        let values = [
            ScalarValue::Int64(4),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(2),
        ];
        let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
        RowVector::new(Arc::new(schema), vec![Arc::new(column)]).unwrap()
    }

    fn values(vector: &Vector) -> Vec<ScalarValue> {
        (0..vector.len()).map(|i| vector.get_scalar(i)).collect()
    }

    #[test]
    fn projections_and_filters_match_the_evaluator_with_and_without_hints() {
        let batch = batch();
        let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, true, true]));
        let selected = batch.clone().with_selection(active.clone());
        let exprs = [
            binary(col("n"), BinaryOp::Add, lit(1_i64)),
            binary(col("n"), BinaryOp::Gt, lit(0_i64)),
        ];
        let hints = CompileHints::new().with_infallible_outputs(vec![true, true]);
        let single = CompileHints::new().with_infallible_outputs(vec![true]);
        for hints in [None, Some(&hints)] {
            let program = ExprCompiler::compile(&exprs, &batch.schema, hints).unwrap();
            assert_eq!(program.bound_slots.len(), 1);
            assert_eq!(
                program.output_types(),
                &[DataType::Int64, DataType::Boolean]
            );
            let hints = hints.map(|_| &single);
            for input in [&batch, &selected] {
                let outputs = program.eval(input).unwrap();
                let mask = input.selection.as_ref();
                let explicit = program.eval_with_active(&batch, mask).unwrap();
                for (i, expr) in exprs.iter().enumerate() {
                    let expected = expr_eval::eval_expr(expr, input).unwrap();
                    let one = ExprCompiler::compile_one(expr, &batch.schema, hints).unwrap();
                    let result = one.eval_one(&batch, mask).unwrap();
                    for actual in [&outputs[i], &explicit[i], &result] {
                        assert_eq!(actual.data_type(), program.output_types()[i]);
                        assert_eq!(values(actual), values(&expected));
                    }
                }
                let filter = ExprCompiler::compile_filter(&exprs[1], &batch.schema, hints).unwrap();
                let actual = filter.eval_one(&batch, mask).unwrap();
                assert_eq!(actual.data_type(), filter.output_types()[0]);
                let expected = expr_eval::eval_filter(&exprs[1], input).unwrap();
                assert_eq!(filter.eval_filter(input).unwrap(), expected);
                assert_eq!(
                    filter.eval_filter_with_active(&batch, mask).unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn explicit_widening_and_try_preserve_single_pass_resolved_types() {
        let batch = batch();
        let widened = Expr::BinaryExpr {
            left: Box::new(lit(i32::MAX)),
            op: BinaryOp::Add,
            right: Box::new(lit(1_i32)),
            data_type: DataType::Int64,
        };
        let program = ExprCompiler::compile_one(&widened, &batch.schema, None).unwrap();
        assert_eq!(program.output_types(), &[DataType::Int64]);
        let actual = program.eval_one(&batch, None).unwrap();
        assert_eq!(actual.data_type(), DataType::Int64);
        assert_eq!(actual.get_scalar(0), ScalarValue::Int64(1 << 31));

        let try_widened = Expr::Try(Box::new(widened));
        let try_prog = ExprCompiler::compile_one(&try_widened, &batch.schema, None).unwrap();
        assert_eq!(try_prog.output_types(), &[DataType::Int64]);
        let empty_mask = SelectivityVector::empty(batch.num_rows);
        let actual = try_prog.eval_one(&batch, Some(&empty_mask)).unwrap();
        assert_eq!(actual.data_type(), DataType::Int64);

        // Wrapping Int64 * UInt64 in TRY (or compiling an already-bound tree from
        // `type_check_expr`) must preserve Decimal(20, 0) across compile, normal evaluation,
        // empty selection, and TRY error recovery.
        let mixed_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Int64, true),
            Field::new("u", DataType::UInt64, true),
        ]));
        let prod = binary(col("s"), BinaryOp::Mul, col("u"));
        let already_bound = goose_function::type_check_expr(prod.clone(), &mixed_schema).unwrap();
        assert_eq!(already_bound.get_type(), DataType::Decimal(20, 0));

        let plain = ExprCompiler::compile_one(&prod, &mixed_schema, None).unwrap();
        let recompiled = ExprCompiler::compile_one(&already_bound, &mixed_schema, None).unwrap();
        let wrapped =
            ExprCompiler::compile_one(&Expr::Try(Box::new(prod.clone())), &mixed_schema, None)
                .unwrap();
        let wrapped_bound =
            ExprCompiler::compile_one(&Expr::Try(Box::new(already_bound)), &mixed_schema, None)
                .unwrap();
        let abs_wrapped = ExprCompiler::compile_one(
            &Expr::ScalarFunction {
                func: ScalarFunc::Abs,
                args: vec![prod],
                data_type: DataType::Null,
            },
            &mixed_schema,
            None,
        )
        .unwrap();
        assert_eq!(plain.output_types(), &[DataType::Decimal(20, 0)]);
        assert_eq!(recompiled.output_types(), &[DataType::Decimal(20, 0)]);
        assert_eq!(wrapped.output_types(), &[DataType::Decimal(20, 0)]);
        assert_eq!(wrapped_bound.output_types(), &[DataType::Decimal(20, 0)]);
        assert_eq!(abs_wrapped.output_types(), &[DataType::Decimal(20, 0)]);
        assert!(wrapped.is_infallible());
        assert!(wrapped_bound.is_infallible());

        let mixed_batch = RowVector::new(
            Arc::clone(&mixed_schema),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[ScalarValue::Int64(3), ScalarValue::Int64(i64::MAX)],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::UInt64,
                        &[ScalarValue::UInt64(7), ScalarValue::UInt64(u64::MAX)],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        let only_first = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false]));
        let mixed_empty = SelectivityVector::empty(mixed_batch.num_rows);
        for prog in [&wrapped, &wrapped_bound] {
            let empty_out = prog.eval_one(&mixed_batch, Some(&mixed_empty)).unwrap();
            assert_eq!(empty_out.data_type(), DataType::Decimal(20, 0));

            let ok_out = prog.eval_one(&mixed_batch, Some(&only_first)).unwrap();
            assert_eq!(ok_out.data_type(), DataType::Decimal(20, 0));
            assert_eq!(ok_out.get_scalar(0), ScalarValue::Decimal128(21, 20, 0));

            // Row 1 overflows Decimal(20, 0), forcing TRY's error-recovery path.
            let recovered = prog.eval_one(&mixed_batch, None).unwrap();
            assert_eq!(recovered.data_type(), DataType::Decimal(20, 0));
            assert_eq!(
                values(&recovered),
                vec![
                    ScalarValue::Decimal128(21, 20, 0),
                    ScalarValue::Null(DataType::Decimal(20, 0)),
                ]
            );
        }
        let recompiled_ok = recompiled
            .eval_one(&mixed_batch, Some(&only_first))
            .unwrap();
        assert_eq!(recompiled_ok.data_type(), DataType::Decimal(20, 0));
        assert_eq!(
            recompiled_ok.get_scalar(0),
            ScalarValue::Decimal128(21, 20, 0)
        );

        // Unary-negative literal preserved in ROUND(Decimal(8, 2), -1) -> Decimal(8, 0),
        // and Date32 +/- NULL resolves cleanly to Date32.
        let special_schema = Arc::new(Schema::new(vec![
            Field::new("dec", DataType::Decimal(8, 2), true),
            Field::new("dt", DataType::Date32, true),
        ]));
        let special_batch = RowVector::new(
            Arc::clone(&special_schema),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Decimal(8, 2),
                        &[ScalarValue::Decimal128(12_345, 8, 2)],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(&DataType::Date32, &[ScalarValue::Date32(10)]).unwrap(),
                ),
            ],
        )
        .unwrap();
        let round_neg = Expr::ScalarFunction {
            func: ScalarFunc::Round,
            args: vec![
                col("dec"),
                Expr::UnaryExpr {
                    op: UnaryOp::Neg,
                    expr: Box::new(lit(1_i64)),
                    data_type: DataType::Null,
                },
            ],
            data_type: DataType::Null,
        };
        let round_prog = ExprCompiler::compile_one(&round_neg, &special_schema, None).unwrap();
        assert_eq!(round_prog.output_types(), &[DataType::Decimal(8, 0)]);
        let round_out = round_prog.eval_one(&special_batch, None).unwrap();
        assert_eq!(round_out.data_type(), DataType::Decimal(8, 0));
        assert_eq!(round_out.get_scalar(0), ScalarValue::Decimal128(120, 8, 0));

        for op in [BinaryOp::Add, BinaryOp::Sub] {
            let date_null = binary(col("dt"), op, lit(ScalarValue::Null(DataType::Null)));
            let prog = ExprCompiler::compile_one(&date_null, &special_schema, None).unwrap();
            assert_eq!(prog.output_types(), &[DataType::Date32]);
            let out = prog.eval_one(&special_batch, None).unwrap();
            assert_eq!(out.data_type(), DataType::Date32);
            assert_eq!(out.get_scalar(0), ScalarValue::Null(DataType::Date32));
        }

        // Explicit identity CAST preserves non-literal status inside parent CASE/binary nodes
        // so contextual literal narrowing cannot downgrade Int64 to Int32.
        let case_schema = Arc::new(Schema::new(vec![
            Field::new("flag", DataType::Boolean, true),
            Field::new("i32_col", DataType::Int32, true),
        ]));
        let case_expr = Expr::Case {
            operand: None,
            when_then: vec![(col("flag"), col("i32_col"))],
            else_expr: Some(Box::new(Expr::Cast {
                expr: Box::new(lit(1_i64)),
                data_type: DataType::Int64,
            })),
            data_type: DataType::Null,
        };
        let added = binary(case_expr, BinaryOp::Add, lit(1_i32));
        let case_prog = ExprCompiler::compile_one(&added, &case_schema, None).unwrap();
        assert_eq!(case_prog.output_types(), &[DataType::Int64]);
        let case_batch = RowVector::new(
            Arc::clone(&case_schema),
            vec![
                Arc::new(
                    Vector::from_scalars(&DataType::Boolean, &[ScalarValue::Boolean(true)])
                        .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(i32::MAX)])
                        .unwrap(),
                ),
            ],
        )
        .unwrap();
        let case_out = case_prog.eval_one(&case_batch, None).unwrap();
        assert_eq!(case_out.data_type(), DataType::Int64);
        assert_eq!(
            case_out.get_scalar(0),
            ScalarValue::Int64(i64::from(i32::MAX) + 1)
        );

        // Public IR builders (`scalar_fn`, `binary`) attach provisional types before column
        // binding; ExprCompiler must accept them while still rejecting explicit mismatches.
        let coal_builder = goose_ir::scalar_fn(ScalarFunc::Coalesce, vec![col("n"), lit(0_i32)]);
        let coal_prog = ExprCompiler::compile_one(&coal_builder, &batch.schema, None).unwrap();
        assert_eq!(coal_prog.output_types(), &[DataType::Int64]);
        let date_sub = binary(
            lit(ScalarValue::Date32(10)),
            BinaryOp::Sub,
            lit(ScalarValue::Date32(3)),
        );
        let date_sub_prog = ExprCompiler::compile_one(&date_sub, &batch.schema, None).unwrap();
        assert_eq!(date_sub_prog.output_types(), &[DataType::Int64]);
        let date_sub_out = date_sub_prog.eval_one(&batch, None).unwrap();
        assert_eq!(date_sub_out.get_scalar(0), ScalarValue::Int64(7));

        // Unary negation wrapping a public builder with provisional metadata compiles cleanly.
        let neg_coal = goose_ir::unary(UnaryOp::Neg, coal_builder);
        let neg_coal_prog = ExprCompiler::compile_one(&neg_coal, &batch.schema, None).unwrap();
        assert_eq!(neg_coal_prog.output_types(), &[DataType::Int64]);
        assert_eq!(
            neg_coal_prog.eval_one(&batch, None).unwrap().get_scalar(0),
            ScalarValue::Int64(-4)
        );

        // ROUND with an identity-cast literal preserves scale inference (`Decimal(3, 0)`).
        let round_cast_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal(3, 2),
            true,
        )]));
        let round_cast_batch = RowVector::new(
            Arc::clone(&round_cast_schema),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Decimal(3, 2),
                    &[ScalarValue::Decimal128(999, 3, 2)],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let round_cast = goose_ir::scalar_fn(
            ScalarFunc::Round,
            vec![
                col("d"),
                Expr::Cast {
                    expr: Box::new(lit(0_i64)),
                    data_type: DataType::Int64,
                },
            ],
        );
        let round_cast_prog =
            ExprCompiler::compile_one(&round_cast, &round_cast_schema, None).unwrap();
        assert_eq!(round_cast_prog.output_types(), &[DataType::Decimal(3, 0)]);
        let round_cast_out = round_cast_prog.eval_one(&round_cast_batch, None).unwrap();
        assert_eq!(round_cast_out.data_type(), DataType::Decimal(3, 0));
        assert_eq!(
            round_cast_out.get_scalar(0),
            ScalarValue::Decimal128(10, 3, 0)
        );

        // Explicit widening applies when the declared output type overrides the provisional
        // builder type (here a bound Int32 COALESCE operand widened explicitly to Int64), while
        // raw public-builder expressions with provisional metadata (`COALESCE(x: Float32, 0_f64)
        // + 1_f32`) agree identically with pre-bound `type_check_expr`.
        let i32_schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let i32_batch = RowVector::new(
            Arc::clone(&i32_schema),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(i32::MAX)]).unwrap(),
            )],
        )
        .unwrap();
        let bound_coal_i32 = goose_function::type_check_expr(
            goose_ir::scalar_fn(ScalarFunc::Coalesce, vec![col("n"), lit(0_i64)]),
            &i32_schema,
        )
        .unwrap();
        assert_eq!(bound_coal_i32.get_type(), DataType::Int32);
        let wide_coal_add = Expr::BinaryExpr {
            left: Box::new(bound_coal_i32),
            op: BinaryOp::Add,
            right: Box::new(lit(1_i32)),
            data_type: DataType::Int64,
        };
        let wide_coal_prog = ExprCompiler::compile_one(&wide_coal_add, &i32_schema, None).unwrap();
        assert_eq!(wide_coal_prog.output_types(), &[DataType::Int64]);
        let wide_coal_out = wide_coal_prog.eval_one(&i32_batch, None).unwrap();
        assert_eq!(wide_coal_out.data_type(), DataType::Int64);
        assert_eq!(
            wide_coal_out.get_scalar(0),
            ScalarValue::Int64(i64::from(i32::MAX) + 1)
        );

        let f32_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float32, true)]));
        let f32_batch = RowVector::new(
            Arc::clone(&f32_schema),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Float32, &[ScalarValue::Float32(16_777_216.0)])
                    .unwrap(),
            )],
        )
        .unwrap();
        let raw_f32_add = binary(
            goose_ir::scalar_fn(ScalarFunc::Coalesce, vec![col("x"), lit(0.0_f64)]),
            BinaryOp::Add,
            lit(1.0_f32),
        );
        let bound_f32_add =
            goose_function::type_check_expr(raw_f32_add.clone(), &f32_schema).unwrap();
        let raw_f32_prog = ExprCompiler::compile_one(&raw_f32_add, &f32_schema, None).unwrap();
        let bound_f32_prog = ExprCompiler::compile_one(&bound_f32_add, &f32_schema, None).unwrap();
        assert_eq!(raw_f32_prog.output_types(), &[DataType::Float32]);
        assert_eq!(bound_f32_prog.output_types(), &[DataType::Float32]);
        assert_eq!(
            raw_f32_prog
                .eval_one(&f32_batch, None)
                .unwrap()
                .get_scalar(0),
            ScalarValue::Float32(16_777_216.0)
        );
        assert_eq!(
            bound_f32_prog
                .eval_one(&f32_batch, None)
                .unwrap()
                .get_scalar(0),
            ScalarValue::Float32(16_777_216.0)
        );

        // Provisional decimal precision from public builders must NOT override the wider bound
        // decimal precision (`COALESCE(d: Decimal(5,0), 0::Decimal(1,0)) + 1::Decimal(1,0)`).
        let dec5_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal(5, 0),
            true,
        )]));
        let dec5_batch = RowVector::new(
            Arc::clone(&dec5_schema),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Decimal(5, 0),
                    &[ScalarValue::Decimal128(100, 5, 0)],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let prov_dec_add = binary(
            goose_ir::scalar_fn(
                ScalarFunc::Coalesce,
                vec![col("d"), lit(ScalarValue::Decimal128(0, 1, 0))],
            ),
            BinaryOp::Add,
            lit(ScalarValue::Decimal128(1, 1, 0)),
        );
        let prov_dec_prog = ExprCompiler::compile_one(&prov_dec_add, &dec5_schema, None).unwrap();
        assert_eq!(prov_dec_prog.output_types(), &[DataType::Decimal(6, 0)]);
        let prov_dec_out = prov_dec_prog.eval_one(&dec5_batch, None).unwrap();
        assert_eq!(prov_dec_out.data_type(), DataType::Decimal(6, 0));
        assert_eq!(
            prov_dec_out.get_scalar(0),
            ScalarValue::Decimal128(101, 6, 0)
        );

        // Comparisons and BETWEEN preserve checked identity-cast temporal string literals.
        let ts_schema = Arc::new(Schema::new(vec![Field::new(
            "ts",
            DataType::TimestampMicros,
            true,
        )]));
        let ts_batch = RowVector::new(
            Arc::clone(&ts_schema),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::TimestampMicros,
                    &[ScalarValue::TimestampMicros(0)],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let ts_lit = Expr::Cast {
            expr: Box::new(lit("1970-01-01 00:00:00")),
            data_type: DataType::Utf8,
        };
        let ts_eq = binary(col("ts"), BinaryOp::Eq, ts_lit.clone());
        let ts_eq_prog = ExprCompiler::compile_filter(&ts_eq, &ts_schema, None).unwrap();
        assert_eq!(ts_eq_prog.eval_filter(&ts_batch).unwrap().active_count(), 1);
        let ts_between = Expr::Between {
            expr: Box::new(col("ts")),
            negated: false,
            low: Box::new(ts_lit.clone()),
            high: Box::new(ts_lit),
        };
        let ts_between_prog = ExprCompiler::compile_filter(&ts_between, &ts_schema, None).unwrap();
        assert_eq!(
            ts_between_prog
                .eval_filter(&ts_batch)
                .unwrap()
                .active_count(),
            1
        );
    }

    #[test]
    fn rejects_unsound_types_invalid_literals_boolean_arithmetic_and_narrowing_div() {
        let schema = Schema::new(vec![
            Field::new("x", DataType::Float64, true),
            Field::new("n", DataType::Int64, true),
        ]);
        for bad in [
            Expr::UnaryExpr {
                op: UnaryOp::Neg,
                expr: Box::new(lit(1_i32)),
                data_type: DataType::Int64,
            },
            Expr::ScalarFunction {
                func: ScalarFunc::Abs,
                args: vec![lit(1_i32)],
                data_type: DataType::Int64,
            },
            Expr::BinaryExpr {
                left: Box::new(lit(1_i32)),
                op: BinaryOp::IntDiv,
                right: Box::new(lit(1_i32)),
                data_type: DataType::Int64,
            },
            Expr::BinaryExpr {
                left: Box::new(lit(1_i16)),
                op: BinaryOp::Div,
                right: Box::new(lit(0_i16)),
                data_type: DataType::Float32,
            },
            Expr::BinaryExpr {
                left: Box::new(lit(true)),
                op: BinaryOp::Add,
                right: Box::new(lit(true)),
                data_type: DataType::Null,
            },
            Expr::UnaryExpr {
                op: UnaryOp::Not,
                expr: Box::new(lit(1_i64)),
                data_type: DataType::Boolean,
            },
        ] {
            assert_eq!(
                ExprCompiler::compile_one(&bad, &schema, None)
                    .unwrap_err()
                    .code,
                ErrorCode::TypeMismatch
            );
        }

        // Out-of-precision decimal literals must be rejected before infallibility proofs.
        let bad_dec = binary(
            lit(ScalarValue::Decimal128(99, 1, 0)),
            BinaryOp::Add,
            lit(ScalarValue::Decimal128(1, 1, 0)),
        );
        assert_eq!(
            ExprCompiler::compile_one(&bad_dec, &schema, None)
                .unwrap_err()
                .code,
            ErrorCode::Overflow
        );

        // Invalid decimal precision/scale in schema must return an error instead of panicking.
        let bad_dec_schema = Schema::new(vec![Field::new("d", DataType::Decimal(10, -1), true)]);
        let round_bad = goose_ir::scalar_fn(ScalarFunc::Round, vec![col("d"), lit(1_i64)]);
        assert!(ExprCompiler::compile_one(&round_bad, &bad_dec_schema, None).is_err());

        let floor_x = Expr::ScalarFunction {
            func: ScalarFunc::Floor,
            args: vec![col("x")],
            data_type: DataType::Null,
        };
        let prog = ExprCompiler::compile_one(&floor_x, &schema, None).unwrap();
        assert_eq!(prog.output_types(), &[DataType::Float64]);
        assert_eq!(
            ExprCompiler::compile_filter(&floor_x, &schema, None)
                .unwrap_err()
                .code,
            ErrorCode::TypeMismatch
        );

        let coalesce = Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args: vec![col("n"), lit(0_i32)],
            data_type: DataType::Null,
        };
        let prog = ExprCompiler::compile_one(&coalesce, &schema, None).unwrap();
        assert_eq!(prog.output_types(), &[DataType::Int64]);
    }

    #[test]
    fn validation_reaches_nested_inputs_even_with_proofs() {
        let schema = &batch().schema;
        let hints = CompileHints::new().with_infallible_outputs(vec![true]);
        let abs = |args| Expr::ScalarFunction {
            func: ScalarFunc::Abs,
            args,
            data_type: DataType::Int64,
        };
        let unnest = Expr::ScalarFunction {
            func: ScalarFunc::Unnest,
            args: vec![col("n")],
            data_type: DataType::Null,
        };
        for expr in [
            col("missing"),
            count_star(),
            unnest,
            Expr::OuterColumn {
                id: ColumnId::UNBOUND,
                qualifier: None,
                name: "n".into(),
                data_type: DataType::Int64,
                nullable: true,
                depth: 1,
            },
            Expr::Grouping(vec![col("n")]),
            abs(vec![]),
            abs(vec![col("n"), col("n")]),
            abs(vec![count_star()]),
        ] {
            let err = ExprCompiler::compile_one(&expr, schema, Some(&hints)).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidSql);
            assert!(ExprCompiler::compile_filter(&is_null(expr), schema, None).is_err());
        }
    }

    #[test]
    fn every_evaluation_checks_width_types_physical_vectors_and_bindings() {
        let schema = &batch().schema;
        let program = ExprCompiler::compile_filter(&is_null(col("n")), schema, None).unwrap();
        for fields in [
            vec![],
            vec![Field::new("n", DataType::Utf8, true)],
            vec![Field::new("n", DataType::Null, true)],
            vec![Field::new("renamed", DataType::Int64, true)],
        ] {
            let input = RowVector::empty(Arc::new(Schema::new(fields)));
            assert_eq!(
                program.eval(&input).unwrap_err().code,
                ErrorCode::TypeMismatch
            );
            assert!(program.eval_one(&input, None).is_err());
            assert!(program.eval_filter(&input).is_err());
        }
        // Physical column vector type mismatch even when schema metadata matches.
        let bad_col =
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("x".into())]).unwrap();
        let bad_batch = RowVector::new(Arc::clone(schema), vec![Arc::new(bad_col)]).unwrap();
        assert_eq!(
            program.eval(&bad_batch).unwrap_err().code,
            ErrorCode::TypeMismatch
        );

        // Narrow decimal physical Flat(Int64) storage remains accepted for Decimal(p <= 18, s),
        // while Dictionary(Constant(Int64)) is rejected because eval_expr only widens Flat(Int64).
        let dec_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal(10, 2),
            true,
        )]));
        let narrow_col =
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(125)]).unwrap();
        let narrow_batch =
            RowVector::new(Arc::clone(&dec_schema), vec![Arc::new(narrow_col)]).unwrap();
        let dec_prog = ExprCompiler::compile_one(&col("d"), &dec_schema, None).unwrap();
        let out = dec_prog.eval_one(&narrow_batch, None).unwrap();
        assert_eq!(out.data_type(), DataType::Decimal(10, 2));

        let bad_dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0_u32]),
            values: Arc::new(Vector::new_constant(ScalarValue::Int64(125), 1)),
            nulls: None,
        });
        let bad_dict_batch =
            RowVector::new(Arc::clone(&dec_schema), vec![Arc::new(bad_dict)]).unwrap();
        assert_eq!(
            dec_prog.eval_one(&bad_dict_batch, None).unwrap_err().code,
            ErrorCode::TypeMismatch
        );

        // Out-of-precision narrow decimal storage must be rejected before evaluation so it cannot
        // violate infallible decimal addition proofs.
        let tight_dec_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal(1, 0),
            true,
        )]));
        let tight_sum = binary(col("d"), BinaryOp::Add, col("d"));
        let tight_prog = ExprCompiler::compile_one(&tight_sum, &tight_dec_schema, None).unwrap();
        assert!(tight_prog.is_infallible());
        let overflow_const = RowVector::new(
            Arc::clone(&tight_dec_schema),
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(99), 1))],
        )
        .unwrap();
        assert_eq!(
            tight_prog.eval_one(&overflow_const, None).unwrap_err().code,
            ErrorCode::Overflow
        );
        let overflow_flat = RowVector::new(
            Arc::clone(&tight_dec_schema),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(99)]).unwrap(),
            )],
        )
        .unwrap();
        assert_eq!(
            tight_prog.eval_one(&overflow_flat, None).unwrap_err().code,
            ErrorCode::Overflow
        );
        // Out-of-precision native Decimal128 storage must also be rejected before evaluation.
        let overflow_native_const = RowVector::new(
            Arc::clone(&tight_dec_schema),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Decimal128(99, 1, 0),
                1,
            ))],
        )
        .unwrap();
        assert_eq!(
            tight_prog
                .eval_one(&overflow_native_const, None)
                .unwrap_err()
                .code,
            ErrorCode::Overflow
        );
        let overflow_native_flat = RowVector::new(
            Arc::clone(&tight_dec_schema),
            vec![Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[99_i128]),
                precision: 1,
                scale: 0,
                nulls: None,
            }))],
        )
        .unwrap();
        assert_eq!(
            tight_prog
                .eval_one(&overflow_native_flat, None)
                .unwrap_err()
                .code,
            ErrorCode::Overflow
        );

        let column = col_with_id(ColumnId(1), None, "n", DataType::Int64);
        let program = ExprCompiler::compile_one(&column, schema, None).unwrap();
        let rebound = schema.field(0).clone().with_id(ColumnId(2));
        let input = RowVector::empty(Arc::new(Schema::new(vec![rebound])));
        assert!(program.eval(&input).is_err());
    }

    #[test]
    fn active_mask_length_and_batch_selection_intersection_are_enforced() {
        let batch = batch();
        let sel = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, false]));
        let selected = batch.clone().with_selection(sel);
        let pred = binary(col("n"), BinaryOp::Gt, lit(0_i64));
        let filter = ExprCompiler::compile_filter(&pred, &batch.schema, None).unwrap();

        // Explicit mask selecting row 2 must NOT reactivate row 2 filtered out by batch.selection.
        let other = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, false, true]));
        let res = filter
            .eval_filter_with_active(&selected, Some(&other))
            .unwrap();
        assert_eq!(res.active_count(), 0);

        // Wrong mask length returns a clean error instead of panicking.
        let wrong_len = SelectivityVector::all(batch.num_rows + 2);
        assert_eq!(
            filter
                .eval_filter_with_active(&batch, Some(&wrong_len))
                .unwrap_err()
                .code,
            ErrorCode::InvalidSql
        );
        assert_eq!(
            filter.eval_one(&batch, Some(&wrong_len)).unwrap_err().code,
            ErrorCode::InvalidSql
        );
    }

    #[test]
    fn filter_type_and_hint_dimensions_are_checked() {
        let schema = &batch().schema;
        assert!(ExprCompiler::compile_filter(&lit(1_i64), schema, None).is_err());
        // Even a program compiled via compile_one cannot bypass the filter contract.
        let non_bool =
            ExprCompiler::compile_one(&lit(ScalarValue::Null(DataType::Int64)), schema, None)
                .unwrap();
        assert_eq!(
            non_bool.eval_filter(&batch()).unwrap_err().code,
            ErrorCode::TypeMismatch
        );
        let null = lit(ScalarValue::Null(DataType::Null));
        assert!(ExprCompiler::compile_filter(&null, schema, None).is_ok());
        for hints in [
            CompileHints::new().with_non_null_slots(2, [1]),
            CompileHints::new().with_infallible_outputs(vec![false, false]),
        ] {
            assert!(ExprCompiler::compile_one(&col("n"), schema, Some(&hints)).is_err());
        }
    }

    #[test]
    fn hints_extend_static_proofs_by_output_index() {
        let schema = &batch().schema;
        let exprs = [col("n"), binary(col("n"), BinaryOp::Add, lit(1_i64))];
        let program = ExprCompiler::compile(&exprs, schema, None).unwrap();
        assert!(!program.is_infallible());
        assert!(program.is_output_infallible(0));
        assert!(!program.is_output_infallible(1));
        assert!(CompileHints::new().is_empty());
        let hints = CompileHints::new()
            .with_non_null_slots(1, [0, 3])
            .with_infallible_outputs(vec![false, true]);
        assert!(!hints.is_empty());
        assert_eq!(hints.non_null_slots(), &[true]);
        assert!(hints.is_slot_non_null(0));
        assert!(!hints.is_slot_non_null(3));
        let program = ExprCompiler::compile(&exprs, schema, Some(&hints)).unwrap();
        assert!(program.is_infallible());
        assert!(!program.is_output_infallible(2));
    }

    #[test]
    fn single_output_methods_reject_empty_and_multi_output_programs() {
        let batch = batch();
        for exprs in [vec![], vec![col("n"), col("n")]] {
            let program = ExprCompiler::compile(&exprs, &batch.schema, None).unwrap();
            assert_eq!(program.is_empty(), exprs.is_empty());
            assert!(program.eval_one(&batch, None).is_err());
            assert!(program.eval_filter(&batch).is_err());
        }
    }
}
