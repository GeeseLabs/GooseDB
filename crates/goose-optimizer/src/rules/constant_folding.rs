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

use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_exprs;
use goose_ir::transform_plan_up;

use super::bindings::total;
use crate::OptimizerRule;
use crate::SUBTREE_CONSTANT_FOLDING;

/// Evaluates constant expressions via 1-row `FuncRegistry` evaluation and simplifies
/// boolean/arithmetic algebraic identities.
pub struct ConstantFolding;

impl OptimizerRule for ConstantFolding {
    fn name(&self) -> &'static str {
        "ConstantFolding"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let res = transform_plan_up(plan, &mut |node| {
            let mut cached_schema: Option<goose_ir::Schema> = None;
            let input_schema = || -> goose_ir::Schema {
                let inputs = node.children();
                match inputs.as_slice() {
                    [] => node.schema(),
                    [one] => one.schema(),
                    [left, right] => left.schema().merge(&right.schema()),
                    _ => node.schema(),
                }
            };
            if matches!(
                node,
                LogicalPlan::Limit { .. }
                    | LogicalPlan::WithCtes { .. }
                    | LogicalPlan::CteRef { .. }
                    | LogicalPlan::Union { .. }
            ) {
                return Ok(Transformed::no(node));
            }
            let schema = cached_schema.get_or_insert_with(input_schema).clone();
            let expr_res = transform_plan_exprs(node, &mut |expr| simplify(expr, &schema, true))?;
            Ok(expr_res)
        })?;
        Ok((res.data, res.transformed))
    }

    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let root_id = memo.intern(&plan);
        let (plan, changed, _) = self.optimize_with_memo_id(plan, root_id, stats, memo)?;
        Ok((plan, changed))
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        let (res, out_id) = memo.rewrite_lazy_with_id_opt(
            plan,
            root_id,
            goose_ir::memo::ScopeId::EMPTY,
            Some((SUBTREE_CONSTANT_FOLDING, false)),
            goose_ir::memo::PlanFeatures::EMPTY,
            &mut |node, node_id, child_ids, memo, _scope, _env| {
                let skip = matches!(
                    &node,
                    LogicalPlan::Limit { .. }
                        | LogicalPlan::WithCtes { .. }
                        | LogicalPlan::CteRef { .. }
                        | LogicalPlan::Union { .. }
                        | LogicalPlan::Values { .. }
                ) || matches!(&node, LogicalPlan::TableScan(spec) if spec.filters.is_empty())
                    || matches!(
                        &node,
                        LogicalPlan::Join {
                            kind: goose_ir::JoinKind::Regular(_),
                            condition: None,
                            ..
                        }
                    )
                    || matches!(
                        &node,
                        LogicalPlan::Project { exprs, .. }
                            if exprs.iter().all(|e| matches!(
                                super::bindings::unalias(e),
                                Expr::Column { .. } | Expr::Literal(_)
                            ))
                    )
                    || matches!(
                        &node,
                        LogicalPlan::Sort { exprs, .. }
                            if exprs.iter().all(|s| matches!(
                                super::bindings::unalias(&s.expr),
                                Expr::Column { .. } | Expr::Literal(_)
                            ))
                    );
                if skip {
                    return Ok((Transformed::no(node), Some(node_id)));
                }
                let schema_arc: Option<std::sync::Arc<Schema>>;
                let schema_owned: Schema;
                let schema: &Schema = match &node {
                    LogicalPlan::Join { .. } => {
                        let ls = memo.schema_of(child_ids[0]);
                        let rs = memo.schema_of(child_ids[1]);
                        let js = memo.schema_of(node_id);
                        if js.len() == ls.len() + rs.len()
                            && js.fields[..ls.len()] == ls.fields
                            && js.fields[ls.len()..] == rs.fields
                        {
                            schema_arc = Some(js);
                            schema_arc.as_deref().unwrap()
                        } else {
                            schema_owned = ls.merge(&rs);
                            &schema_owned
                        }
                    }
                    LogicalPlan::TableScan(_) => {
                        schema_arc = Some(memo.schema_of(node_id));
                        schema_arc.as_deref().unwrap()
                    }
                    _ if child_ids.len() == 1 => {
                        schema_arc = Some(memo.schema_of(child_ids[0]));
                        schema_arc.as_deref().unwrap()
                    }
                    _ => {
                        schema_owned = node.schema();
                        &schema_owned
                    }
                };
                let res = transform_plan_exprs(node, &mut |expr| simplify(expr, schema, true))?;
                let out_id = if res.transformed {
                    Some(memo.intern_with_children(&res.data, child_ids))
                } else {
                    Some(node_id)
                };
                Ok((res, out_id))
            },
        )?;
        Ok((res.data, res.transformed, Some(out_id)))
    }
}

fn fold_bounded(reg: &FuncRegistry, node: &Expr) -> Option<ScalarValue> {
    fn small(value: &ScalarValue) -> bool {
        match value {
            ScalarValue::Utf8(text) => text.len() <= goose_function::MAX_STRING_BYTES,
            ScalarValue::Variant(value) => {
                value.as_bytes().len() <= goose_function::MAX_STRING_BYTES
            }
            _ => true,
        }
    }
    let children: &[&Expr] = match node {
        Expr::BinaryExpr { left, right, .. } => &[left, right],
        Expr::UnaryExpr { expr, .. } | Expr::Cast { expr, .. } | Expr::TryCast { expr, .. } => {
            &[expr]
        }
        Expr::ScalarFunction { args, .. } => {
            let safe = args
                .iter()
                .all(|arg| matches!(arg, Expr::Literal(value) if small(value)));
            return safe
                .then(|| reg.eval_constant_expr(node).filter(small))
                .flatten();
        }
        Expr::InList { expr, list, .. } => {
            let safe = matches!(expr.as_ref(), Expr::Literal(value) if small(value))
                && list
                    .iter()
                    .all(|item| matches!(item, Expr::Literal(value) if small(value)));
            return safe
                .then(|| reg.eval_constant_expr(node).filter(small))
                .flatten();
        }
        _ => &[],
    };
    if children
        .iter()
        .all(|child| matches!(child, Expr::Literal(value) if small(value)))
    {
        reg.eval_constant_expr(node).filter(small)
    } else {
        None
    }
}

fn try_fold_literal_node(reg: &FuncRegistry, node: &Expr, all_literals: bool) -> Option<Expr> {
    all_literals
        .then(|| fold_bounded(reg, node).map(Expr::Literal))
        .flatten()
}

/// Folds `x AND TRUE`, `x OR FALSE` and their absorbing counterparts. AND and OR
/// evaluate left to right, so `x AND FALSE` folds to FALSE only when `x` cannot fail.
fn fold_boolean_identity(
    op: BinaryOp,
    left: &mut Expr,
    right: &mut Expr,
    schema: &goose_ir::Schema,
) -> Option<Expr> {
    let (identity, absorb) = match op {
        BinaryOp::And => (true, false),
        BinaryOp::Or => (false, true),
        _ => return None,
    };
    if matches!(right, Expr::Literal(ScalarValue::Boolean(b)) if *b == identity) {
        return Some(left.take());
    }
    if matches!(left, Expr::Literal(ScalarValue::Boolean(b)) if *b == identity) {
        return Some(right.take());
    }
    if matches!(left, Expr::Literal(ScalarValue::Boolean(b)) if *b == absorb)
        || (matches!(right, Expr::Literal(ScalarValue::Boolean(b)) if *b == absorb)
            && total(left, schema))
    {
        return Some(Expr::Literal(ScalarValue::Boolean(absorb)));
    }
    None
}

// A filter can split AND and drop NULL rows before evaluating the right
// operand. Check the whole logical subtree once before applying De Morgan.
fn can_push_not(inner: &Expr, schema: &Schema) -> bool {
    match inner {
        Expr::BinaryExpr {
            op: BinaryOp::And | BinaryOp::Or,
            ..
        } => total(inner, schema),
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        } => total(expr, schema),
        _ => true,
    }
}

#[stacksafe::stacksafe]
fn push_not(inner: &mut Expr) -> Option<Expr> {
    use BinaryOp::*;
    match inner {
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        } => return Some(expr.take()),
        Expr::IsNull(e) => return Some(Expr::IsNotNull(Box::new(e.take()))),
        Expr::IsNotNull(e) => return Some(Expr::IsNull(Box::new(e.take()))),
        Expr::InList { negated, .. } | Expr::Between { negated, .. } => *negated = !*negated,
        Expr::BinaryExpr {
            left, op, right, ..
        } => {
            *op = match *op {
                And | Or => {
                    for child in [left, right] {
                        **child = push_not(child)
                            .unwrap_or_else(|| goose_ir::unary(UnaryOp::Not, child.take()));
                    }
                    if *op == And { Or } else { And }
                }
                Eq => NotEq,
                NotEq => Eq,
                IsDistinctFrom => IsNotDistinctFrom,
                IsNotDistinctFrom => IsDistinctFrom,
                // OrderedF32, OrderedF64 and mixed integer/float comparisons
                // place NaN last, so the ordered pairs are complements too.
                Lt => GtEq,
                LtEq => Gt,
                Gt => LtEq,
                GtEq => Lt,
                _ => return None,
            };
        }
        _ => return None,
    }
    Some(inner.take())
}

pub(super) fn fold_expr(
    expr: Expr,
    schema: &goose_ir::Schema,
) -> Result<Transformed<Expr>, goose_ir::IrError> {
    // Local callers fold constants while translating predicates. Leave the
    // predicate shape intact for their own matching and deduplication.
    simplify(expr, schema, false)
}

pub(crate) fn simplify(
    expr: Expr,
    schema: &Schema,
    normalize_not: bool,
) -> Result<Transformed<Expr>, goose_ir::IrError> {
    let reg = FuncRegistry::get();
    transform_expr_up(expr, &mut |mut node| {
        let all_lit = match &node {
            Expr::BinaryExpr { left, right, .. } => matches!(
                (left.as_ref(), right.as_ref()),
                (Expr::Literal(_), Expr::Literal(_))
            ),
            Expr::UnaryExpr { expr: inner, .. }
            | Expr::Cast { expr: inner, .. }
            | Expr::TryCast { expr: inner, .. } => matches!(inner.as_ref(), Expr::Literal(_)),
            Expr::Try(inner) => !inner.any_expr(&mut |expr| {
                matches!(expr, Expr::Literal(value)
                    if matches!(value, ScalarValue::Utf8(text) if text.len() > goose_function::MAX_STRING_BYTES)
                    || matches!(value, ScalarValue::Variant(value) if value.as_bytes().len() > goose_function::MAX_STRING_BYTES))
            }),
            Expr::ScalarFunction { args, .. } => {
                !args.is_empty() && args.iter().all(|a| matches!(a, Expr::Literal(_)))
            }
            Expr::InList { expr, list, .. } => {
                !list.is_empty()
                    && matches!(expr.as_ref(), Expr::Literal(_))
                    && list.iter().all(|item| matches!(item, Expr::Literal(_)))
            }
            _ => false,
        };
        if let Some(folded) = try_fold_literal_node(reg, &node, all_lit) {
            return Ok(Transformed::yes(folded));
        }
        match &mut node {
            Expr::BinaryExpr {
                left, op, right, ..
            } => {
                if all_lit {
                    return Ok(Transformed::no(node));
                }
                // Algebraic & 3-valued boolean identities
                if let Some(folded) = fold_boolean_identity(*op, left, right, schema) {
                    return Ok(Transformed::yes(folded));
                }
                if matches!(*op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) {
                    let op = *op;
                    let identity = if op == BinaryOp::Mul {
                        is_one_lit
                    } else {
                        is_zero_lit
                    };
                    let operand_is_left = if identity(right) {
                        Some(true)
                    } else if op != BinaryOp::Sub && identity(left) {
                        Some(false)
                    } else {
                        None
                    };
                    if let (Some(is_left), Ok(left_type), Ok(right_type)) = (
                        operand_is_left,
                        left.data_type(schema),
                        right.data_type(schema),
                    ) {
                        let result_type =
                            goose_ir::decimal::arithmetic_type(&left_type, op, &right_type);
                        let operand_type = if is_left { &left_type } else { &right_type };
                        // `-0.0 + 0` is `+0.0`, so a float sum keeps its zero operand.
                        let signed_zero = op == BinaryOp::Add && operand_type.is_float();
                        if result_type.as_ref() == Some(operand_type) && !signed_zero {
                            return Ok(Transformed::yes(if is_left {
                                left.take()
                            } else {
                                right.take()
                            }));
                        }
                    }
                }
                Ok(Transformed::no(node))
            }
            Expr::UnaryExpr {
                op: UnaryOp::Not,
                expr,
                ..
            } => {
                if (normalize_not
                    || matches!(
                        expr.as_ref(),
                        Expr::UnaryExpr {
                            op: UnaryOp::Not,
                            ..
                        }
                    ))
                    && can_push_not(expr, schema)
                    && let Some(result) = push_not(expr)
                {
                    return Ok(Transformed::yes(result));
                }
                Ok(Transformed::no(node))
            }
            Expr::Case {
                operand: None,
                when_then,
                else_expr,
                data_type,
            } => {
                // Exposing a fallible scalar AND can split it into filters
                // that skip evaluation on NULL rows.
                let reachable = |(when, _): &(Expr, Expr)| {
                    !matches!(
                        when,
                        Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_))
                    )
                };
                let survivor = match when_then.iter().find(|arm| reachable(arm)) {
                    Some((Expr::Literal(ScalarValue::Boolean(true)), result)) => Some(result),
                    None => else_expr.as_deref(),
                    _ => None,
                };
                if survivor.is_some_and(|e| !total(e, schema)) {
                    return Ok(Transformed::no(node));
                }
                let before = when_then.len();
                when_then.retain(reachable);
                if let Some(i) = when_then
                    .iter()
                    .position(|(when, _)| matches!(when, Expr::Literal(ScalarValue::Boolean(true))))
                {
                    *else_expr = Some(Box::new(when_then[i].1.take()));
                    when_then.truncate(i);
                }
                if when_then.is_empty() {
                    let result = else_expr
                        .take()
                        .map(|e| *e)
                        .unwrap_or_else(|| Expr::Literal(ScalarValue::Null(data_type.clone())));
                    return Ok(Transformed::yes(
                        if result.data_type(schema).is_ok_and(|t| t == *data_type) {
                            result
                        } else {
                            goose_ir::cast(result, data_type.clone())
                        },
                    ));
                }
                let changed = before != when_then.len();
                Ok(Transformed {
                    data: node,
                    transformed: changed,
                })
            }
            Expr::ScalarFunction {
                func: ScalarFunc::Coalesce,
                args,
                data_type,
            } => {
                // Fallible arguments are evaluated only on rows still missing a value.
                let before = args.len();
                let skip = args
                    .iter()
                    .take_while(|e| matches!(e, Expr::Literal(v) if v.is_null()))
                    .count();
                args.drain(..skip);
                if let Some(i) = args
                    .iter()
                    .position(|e| matches!(e, Expr::Literal(v) if !v.is_null()))
                {
                    args.truncate(i + 1);
                }
                if args.is_empty() {
                    return Ok(Transformed::yes(Expr::Literal(ScalarValue::Null(
                        data_type.clone(),
                    ))));
                }
                if args.len() == 1
                    && total(&args[0], schema)
                    && args[0].data_type(schema).is_ok_and(|t| t == *data_type)
                {
                    return Ok(Transformed::yes(args[0].take()));
                }
                let changed = before != args.len();
                Ok(Transformed {
                    data: node,
                    transformed: changed,
                })
            }
            Expr::IsNull(inner) => {
                if let Expr::Literal(v) = inner.as_ref() {
                    return Ok(Transformed::yes(Expr::Literal(ScalarValue::Boolean(
                        v.is_null(),
                    ))));
                }
                Ok(Transformed::no(node))
            }
            Expr::IsNotNull(inner) => {
                if let Expr::Literal(v) = inner.as_ref() {
                    return Ok(Transformed::yes(Expr::Literal(ScalarValue::Boolean(
                        !v.is_null(),
                    ))));
                }
                Ok(Transformed::no(node))
            }
            _ => Ok(Transformed::no(node)),
        }
    })
}

fn is_zero_lit(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(ScalarValue::Int32(0) | ScalarValue::Int64(0))
    )
}

fn is_one_lit(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(ScalarValue::Int32(1) | ScalarValue::Int64(1))
    )
}
