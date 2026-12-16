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

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::properties::MAX_DOMAIN_RANGES;
use goose_ir::transform_plan_up;

use super::bindings::resolved_col_ref;
use crate::OptimizerRule;

/// Only a complete filter can discard UNKNOWN. Leave subexpressions, including the
/// operands of NOT and OR, intact even when their TRUE sets are empty.
pub(crate) fn simplify(predicate: &Expr, schema: &Schema) -> Option<Expr> {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = predicate
    else {
        return None;
    };
    if !op.is_logical() {
        return None;
    }
    let (i, a) = ProvenDomain::from_predicate(left, schema)?;
    let (j, b) = ProvenDomain::from_predicate(right, schema)?;
    if i != j || a.ranges().len() > MAX_DOMAIN_RANGES || b.ranges().len() > MAX_DOMAIN_RANGES {
        return None;
    }
    let d = if *op == BinaryOp::And {
        a.intersect(&b)
    } else {
        a.union(&b)
    };
    if d.is_empty() {
        return Some(lit(false));
    }
    if let Some(v) = d.singleton_literal() {
        return Some(resolved_col_ref(schema, i)?.eq(Expr::Literal(v)));
    }
    if d == a {
        Some((**left).clone())
    } else if d == b {
        Some((**right).clone())
    } else {
        None
    }
}

/// Combines adjacent `Filter` nodes and removes tautological (`true`) filters.
pub struct FilterMerge;

impl OptimizerRule for FilterMerge {
    fn name(&self) -> &'static str {
        "FilterMerge"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let res = transform_plan_up(plan, &mut |mut node| match &mut node {
            LogicalPlan::Filter { input, predicate } => {
                let mut changed = false;
                if !matches!(predicate, Expr::Literal(_))
                    && let LogicalPlan::Filter {
                        input: inner,
                        predicate: prior,
                    } = input.as_mut()
                {
                    *predicate = prior.take().and(predicate.take());
                    **input = inner.take();
                    changed = true;
                }
                if let Some(reduced) = simplify(predicate, &input.schema_ref()) {
                    *predicate = reduced;
                    changed = true;
                }
                if matches!(
                    predicate,
                    goose_ir::Expr::Literal(ScalarValue::Boolean(true))
                ) {
                    return Ok(Transformed::yes(input.take()));
                }
                if matches!(
                    predicate,
                    goose_ir::Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_))
                ) {
                    let schema = input.schema();
                    return Ok(Transformed::yes(LogicalPlan::empty(schema)));
                }
                Ok(Transformed {
                    data: node,
                    transformed: changed,
                })
            }
            _ => Ok(Transformed::no(node)),
        })?;
        Ok((res.data, res.transformed))
    }
}
