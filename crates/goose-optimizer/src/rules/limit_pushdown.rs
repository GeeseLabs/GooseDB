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

use std::collections::HashMap;

use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::map_plan_children;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::direct_slot;

use super::bindings::map_columns;
use super::bindings::slot;
use crate::OptimizerRule;

pub struct LimitPushdown;

impl OptimizerRule for LimitPushdown {
    fn name(&self) -> &'static str {
        "LimitPushdown"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let res = push_in_scope(plan, &CteScope::new())?;
        Ok((res.data, res.transformed))
    }
}

type CteScope = HashMap<u64, LogicalProperties>;

#[stacksafe::stacksafe]
fn push_in_scope(
    mut plan: LogicalPlan,
    scope: &CteScope,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
        let mut scoped = scope.clone();
        let mut changed = false;
        for def in ctes {
            scoped.remove(&def.id);
            let result = push_in_scope(def.plan.take(), &scoped)?;
            changed |= result.transformed;
            def.plan = result.data;
            scoped.insert(def.id, LogicalProperties::in_scope(&def.plan, &scoped));
        }
        let result = push_in_scope(body.take(), &scoped)?;
        **body = result.data;
        return Ok(Transformed {
            data: plan,
            transformed: changed || result.transformed,
        });
    }
    let children = map_plan_children(plan, |child| push_in_scope(child, scope))?;
    let mut result = push_node(children.data, scope);
    result.transformed |= children.transformed;
    Ok(result)
}

#[stacksafe::stacksafe]
fn push_node(mut node: LogicalPlan, scope: &CteScope) -> Transformed<LogicalPlan> {
    let changed = match &mut node {
        LogicalPlan::Limit {
            input,
            skip,
            fetch: Some(fetch),
        } => {
            let bound = skip.saturating_add(*fetch);
            let mut crossed_project = false;
            let mut child = input.as_mut();
            while let LogicalPlan::Project { input, exprs, .. } = child {
                let schema = input.schema_ref();
                if !exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(&schema)))
                {
                    return Transformed::no(node);
                }
                crossed_project = true;
                child = input;
            }
            match child {
                LogicalPlan::TableScan(spec)
                    if *skip == 0
                        && spec.filters.is_empty()
                        && spec.limit.is_none_or(|old| old > bound) =>
                {
                    spec.limit = Some(bound);
                    true
                }
                LogicalPlan::Sort {
                    input: source,
                    exprs,
                } => {
                    // An empty ordered limit must not skip key evaluation performed by Sort.
                    if bound == 0 {
                        let schema = source.schema_ref();
                        if !exprs
                            .iter()
                            .all(|s| goose_function::expr_is_infallible(&s.expr, Some(&schema)))
                        {
                            return Transformed::no(node);
                        }
                    }
                    let pushed = push_order(source, exprs, bound, scope);
                    if crossed_project {
                        *child = LogicalPlan::Limit {
                            input: Box::new(LogicalPlan::Sort {
                                input: Box::new(source.take()),
                                exprs: std::mem::take(exprs),
                            }),
                            skip: 0,
                            fetch: Some(bound),
                        };
                        if *skip == 0 {
                            return Transformed::yes(input.take());
                        }
                        true
                    } else {
                        pushed
                    }
                }
                LogicalPlan::Union { inputs, .. } => bound_branches(inputs, bound, None, scope),
                _ => false,
            }
        }
        _ => false,
    };
    Transformed {
        data: node,
        transformed: changed,
    }
}

// Aliases and direct output slots can change both names and column IDs.
// Resolve each reference by position, retaining direction and NULL placement.
fn remap(
    keys: &[SortExpr],
    output: &Schema,
    source: &Schema,
    position: impl Fn(usize) -> Option<usize>,
) -> Option<Vec<SortExpr>> {
    keys.iter()
        .map(|key| {
            let expr = map_columns(&key.expr, |c| {
                let i = slot(c, output)?;
                let j = position(i)?;
                let field = source.fields.get(j)?;
                let reference = col_ref(field);
                (field.data_type == output.field(i).data_type
                    && slot(&reference, source) == Some(j))
                .then_some(reference)
            })?;
            Some(SortExpr::new(expr, key.asc, key.nulls_first))
        })
        .collect()
}

fn push_order(
    mut child: &mut LogicalPlan,
    keys: &[SortExpr],
    fetch: usize,
    scope: &CteScope,
) -> bool {
    let mut keys = std::borrow::Cow::Borrowed(keys);
    loop {
        let mapped = match child {
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let source = input.schema_ref();
                if !exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(&source)))
                {
                    return false;
                }
                let mapped = remap(&keys, schema, &source, |i| {
                    direct_slot(exprs.get(i)?, &source)
                });
                child = input;
                mapped
            }
            LogicalPlan::Union { inputs, schema } => {
                let Some(orders) = inputs
                    .iter()
                    .map(|p| remap(&keys, schema, &p.schema_ref(), Some))
                    .collect::<Option<Vec<_>>>()
                else {
                    return false;
                };
                return bound_branches(inputs, fetch, Some(orders), scope);
            }
            _ => return false,
        };
        let Some(mapped) = mapped else { return false };
        keys = std::borrow::Cow::Owned(mapped);
    }
}

// A branch can contribute at most K rows to the global prefix. The outer
// operator still merges candidates and applies any offset exactly once.
fn bound_branches(
    inputs: &mut [LogicalPlan],
    fetch: usize,
    orders: Option<Vec<Vec<SortExpr>>>,
    scope: &CteScope,
) -> bool {
    let mut changed = false;
    let mut orders = orders.into_iter().flatten();
    for branch in inputs {
        let order = orders.next();
        if LogicalProperties::in_scope(branch, scope)
            .max_rows
            .is_some_and(|n| n <= fetch)
        {
            continue;
        }
        let input = Box::new(branch.take());
        let bounded = match order {
            Some(exprs) => LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort { input, exprs }),
                skip: 0,
                fetch: Some(fetch),
            },
            None => LogicalPlan::Limit {
                input,
                skip: 0,
                fetch: Some(fetch),
            },
        };
        // The subtree was already visited. Only the new bound needs pushing.
        *branch = push_node(bounded, scope).data;
        changed = true;
    }
    changed
}
