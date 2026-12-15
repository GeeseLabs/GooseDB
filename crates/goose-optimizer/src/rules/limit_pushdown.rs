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
use goose_ir::SortExpr;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::map_plan_children;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::direct_slot;
use goose_types::Schema;

use super::bindings::map_columns;
use super::bindings::slot;
use crate::OptimizerRule;

pub struct LimitPushdown;

impl OptimizerRule for LimitPushdown {
    fn name(&self) -> &'static str {
        "LimitPushdown"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_common::IrError> {
        let res = push_in_scope(plan, &CteScope::new())?;
        Ok((res.data, res.transformed))
    }
}

type CteScope = HashMap<u64, LogicalProperties>;

#[stacksafe::stacksafe]
fn push_in_scope(
    mut plan: LogicalPlan,
    scope: &CteScope,
) -> Result<Transformed<LogicalPlan>, goose_common::IrError> {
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
        LogicalPlan::TopN {
            input,
            exprs,
            fetch,
        } => push_order(input, exprs, *fetch, scope),
        LogicalPlan::Limit {
            input,
            skip,
            fetch: Some(fetch),
        } => {
            let bound = skip.saturating_add(*fetch);
            let mut child = input.as_mut();
            loop {
                match child {
                    LogicalPlan::SubqueryAlias { input, .. } => child = input,
                    LogicalPlan::Project { input, exprs, .. } => {
                        let schema = input.schema_ref();
                        if !exprs
                            .iter()
                            .all(|e| goose_function::expr_is_infallible(e, Some(&schema)))
                        {
                            return Transformed::no(node);
                        }
                        child = input;
                    }
                    _ => break,
                }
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
                    // An empty TopN skips the key evaluation performed by Sort.
                    if bound == 0 {
                        let schema = source.schema_ref();
                        if !exprs
                            .iter()
                            .all(|s| goose_function::expr_is_infallible(&s.expr, Some(&schema)))
                        {
                            return Transformed::no(node);
                        }
                    }
                    push_order(source, exprs, bound, scope);
                    *child = LogicalPlan::TopN {
                        input: Box::new(source.take()),
                        exprs: std::mem::take(exprs),
                        fetch: bound,
                    };
                    if *skip == 0 {
                        return Transformed::yes(input.take());
                    }
                    true
                }
                LogicalPlan::Union {
                    all: true, inputs, ..
                } => bound_branches(inputs, bound, None, scope),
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
            LogicalPlan::SubqueryAlias {
                input,
                schema,
                alias,
            } => {
                let mapped = remap(
                    &keys,
                    &schema.with_qualifier(alias.as_str()),
                    &input.schema_ref(),
                    Some,
                );
                child = input;
                mapped
            }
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
            LogicalPlan::Union {
                inputs,
                schema,
                all: true,
            } => {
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
            Some(exprs) => LogicalPlan::TopN {
                input,
                exprs,
                fetch,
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

#[cfg(test)]
mod tests {
    use goose_ir::TableScanSpec;
    use goose_ir::cast;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_types::DataType;
    use goose_types::Field;

    use super::*;

    fn scan(name: &str) -> LogicalPlan {
        LogicalPlan::TableScan(TableScanSpec::new(
            name,
            Schema::new(vec![Field::new(name, DataType::Utf8, true)]),
        ))
    }

    fn page(input: LogicalPlan, skip: usize) -> LogicalPlan {
        LogicalPlan::Limit {
            input: Box::new(input),
            skip,
            fetch: Some(3),
        }
    }

    #[test]
    fn filtered_scans_and_fallible_outputs_block_hints() {
        let mut input = scan("v");
        if let LogicalPlan::TableScan(spec) = &mut input {
            spec.filters.push(lit(true));
        }
        assert!(!LimitPushdown.optimize(page(input, 0)).unwrap().1);
        let project = LogicalPlan::Project {
            input: Box::new(scan("v")),
            exprs: vec![cast(col("v"), DataType::Int64)],
            schema: Schema::new(vec![Field::new("n", DataType::Int64, true)]),
        };
        assert!(!LimitPushdown.optimize(page(project, 0)).unwrap().1);
    }

    #[test]
    fn union_order_is_positional_saturating_and_stable() {
        let union = LogicalPlan::Union {
            inputs: vec![scan("a"), scan("b")],
            schema: scan("v").schema(),
            all: true,
        };
        let sort = LogicalPlan::Sort {
            input: Box::new(union),
            exprs: vec![SortExpr::new(col("v"), false, true)],
        };
        let (plan, changed) = LimitPushdown.optimize(page(sort, usize::MAX)).unwrap();
        assert!(changed);
        let LogicalPlan::Limit { input, .. } = &plan else {
            panic!()
        };
        let LogicalPlan::TopN {
            input,
            fetch: usize::MAX,
            ..
        } = input.as_ref()
        else {
            panic!()
        };
        let LogicalPlan::Union { inputs, .. } = input.as_ref() else {
            panic!()
        };
        for branch in inputs {
            let LogicalPlan::TopN {
                input,
                exprs,
                fetch: usize::MAX,
            } = branch
            else {
                panic!()
            };
            assert_eq!(
                exprs,
                &[SortExpr::new(col_ref(input.schema().field(0)), false, true)]
            );
        }
        assert!(!LimitPushdown.optimize(plan).unwrap().1);
    }

    #[test]
    fn distinct_unions_and_unresolved_sort_keys_stay_global() {
        for (all, key) in [(false, "v"), (true, "absent")] {
            let union = LogicalPlan::Union {
                inputs: vec![scan("a"), scan("b")],
                schema: scan("v").schema(),
                all,
            };
            if !all {
                assert!(!LimitPushdown.optimize(page(union.clone(), 0)).unwrap().1);
            }
            let plan = LogicalPlan::TopN {
                input: Box::new(union),
                exprs: vec![SortExpr::new(col(key), true, false)],
                fetch: 3,
            };
            assert!(!LimitPushdown.optimize(plan).unwrap().1);
        }
    }

    #[test]
    fn nested_union_bounds_reach_every_leaf_in_one_pass() {
        const DEPTH: usize = 12;
        let mut tree = LogicalPlan::Union {
            inputs: vec![scan("a"), scan("b")],
            schema: scan("v").schema(),
            all: true,
        };
        for i in 1..DEPTH {
            let schema = tree.schema();
            let project = LogicalPlan::Project {
                exprs: vec![col_ref(schema.field(0))],
                input: Box::new(tree),
                schema: schema.clone(),
            };
            tree = LogicalPlan::Union {
                inputs: vec![
                    LogicalPlan::SubqueryAlias {
                        input: Box::new(project),
                        alias: format!("u{i}"),
                        schema: schema.clone(),
                    },
                    scan(&format!("leaf{i}")),
                ],
                schema,
                all: true,
            };
        }
        for ordered in [false, true] {
            let input = if ordered {
                LogicalPlan::Sort {
                    input: Box::new(tree.clone()),
                    exprs: vec![SortExpr::new(col("v"), true, false)],
                }
            } else {
                tree.clone()
            };
            let root = page(input, 0);
            let (once, changed) = LimitPushdown.optimize(root.clone()).unwrap();
            assert!(changed);
            let mut leaves = 0;
            once.try_visit(&mut |p| {
                match p {
                    LogicalPlan::TopN {
                        input, fetch: 3, ..
                    } if ordered && matches!(input.as_ref(), LogicalPlan::TableScan(_)) => {
                        leaves += 1
                    }
                    LogicalPlan::TableScan(s) if !ordered && s.limit == Some(3) => leaves += 1,
                    _ => {}
                }
                Ok::<_, ()>(())
            })
            .unwrap();
            assert_eq!(leaves, DEPTH + 1, "{}", once.display_tree());
            assert!(!LimitPushdown.optimize(once).unwrap().1);
            let optimizer = crate::Optimizer::new();
            let optimized = optimizer.optimize(root).unwrap();
            assert_eq!(optimizer.optimize(optimized.clone()).unwrap(), optimized);
        }
    }

    #[test]
    fn a_tighter_branch_limit_survives_offset_pushdown() {
        let union = LogicalPlan::Union {
            inputs: vec![page(scan("a"), 0), scan("b")],
            schema: scan("v").schema(),
            all: true,
        };
        let (plan, _) = LimitPushdown.optimize(page(union, 2)).unwrap();
        let LogicalPlan::Limit { input, .. } = &plan else {
            panic!()
        };
        let LogicalPlan::Union { inputs, .. } = input.as_ref() else {
            panic!()
        };
        for (branch, expected) in inputs.iter().zip([3, 5]) {
            assert!(
                matches!(branch, LogicalPlan::Limit {input,skip:0, fetch: Some(n)}
                if *n == expected && matches!(input.as_ref(),LogicalPlan::TableScan(s) if s.limit == Some(expected)))
            );
        }
        assert!(!LimitPushdown.optimize(plan).unwrap().1);
    }
}
