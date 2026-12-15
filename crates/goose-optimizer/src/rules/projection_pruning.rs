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
use std::collections::HashSet;

use goose_common::IrError;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::col_ref;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_types::ColumnId;
use goose_types::Field;
use goose_types::Schema;

use super::cte::Replay;
use super::predicate_pushdown::schema_has_unique_legacy_keys;
use crate::OptimizerRule;

/// Top-down column pruning: tracks required column keys (`ColumnId` when bound) from root to
/// leaves, pruning unused `Project` outputs and populating `TableScan.projection`.
pub struct ProjectionPruning;

impl OptimizerRule for ProjectionPruning {
    fn name(&self) -> &'static str {
        "ProjectionPruning"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        prune_output(plan, false)
    }
}

/// Install narrow exchange payloads after join reordering reaches its fixed point.
/// Reordering can otherwise expand and rebuild the very same projection on each pass.
pub(crate) struct FinalProjectionPruning;

impl OptimizerRule for FinalProjectionPruning {
    fn name(&self) -> &'static str {
        "FinalProjectionPruning"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        prune_output(plan, true)
    }
}

fn prune_output(plan: LogicalPlan, join_payloads: bool) -> Result<(LogicalPlan, bool), IrError> {
    let required = plan
        .schema_ref()
        .fields
        .iter()
        .map(Field::column_id)
        .filter(|id| id.is_bound())
        .collect();
    prune_node(plan, &required, join_payloads)
}

fn prune_node(
    plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    join_payloads: bool,
) -> Result<(LogicalPlan, bool), IrError> {
    let mut uses = CteUses::default();
    if super::cte::contains_cte(&plan) {
        // Read-only walk records consumer requirements across all shared CTE references
        // without cloning or rebuilding the plan tree.
        collect_cte_uses(&plan, required, &mut uses)?;
    }
    let state = PruneState {
        join_payloads,
        uses: uses.slots,
        projections: HashMap::new(),
        facts: HashMap::new(),
    };
    prune(plan, required, &state)
}

#[derive(Default)]
struct CteUses<'a> {
    slots: HashMap<u64, HashSet<usize>>,
    consumers: HashMap<u64, Vec<&'a Schema>>,
}

#[cfg(test)]
std::thread_local! {
    static TEST_CTE_USE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_PRUNE_FIELD_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_PRUNE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Count full scans at their width and each indexed probe at unit cost.
fn count_fields(_n: usize) {
    #[cfg(test)]
    TEST_PRUNE_FIELD_COMPARISONS.set(TEST_PRUNE_FIELD_COMPARISONS.get() + _n);
}

fn slot_index(schema: &Schema) -> SchemaSlotIndex<'_> {
    count_fields(schema.len());
    SchemaSlotIndex::new(schema)
}

fn projection_refs(schema: &Schema, keep: &[usize]) -> Option<Vec<Expr>> {
    let index = slot_index(schema);
    keep.iter()
        .map(|&i| {
            count_fields(1);
            index.resolved_col_ref(i)
        })
        .collect()
}

fn required_indices(schema: &Schema, required: &HashSet<ColumnId>) -> Vec<usize> {
    count_fields(schema.len());
    schema.required_indices(required)
}

fn producer_keys(schema: &Schema, slots: Option<&HashSet<usize>>) -> HashSet<ColumnId> {
    count_fields(schema.len());
    schema
        .fields
        .iter()
        .enumerate()
        .filter(|(i, _)| slots.is_none_or(|s| s.contains(i)))
        .map(|(_, f)| f.column_id())
        .filter(|id| id.is_bound())
        .collect()
}

#[derive(Clone)]
struct PruneState {
    join_payloads: bool,
    uses: HashMap<u64, HashSet<usize>>,
    projections: HashMap<u64, Vec<usize>>,
    facts: HashMap<u64, LogicalProperties>,
}

fn window_keep_flags(
    window_exprs: &[goose_ir::WindowExpr],
    partition_limit: Option<usize>,
    schema: &Schema,
    required: &HashSet<ColumnId>,
) -> Vec<bool> {
    let base_len = schema.len().saturating_sub(window_exprs.len());
    let win_required = |idx: usize, w: &goose_ir::WindowExpr| {
        window_may_fail(w, schema)
            || schema
                .fields
                .get(base_len + idx)
                .is_some_and(|f| required.contains(&f.column_id()))
    };
    let selected = window_exprs
        .iter()
        .enumerate()
        .filter(|(idx, w)| win_required(*idx, w))
        .map(|(_, w)| w);
    let retain_all = partition_limit.is_some()
        && goose_ir::WindowExpr::prefix_function(window_exprs)
            != goose_ir::WindowExpr::prefix_function(selected);
    if retain_all {
        vec![true; window_exprs.len()]
    } else {
        window_exprs
            .iter()
            .enumerate()
            .map(|(idx, w)| win_required(idx, w))
            .collect()
    }
}

/// An unused output that can raise an error still decides whether the query fails,
/// so pruning keeps it.
fn may_fail(expr: &Expr, input: &Schema) -> bool {
    !goose_function::expr_is_infallible(expr, Some(input))
}

/// Whether pruning keeps a projection output. Shared CTE consumers and the
/// rewrite itself must agree, or a kept output would read a pruned column.
fn keeps_projection(
    expr: &Expr,
    field: &goose_types::Field,
    required: &HashSet<ColumnId>,
    input: &Schema,
) -> bool {
    required.contains(&field.column_id()) || may_fail(expr, input)
}

/// Whether pruning keeps an aggregate output; see [`keeps_projection`].
fn keeps_aggregate(
    agg: &Expr,
    field: &goose_types::Field,
    required: &HashSet<ColumnId>,
    input: &Schema,
) -> bool {
    required.contains(&field.column_id()) || aggregate_inputs_may_fail(agg, input)
}

/// Whether an unused aggregate reads an input expression that can fail. The
/// interpreter evaluates those inputs for every row the aggregate consumes.
fn aggregate_inputs_may_fail(agg: &Expr, input: &Schema) -> bool {
    match super::bindings::unalias(agg) {
        Expr::Aggregate {
            args,
            filter,
            order_by,
            ..
        } => args
            .iter()
            .chain(filter.as_deref())
            .chain(order_by.iter().map(|key| &key.expr))
            .any(|e| may_fail(e, input)),
        other => may_fail(other, input),
    }
}

/// Whether an unused window function reads an input expression that can fail.
fn window_may_fail(w: &goose_ir::WindowExpr, schema: &Schema) -> bool {
    w.expressions().any(|e| may_fail(e, schema))
}

fn required_for<'a>(
    input: &LogicalPlan,
    mut keys: HashSet<ColumnId>,
    expressions: impl IntoIterator<Item = &'a Expr>,
) -> HashSet<ColumnId> {
    add_required_keys(&input.schema_ref(), &mut keys, expressions);
    keys
}

// Evaluation uses the first matching slot, even if a duplicate would prevent
// synthesizing a new reference. Share one index across all projection outputs.
fn add_required_keys<'a>(
    schema: &Schema,
    keys: &mut HashSet<ColumnId>,
    expressions: impl IntoIterator<Item = &'a Expr>,
) {
    let mut index = None;
    for expr in expressions {
        expr.any_expr(&mut |node| {
            match node {
                Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } => {
                    let index = index.get_or_insert_with(|| slot_index(schema));
                    count_fields(1);
                    let resolved = index
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .map_or(*id, |i| schema.field(i).column_id());
                    if resolved.is_bound() {
                        keys.insert(resolved);
                    }
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => {
                    p.outer_reference_ids_in(1, schema, keys);
                }
                _ => {}
            }
            false
        });
    }
}

// Positional consumers still need a common row layout under COUNT(*).
fn narrowest_slot(schema: &Schema) -> Option<usize> {
    count_fields(schema.len());
    (0..schema.len()).min_by_key(|&i| schema.field(i).data_type.nominal_byte_width())
}

fn narrow_union_indices(
    inputs: &[LogicalPlan],
    all: bool,
    schema: &Schema,
    required: &HashSet<ColumnId>,
) -> Option<Vec<usize>> {
    if !all {
        return None;
    }
    let mut keep = required_indices(schema, required);
    if keep.is_empty() {
        keep.push(narrowest_slot(schema)?);
    }
    // Discarding a conflicting field can make a previously blocked pushdown
    // eligible on a later pass, even if the conflicting branch has no rows.
    let unique_keys = |s: &Schema| {
        count_fields(s.len());
        schema_has_unique_legacy_keys(s)
    };
    let valid = !keep.is_empty()
        && keep.len() < schema.len()
        && unique_keys(schema)
        && inputs.iter().all(|p| {
            let s = p.schema_ref();
            if s.len() != schema.len() || !unique_keys(&s) {
                return false;
            }
            let index = slot_index(&s);
            keep.iter().all(|&i| {
                count_fields(1);
                index.unique_slot(&col_ref(s.field(i))) == Some(i)
            })
        });
    valid.then_some(keep)
}

fn sink_required_keys(in_schema: &Schema, _spec: &goose_ir::SinkSpec) -> HashSet<ColumnId> {
    in_schema
        .fields
        .iter()
        .map(Field::column_id)
        .filter(|id| id.is_bound())
        .collect()
}

fn expand_indices(
    projections: &[Vec<Expr>],
    schema: &Schema,
    required: &HashSet<ColumnId>,
    input: &Schema,
) -> Result<Vec<usize>, IrError> {
    if projections.iter().any(|set| set.len() != schema.len()) {
        return Err(IrError::invalid_plan("Invalid Expand projection width"));
    }
    count_fields(schema.len());
    Ok((0..schema.len())
        .filter(|&i| {
            required.contains(&schema.field(i).column_id())
                || projections.iter().any(|set| may_fail(&set[i], input))
        })
        .collect())
}

/// Input requirements for operators whose own schema and expressions need no rewrite.
fn passthrough_input<'a>(
    plan: &'a LogicalPlan,
    required: &HashSet<ColumnId>,
) -> Option<(&'a LogicalPlan, HashSet<ColumnId>)> {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            Some((input, required_for(input, required.clone(), [predicate])))
        }
        LogicalPlan::Unnest {
            input,
            exprs,
            outer_on,
            ..
        } => Some((
            input,
            required_for(input, required.clone(), exprs.iter().chain(outer_on)),
        )),
        LogicalPlan::Sort { input, exprs } | LogicalPlan::TopN { input, exprs, .. } => Some((
            input,
            required_for(input, required.clone(), exprs.iter().map(|e| &e.expr)),
        )),
        LogicalPlan::Limit { input, .. } => Some((input, required.clone())),
        LogicalPlan::Distinct { input } => Some((
            input,
            input
                .schema_ref()
                .fields
                .iter()
                .map(Field::column_id)
                .filter(|id| id.is_bound())
                .collect(),
        )),
        LogicalPlan::Sink { input, spec } => {
            Some((input, sink_required_keys(&input.schema_ref(), spec)))
        }
        _ => None,
    }
}

#[stacksafe::stacksafe]
fn collect_cte_uses<'a>(
    plan: &'a LogicalPlan,
    required: &HashSet<ColumnId>,
    found: &mut CteUses<'a>,
) -> Result<(), IrError> {
    #[cfg(test)]
    TEST_CTE_USE_VISITS.with(|c| c.set(c.get() + 1));
    if let Some((input, keys)) = passthrough_input(plan, required) {
        return collect_cte_uses(input, &keys, found);
    }
    let mut collect = |input: &'a LogicalPlan, required| collect_cte_uses(input, &required, found);
    match plan {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let input_schema = input.schema_ref();
            count_fields(schema.len());
            let kept = exprs
                .iter()
                .zip(&schema.fields)
                .filter(|(expr, field)| keeps_projection(expr, field, required, &input_schema))
                .map(|(expr, _)| expr);
            collect(input, required_for(input, HashSet::new(), kept))
        }
        LogicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            let keep = expand_indices(projections, schema, required, &input.schema_ref())?;
            let exprs = projections
                .iter()
                .flat_map(|set| keep.iter().map(move |&i| &set[i]));
            collect(input, required_for(input, HashSet::new(), exprs))
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            schema,
        } => {
            let flags = window_keep_flags(window_exprs, *partition_limit, schema, required);
            let exprs = window_exprs
                .iter()
                .zip(flags)
                .filter(|(_, keep)| *keep)
                .flat_map(|(w, _)| w.expressions());
            collect(input, required_for(input, required.clone(), exprs))
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            schema,
            ..
        } => {
            let input_schema = input.schema_ref();
            let kept = aggr_exprs
                .iter()
                .zip(schema.fields.iter().skip(group_exprs.len()))
                .filter(|(agg, f)| keeps_aggregate(agg, f, required, &input_schema))
                .map(|(e, _)| e);
            collect(
                input,
                required_for(input, HashSet::new(), group_exprs.iter().chain(kept)),
            )
        }
        LogicalPlan::AsofJoin {
            left,
            right,
            on,
            left_time,
            right_time,
            ..
        } => {
            let (left_req, right_req) = JoinType::Inner.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                on,
                None,
                Some((left_time, right_time)),
                required,
            );
            collect_cte_uses(left, &left_req, found)?;
            collect_cte_uses(right, &right_req, found)
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } => {
            let (left_req, right_req) = join_type.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                on,
                filter.as_ref(),
                None,
                required,
            );
            collect_cte_uses(left, &left_req, found)?;
            collect_cte_uses(right, &right_req, found)
        }
        LogicalPlan::CteRef { id, schema } => {
            found.consumers.entry(*id).or_default().push(schema);
            found
                .slots
                .entry(*id)
                .or_default()
                .extend(required_indices(schema, required));
            Ok(())
        }
        LogicalPlan::WithCtes { ctes, body } => {
            collect_cte_uses(body, required, found)?;
            for cte in ctes.iter().rev() {
                // Resolve the carrier once, after combining every use, so
                // dependencies see the same demand as the pruning pass.
                let schema = cte.plan.schema_ref();
                if let Some(slots) = found.slots.get_mut(&cte.id)
                    && slots.is_empty()
                {
                    slots.extend(narrowest_slot(&schema));
                }
                let mut wanted = producer_keys(&schema, found.slots.get(&cte.id));
                if let Some(consumers) = found.consumers.get(&cte.id) {
                    // Every reference receives the union of the retained slots,
                    // including duplicate producer keys and other sites' demands.
                    let keep = required_indices(&schema, &wanted);
                    let replay = Replay::new(&schema);
                    if keep.len() == schema.len() {
                        found.slots.remove(&cte.id);
                    } else if consumers.iter().any(|consumer| {
                        // Replay compares the layouts before consulting its key index.
                        count_fields(consumer.len());
                        consumer.len() != schema.len()
                            || !keep.iter().copied().all(replay.matches(consumer))
                    }) {
                        found.slots.remove(&cte.id);
                        wanted = producer_keys(&schema, None);
                    }
                }
                collect_cte_uses(&cte.plan, &wanted, found)?;
            }
            Ok(())
        }
        LogicalPlan::SetOperation { inputs, .. } => {
            for branch in inputs {
                let all_cols: HashSet<ColumnId> = branch
                    .schema_ref()
                    .fields
                    .iter()
                    .map(Field::column_id)
                    .filter(|id| id.is_bound())
                    .collect();
                collect_cte_uses(branch, &all_cols, found)?;
            }
            Ok(())
        }
        LogicalPlan::Union {
            inputs,
            all,
            schema,
        } => {
            let keep = narrow_union_indices(inputs, *all, schema, required);
            for branch in inputs {
                let s = branch.schema_ref();
                count_fields(keep.as_ref().map_or(s.len(), Vec::len));
                let req: HashSet<ColumnId> = match &keep {
                    Some(indices) => indices
                        .iter()
                        .map(|&i| s.fields[i].column_id())
                        .filter(|id| id.is_bound())
                        .collect(),
                    None => s
                        .fields
                        .iter()
                        .map(Field::column_id)
                        .filter(|id| id.is_bound())
                        .collect(),
                };
                collect_cte_uses(branch, &req, found)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Join keys and pushed scan predicates need input columns that need not travel to
/// the next join. Expose its actual payload width to the distribution cost model.
#[stacksafe::stacksafe]
fn prune_join_input(
    plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    uses: &PruneState,
) -> Result<(LogicalPlan, bool), IrError> {
    let (plan, changed) = prune(plan, required, uses)?;
    if uses.join_payloads && matches!(plan, LogicalPlan::Join { .. } | LogicalPlan::TableScan(_)) {
        let schema = plan.schema();
        let width = schema.len();
        let keep = required_indices(&schema, required);
        if !keep.is_empty()
            && keep.len() < width
            && let Some(exprs) = projection_refs(&schema, &keep)
        {
            return Ok((
                LogicalPlan::Project {
                    input: Box::new(plan),
                    exprs,
                    schema: schema.project(&keep)?,
                },
                true,
            ));
        }
    }
    Ok((plan, changed))
}

#[stacksafe::stacksafe]
fn prune(
    mut plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    uses: &PruneState,
) -> Result<(LogicalPlan, bool), IrError> {
    #[cfg(test)]
    TEST_PRUNE_VISITS.with(|c| c.set(c.get() + 1));
    if let Some((_, keys)) = passthrough_input(&plan, required) {
        let result = goose_ir::map_plan_children(plan, |p| {
            let (data, transformed) = prune(p, &keys, uses)?;
            Ok(goose_ir::Transformed { data, transformed })
        })?;
        return Ok((result.data, result.transformed));
    }
    match &mut plan {
        LogicalPlan::TableScan(spec) => {
            let mut needed = required.clone();
            add_required_keys(&spec.schema, &mut needed, &spec.filters);
            // Scan filters bind against the full schema. A hidden filter column
            // must stay hidden or its ID could capture a parent's name fallback.
            if let Some(indices) = &mut spec.projection {
                let before = indices.len();
                count_fields(before);
                indices.retain(|&i| {
                    spec.schema
                        .fields
                        .get(i)
                        .is_none_or(|f| needed.contains(&f.column_id()))
                });
                let changed = indices.len() != before;
                return Ok((plan, changed));
            }
            let indices = required_indices(&spec.schema, &needed);
            let changed = indices.len() < spec.schema.len();
            spec.projection = changed.then_some(indices);
            Ok((plan, changed))
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let mut kept_exprs = Vec::new();
            let mut kept_fields = Vec::new();
            let mut dropped = false;
            let input_schema = input.schema_ref();
            count_fields(schema.len());
            for (expr, field) in exprs.iter().zip(schema.fields.iter()) {
                if keeps_projection(expr, field, required, &input_schema) {
                    kept_exprs.push(expr.clone());
                    kept_fields.push(field.clone());
                } else {
                    dropped = true;
                }
            }
            // A constant carries cardinality without keeping payloads alive under COUNT(*).
            let (final_exprs, final_schema, proj_changed) = if kept_exprs.is_empty()
                && !exprs.is_empty()
            {
                let constant = vec![goose_ir::lit(true).alias("__const")];
                let already_const = *exprs == constant
                    && schema.len() == 1
                    && schema.field(0).name == "__const"
                    && schema.field(0).data_type == goose_types::DataType::Boolean
                    && !schema.field(0).nullable
                    && schema.field(0).column_id().is_bound();
                if already_const {
                    (constant, schema.clone(), false)
                } else {
                    let fields = Schema::new(vec![
                        goose_types::Field::new("__const", goose_types::DataType::Boolean, false)
                            .with_id(goose_types::next_column_id()),
                    ]);
                    (constant, fields, true)
                }
            } else {
                (kept_exprs, Schema::new(kept_fields), dropped)
            };

            let child_req = required_for(input, HashSet::new(), &final_exprs);
            let (new_input, child_changed) = prune(input.take(), &child_req, uses)?;
            **input = new_input;
            *exprs = final_exprs;
            *schema = final_schema;
            Ok((plan, proj_changed || child_changed))
        }
        LogicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            let indices = expand_indices(projections, schema, required, &input.schema_ref())?;
            let schema_changed = indices.len() != schema.len();
            for set in projections.iter_mut() {
                let mut fields = std::mem::take(set);
                *set = indices.iter().map(|&i| fields[i].take()).collect();
            }
            let child_req = required_for(input, HashSet::new(), projections.iter().flatten());
            let (new_input, changed) = prune(input.take(), &child_req, uses)?;
            **input = new_input;
            *schema = schema.project(&indices)?;
            Ok((plan, schema_changed || changed))
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            schema: old_schema,
        } => {
            let before = window_exprs.len();
            let base_len = old_schema.len().saturating_sub(window_exprs.len());
            let old_win_ids: Vec<Option<goose_types::ColumnId>> = (0..window_exprs.len())
                .map(|idx| old_schema.fields.get(base_len + idx).and_then(|f| f.id))
                .collect();
            let keep_flags =
                window_keep_flags(window_exprs, *partition_limit, old_schema, required);
            let mut kept_windows = Vec::with_capacity(window_exprs.len());
            let mut kept_win_ids = Vec::with_capacity(window_exprs.len());
            for ((w, id), keep) in std::mem::take(window_exprs)
                .into_iter()
                .zip(old_win_ids)
                .zip(keep_flags)
            {
                if keep {
                    kept_windows.push(w);
                    kept_win_ids.push(id);
                }
            }
            let child_req = required_for(
                input,
                required.clone(),
                kept_windows.iter().flat_map(|w| w.expressions()),
            );
            let (new_input, child_changed) = prune(input.take(), &child_req, uses)?;
            if kept_windows.is_empty() {
                return Ok((new_input, true));
            }
            let mut new_schema = new_input.schema();
            let fields = kept_windows
                .iter()
                .zip(kept_win_ids)
                .map(|(w, id)| Ok(w.field(&new_schema)?.with_id_opt(id)))
                .collect::<Result<Vec<_>, IrError>>()?;
            new_schema.fields.extend(fields);
            let changed =
                child_changed || before != kept_windows.len() || new_schema != *old_schema;
            **input = new_input;
            *window_exprs = kept_windows;
            *old_schema = new_schema;
            Ok((plan, changed))
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            schema,
            ..
        } => {
            if schema.len() != group_exprs.len() + aggr_exprs.len() {
                return Err(IrError::invalid_plan(
                    "Aggregate schema width differs from its expressions",
                ));
            }
            let original = aggr_exprs.len();
            let carrier_already =
                aggr_exprs.as_slice() == [goose_ir::count_star()] && group_exprs.is_empty();
            let fields = schema.fields.split_off(group_exprs.len());
            let mut kept = Vec::new();
            let input_schema = input.schema_ref();
            for (agg, f) in std::mem::take(aggr_exprs).into_iter().zip(fields) {
                if keeps_aggregate(&agg, &f, required, &input_schema) {
                    kept.push(agg);
                    schema.fields.push(f);
                }
            }
            let mut changed = kept.len() != original;
            if group_exprs.is_empty() && kept.is_empty() {
                // Keep a well-typed, one-row carrier even on empty input.
                let count = goose_ir::count_star();
                let f = count.to_field(&input.schema_ref())?;
                changed = !carrier_already;
                schema.fields.push(f);
                kept.push(count);
            }
            *aggr_exprs = kept;
            let child_req = required_for(
                input,
                HashSet::new(),
                group_exprs.iter().chain(aggr_exprs.iter()),
            );
            let (new_input, input_changed) = prune(input.take(), &child_req, uses)?;
            **input = new_input;
            Ok((plan, changed || input_changed))
        }
        LogicalPlan::AsofJoin {
            left,
            right,
            join_type,
            on,
            left_time,
            right_time,
            schema,
            ..
        } => {
            let (left_req, right_req) = JoinType::Inner.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                on,
                None,
                Some((left_time, right_time)),
                required,
            );
            let (new_left, lc) = prune(left.take(), &left_req, uses)?;
            let (new_right, rc) = prune(right.take(), &right_req, uses)?;
            let new_schema = Schema::new(JoinType::from(*join_type).output_columns(
                new_left.schema().fields,
                new_right.schema().fields,
                |f| f.nullable = true,
            ));
            let schema_changed = new_schema != *schema;
            **left = new_left;
            **right = new_right;
            *schema = new_schema;
            Ok((plan, lc || rc || schema_changed))
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            schema,
        } => {
            let (left_req, right_req) = join_type.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                on,
                filter.as_ref(),
                None,
                required,
            );

            let (new_left, lc) = prune_join_input(left.take(), &left_req, uses)?;
            let (new_right, rc) = prune_join_input(right.take(), &right_req, uses)?;
            let ls = new_left.schema();
            let rs = new_right.schema();
            if matches!(join_type, JoinType::Left | JoinType::Right)
                && filter.as_ref().is_none_or(Expr::is_infallible)
            {
                let preserve_left = *join_type == JoinType::Left;
                let (kept, other, nullable) = if preserve_left {
                    (&ls, &rs, &new_right)
                } else {
                    (&rs, &ls, &new_left)
                };
                let kept_index = slot_index(kept);
                let other_index = slot_index(other);
                if required.iter().all(|&k| {
                    kept_index.first_by_id(k).is_some() && other_index.first_by_id(k).is_none()
                }) {
                    let keys = on
                        .iter()
                        .map(|(l, r)| {
                            let (key, unique) = if preserve_left { (l, r) } else { (r, l) };
                            if may_fail(key, kept)
                                || key.data_type(kept).ok()? != unique.data_type(other).ok()?
                            {
                                return None;
                            }
                            other_index.unique_slot(unique)
                        })
                        .collect::<Option<Vec<_>>>();
                    if keys.is_some_and(|k| {
                        let facts = LogicalProperties::in_scope(nullable, &uses.facts);
                        facts.infallible && facts.unique_on(&k)
                    }) {
                        let preserved = if preserve_left { new_left } else { new_right };
                        return Ok((prune(preserved, required, uses)?.0, true));
                    }
                }
            }
            let mut fields = join_type.output_columns(ls.fields, rs.fields, |f| f.nullable = true);
            if join_type.appends_subquery_value() {
                fields.push(
                    schema
                        .fields
                        .last()
                        .ok_or_else(|| IrError::invalid_plan("Missing subquery join field"))?
                        .clone(),
                );
            }
            let new_schema = Schema::new(fields);
            let schema_changed = new_schema != *schema;
            **left = new_left;
            **right = new_right;
            *schema = new_schema;
            Ok((plan, lc || rc || schema_changed))
        }
        LogicalPlan::CteRef { id, schema } => {
            if let Some(indices) = uses.projections.get(id) {
                *schema = schema.project(indices)?;
                return Ok((plan, true));
            }
            Ok((plan, false))
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let mut local = uses.clone();
            let mut changed = false;
            for cte in ctes.iter_mut() {
                local.facts.remove(&cte.id);
                local.projections.remove(&cte.id);
                let original = cte.plan.schema();
                let wanted = producer_keys(&original, local.uses.get(&cte.id));
                let (mut child, child_changed) = prune(cte.plan.take(), &wanted, &local)?;
                changed |= child_changed;
                let schema = child.schema();
                let keep = required_indices(&schema, &wanted);
                if !keep.is_empty()
                    && keep.len() < schema.len()
                    && let Some(exprs) = projection_refs(&schema, &keep)
                {
                    child = LogicalPlan::Project {
                        input: Box::new(child),
                        exprs,
                        schema: schema.project(&keep)?,
                    };
                    changed = true;
                }
                local
                    .facts
                    .insert(cte.id, LogicalProperties::in_scope(&child, &local.facts));
                let output = child.schema_ref();
                if output.len() < original.len() {
                    count_fields(output.len());
                    let retained = output
                        .fields
                        .iter()
                        .map(Field::column_id)
                        .filter(|id| id.is_bound())
                        .collect();
                    local
                        .projections
                        .insert(cte.id, required_indices(&original, &retained));
                }
                cte.plan = child;
            }
            let (new_body, body_changed) = prune(body.take(), required, &local)?;
            changed |= body_changed;
            **body = new_body;
            Ok((plan, changed))
        }
        LogicalPlan::SetOperation { inputs, .. } => {
            let (new_inputs, any_changed) = prune_set_inputs(std::mem::take(inputs), uses)?;
            *inputs = new_inputs;
            Ok((plan, any_changed))
        }
        LogicalPlan::Union {
            inputs,
            all,
            schema,
        } => {
            if let Some(keep) = narrow_union_indices(inputs, *all, schema, required) {
                let mut branches = Vec::new();
                for branch in std::mem::take(inputs) {
                    let fields = branch.schema().project(&keep)?;
                    count_fields(2 * fields.len());
                    let projected = LogicalPlan::Project {
                        input: Box::new(branch),
                        exprs: fields.fields.iter().map(col_ref).collect(),
                        schema: fields.clone(),
                    };
                    let wanted = fields
                        .fields
                        .iter()
                        .map(Field::column_id)
                        .filter(|id| id.is_bound())
                        .collect();
                    branches.push(prune(projected, &wanted, uses)?.0);
                }
                *inputs = branches;
                *schema = schema.project(&keep)?;
                return Ok((plan, true));
            }
            let (new_inputs, any_changed) = prune_set_inputs(std::mem::take(inputs), uses)?;
            *inputs = new_inputs;
            Ok((plan, any_changed))
        }
        _ => Ok((plan, false)),
    }
}

// Set inputs are combined by position. Each branch may have different field names.
#[stacksafe::stacksafe]
fn prune_set_inputs(
    inputs: Vec<LogicalPlan>,
    uses: &PruneState,
) -> Result<(Vec<LogicalPlan>, bool), IrError> {
    let mut changed = false;
    let mut children = Vec::with_capacity(inputs.len());
    for input in inputs {
        let required = input
            .schema_ref()
            .fields
            .iter()
            .map(Field::column_id)
            .filter(|id| id.is_bound())
            .collect();
        let (child, pruned) = prune(input, &required, uses)?;
        changed |= pruned;
        children.push(child);
    }
    Ok((children, changed))
}

#[cfg(test)]
mod tests {
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_types::DataType;
    use goose_types::Field;

    use super::*;
    use crate::rules::cte::TEST_REPLAY_FIELDS;

    #[test]
    fn row_count_projection_is_stable_and_drops_the_scan_payload() {
        let schema = Schema::new(vec![Field::new("payload", DataType::Utf8, true)]);
        let project = LogicalPlan::Project {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t",
                schema.clone(),
            ))),
            exprs: vec![col("payload")],
            schema,
        };
        let (pruned, changed) = prune_node(project, &HashSet::new(), false).unwrap();
        assert!(changed);
        let (pruned, changed) = prune_node(pruned, &HashSet::new(), false).unwrap();
        assert!(!changed);
        let LogicalPlan::Project { input, exprs, .. } = &pruned else {
            panic!()
        };
        assert_eq!(*exprs, vec![goose_ir::lit(true).alias("__const")]);
        let LogicalPlan::TableScan(scan) = input.as_ref() else {
            panic!()
        };
        assert_eq!(scan.projection, Some(vec![]));
    }

    #[test]
    fn count_uses_the_same_narrow_slot_across_branches_and_shared_inputs() {
        let schema = Schema::new(vec![
            Field::new("payload", DataType::Utf8, true),
            Field::new("flag", DataType::Boolean, true),
        ])
        .with_global_ids();
        let scan = || LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
        let reference = || LogicalPlan::CteRef {
            id: 1,
            schema: schema.clone(),
        };
        for body in [
            reference(),
            LogicalPlan::Union {
                inputs: vec![reference(), scan()],
                all: true,
                schema: schema.clone(),
            },
        ] {
            let plan = LogicalPlan::WithCtes {
                ctes: vec![goose_ir::CteDef {
                    id: 1,
                    materialized: true,
                    plan: scan(),
                }],
                body: Box::new(body),
            };
            let (out, changed) = prune_node(plan, &HashSet::new(), false).unwrap();
            assert!(changed);
            assert_eq!(out.schema(), schema.project(&[1]).unwrap());
            assert!(!prune_node(out, &HashSet::new(), false).unwrap().1);
        }
    }

    #[test]
    fn wide_cte_replay_indexes_the_producer_once_only_when_narrowing() {
        const WIDTH: usize = 4096;
        let layout = |prefix: &str| {
            Schema::new(
                (0..WIDTH)
                    .map(|i| {
                        Field::new(format!("{prefix}{i}"), DataType::Int64, false)
                            .with_id(goose_types::ColumnId(i as u32 + 1))
                    })
                    .collect(),
            )
        };
        let producer = layout("p");
        let consumer = layout("c");
        let plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                materialized: true,
                plan: LogicalPlan::TableScan(TableScanSpec::new("t", producer)),
            }],
            body: Box::new(LogicalPlan::Union {
                inputs: ["c", "d"]
                    .map(|prefix| LogicalPlan::CteRef {
                        id: 1,
                        schema: layout(prefix),
                    })
                    .to_vec(),
                all: true,
                schema: consumer.clone(),
            }),
        };
        for width in [WIDTH, WIDTH / 2] {
            let required = consumer
                .fields
                .iter()
                .take(width)
                .map(Field::column_id)
                .collect();
            let mut found = CteUses::default();
            TEST_REPLAY_FIELDS.set(0);
            TEST_PRUNE_FIELD_COMPARISONS.set(0);
            collect_cte_uses(&plan, &required, &mut found).unwrap();
            assert!(TEST_PRUNE_FIELD_COMPARISONS.get() <= 14 * WIDTH);
            if width == WIDTH {
                assert!(!found.slots.contains_key(&1));
                assert_eq!(TEST_REPLAY_FIELDS.get(), 0);
            } else {
                assert_eq!(found.slots[&1].len(), width);
                assert_eq!(TEST_REPLAY_FIELDS.get(), WIDTH + 2 * width);
            }
        }
        // Exercise both walks, including the Projects added above each branch
        // and the narrowing projection needed when the producer cannot prune.
        let required = consumer
            .fields
            .iter()
            .take(WIDTH / 2)
            .map(Field::column_id)
            .collect();
        for values in [false, true] {
            let mut input = plan.clone();
            if values && let LogicalPlan::WithCtes { ctes, .. } = &mut input {
                ctes[0].plan = LogicalPlan::Values {
                    schema: layout("p"),
                    rows: vec![vec![goose_value::ScalarValue::Int64(1); WIDTH]],
                };
            }
            TEST_REPLAY_FIELDS.set(0);
            TEST_PRUNE_FIELD_COMPARISONS.set(0);
            let (pruned, changed) = prune_node(input, &required, false).unwrap();
            assert!(changed);
            let LogicalPlan::WithCtes { ctes, body } = &pruned else {
                unreachable!()
            };
            assert_eq!(ctes[0].plan.schema_ref().len(), WIDTH / 2);
            assert_eq!(matches!(ctes[0].plan, LogicalPlan::Project { .. }), values);
            let LogicalPlan::Union { inputs, .. } = &**body else {
                unreachable!()
            };
            assert!(inputs.iter().all(|p| p.schema_ref().len() == WIDTH / 2));
            let work = TEST_REPLAY_FIELDS.get() + TEST_PRUNE_FIELD_COMPARISONS.get();
            // The extra pass over Values builds the producer projection.
            assert_eq!(work, if values { 34 * WIDTH } else { 33 * WIDTH });
        }
    }

    #[test]
    fn swapped_cte_keys_prevent_positional_pruning() {
        let producer = Schema::new(vec![
            Field::new("k", DataType::Int64, true).with_id(ColumnId(1)),
            Field::new("n", DataType::Int64, true).with_id(ColumnId(2)),
        ]);
        let consumer = Schema::new(vec![producer.field(1).clone(), producer.field(0).clone()]);
        let plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                materialized: true,
                plan: LogicalPlan::TableScan(TableScanSpec::new("t", producer.clone())),
            }],
            body: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: consumer.clone(),
            }),
        };
        let required = HashSet::from([consumer.field(1).column_id()]);
        let (out, changed) = prune_node(plan, &required, false).unwrap();
        assert!(!changed);
        let LogicalPlan::WithCtes { ctes, body } = &out else {
            panic!()
        };
        assert_eq!(ctes[0].plan.schema(), producer);
        assert_eq!(body.schema(), consumer);
        assert!(!prune_node(out, &required, false).unwrap().1);
    }

    #[test]
    fn cte_replay_checks_every_slot_retained_by_a_duplicate_key() {
        let field = |name, id| Field::new(name, DataType::Int64, false).with_id(ColumnId(id));
        let schema = Schema::new(vec![
            field("x", 1).with_qualifier("l"),
            field("x", 1).with_qualifier("r"),
            field("unused", 3),
        ]);
        // The requested x agrees at position zero, but retaining x also
        // retains position one, where the consumer expects y.
        let plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                materialized: true,
                plan: LogicalPlan::Values {
                    schema,
                    rows: vec![],
                },
            }],
            body: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: Schema::new(vec![field("x", 1), field("y", 2), field("unused", 3)]),
            }),
        };
        let required = HashSet::from([ColumnId(1)]);
        TEST_CTE_USE_VISITS.set(0);
        assert_eq!(
            prune_node(plan.clone(), &required, false).unwrap(),
            (plan, false)
        );
        assert_eq!(TEST_CTE_USE_VISITS.get(), 3);
    }

    #[test]
    fn cte_projection_requires_each_retained_reference_to_round_trip() {
        let schema = Schema::new(vec![
            Field::new("x", DataType::Int64, false).with_id(goose_types::ColumnId(17)),
            Field::new("x", DataType::Int64, false)
                .with_id(goose_types::ColumnId(18))
                .with_qualifier("r"),
        ]);
        let plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                materialized: true,
                plan: LogicalPlan::Values {
                    schema: schema.clone(),
                    rows: vec![],
                },
            }],
            body: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: schema.clone(),
            }),
        };
        TEST_PRUNE_VISITS.set(0);
        let (out, changed) =
            prune_node(plan, &HashSet::from([schema.field(1).column_id()]), false).unwrap();
        assert_eq!(TEST_PRUNE_VISITS.get(), 3);
        assert!(changed);
        let LogicalPlan::WithCtes { ctes, body } = &out else {
            panic!()
        };
        assert_eq!(ctes[0].plan.schema(), body.schema());
        let LogicalPlan::Project { exprs, .. } = &ctes[0].plan else {
            panic!()
        };
        assert_eq!(exprs.len(), 1);
        assert_eq!(super::super::bindings::slot(&exprs[0], &schema), Some(1));
    }

    #[test]
    fn pruning_only_removes_visible_scan_slots() {
        let schema = Schema::new(vec![
            Field::new("hidden", DataType::Int64, false).with_id(goose_types::ColumnId(17)),
            Field::new("k", DataType::Int64, false).with_id(goose_types::ColumnId(18)),
            Field::new("unused", DataType::Int64, false).with_id(goose_types::ColumnId(19)),
        ]);
        let mut scan = TableScanSpec::new("t", schema.clone());
        scan.projection = Some(vec![2, 1]);
        scan.filters
            .push(col_ref(schema.field(0)).gt(goose_ir::lit(0i64)));
        let required = HashSet::from([schema.field(1).column_id()]);
        TEST_PRUNE_VISITS.set(0);
        let (out, changed) = prune_node(LogicalPlan::TableScan(scan), &required, false).unwrap();
        assert!(changed);
        assert_eq!(TEST_PRUNE_VISITS.get(), 1);
        assert!(matches!(&out, LogicalPlan::TableScan(s) if s.projection.as_deref() == Some(&[1])));
        assert!(!prune_node(out, &required, false).unwrap().1);
    }

    #[test]
    fn deep_union_cte_is_visited_once_per_pruning_walk() {
        const DEPTH: usize = 4096;
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
        ]);
        let leaf = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
        let mut producer = leaf.clone();
        for _ in 0..DEPTH {
            producer = LogicalPlan::Union {
                inputs: vec![producer, leaf.clone()],
                all: true,
                schema: schema.clone(),
            };
        }
        let plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                materialized: true,
                plan: producer,
            }],
            body: Box::new(LogicalPlan::CteRef { id: 1, schema }),
        };
        TEST_CTE_USE_VISITS.set(0);
        TEST_PRUNE_VISITS.set(0);
        let (_, changed) = ProjectionPruning.optimize(plan).unwrap();
        assert!(!changed);
        // WithCtes and its reference, DEPTH unions and DEPTH + 1 leaves.
        let nodes = 2 * DEPTH + 3;
        assert_eq!(TEST_CTE_USE_VISITS.get(), nodes);
        assert_eq!(TEST_PRUNE_VISITS.get(), nodes);
    }

    #[test]
    fn right_join_requires_a_unique_infallible_left_key() {
        let left = Schema::new(vec![
            Field::new("l", DataType::Int64, false).with_id(ColumnId(1)),
        ]);
        let right = Schema::new(vec![
            Field::new("r", DataType::Int64, false).with_id(ColumnId(2)),
        ]);
        for rows in [1, 2] {
            let plan = LogicalPlan::Join {
                left: Box::new(LogicalPlan::Values {
                    schema: left.clone(),
                    rows: vec![vec![goose_value::ScalarValue::Int64(1)]; rows],
                }),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "t",
                    right.clone(),
                ))),
                join_type: JoinType::Right,
                on: vec![(col_ref(left.field(0)), col_ref(right.field(0)))],
                filter: None,
                schema: left.merge(&right),
            };
            let (plan, _) =
                prune_node(plan, &HashSet::from([right.field(0).column_id()]), false).unwrap();
            assert_eq!(matches!(plan, LogicalPlan::TableScan(_)), rows == 1);
        }
    }
}
