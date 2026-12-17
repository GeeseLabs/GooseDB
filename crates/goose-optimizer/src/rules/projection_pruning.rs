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

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::SchemaSlotIndex;

use super::cte::Replay;
use crate::OptimizerRule;

/// Top-down column pruning: tracks required column keys (`ColumnId` when bound) from root to
/// leaves, pruning unused `Project` outputs and populating `TableScan.projection`.
pub struct ProjectionPruning;

impl OptimizerRule for ProjectionPruning {
    fn name(&self) -> &'static str {
        "ProjectionPruning"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let mut memo = PlanMemo::new();
        prune_output(plan, false, &mut memo)
    }

    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), IrError> {
        prune_output(plan, false, memo)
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
        let mut memo = PlanMemo::new();
        prune_output(plan, true, &mut memo)
    }

    fn optimize_with_memo(
        &self,
        plan: LogicalPlan,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool), IrError> {
        prune_output(plan, true, memo)
    }
}

fn prune_output(
    plan: LogicalPlan,
    join_payloads: bool,
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool), IrError> {
    let required = plan
        .schema_ref()
        .fields
        .iter()
        .map(Field::column_id)
        .filter(|id| id.is_bound())
        .collect();
    prune_node_with_memo(plan, &required, join_payloads, memo)
}

#[cfg(feature = "test-utils")]
pub(crate) fn prune_node(
    plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    join_payloads: bool,
) -> Result<(LogicalPlan, bool), IrError> {
    let mut memo = PlanMemo::new();
    prune_node_with_memo(plan, required, join_payloads, &mut memo)
}

#[stacksafe::stacksafe]
fn contains_left_or_right_join(plan: &LogicalPlan) -> bool {
    if matches!(
        plan,
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Left | JoinType::Right),
            ..
        }
    ) {
        return true;
    }
    let mut found = false;
    let Ok(()) = plan.try_for_each_child(|child| {
        if !found && contains_left_or_right_join(child) {
            found = true;
        }
        Ok::<_, std::convert::Infallible>(())
    });
    found
}

fn prune_node_with_memo(
    plan: LogicalPlan,
    required: &HashSet<ColumnId>,
    join_payloads: bool,
    memo: &mut PlanMemo,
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
        scope: ScopeId::EMPTY,
        track_cte_facts: contains_left_or_right_join(&plan),
    };
    prune(plan, required, &state, memo)
}

pub(crate) mod types {
    use super::*;

    #[derive(Default)]
    pub struct CteUses<'a> {
        pub slots: HashMap<u64, HashSet<usize>>,
        pub consumers: HashMap<u64, Vec<&'a Schema>>,
    }
}
use types::*;

#[cfg(feature = "test-utils")]
pub(crate) mod test_counters {
    std::thread_local! {
        pub static TEST_CTE_USE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_PRUNE_FIELD_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_PRUNE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}
#[cfg(feature = "test-utils")]
use test_counters::*;

// Count full scans at their width and each indexed probe at unit cost.
fn count_fields(_n: usize) {
    #[cfg(feature = "test-utils")]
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
    scope: ScopeId,
    track_cte_facts: bool,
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
    field: &goose_ir::Field,
    required: &HashSet<ColumnId>,
    input: &Schema,
) -> bool {
    required.contains(&field.column_id()) || may_fail(expr, input)
}

/// Whether pruning keeps an aggregate output; see [`keeps_projection`].
fn keeps_aggregate(
    agg: &Expr,
    field: &goose_ir::Field,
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
    schema: &Schema,
    required: &HashSet<ColumnId>,
) -> Option<Vec<usize>> {
    let keep = required_indices(schema, required);
    if keep.len() >= schema.len() || schema.len() <= 1 {
        return None;
    }
    if inputs.iter().any(|p| p.schema_ref().len() != schema.len()) {
        return None;
    }
    let schema_index = slot_index(schema);
    let slot_unique_in_schema = |i: usize| {
        count_fields(1);
        schema_index.unique_slot(&col_ref(schema.field(i))) == Some(i)
    };
    if keep.is_empty() {
        // Under COUNT(*), pick the narrowest slot that maps unambiguously in the
        // union output schema and every branch schema, ignoring discarded slots.
        count_fields(schema.len());
        let mut candidates: Vec<usize> = (0..schema.len())
            .filter(|&i| slot_unique_in_schema(i))
            .collect();
        candidates.sort_by_key(|&i| schema.field(i).data_type.nominal_byte_width());
        let branch_schemas: Vec<_> = inputs.iter().map(LogicalPlan::schema_ref).collect();
        let branch_indices: Vec<_> = branch_schemas.iter().map(|s| slot_index(s)).collect();
        let slot = candidates.into_iter().find(|&i| {
            branch_schemas.iter().zip(&branch_indices).all(|(s, idx)| {
                count_fields(1);
                idx.unique_slot(&col_ref(s.field(i))) == Some(i)
            })
        })?;
        return Some(vec![slot]);
    }
    let valid = keep.iter().all(|&i| slot_unique_in_schema(i))
        && inputs.iter().all(|p| {
            let s = p.schema_ref();
            let index = slot_index(&s);
            keep.iter().all(|&i| {
                count_fields(1);
                index.unique_slot(&col_ref(s.field(i))) == Some(i)
            })
        });
    valid.then_some(keep)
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
        LogicalPlan::Sort { input, exprs } => Some((
            input,
            required_for(input, required.clone(), exprs.iter().map(|e| &e.expr)),
        )),
        LogicalPlan::Limit { input, .. } => Some((input, required.clone())),
        _ => None,
    }
}

#[stacksafe::stacksafe]
pub(crate) fn collect_cte_uses<'a>(
    plan: &'a LogicalPlan,
    required: &HashSet<ColumnId>,
    found: &mut CteUses<'a>,
) -> Result<(), IrError> {
    #[cfg(feature = "test-utils")]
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
            grouping_sets,
            aggr_exprs,
            schema,
            ..
        } => {
            let input_schema = input.schema_ref();
            let key_count = goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
            let kept = aggr_exprs
                .iter()
                .zip(schema.fields.iter().skip(key_count))
                .filter(|(agg, f)| keeps_aggregate(agg, f, required, &input_schema))
                .map(|(e, _)| e);
            collect(
                input,
                required_for(input, HashSet::new(), group_exprs.iter().chain(kept)),
            )
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let (left_req, right_req) = kind.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                condition.as_ref(),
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
        LogicalPlan::Union { inputs, schema } => {
            let keep = narrow_union_indices(inputs, schema, required);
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
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool), IrError> {
    let (plan, changed) = prune(plan, required, uses, memo)?;
    if uses.join_payloads
        && matches!(
            plan,
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(_) | goose_ir::JoinKind::MarkIn(_),
                ..
            } | LogicalPlan::TableScan(_)
                | LogicalPlan::Filter { .. }
        )
    {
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
    memo: &mut PlanMemo,
) -> Result<(LogicalPlan, bool), IrError> {
    #[cfg(feature = "test-utils")]
    TEST_PRUNE_VISITS.with(|c| c.set(c.get() + 1));
    if let Some((_, keys)) = passthrough_input(&plan, required) {
        let result = goose_ir::map_plan_children(plan, |p| {
            let (data, transformed) = prune(p, &keys, uses, memo)?;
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
            let (final_exprs, final_schema, proj_changed) =
                if kept_exprs.is_empty() && !exprs.is_empty() {
                    let constant = vec![goose_ir::lit(true).alias("__const")];
                    let already_const = *exprs == constant
                        && schema.len() == 1
                        && schema.field(0).name == "__const"
                        && schema.field(0).data_type == goose_ir::DataType::Boolean
                        && !schema.field(0).nullable
                        && schema.field(0).column_id().is_bound();
                    if already_const {
                        (constant, schema.clone(), false)
                    } else {
                        let fields = Schema::new(vec![
                            goose_ir::Field::new("__const", goose_ir::DataType::Boolean, false)
                                .with_id(goose_ir::next_column_id()),
                        ]);
                        (constant, fields, true)
                    }
                } else {
                    (kept_exprs, Schema::new(kept_fields), dropped)
                };

            let child_req = required_for(input, HashSet::new(), &final_exprs);
            let (new_input, child_changed) = prune(input.take(), &child_req, uses, memo)?;
            **input = new_input;
            *exprs = final_exprs;
            *schema = final_schema;
            Ok((plan, proj_changed || child_changed))
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            schema: old_schema,
        } => {
            let before = window_exprs.len();
            let base_len = old_schema.len().saturating_sub(window_exprs.len());
            let old_win_ids: Vec<Option<goose_ir::ColumnId>> = (0..window_exprs.len())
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
            let (new_input, child_changed) = prune(input.take(), &child_req, uses, memo)?;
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
            grouping_sets,
            aggr_exprs,
            schema,
            ..
        } => {
            let key_count = goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
            if schema.len() != key_count + aggr_exprs.len() {
                return Err(IrError::invalid_plan(
                    "Aggregate schema width differs from its expressions",
                ));
            }
            let original = aggr_exprs.len();
            let carrier_already = aggr_exprs.as_slice() == [goose_ir::count_star()]
                && group_exprs.is_empty()
                && grouping_sets.is_empty();
            let fields = schema.fields.split_off(key_count);
            let mut kept = Vec::new();
            let input_schema = input.schema_ref();
            for (agg, f) in std::mem::take(aggr_exprs).into_iter().zip(fields) {
                if keeps_aggregate(&agg, &f, required, &input_schema) {
                    kept.push(agg);
                    schema.fields.push(f);
                }
            }
            let mut changed = kept.len() != original;
            if group_exprs.is_empty() && grouping_sets.is_empty() && kept.is_empty() {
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
            let (new_input, input_changed) = prune(input.take(), &child_req, uses, memo)?;
            **input = new_input;
            Ok((plan, changed || input_changed))
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            schema,
        } => {
            let (left_req, right_req) = kind.input_columns(
                (&left.schema_ref(), &right.schema_ref()),
                condition.as_ref(),
                required,
            );
            if let goose_ir::JoinKind::Asof(asof) = kind {
                let (new_left, lc) = prune(left.take(), &left_req, uses, memo)?;
                let (new_right, rc) = prune(right.take(), &right_req, uses, memo)?;
                let new_schema = Schema::new(JoinType::from(asof.join_type).output_columns(
                    new_left.schema().fields,
                    new_right.schema().fields,
                    |f| f.nullable = true,
                ));
                let schema_changed = new_schema != *schema;
                **left = new_left;
                **right = new_right;
                *schema = new_schema;
                return Ok((plan, lc || rc || schema_changed));
            }
            let Some(join_type) = kind.non_asof_join_type() else {
                unreachable!("asof handled above");
            };

            let (new_left, lc) = prune_join_input(left.take(), &left_req, uses, memo)?;
            let (new_right, rc) = prune_join_input(right.take(), &right_req, uses, memo)?;
            let ls = new_left.schema();
            let rs = new_right.schema();
            if matches!(join_type, JoinType::Left | JoinType::Right) {
                let (on, filter) =
                    super::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs);
                if filter.as_ref().is_none_or(Expr::is_infallible) {
                    let preserve_left = join_type == JoinType::Left;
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
                            let facts = memo.properties(nullable, uses.scope);
                            facts.infallible && facts.unique_on(&k)
                        }) {
                            let preserved = if preserve_left { new_left } else { new_right };
                            return Ok((prune(preserved, required, uses, memo)?.0, true));
                        }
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
                let outer_scope = local.scope;
                let def_scope = if local.track_cte_facts {
                    memo.mask_scope(outer_scope, cte.id)
                } else {
                    outer_scope
                };
                local.scope = def_scope;
                local.projections.remove(&cte.id);
                let original = cte.plan.schema();
                let wanted = producer_keys(&original, local.uses.get(&cte.id));
                let (mut child, child_changed) = prune(cte.plan.take(), &wanted, &local, memo)?;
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
                if local.track_cte_facts {
                    let def_id = memo.intern(&child);
                    let _ = memo.properties_for_id(&child, def_id, def_scope);
                    local.scope = memo.extend_scope(outer_scope, cte.id, def_id, def_scope);
                } else {
                    local.scope = outer_scope;
                }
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
            let (new_body, body_changed) = prune(body.take(), required, &local, memo)?;
            changed |= body_changed;
            **body = new_body;
            Ok((plan, changed))
        }
        LogicalPlan::Union { inputs, schema } => {
            if let Some(keep) = narrow_union_indices(inputs, schema, required) {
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
                    branches.push(prune(projected, &wanted, uses, memo)?.0);
                }
                *inputs = branches;
                *schema = schema.project(&keep)?;
                return Ok((plan, true));
            }
            let (new_inputs, any_changed) = prune_set_inputs(std::mem::take(inputs), uses, memo)?;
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
    memo: &mut PlanMemo,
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
        let (child, pruned) = prune(input, &required, uses, memo)?;
        changed |= pruned;
        children.push(child);
    }
    Ok((children, changed))
}
