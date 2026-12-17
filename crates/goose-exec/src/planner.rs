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

pub(crate) mod aggregate;
pub mod demand;
mod display;
pub use demand::ColumnDemand;
mod join;
mod order;
mod physical;
pub(crate) mod prune;
pub use display::ScanPruning;
pub(crate) use join::can_partition_uncorrelated_mark_in;
pub(crate) use join::distribution_keys;
pub(crate) use join::is_unfiltered_membership;
pub(crate) use join::swap_build_side;
pub use physical::PhysicalCteDef;
pub use physical::PhysicalPlan;
pub(crate) use prune::prune_join_outputs;
pub(crate) mod build_side;
pub(crate) mod eager;
pub use build_side::BuildSide;
pub use build_side::LeftBuild;
pub use build_side::WitnessSpec;
pub mod prop_model;
pub(crate) mod properties;
pub mod search;
pub mod trace;
pub use prop_model::CanonicalExpr;
pub use prop_model::DeliveredDist;
pub use prop_model::DeliveredProps;
pub use prop_model::DistributionReq;
pub use prop_model::EnforceAction;
pub use prop_model::OrderKeyProp;
pub use prop_model::OrderReq;
pub use prop_model::PhysicalCost;
pub use prop_model::PropKey;
pub use prop_model::RequiredProps;
use properties::Delivered;
use properties::Required;
pub(crate) use properties::hash_partitioning;
pub use search::CteBinding;
pub use search::CteEnvId;
pub use search::MAX_SEARCH_STATES;
pub use search::PhysSearchKey;
pub use search::PhysWinner;
pub use search::PhysicalSearchEngine;
pub use search::ReqPropsId;
pub use search::SearchStats;
pub use trace::CandidateStatus;
pub use trace::PhysicalCandidateTrace;
pub use trace::PhysicalPlannerTrace;
pub use trace::PhysicalTraceNode;
pub use trace::PhysicalTraceOptions;
pub(crate) mod cardinality;
pub(crate) mod filter_lineage;
pub(crate) mod size;
mod verify;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Display;
use std::sync::Arc;

use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::next_column_id;
use goose_ir::properties::OrderKey;
use goose_ir::split_conjunction;
use goose_vector::TableSource;
pub use size::FanoutEstimate;
pub use verify::VerifyError;
pub use verify::VerifyErrorKind;

use crate::config::ExecutionConfig;
use crate::error::ExecError;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::HashAggMode;

fn join_display<T: Display>(items: &[T]) -> String {
    items
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn all_field_keys(schema: &Schema) -> HashSet<ColumnId> {
    schema
        .fields
        .iter()
        .map(Field::column_id)
        .filter(|id| id.is_bound())
        .collect()
}

fn uses_cte_as_asof_build(plan: &LogicalPlan) -> bool {
    plan.try_visit(&mut |node| -> Result<(), ()> {
        if let LogicalPlan::Join {
            right,
            kind: goose_ir::JoinKind::Asof(_),
            ..
        } = node
        {
            right.try_visit(&mut |input| match input {
                LogicalPlan::CteRef { .. } => Err(()),
                _ => Ok(()),
            })?;
        }
        Ok(())
    })
    .is_err()
}

fn default_key_positions(default_groups: &[Vec<ScalarValue>], positions: &[usize]) -> Vec<usize> {
    if default_groups.is_empty() {
        Vec::new()
    } else {
        positions.to_vec()
    }
}

pub(crate) fn wrap_single_exchange(plan: PhysicalPlan, num_workers: usize) -> PhysicalPlan {
    Required::partition(Partitioning::Single, num_workers, false).enforce(plan)
}

pub struct PhysicalPlanner<'a> {
    pub config: &'a ExecutionConfig,
    pub catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    pub stats: Option<&'a dyn goose_ir::StatisticsProvider>,
}

impl<'a> PhysicalPlanner<'a> {
    pub fn new(
        config: &'a ExecutionConfig,
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    ) -> Self {
        Self::new_with_stats(config, catalog, None)
    }

    pub fn new_with_stats(
        config: &'a ExecutionConfig,
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
        stats: Option<&'a dyn goose_ir::StatisticsProvider>,
    ) -> Self {
        Self {
            config,
            catalog,
            stats,
        }
    }

    pub fn plan(&self, logical: &LogicalPlan) -> exn::Result<PhysicalPlan, ExecError> {
        self.plan_for_workers(logical, 1)
    }

    /// Plan exchange boundaries for the requested pool width, including workers still joining.
    pub fn plan_for_workers(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        Ok(self.plan_with_choices(logical, target_workers, false)?.0)
    }

    /// Explain the alternatives considered by the same search used for execution.
    pub fn explain_for_workers(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
    ) -> exn::Result<String, ExecError> {
        let (physical, choices) = self.plan_with_choices(logical, target_workers, true)?;
        let pruning = physical.scan_pruning(self.catalog)?;
        Ok(Self::display_choices(&physical, &choices, &pruning))
    }

    /// Format the plan and its optional optimizer cost trace without replanning.
    pub fn display_choices(
        physical: &PhysicalPlan,
        choices: &[String],
        pruning: &ScanPruning<'_>,
    ) -> String {
        let mut tree = physical.display_tree_with_pruning(pruning);
        if !choices.is_empty() {
            tree.push_str("\n== Physical alternatives ==\n");
            tree.push_str(&choices.join("\n"));
        }
        tree
    }

    /// Plan a top-level sink statement over `input` using the configured execution mode.
    pub fn plan_sink(
        &self,
        input: &LogicalPlan,
        spec: &goose_ir::SinkSpec,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        Ok(self
            .plan_optional_sink_with_choices(input, Some(spec), 1, false)?
            .0)
    }

    /// Plan the query and optionally retain the physical search trace.
    pub fn plan_with_choices(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
        trace: bool,
    ) -> exn::Result<(PhysicalPlan, Vec<String>), ExecError> {
        self.plan_optional_sink_with_choices(logical, None, target_workers, trace)
    }

    /// Plan using a caller-supplied [`goose_ir::memo::PlanMemo`] so interned `PlanId`s
    /// and cached `LogicalProperties` are reused with zero duplicate work.
    pub fn plan_with_memo(
        &self,
        logical: &LogicalPlan,
        memo: &mut goose_ir::memo::PlanMemo,
        target_workers: usize,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        Ok(self
            .plan_optional_sink_with_memo_and_trace(
                logical,
                None,
                memo,
                target_workers,
                false,
                false,
            )?
            .0)
    }

    /// Plan the query and capture the structured, human-readable [`PhysicalPlannerTrace`].
    pub fn plan_with_trace(
        &self,
        logical: &LogicalPlan,
        target_workers: usize,
    ) -> exn::Result<(PhysicalPlan, PhysicalPlannerTrace), ExecError> {
        let mut memo = goose_ir::memo::PlanMemo::new();
        self.plan_with_memo_and_trace(logical, &mut memo, target_workers)
    }

    /// Plan the query with a caller-supplied `PlanMemo` and return the [`PhysicalPlannerTrace`].
    pub fn plan_with_memo_and_trace(
        &self,
        logical: &LogicalPlan,
        memo: &mut goose_ir::memo::PlanMemo,
        target_workers: usize,
    ) -> exn::Result<(PhysicalPlan, PhysicalPlannerTrace), ExecError> {
        let (plan, _, trace) = self.plan_optional_sink_with_memo_and_trace(
            logical,
            None,
            memo,
            target_workers,
            false,
            true,
        )?;
        Ok((
            plan,
            trace.unwrap_or_else(|| {
                PhysicalPlannerTrace::new(self.config.planning_workers(target_workers))
            }),
        ))
    }

    /// Plan a query or top-level sink statement and optionally retain the physical search trace.
    pub fn plan_optional_sink_with_choices(
        &self,
        logical: &LogicalPlan,
        sink: Option<&goose_ir::SinkSpec>,
        target_workers: usize,
        trace: bool,
    ) -> exn::Result<(PhysicalPlan, Vec<String>), ExecError> {
        let mut memo = goose_ir::memo::PlanMemo::new();
        let (phys, choices, _) = self.plan_optional_sink_with_memo_and_trace(
            logical,
            sink,
            &mut memo,
            target_workers,
            trace,
            false,
        )?;
        Ok((phys, choices))
    }

    /// Unified memoized physical planning entry point shared by `plan()`, `plan_with_memo()`,
    /// `plan_with_trace()`, and `plan_optional_sink_with_choices()`.
    pub fn plan_optional_sink_with_memo_and_trace(
        &self,
        logical: &LogicalPlan,
        sink: Option<&goose_ir::SinkSpec>,
        memo: &mut goose_ir::memo::PlanMemo,
        target_workers: usize,
        trace_choices: bool,
        trace_tree: bool,
    ) -> exn::Result<(PhysicalPlan, Vec<String>, Option<PhysicalPlannerTrace>), ExecError> {
        let subquery = logical.any_expr(&mut |expr| {
            matches!(
                expr,
                Expr::OuterColumn { .. }
                    | Expr::Exists { .. }
                    | Expr::InSubquery { .. }
                    | Expr::ScalarSubquery(_)
            )
        });
        if subquery {
            return Err(exn::Exn::new(ExecError::internal(
                "Subqueries must be decorrelated before physical planning",
            )));
        }
        let num_workers = self.config.planning_workers(target_workers);
        let mut sizes = size::PlanSizer::new_with_stats(self.catalog, self.stats);
        sizes.trace = trace_choices.then(Vec::new);
        let mut engine =
            search::PhysicalSearchEngine::new(self, memo, &mut sizes, num_workers, trace_tree);
        let mut phys = match sink {
            Some(spec) => self.plan_sink_node(logical, spec, num_workers, &mut engine)?,
            None => {
                let winner = engine.optimize_root(logical, &RequiredProps::any(num_workers))?;
                (*winner.plan).clone()
            }
        };
        let tree_trace = engine.into_trace();
        let root_req = all_field_keys(&phys.schema());
        prune_join_outputs(&mut phys, &root_req, self.catalog);
        build_side::prepare(&mut phys, self.catalog);
        #[cfg(debug_assertions)]
        phys.verify_for_workers(num_workers).map_err(|err| {
            exn::Exn::new(ExecError::internal(format!(
                "Physical plan verification failed: {err}\n{}",
                phys.display_tree()
            )))
        })?;
        Ok((phys, sizes.trace.unwrap_or_default(), tree_trace))
    }

    pub(super) fn plan_with_preference_winner(
        &self,
        logical: &LogicalPlan,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
        preferred: &[Expr],
    ) -> exn::Result<search::PhysWinner, ExecError> {
        let lprops = engine.memo_properties(logical, scope);
        let cte_map = engine.cte_delivered_map(cte_env);
        match logical {
            LogicalPlan::Aggregate {
                default_groups,
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                schema,
            } => self.plan_aggregate_winner(
                logical,
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema,
                num_workers,
                engine,
                scope,
                cte_env,
                preferred,
                &lprops,
            ),
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                schema,
            } => {
                let (mut on, filter) =
                    engine
                        .sizer_mut()
                        .split_join_condition(condition.as_ref(), left, right);
                match kind {
                    goose_ir::JoinKind::Regular(join_type) => self.plan_join_winner(
                        logical,
                        left,
                        right,
                        *join_type,
                        &on,
                        &filter,
                        schema,
                        num_workers,
                        engine,
                        scope,
                        cte_env,
                        preferred,
                    ),
                    goose_ir::JoinKind::MarkIn(spec) => {
                        on.push((spec.left_expr.clone(), spec.right_expr.clone()));
                        self.plan_join_winner(
                            logical,
                            left,
                            right,
                            JoinType::LeftMarkIn,
                            &on,
                            &filter,
                            schema,
                            num_workers,
                            engine,
                            scope,
                            cte_env,
                            preferred,
                        )
                    }
                    goose_ir::JoinKind::Asof(asof) => {
                        let plan = self.plan_asof_join(
                            left,
                            right,
                            asof,
                            &on,
                            schema,
                            num_workers,
                            engine,
                            scope,
                            cte_env,
                        )?;
                        let delivered = prop_model::derive_delivered(
                            &plan,
                            num_workers,
                            &cte_map,
                            Some(&lprops),
                        );
                        let cost = engine.estimate_plan_cost_for(&plan, logical);
                        Ok(search::PhysWinner {
                            plan: Arc::new(plan),
                            delivered,
                            cost,
                        })
                    }
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                let child = engine.plan_soft_pref_winner(input, scope, cte_env, preferred)?;
                let filtered = self.elide_exact_scan_filters((*child.plan).clone(), predicate);
                let delivered = prop_model::derive_delivered_from_children(
                    &filtered,
                    &[child.delivered],
                    num_workers,
                    &cte_map,
                    Some(&lprops),
                );
                let cost = child.cost.saturating_add(engine.filter_cost_for(logical));
                Ok(search::PhysWinner {
                    plan: Arc::new(filtered),
                    delivered,
                    cost,
                })
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let mapped = remap_preference(preferred, schema, |i| {
                    let expr = &exprs[i];
                    matches!(expr, Expr::Column { .. }).then(|| expr.clone())
                });
                let child = engine.plan_soft_pref_winner(input, scope, cte_env, &mapped)?;
                let projected = PhysicalPlan::Project {
                    input: Box::new((*child.plan).clone()),
                    exprs: exprs.clone(),
                    schema: schema.clone(),
                };
                let delivered = prop_model::derive_delivered_from_children(
                    &projected,
                    &[child.delivered],
                    num_workers,
                    &cte_map,
                    Some(&lprops),
                );
                let cost = child.cost.saturating_add(engine.project_cost_for(logical));
                Ok(search::PhysWinner {
                    plan: Arc::new(projected),
                    delivered,
                    cost,
                })
            }
            LogicalPlan::Unnest {
                outer_on,
                input,
                exprs,
                fields,
            } => {
                let input_schema = input.schema();
                let mapped = remap_preference(preferred, &input_schema, |i| {
                    Some(col_ref(input_schema.field(i)))
                });
                let child = engine.plan_soft_pref_winner(input, scope, cte_env, &mapped)?;
                let inp_plan = (*child.plan).clone();
                goose_ir::plan::validate_unnest(
                    &inp_plan.schema(),
                    exprs,
                    fields,
                    outer_on.as_ref(),
                )
                .map_err(ExecError::from)?;
                let plan = PhysicalPlan::Unnest {
                    outer_on: outer_on.clone(),
                    input: Box::new(inp_plan),
                    exprs: exprs.clone(),
                    fields: fields.clone(),
                };
                let delivered = prop_model::derive_delivered_from_children(
                    &plan,
                    &[child.delivered],
                    num_workers,
                    &cte_map,
                    Some(&lprops),
                );
                let cost = child
                    .cost
                    .saturating_add(engine.leaf_work_cost_for(logical));
                Ok(search::PhysWinner {
                    plan: Arc::new(plan),
                    delivered,
                    cost,
                })
            }
            LogicalPlan::Union { inputs, schema } => {
                let mut phys_inputs = Vec::with_capacity(inputs.len());
                let mut child_dels = Vec::with_capacity(inputs.len());
                let mut total_cost = PhysicalCost::ZERO;
                for i in inputs {
                    let w = if preferred.is_empty() {
                        engine.optimize_any_winner(i, scope, cte_env, num_workers <= 1)?
                    } else {
                        let child_schema = i.schema();
                        let mapped = remap_preference(preferred, schema, |slot| {
                            let field = child_schema.fields.get(slot)?;
                            (field.data_type == schema.field(slot).data_type)
                                .then(|| col_ref(field))
                        });
                        engine.plan_soft_pref_winner(i, scope, cte_env, &mapped)?
                    };
                    total_cost = total_cost.saturating_add(w.cost);
                    child_dels.push(w.delivered);
                    phys_inputs.push((*w.plan).clone());
                }
                let plan = PhysicalPlan::Union {
                    inputs: phys_inputs,
                    schema: schema.clone(),
                };
                let delivered = prop_model::derive_delivered_from_children(
                    &plan,
                    &child_dels,
                    num_workers,
                    &cte_map,
                    Some(&lprops),
                );
                Ok(search::PhysWinner {
                    plan: Arc::new(plan),
                    delivered,
                    cost: total_cost,
                })
            }
            _ => engine.optimize_any_winner(logical, scope, cte_env, num_workers <= 1),
        }
    }

    fn plan_sink_node(
        &self,
        input: &LogicalPlan,
        spec: &goose_ir::SinkSpec,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        // Each worker writes a file for every partition value it holds. Hashing
        // rows by the partition columns gives each value a single writer.
        let input_schema = input.schema();
        let part_exprs = (num_workers > 1
            && (!spec.partition_by.is_empty() || !spec.options.iceberg_partitions.is_empty())
            && !spec.is_single_file_target()
            && !matches!(spec.format, SinkFormat::Memory | SinkFormat::Custom(_)))
        .then(|| {
            // Route equal source tuples together. Non-injective transforms may still
            // produce multiple files for the same transformed partition.
            spec.partition_by
                .iter()
                .chain(
                    spec.options
                        .iceberg_partitions
                        .iter()
                        .map(|p| &p.source_col),
                )
                .map(|name| Some(col_ref(input_schema.field(input_schema.index_of(name)?))))
                .collect::<Option<Vec<_>>>()
        })
        .flatten();
        let mut inp = match &part_exprs {
            Some(keys) => {
                let inp = engine.with_preference_benefit(None, |engine| {
                    engine.plan_soft_pref_in_scope(
                        input,
                        goose_ir::memo::ScopeId::EMPTY,
                        search::CteEnvId::EMPTY,
                        keys,
                    )
                })?;
                // A single stream, or a hash on any subset of the partition
                // columns, already gives every partition value one writer.
                let part = Partitioning::Hash(keys.clone(), num_workers);
                if properties::delivered_distribution(&inp).colocates(&inp.schema(), &part, true) {
                    inp
                } else {
                    Required::partition(part, num_workers, true).enforce(inp)
                }
            }
            None => {
                let winner = engine.optimize_root(input, &RequiredProps::any(num_workers))?;
                (*winner.plan).clone()
            }
        };
        if spec.is_single_file_target() {
            inp = wrap_single_exchange(inp, num_workers);
        }
        Ok(PhysicalPlan::Sink {
            input: Box::new(inp),
            spec: spec.clone(),
        })
    }

    /// Elide `FilterExec` conjuncts that the optimizer already pushed into `spec.filters`
    /// and that the concrete `TableSource` guarantees to evaluate exactly inside
    /// `MorselScanExec`. Never mutates `spec.filters` and never elides filters above a
    /// limited scan (`spec.limit.is_some()`), because `LIMIT -> FILTER` is not equivalent
    /// to `FILTER -> LIMIT`.
    fn elide_exact_scan_filters(&self, inp: PhysicalPlan, predicate: &Expr) -> PhysicalPlan {
        let PhysicalPlan::Scan { spec } = inp else {
            return PhysicalPlan::Filter {
                input: Box::new(inp),
                predicate: predicate.clone(),
            };
        };
        if spec.limit.is_some() || spec.filters.is_empty() {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        }
        let Some(ts) = self.catalog.get(&spec.table_name) else {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        };
        let full_schema = &spec.schema;
        let output_schema = spec
            .projection
            .as_ref()
            .and_then(|indices| full_schema.project(indices).ok());
        let scan_slots_match = |expr: &Expr| -> bool {
            let (Some(projected), Some(indices)) =
                (output_schema.as_ref(), spec.projection.as_deref())
            else {
                return true;
            };
            !expr.any_expr(&mut |node| {
                matches!(node, Expr::Column { .. })
                    && goose_ir::properties::column_slot(node, projected)
                        .and_then(|i| indices.get(i))
                        .is_none_or(|&scan_i| {
                            goose_ir::properties::column_slot(node, full_schema) != Some(scan_i)
                        })
            })
        };
        let normalize_in_scan = |expr: &Expr| -> Option<Expr> {
            let mut ok = true;
            let normalized =
                goose_ir::transform_expr_up_infallible(expr.clone(), &mut |node| match &node {
                    Expr::Column {
                        id,
                        qualifier,
                        name,
                        data_type,
                    } => match full_schema.resolve_column(*id, qualifier.as_deref(), name) {
                        Some(slot) => goose_ir::Transformed::yes(Expr::Column {
                            id: ColumnId(slot as u32 + 1),
                            qualifier: None,
                            name: full_schema.field(slot).name.clone(),
                            data_type: data_type.clone(),
                        }),
                        None => {
                            ok = false;
                            goose_ir::Transformed::no(node)
                        }
                    },
                    _ => goose_ir::Transformed::no(node),
                })
                .data;
            ok.then_some(normalized)
        };
        let exact_pushed: Vec<Expr> = spec
            .filters
            .iter()
            .filter(|pushed| ts.supports_exact_filter(pushed))
            .filter_map(normalize_in_scan)
            .collect();
        if exact_pushed.is_empty() {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        }
        let mut residual = Vec::new();
        let mut elided_any = false;
        for c in split_conjunction(predicate.clone()) {
            let covered = scan_slots_match(&c)
                && normalize_in_scan(&c).is_some_and(|norm| exact_pushed.contains(&norm));
            if covered {
                elided_any = true;
            } else {
                residual.push(c);
            }
        }
        if !elided_any {
            return PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan { spec }),
                predicate: predicate.clone(),
            };
        }
        let scan_node = PhysicalPlan::Scan { spec };
        match combine_conjunction(residual) {
            Some(rem) => PhysicalPlan::Filter {
                input: Box::new(scan_node),
                predicate: rem,
            },
            None => scan_node,
        }
    }
}

fn rewrite_expr_columns(expr: Expr, resolve: &impl Fn(&Expr) -> Option<Expr>) -> Option<Expr> {
    if matches!(expr, Expr::Column { .. }) {
        return resolve(&expr);
    }
    goose_ir::tree::try_map_expr_children(expr, |child| {
        rewrite_expr_columns(child, resolve)
            .map(goose_ir::tree::Transformed::yes)
            .ok_or(())
    })
    .ok()
    .map(|t| t.data)
}

impl PhysicalPlanner<'_> {
    /// When a distributed pure ranking `Window` with `partition_limit` sits directly
    /// over a prefix-chain `ROLLUP` (through optional `Project`),
    /// pass the remapped prefix window into `plan_aggregate_with_window_prune` so
    /// complete lower rollup levels prune in-place without a `SharedCte` or full
    /// `RollupOutput` materialization.
    #[expect(
        clippy::too_many_arguments,
        reason = "Window rollup input optimization carries window stage context and active memo search engine"
    )]
    pub(super) fn try_plan_window_rollup_input(
        &self,
        input: &LogicalPlan,
        window_exprs: &[goose_ir::WindowExpr],
        partition_limit: Option<usize>,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
    ) -> exn::Result<Option<PhysicalPlan>, ExecError> {
        if num_workers <= 1 {
            return Ok(None);
        }
        let Some(limit) = partition_limit.filter(|&k| k > 0) else {
            return Ok(None);
        };
        let Some(first) = window_exprs.first() else {
            return Ok(None);
        };
        if first.order_by.is_empty()
            || !window_exprs.iter().all(|w| {
                w.func.is_rank()
                    && w.filter.is_none()
                    && w.partition_by == first.partition_by
                    && w.order_by == first.order_by
            })
        {
            return Ok(None);
        }
        let Some(prefix_func) = goose_ir::WindowExpr::prefix_function(window_exprs) else {
            return Ok(None);
        };

        let mut cur = input;
        let mut part_exprs = first.partition_by.clone();
        let mut order_exprs = first.order_by.clone();
        let mut project_wrap: Option<(&[Expr], &Schema)> = None;

        loop {
            match cur {
                LogicalPlan::Project {
                    input: inner,
                    exprs,
                    schema,
                } if project_wrap.is_none() => {
                    let inner_schema = inner.schema();
                    if !exprs
                        .iter()
                        .all(|e| goose_function::expr_is_infallible(e, Some(&inner_schema)))
                    {
                        return Ok(None);
                    }
                    let map_col = |e: &Expr| {
                        let slot = goose_ir::properties::column_slot(e, schema)?;
                        let mapped = exprs.get(slot)?;
                        Some(mapped.clone())
                    };
                    let Some(next_part) = part_exprs
                        .into_iter()
                        .map(|e| rewrite_expr_columns(e, &map_col))
                        .collect::<Option<Vec<_>>>()
                    else {
                        return Ok(None);
                    };
                    let Some(next_order) = order_exprs
                        .into_iter()
                        .map(|mut s| {
                            s.expr = rewrite_expr_columns(s.expr, &map_col)?;
                            Some(s)
                        })
                        .collect::<Option<Vec<_>>>()
                    else {
                        return Ok(None);
                    };
                    part_exprs = next_part;
                    order_exprs = next_order;
                    project_wrap = Some((exprs.as_slice(), schema));
                    cur = inner;
                }
                _ => break,
            }
        }

        let LogicalPlan::Aggregate {
            input: agg_input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema: agg_schema,
        } = cur
        else {
            return Ok(None);
        };
        if grouping_sets.is_empty() {
            return Ok(None);
        }
        // Every window expression evaluated inside `RollupPrunedPartial` must be
        // infallible, deterministic, and resolve unambiguously against the finalized
        // aggregate schema.
        let expr_ok = |e: &Expr| -> bool {
            if !goose_function::expr_is_infallible(e, Some(agg_schema)) {
                return false;
            }
            !e.any_expr(&mut |node| {
                matches!(
                    node,
                    Expr::ScalarFunction {
                        func: goose_ir::ScalarFunc::SamplePriority,
                        ..
                    }
                ) || (matches!(node, Expr::Column { .. })
                    && goose_ir::properties::column_slot(node, agg_schema).is_none())
            })
        };
        if !part_exprs.iter().all(expr_ok) || !order_exprs.iter().all(|s| expr_ok(&s.expr)) {
            return Ok(None);
        }

        let local_win = goose_ir::WindowExpr {
            func: prefix_func,
            args: Vec::new(),
            partition_by: part_exprs.clone(),
            order_by: order_exprs,
            frame: None,
            filter: None,
            data_type: DataType::Int64,
        };
        let hint = aggregate::RollupWindowHint { local_win, limit };
        let agg_plan = self.plan_aggregate_with_window_prune(
            agg_input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            agg_schema,
            num_workers,
            engine,
            scope,
            cte_env,
            &part_exprs,
            Some(&hint),
        )?;
        let wrapped = match project_wrap {
            Some((exprs, schema)) => PhysicalPlan::Project {
                input: Box::new(agg_plan),
                exprs: exprs.to_vec(),
                schema: schema.clone(),
            },
            None => agg_plan,
        };
        Ok(Some(wrapped))
    }
}

/// Before shuffling rows into a partitioned or gathered ranking `Window` with a
/// `partition_limit`, prune each worker shard locally with the stage's inclusive
/// prefix ranking function (`DenseRank > Rank > RowNumber`) and project away the
/// temporary rank column. Any row whose local rank exceeds `limit` cannot enter
/// the global prefix (the prefix of a union is contained in the union of its
/// prefixes), preserving all ties and NULL sort keys while cutting shuffle
/// volume to at most `workers * partitions * limit` rows.
fn push_local_window_prefix(
    child: PhysicalPlan,
    window_exprs: &[goose_ir::WindowExpr],
    partition_limit: Option<usize>,
) -> exn::Result<PhysicalPlan, ExecError> {
    let Some(limit) = partition_limit.filter(|&k| k > 0) else {
        return Ok(child);
    };
    let Some(first) = window_exprs.first() else {
        return Ok(child);
    };
    if first.order_by.is_empty()
        || !window_exprs.iter().all(|w| {
            w.func.is_rank()
                && w.filter.is_none()
                && w.partition_by == first.partition_by
                && w.order_by == first.order_by
        })
    {
        return Ok(child);
    }
    let Some(prefix_func) = goose_ir::WindowExpr::prefix_function(window_exprs) else {
        return Ok(child);
    };
    let local_schema = child.schema();
    if !local_schema.fields.iter().enumerate().all(|(i, f)| {
        local_schema.resolve_column(f.column_id(), f.qualifier.as_deref(), &f.name) == Some(i)
    }) {
        return Ok(child);
    }
    let local_win = goose_ir::WindowExpr {
        func: prefix_func,
        args: Vec::new(),
        partition_by: first.partition_by.clone(),
        order_by: first.order_by.clone(),
        frame: None,
        filter: None,
        data_type: DataType::Int64,
    };
    let local_exprs = vec![local_win];
    let win_schema = goose_ir::WindowExpr::stage_schema(
        &local_exprs,
        &["__local_window_rank"],
        Some(limit),
        &local_schema,
    )
    .map_err(ExecError::from)?;
    let passthrough = local_schema.fields.iter().map(col_ref).collect();
    let local_window = PhysicalPlan::Window {
        input: Box::new(child),
        window_exprs: local_exprs,
        partition_limit: Some(limit),
        partial: true,
        schema: win_schema,
    };
    Ok(PhysicalPlan::Project {
        input: Box::new(local_window),
        exprs: passthrough,
        schema: local_schema,
    })
}

/// Resolve a join key expression through pass-through `Filter`/`Project`
/// wrappers down to a column slot in `CteRef { id: cte_id }`.
fn resolve_cte_key_slot(mut plan: &LogicalPlan, cte_id: u64, expr: &Expr) -> Option<usize> {
    let mut current = expr.clone();
    loop {
        match plan {
            LogicalPlan::CteRef { id, schema } if *id == cte_id => {
                return goose_ir::properties::column_slot(&current, schema);
            }
            LogicalPlan::Filter { input, .. } => {
                plan = input;
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let slot = goose_ir::properties::column_slot(&current, schema)?;
                let mapped = exprs.get(slot)?;
                if !matches!(mapped, Expr::Column { .. }) {
                    return None;
                }
                current = mapped.clone();
                plan = input;
            }
            _ => return None,
        }
    }
}

fn cte_delivered_partitioning(plan: &PhysicalPlan) -> Option<Partitioning> {
    match plan {
        PhysicalPlan::Exchange {
            partitioning: Partitioning::Broadcast,
            ..
        } => Some(Partitioning::Broadcast),
        _ => hash_partitioning(plan),
    }
}

fn extract_hash_slots(plan: &PhysicalPlan, cte_schema: &Schema) -> Option<Vec<usize>> {
    let Partitioning::Hash(keys, _) = hash_partitioning(plan)? else {
        return None;
    };
    let mut slots = Vec::with_capacity(keys.len());
    for key in &keys {
        let slot = goose_ir::properties::column_slot(key, cte_schema)?;
        if !slots.contains(&slot) {
            slots.push(slot);
        }
    }
    (!slots.is_empty()).then_some(slots)
}

/// Returns true if `plan` is directly `CteRef { id: cte_id }`, without intervening physical unary
/// operators like `Filter` or `Project` that cannot safely consume a pre-broadcasted stream
/// without triggering `LayoutRepair` or wasting wire bytes on filtered rows.
fn is_direct_broadcast_cte_ref(plan: &LogicalPlan, cte_id: u64) -> bool {
    matches!(plan, LogicalPlan::CteRef { id, .. } if *id == cte_id)
}

#[derive(Debug, Clone)]
struct CteHashDemand {
    slots: Vec<usize>,
    bytes: u64,
    subset_ok: bool,
    broadcast_preferred: bool,
}

#[derive(Debug, Default)]
struct CteDemandSummary {
    ref_count: usize,
    all_broadcast_right_builds: bool,
    individual_broadcast_cost: u64,
    hash_demands: Vec<CteHashDemand>,
}

fn resolve_cte_expr_slots(plan: &LogicalPlan, cte_id: u64, exprs: &[&Expr]) -> Option<Vec<usize>> {
    let mut slots = Vec::new();
    for expr in exprs {
        let slot = resolve_cte_key_slot(plan, cte_id, expr)?;
        if !slots.contains(&slot) {
            slots.push(slot);
        }
    }
    (!slots.is_empty()).then_some(slots)
}

#[stacksafe::stacksafe]
fn visit_cte_consumers(
    plan: &LogicalPlan,
    cte_id: u64,
    in_broadcast_right_context: bool,
    sizes: &mut size::PlanSizer<'_>,
    broadcast_threshold: u64,
    num_workers: usize,
    summary: &mut CteDemandSummary,
) {
    match plan {
        LogicalPlan::CteRef { id, .. } if *id == cte_id => {
            summary.ref_count += 1;
            if !in_broadcast_right_context {
                summary.all_broadcast_right_builds = false;
            }
        }
        LogicalPlan::Filter { input, .. } | LogicalPlan::Project { input, .. } => {
            visit_cte_consumers(
                input,
                cte_id,
                false,
                sizes,
                broadcast_threshold,
                num_workers,
                summary,
            );
        }
        LogicalPlan::Join {
            left,
            right,
            kind,
            condition,
            ..
        } if !kind.is_asof() => {
            let Some(join_type) = kind.non_asof_join_type() else {
                unreachable!("asof excluded above");
            };
            let l_est = sizes.size(left);
            let r_est = sizes.size(right);
            let l_schema = left.schema();
            let r_schema = right.schema();
            let (dist_keys, _) = sizes.split_join_condition(condition.as_ref(), left, right);
            let same_type_equi_keys = !dist_keys.is_empty()
                && dist_keys.iter().all(|(l, r)| {
                    l.data_type(&l_schema)
                        .ok()
                        .zip(r.data_type(&r_schema).ok())
                        .is_some_and(|(lt, rt)| lt == rt)
                });
            let repart_cost = goose_ir::stats::repartition_exchange_cost(
                l_est.est_bytes.saturating_add(r_est.est_bytes),
                broadcast_threshold,
                num_workers,
            );
            let right_bcast_allowed = matches!(
                join_type,
                JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
            );
            let right_bcast = right_bcast_allowed
                .then(|| {
                    goose_ir::stats::broadcast_exchange_cost(
                        r_est.broadcast_bytes,
                        l_est.est_bytes,
                        Some(repart_cost),
                        broadcast_threshold,
                        num_workers,
                    )
                })
                .flatten();
            let left_bcast = matches!(join_type, JoinType::Inner | JoinType::Right)
                .then(|| {
                    goose_ir::stats::broadcast_exchange_cost(
                        l_est.broadcast_bytes,
                        r_est.est_bytes,
                        Some(repart_cost),
                        broadcast_threshold,
                        num_workers,
                    )
                })
                .flatten();
            let guaranteed_right_bcast = right_bcast.filter(|&rc| {
                same_type_equi_keys && rc < repart_cost && left_bcast.is_none_or(|lc| rc < lc)
            });
            let left_prefers_bcast = left_bcast
                .is_some_and(|lc| lc < repart_cost && right_bcast.is_none_or(|rc| lc < rc));
            let join_broadcasts = guaranteed_right_bcast.is_some() || left_prefers_bcast;
            let right_is_direct_bcast = is_direct_broadcast_cte_ref(right, cte_id);
            let right_in_bcast_ctx =
                if right_is_direct_bcast && let Some(rc) = guaranteed_right_bcast {
                    summary.individual_broadcast_cost =
                        summary.individual_broadcast_cost.saturating_add(rc);
                    true
                } else {
                    false
                };

            if same_type_equi_keys && !matches!(join_type, JoinType::Cross) {
                let left_keys: Vec<&Expr> = dist_keys.iter().map(|(l, _)| l).collect();
                if let Some(slots) = resolve_cte_expr_slots(left, cte_id, &left_keys) {
                    summary.hash_demands.push(CteHashDemand {
                        slots,
                        bytes: l_est.est_bytes,
                        subset_ok: true,
                        broadcast_preferred: join_broadcasts,
                    });
                }
                let right_keys: Vec<&Expr> = dist_keys.iter().map(|(_, r)| r).collect();
                if let Some(slots) = resolve_cte_expr_slots(right, cte_id, &right_keys) {
                    summary.hash_demands.push(CteHashDemand {
                        slots,
                        bytes: r_est.est_bytes,
                        subset_ok: true,
                        broadcast_preferred: join_broadcasts,
                    });
                }
            }

            visit_cte_consumers(
                left,
                cte_id,
                false,
                sizes,
                broadcast_threshold,
                num_workers,
                summary,
            );
            visit_cte_consumers(
                right,
                cte_id,
                right_in_bcast_ctx,
                sizes,
                broadcast_threshold,
                num_workers,
                summary,
            );
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            ..
        } => {
            if !group_exprs.is_empty() && grouping_sets.is_empty() {
                let keys: Vec<&Expr> = group_exprs.iter().collect();
                if let Some(slots) = resolve_cte_expr_slots(input, cte_id, &keys) {
                    let input_bytes = sizes.size(input).est_bytes;
                    let input_schema = input.schema();
                    let can_partial = default_groups.is_empty()
                        && aggr_exprs.iter().all(|a| {
                            crate::operators::hash_agg::AggSpec::from_expr(a, &input_schema)
                                .is_ok_and(|spec| !spec.distinct && !spec.func.is_holistic())
                        });
                    // Mirror `ExchangeVolume::Partial`: a 2-phase partial aggregate only
                    // shuffles `min(input_bytes, grouped_bytes * workers)`.
                    let bytes = if can_partial {
                        let grouped_bytes = sizes.size(plan).est_bytes;
                        input_bytes.min(grouped_bytes.saturating_mul(num_workers as u64))
                    } else {
                        input_bytes
                    };
                    summary.hash_demands.push(CteHashDemand {
                        slots,
                        bytes,
                        subset_ok: default_groups.is_empty(),
                        broadcast_preferred: false,
                    });
                }
            }
            visit_cte_consumers(
                input,
                cte_id,
                false,
                sizes,
                broadcast_threshold,
                num_workers,
                summary,
            );
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            ..
        } => {
            if let Some(first) = window_exprs.first()
                && !first.partition_by.is_empty()
                && window_exprs
                    .iter()
                    .all(|w| w.partition_by == first.partition_by)
            {
                let keys: Vec<&Expr> = first.partition_by.iter().collect();
                if let Some(slots) = resolve_cte_expr_slots(input, cte_id, &keys) {
                    let bytes = sizes.size(input).est_bytes;
                    summary.hash_demands.push(CteHashDemand {
                        slots,
                        bytes,
                        subset_ok: true,
                        broadcast_preferred: false,
                    });
                }
            }
            visit_cte_consumers(
                input,
                cte_id,
                false,
                sizes,
                broadcast_threshold,
                num_workers,
                summary,
            );
        }
        LogicalPlan::WithCtes { ctes, body } => {
            let shadowed = ctes.iter().any(|c| c.id == cte_id);
            for c in ctes {
                if c.id == cte_id {
                    break;
                }
                visit_cte_consumers(
                    &c.plan,
                    cte_id,
                    false,
                    sizes,
                    broadcast_threshold,
                    num_workers,
                    summary,
                );
            }
            if !shadowed {
                visit_cte_consumers(
                    body,
                    cte_id,
                    false,
                    sizes,
                    broadcast_threshold,
                    num_workers,
                    summary,
                );
            }
        }
        other => {
            for child in other.children() {
                visit_cte_consumers(
                    child,
                    cte_id,
                    false,
                    sizes,
                    broadcast_threshold,
                    num_workers,
                    summary,
                );
            }
        }
    }
}

fn collect_cte_demands(
    cte_id: u64,
    consumers: &[&LogicalPlan],
    sizes: &mut size::PlanSizer<'_>,
    broadcast_threshold: u64,
    num_workers: usize,
) -> CteDemandSummary {
    let mut summary = CteDemandSummary {
        ref_count: 0,
        all_broadcast_right_builds: true,
        individual_broadcast_cost: 0,
        hash_demands: Vec::new(),
    };
    for consumer in consumers {
        visit_cte_consumers(
            consumer,
            cte_id,
            false,
            sizes,
            broadcast_threshold,
            num_workers,
            &mut summary,
        );
    }
    if summary.ref_count == 0 {
        summary.all_broadcast_right_builds = false;
    }
    summary
}

fn cte_hash_saved_cost(
    candidate: &[usize],
    demands: &[CteHashDemand],
    broadcast_threshold: u64,
    num_workers: usize,
) -> u64 {
    if candidate.is_empty() {
        return 0;
    }
    let mut saved = 0u64;
    for d in demands {
        if d.broadcast_preferred {
            continue;
        }
        // Any non-empty subset colocates equi-joins, standard aggregates, distinct, and
        // window partitions; ROLLUP / GROUPING SETS (`!subset_ok`) require the exact key set.
        let satisfied = if d.subset_ok {
            candidate.iter().all(|s| d.slots.contains(s))
        } else {
            candidate.len() == d.slots.len() && candidate.iter().all(|s| d.slots.contains(s))
        };
        if satisfied {
            let cost = goose_ir::stats::repartition_exchange_cost(
                d.bytes,
                broadcast_threshold,
                num_workers,
            );
            saved = saved.saturating_add(cost);
        }
    }
    saved
}

fn cte_subset_slot_has_safe_ndv(
    cte_plan: &LogicalPlan,
    cte_schema: &Schema,
    slot: usize,
    sizes: &size::PlanSizer<'_>,
    num_workers: usize,
) -> bool {
    let Some(field) = cte_schema.fields.get(slot) else {
        return false;
    };
    let min_ndv = (num_workers as u64).saturating_mul(8).max(64);
    let key = col_ref(field);
    let Some(mut domain) = sizes.ndv(cte_plan, &key) else {
        return false;
    };
    if field.data_type == DataType::Boolean {
        domain = domain.min(3);
    }
    domain >= min_ndv
}

/// Choose the cost-weighted hash-partitioning key set for a shared CTE across all
/// join, aggregate, distinct, and window consumers.
fn choose_best_cte_hash_keys(
    summary: &CteDemandSummary,
    cte_plan: &LogicalPlan,
    cte_schema: &Schema,
    sizes: &size::PlanSizer<'_>,
    broadcast_threshold: u64,
    num_workers: usize,
) -> Option<(Vec<usize>, u64)> {
    let mut candidates: Vec<Vec<usize>> = Vec::new();
    for d in &summary.hash_demands {
        if d.broadcast_preferred {
            continue;
        }
        if !candidates.contains(&d.slots) {
            candidates.push(d.slots.clone());
        }
    }
    // Synthesize single-column subset candidates only when the column has enough distinct
    // values (`>= max(64, 8 * workers)`) to avoid skewing the entire shared CTE onto a few buckets.
    for d in &summary.hash_demands {
        if d.broadcast_preferred || !d.subset_ok || d.slots.len() <= 1 {
            continue;
        }
        for &slot in &d.slots {
            let single = vec![slot];
            if !candidates.contains(&single)
                && cte_subset_slot_has_safe_ndv(cte_plan, cte_schema, slot, sizes, num_workers)
            {
                candidates.push(single);
            }
        }
    }
    candidates
        .into_iter()
        .map(|slots| {
            let saved = cte_hash_saved_cost(
                &slots,
                &summary.hash_demands,
                broadcast_threshold,
                num_workers,
            );
            (slots, saved)
        })
        .filter(|(_, saved)| *saved > 0)
        .max_by(|(a_slots, a_saved), (b_slots, b_saved)| {
            a_saved
                .cmp(b_saved)
                .then_with(|| a_slots.len().cmp(&b_slots.len()))
                .then_with(|| b_slots.cmp(a_slots))
        })
}

// A pass-through project or relation alias may rename a window partition key.
fn remap_preference(
    preferred: &[Expr],
    output: &Schema,
    source: impl Fn(usize) -> Option<Expr>,
) -> Vec<Expr> {
    preferred
        .iter()
        .map(|key| {
            goose_ir::transform_expr_up(key.clone(), &mut |node| {
                if let Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } = &node
                {
                    let expr = output
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .and_then(&source)
                        .ok_or_else(|| {
                            goose_ir::IrError::InvalidPlan(
                                "Partition column is computed or missing".into(),
                            )
                        })?;
                    return Ok(goose_ir::Transformed::yes(expr));
                }
                Ok(goose_ir::Transformed::no(node))
            })
            .map(|v| v.data)
        })
        .collect::<Result<Vec<_>, _>>()
        .unwrap_or_default()
}

pub(crate) fn hash_or_single_partitioning(
    keys: &[Expr],
    positions: &[usize],
    num_workers: usize,
) -> Partitioning {
    if keys.is_empty() {
        Partitioning::Single
    } else {
        Partitioning::Hash(partition_keys(keys, positions), num_workers)
    }
}

fn partition_keys(group_keys: &[Expr], positions: &[usize]) -> Vec<Expr> {
    if positions.is_empty() {
        group_keys.to_vec()
    } else {
        positions.iter().map(|&i| group_keys[i].clone()).collect()
    }
}

/// Estimate projected scan work, including columns needed only to evaluate filters.
pub fn estimate_scan_work(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u64 {
    estimate_scan_work_with_stats(spec, catalog, None)
}

pub fn estimate_scan_work_with_stats(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    stats: Option<&dyn goose_ir::StatisticsProvider>,
) -> u64 {
    let mut spec = spec.clone();
    if let Some(cols) = &mut spec.projection {
        let mut refs = HashSet::new();
        for f in &spec.filters {
            f.referenced_columns(&mut refs);
        }
        cols.extend(refs.iter().filter_map(|name| spec.schema.index_of(name)));
        cols.sort_unstable();
        cols.dedup();
    }
    let output_work = size::PlanSizer::new_with_stats(catalog, stats)
        .scan(&spec, &spec.filters)
        .est_bytes;
    // A highly selective row predicate can still require every storage group. A pushed
    // LIMIT, on the other hand, may stop the scan before all candidate groups are read.
    if spec.limit.is_some() {
        return output_work;
    }
    let input_bytes = catalog.get(&spec.table_name).and_then(|source| {
        source.estimated_scan_input_bytes(spec.projection.as_deref(), &spec.filters)
    });
    output_work.max(input_bytes.unwrap_or_default())
}
