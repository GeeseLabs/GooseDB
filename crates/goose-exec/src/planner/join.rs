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

//! Join orientation, key coercion and input distribution.

use super::*;
use crate::config::JoinDistribution;

impl PhysicalPlanner<'_> {
    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Join asof fields alongside planner state"
    )]
    pub(super) fn plan_asof_join(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        asof: &goose_ir::AsofJoinSpec,
        on: &[(Expr, Expr)],
        schema: &Schema,
        workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        let goose_ir::AsofJoinSpec {
            join_type,
            left_time,
            right_time,
            match_op,
        } = asof;
        let mut probe = engine.plan_node_in_scope(left, scope, cte_env)?;
        let build_schema = right.schema_ref();
        let (keys, has_wide_float_key) =
            coerce_join_keys(on, &probe.schema_ref(), &build_schema, None)?;
        let unique_build = || {
            let slots = keys
                .iter()
                .map(|(_, key)| key)
                .chain([right_time])
                .filter_map(|key| goose_ir::properties::direct_slot(key, &build_schema))
                .collect::<Vec<_>>();
            goose_ir::properties::LogicalProperties::derive(right).unique_on(&slots)
        };
        // Ties make the original build order observable. Produce one ordered
        // stream before the exchange, unless the join keys and time rule out ties.
        let mut build = if workers > 1 && !unique_build() {
            PhysicalPlan::OrderedProducer {
                input: Box::new(engine.plan_single_worker_subtree(right)?),
            }
        } else {
            engine.plan_node_in_scope(right, scope, cte_env)?
        };
        let sizes = engine.sizer_mut();
        if workers > 1 {
            let l_est = sizes.size(left);
            let r_est = sizes.size(right);
            let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(workers);
            if r_est.broadcast_bytes <= broadcast_threshold
                && (r_est.broadcast_bytes <= broadcast_threshold / 8
                    || l_est.est_bytes >= r_est.broadcast_bytes.saturating_mul(2))
            {
                build = Required::partition(Partitioning::Broadcast, workers, false).enforce(build);
            } else if keys.is_empty() || has_wide_float_key {
                probe = Required::partition(Partitioning::Single, workers, false).enforce(probe);
                build = Required::partition(Partitioning::Single, workers, false).enforce(build);
            } else {
                (probe, build) = properties::JoinAlignment::new(
                    &probe,
                    &build,
                    &keys,
                    workers,
                    l_est.est_bytes,
                    r_est.est_bytes,
                )
                .apply(probe, build);
            }
        }
        Ok(PhysicalPlan::AsofJoin {
            left: Box::new(probe),
            right: Box::new(build),
            join_type: *join_type,
            on: keys,
            left_time: left_time.clone(),
            right_time: right_time.clone(),
            match_op: *match_op,
            schema: schema.clone(),
            output_projection: None,
        })
    }

    /// Search for an implementation of a grouped, joined, or unioned input under this
    /// parent's hash requirement.
    ///
    /// Multi-key `Aggregate` inputs compare natural grouping against key-aligned grouping
    /// via bounded search. `Join` and `Union` inputs forward the preference linearly once
    /// so multi-hop `Join -> Join`, `Join -> Union -> Join/Agg`, and `BroadcastJoin` chains
    /// avoid redundant shuffles without exponential re-planning.
    #[expect(
        clippy::too_many_arguments,
        reason = "Join input planning carries logical node, required keys, benefit, workers, and active memo search engine"
    )]
    fn plan_join_input(
        &self,
        logical: &LogicalPlan,
        required: &[Expr],
        benefit: Option<u64>,
        workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        if let LogicalPlan::CteRef { id, .. } = logical
            && workers > 1
            && engine.is_broadcast_cte(cte_env, *id)
        {
            return engine.with_preference_benefit(None, |engine| {
                engine.plan_broadcast_join_input(logical, scope, cte_env)
            });
        }
        if required.is_empty() || workers <= 1 {
            return engine.with_preference_benefit(None, |engine| {
                engine.plan_node_in_scope(logical, scope, cte_env)
            });
        }
        let mut base = logical;
        while let LogicalPlan::Project { input, .. } | LogicalPlan::Filter { input, .. } = base {
            base = input;
        }
        if matches!(base, LogicalPlan::Union { .. }) {
            return engine.with_preference_benefit(benefit, |engine| {
                engine.plan_soft_pref_in_scope(logical, scope, cte_env, required)
            });
        }
        if matches!(
            base,
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(_) | goose_ir::JoinKind::MarkIn(_),
                ..
            }
        ) {
            return engine.with_preference_benefit(benefit, |engine| {
                engine.plan_soft_pref_in_scope(logical, scope, cte_env, required)
            });
        }
        if !matches!(base, LogicalPlan::Aggregate {group_exprs, grouping_sets, default_groups, ..}
                if group_exprs.len() > 1 && grouping_sets.is_empty() && default_groups.is_empty())
        {
            return engine.with_preference_benefit(None, |engine| {
                engine.plan_node_in_scope(logical, scope, cte_env)
            });
        }
        let mut goal = Required::hash_subset(required, workers);
        if let Some(winner) = engine.cached_join_input(logical, scope, cte_env, required) {
            return Ok(winner);
        }
        let natural = engine.with_preference_benefit(None, |engine| {
            engine.plan_node_in_scope(logical, scope, cte_env)
        })?;
        if !goal.needs_exchange(&natural) {
            return Ok(natural);
        }
        goal.keys = Delivered::of(&natural, logical, &goal).keys;
        let alternative = engine.with_preference_benefit(benefit, |engine| {
            engine.plan_soft_pref_in_scope(logical, scope, cte_env, required)
        })?;
        let bytes = engine.sizer_mut().size(logical).est_bytes;
        let provided =
            goal.satisfied_by(&alternative, &Delivered::of(&alternative, logical, &goal));
        let choice = engine.sizer_mut().choose_cost(
            "grouped join input (additional exchange bytes)",
            &[
                (
                    size::Strategy::NaturalGrouping,
                    Some(size::Cost::exchange(bytes)),
                ),
                (
                    size::Strategy::JoinKeyGrouping,
                    provided.then_some(size::Cost::exchange(0)),
                ),
            ],
        );
        let winner = if choice == Some(size::Strategy::JoinKeyGrouping) {
            alternative
        } else {
            natural
        };
        engine.remember_join_input(logical, scope, cte_env, required, &winner);
        Ok(winner)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Join fields alongside planner state"
    )]
    pub(super) fn plan_join(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        join_type: JoinType,
        on: &[(Expr, Expr)],
        filter: &Option<Expr>,
        schema: &Schema,
        num_workers: usize,
        engine: &mut search::PhysicalSearchEngine<'_, '_>,
        scope: goose_ir::memo::ScopeId,
        cte_env: search::CteEnvId,
        preferred: &[Expr],
    ) -> exn::Result<PhysicalPlan, ExecError> {
        let same_key_types = |keys: &[(Expr, Expr)], ls: &Schema, rs: &Schema| {
            keys.iter().all(|(l, r)| {
                l.data_type(ls)
                    .is_ok_and(|t| r.data_type(rs).ok() == Some(t))
            })
        };
        let parent_benefit = engine.sizer_mut().preference_benefit();
        let (left_pref, left_benefit, right_pref, right_benefit) = if num_workers > 1 {
            let sizes = engine.sizer_mut();
            let l_logical_schema = left.schema();
            let r_logical_schema = right.schema();
            let logical_extracted = filter.as_ref().and_then(|expr| {
                (!join_type.appends_subquery_value())
                    .then(|| extract_null_join_keys(on, expr, &l_logical_schema, &r_logical_schema))
                    .flatten()
            });
            let input_keys = distribution_keys(
                join_type,
                logical_extracted
                    .as_ref()
                    .map_or(on, |(keys, _, _)| keys.as_slice()),
                logical_extracted
                    .as_ref()
                    .map_or(filter.as_ref(), |(_, rem, _)| rem.as_ref()),
                logical_extracted
                    .as_ref()
                    .map_or(&[], |(_, _, flags)| flags.as_slice()),
            );
            let l_est = sizes.size(left);
            let r_est = sizes.size(right);
            let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(num_workers);
            let repart_full = goose_ir::stats::repartition_exchange_cost(
                l_est.est_bytes.saturating_add(r_est.est_bytes),
                broadcast_threshold,
                num_workers,
            );
            let right_bcast = (!matches!(
                join_type,
                JoinType::Right | JoinType::RightSemi | JoinType::Full
            ))
            .then(|| {
                goose_ir::stats::broadcast_exchange_cost(
                    r_est.broadcast_bytes,
                    l_est.est_bytes,
                    Some(repart_full),
                    broadcast_threshold,
                    num_workers,
                )
            })
            .flatten();
            let left_bcast = matches!(
                join_type,
                JoinType::Inner | JoinType::Right | JoinType::RightSemi
            )
            .then(|| {
                goose_ir::stats::broadcast_exchange_cost(
                    l_est.broadcast_bytes,
                    r_est.est_bytes,
                    Some(repart_full),
                    broadcast_threshold,
                    num_workers,
                )
            })
            .flatten();
            let expect_broadcast_right = (join_type == JoinType::LeftMarkIn
                && input_keys.is_empty())
                || right_bcast
                    .is_some_and(|rc| rc < repart_full && left_bcast.is_none_or(|lc| rc <= lc));
            let expect_broadcast_left =
                !expect_broadcast_right && left_bcast.is_some_and(|lc| lc < repart_full);

            if expect_broadcast_right {
                // Broadcasting right preserves left's partitioning straight through to the parent
                // without imposing this join's own hash keys on either side.
                let mapped = if preferred.is_empty() {
                    Vec::new()
                } else {
                    map_preferred_to_join_side(
                        preferred,
                        join_type,
                        true,
                        &l_logical_schema,
                        &r_logical_schema,
                        schema,
                        input_keys,
                        left,
                        sizes,
                        num_workers,
                    )
                };
                let l_ben = (!mapped.is_empty())
                    .then(|| parent_benefit.map_or(l_est.est_bytes, |b| b.min(l_est.est_bytes)));
                (mapped, l_ben, Vec::new(), None)
            } else if expect_broadcast_left {
                // Broadcasting left preserves right's partitioning straight through to the parent
                // without imposing this join's own hash keys on either side.
                let mapped = if preferred.is_empty() {
                    Vec::new()
                } else {
                    map_preferred_to_join_side(
                        preferred,
                        join_type,
                        false,
                        &l_logical_schema,
                        &r_logical_schema,
                        schema,
                        input_keys,
                        right,
                        sizes,
                        num_workers,
                    )
                };
                let r_ben = (!mapped.is_empty())
                    .then(|| parent_benefit.map_or(r_est.est_bytes, |b| b.min(r_est.est_bytes)));
                (Vec::new(), None, mapped, r_ben)
            } else {
                let (mut l_keys, mut r_keys): (Vec<_>, Vec<_>) =
                    if same_key_types(input_keys, &l_logical_schema, &r_logical_schema) {
                        input_keys.iter().cloned().unzip()
                    } else {
                        Default::default()
                    };
                if !preferred.is_empty()
                    && input_keys.len() > 1
                    && join_type != JoinType::Full
                    && !l_keys.is_empty()
                    && let Some((pref_idx, true)) = preferred_join_indices(
                        preferred,
                        input_keys,
                        join_type,
                        &l_logical_schema,
                        &r_logical_schema,
                        schema,
                        left,
                        right,
                        sizes,
                        num_workers,
                    )
                {
                    // Propagate the parent-aligned high-NDV join subset down to children so
                    // multi-hop Join/Agg/Union inputs align once instead of re-shuffling here.
                    l_keys = pref_idx.iter().map(|&i| input_keys[i].0.clone()).collect();
                    r_keys = pref_idx.iter().map(|&i| input_keys[i].1.clone()).collect();
                }
                (l_keys, Some(l_est.est_bytes), r_keys, Some(r_est.est_bytes))
            }
        } else {
            (Vec::new(), None, Vec::new(), None)
        };
        let mut p_left = self.plan_join_input(
            left,
            &left_pref,
            left_benefit,
            num_workers,
            engine,
            scope,
            cte_env,
        )?;
        let mut p_right = self.plan_join_input(
            right,
            &right_pref,
            right_benefit,
            num_workers,
            engine,
            scope,
            cte_env,
        )?;
        let sizes = engine.sizer_mut();
        let l_schema = p_left.schema();
        let r_schema = p_right.schema();
        let extracted = filter.as_ref().and_then(|expr| {
            (!join_type.appends_subquery_value())
                .then(|| extract_null_join_keys(on, expr, &l_schema, &r_schema))
                .flatten()
        });
        let (on, mut filter, null_equals_null) = match &extracted {
            Some((keys, remaining, flags)) => {
                (keys.as_slice(), remaining.clone(), flags.as_slice())
            }
            None => (on, filter.clone(), &[][..]),
        };
        let join_type = if join_type == JoinType::Cross && !null_equals_null.is_empty() {
            JoinType::Inner
        } else {
            join_type
        };
        let (mut on, has_int64_float_key) =
            coerce_join_keys(on, &l_schema, &r_schema, Some(join_type))?;

        if num_workers > 1 {
            let l_est = sizes.size(left);
            let r_est = sizes.size(right);
            let lbytes = l_est.est_bytes;
            let rbytes = r_est.est_bytes;
            let exchange_keys =
                distribution_keys(join_type, &on, filter.as_ref(), null_equals_null);
            let float_hash = has_int64_float_key
                .then(|| {
                    float_hash_keys(
                        join_type,
                        exchange_keys,
                        null_equals_null,
                        &l_schema,
                        &r_schema,
                    )
                })
                .flatten();
            let hash_keys = float_hash.as_ref().map_or(exchange_keys, |(keys, _)| keys);
            let can_hash = !hash_keys.is_empty()
                && if join_type == JoinType::LeftMarkIn {
                    same_key_types(hash_keys, &l_schema, &r_schema)
                } else {
                    !has_int64_float_key || float_hash.is_some()
                };
            let (pref_idx, allow_pref_repart) =
                if can_hash && !preferred.is_empty() && join_type != JoinType::Full {
                    preferred_join_indices(
                        preferred,
                        hash_keys,
                        join_type,
                        &l_schema,
                        &r_schema,
                        schema,
                        left,
                        right,
                        sizes,
                        num_workers,
                    )
                    .unwrap_or_default()
                } else {
                    (Vec::new(), false)
                };
            let alignment = can_hash.then(|| {
                if pref_idx.is_empty() {
                    properties::JoinAlignment::new(
                        &p_left,
                        &p_right,
                        hash_keys,
                        num_workers,
                        lbytes,
                        rbytes,
                    )
                } else {
                    let out_bytes = sizes.join_output_bytes(
                        left,
                        right,
                        l_est,
                        r_est,
                        join_type,
                        &on,
                        filter.as_ref(),
                        schema,
                    );
                    let step2_bytes = parent_benefit.map_or(out_bytes, |b| b.min(out_bytes));
                    properties::JoinAlignment::with_lookahead(
                        &p_left,
                        &p_right,
                        hash_keys,
                        num_workers,
                        lbytes,
                        rbytes,
                        &pref_idx,
                        allow_pref_repart,
                        step2_bytes,
                        sizes,
                    )
                }
            });
            let hash_bytes = alignment.as_ref().map(|a| a.shuffle_bytes(lbytes, rbytes));
            let broadcast_threshold = self.config.effective_broadcast_threshold_bytes(num_workers);
            let repart_cost = hash_bytes.map(|h| {
                goose_ir::stats::repartition_exchange_cost(h, broadcast_threshold, num_workers)
            });
            let broadcast_cost = |build: u64, probe: u64| {
                goose_ir::stats::broadcast_exchange_cost(
                    build,
                    probe,
                    repart_cost,
                    broadcast_threshold,
                    num_workers,
                )
            };
            let right_already_broadcast = !matches!(join_type, JoinType::Right | JoinType::Full)
                && properties::delivered_distribution(&p_right)
                    == properties::Distribution::Broadcast;
            let right_cost = if right_already_broadcast {
                Some(0)
            } else {
                (!matches!(join_type, JoinType::Right | JoinType::Full))
                    .then(|| broadcast_cost(r_est.broadcast_bytes, lbytes))
                    .flatten()
            };
            let left_cost = (!right_already_broadcast
                && matches!(join_type, JoinType::Inner | JoinType::Right))
            .then(|| broadcast_cost(l_est.broadcast_bytes, rbytes))
            .flatten();
            let forced =
                if right_already_broadcast || (join_type == JoinType::LeftMarkIn && !can_hash) {
                    // Reuse an already-broadcasted build (e.g. a shared Broadcast CTE) directly
                    // even if the probe is already hash-partitioned, and without a hashable
                    // correlation key every LeftMarkIn probe needs the full domain.
                    Some(size::Strategy::BroadcastRight)
                } else {
                    forced_join_distribution(
                        self.config.plan_overrides.join_distribution,
                        join_type,
                        can_hash,
                        l_est.broadcast_bytes,
                        r_est.broadcast_bytes,
                    )
                };
            // Only construct the inverted tree if it is forced or can beat the known legal
            // alternatives.
            let broadcast_left = match forced {
                Some(strategy) => strategy == size::Strategy::BroadcastLeft,
                None => left_cost.is_some_and(|c| {
                    right_cost.is_none_or(|r| c < r) && repart_cost.is_none_or(|h| c <= h)
                }),
            };
            let flipped = broadcast_left
                .then(|| {
                    flip_join(
                        &p_left,
                        &p_right,
                        join_type,
                        &on,
                        null_equals_null,
                        &filter,
                        schema,
                        None,
                        Some(num_workers),
                    )
                })
                .flatten();
            let strategy = if forced.is_some() {
                forced
            } else {
                sizes.choose_cost(
                    "join distribution (exchange bytes)",
                    &[
                        (
                            size::Strategy::BroadcastRight,
                            right_cost.map(|c| {
                                size::Cost::broadcast(c, r_est.broadcast_bytes, num_workers)
                            }),
                        ),
                        (
                            size::Strategy::BroadcastLeft,
                            flipped.as_ref().and(left_cost).map(|c| {
                                size::Cost::broadcast(c, l_est.broadcast_bytes, num_workers)
                            }),
                        ),
                        (
                            size::Strategy::Repartition,
                            repart_cost.map(|c| size::Cost::repartition(c, rbytes)),
                        ),
                    ],
                )
            };
            if let (Some(size::Strategy::BroadcastLeft), Some(flipped)) = (strategy, flipped) {
                return Ok(flipped);
            }
            // Without a hash key or an admissible broadcast, replicate the smaller input. A
            // right join replicates its left input so that each right row has one owner.
            if !can_hash
                && strategy.is_none()
                && (join_type == JoinType::Right
                    || join_type == JoinType::Inner
                        && l_est.broadcast_bytes < r_est.broadcast_bytes)
                && let Some(flipped) = flip_join(
                    &p_left,
                    &p_right,
                    join_type,
                    &on,
                    null_equals_null,
                    &filter,
                    schema,
                    None,
                    Some(num_workers),
                )
            {
                return Ok(flipped);
            }
            let can_broadcast = strategy == Some(size::Strategy::BroadcastRight);
            if !can_hash && matches!(join_type, JoinType::Right | JoinType::Full) {
                p_left =
                    Required::partition(Partitioning::Single, num_workers, false).enforce(p_left);
                p_right =
                    Required::partition(Partitioning::Single, num_workers, false).enforce(p_right);
            } else if !can_hash || can_broadcast {
                p_right = Required::partition(Partitioning::Broadcast, num_workers, false)
                    .enforce(p_right);
            } else if let Some(alignment) = alignment {
                let no_residual = filter.is_none() && float_hash.is_none();
                let smaller_scan_build = join_type == JoinType::Inner
                    && no_residual
                    && on
                        .iter()
                        .all(|(l, r)| matches!((l, r), (Expr::Column { .. }, Expr::Column { .. })))
                    && sizes
                        .scan_build_bytes(&p_left, l_est)
                        .zip(sizes.scan_build_bytes(&p_right, r_est))
                        .is_some_and(|(left, right)| left * 2.0 < right);
                let compact_groups =
                    join_type == JoinType::Inner && no_residual && filtered_group_keys(left, &on);
                (p_left, p_right) = alignment.apply(p_left, p_right);
                if can_partition_uncorrelated_mark_in(
                    join_type,
                    &on,
                    filter.as_ref(),
                    null_equals_null,
                ) {
                    // Uncorrelated partitioned LeftMarkIn derives global (empty, has_null) facts
                    // from its direct hash-partitioned right exchange, so no post-exchange filter
                    // or projection may sit between that exchange and the join.
                    let direct_hash_exchange = matches!(
                        &p_right,
                        PhysicalPlan::Exchange {
                            partitioning: Partitioning::Hash(keys, n),
                            ..
                        } if keys.len() == 1 && *n == num_workers && keys[0] == on[0].1
                    );
                    if !direct_hash_exchange {
                        p_right = PhysicalPlan::Exchange {
                            input: Box::new(p_right),
                            partitioning: Partitioning::Hash(vec![on[0].1.clone()], num_workers),
                        };
                    }
                }
                if let Some((keys, exact)) = float_hash {
                    // The inputs are hashed on the Float64 keys, which the join must expose.
                    on = keys;
                    filter = combine_conjunction([exact].into_iter().chain(filter).collect());
                }
                // Co-partitioned hash alignment gives each build row one owner that sees
                // every matching probe row, so Inner, Left (-> Right), and LeftSemi
                // (-> RightSemi) can place the smaller input on the build side without
                // broadcasting.
                let flip_co_partitioned = matches!(
                    join_type,
                    JoinType::Inner | JoinType::Left | JoinType::LeftSemi
                ) && (smaller_scan_build
                    || should_flip_local_join(
                        join_type,
                        filter.is_none(),
                        compact_groups,
                        l_est,
                        r_est,
                    )
                    || should_flip_semi_join(join_type, &filter, l_est, r_est))
                    != self.config.plan_overrides.flip_join_build;
                if flip_co_partitioned
                    && let Some(flipped) = flip_join(
                        &p_left,
                        &p_right,
                        join_type,
                        &on,
                        null_equals_null,
                        &filter,
                        schema,
                        None,
                        None,
                    )
                {
                    return Ok(flipped);
                }
            }
        } else if !on.is_empty()
            && matches!(
                join_type,
                JoinType::Left | JoinType::Inner | JoinType::LeftSemi
            )
        {
            let l_est = sizes.size(left);
            let r_est = sizes.size(right);
            // Compare retained scan payloads after projection and split-local filtering.
            // A material difference also pays for rebuilding the original column order.
            let smaller_scan_build = join_type == JoinType::Inner
                && filter.is_none()
                && on
                    .iter()
                    .all(|(l, r)| matches!((l, r), (Expr::Column { .. }, Expr::Column { .. })))
                && sizes
                    .scan_build_bytes(&p_left, l_est)
                    .zip(sizes.scan_build_bytes(&p_right, r_est))
                    .is_some_and(|(left, right)| left * 2.0 < right);
            let compact_groups =
                join_type == JoinType::Inner && filter.is_none() && filtered_group_keys(left, &on);
            if (smaller_scan_build
                || should_flip_local_join(
                    join_type,
                    filter.is_none(),
                    compact_groups,
                    l_est,
                    r_est,
                )
                || should_flip_semi_join(join_type, &filter, l_est, r_est))
                != self.config.plan_overrides.flip_join_build
                && let Some(flipped) = flip_join(
                    &p_left,
                    &p_right,
                    join_type,
                    &on,
                    null_equals_null,
                    &filter,
                    schema,
                    None,
                    Some(num_workers),
                )
            {
                return Ok(flipped);
            }
        }

        Ok(PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(p_left),
            right: Box::new(p_right),
            join_type,
            on,
            null_equals_null: null_equals_null.to_vec(),
            filter,
            schema: schema.clone(),
            output_projection: None,
        })
    }
}

type JoinKeyExtraction = (Vec<(Expr, Expr)>, Option<Expr>, Vec<bool>);

fn extract_null_join_keys(
    original: &[(Expr, Expr)],
    filter: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<JoinKeyExtraction> {
    fn column_side(expr: &Expr, schema: &Schema) -> bool {
        match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_some(),
            Expr::Cast { expr, data_type }
                if matches!(
                    (expr.get_type(), data_type),
                    (DataType::Float32, DataType::Float64) | (DataType::Int32, DataType::Int64)
                ) =>
            {
                column_side(expr, schema)
            }
            _ => false,
        }
    }
    let is_oriented = |left: &Expr, right: &Expr| {
        column_side(left, left_schema)
            && !column_side(left, right_schema)
            && column_side(right, right_schema)
            && !column_side(right, left_schema)
    };
    let mut keys = Vec::new();
    let mut residual = Vec::new();
    for term in split_conjunction(filter.clone()) {
        if let Expr::BinaryExpr {
            left,
            op: goose_ir::BinaryOp::IsNotDistinctFrom,
            right,
            ..
        } = &term
        {
            if is_oriented(left, right) {
                keys.push((left.as_ref().clone(), right.as_ref().clone()));
                continue;
            }
            if is_oriented(right, left) {
                keys.push((right.as_ref().clone(), left.as_ref().clone()));
                continue;
            }
        }
        residual.push(term);
    }
    if keys.is_empty() {
        return None;
    }
    let count = original.len() + keys.len();
    let mut flags = vec![false; original.len()];
    flags.resize(count, true);
    Some((
        original.iter().cloned().chain(keys).collect(),
        combine_conjunction(residual),
        flags,
    ))
}

/// Returns whether an uncorrelated single-key `LeftMarkIn` join can hash-partition both
/// inputs on the membership key and reduce global `(right_is_empty, right_has_null)` facts
/// across the right build stage.
/// Returns whether `filter` imposes no residual restriction on membership candidates.
#[inline]
pub(crate) fn is_unfiltered_membership(filter: Option<&Expr>) -> bool {
    matches!(
        filter,
        None | Some(Expr::Literal(goose_ir::ScalarValue::Boolean(true)))
    )
}

pub(crate) fn can_partition_uncorrelated_mark_in(
    join_type: JoinType,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
    null_equals_null: &[bool],
) -> bool {
    join_type == JoinType::LeftMarkIn
        && on.len() == 1
        && is_unfiltered_membership(filter)
        && null_equals_null.iter().all(|&flag| !flag)
}

/// The final IN key tests membership. Correlated membership partitions by its outer
/// correlation domain so all values in the same binding meet on one worker; an
/// uncorrelated single-key membership without a residual filter can partition on the
/// membership key itself and share globally reduced empty/NULL facts across workers.
pub(crate) fn distribution_keys<'a>(
    join_type: JoinType,
    on: &'a [(Expr, Expr)],
    filter: Option<&Expr>,
    null_equals_null: &[bool],
) -> &'a [(Expr, Expr)] {
    if join_type == JoinType::LeftMarkIn {
        if can_partition_uncorrelated_mark_in(join_type, on, filter, null_equals_null) {
            on
        } else {
            on.split_last().map_or(&[], |(_, domain)| domain)
        }
    } else {
        on
    }
}

/// Hash keys for joins that keep an `Int64`/`UInt64` key uncast against a float key.
///
/// An integer equals a float only when the integer is exactly representable as an
/// `f64`, so equal keys have equal `Float64` casts and hash to the same worker. Distinct
/// integers above 2^53 can share a cast, so the join that consumes these keys also
/// checks the original pairs. That residual has key semantics only for joins whose
/// filter belongs to the match condition and whose mixed keys reject NULLs.
fn float_hash_keys(
    join_type: JoinType,
    keys: &[(Expr, Expr)],
    null_equals_null: &[bool],
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<(Vec<(Expr, Expr)>, Expr)> {
    if !matches!(
        join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::LeftSemi
            | JoinType::LeftAnti
    ) {
        return None;
    }
    // Physical batches from unattributed sources carry no table qualifier, so the
    // residual expression uses `col_ref` (`qualifier: None`) and must resolve to
    // the exact side slot even when qualifiers are stripped.
    let stripped = Schema::new(
        left_schema
            .fields
            .iter()
            .chain(&right_schema.fields)
            .map(|f| {
                let mut f = f.clone();
                f.qualifier = None;
                f
            })
            .collect(),
    );
    let bind_in_combined = |expr: &Expr, side: &Schema, offset: usize| -> Option<Expr> {
        let mut unambiguous = true;
        let rebound = goose_ir::transform_expr_up(expr.clone(), &mut |node| {
            let Expr::Column {
                id,
                ref qualifier,
                ref name,
                ..
            } = node
            else {
                return Ok(goose_ir::Transformed::no(node));
            };
            let Some(slot) = side.resolve_column(id, qualifier.as_deref(), name) else {
                unambiguous = false;
                return Ok(goose_ir::Transformed::no(node));
            };
            let field = side.field(slot);
            if stripped.resolve_column(field.column_id(), None, &field.name) != Some(offset + slot)
            {
                unambiguous = false;
                return Ok(goose_ir::Transformed::no(node));
            }
            Ok(goose_ir::Transformed::yes(goose_ir::col_ref(field)))
        })
        .ok()?
        .data;
        unambiguous.then_some(rebound)
    };
    let mut hashed = Vec::with_capacity(keys.len());
    let mut exact = Vec::new();
    for (i, (l, r)) in keys.iter().enumerate() {
        let a = l.data_type(left_schema).ok()?;
        let b = r.data_type(right_schema).ok()?;
        if a.is_wide_integer_float_pair(&b) {
            if null_equals_null.get(i).copied().unwrap_or(false) {
                return None;
            }
            let l_exact = bind_in_combined(l, left_schema, 0)?;
            let r_exact = bind_in_combined(r, right_schema, left_schema.len())?;
            exact.push(goose_ir::binary(l_exact, goose_ir::BinaryOp::Eq, r_exact));
            hashed.push((
                goose_ir::cast(l.clone(), DataType::Float64),
                goose_ir::cast(r.clone(), DataType::Float64),
            ));
        } else {
            hashed.push((l.clone(), r.clone()));
        }
    }
    Some((hashed, combine_conjunction(exact)?))
}

fn coerce_join_keys(
    on: &[(Expr, Expr)],
    left_schema: &Schema,
    right_schema: &Schema,
    join_type: Option<JoinType>,
) -> exn::Result<(Vec<(Expr, Expr)>, bool), ExecError> {
    let mut keys = Vec::with_capacity(on.len());
    let mut has_int64_float_key = false;
    for (l, r) in on {
        let a = l.data_type(left_schema).map_err(ExecError::from)?;
        let b = r.data_type(right_schema).map_err(ExecError::from)?;
        if a == b {
            keys.push((l.clone(), r.clone()));
            continue;
        }
        let common = DataType::coerce(&a, &b)
            .ok_or_else(|| ExecError::internal(format!("Incompatible join keys {a} and {b}")))?;
        if a.is_wide_integer_float_pair(&b) {
            // Never cast Int64 to Float64: f64 loses precision for |k| > 2^53.
            has_int64_float_key = true;
            keys.push((l.clone(), r.clone()));
            continue;
        }
        if matches!(common, DataType::Decimal(..)) {
            // Keep each operand's native scale. Align the scalar representation of integers with
            // the normalized decimal keys used by mark and scalar joins.
            let exact = |e: &Expr, t: &DataType| match goose_ir::decimal::parts(t) {
                Some((p, s)) if t.is_integer() => {
                    goose_ir::cast(e.clone(), DataType::Decimal(p, s))
                }
                _ if *t == DataType::Null => goose_ir::cast(e.clone(), common.clone()),
                _ => e.clone(),
            };
            keys.push((exact(l, &a), exact(r, &b)));
            continue;
        }
        if !(a.is_integer() && b.is_integer())
            || join_type.is_some_and(JoinType::appends_subquery_value)
        {
            keys.push((
                goose_ir::cast(l.clone(), common.clone()),
                goose_ir::cast(r.clone(), common),
            ));
        } else {
            keys.push((l.clone(), r.clone()));
        }
    }
    Ok((keys, has_int64_float_key))
}

/// A filtered grouping can supply a distinct lookup domain for its peer.
fn filtered_group_keys(input: &LogicalPlan, on: &[(Expr, Expr)]) -> bool {
    let LogicalPlan::Filter { input, .. } = input else {
        return false;
    };
    let LogicalPlan::Aggregate {
        group_exprs,
        grouping_sets,
        schema,
        default_groups,
        ..
    } = input.as_ref()
    else {
        return false;
    };
    !group_exprs.is_empty()
        && grouping_sets.is_empty()
        && default_groups.is_empty()
        && (0..group_exprs.len()).all(|slot| {
            on.iter()
                .any(|(key, _)| goose_ir::properties::direct_slot(key, schema) == Some(slot))
        })
}

/// Apply a diagnostic distribution override where the join type admits it. A forced
/// broadcast replicates the smaller legal input, so an inner or right join may flip.
fn forced_join_distribution(
    policy: JoinDistribution,
    join_type: JoinType,
    can_hash: bool,
    left_bytes: u64,
    right_bytes: u64,
) -> Option<size::Strategy> {
    match policy {
        JoinDistribution::CostBased => None,
        JoinDistribution::Repartition => can_hash.then_some(size::Strategy::Repartition),
        JoinDistribution::BroadcastSmaller => {
            let right = !matches!(join_type, JoinType::Right | JoinType::Full);
            let left = matches!(join_type, JoinType::Inner | JoinType::Right);
            if left && (!right || left_bytes < right_bytes) {
                Some(size::Strategy::BroadcastLeft)
            } else {
                right.then_some(size::Strategy::BroadcastRight)
            }
        }
    }
}

fn should_flip_local_join(
    join_type: JoinType,
    filter_is_none: bool,
    compact_groups: bool,
    left: size::PlanSizeEstimate,
    right: size::PlanSizeEstimate,
) -> bool {
    let base_cost = |build: size::PlanSizeEstimate, probe: size::PlanSizeEstimate| -> f64 {
        build.est_bytes as f64 + build.est_rows * 24.0 + probe.est_rows * 16.0
    };
    // Row-count estimates alone can make a wide relation the build side even
    // when retaining the grouped keys and measures costs less.
    let flipped = base_cost(left, right);
    let current = base_cost(right, left);
    if compact_groups {
        return flipped < current;
    }
    // Flip a general inner join when the left subtree has both no more estimated
    // rows and materially lower build-side byte cost (e.g. a narrow dimension-filtered
    // subtree against a wider fact-filtered subtree).
    if join_type == JoinType::Inner
        && filter_is_none
        && left.est_rows <= right.est_rows
        && left.est_bytes < right.est_bytes
        && flipped * 1.25 < current
    {
        return true;
    }
    // A right outer join tracks matches and scans unmatched build rows.
    join_type == JoinType::Left
        && (flipped + left.est_rows * 8.0 + right.est_rows * 2.0) * 1.35 < current
}

/// A left semi join builds on its right input and probes with the preserved rows. A right
/// semi join builds the preserved rows, marks matches while streaming the right input,
/// and emits marked rows once. Reverse only when the right input has materially more
/// rows and bytes, so the retained table is smaller despite carrying the left payload.
const SEMI_BUILD_ROW_RATIO: f64 = 4.0;

/// A residual predicate keeps the left orientation, where a probe row stops at its first
/// qualifying pair and the build-side witness summary remains available.
fn should_flip_semi_join(
    join_type: JoinType,
    filter: &Option<Expr>,
    left: size::PlanSizeEstimate,
    right: size::PlanSizeEstimate,
) -> bool {
    join_type == JoinType::LeftSemi
        && filter.is_none()
        && left.est_rows * SEMI_BUILD_ROW_RATIO < right.est_rows
        && left.est_bytes < right.est_bytes
}

// A flipped join evaluates residuals against probe followed by build. Give colliding
// names distinct internal slots, then restore the caller's exact positional schema.
#[expect(
    clippy::too_many_arguments,
    reason = "Preserves the complete physical join specification during a flip"
)]
fn flip_join(
    left: &PhysicalPlan,
    right: &PhysicalPlan,
    kind: JoinType,
    on: &[(Expr, Expr)],
    null_equals_null: &[bool],
    filter: &Option<Expr>,
    schema: &Schema,
    output_projection: Option<&(Vec<usize>, Vec<usize>)>,
    broadcast_workers: Option<usize>,
) -> Option<PhysicalPlan> {
    let ls = left.schema();
    let rs = right.schema();
    let unique = |s: &Schema| {
        s.fields
            .iter()
            .map(|f| &f.name)
            .collect::<HashSet<_>>()
            .len()
            == s.len()
    };
    let semi = kind == JoinType::LeftSemi;
    // Input columns that form the caller's positional output.
    let (l_idxs, r_idxs) = output_projection.cloned().unwrap_or_else(|| {
        let r_idxs = if semi {
            Vec::new()
        } else {
            (0..rs.len()).collect()
        };
        ((0..ls.len()).collect(), r_idxs)
    });
    if !unique(&ls) || !unique(&rs) || schema.len() != l_idxs.len() + r_idxs.len() {
        return None;
    }
    let mut probe_schema = rs.clone();
    let mut taken: HashSet<_> = ls
        .fields
        .iter()
        .chain(&rs.fields)
        .map(|f| f.name.clone())
        .collect();
    // Only a residual sees both inputs of a semi join, which outputs build columns.
    let disjoint_names = !semi || filter.is_some();
    for (i, f) in probe_schema.fields.iter_mut().enumerate() {
        if disjoint_names && ls.index_of(&f.name).is_some() {
            let mut name = format!("__probe_{i}");
            while !taken.insert(name.clone()) {
                name.push('_')
            }
            f.name = name;
        }
    }
    let probe = if probe_schema == rs {
        right.clone()
    } else {
        PhysicalPlan::Project {
            input: Box::new(right.clone()),
            exprs: rs.fields.iter().map(goose_ir::col_ref).collect(),
            schema: probe_schema.clone(),
        }
    };
    let rename = |e: &Expr, from: &Schema, to: &Schema| {
        goose_ir::transform_expr_up(e.clone(), &mut |node| {
            Ok(match goose_ir::properties::column_slot(&node, from) {
                Some(i) => goose_ir::Transformed::yes(goose_ir::col_ref(to.field(i))),
                None => goose_ir::Transformed::no(node),
            })
        })
        .ok()
        .map(|v| v.data)
    };
    let on = on
        .iter()
        .map(|(l, r)| Some((rename(r, &rs, &probe_schema)?, l.clone())))
        .collect::<Option<Vec<_>>>()?;
    let restored = ls.merge(&probe_schema);
    let residual = match filter {
        Some(f) => Some(rename(f, &ls.merge(&rs), &restored)?),
        None => None,
    };
    if semi {
        // Each build row is emitted by the one table that owns it, so the caller keeps
        // the build partitioned. The output is exactly the build columns.
        return Some(PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(probe),
            right: Box::new(left.clone()),
            join_type: JoinType::RightSemi,
            on,
            null_equals_null: null_equals_null.to_vec(),
            filter: residual,
            schema: schema.clone(),
            output_projection: Some((Vec::new(), l_idxs)),
        });
    }
    // Committed co-partitioned inputs already give each build row a single owner.
    let build = match broadcast_workers {
        Some(workers) => Required::partition(Partitioning::Broadcast, workers, false)
            .enforce_distribution(left.clone()),
        None => left.clone(),
    };
    // A pruned join keeps only the columns its restoring projection reads.
    let (join_schema, join_projection) = match output_projection {
        Some(_) => (
            Schema::new(
                r_idxs
                    .iter()
                    .map(|&i| probe_schema.field(i).clone())
                    .chain(l_idxs.iter().map(|&i| ls.field(i).clone()))
                    .collect(),
            ),
            Some((r_idxs.clone(), l_idxs.clone())),
        ),
        None => (probe_schema.merge(&ls), None),
    };
    let join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(probe),
        right: Box::new(build),
        join_type: match kind {
            JoinType::Right => JoinType::Left,
            JoinType::Left => JoinType::Right,
            JoinType::Inner => JoinType::Inner,
            _ => return None,
        },
        on,
        null_equals_null: null_equals_null.to_vec(),
        filter: residual,
        schema: join_schema,
        output_projection: join_projection,
    };
    let exprs = l_idxs
        .iter()
        .copied()
        .chain(r_idxs.iter().map(|&i| ls.len() + i))
        .map(|i| goose_ir::col_ref(restored.field(i)))
        .collect();
    Some(PhysicalPlan::Project {
        input: Box::new(join),
        exprs,
        schema: schema.clone(),
    })
}

/// Reverses the hash build of a join whose inputs are already co-partitioned, keeping
/// the caller's positional schema. The left semi form requires no residual, matching
/// the planner's semi flip; witness and membership builds keep their dedicated left build.
pub(crate) fn swap_build_side(join: &PhysicalPlan) -> Option<PhysicalPlan> {
    let PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter,
        schema,
        output_projection,
    } = join
    else {
        return None;
    };
    let supported = match join_type {
        JoinType::Inner | JoinType::Left => true,
        JoinType::LeftSemi => filter.is_none(),
        _ => false,
    };
    if !supported || on.is_empty() {
        return None;
    }
    flip_join(
        left,
        right,
        *join_type,
        on,
        null_equals_null,
        filter,
        schema,
        output_projection.as_ref(),
        None,
    )
}

/// Resolve a parent's preferred distribution keys onto the probe side of a join
/// when the opposite side is expected to broadcast, so the probe's partitioning
/// passes straight through to the parent without an extra exchange.
#[expect(
    clippy::too_many_arguments,
    reason = "Maps join-output preferences onto a probe child with domain-skew validation"
)]
fn map_preferred_to_join_side(
    preferred: &[Expr],
    join_type: JoinType,
    to_left: bool,
    l_schema: &Schema,
    r_schema: &Schema,
    out_schema: &Schema,
    on: &[(Expr, Expr)],
    probe_plan: &LogicalPlan,
    sizes: &size::PlanSizer,
    num_workers: usize,
) -> Vec<Expr> {
    if preferred.is_empty() || join_type == JoinType::Full {
        return Vec::new();
    }
    if to_left && matches!(join_type, JoinType::Right | JoinType::RightSemi) {
        return Vec::new();
    }
    if !to_left
        && !matches!(
            join_type,
            JoinType::Inner | JoinType::Right | JoinType::RightSemi
        )
    {
        return Vec::new();
    }
    let probe_schema = if to_left { l_schema } else { r_schema };
    let mut mapped = Vec::new();
    let mut dropped_any = false;
    for pref in preferred {
        let Some(out_slot) = goose_ir::properties::column_slot(pref, out_schema) else {
            dropped_any = true;
            continue;
        };
        let candidate = if to_left {
            if out_slot < l_schema.len() {
                Some(goose_ir::col_ref(l_schema.field(out_slot)))
            } else if join_type == JoinType::Inner {
                let r_slot = out_slot - l_schema.len();
                on.iter().find_map(|(l, r)| {
                    (goose_ir::properties::column_slot(r, r_schema) == Some(r_slot)
                        && goose_ir::properties::column_slot(l, l_schema).is_some()
                        && l.data_type(l_schema)
                            .ok()
                            .is_some_and(|lt| r.data_type(r_schema).ok() == Some(lt)))
                    .then(|| l.clone())
                })
            } else {
                None
            }
        } else if join_type == JoinType::RightSemi {
            r_schema.fields.get(out_slot).map(goose_ir::col_ref)
        } else if out_slot >= l_schema.len() {
            let r_slot = out_slot - l_schema.len();
            r_schema.fields.get(r_slot).map(goose_ir::col_ref)
        } else if join_type == JoinType::Inner {
            on.iter().find_map(|(l, r)| {
                (goose_ir::properties::column_slot(l, l_schema) == Some(out_slot)
                    && goose_ir::properties::column_slot(r, r_schema).is_some()
                    && l.data_type(l_schema)
                        .ok()
                        .is_some_and(|lt| r.data_type(r_schema).ok() == Some(lt)))
                .then(|| r.clone())
            })
        } else {
            None
        };
        match candidate {
            Some(expr) => {
                if !mapped.contains(&expr) {
                    mapped.push(expr);
                }
            }
            None => dropped_any = true,
        }
    }
    if mapped.is_empty() {
        return Vec::new();
    }
    // Dropping a parent key narrows the partition domain; guard against routing a
    // probe subtree onto a low-NDV column such as a boolean or small enum.
    if dropped_any {
        let min_ndv = (num_workers as u64).saturating_mul(8).max(64);
        let mut ndv = 1u64;
        for expr in &mapped {
            let Ok(dt) = expr.data_type(probe_schema) else {
                return Vec::new();
            };
            let Some(domain) = sizes.preferred_key_domain(probe_plan, expr, &dt) else {
                return Vec::new();
            };
            ndv = ndv.saturating_mul(domain);
        }
        if ndv < min_ndv {
            return Vec::new();
        }
    }
    mapped
}

/// Resolve the ordered equi-join key indices whose join output columns match the
/// parent's preferred partitioning, along with whether repartitioning onto that
/// subset is safe from key-skew (`true` for full-width matches or high-NDV subsets).
#[expect(
    clippy::too_many_arguments,
    reason = "Matches plan_join schemas and sizing context without introducing a one-off wrapper"
)]
fn preferred_join_indices(
    preferred: &[Expr],
    exchange_keys: &[(Expr, Expr)],
    join_type: JoinType,
    l_schema: &Schema,
    r_schema: &Schema,
    out_schema: &Schema,
    left: &LogicalPlan,
    right: &LogicalPlan,
    sizes: &size::PlanSizer,
    num_workers: usize,
) -> Option<(Vec<usize>, bool)> {
    let mut sub_idx = Vec::new();
    for pref in preferred {
        let Some(out_slot) = goose_ir::properties::column_slot(pref, out_schema) else {
            continue;
        };
        let matched = if join_type == JoinType::RightSemi {
            (out_slot < r_schema.len())
                .then_some(out_slot)
                .and_then(|r_slot| {
                    exchange_keys.iter().position(|(_, r)| {
                        goose_ir::properties::column_slot(r, r_schema) == Some(r_slot)
                    })
                })
        } else if join_type == JoinType::Right {
            out_slot.checked_sub(l_schema.len()).and_then(|r_slot| {
                exchange_keys.iter().position(|(_, r)| {
                    goose_ir::properties::column_slot(r, r_schema) == Some(r_slot)
                })
            })
        } else if out_slot < l_schema.len() {
            exchange_keys
                .iter()
                .position(|(l, _)| goose_ir::properties::column_slot(l, l_schema) == Some(out_slot))
        } else if join_type == JoinType::Inner {
            let r_slot = out_slot - l_schema.len();
            exchange_keys
                .iter()
                .position(|(_, r)| goose_ir::properties::column_slot(r, r_schema) == Some(r_slot))
        } else {
            None
        };
        if let Some(i) = matched
            && !sub_idx.contains(&i)
        {
            sub_idx.push(i);
        }
    }
    if sub_idx.is_empty() {
        return None;
    }
    if sub_idx.len() == exchange_keys.len() {
        return Some((sub_idx, true));
    }
    let min_ndv = (num_workers as u64).saturating_mul(8).max(64);
    let mut ndv = 1u64;
    let mut allow_repart = true;
    for &i in &sub_idx {
        let (plan, key, key_schema) = if matches!(join_type, JoinType::Right | JoinType::RightSemi)
        {
            (right, &exchange_keys[i].1, r_schema)
        } else {
            (left, &exchange_keys[i].0, l_schema)
        };
        let Ok(dt) = key.data_type(key_schema) else {
            allow_repart = false;
            break;
        };
        let Some(domain) = sizes.preferred_key_domain(plan, key, &dt) else {
            allow_repart = false;
            break;
        };
        ndv = ndv.saturating_mul(domain);
    }
    if ndv < min_ndv {
        allow_repart = false;
    }
    Some((sub_idx, allow_repart))
}
