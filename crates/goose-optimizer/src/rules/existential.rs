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

//! Remove the multiplicity of an inequality self-join only in a duplicate-insensitive consumer.
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::CteDef;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::is_not_null;
use goose_ir::max;
use goose_ir::min;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;

use super::bindings::ExprKey;
use super::bindings::resolved_col_ref;
use super::bindings::unalias;
use crate::OptimizerRule;
use crate::cardinality::CardinalityEstimate;
use crate::cardinality::estimate_cardinality_with_ctes;

pub struct ExistentialSelfJoin;
fn child_mode(p: &LogicalPlan, insensitive: bool, index: usize) -> bool {
    match p {
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            ..
        } if !group_exprs.is_empty()
            && grouping_sets.is_empty()
            && aggr_exprs.is_empty()
            && default_groups.is_empty() =>
        {
            true
        }
        LogicalPlan::Project { .. } | LogicalPlan::Filter { .. } | LogicalPlan::WithCtes { .. } => {
            insensitive
        }
        LogicalPlan::Join {
            kind:
                goose_ir::JoinKind::Regular(
                    JoinType::LeftSemi
                    | JoinType::LeftAnti
                    | JoinType::LeftMark
                    | JoinType::LeftMarkIn,
                )
                | goose_ir::JoinKind::MarkIn(_),
            ..
        } => index == 1 || insensitive,
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            ..
        } => insensitive,
        _ => false,
    }
}
/// Reduce a column to its expression on a canonical deterministic relation.
fn lineage(p: &LogicalPlan, e: &Expr) -> Option<(LogicalPlan, ExprKey)> {
    use super::bindings::canonical;
    use super::bindings::map_columns;
    use super::bindings::slot;
    match p {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let translated =
                map_columns(e, |c| Some(unalias(exprs.get(slot(c, schema)?)?).clone()))?;
            lineage(input, &translated)
        }
        other => {
            let widened;
            let (plan, schema) = match other {
                LogicalPlan::TableScan(scan) => {
                    let mut scan = scan.clone();
                    scan.projection = None;
                    let schema = scan.projected_schema();
                    widened = LogicalPlan::TableScan(scan);
                    (&widened, schema)
                }
                plan => (plan, plan.schema()),
            };
            let expr = ExprKey::new(e, &schema)?;
            Some((canonical(plan)?, expr))
        }
    }
}

struct SelfJoin {
    keys: Vec<Expr>,
    output_keys: Vec<(usize, Expr)>,
    value: Expr,
    restrictions: Vec<Expr>,
}
fn analyze(join: &LogicalPlan) -> Option<SelfJoin> {
    use super::bindings::map_columns;
    use super::bindings::slot;
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition,
        ..
    } = join
    else {
        return None;
    };
    let (ls, rs) = (left.schema(), right.schema());
    let (on, Some(filter)) =
        super::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs)
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    let joined = ls.merge(&rs);
    let mut keys = vec![];
    let mut output_keys = vec![];
    for (l, r) in &on {
        if lineage(left, l)? != lineage(right, r)? {
            return None;
        }
        let lpos = slot(l, &ls)?;
        let rpos = slot(r, &rs)? + ls.len();
        if !goose_ir::properties::is_substitutable_eq_type(&ls.fields[lpos].data_type) {
            return None;
        }
        let key = resolved_col_ref(&ls, lpos)?;
        if !output_keys.iter().any(|(pos, _)| *pos == lpos) {
            keys.push(key.clone());
        }
        output_keys.extend([(lpos, key.clone()), (rpos, key)]);
    }
    let mut value = None;
    let mut restrictions = vec![];
    for conjunct in split_conjunction(filter.clone()) {
        if let Some(e) = map_columns(&conjunct, |c| {
            let i = slot(c, &joined)?;
            output_keys
                .iter()
                .find(|(pos, _)| *pos == i)
                .map(|(_, e)| e.clone())
        }) {
            if !super::bindings::total(&e, &ls) {
                return None;
            }
            restrictions.push(e);
            continue;
        }
        let Expr::BinaryExpr {
            left: a,
            op: BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::Gt,
            right: b,
            ..
        } = &conjunct
        else {
            return None;
        };
        let (a, b) = (slot(a, &joined)?, slot(b, &joined)?);
        let (l, r) = if a < ls.len() && b >= ls.len() {
            (a, b - ls.len())
        } else if b < ls.len() && a >= ls.len() {
            (b, a - ls.len())
        } else {
            return None;
        };
        let (lv, rv) = (resolved_col_ref(&ls, l)?, resolved_col_ref(&rs, r)?);
        if !goose_ir::properties::is_substitutable_eq_type(&ls.fields[l].data_type)
            || lineage(left, &lv)? != lineage(right, &rv)?
            || value.is_some()
        {
            return None;
        }
        value = Some(lv);
    }
    Some(SelfJoin {
        keys,
        output_keys,
        value: value?,
        restrictions,
    })
}
fn summary(join: &LogicalPlan, expressions: &[Expr], schema: &Schema) -> Option<LogicalPlan> {
    use super::bindings::map_columns;
    use super::bindings::slot;
    let SelfJoin {
        keys,
        output_keys,
        value,
        mut restrictions,
    } = analyze(join)?;
    let LogicalPlan::Join { left, right, .. } = join else {
        return None;
    };
    let input_schema = left.schema().merge(&right.schema());
    let exprs = expressions
        .iter()
        .map(|e| {
            map_columns(e, |c| {
                let i = slot(c, &input_schema)?;
                output_keys
                    .iter()
                    .find(|(pos, _)| i == *pos)
                    .map(|(_, v)| v.clone())
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let lo = min(value.clone());
    let hi = max(value);
    if keys
        .iter()
        .any(|k| k.output_name() == lo.output_name() || k.output_name() == hi.output_name())
    {
        return None;
    }
    restrictions.extend(keys.iter().cloned().map(is_not_null));
    let input = LogicalPlan::Filter {
        input: left.clone(),
        predicate: combine_conjunction(restrictions)?,
    };
    let aggs = vec![lo.clone(), hi.clone()];
    let lo_id = next_column_id();
    let hi_id = next_column_id();
    let mut fields = keys
        .iter()
        .map(|e| e.to_field(&input.schema()))
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let lo_field = lo.to_field(&input.schema()).ok()?.with_id(lo_id);
    let hi_field = hi.to_field(&input.schema()).ok()?.with_id(hi_id);
    let lo_ref = col_ref(&lo_field);
    let hi_ref = col_ref(&hi_field);
    fields.push(lo_field);
    fields.push(hi_field);
    let agg = LogicalPlan::Aggregate {
        input: Box::new(input),
        group_exprs: keys,
        grouping_sets: vec![],
        aggr_exprs: aggs,
        default_groups: vec![],
        schema: Schema::new(fields),
    };
    Some(LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(agg),
            predicate: lo_ref.neq(hi_ref),
        }),
        exprs,
        schema: schema.clone(),
    })
}

fn simplify(p: &LogicalPlan) -> Option<LogicalPlan> {
    match p {
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => summary(input, exprs, schema),
        LogicalPlan::Join { schema, .. } => summary(
            p,
            &schema.fields.iter().map(col_ref).collect::<Vec<_>>(),
            schema,
        ),
        _ => None,
    }
}

fn direct(p: &LogicalPlan) -> Option<LogicalPlan> {
    match p {
        LogicalPlan::Join {
            left,
            right,
            condition,
            schema,
            kind: goose_ir::JoinKind::Regular(ty @ (JoinType::LeftSemi | JoinType::LeftAnti)),
        } => {
            let (on, None) = super::bindings::split_join_condition_infallible(
                condition.as_ref(),
                &left.schema_ref(),
                &right.schema_ref(),
            ) else {
                return None;
            };
            let keys = on.iter().map(|(_, e)| e.clone()).collect::<Vec<_>>();
            let fields = keys
                .iter()
                .map(|e| e.to_field(&right.schema()))
                .collect::<Result<Vec<_>, _>>()
                .ok()?;
            let out_schema = Schema::new(fields);
            let compressed = summary(right, &keys, &out_schema)?;
            let new_on = on
                .iter()
                .zip(&out_schema.fields)
                .map(|((l, _), f)| (l.clone(), col_ref(f)))
                .collect();
            Some(LogicalPlan::Join {
                left: left.clone(),
                right: Box::new(compressed),
                condition: goose_ir::join_condition(new_on, None),
                kind: goose_ir::JoinKind::Regular(*ty),
                schema: schema.clone(),
            })
        }
        plan if plan.is_distinct_aggregate() => {
            let input = plan.as_distinct_input().expect("distinct aggregate input");
            let LogicalPlan::Join {
                left,
                right,
                condition,
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                schema,
            } = input
            else {
                return None;
            };
            analyze(input)?;
            // DISTINCT exposes both payloads. Every distinct pair is required;
            // deduplicate each complete tuple before enumerating matching pairs.
            if schema.len() != left.schema().len() + right.schema().len() {
                return None;
            }
            Some(LogicalPlan::Join {
                left: Box::new(LogicalPlan::distinct((**left).clone())),
                right: Box::new(LogicalPlan::distinct((**right).clone())),
                condition: condition.clone(),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                schema: schema.clone(),
            })
        }
        _ => None,
    }
}
/// In a duplicate-insensitive consumer (`DISTINCT`, `INTERSECT`, `EXCEPT`, semi/anti right),
/// if an `InnerJoin(fact, dim)` projects columns exclusively from `dim` and `fact` is much
/// larger than `dim`, deduplicating `fact` on its equijoin keys before the join preserves set
/// semantics (`δ(L ⋈ R) == δ(δ(L) ⋈ R)`) while shrinking both the join probe and downstream
/// set operations by orders of magnitude.
fn dedup_unprojected_join_side(
    p: &LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    cte_cards: &HashMap<u64, CardinalityEstimate>,
    cte_defs: &HashMap<u64, &LogicalPlan>,
) -> Option<LogicalPlan> {
    let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = p
    else {
        return None;
    };
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition,
        schema: join_schema,
    } = input.as_ref()
    else {
        return None;
    };
    let ls = left.schema();
    let rs = right.schema();
    let (on, None) = super::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs)
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    let left_keys: HashSet<ColumnId> = ls
        .fields
        .iter()
        .map(|f| f.column_id())
        .filter(|id| id.is_bound())
        .collect();
    let right_keys: HashSet<ColumnId> = rs
        .fields
        .iter()
        .map(|f| f.column_id())
        .filter(|id| id.is_bound())
        .collect();
    if left_keys.len() != ls.len()
        || right_keys.len() != rs.len()
        || !left_keys.is_disjoint(&right_keys)
    {
        return None;
    }
    let mut refs = HashSet::new();
    for e in exprs {
        e.referenced_ids_in(join_schema, &mut refs);
    }
    if refs.is_empty() {
        return None;
    }
    let fact_is_left = if refs.iter().all(|k| right_keys.contains(k)) {
        true
    } else if refs.iter().all(|k| left_keys.contains(k)) {
        false
    } else {
        return None;
    };
    let (fact, dim, fact_schema) = if fact_is_left {
        (left.as_ref(), right.as_ref(), &ls)
    } else {
        (right.as_ref(), left.as_ref(), &rs)
    };
    if matches!(fact, LogicalPlan::Aggregate { .. }) {
        return None;
    }
    let mut key_fields = Vec::new();
    let mut seen = HashSet::new();
    for (l, r) in &on {
        let fk = if fact_is_left { l } else { r };
        let Expr::Column { .. } = unalias(fk) else {
            return None;
        };
        let slot = super::bindings::slot(unalias(fk), fact_schema)?;
        let field = fact_schema.field(slot);
        if seen.insert(field.column_id()) {
            key_fields.push(field.clone());
        }
    }
    if key_fields.is_empty() {
        return None;
    }
    let cte_plan = |id| cte_defs.get(&id).copied();
    let fact_est = estimate_cardinality_with_ctes(fact, stats, cte_cards, cte_plan).est_rows;
    let dim_est = estimate_cardinality_with_ctes(dim, stats, cte_cards, cte_plan).est_rows;
    let key_width: f64 = key_fields
        .iter()
        .map(|f| f.data_type.nominal_byte_width() as f64)
        .sum::<f64>()
        .max(4.0);
    let out_width: f64 = schema
        .fields
        .iter()
        .map(|f| f.data_type.nominal_byte_width() as f64)
        .sum::<f64>()
        .max(4.0);
    let dedup_est = stats
        .and_then(|stats| {
            key_fields.iter().try_fold(1.0, |product, field| {
                let ndv = crate::cardinality::key_ndv_expr_with_ctes(
                    fact,
                    &col_ref(field),
                    stats,
                    cte_defs,
                )?;
                Some((product * ndv as f64).min(fact_est))
            })
        })
        .unwrap_or_else(|| dim_est.min(fact_est))
        .max(1.0);
    // Compare joining raw fact rows and deduplicating wide output against deduplicating narrow
    // join keys on the fact side first, requiring meaningful reduction above a small-table floor.
    let without_rewrite = fact_est * (16.0 + out_width);
    let with_rewrite = fact_est * key_width + dedup_est * (16.0 + out_width);
    if fact_est < 4_096.0 || fact_est <= dedup_est * 2.0 || with_rewrite >= without_rewrite * 0.75 {
        return None;
    }

    let proj_exprs = key_fields.iter().map(col_ref).collect();
    let proj_schema = Schema::new(key_fields);
    let dedup_fact = LogicalPlan::distinct(LogicalPlan::Project {
        input: Box::new(fact.clone()),
        exprs: proj_exprs,
        schema: proj_schema,
    });
    let (new_left, new_right) = if fact_is_left {
        (dedup_fact, dim.clone())
    } else {
        (dim.clone(), dedup_fact)
    };
    let new_join_schema = new_left.schema().merge(&new_right.schema());
    Some(LogicalPlan::Project {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(new_left),
            right: Box::new(new_right),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: condition.clone(),
            schema: new_join_schema,
        }),
        exprs: exprs.clone(),
        schema: schema.clone(),
    })
}

/// In a duplicate-insensitive grouping (`GROUP BY ...` with no aggregate expressions),
/// an inner equijoin whose columns are referenced strictly from one side (`dim`) is
/// set-equivalent to `LeftSemi(dim, fact)`. Converting it to `LeftSemi` eliminates join
/// multiplicity fanout and lets the physical planner flip small `dim` onto the build side
/// as `RightSemi` (preserving runtime filter pushdown and enabling early probe termination).
fn semi_unprojected_join_side(
    p: &LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    cte_cards: &HashMap<u64, CardinalityEstimate>,
    cte_defs: &HashMap<u64, &LogicalPlan>,
) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        grouping_sets,
        aggr_exprs,
        default_groups,
        schema,
    } = p
    else {
        return None;
    };
    if group_exprs.is_empty()
        || !grouping_sets.is_empty()
        || !aggr_exprs.is_empty()
        || !default_groups.is_empty()
    {
        return None;
    }

    // Handle both `Aggregate -> Join(Inner)` and `Aggregate -> Project -> Join(Inner)`
    // (the latter appears right after `JoinReorder` before `FinalProjectionPruning`).
    let (project_opt, join_plan) = match input.as_ref() {
        LogicalPlan::Project {
            input: inner,
            exprs,
            schema: proj_schema,
        } => (Some((exprs, proj_schema)), inner.as_ref()),
        other => (None, other),
    };
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition,
        schema: join_schema,
    } = join_plan
    else {
        return None;
    };
    let ls = left.schema();
    let rs = right.schema();
    let (on, None) = super::bindings::split_join_condition_infallible(condition.as_ref(), &ls, &rs)
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    let left_keys: HashSet<ColumnId> = ls
        .fields
        .iter()
        .map(|f| f.column_id())
        .filter(|id| id.is_bound())
        .collect();
    let right_keys: HashSet<ColumnId> = rs
        .fields
        .iter()
        .map(|f| f.column_id())
        .filter(|id| id.is_bound())
        .collect();
    if left_keys.len() != ls.len()
        || right_keys.len() != rs.len()
        || !left_keys.is_disjoint(&right_keys)
    {
        return None;
    }

    let mut refs = HashSet::new();
    let kept_project_slots = if let Some((proj_exprs, proj_schema)) = project_opt {
        let mut agg_refs = HashSet::new();
        for g in group_exprs {
            g.referenced_ids_in(proj_schema, &mut agg_refs);
        }
        if agg_refs.is_empty() {
            return None;
        }
        let mut kept = Vec::new();
        for (idx, field) in proj_schema.fields.iter().enumerate() {
            if agg_refs.contains(&field.column_id()) {
                proj_exprs[idx].referenced_ids_in(join_schema, &mut refs);
                kept.push(idx);
            } else if !matches!(unalias(&proj_exprs[idx]), Expr::Column { .. }) {
                // Do not drop an unused projection expression that may fail at runtime.
                return None;
            }
        }
        Some(kept)
    } else {
        for g in group_exprs {
            g.referenced_ids_in(join_schema, &mut refs);
        }
        None
    };
    if refs.is_empty() {
        return None;
    }
    let fact_is_left = if refs.iter().all(|k| right_keys.contains(k)) {
        true
    } else if refs.iter().all(|k| left_keys.contains(k)) {
        false
    } else {
        return None;
    };
    let (dim, fact) = if fact_is_left {
        (right.as_ref(), left.as_ref())
    } else {
        (left.as_ref(), right.as_ref())
    };
    // Avoid pulling a small selective `fact` out of a multi-table join component before
    // `JoinReorder` can consider joining it early with `dim`.
    if matches!(dim, LogicalPlan::Join { .. }) {
        let cte_plan = |id| cte_defs.get(&id).copied();
        let fact_est = estimate_cardinality_with_ctes(fact, stats, cte_cards, cte_plan).est_rows;
        let dim_est = estimate_cardinality_with_ctes(dim, stats, cte_cards, cte_plan).est_rows;
        if fact_est < dim_est {
            return None;
        }
    }

    let (new_left, new_right, semi_on) = if fact_is_left {
        (
            right.clone(),
            left.clone(),
            on.iter().map(|(l, r)| (r.clone(), l.clone())).collect(),
        )
    } else {
        (left.clone(), right.clone(), on)
    };
    let dim_schema = new_left.schema();
    let semi_join = LogicalPlan::Join {
        left: new_left,
        right: new_right,
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: goose_ir::join_condition(semi_on, None),
        schema: dim_schema,
    };
    let agg_input =
        if let (Some((proj_exprs, proj_schema)), Some(kept)) = (project_opt, kept_project_slots) {
            LogicalPlan::Project {
                input: Box::new(semi_join),
                exprs: kept.iter().map(|&i| proj_exprs[i].clone()).collect(),
                schema: Schema::new(kept.iter().map(|&i| proj_schema.field(i).clone()).collect()),
            }
        } else {
            semi_join
        };
    Some(LogicalPlan::Aggregate {
        input: Box::new(agg_input),
        group_exprs: group_exprs.clone(),
        grouping_sets: vec![],
        aggr_exprs: aggr_exprs.clone(),
        default_groups: default_groups.clone(),
        schema: schema.clone(),
    })
}

impl OptimizerRule for ExistentialSelfJoin {
    fn name(&self) -> &'static str {
        "ExistentialSelfJoin"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        self.optimize_with_stats(plan, None)
    }
    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        fn collect(p: &LogicalPlan, mode: bool, m: &mut HashMap<u64, bool>) {
            match p {
                LogicalPlan::CteRef { id, .. } => {
                    *m.entry(*id).or_insert(true) &= mode;
                }
                LogicalPlan::WithCtes { ctes, body } => {
                    collect(body, mode, m);
                    for cte in ctes.iter().rev() {
                        let cte_mode = m.get(&cte.id).copied().unwrap_or(false);
                        collect(&cte.plan, cte_mode, m);
                    }
                }
                _ => {
                    for (i, c) in p.children().iter().enumerate() {
                        collect(c, child_mode(p, mode, i), m);
                    }
                }
            }
        }
        #[stacksafe::stacksafe]
        fn walk<'a>(
            p: &'a LogicalPlan,
            mode: bool,
            m: &HashMap<u64, bool>,
            stats: Option<&dyn StatisticsProvider>,
            cte_cards: &HashMap<u64, CardinalityEstimate>,
            cte_defs: &HashMap<u64, &'a LogicalPlan>,
        ) -> Result<Option<LogicalPlan>, goose_ir::IrError> {
            if let Some(q) = direct(p) {
                return Ok(Some(q));
            }
            if let Some(q) = semi_unprojected_join_side(p, stats, cte_cards, cte_defs) {
                return Ok(Some(q));
            }
            if mode {
                if let Some(q) = simplify(p) {
                    return Ok(Some(q));
                }
                if let Some(q) = dedup_unprojected_join_side(p, stats, cte_cards, cte_defs) {
                    return Ok(Some(q));
                }
            }
            if let LogicalPlan::WithCtes { ctes, body } = p {
                let mut changed = false;
                let mut new_ctes = Vec::with_capacity(ctes.len());
                let mut scoped_cards = cte_cards.clone();
                let mut defs = cte_defs.clone();
                for cte in ctes {
                    let cte_mode = m.get(&cte.id).copied().unwrap_or(false);
                    let next_plan = if let Some(next) =
                        walk(&cte.plan, cte_mode, m, stats, &scoped_cards, &defs)?
                    {
                        changed = true;
                        next
                    } else {
                        cte.plan.clone()
                    };
                    let est =
                        estimate_cardinality_with_ctes(&next_plan, stats, &scoped_cards, |id| {
                            defs.get(&id).copied()
                        });
                    scoped_cards.insert(cte.id, est);
                    defs.insert(cte.id, &cte.plan);
                    new_ctes.push(CteDef {
                        materialized: cte.materialized,
                        id: cte.id,
                        plan: next_plan,
                    });
                }
                let next_body = walk(body, mode, m, stats, &scoped_cards, &defs)?;
                changed |= next_body.is_some();
                return Ok(if changed {
                    Some(LogicalPlan::WithCtes {
                        ctes: new_ctes,
                        body: Box::new(next_body.unwrap_or_else(|| (**body).clone())),
                    })
                } else {
                    None
                });
            }
            let children = p.children();
            let mut replacements = Vec::new();
            let mut changed = false;
            for (i, c) in children.iter().enumerate() {
                let next = walk(c, child_mode(p, mode, i), m, stats, cte_cards, cte_defs)?;
                changed |= next.is_some();
                replacements.push(next);
            }
            if changed {
                Ok(Some(
                    p.with_new_children(
                        children
                            .into_iter()
                            .zip(replacements)
                            .map(|(c, r)| r.unwrap_or_else(|| c.clone()))
                            .collect(),
                    )?,
                ))
            } else {
                Ok(None)
            }
        }
        let mut m = HashMap::new();
        collect(&plan, false, &mut m);
        let cte_cards = HashMap::new();
        Ok(
            match walk(&plan, false, &m, stats, &cte_cards, &HashMap::new())? {
                Some(next) => (next, true),
                None => (plan, false),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::TableScanSpec;
    use goose_ir::col;

    use super::*;
    use crate::test_utils::MockStats;
    use crate::test_utils::count_nodes;

    #[test]
    fn deduplicates_large_unprojected_join_side_under_intersect() {
        let sales = LogicalPlan::TableScan(TableScanSpec::new(
            "sales",
            Schema::new(vec![Field::new("s_item_sk", DataType::Int32, false)]),
        ));
        let item = LogicalPlan::TableScan(TableScanSpec::new(
            "item",
            Schema::new(vec![
                Field::new("i_item_sk", DataType::Int32, false),
                Field::new("i_brand_id", DataType::Int32, true),
            ]),
        ));
        let branch = || {
            let join = LogicalPlan::Join {
                schema: sales.schema().merge(&item.schema()),
                left: Box::new(sales.clone()),
                right: Box::new(item.clone()),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(col("s_item_sk").eq(col("i_item_sk"))),
            };
            LogicalPlan::Project {
                input: Box::new(join),
                exprs: vec![col("i_brand_id")],
                schema: Schema::new(vec![Field::new("i_brand_id", DataType::Int32, true)]),
            }
        };
        let left = branch();
        let right = branch();
        let ls = left.schema();
        let rs = right.schema();
        let intersect =
            goose_ir::test_support::bind_test_plan(LogicalPlan::distinct(LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                condition: Some(goose_ir::binary(
                    goose_ir::col_ref(ls.field(0)),
                    goose_ir::BinaryOp::IsNotDistinctFrom,
                    goose_ir::col_ref(rs.field(0)),
                )),
                schema: ls,
            }));
        let stats = MockStats::rows([("sales", 50_000_000), ("item", 200_000)]);
        let unique = MockStats::rows([("sales", 50_000_000), ("item", 200_000)]).with_ndvs([(
            "sales",
            "s_item_sk",
            50_000_000,
        )]);
        for (provider, expected) in [(stats, 3), (unique, 1)] {
            let (plan, changed) = ExistentialSelfJoin
                .optimize_with_stats(intersect.clone(), Some(&provider))
                .unwrap();
            assert!(expected == 1 || changed);
            assert_eq!(
                count_nodes(&plan, LogicalPlan::is_distinct_aggregate),
                expected
            );
        }
    }

    #[test]
    fn rewrites_grouped_unprojected_inner_join_to_left_semi() {
        let item = LogicalPlan::TableScan(TableScanSpec::new(
            "item",
            Schema::new(vec![
                Field::new("i_item_sk", DataType::Int32, false),
                Field::new("i_item_id", DataType::Utf8, false),
            ]),
        ));
        let inv = LogicalPlan::TableScan(TableScanSpec::new(
            "inventory",
            Schema::new(vec![Field::new("inv_item_sk", DataType::Int32, false)]),
        ));
        let sales = LogicalPlan::TableScan(TableScanSpec::new(
            "store_sales",
            Schema::new(vec![Field::new("ss_item_sk", DataType::Int32, false)]),
        ));
        let dim = LogicalPlan::Join {
            schema: item.schema().merge(&inv.schema()),
            left: Box::new(item.clone()),
            right: Box::new(inv),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("i_item_sk").eq(col("inv_item_sk"))),
        };
        let agg_schema = Schema::new(vec![Field::new("i_item_id", DataType::Utf8, false)]);

        // Direct `Aggregate -> Join(Inner)` with unprojected `store_sales` on right.
        let direct_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Join {
                schema: dim.schema().merge(&sales.schema()),
                left: Box::new(dim.clone()),
                right: Box::new(sales.clone()),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(col("i_item_sk").eq(col("ss_item_sk"))),
            }),
            group_exprs: vec![col("i_item_id")],
            grouping_sets: vec![],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema: agg_schema.clone(),
        });
        let stats = MockStats::rows([
            ("item", 500),
            ("inventory", 1_000),
            ("store_sales", 50_000_000),
        ]);
        let (out, changed) = ExistentialSelfJoin
            .optimize_with_stats(direct_plan.clone(), Some(&stats))
            .unwrap();
        assert!(changed);
        let LogicalPlan::Aggregate { ref input, .. } = out else {
            panic!("expected Aggregate");
        };
        let LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(join_type),
            left,
            right,
            condition,
            ..
        } = input.as_ref()
        else {
            panic!("expected Join");
        };
        assert_eq!(*join_type, JoinType::LeftSemi);
        assert!(matches!(left.as_ref(), LogicalPlan::Join { .. }));
        assert!(matches!(right.as_ref(), LogicalPlan::TableScan(_)));
        let (on, _) = crate::rules::bindings::split_join_condition_infallible(
            condition.as_ref(),
            &left.schema_ref(),
            &right.schema_ref(),
        );
        assert_eq!(on.len(), 1);
        assert_eq!(on[0].0.to_string(), "i_item_sk");
        assert_eq!(on[0].1.to_string(), "ss_item_sk");

        // Post-`JoinReorder` shape: `Aggregate -> Project -> Join(Inner, left=sales, right=dim)`
        // where `Project` still carries unused `ss_item_sk` before `FinalProjectionPruning`.
        let proj_schema = Schema::new(vec![
            Field::new("i_item_id", DataType::Utf8, false),
            Field::new("ss_item_sk", DataType::Int32, false),
        ]);
        let flipped_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(LogicalPlan::Join {
                    schema: sales.schema().merge(&dim.schema()),
                    left: Box::new(sales.clone()),
                    right: Box::new(dim.clone()),
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                    condition: Some(col("ss_item_sk").eq(col("i_item_sk"))),
                }),
                exprs: vec![col("i_item_id"), col("ss_item_sk")],
                schema: proj_schema,
            }),
            group_exprs: vec![col("i_item_id")],
            grouping_sets: vec![],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema: agg_schema.clone(),
        });
        let (out, changed) = ExistentialSelfJoin
            .optimize_with_stats(flipped_plan, Some(&stats))
            .unwrap();
        assert!(changed);
        assert_eq!(
            count_nodes(&out, |p| matches!(
                p,
                LogicalPlan::Join {
                    kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
                    ..
                }
            )),
            1
        );

        // Do not pull a tiny selective `fact` out of a multi-table `dim` join component.
        let small_fact = MockStats::rows([
            ("item", 500_000),
            ("inventory", 500_000),
            ("store_sales", 10),
        ]);
        let (_, changed) = ExistentialSelfJoin
            .optimize_with_stats(direct_plan, Some(&small_fact))
            .unwrap();
        assert!(!changed);

        // Non-empty aggregate expressions are duplicate-sensitive and must not rewrite.
        let with_agg = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Join {
                schema: item.schema().merge(&sales.schema()),
                left: Box::new(item),
                right: Box::new(sales),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(col("i_item_sk").eq(col("ss_item_sk"))),
            }),
            group_exprs: vec![col("i_item_id")],
            grouping_sets: vec![],
            aggr_exprs: vec![Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("i_item_id")],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            }],
            default_groups: vec![],
            schema: Schema::new(vec![
                Field::new("i_item_id", DataType::Utf8, false),
                Field::new("cnt", DataType::Int64, false),
            ]),
        };
        let (_, changed) = ExistentialSelfJoin
            .optimize_with_stats(with_agg, Some(&stats))
            .unwrap();
        assert!(!changed);
    }
}
