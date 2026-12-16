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

//! A single use stays inline so ordinary predicate and projection pushdown can cross it.
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::domain::DomainCut;
use goose_ir::domain::ProvenDomain;
use goose_ir::domain::ValueDomain;
use goose_ir::domain::ValueRange;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::widen_domain;
use goose_ir::transform_expr_up;
use goose_ir::transform_plan_up;

use super::bindings::ExprKey;
use super::bindings::column_id;
use super::bindings::count_slot_fields;
use super::bindings::map_columns;
use super::bindings::resolved_col_ref;
use super::bindings::single_slot;
use super::predicate_pushdown::MAX_PROJECTED_PREDICATE_BYTES;
use super::predicate_pushdown::predicate_bytes;
use crate::OptimizerRule;

/// CTE rewrites can only change definitions attached to the relational tree.
/// Given a definition, its consumers can also occur in expression subqueries.
#[stacksafe::stacksafe]
pub(super) fn contains_cte(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::WithCtes { .. } | LogicalPlan::CteRef { .. }
    ) || plan.children().into_iter().any(contains_cte)
}

/// Visit only the expressions directly attached to `plan` (without recursing into relational
/// child plans), invoking `f` for each nested subquery plan found inside those expressions.
pub(super) fn visit_direct_subqueries(plan: &LogicalPlan, f: &mut impl FnMut(&LogicalPlan)) {
    plan.any_direct_expr(&mut |expr| {
        match expr {
            Expr::ScalarSubquery(sub)
            | Expr::Exists { subquery: sub, .. }
            | Expr::InSubquery { subquery: sub, .. } => f(sub),
            _ => {}
        }
        false
    });
}

pub(super) fn wrap_or_merge_ctes(mut plan: LogicalPlan, new_defs: Vec<CteDef>) -> LogicalPlan {
    if let LogicalPlan::WithCtes { ctes, .. } = &mut plan {
        ctes.extend(new_defs);
        *ctes = topo_sort_ctes(std::mem::take(ctes));
        plan
    } else {
        LogicalPlan::WithCtes {
            ctes: topo_sort_ctes(new_defs),
            body: Box::new(plan),
        }
    }
}

/// Collect table sources whose statistics the executable query can use.
pub fn statistics_tables(plan: &LogicalPlan) -> std::collections::BTreeSet<String> {
    let mut tables = std::collections::BTreeSet::new();
    visit_reachable(plan, &mut HashMap::new(), &mut |node| {
        if let LogicalPlan::TableScan(scan) = node {
            tables.insert(scan.table_name.clone());
        }
    });
    tables
}

/// Definitions are in dependency order. Walk backwards from the body so an
/// unused CTE cannot trigger metadata I/O or count as a use of another CTE.
#[stacksafe::stacksafe]
fn visit_reachable(
    plan: &LogicalPlan,
    uses: &mut HashMap<u64, usize>,
    visit: &mut impl FnMut(&LogicalPlan),
) {
    visit(plan);
    match plan {
        LogicalPlan::CteRef { id, .. } => {
            *uses.entry(*id).or_default() += 1;
        }
        LogicalPlan::WithCtes { ctes, body } => {
            visit_reachable(body, uses, visit);
            for cte in ctes.iter().rev() {
                if uses.get(&cte.id).copied().unwrap_or(0) > 0 {
                    visit_reachable(&cte.plan, uses, visit);
                }
            }
        }
        _ => {
            visit_direct_subqueries(plan, &mut |sub| visit_reachable(sub, uses, visit));
            for child in plan.children() {
                visit_reachable(child, uses, visit);
            }
        }
    }
}

#[stacksafe::stacksafe]
fn collect_refs(plan: &LogicalPlan, out: &mut std::collections::HashSet<u64>) {
    match plan {
        LogicalPlan::CteRef { id, .. } => {
            out.insert(*id);
        }
        _ => {
            visit_direct_subqueries(plan, &mut |sub| collect_refs(sub, out));
            for child in plan.children() {
                collect_refs(child, out);
            }
        }
    }
}

/// Topologically sort CTE definitions so every referenced CTE appears before its dependents,
/// inspecting both relational children and nested expression subqueries.
pub(crate) fn topo_sort_ctes(ctes: Vec<CteDef>) -> Vec<CteDef> {
    if ctes.len() <= 1 {
        return ctes;
    }
    let by_id: HashMap<u64, usize> = ctes.iter().enumerate().map(|(i, c)| (c.id, i)).collect();
    let mut visited = vec![false; ctes.len()];
    let mut order = Vec::with_capacity(ctes.len());
    fn dfs(
        idx: usize,
        ctes: &[CteDef],
        by_id: &HashMap<u64, usize>,
        visited: &mut [bool],
        order: &mut Vec<usize>,
    ) {
        if visited[idx] {
            return;
        }
        visited[idx] = true;
        let mut refs = std::collections::HashSet::new();
        collect_refs(&ctes[idx].plan, &mut refs);
        let mut dep_idxs: Vec<usize> = refs
            .into_iter()
            .filter_map(|id| by_id.get(&id).copied())
            .collect();
        dep_idxs.sort_unstable();
        for dep in dep_idxs {
            dfs(dep, ctes, by_id, visited, order);
        }
        order.push(idx);
    }
    for i in 0..ctes.len() {
        dfs(i, &ctes, &by_id, &mut visited, &mut order);
    }
    let mut slots: Vec<Option<CteDef>> = ctes.into_iter().map(Some).collect();
    order.into_iter().filter_map(|i| slots[i].take()).collect()
}

/// Repeated consumers of a scan can each push their own predicates and projections.
fn is_inlineable_scan(mut plan: &LogicalPlan, allow_registry: bool) -> bool {
    let safe_expr = |e: &Expr, schema: &goose_ir::Schema| {
        if allow_registry {
            expr_is_infallible(e, Some(schema))
        } else {
            e.is_infallible()
        }
    };
    loop {
        match plan {
            LogicalPlan::TableScan(scan) => {
                return scan.limit.is_none()
                    && scan.filters.iter().all(|e| safe_expr(e, &scan.schema));
            }
            LogicalPlan::Filter { input, predicate }
                if safe_expr(predicate, &input.schema_ref()) =>
            {
                plan = input
            }
            LogicalPlan::Project { input, exprs, .. } => {
                let source = input.schema_ref();
                if exprs.iter().all(|e| safe_expr(e, &source)) {
                    plan = input;
                } else {
                    return false;
                }
            }
            _ => return false,
        }
    }
}

fn replace_cte_refs_in_expr(
    expr: Expr,
    inlined: &mut HashMap<u64, (LogicalPlan, usize)>,
) -> Result<Transformed<Expr>, goose_ir::IrError> {
    if inlined.is_empty() {
        return Ok(Transformed::no(expr));
    }
    transform_expr_up(expr, &mut |mut node| match &mut node {
        Expr::ScalarSubquery(sub)
        | Expr::Exists { subquery: sub, .. }
        | Expr::InSubquery { subquery: sub, .. } => {
            let r = replace_cte_refs(sub.take(), inlined)?;
            **sub = r.data;
            Ok(Transformed {
                data: node,
                transformed: r.transformed,
            })
        }
        _ => Ok(Transformed::no(node)),
    })
}

fn rebind_inlined_expr(
    expr: &mut Expr,
    bindings: &HashMap<goose_ir::ColumnId, (goose_ir::ColumnId, Option<String>)>,
) {
    *expr = goose_ir::transform_expr_up_infallible(expr.take(), &mut |mut e| {
        if let Expr::Column { id, qualifier, .. } = &mut e
            && let Some((new_id, new_qualifier)) = bindings.get(id)
        {
            *id = *new_id;
            if qualifier.is_some() {
                *qualifier = new_qualifier.clone();
            }
            return Transformed::yes(e);
        }
        Transformed::no(e)
    })
    .data;
}

#[stacksafe::stacksafe]
fn rebind_inlined_scan_inner(
    plan: &mut LogicalPlan,
    source: &Schema,
    bindings: &HashMap<goose_ir::ColumnId, (goose_ir::ColumnId, Option<String>)>,
) -> bool {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            if predicate.contains_subquery() || !rebind_inlined_scan_inner(input, source, bindings)
            {
                return false;
            }
            rebind_inlined_expr(predicate, bindings);
            true
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            if *schema != *source || exprs.len() != schema.len() {
                return false;
            }
            let input_schema = input.schema_ref().into_owned();
            if exprs.len() <= input_schema.len() {
                let mut inner_bindings = HashMap::with_capacity(exprs.len());
                let mut identity_pass = true;
                let mut next = 0;
                for (expr, out_field) in exprs.iter().zip(&schema.fields) {
                    let Some(in_slot) = goose_ir::properties::direct_slot(expr, &input_schema)
                    else {
                        identity_pass = false;
                        break;
                    };
                    let in_field = input_schema.field(in_slot);
                    let Some(target_binding) = bindings.get(&out_field.column_id()) else {
                        identity_pass = false;
                        break;
                    };
                    if in_slot < next
                        || in_field.name != out_field.name
                        || in_field.data_type != out_field.data_type
                        || in_field.nullable != out_field.nullable
                        || !in_field.column_id().is_bound()
                        || inner_bindings
                            .insert(in_field.column_id(), target_binding.clone())
                            .is_some()
                    {
                        identity_pass = false;
                        break;
                    }
                    next = in_slot + 1;
                }
                if identity_pass && rebind_inlined_scan_inner(input, &input_schema, &inner_bindings)
                {
                    for expr in exprs.iter_mut() {
                        rebind_inlined_expr(expr, &inner_bindings);
                    }
                    for field in &mut schema.fields {
                        if let Some((new_id, new_qual)) = bindings.get(&field.column_id()) {
                            field.id = Some(*new_id);
                            field.qualifier = new_qual.clone();
                        }
                    }
                    return true;
                }
            }
            false
        }
        LogicalPlan::TableScan(scan) => {
            if scan.projected_schema() != *source
                || scan.filters.iter().any(Expr::contains_subquery)
                || scan.schema.fields.iter().any(|f| !f.column_id().is_bound())
            {
                return false;
            }
            if bindings.values().any(|(new_id, _)| {
                !bindings.contains_key(new_id) && scan.schema.index_of_id(*new_id).is_some()
            }) {
                return false;
            }
            for field in &mut scan.schema.fields {
                if let Some((new_id, new_qual)) = bindings.get(&field.column_id()) {
                    field.id = Some(*new_id);
                    field.qualifier = new_qual.clone();
                }
            }
            for predicate in &mut scan.filters {
                rebind_inlined_expr(predicate, bindings);
            }
            true
        }
        _ => false,
    }
}

/// Directly stamp the consumer `CteRef` schema's SSA `ColumnId`s and relation qualifiers onto a
/// scan-backed CTE definition so inlined CTE scans match direct table scans without an extra
/// identity `Project` wrapper.
fn try_rebind_inlined_scan(plan: &mut LogicalPlan, source: &Schema, target: &Schema) -> bool {
    if source.len() != target.len() {
        return false;
    }
    let mut bindings = HashMap::with_capacity(source.len());
    for (src, dst) in source.fields.iter().zip(&target.fields) {
        if src.name != dst.name
            || src.data_type != dst.data_type
            || src.nullable != dst.nullable
            || !src.column_id().is_bound()
            || !dst.column_id().is_bound()
        {
            return false;
        }
        if bindings
            .insert(src.column_id(), (dst.column_id(), dst.qualifier.clone()))
            .is_some()
        {
            return false;
        }
    }
    rebind_inlined_scan_inner(plan, source, &bindings)
}

fn replace_cte_refs(
    plan: LogicalPlan,
    inlined: &mut HashMap<u64, (LogicalPlan, usize)>,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    if inlined.is_empty() {
        return Ok(Transformed::no(plan));
    }
    transform_plan_up(plan, &mut |node| {
        if let LogicalPlan::CteRef { id, schema } = &node {
            if let Some((definition, remaining)) = inlined.get_mut(id) {
                let source = definition.schema_ref().into_owned();
                if source.len() != schema.len()
                    || source
                        .fields
                        .iter()
                        .zip(&schema.fields)
                        .any(|(a, b)| a.data_type != b.data_type)
                {
                    return Ok(Transformed::no(node));
                }
                let exact_match = source == *schema
                    && source
                        .fields
                        .iter()
                        .zip(&schema.fields)
                        .all(|(a, b)| a.qualifier == b.qualifier);
                *remaining -= 1;
                let mut replacement = if *remaining == 0 {
                    inlined.remove(id).unwrap().0
                } else {
                    definition.clone()
                };
                if exact_match || try_rebind_inlined_scan(&mut replacement, &source, schema) {
                    return Ok(Transformed::yes(replacement));
                }
                // Preserve the consumer site's SSA ColumnIds and display qualifiers via a
                // 1-to-1 remapping projection (subsequently folded by RedundantElimination).
                let exprs = source
                    .fields
                    .iter()
                    .zip(&schema.fields)
                    .map(|(src, dst)| {
                        let col = goose_ir::col_ref(src);
                        if col.output_name() == dst.name {
                            col
                        } else {
                            col.alias(&dst.name)
                        }
                    })
                    .collect();
                return Ok(Transformed::yes(LogicalPlan::Project {
                    input: Box::new(replacement),
                    exprs,
                    schema: schema.clone(),
                }));
            }
            return Ok(Transformed::no(node));
        }
        goose_ir::transform_plan_exprs(node, &mut |e| replace_cte_refs_in_expr(e, inlined))
    })
}

pub struct InlineCte;
impl OptimizerRule for InlineCte {
    fn name(&self) -> &'static str {
        "InlineCte"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        if !contains_cte(&plan) {
            return Ok((plan, false));
        }

        let analysis = super::equivalence::CteBlockAnalysis::analyze(&plan);
        let mut uses = HashMap::new();
        visit_reachable(&plan, &mut uses, &mut |_| {});

        #[cfg(debug_assertions)]
        let mut removed = std::collections::HashSet::new();
        let res = transform_plan_up(plan, &mut |mut node| match &mut node {
            LogicalPlan::WithCtes { ctes, body } => {
                let with_ptr = ctes.as_ptr() as usize;
                #[cfg(debug_assertions)]
                removed.extend(ctes.iter().map(|cte| cte.id));
                let mut changed = false;
                let mut kept: Vec<(usize, CteDef)> = Vec::with_capacity(ctes.len());
                let mut to_inline = HashMap::new();
                let mut orig_pos: HashMap<u64, usize> = HashMap::with_capacity(ctes.len());

                for (idx, cte) in std::mem::take(ctes).into_iter().enumerate() {
                    let count = uses.get(&cte.id).copied().unwrap_or(0);
                    if count == 0 {
                        changed = true;
                        continue;
                    }
                    orig_pos.insert(cte.id, idx);
                    // Inline any earlier eligible CTEs referenced inside this definition first.
                    let mut cte_plan = cte.plan;
                    if !to_inline.is_empty() {
                        let r = replace_cte_refs(cte_plan, &mut to_inline)?;
                        changed |= r.transformed;
                        cte_plan = r.data;
                    }
                    let allow_registry = !analysis.is_blocked(with_ptr, cte.id);
                    if !cte.materialized
                        && (count == 1 || is_inlineable_scan(&cte_plan, allow_registry))
                    {
                        to_inline.insert(cte.id, (cte_plan, count));
                    } else {
                        kept.push((
                            idx,
                            CteDef {
                                materialized: cte.materialized,
                                id: cte.id,
                                plan: cte_plan,
                            },
                        ));
                    }
                }

                let mut body = body.take();
                if !to_inline.is_empty() {
                    let r = replace_cte_refs(body, &mut to_inline)?;
                    changed |= r.transformed;
                    body = r.data;
                }
                // Any remaining CTEs in `to_inline` were not consumed; reinsert in their original
                // topological position so dependencies are never reordered.
                if !to_inline.is_empty() {
                    for (id, (plan, _)) in to_inline {
                        let pos = orig_pos.get(&id).copied().unwrap_or(usize::MAX);
                        kept.push((
                            pos,
                            CteDef {
                                materialized: false,
                                id,
                                plan,
                            },
                        ));
                    }
                    kept.sort_by_key(|(pos, _)| *pos);
                }

                let kept: Vec<CteDef> = kept.into_iter().map(|(_, c)| c).collect();
                #[cfg(debug_assertions)]
                for cte in &kept {
                    removed.remove(&cte.id);
                }
                if kept.is_empty() {
                    Ok(Transformed::yes(body))
                } else {
                    Ok(Transformed {
                        data: LogicalPlan::WithCtes {
                            ctes: kept,
                            body: Box::new(body),
                        },
                        transformed: changed,
                    })
                }
            }
            _ => Ok(Transformed::no(node)),
        })?;
        #[cfg(debug_assertions)]
        if !removed.is_empty() {
            let mut refs = std::collections::HashSet::new();
            collect_refs(&res.data, &mut refs);
            debug_assert!(
                removed.is_disjoint(&refs),
                "dangling CTE references: {:?}",
                removed.intersection(&refs)
            );
        }
        Ok((res.data, res.transformed))
    }
}

// Bound the expression copied across each level of a shared producer graph.
const MAX_CTE_DISJUNCTS: usize = 8;
const MAX_CTE_PREDICATE_NODES: usize = 128;

#[cfg(test)]
std::thread_local! {
    static TEST_CTE_DEDUP_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_CTE_REBOUND_COLUMNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_CTE_COLLECT_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_CTE_SITE_INTERVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn expr_node_count(e: &Expr) -> usize {
    let mut count = 0;
    e.any_expr(&mut |_| {
        count += 1;
        count > MAX_CTE_PREDICATE_NODES
    });
    count
}

#[cfg(test)]
std::thread_local! {
    pub(super) static TEST_REPLAY_FIELDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Equal layouts replay directly. All other consumers share the same first-match
/// producer index when checking that a retained key stays at its position.
pub(super) struct Replay<'a> {
    producer: &'a Schema,
    index: OnceCell<SchemaSlotIndex<'a>>,
}

impl<'a> Replay<'a> {
    pub(super) fn new(producer: &'a Schema) -> Self {
        Self {
            producer,
            index: OnceCell::new(),
        }
    }

    fn index(&self) -> &SchemaSlotIndex<'a> {
        self.index.get_or_init(|| {
            count_slot_fields(self.producer.len());
            #[cfg(test)]
            TEST_REPLAY_FIELDS.set(TEST_REPLAY_FIELDS.get() + self.producer.len());
            SchemaSlotIndex::new(self.producer)
        })
    }

    pub(super) fn matches<'b>(&'b self, consumer: &'b Schema) -> impl Fn(usize) -> bool + 'b {
        let producer = self.producer;
        let index = (producer != consumer).then(|| self.index());
        move |i| {
            i < producer.len()
                && index.is_none_or(|index| {
                    #[cfg(test)]
                    TEST_REPLAY_FIELDS.set(TEST_REPLAY_FIELDS.get() + 1);
                    if producer.len() != consumer.len() {
                        return false;
                    }
                    let p = producer.field(i);
                    let c = consumer.field(i);
                    if p.data_type != c.data_type {
                        return false;
                    }
                    let id = c.column_id();
                    id.is_bound()
                        && (index.first_by_id(id) == Some(i)
                            || (index.first_by_id(id).is_none()
                                && p.name == c.name
                                && p.nullable == c.nullable))
                })
        }
    }
}

// The totality check resolves operand types too. For a single-slot
// restriction, give it just the field that the input index resolved.
fn filter_restrictions(
    input: &LogicalPlan,
    predicate: &Expr,
    restrictions: &mut Vec<Expr>,
    split_truncated: &mut bool,
    fallible_above: &mut bool,
) -> bool {
    let schema = input.schema_ref();
    let parts = goose_ir::split_conjunction(predicate.clone());
    let index = (parts.len() > 1).then(|| SchemaSlotIndex::new(&schema));
    let total = |e: &Expr| {
        if let Some(index) = &index
            && let Some(i) = single_slot(e, |c| index.unique_slot(c))
        {
            return expr_is_infallible(e, Some(&Schema::new(vec![schema.field(i).clone()])));
        }
        expr_is_infallible(e, Some(&schema))
    };
    let safe_prefix = parts.iter().take_while(|e| total(e)).count();
    let safe = if safe_prefix < parts.len() {
        *split_truncated |= !restrictions.is_empty() || parts[safe_prefix + 1..].iter().any(total);
        restrictions.clear();
        *fallible_above = true;
        false
    } else {
        // AND also requires boolean operands. Fall back to the full check for
        // untyped terms whose types are only available through the schema.
        parts.len() == 1
            || parts
                .iter()
                .all(|e| !matches!(e, Expr::Column { .. }) && e.get_type() == DataType::Boolean)
            || expr_is_infallible(predicate, Some(&schema))
    };
    restrictions.extend(parts.into_iter().take(safe_prefix));
    safe
}

fn project_restrictions(restrictions: &[Expr], schema: &Schema, exprs: &[Expr]) -> Vec<Expr> {
    let index = std::cell::LazyCell::new(|| SchemaSlotIndex::new(schema));
    restrictions
        .iter()
        .filter_map(|p| {
            map_columns(p, |c| {
                let e = super::bindings::unalias(exprs.get(index.unique_slot(c)?)?);
                matches!(e, Expr::Column { .. }).then(|| e.clone())
            })
        })
        .collect()
}

/// PredicatePushdown moves consumer restrictions through ordinary projections first.
pub struct SharedCteFilters;
impl OptimizerRule for SharedCteFilters {
    fn name(&self) -> &'static str {
        "SharedCteFilters"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        if !contains_cte(&plan) {
            return Ok((plan, false));
        }

        use goose_ir::combine_conjunction;
        use goose_ir::split_conjunction;

        struct Consumer {
            schema: Arc<Schema>,
            predicate: Option<Expr>,
            truncated: bool,
        }
        type UseMap = HashMap<u64, Vec<Consumer>>;

        #[stacksafe::stacksafe]
        fn collect(
            p: &LogicalPlan,
            mut restrictions: Vec<Expr>,
            mut split_truncated: bool,
            mut fallible_above: bool,
            m: &mut UseMap,
        ) {
            #[cfg(test)]
            TEST_CTE_COLLECT_NODES.with(|c| c.set(c.get() + 1));
            visit_direct_subqueries(p, &mut |sub| collect(sub, vec![], false, false, m));
            match p {
                LogicalPlan::CteRef { id, schema } => {
                    m.entry(*id).or_default().push(Consumer {
                        schema: Arc::new(schema.clone()),
                        predicate: combine_conjunction(restrictions),
                        truncated: split_truncated || fallible_above,
                    });
                }
                LogicalPlan::WithCtes { ctes, body } => {
                    collect(body, restrictions, split_truncated, fallible_above, m);
                    for cte in ctes.iter().rev() {
                        collect(&cte.plan, vec![], false, false, m);
                    }
                }
                LogicalPlan::Filter { input, predicate } => {
                    filter_restrictions(
                        input,
                        predicate,
                        &mut restrictions,
                        &mut split_truncated,
                        &mut fallible_above,
                    );
                    collect(input, restrictions, split_truncated, fallible_above, m);
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                } => {
                    let source = input.schema_ref();
                    if !exprs.iter().all(|e| expr_is_infallible(e, Some(&source))) {
                        return collect(
                            input,
                            vec![],
                            split_truncated || !restrictions.is_empty(),
                            true,
                            m,
                        );
                    }
                    let before_len = restrictions.len();
                    let translated = project_restrictions(&restrictions, schema, exprs);
                    let dropped = translated.len() < before_len;
                    collect(
                        input,
                        translated,
                        split_truncated || dropped,
                        fallible_above,
                        m,
                    );
                }
                LogicalPlan::Window {
                    input,
                    window_exprs,
                    ..
                } => {
                    let can_split = !window_exprs.is_empty()
                        && window_exprs.iter().all(|w| !w.partition_by.is_empty());
                    collect(
                        input,
                        vec![],
                        split_truncated || (can_split && !restrictions.is_empty()),
                        fallible_above,
                        m,
                    );
                }
                LogicalPlan::Sort { input, .. }
                | LogicalPlan::Limit { input, .. }
                | LogicalPlan::Aggregate { input, .. }
                | LogicalPlan::Unnest { input, .. } => {
                    collect(
                        input,
                        vec![],
                        split_truncated || !restrictions.is_empty(),
                        fallible_above,
                        m,
                    );
                }
                LogicalPlan::Union { inputs, .. } => {
                    let child_split = split_truncated || !restrictions.is_empty();
                    for c in inputs {
                        collect(c, vec![], child_split, fallible_above, m);
                    }
                }
                _ => {
                    // Preserve `split_truncated` across joins while keeping `main`'s multi-use
                    // CTE pushdown across outer ratio filters/projects above joins (required by
                    // TPC-DS DS04/DS31/DS75 where `SharedCteFilters` already pushes `d_year`
                    // bounds into shared `SUM` CTEs on `main`). All new PR #578 CTE pushdowns
                    // (single-use, materialized, domain union, schema-aware range merge) remain
                    // strictly gated on `producer_infallible`.
                    for c in p.children() {
                        collect(c, vec![], split_truncated, false, m);
                    }
                }
            }
        }
        #[stacksafe::stacksafe]
        fn projected_node_count(mut plan: &LogicalPlan, pred: &Expr, bytes: &mut usize) -> usize {
            // The node limit bounds each path. Every branch and expansion
            // draws from the same byte budget, including nested unions.
            let Some(remaining) = bytes.checked_sub(predicate_bytes(pred)) else {
                return MAX_CTE_PREDICATE_NODES + 1;
            };
            *bytes = remaining;
            use super::bindings::slot;
            use super::bindings::unalias;
            let add_parts = |a: usize, b: usize| {
                if a > 0 && b > 0 {
                    a.saturating_add(1).saturating_add(b)
                } else {
                    a.max(b)
                }
            };
            let mut current = pred.clone();
            let mut kept_above = 0usize;
            let mut max_nodes = expr_node_count(&current);
            if max_nodes > MAX_CTE_PREDICATE_NODES {
                return max_nodes;
            }
            loop {
                match plan {
                    LogicalPlan::WithCtes { body, .. } => plan = body,
                    LogicalPlan::Project {
                        input,
                        exprs,
                        schema,
                    } => {
                        let replacement = |c: &Expr| exprs.get(slot(c, schema)?).map(unalias);
                        let mut pushed = Vec::new();
                        let mut kept = 0usize;
                        for conj in split_conjunction(current.clone()) {
                            let mut budget =
                                super::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
                            if let Some(mapped) = super::predicate_pushdown::substitute_columns(
                                &conj,
                                replacement,
                                &mut budget,
                                bytes,
                            ) {
                                pushed.push(mapped);
                            } else if *bytes == 0 {
                                return MAX_CTE_PREDICATE_NODES + 1;
                            } else {
                                kept = add_parts(kept, expr_node_count(&conj));
                            }
                        }
                        let Some(next) = combine_conjunction(pushed) else {
                            return max_nodes;
                        };
                        kept_above = add_parts(kept_above, kept);
                        max_nodes = max_nodes.max(add_parts(kept_above, expr_node_count(&next)));
                        if max_nodes > MAX_CTE_PREDICATE_NODES {
                            return max_nodes;
                        }
                        current = next;
                        plan = input;
                    }
                    LogicalPlan::Union { inputs, schema } => {
                        if predicate_bytes(&current).saturating_mul(inputs.len()) > *bytes {
                            return MAX_CTE_PREDICATE_NODES + 1;
                        }
                        for branch in inputs {
                            let b_schema = branch.schema_ref();
                            let Some(mapped) = map_columns(&current, |c| {
                                resolved_col_ref(&b_schema, slot(c, schema)?)
                            }) else {
                                continue;
                            };
                            #[cfg(test)]
                            super::predicate_pushdown::TEST_UNION_COPY_BYTES
                                .with(|c| c.set(c.get() + predicate_bytes(&mapped)));
                            let branch_nodes = projected_node_count(branch, &mapped, bytes);
                            max_nodes = max_nodes.max(add_parts(kept_above, branch_nodes));
                            if max_nodes > MAX_CTE_PREDICATE_NODES {
                                return max_nodes;
                            }
                        }
                        return max_nodes;
                    }
                    LogicalPlan::Aggregate {
                        input,
                        group_exprs,
                        grouping_sets,
                        default_groups,
                        schema,
                        ..
                    } if !group_exprs.is_empty() => {
                        let conjuncts = split_conjunction(current.clone());
                        let key_count =
                            goose_ir::plan::agg_key_count(group_exprs.len(), grouping_sets);
                        let (defaults_cleared, live_sets): (bool, Vec<&goose_ir::GroupingSet>) = {
                            let rejects =
                                super::predicate_pushdown::rejected_constants(&conjuncts, schema);
                            let cleared = default_groups.is_empty()
                                || default_groups.iter().all(|row| {
                                    row.iter()
                                        .take(key_count)
                                        .enumerate()
                                        .any(|(i, v)| rejects(i, v))
                                });
                            let sets = if !cleared || grouping_sets.is_empty() {
                                Vec::new()
                            } else {
                                let surviving: Vec<_> = grouping_sets
                                    .iter()
                                    .filter(|set| {
                                        !rejects(
                                            group_exprs.len(),
                                            &goose_ir::ScalarValue::Int64(set.id),
                                        ) && !(0..group_exprs.len()).any(|i| {
                                            !set.keys.contains(&i)
                                                && rejects(
                                                    i,
                                                    &goose_ir::ScalarValue::Null(
                                                        schema.field(i).data_type.clone(),
                                                    ),
                                                )
                                        })
                                    })
                                    .collect();
                                if surviving.is_empty() {
                                    grouping_sets.iter().collect()
                                } else {
                                    surviving
                                }
                            };
                            (cleared, sets)
                        };
                        if !defaults_cleared {
                            return max_nodes;
                        }
                        let replacement = |c: &Expr| {
                            let i = slot(c, schema)?;
                            if !grouping_sets.is_empty()
                                && !live_sets.iter().all(|s| s.keys.contains(&i))
                            {
                                return None;
                            }
                            group_exprs.get(i).map(unalias)
                        };
                        let mut pushed = Vec::new();
                        let mut kept = 0usize;
                        for conj in conjuncts {
                            let mut budget =
                                super::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
                            if let Some(mapped) = super::predicate_pushdown::substitute_columns(
                                &conj,
                                replacement,
                                &mut budget,
                                bytes,
                            ) {
                                pushed.push(mapped);
                            } else if *bytes == 0 {
                                return MAX_CTE_PREDICATE_NODES + 1;
                            } else {
                                kept = add_parts(kept, expr_node_count(&conj));
                            }
                        }
                        let Some(next) = combine_conjunction(pushed) else {
                            return max_nodes;
                        };
                        kept_above = add_parts(kept_above, kept);
                        max_nodes = max_nodes.max(add_parts(kept_above, expr_node_count(&next)));
                        if max_nodes > MAX_CTE_PREDICATE_NODES {
                            return max_nodes;
                        }
                        current = next;
                        plan = input;
                    }
                    LogicalPlan::Join {
                        left, right, kind, ..
                    } => {
                        let plan_schema = plan.schema_ref();
                        let columns = super::predicate_pushdown::JoinColumns::new(
                            left,
                            right,
                            Some((&plan_schema, kind.schema_join_type())),
                        );
                        let conjuncts = split_conjunction(current.clone());
                        let mut retained = kept_above;
                        let mut left_parts = Vec::new();
                        let mut right_parts = Vec::new();
                        for c in conjuncts {
                            match columns.side(&c) {
                                super::predicate_pushdown::JoinSide::Left => left_parts.push(c),
                                super::predicate_pushdown::JoinSide::Right => right_parts.push(c),
                                super::predicate_pushdown::JoinSide::Both => {
                                    retained = add_parts(retained, expr_node_count(&c));
                                    if matches!(
                                        c,
                                        Expr::BinaryExpr {
                                            op: goose_ir::BinaryOp::Or,
                                            ..
                                        }
                                    ) {
                                        if let Some(p) = super::disjunction::side_predicate_by(
                                            &c,
                                            &plan_schema,
                                            |e| {
                                                columns.side(e)
                                                    == super::predicate_pushdown::JoinSide::Left
                                            },
                                        ) {
                                            left_parts.push(p);
                                        }
                                        if let Some(p) = super::disjunction::side_predicate_by(
                                            &c,
                                            &plan_schema,
                                            |e| {
                                                columns.side(e)
                                                    == super::predicate_pushdown::JoinSide::Right
                                            },
                                        ) {
                                            right_parts.push(p);
                                        }
                                    }
                                }
                                super::predicate_pushdown::JoinSide::Neither
                                | super::predicate_pushdown::JoinSide::Unresolved => {
                                    retained = add_parts(retained, expr_node_count(&c));
                                }
                            }
                        }
                        max_nodes = max_nodes.max(retained);
                        if max_nodes > MAX_CTE_PREDICATE_NODES {
                            return max_nodes;
                        }
                        for (child, parts) in
                            [(left.as_ref(), left_parts), (right.as_ref(), right_parts)]
                        {
                            if let Some(sub) = combine_conjunction(parts) {
                                let child_nodes = projected_node_count(child, &sub, bytes);
                                max_nodes = max_nodes.max(add_parts(retained, child_nodes));
                                if max_nodes > MAX_CTE_PREDICATE_NODES {
                                    return max_nodes;
                                }
                            }
                        }
                        return max_nodes;
                    }
                    LogicalPlan::Filter { input, .. }
                    | LogicalPlan::Sort { input, .. }
                    | LogicalPlan::Window { input, .. }
                    | LogicalPlan::Unnest { input, .. } => plan = input,
                    _ => return max_nodes,
                }
            }
        }
        fn restriction(
            plan: &LogicalPlan,
            consumers: Vec<Consumer>,
            scope: &mut HashMap<u64, LogicalProperties>,
            props: &LogicalProperties,
            producer_infallible: bool,
        ) -> Option<Expr> {
            let schema = plan.schema();
            if !producer_infallible
                && !super::predicate_pushdown::schema_has_unique_legacy_keys(&schema)
            {
                return None;
            }
            let mut unique = Vec::new();
            let mut unique_keys = Vec::new();
            let mut sites = Vec::with_capacity(consumers.len());
            let replay = Replay::new(&schema);
            let producer_index = replay.index();
            for site in consumers {
                if (!producer_infallible && site.truncated) || site.schema.len() != schema.len() {
                    return None;
                }
                let agrees = replay.matches(&site.schema);
                count_slot_fields(site.schema.len());
                let consumer_index = SchemaSlotIndex::new(&site.schema);
                let p = super::bindings::map_columns(&site.predicate?, |c| {
                    #[cfg(test)]
                    TEST_CTE_REBOUND_COLUMNS.with(|count| count.set(count.get() + 1));
                    count_slot_fields(1);
                    let i = consumer_index.unique_slot(c)?;
                    if !agrees(i) {
                        return None;
                    }
                    // Rebinding must not enable a new filter below a fallible producer,
                    // except when the consumer carries fresh SSA ColumnIds with identical
                    // name, type, and nullability at the same positional slot.
                    if !producer_infallible {
                        let id = column_id(c)?;
                        count_slot_fields(2);
                        let exact_same_key = producer_index.unique_slot(c) == Some(i)
                            && producer_index.first_by_id(id) == Some(i)
                            && schema.field(i).column_id() == id;
                        let cf = site.schema.field(i);
                        let pf = schema.field(i);
                        let fresh_ssa = cf.column_id().is_bound()
                            && id == cf.column_id()
                            && producer_index.first_by_id(id).is_none()
                            && cf.name == pf.name
                            && cf.data_type == pf.data_type
                            && cf.nullable == pf.nullable;
                        if !exact_same_key && !fresh_ssa {
                            return None;
                        }
                    }
                    count_slot_fields(1);
                    producer_index.resolved_col_ref(i)
                })?;
                // One extra distinct predicate rules out building an OR. Domain
                // union is idempotent, so it can still consume all sites below.
                if unique.len() <= MAX_CTE_DISJUNCTS {
                    let key = ExprKey::with_index(&p, producer_index)?;
                    if !unique_keys.iter().any(|u| {
                        #[cfg(test)]
                        TEST_CTE_DEDUP_COMPARISONS.with(|c| c.set(c.get() + 1));
                        u == &key
                    }) {
                        unique_keys.push(key);
                        unique.push(p.clone());
                    }
                }
                sites.push(p);
            }
            if unique.is_empty() {
                return None;
            }
            if unique.len() <= MAX_CTE_DISJUNCTS {
                unique.sort_by_cached_key(ToString::to_string);
            }
            fn is_implied(
                plan: &LogicalPlan,
                p: &Expr,
                scope: &mut HashMap<u64, LogicalProperties>,
                props: &LogicalProperties,
                index: &SchemaSlotIndex<'_>,
            ) -> bool {
                super::equivalence::enforced(plan, p, scope) != super::equivalence::Enforced::No
                    || ProvenDomain::from_predicate_with_index(p, index).is_some_and(|(i, d)| {
                        props.domain(i).is_some_and(|old| old.is_subset_of(&d))
                    })
            }
            let existing = super::predicate_pushdown::existing_filter_nodes(plan);
            if existing >= MAX_CTE_PREDICATE_NODES {
                return None;
            }
            let mut conditions = vec![];
            let mut condition_keys = std::collections::HashSet::new();
            let mut nodes = existing;
            let mut bytes = MAX_PROJECTED_PREDICATE_BYTES;
            let mut add = |bound: Expr, scope: &mut HashMap<u64, LogicalProperties>| -> bool {
                // The original predicate is a lower bound on projected work.
                // Skip rebinding oversized candidates even if a smaller one could fit.
                let separator = usize::from(nodes != 0);
                if nodes + separator + expr_node_count(&bound) > MAX_CTE_PREDICATE_NODES {
                    return nodes < MAX_CTE_PREDICATE_NODES;
                }
                let mut remaining = bytes;
                let size = projected_node_count(plan, &bound, &mut remaining) + separator;
                if nodes + size <= MAX_CTE_PREDICATE_NODES
                    && !is_implied(plan, &bound, scope, props, producer_index)
                    && ExprKey::with_index(&bound, producer_index)
                        .is_some_and(|k| condition_keys.insert(k))
                {
                    nodes += size;
                    bytes = remaining;
                    conditions.push(bound);
                }
                nodes < MAX_CTE_PREDICATE_NODES
            };
            fn has_prunable_aggregate(plan: &LogicalPlan) -> bool {
                match plan {
                    LogicalPlan::Aggregate {
                        grouping_sets,
                        default_groups,
                        input,
                        ..
                    } => {
                        !grouping_sets.is_empty()
                            || !default_groups.is_empty()
                            || has_prunable_aggregate(input)
                    }
                    LogicalPlan::Filter { input, .. }
                    | LogicalPlan::Project { input, .. }
                    | LogicalPlan::Sort { input, .. }
                    | LogicalPlan::Window { input, .. }
                    | LogicalPlan::Unnest { input, .. }
                    | LogicalPlan::WithCtes { body: input, .. } => has_prunable_aggregate(input),
                    LogicalPlan::Union { inputs, .. } => inputs.iter().any(has_prunable_aggregate),
                    LogicalPlan::Join { left, right, .. } => {
                        has_prunable_aggregate(left) || has_prunable_aggregate(right)
                    }
                    _ => false,
                }
            }
            let finalize_conditions = |mut conditions: Vec<Expr>| -> Option<Expr> {
                // Conjunctions can interact across a prunable Aggregate (for example `gid = 0`
                // pruning a grouping set and unlocking pushdown of a sibling OR through computed
                // projections). Verify the joint post-pushdown node budget once on the combined
                // conjunction when a prunable Aggregate is present.
                if conditions.len() > 1
                    && has_prunable_aggregate(plan)
                    && let Some(combined) = combine_conjunction(conditions.clone())
                {
                    let sep = usize::from(existing != 0);
                    let mut total_bytes = MAX_PROJECTED_PREDICATE_BYTES;
                    if existing + sep + projected_node_count(plan, &combined, &mut total_bytes)
                        > MAX_CTE_PREDICATE_NODES
                    {
                        let mut kept = Vec::with_capacity(conditions.len());
                        for cond in conditions {
                            let mut trial = kept.clone();
                            trial.push(cond.clone());
                            let mut trial_bytes = MAX_PROJECTED_PREDICATE_BYTES;
                            if let Some(expr) = combine_conjunction(trial)
                                && existing
                                    + sep
                                    + projected_node_count(plan, &expr, &mut trial_bytes)
                                    <= MAX_CTE_PREDICATE_NODES
                            {
                                kept.push(cond);
                            }
                        }
                        conditions = kept;
                    }
                }
                combine_conjunction(conditions)
            };
            if unique.len() == 1 {
                for term in split_conjunction(unique.pop().unwrap()) {
                    if !add(term, scope) {
                        break;
                    }
                }
                return finalize_conditions(conditions);
            }
            let common = if producer_infallible {
                const MAX_CTE_DOMAIN_RANGES: usize = 8;
                enum CteDomainAcc {
                    Exact(ProvenDomain),
                    Hull {
                        dt: DataType,
                        bounds: Option<(DomainCut, DomainCut)>,
                        may_be_null: bool,
                        may_be_nan: bool,
                    },
                }
                impl CteDomainAcc {
                    fn from_domain(d: ProvenDomain) -> Self {
                        if d.ranges().len() <= MAX_CTE_DOMAIN_RANGES {
                            Self::Exact(d)
                        } else {
                            let bounds = d
                                .ranges()
                                .first()
                                .zip(d.ranges().last())
                                .map(|(f, l)| (f.start().clone(), l.end().clone()));
                            Self::Hull {
                                dt: d.data_type().clone(),
                                bounds,
                                may_be_null: d.may_be_null(),
                                may_be_nan: d.may_be_nan(),
                            }
                        }
                    }

                    fn merge(&mut self, other: &ProvenDomain) {
                        if let Self::Exact(d) = self
                            && other.ranges().len() <= MAX_CTE_DOMAIN_RANGES
                        {
                            let merged = d.union(other);
                            if merged.ranges().len() <= MAX_CTE_DOMAIN_RANGES {
                                *d = merged;
                                return;
                            }
                            *self = Self::from_domain(merged);
                            return;
                        }
                        if let Self::Exact(d) = self {
                            let bounds = d
                                .ranges()
                                .first()
                                .zip(d.ranges().last())
                                .map(|(f, l)| (f.start().clone(), l.end().clone()));
                            *self = Self::Hull {
                                dt: d.data_type().clone(),
                                bounds,
                                may_be_null: d.may_be_null(),
                                may_be_nan: d.may_be_nan(),
                            };
                        }
                        if let Self::Hull {
                            bounds,
                            may_be_null,
                            may_be_nan,
                            ..
                        } = self
                        {
                            *may_be_null |= other.may_be_null();
                            *may_be_nan |= other.may_be_nan();
                            if let (Some(first), Some(last)) =
                                (other.ranges().first(), other.ranges().last())
                            {
                                match bounds {
                                    Some((lo, hi)) => {
                                        if first.start().cmp_cut(lo).is_lt() {
                                            *lo = first.start().clone();
                                        }
                                        if last.end().cmp_cut(hi).is_gt() {
                                            *hi = last.end().clone();
                                        }
                                    }
                                    None => {
                                        *bounds = Some((first.start().clone(), last.end().clone()));
                                    }
                                }
                            }
                        }
                    }

                    fn finish(self) -> ProvenDomain {
                        match self {
                            Self::Exact(d) => d,
                            Self::Hull {
                                dt,
                                bounds,
                                may_be_null,
                                may_be_nan,
                            } => {
                                let ranges = bounds
                                    .and_then(|(lo, hi)| ValueRange::new(lo, hi))
                                    .into_iter()
                                    .collect();
                                ValueDomain::try_from_parts(
                                    dt.clone(),
                                    ranges,
                                    may_be_null,
                                    may_be_nan,
                                )
                                .map(ProvenDomain::new)
                                .unwrap_or_else(|_| ProvenDomain::all(dt))
                            }
                        }
                    }
                }
                let mut domains = sites.into_iter().map(|site| {
                    let mut site_domains = BTreeMap::<usize, ProvenDomain>::new();
                    for term in split_conjunction(site) {
                        if let Some((i, d)) =
                            ProvenDomain::from_predicate_with_index(&term, producer_index)
                        {
                            let d = widen_domain(d, MAX_CTE_DOMAIN_RANGES);
                            site_domains
                                .entry(i)
                                .and_modify(|old| {
                                    #[cfg(test)]
                                    TEST_CTE_SITE_INTERVALS.with(|c| {
                                        c.set(c.get() + old.ranges().len() + d.ranges().len());
                                    });
                                    *old = widen_domain(old.intersect(&d), MAX_CTE_DOMAIN_RANGES);
                                })
                                .or_insert(d);
                        }
                    }
                    site_domains
                });
                let mut common: BTreeMap<usize, CteDomainAcc> = domains
                    .next()?
                    .into_iter()
                    .map(|(i, d)| (i, CteDomainAcc::from_domain(d)))
                    .collect();
                for site in domains {
                    common.retain(|i, acc| {
                        let Some(other) = site.get(i) else {
                            return false;
                        };
                        acc.merge(other);
                        true
                    });
                }
                common
                    .into_iter()
                    .map(|(i, acc)| (i, acc.finish()))
                    .collect()
            } else {
                BTreeMap::new()
            };
            let mut has_budget = true;
            if unique.len() <= MAX_CTE_DISJUNCTS
                && let Some(or) = unique.into_iter().reduce(Expr::or)
                // A large OR can still supply small per-column predicates. Avoid
                // rebuilding its entire domain just to test the oversized OR.
                && (expr_node_count(&or) > MAX_CTE_PREDICATE_NODES
                    || !is_implied(plan, &or, scope, props, producer_index))
            {
                if expr_node_count(&or) <= MAX_CTE_PREDICATE_NODES {
                    has_budget = add(or.clone(), scope);
                }
                if has_budget {
                    for bound in super::disjunction::column_side_predicates(
                        &or,
                        &schema,
                        producer_infallible,
                        MAX_CTE_PREDICATE_NODES * MAX_CTE_DISJUNCTS,
                    ) {
                        has_budget = add(bound, scope);
                        if !has_budget {
                            break;
                        }
                    }
                }
            }
            for (i, domain) in common {
                if !has_budget {
                    break;
                }
                count_slot_fields(1);
                let Some(col) = producer_index.resolved_col_ref(i) else {
                    continue;
                };
                for bound in super::equivalence::domain_bounds(col, &domain) {
                    has_budget = add(bound, scope);
                    if !has_budget {
                        break;
                    }
                }
            }
            finalize_conditions(conditions)
        }

        struct PushSharedOut {
            plan: Transformed<LogicalPlan>,
            props: LogicalProperties,
            safe: bool,
            uses: UseMap,
        }
        fn merge_uses(dst: &mut UseMap, mut src: UseMap) {
            if src.len() > dst.len() {
                std::mem::swap(dst, &mut src);
            }
            for (id, mut list) in src {
                match dst.entry(id) {
                    std::collections::hash_map::Entry::Vacant(v) => {
                        v.insert(list);
                    }
                    std::collections::hash_map::Entry::Occupied(mut o) => {
                        let existing = o.get_mut();
                        if list.len() > existing.len() {
                            std::mem::swap(existing, &mut list);
                        }
                        existing.append(&mut list);
                    }
                }
            }
        }

        #[stacksafe::stacksafe]
        fn push_shared(
            mut plan: LogicalPlan,
            scope: &mut HashMap<u64, LogicalProperties>,
            mut restrictions: Vec<Expr>,
            mut split_truncated: bool,
            mut fallible_above: bool,
        ) -> Result<PushSharedOut, goose_ir::IrError> {
            let mut sub_uses = UseMap::new();
            visit_direct_subqueries(&plan, &mut |sub| {
                collect(sub, vec![], false, false, &mut sub_uses);
            });

            if let LogicalPlan::CteRef { id, schema } = &plan {
                let props = scope
                    .get(id)
                    .unwrap_or(&LogicalProperties::default())
                    .for_cte_consumer(schema);
                sub_uses.entry(*id).or_default().push(Consumer {
                    schema: props.schema.clone().expect("consumer schema"),
                    predicate: combine_conjunction(restrictions),
                    truncated: split_truncated || fallible_above,
                });
                let safe = props.infallible;
                return Ok(PushSharedOut {
                    plan: Transformed::no(plan),
                    props,
                    safe,
                    uses: sub_uses,
                });
            }

            if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
                let mut undo = Vec::with_capacity(ctes.len());
                let res = (|| -> Result<_, goose_ir::IrError> {
                    let mut changed = false;
                    let mut safe = true;
                    let mut per_cte_uses = Vec::with_capacity(ctes.len());
                    for cte in ctes.iter_mut() {
                        let prev = scope.remove(&cte.id);
                        undo.push((cte.id, prev));
                        let out = push_shared(cte.plan.take(), scope, vec![], false, false)?;
                        cte.plan = out.plan.data;
                        changed |= out.plan.transformed;
                        safe &= out.safe;
                        let mut props = out.props;
                        props.infallible |= out.safe;
                        scope.insert(cte.id, props);
                        per_cte_uses.push(out.uses);
                    }
                    let body_out = push_shared(
                        body.take(),
                        scope,
                        restrictions,
                        split_truncated,
                        fallible_above,
                    )?;
                    **body = body_out.plan.data;
                    changed |= body_out.plan.transformed;
                    let mut uses = body_out.uses;
                    for (cte, cte_uses) in ctes.iter_mut().zip(per_cte_uses).rev() {
                        let producer_props = scope.get(&cte.id).cloned().unwrap_or_default();
                        let producer_infallible = producer_props.infallible;
                        let mut cte_changed = false;
                        if let Some(list) = uses.remove(&cte.id)
                            && ((!cte.materialized && list.len() >= 2) || producer_infallible)
                            && let Some(pred) = restriction(
                                &cte.plan,
                                list,
                                scope,
                                &producer_props,
                                producer_infallible,
                            )
                            && expr_is_infallible(&pred, Some(&cte.plan.schema_ref()))
                        {
                            let mut candidate = cte.plan.clone();
                            if super::predicate_pushdown::push_implied(&mut candidate, pred)?
                                && super::predicate_pushdown::existing_filter_nodes(&candidate)
                                    <= MAX_CTE_PREDICATE_NODES
                            {
                                cte.plan = candidate;
                                changed = true;
                                cte_changed = true;
                            }
                        }
                        if cte_changed {
                            collect(&cte.plan, vec![], false, false, &mut uses);
                        } else {
                            merge_uses(&mut uses, cte_uses);
                        }
                    }
                    let mut body_props = body_out.props;
                    body_props.infallible &= safe;
                    Ok((changed, body_props, safe && body_out.safe, uses))
                })();
                for (id, prev) in undo.into_iter().rev() {
                    match prev {
                        Some(p) => {
                            scope.insert(id, p);
                        }
                        None => {
                            scope.remove(&id);
                        }
                    }
                }
                let (transformed, props, safe, mut uses) = res?;
                merge_uses(&mut uses, sub_uses);
                return Ok(PushSharedOut {
                    plan: Transformed {
                        data: plan,
                        transformed,
                    },
                    props,
                    safe,
                    uses,
                });
            }

            let mut filter_safe = None;
            let (child_restrictions, child_split, child_fallible) = match &plan {
                LogicalPlan::Filter { input, predicate } => {
                    filter_safe = Some(filter_restrictions(
                        input,
                        predicate,
                        &mut restrictions,
                        &mut split_truncated,
                        &mut fallible_above,
                    ));
                    (restrictions, split_truncated, fallible_above)
                }
                LogicalPlan::Project {
                    input,
                    exprs,
                    schema,
                } => {
                    let source = input.schema_ref();
                    if !exprs.iter().all(|e| expr_is_infallible(e, Some(&source))) {
                        (vec![], split_truncated || !restrictions.is_empty(), true)
                    } else {
                        let before_len = restrictions.len();
                        let translated = project_restrictions(&restrictions, schema, exprs);
                        let dropped = translated.len() < before_len;
                        (translated, split_truncated || dropped, fallible_above)
                    }
                }
                LogicalPlan::Window { window_exprs, .. } => {
                    let can_split = !window_exprs.is_empty()
                        && window_exprs.iter().all(|w| !w.partition_by.is_empty());
                    (
                        vec![],
                        split_truncated || (can_split && !restrictions.is_empty()),
                        fallible_above,
                    )
                }
                LogicalPlan::Sort { .. }
                | LogicalPlan::Limit { .. }
                | LogicalPlan::Aggregate { .. }
                | LogicalPlan::Unnest { .. }
                | LogicalPlan::Union { .. } => (
                    vec![],
                    split_truncated || !restrictions.is_empty(),
                    fallible_above,
                ),
                _ => (vec![], split_truncated, false),
            };
            let mut single_restrictions = Some(child_restrictions);
            let mut child_props = Vec::new();
            let mut children_safe = true;
            let mut uses = sub_uses;
            let children = goose_ir::map_plan_children(plan, |child| {
                let r = single_restrictions.take().unwrap_or_default();
                let out = push_shared(child, scope, r, child_split, child_fallible)?;
                child_props.push(out.props);
                children_safe &= out.safe;
                merge_uses(&mut uses, out.uses);
                Ok(out.plan)
            })?;
            let safe = children_safe
                && filter_safe.unwrap_or_else(|| {
                    super::equivalence::node_is_infallible(&children.data, scope)
                });
            let props = super::equivalence::derive_node_props(&children.data, scope, child_props);
            Ok(PushSharedOut {
                plan: children,
                props,
                safe,
                uses,
            })
        }

        let mut root_scope = HashMap::new();
        let next = push_shared(plan, &mut root_scope, vec![], false, false)?;
        Ok((next.plan.data, next.plan.transformed))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::Field;
    use goose_ir::ScalarFunc;
    use goose_ir::ScalarValue;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::scalar_fn;

    use super::*;
    use crate::rules::bindings::TEST_SLOT_FIELDS;
    use crate::test_utils::filter;
    use crate::test_utils::project;
    use crate::test_utils::scan;

    #[test]
    fn site_domains_bound_interval_work_and_keep_late_equalities() {
        const N: usize = 4096;
        let base = scan("t", &["k"]);
        let schema = base.schema();
        let site = |p| {
            filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: schema.clone(),
                },
                p,
            )
        };
        let exclusions = (1..=N as i64)
            .map(|i| col("k").neq(lit(2 * i)))
            .reduce(Expr::and)
            .unwrap();
        let five = col("k").eq(lit(5i64));
        for (predicate, expected) in [
            (exclusions.clone(), goose_ir::is_not_null(col("k"))),
            (exclusions.and(five.clone()), five.clone()),
        ] {
            let plan = LogicalPlan::WithCtes {
                ctes: vec![CteDef {
                    id: 1,
                    materialized: true,
                    plan: base.clone(),
                }],
                body: Box::new(LogicalPlan::Union {
                    inputs: vec![site(predicate), site(five.clone())],
                    schema: schema.clone(),
                }),
            };
            TEST_CTE_SITE_INTERVALS.with(|c| c.set(0));
            let (out, changed) = SharedCteFilters.optimize(plan).unwrap();
            assert!(changed);
            let work = TEST_CTE_SITE_INTERVALS.with(std::cell::Cell::get);
            assert!((N..=10 * N).contains(&work), "{work} input intervals");
            let LogicalPlan::WithCtes { ctes, .. } = &out else {
                panic!()
            };
            let LogicalPlan::Filter { predicate, .. } = &ctes[0].plan else {
                panic!()
            };
            assert_eq!(predicate.to_string(), expected.to_string());
        }
    }

    #[test]
    fn fallible_producers_require_direct_key_and_slot_agreement() {
        let producer = project(
            scan("t", &["k", "s"]),
            vec![
                col("k"),
                goose_ir::cast(col("s"), DataType::Int8).alias("n"),
            ],
        );
        let original = producer.schema();
        let mut renamed = original.clone();
        renamed.fields[0].name = "q".into();
        renamed.fields[0].id = Some(goose_ir::next_column_id());
        let mut swapped = original.clone();
        swapped.fields.swap(0, 1);
        for (schema, key, eligible) in [
            (renamed, col("q"), false),
            (swapped, col("k"), false),
            (
                original.clone(),
                goose_ir::col_with_id(goose_ir::ColumnId(17), None, "k", DataType::Int64),
                false,
            ),
            (original, col("k"), true),
        ] {
            let consumer = filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: schema.clone(),
                },
                key.eq(lit(1i64)),
            );
            let plan = LogicalPlan::WithCtes {
                ctes: vec![CteDef {
                    id: 1,
                    materialized: false,
                    plan: producer.clone(),
                }],
                body: Box::new(LogicalPlan::Union {
                    inputs: vec![consumer.clone(), consumer],
                    schema,
                }),
            };
            TEST_CTE_REBOUND_COLUMNS.with(|c| c.set(0));
            let (out, changed) = SharedCteFilters.optimize(plan.clone()).unwrap();
            assert_eq!(changed, eligible);
            if eligible {
                assert_eq!(TEST_CTE_REBOUND_COLUMNS.with(std::cell::Cell::get), 2);
            } else {
                assert!(TEST_CTE_REBOUND_COLUMNS.with(std::cell::Cell::get) <= 1);
                assert_eq!(out, plan);
            }
        }
    }

    #[test]
    fn swapped_consumer_keys_block_restriction_at_the_first_disagreement() {
        let producer = scan("t", &["k", "n"]);
        let schema = producer.schema().project(&[1, 0]).unwrap();
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: producer,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef { id: 1, schema },
                col("n").eq(lit(1i64)).and(col("k").eq(lit(2i64))),
            )),
        };
        TEST_CTE_REBOUND_COLUMNS.set(0);
        assert_eq!(
            SharedCteFilters.optimize(plan.clone()).unwrap(),
            (plan, false)
        );
        assert_eq!(TEST_CTE_REBOUND_COLUMNS.get(), 1);
    }

    #[test]
    fn consumer_restrictions_follow_replay_positions() {
        let field = |q: &str| {
            Field::new("x", DataType::Int64, false)
                .with_qualifier(q)
                .with_id(goose_ir::next_column_id())
        };
        let source = Schema::new(vec![field("l"), field("r")]);
        let renamed = Schema::new(vec![field("r"), field("l")]);
        let site = |schema: Schema| {
            let r_col = goose_ir::col_ref(
                schema
                    .fields
                    .iter()
                    .find(|f| f.qualifier.as_deref() == Some("r"))
                    .unwrap(),
            );
            filter(LogicalPlan::CteRef { id: 1, schema }, r_col.eq(lit(1i64)))
        };
        let plan = |body| LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: LogicalPlan::Values {
                    schema: source.clone(),
                    rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(99)]],
                },
            }],
            body: Box::new(body),
        };
        // The first producer column already satisfies the renamed consumer.
        let single = plan(site(renamed.clone()));
        assert_eq!(
            SharedCteFilters.optimize(single.clone()).unwrap(),
            (single, false)
        );
        // Equal spellings at two sites constrain different producer columns.
        let body = LogicalPlan::Union {
            inputs: vec![site(renamed.clone()), site(source.clone())],
            schema: source.clone(),
        };
        TEST_CTE_REBOUND_COLUMNS.with(|c| c.set(0));
        let (out, changed) = SharedCteFilters.optimize(plan(body)).unwrap();
        assert!(changed);
        assert_eq!(TEST_CTE_REBOUND_COLUMNS.with(std::cell::Cell::get), 2);
        let LogicalPlan::WithCtes { ctes, .. } = &out else {
            panic!()
        };
        let LogicalPlan::Filter { predicate, .. } = &ctes[0].plan else {
            panic!()
        };
        assert_eq!(
            predicate,
            &goose_ir::col_ref(source.field(0))
                .eq(lit(1i64))
                .or(goose_ir::col_ref(source.field(1)).eq(lit(1i64)))
        );

        let mut incompatible = renamed.clone();
        incompatible.fields[0].data_type = DataType::Int32;
        for invalid in [incompatible, Schema::new(vec![field("r")])] {
            let body = LogicalPlan::Union {
                inputs: vec![site(renamed.clone()), site(invalid)],
                schema: source.clone(),
            };
            let original = plan(body);
            assert_eq!(
                SharedCteFilters.optimize(original.clone()).unwrap(),
                (original, false)
            );
        }
    }

    #[test]
    fn recollects_each_node_of_a_deep_restricted_producer_once() {
        const DEPTH: usize = 4096;
        let leaf = scan("t", &["k"]);
        let schema = leaf.schema();
        let mut producer = leaf.clone();
        for _ in 0..DEPTH {
            producer = LogicalPlan::Union {
                inputs: vec![producer, leaf.clone()],
                schema: schema.clone(),
            };
        }
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: producer,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef { id: 1, schema },
                col("k").eq(lit(5i64)),
            )),
        };
        TEST_CTE_COLLECT_NODES.with(|c| c.set(0));
        let (out, changed) = SharedCteFilters.optimize(plan).unwrap();
        assert!(changed);
        let LogicalPlan::WithCtes { ctes, .. } = &out else {
            panic!()
        };
        // Each union has one new leaf. Each leaf receives a filter.
        assert_eq!(
            TEST_CTE_COLLECT_NODES.with(std::cell::Cell::get),
            DEPTH + 2 * (DEPTH + 1)
        );
        let mut current = &ctes[0].plan;
        while let LogicalPlan::Union { inputs, .. } = current {
            current = &inputs[0];
        }
        assert!(
            matches!(current, LogicalPlan::Filter { predicate, .. } if predicate.to_string() == "(k = 5)")
        );
    }

    #[test]
    fn hundreds_of_consumers_keep_common_bounds_with_bounded_deduplication() {
        let base = scan("t", &["x"]);
        let schema = base.schema();
        let inputs = (0..512i64)
            .map(|i| {
                filter(
                    LogicalPlan::CteRef {
                        id: 1,
                        schema: schema.clone(),
                    },
                    col("x").eq(lit(i)),
                )
            })
            .collect();
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: base,
            }],
            body: Box::new(LogicalPlan::Union { inputs, schema }),
        };
        TEST_CTE_DEDUP_COMPARISONS.with(|c| c.set(0));
        let (out, changed) = SharedCteFilters.optimize(plan).unwrap();
        let comparisons = TEST_CTE_DEDUP_COMPARISONS.with(std::cell::Cell::get);
        assert!(
            changed && (1..=512 * 9).contains(&comparisons),
            "{comparisons} comparisons"
        );
        let LogicalPlan::WithCtes { ctes, .. } = &out else {
            panic!()
        };
        let LogicalPlan::Filter { predicate, .. } = &ctes[0].plan else {
            panic!()
        };
        assert_eq!(predicate.to_string(), "((x >= 0) AND (x <= 511))");
    }

    #[test]
    fn ambiguous_consumer_columns_do_not_restrict_a_producer() {
        let field = goose_ir::Field::new("x", DataType::Int64, false).with_qualifier("q");
        let schema = goose_ir::Schema::new(vec![field.clone(), field]);
        let producer = LogicalPlan::TableScan(goose_ir::TableScanSpec::new("t", schema.clone()));
        let inputs = [1i64, 3]
            .into_iter()
            .map(|n| {
                filter(
                    LogicalPlan::CteRef {
                        id: 1,
                        schema: schema.clone(),
                    },
                    goose_ir::qualified_col("q", "x").eq(lit(n)),
                )
            })
            .collect();
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: producer,
            }],
            body: Box::new(LogicalPlan::Union { inputs, schema }),
        };
        assert_eq!(
            SharedCteFilters.optimize(plan.clone()).unwrap(),
            (plan, false)
        );
    }

    #[test]
    fn materialized_diamonds_push_ranges_to_the_scan_in_one_pass() {
        let base = scan("t", &["id"]);
        let schema = base.schema();
        let reference = |id| LogicalPlan::CteRef {
            id,
            schema: schema.clone(),
        };
        let union = |inputs| LogicalPlan::Union {
            inputs,
            schema: schema.clone(),
        };
        let mut ctes = vec![CteDef {
            id: 0,
            plan: base,
            materialized: true,
        }];
        for id in 1..=4 {
            let prev = reference(id - 1);
            ctes.push(CteDef {
                id,
                materialized: true,
                plan: union(vec![prev.clone(), prev]),
            });
        }
        let site = |lo: i64, hi: i64| {
            filter(
                reference(4),
                Expr::Between {
                    expr: Box::new(col("id")),
                    low: Box::new(lit(lo)),
                    high: Box::new(lit(hi)),
                    negated: false,
                },
            )
        };
        for body in [site(1, 10), union(vec![site(1, 10), site(5, 20)])] {
            let shared = matches!(body, LogicalPlan::Union { .. });
            let plan = LogicalPlan::WithCtes {
                ctes: ctes.clone(),
                body: Box::new(body),
            };
            crate::assert_converges(&plan);
            let (out, changed) = SharedCteFilters.optimize(plan).unwrap();
            assert!(changed);
            let LogicalPlan::WithCtes { ctes, .. } = &out else {
                panic!()
            };
            let LogicalPlan::Filter { input, .. } = &ctes[0].plan else {
                panic!()
            };
            let LogicalPlan::TableScan(s) = &**input else {
                panic!()
            };
            assert!(s.filters.iter().any(|e| matches!(e, Expr::Between { .. })));
            if shared {
                assert!(s.filters.iter().any(|e| e.to_string() == "(id >= 1)"));
                assert!(s.filters.iter().any(|e| e.to_string() == "(id <= 20)"));
            }
            assert_eq!(
                SharedCteFilters.optimize(out.clone()).unwrap(),
                (out, false)
            );
        }
    }

    #[test]
    fn asymmetric_diamonds_bound_consumer_predicates() {
        let base = project(scan("t", &["k"]), vec![lit(" keep ").alias("s")]);
        let schema = base.schema();
        let reference = |id| LogicalPlan::CteRef {
            id,
            schema: schema.clone(),
        };
        let mut ctes = vec![CteDef {
            id: 0,
            materialized: true,
            plan: base,
        }];
        for id in 1..=20 {
            let inputs = [ScalarFunc::Ltrim, ScalarFunc::Rtrim]
                .into_iter()
                .map(|func| {
                    project(
                        reference(id - 1),
                        vec![scalar_fn(func, vec![goose_ir::col_ref(schema.field(0))]).alias("s")],
                    )
                })
                .collect();
            ctes.push(CteDef {
                id,
                materialized: true,
                plan: LogicalPlan::Union {
                    inputs,
                    schema: schema.clone(),
                },
            });
        }
        let plan = LogicalPlan::WithCtes {
            ctes,
            body: Box::new(filter(reference(20), col("s").eq(lit("keep")))),
        };
        let (out, changed) = SharedCteFilters.optimize(plan).unwrap();
        assert!(changed);
        fn check(plan: &LogicalPlan) {
            if let LogicalPlan::Filter { predicate, .. } = plan {
                assert!(expr_node_count(predicate) <= MAX_CTE_PREDICATE_NODES);
            }
            for child in plan.children() {
                check(child);
            }
        }
        check(&out);
    }

    #[test]
    fn total_scan_expressions_allow_repeated_inlining() {
        let text = project(scan("t", &["id"]), vec![lit(" abc ").alias("s")]);
        let trimmed = scalar_fn(ScalarFunc::Trim, vec![col("s")]);
        let expr = scalar_fn(ScalarFunc::Coalesce, vec![trimmed, lit("")]);
        let plan = project(text, vec![expr.alias("v")]);
        let schema = plan.schema();
        let r = LogicalPlan::CteRef {
            id: 1,
            schema: schema.clone(),
        };
        let p = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: false,
                plan,
            }],
            body: Box::new(LogicalPlan::Union {
                inputs: vec![r.clone(), r],
                schema,
            }),
        };
        assert!(!contains_cte(&InlineCte.optimize(p).unwrap().0));
    }

    #[test]
    fn inline_reaches_nested_expression_subqueries() {
        let scan = crate::test_utils::scan("items", &["k"]);
        let body = |input: LogicalPlan| LogicalPlan::Filter {
            input: Box::new(input.clone()),
            predicate: Expr::Exists {
                negated: false,
                subquery: Box::new(LogicalPlan::Filter {
                    input: Box::new(input.clone()),
                    predicate: Expr::InSubquery {
                        comparison: goose_ir::BinaryOp::Eq,
                        negated: false,
                        expr: Box::new(Expr::ScalarSubquery(Box::new(input.clone()))),
                        subquery: Box::new(input),
                    },
                }),
            },
        };
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: false,
                plan: scan.clone(),
            }],
            body: Box::new(body(LogicalPlan::CteRef {
                id: 1,
                schema: scan.schema(),
            })),
        };
        assert_eq!(
            InlineCte.optimize(plan).unwrap(),
            (body(scan.clone()), true)
        );

        // Verify distinct CTE IDs are visited in every relational and expression-subquery slot.
        let cte_ref = |id| LogicalPlan::CteRef {
            id,
            schema: scan.schema(),
        };
        let distinct_plan = LogicalPlan::Filter {
            input: Box::new(cte_ref(10)),
            predicate: Expr::Exists {
                negated: false,
                subquery: Box::new(LogicalPlan::Filter {
                    input: Box::new(cte_ref(11)),
                    predicate: Expr::InSubquery {
                        comparison: goose_ir::BinaryOp::Eq,
                        negated: false,
                        expr: Box::new(Expr::ScalarSubquery(Box::new(cte_ref(12)))),
                        subquery: Box::new(cte_ref(13)),
                    },
                }),
            },
        };
        let mut counts = HashMap::new();
        visit_reachable(&distinct_plan, &mut counts, &mut |_| {});
        for id in [10, 11, 12, 13] {
            assert_eq!(counts.get(&id).copied(), Some(1), "missing CTE id {id}");
        }
    }

    #[test]
    fn statistics_follow_live_cte_dependencies_and_expression_subqueries() {
        let scan = |table| crate::test_utils::scan(table, &["key"]);
        let reference = |id| LogicalPlan::CteRef {
            id,
            schema: scan("used").schema(),
        };
        let plan = LogicalPlan::WithCtes {
            ctes: vec![
                CteDef {
                    materialized: false,
                    id: 1,
                    plan: scan("used"),
                },
                CteDef {
                    materialized: false,
                    id: 2,
                    plan: scan("unused"),
                },
                CteDef {
                    materialized: false,
                    id: 3,
                    plan: reference(1),
                },
            ],
            body: Box::new(LogicalPlan::Filter {
                input: Box::new(scan("body")),
                predicate: Expr::Exists {
                    subquery: Box::new(reference(3)),
                    negated: false,
                },
            }),
        };
        assert_eq!(
            statistics_tables(&plan).into_iter().collect::<Vec<_>>(),
            ["body", "used"]
        );
    }

    #[test]
    fn unnest_join_condition_contributes_cte_dependencies() {
        let schema = goose_ir::Schema::empty();
        let dependency = LogicalPlan::CteRef { id: 1, schema };
        let unnest = LogicalPlan::Unnest {
            input: Box::default(),
            exprs: vec![],
            fields: vec![],
            outer_on: Some(Expr::Exists {
                subquery: Box::new(dependency),
                negated: false,
            }),
        };
        let mut uses = HashMap::new();
        visit_reachable(&unnest, &mut uses, &mut |_| {});
        assert_eq!(uses, HashMap::from([(1, 1)]));
        let sorted = topo_sort_ctes(vec![
            CteDef {
                materialized: false,
                id: 2,
                plan: unnest,
            },
            CteDef {
                materialized: false,
                id: 1,
                plan: LogicalPlan::default(),
            },
        ]);
        assert_eq!(sorted.iter().map(|cte| cte.id).collect::<Vec<_>>(), [1, 2]);
    }

    #[test]
    fn wide_union_bounds_cumulative_predicate_copies() {
        use super::super::predicate_pushdown::TEST_UNION_COPY_BYTES;
        let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
        let branch = LogicalPlan::TableScan(goose_ir::TableScanSpec::new("t", schema.clone()));
        let union = LogicalPlan::Union {
            inputs: vec![branch; 4096],
            schema: schema.clone(),
        };
        let predicate = col("s").eq(lit("a".repeat(1024 * 1024)));
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: union.clone(),
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef { id: 1, schema },
                predicate.clone(),
            )),
        };
        TEST_UNION_COPY_BYTES.set(0);
        let (shared, changed) = SharedCteFilters.optimize(plan).unwrap();
        assert!(!changed);
        let (pushed, _) = crate::PredicatePushdown.optimize(shared).unwrap();
        let LogicalPlan::WithCtes { ctes, .. } = &pushed else {
            panic!()
        };
        assert_eq!(ctes[0].plan, union);
        // Direct pushdown must also retain an executable filter at the union.
        let direct = filter(union, predicate);
        let (pushed, changed) = crate::PredicatePushdown.optimize(direct.clone()).unwrap();
        assert!(!changed);
        assert_eq!(pushed, direct);
        assert!(TEST_UNION_COPY_BYTES.get() <= MAX_PROJECTED_PREDICATE_BYTES);
    }

    #[test]
    fn projected_payload_is_charged_for_each_reference_before_substitution() {
        use super::super::equivalence::Enforced;
        use super::super::predicate_pushdown::TEST_SUBSTITUTED_BYTES;
        let producer = project(
            scan("t", &["k"]),
            vec![lit("x".repeat(1024 * 1024)).alias("s")],
        );
        let schema = producer.schema();
        let s = goose_ir::col_ref(schema.field(0));
        let predicate = Expr::InList {
            expr: Box::new(s.clone()),
            list: vec![s; 126],
            negated: false,
        };
        assert_eq!(expr_node_count(&predicate), MAX_CTE_PREDICATE_NODES);
        TEST_SUBSTITUTED_BYTES.set(0);
        assert_eq!(
            super::super::equivalence::enforced(&producer, &predicate, &mut HashMap::new()),
            Enforced::Exhausted
        );
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: producer.clone(),
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef { id: 1, schema },
                predicate.clone(),
            )),
        };
        let (_, changed) = SharedCteFilters.optimize(plan).unwrap();
        assert!(!changed);
        let direct = filter(producer, predicate);
        let (pushed, changed) = crate::PredicatePushdown.optimize(direct.clone()).unwrap();
        assert!(!changed);
        assert_eq!(pushed, direct);
        assert_eq!(TEST_SUBSTITUTED_BYTES.get(), 0);
    }

    #[test]
    fn wide_cte_consumer_restrictions_stay_within_work_and_node_budgets() {
        const WIDTH: usize = 4096;
        let optimize = |plan| {
            TEST_SLOT_FIELDS.set(0);
            #[cfg(debug_assertions)]
            goose_ir::properties::TEST_SLOT_FIELDS.set(0);
            let result = SharedCteFilters.optimize(plan).unwrap();
            let fields = TEST_SLOT_FIELDS.get();
            #[cfg(debug_assertions)]
            let fields = {
                let ir_fields = goose_ir::properties::TEST_SLOT_FIELDS.get();
                assert!(ir_fields >= WIDTH);
                fields + ir_fields
            };
            // Rebinding is indexed. Remaining scans are limited by the installed filter size.
            assert!(
                (WIDTH..=4 * MAX_CTE_PREDICATE_NODES * WIDTH).contains(&fields),
                "{fields} slot fields"
            );
            result
        };
        let cols: Vec<String> = (0..WIDTH).map(|i| format!("c{i}")).collect();
        let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
        let base = crate::test_utils::scan("wide", &col_refs);
        let schema = base.schema();
        let c1_pred = cols
            .iter()
            .map(|c| col(c).eq(lit(1i64)))
            .reduce(Expr::and)
            .unwrap();
        let c2_pred = cols
            .iter()
            .map(|c| col(c).eq(lit(2i64)))
            .reduce(Expr::and)
            .unwrap();
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: base,
            }],
            body: Box::new(LogicalPlan::Union {
                inputs: vec![
                    filter(
                        LogicalPlan::CteRef {
                            id: 1,
                            schema: schema.clone(),
                        },
                        c1_pred,
                    ),
                    filter(
                        LogicalPlan::CteRef {
                            id: 1,
                            schema: schema.clone(),
                        },
                        c2_pred,
                    ),
                ],
                schema,
            }),
        };
        let (out, changed) = optimize(plan);
        assert!(changed);
        let LogicalPlan::WithCtes { ctes, .. } = &out else {
            panic!("expected WithCtes")
        };
        let LogicalPlan::Filter { predicate, .. } = &ctes[0].plan else {
            panic!("expected pushed filter on wide CTE")
        };
        assert!(expr_node_count(predicate) <= MAX_CTE_PREDICATE_NODES);
        let mut current = out;
        let mut converged = false;
        for _ in 0..8 {
            let (next, changed) = optimize(current);
            let LogicalPlan::WithCtes {
                ctes: next_ctes, ..
            } = &next
            else {
                panic!("expected WithCtes")
            };
            let LogicalPlan::Filter {
                predicate: next_pred,
                ..
            } = &next_ctes[0].plan
            else {
                panic!("expected pushed filter on wide CTE")
            };
            assert!(expr_node_count(next_pred) <= MAX_CTE_PREDICATE_NODES);
            current = next;
            if !changed {
                converged = true;
                break;
            }
        }
        assert!(
            converged,
            "wide CTE filter pushdown did not reach a bounded fixed point"
        );

        // Projected wide CTE producer also respects the cumulative 128-node budget.
        let base = crate::test_utils::scan("wide", &col_refs);
        let base_proj = LogicalPlan::Project {
            schema: base.schema(),
            input: Box::new(base),
            exprs: cols.iter().map(col).collect(),
        };
        let proj_schema = base_proj.schema();
        let proj_c1 = cols
            .iter()
            .map(|c| col(c).eq(lit(1i64)))
            .reduce(Expr::and)
            .unwrap();
        let proj_c2 = cols
            .iter()
            .map(|c| col(c).eq(lit(2i64)))
            .reduce(Expr::and)
            .unwrap();
        let consumer = || LogicalPlan::Project {
            input: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: proj_schema.clone(),
            }),
            exprs: cols.iter().map(col).collect(),
            schema: proj_schema.clone(),
        };
        let mut proj_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: base_proj,
            }],
            body: Box::new(LogicalPlan::Union {
                inputs: vec![filter(consumer(), proj_c1), filter(consumer(), proj_c2)],
                schema: proj_schema,
            }),
        };
        let mut proj_converged = false;
        for _ in 0..8 {
            let (next, changed) = optimize(proj_plan);
            let LogicalPlan::WithCtes {
                ctes: next_ctes, ..
            } = &next
            else {
                panic!("expected WithCtes")
            };
            assert!(
                super::super::predicate_pushdown::existing_filter_nodes(&next_ctes[0].plan)
                    <= MAX_CTE_PREDICATE_NODES
            );
            proj_plan = next;
            if !changed {
                proj_converged = true;
                break;
            }
        }
        assert!(proj_converged);

        // Computed projections expanding node count stay within the 128-node post-substitution
        // budget.
        let comp_cols: Vec<String> = (0..30).map(|i| format!("c{i}")).collect();
        let comp_refs: Vec<&str> = comp_cols.iter().map(String::as_str).collect();
        let comp_proj = project(
            crate::test_utils::scan("comp", &comp_refs),
            comp_cols
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]).alias(format!("x{i}"))
                })
                .collect(),
        );
        let comp_schema = comp_proj.schema();
        let comp_pred = (0..30)
            .map(|i| col(format!("x{i}")).eq(lit(1i64)))
            .reduce(Expr::and)
            .unwrap();
        let mut comp_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: comp_proj,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: comp_schema,
                },
                comp_pred,
            )),
        };
        let mut comp_converged = false;
        for _ in 0..8 {
            let (next, changed) = SharedCteFilters.optimize(comp_plan).unwrap();
            let LogicalPlan::WithCtes {
                ctes: next_ctes, ..
            } = &next
            else {
                panic!("expected WithCtes")
            };
            assert!(
                super::super::predicate_pushdown::existing_filter_nodes(&next_ctes[0].plan)
                    <= MAX_CTE_PREDICATE_NODES
            );
            comp_plan = next;
            if !changed {
                comp_converged = true;
                break;
            }
        }
        assert!(comp_converged);

        // Single oversized OR predicate expanding past 128 nodes (119 -> 179) must not bypass the
        // 128-node CTE cap under PredicatePushdown's 256-node substitution limit.
        let comp_or_proj = project(
            crate::test_utils::scan("comp_or", &comp_refs),
            comp_cols
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]).alias(format!("x{i}"))
                })
                .collect(),
        );
        let comp_or_schema = comp_or_proj.schema();
        let comp_or_pred = (0..30)
            .map(|i| col(format!("x{i}")).eq(lit(1i64)))
            .reduce(Expr::or)
            .unwrap();
        let comp_or_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: comp_or_proj,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: comp_or_schema,
                },
                comp_or_pred,
            )),
        };
        let comp_or_opt = crate::Optimizer::new().optimize(comp_or_plan).unwrap();
        let LogicalPlan::WithCtes { ctes: or_ctes, .. } = &comp_or_opt else {
            panic!("expected WithCtes")
        };
        assert!(
            super::super::predicate_pushdown::existing_filter_nodes(&or_ctes[0].plan)
                <= MAX_CTE_PREDICATE_NODES
        );

        // Grouped Aggregate wrapping the 30-column COALESCE projection also respects the 128-node
        // post-substitution CTE budget.
        let agg_proj = project(
            crate::test_utils::scan("comp_agg", &comp_refs),
            comp_cols
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]).alias(format!("x{i}"))
                })
                .collect(),
        );
        let agg_schema = agg_proj.schema();
        let agg_cte = LogicalPlan::Aggregate {
            input: Box::new(agg_proj),
            group_exprs: (0..30).map(|i| col(format!("x{i}"))).collect(),
            grouping_sets: vec![],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema: agg_schema.clone(),
        };
        let agg_or_pred = (0..30)
            .map(|i| col(format!("x{i}")).eq(lit(1i64)))
            .reduce(Expr::or)
            .unwrap();
        let agg_or_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: agg_cte,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: agg_schema,
                },
                agg_or_pred,
            )),
        };
        let agg_or_opt = crate::Optimizer::new().optimize(agg_or_plan).unwrap();
        let LogicalPlan::WithCtes { ctes: agg_ctes, .. } = &agg_or_opt else {
            panic!("expected WithCtes")
        };
        assert!(
            super::super::predicate_pushdown::existing_filter_nodes(&agg_ctes[0].plan)
                <= MAX_CTE_PREDICATE_NODES
        );

        // Invariant grouping-set Aggregate over COALESCE Project must not bypass the
        // post-substitution CTE budget.
        let exp_proj = project(
            crate::test_utils::scan("comp_exp", &comp_refs),
            comp_cols
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]).alias(format!("x{i}"))
                })
                .collect(),
        );
        let mut exp_fields = exp_proj.schema().fields;
        exp_fields.push(goose_ir::Field::new(
            "gid",
            goose_ir::DataType::Int64,
            false,
        ));
        let exp_schema = goose_ir::Schema::new(exp_fields);
        let all_keys: Vec<usize> = (0..30).collect();
        let exp_cte = LogicalPlan::Aggregate {
            input: Box::new(exp_proj),
            group_exprs: (0..30).map(|i| col(format!("x{i}"))).collect(),
            grouping_sets: vec![
                goose_ir::GroupingSet {
                    id: 0,
                    keys: all_keys.clone(),
                },
                goose_ir::GroupingSet {
                    id: 1,
                    keys: all_keys,
                },
            ],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema: exp_schema.clone(),
        };
        let exp_or_pred = (0..30)
            .map(|i| col(format!("x{i}")).eq(lit(1i64)))
            .reduce(Expr::or)
            .unwrap();
        let exp_or_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: exp_cte,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: exp_schema,
                },
                exp_or_pred,
            )),
        };
        let exp_or_opt = crate::Optimizer::new().optimize(exp_or_plan).unwrap();
        let LogicalPlan::WithCtes { ctes: exp_ctes, .. } = &exp_or_opt else {
            panic!("expected WithCtes")
        };
        assert!(
            super::super::predicate_pushdown::existing_filter_nodes(&exp_ctes[0].plan)
                <= MAX_CTE_PREDICATE_NODES
        );

        // Join over COALESCE Project also enforces the post-substitution CTE budget.
        let join_proj = project(
            crate::test_utils::scan("comp_jl", &comp_refs),
            comp_cols
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]).alias(format!("x{i}"))
                })
                .collect(),
        );
        let join_rhs = crate::test_utils::scan("comp_jr", &["rk"]);
        let join_schema = join_proj.schema().merge(&join_rhs.schema());
        let join_cte = LogicalPlan::Join {
            left: Box::new(join_proj),
            right: Box::new(join_rhs),
            kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
            condition: Some(col("x0").eq(col("rk"))),
            schema: join_schema.clone(),
        };
        let join_or_pred = (0..30)
            .map(|i| col(format!("x{i}")).eq(lit(1i64)))
            .reduce(Expr::or)
            .unwrap();
        let join_or_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: join_cte,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: join_schema,
                },
                join_or_pred,
            )),
        };
        let join_or_opt = crate::Optimizer::new().optimize(join_or_plan).unwrap();
        let LogicalPlan::WithCtes {
            ctes: join_ctes, ..
        } = &join_or_opt
        else {
            panic!("expected WithCtes")
        };
        assert!(
            super::super::predicate_pushdown::existing_filter_nodes(&join_ctes[0].plan)
                <= MAX_CTE_PREDICATE_NODES
        );

        // Mixed-side OR over Join charges both the retained OR above the join and the pushed
        // side predicates, and oversized multi-thousand-arm ORs short-circuit immediately.
        let mixed_l_cols: Vec<String> = (0..12).map(|i| format!("l{i}")).collect();
        let mixed_r_cols: Vec<String> = (0..12).map(|i| format!("r{i}")).collect();
        let mixed_l_refs: Vec<&str> = mixed_l_cols.iter().map(String::as_str).collect();
        let mixed_r_refs: Vec<&str> = mixed_r_cols.iter().map(String::as_str).collect();
        let mixed_l = crate::test_utils::scan("ml", &mixed_l_refs);
        let mixed_r = crate::test_utils::scan("mr", &mixed_r_refs);
        let mixed_schema = mixed_l.schema().merge(&mixed_r.schema());
        let mixed_cte = LogicalPlan::Join {
            left: Box::new(mixed_l),
            right: Box::new(mixed_r),
            kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
            condition: Some(col("l0").eq(col("r0"))),
            schema: mixed_schema.clone(),
        };
        let mixed_or = (0..12)
            .map(|i| {
                col(format!("l{i}"))
                    .eq(lit(1i64))
                    .and(col(format!("r{i}")).eq(lit(1i64)))
            })
            .reduce(Expr::or)
            .unwrap();
        let mixed_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: mixed_cte.clone(),
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: mixed_schema.clone(),
                },
                mixed_or,
            )),
        };
        let mixed_opt = crate::Optimizer::new().optimize(mixed_plan).unwrap();
        let LogicalPlan::WithCtes {
            ctes: mixed_ctes, ..
        } = &mixed_opt
        else {
            panic!("expected WithCtes")
        };
        assert!(
            super::super::predicate_pushdown::existing_filter_nodes(&mixed_ctes[0].plan)
                <= MAX_CTE_PREDICATE_NODES
        );

        // Oversized 2,000-arm mixed-side OR short-circuits immediately in O(1) without quadratic
        // side-predicate deduplication.
        let huge_or = (0..2000_i64)
            .map(|i| col("l0").eq(lit(i)).and(col("r0").eq(lit(i))))
            .reduce(Expr::or)
            .unwrap();
        let huge_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: mixed_cte,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: mixed_schema,
                },
                huge_or,
            )),
        };
        let (huge_out, _) = SharedCteFilters.optimize(huge_plan).unwrap();
        let LogicalPlan::WithCtes {
            ctes: huge_ctes, ..
        } = &huge_out
        else {
            panic!("expected WithCtes")
        };
        assert!(
            super::super::predicate_pushdown::existing_filter_nodes(&huge_ctes[0].plan)
                <= MAX_CTE_PREDICATE_NODES
        );

        // Prunable grouping sets `[0: [0..30], 1: []]` over COALESCE Project enforces the
        // 128-node cap even after `gid = 0` prunes the second grouping set.
        let prune_proj = project(
            crate::test_utils::scan("comp_prune", &comp_refs),
            comp_cols
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    scalar_fn(ScalarFunc::Coalesce, vec![col(c), lit(0i64)]).alias(format!("x{i}"))
                })
                .collect(),
        );
        let mut prune_fields: Vec<_> = prune_proj
            .schema()
            .fields
            .iter()
            .map(|f| goose_ir::Field::new(f.name.clone(), f.data_type.clone(), true))
            .collect();
        prune_fields.push(goose_ir::Field::new(
            "gid",
            goose_ir::DataType::Int64,
            false,
        ));
        let prune_schema = goose_ir::Schema::new(prune_fields);
        let prune_group_exprs: Vec<Expr> = (0..30).map(|i| col(format!("x{i}"))).collect();
        let prune_sets = vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: (0..30).collect(),
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![],
            },
        ];
        assert!(
            goose_ir::plan::validate_grouping_sets(&prune_sets, &prune_group_exprs, &prune_schema)
                .is_ok()
        );
        let prune_cte = LogicalPlan::Aggregate {
            input: Box::new(prune_proj.clone()),
            group_exprs: prune_group_exprs.clone(),
            grouping_sets: prune_sets.clone(),
            aggr_exprs: vec![],
            default_groups: vec![],
            schema: prune_schema.clone(),
        };
        let prune_or = (0..30)
            .map(|i| col(format!("x{i}")).eq(lit(1i64)))
            .reduce(Expr::or)
            .unwrap();
        let prune_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: prune_cte,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: prune_schema.clone(),
                },
                col("gid").eq(lit(0i64)).and(prune_or),
            )),
        };
        let prune_opt = crate::Optimizer::new().optimize(prune_plan).unwrap();
        let LogicalPlan::WithCtes {
            ctes: prune_ctes, ..
        } = &prune_opt
        else {
            panic!("expected WithCtes")
        };
        let prune_nodes =
            super::super::predicate_pushdown::existing_filter_nodes(&prune_ctes[0].plan);
        assert!(
            prune_nodes <= MAX_CTE_PREDICATE_NODES,
            "prune_nodes={prune_nodes} > {MAX_CTE_PREDICATE_NODES}, plan:\n{}",
            prune_ctes[0].plan.display_tree()
        );

        // Positive check: small predicate (`gid = 0 AND x0 = 1`) genuinely prunes the
        // dead grouping set (2 -> 1) and pushes the surviving filter into Aggregate's child.
        let small_prune_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: LogicalPlan::Aggregate {
                    input: Box::new(prune_proj),
                    group_exprs: prune_group_exprs,
                    grouping_sets: prune_sets,
                    aggr_exprs: vec![],
                    default_groups: vec![],
                    schema: prune_schema.clone(),
                },
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: prune_schema,
                },
                col("gid").eq(lit(0i64)).and(col("x0").eq(lit(1i64))),
            )),
        });
        let small_prune_opt = crate::Optimizer::new().optimize(small_prune_plan).unwrap();
        let LogicalPlan::WithCtes {
            ctes: small_ctes, ..
        } = &small_prune_opt
        else {
            panic!("expected WithCtes")
        };
        let small_str = format!("{}", small_ctes[0].plan);
        assert!(
            !small_str.contains("(1: [])") && small_str.contains("groupingSets=[(0: ["),
            "pruning should drop dead grouping set (2 -> 1): {small_str}"
        );
        assert!(
            small_str.contains("filters=[(COALESCE(c0, 0) = 1)]"),
            "surviving predicate should push below grouping-set Aggregate into scan: {small_str}"
        );

        // Nested WithCtes inside a materialized CTE enforces the 128-node budget through body.
        let nested_scan = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
            "nested_t",
            goose_ir::Schema::new(
                (0..30)
                    .map(|i| goose_ir::Field::new(format!("s{i}"), goose_ir::DataType::Utf8, true))
                    .collect(),
            ),
        ));
        let nested_scan_schema = nested_scan.schema();
        let nested_proj = project(
            LogicalPlan::CteRef {
                id: 2,
                schema: nested_scan_schema,
            },
            (0..30)
                .map(|i| {
                    goose_ir::try_cast(col(format!("s{i}")), goose_ir::DataType::Int64)
                        .alias(format!("x{i}"))
                })
                .collect(),
        );
        let nested_schema = nested_proj.schema();
        let nested_or = (0..30)
            .map(|i| col(format!("x{i}")).eq(lit(1i64)))
            .reduce(Expr::or)
            .unwrap();
        let nested_cte_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: LogicalPlan::WithCtes {
                    ctes: vec![CteDef {
                        id: 2,
                        materialized: true,
                        plan: nested_scan,
                    }],
                    body: Box::new(nested_proj),
                },
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: nested_schema,
                },
                nested_or,
            )),
        };
        let (nested_shared, _) = SharedCteFilters.optimize(nested_cte_plan.clone()).unwrap();
        let LogicalPlan::WithCtes {
            ctes: shared_ctes, ..
        } = &nested_shared
        else {
            panic!("expected WithCtes")
        };
        let LogicalPlan::WithCtes {
            body: shared_body, ..
        } = &shared_ctes[0].plan
        else {
            panic!("expected nested WithCtes: {}", shared_ctes[0].plan)
        };
        assert_eq!(
            super::super::predicate_pushdown::existing_filter_nodes(shared_body),
            0,
            "119->149 node expansion through nested WithCtes.body must be rejected"
        );
        let nested_opt = crate::Optimizer::new().optimize(nested_cte_plan).unwrap();
        let LogicalPlan::WithCtes {
            ctes: nested_ctes, ..
        } = &nested_opt
        else {
            panic!("expected WithCtes")
        };
        let LogicalPlan::WithCtes {
            body: inner_body, ..
        } = &nested_ctes[0].plan
        else {
            panic!("expected nested WithCtes: {}", nested_ctes[0].plan)
        };
        assert!(
            super::super::predicate_pushdown::existing_filter_nodes(inner_body)
                <= MAX_CTE_PREDICATE_NODES
        );
        assert!(
            super::super::predicate_pushdown::existing_filter_nodes(&nested_ctes[0].plan)
                <= MAX_CTE_PREDICATE_NODES
        );

        // Shared CTE over an inner join converges without duplicating ON/residual predicates.
        let jl = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
            "jl",
            goose_ir::Schema::new(vec![
                goose_ir::Field::new("a", goose_ir::DataType::Int64, true).with_qualifier("jl"),
                goose_ir::Field::new("x", goose_ir::DataType::Int64, true).with_qualifier("jl"),
            ]),
        ));
        let jr = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
            "jr",
            goose_ir::Schema::new(vec![
                goose_ir::Field::new("b", goose_ir::DataType::Int64, true).with_qualifier("jr"),
                goose_ir::Field::new("y", goose_ir::DataType::Int64, true).with_qualifier("jr"),
            ]),
        ));
        let j_plan = crate::test_utils::inner_join(
            jl,
            jr,
            vec![(
                goose_ir::qualified_col("jl", "a"),
                goose_ir::qualified_col("jr", "b"),
            )],
        );
        let j_schema = j_plan.schema();
        let j_cte_plan = goose_ir::test_support::bind_test_plan(LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: j_plan,
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: j_schema,
                },
                col("x").lt(col("y")).and(col("a").eq(col("b"))),
            )),
        });
        crate::assert_converges(&j_cte_plan);
        let j_opt = crate::Optimizer::new().optimize(j_cte_plan).unwrap();
        let LogicalPlan::WithCtes { ctes: j_ctes, .. } = &j_opt else {
            panic!("expected WithCtes")
        };
        let LogicalPlan::Join {
            left: j_left,
            right: j_right,
            condition: join_condition,
            ..
        } = &j_ctes[0].plan
        else {
            panic!("expected Join: {}", j_ctes[0].plan)
        };
        let (on, join_filter) = super::super::bindings::split_join_condition_infallible(
            join_condition.as_ref(),
            &j_left.schema_ref(),
            &j_right.schema_ref(),
        );
        assert_eq!(on.len(), 1, "must not duplicate existing equijoin key");
        let filt_conj = join_filter
            .as_ref()
            .map(|f| goose_ir::split_conjunction(f.clone()).len())
            .unwrap_or(0);
        assert_eq!(filt_conj, 1, "must not duplicate promoted join residual");
        assert!(
            super::super::predicate_pushdown::existing_filter_nodes(&j_ctes[0].plan)
                <= MAX_CTE_PREDICATE_NODES
        );

        // UNION ALL CTE producer enforces the cumulative 128-node cap independently per branch.
        let u_left = crate::test_utils::scan("u_left", &col_refs);
        let u_right = crate::test_utils::scan("u_right", &col_refs);
        let u_schema = u_left.schema();
        let u_pred = cols
            .iter()
            .map(|c| col(c).eq(lit(1i64)))
            .reduce(Expr::and)
            .unwrap();
        let mut union_plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 1,
                materialized: true,
                plan: LogicalPlan::Union {
                    inputs: vec![u_left, u_right],
                    schema: u_schema.clone(),
                },
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: u_schema,
                },
                u_pred,
            )),
        };
        let mut union_converged = false;
        for _ in 0..8 {
            let (next, changed) = SharedCteFilters.optimize(union_plan).unwrap();
            let LogicalPlan::WithCtes {
                ctes: next_ctes, ..
            } = &next
            else {
                panic!("expected WithCtes")
            };
            assert!(
                super::super::predicate_pushdown::existing_filter_nodes(&next_ctes[0].plan)
                    <= MAX_CTE_PREDICATE_NODES
            );
            union_plan = next;
            if !changed {
                union_converged = true;
                break;
            }
        }
        assert!(union_converged);
    }
}
