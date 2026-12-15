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

//! Propagate literal comparisons, ranges and membership tests within an inner-join region.
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::combine_conjunction;
use goose_ir::domain::DomainCut;
use goose_ir::domain::ProvenDomain;
use goose_ir::domain::ValueDomain;
use goose_ir::domain::ValueRange;
use goose_ir::lit;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::MAX_DOMAIN_RANGES;
use goose_ir::properties::cte_replay_slots;
use goose_ir::properties::expression_constant;
pub(super) use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::properties::widen_domain;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;

use super::bindings::ExprKey;
use super::bindings::column_key;
use super::bindings::map_columns;
use super::bindings::positional_key;
use super::bindings::resolved_col_ref;
use super::bindings::same_physical_expr;
use super::bindings::slot;
use super::bindings::unalias;
use super::predicate_pushdown::MAX_PROJECTED_PREDICATE_BYTES;
use super::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
use super::predicate_pushdown::branch_column;
use super::predicate_pushdown::normalize_predicate;
use super::predicate_pushdown::offset;
use super::predicate_pushdown::predicate_bytes;
use super::predicate_pushdown::substitute_columns;
use crate::OptimizerRule;

#[cfg(test)]
std::thread_local! {
    pub(super) static TEST_CROSS_INVALIDATE_STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static TEST_SAFETY_FALLBACK_NODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_WIDEN_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_IMPLIES_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_ENFORCED_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_ENFORCED_BRANCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_ENFORCED_COPY_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_FILTER_ACC_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_UNION_BRANCH_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_KNOWN_INTERVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_KEY_INTERVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_DIRECT_CONST_INTERVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub struct EquivalencePropagation;

// Keep narrow gaps for propagation without growing a list of disjoint
// intervals for each exclusion. Exact point exclusions are tracked separately.
const MAX_PROP_DOMAIN_RANGES: usize = 16;

fn compact(d: ProvenDomain) -> ProvenDomain {
    widen_domain(d, MAX_PROP_DOMAIN_RANGES)
}

fn tighten_known(old: &mut ProvenDomain, d: &ProvenDomain) {
    #[cfg(test)]
    TEST_KNOWN_INTERVALS.with(|c| c.set(c.get() + old.ranges().len() + d.ranges().len()));
    *old = compact(old.intersect(d));
}

fn resolved_slot(e: &Expr, schema: &Schema) -> Option<usize> {
    let i = slot(e, schema)?;
    let f = schema.fields.get(i)?;
    resolved_col_ref(schema, i)?;
    (f.key() == column_key(e)?).then_some(i)
}

fn bound(e: &Expr, s: &goose_ir::Schema) -> Option<Expr> {
    map_columns(e, |c| resolved_col_ref(s, resolved_slot(c, s)?))
}

fn child_slot_in_root(child_schema: &Schema, i: usize, root: &Schema) -> Option<(usize, Expr)> {
    let field = child_schema.fields.get(i)?;
    let col = if field.id.is_some() {
        goose_ir::col_ref(field)
    } else {
        goose_ir::col_typed(
            field.qualifier.clone(),
            &field.name,
            field.data_type.clone(),
        )
    };
    let output = resolved_slot(&col, root)?;
    Some((output, resolved_col_ref(root, output)?))
}

fn bound_in_root(e: &Expr, child_schema: &Schema, root: &Schema) -> Option<Expr> {
    map_columns(e, |c| {
        let i = resolved_slot(c, child_schema)?;
        Some(child_slot_in_root(child_schema, i, root)?.1)
    })
}
fn literal(e: &Expr) -> bool {
    matches!(e, Expr::Literal(_))
}
fn constrained_column(e: &Expr, schema: &Schema) -> Option<usize> {
    let key = |e| resolved_slot(e, schema);
    match e {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() && literal(right) => key(left),
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() && literal(left) => key(right),
        Expr::Between {
            expr, low, high, ..
        } if literal(low) && literal(high) => key(expr),
        Expr::InList { expr, list, .. } if list.iter().all(literal) => key(expr),
        Expr::IsNotNull(e) => key(e),
        _ => None,
    }
}

pub(super) fn domain_to_predicates(schema: &Schema, i: usize, domain: &ProvenDomain) -> Vec<Expr> {
    let Some(col) = resolved_col_ref(schema, i) else {
        return vec![];
    };
    domain_bounds(col, domain)
}

pub(super) fn domain_bounds(col: Expr, domain: &ProvenDomain) -> Vec<Expr> {
    let dt = &col.get_type();
    if !is_substitutable_eq_type(dt)
        || domain.data_type() != dt
        || domain.may_be_null()
        || domain.is_empty()
    {
        return vec![];
    }
    if let Some(v) = domain.singleton_literal() {
        return vec![col.eq(lit(v))];
    }
    let ranges = domain.ranges();
    if ranges.len() <= 8 && ranges.iter().all(|r| r.exact_point().is_some()) {
        return vec![Expr::InList {
            expr: Box::new(col),
            list: ranges
                .iter()
                .filter_map(|r| r.exact_point().cloned().map(lit))
                .collect(),
            negated: false,
        }];
    }
    let mut out = vec![];
    let all = ProvenDomain::all(dt.clone());
    if let (Some(first), Some(last), Some(full)) =
        (ranges.first(), ranges.last(), all.ranges().first())
    {
        if first.start() != full.start()
            && let DomainCut::Before(v) = first.start()
        {
            out.push(col.clone().gte(lit(v.clone())));
        }
        if last.end() != full.end() {
            match last.end() {
                DomainCut::After(v) => out.push(col.clone().lte(lit(v.clone()))),
                DomainCut::Before(v) => out.push(col.clone().lt(lit(v.clone()))),
                _ => {}
            }
        }
    }
    if out.is_empty() {
        out.push(goose_ir::is_not_null(col));
    }
    out
}

fn restrictions(
    props: &LogicalProperties,
    prop_slot: usize,
    schema: &Schema,
    out_slot: usize,
) -> Vec<Expr> {
    let field = schema.field(out_slot);
    if !is_substitutable_eq_type(&field.data_type) {
        return vec![];
    }
    if let Some(d) = props.domain(prop_slot) {
        let values = if d.may_be_null() {
            // Matching a comparison excludes NULL on either side.
            d.intersect(&ProvenDomain::null_only(field.data_type.clone()).complement())
        } else {
            d.clone()
        };
        let mut out = domain_to_predicates(schema, out_slot, &values);
        out.retain(|p| !matches!(p, Expr::IsNotNull(_)));
        return out;
    }
    if let Some(v) = props.constants.get(&prop_slot)
        && let Some(col) = resolved_col_ref(schema, out_slot)
    {
        return vec![col.eq(lit(v.clone()))];
    }
    vec![]
}

fn transfer(p: &Expr, edge: BinaryOp, schema: &Schema, source: usize, dest: usize) -> Option<Expr> {
    use BinaryOp::*;
    let (from, to) = (schema.field(source), schema.field(dest));
    let target = resolved_col_ref(schema, dest)?;
    if edge == Eq {
        let pred = rename_constraint(p.clone(), &target);
        if from.data_type == to.data_type {
            return Some(pred);
        }
        // Only an explicit widening edge can connect different integer types.
        return goose_ir::transform_expr_up_opt(pred, &mut |e| match e {
            Expr::Literal(ref v) if v.data_type() == from.data_type => Some(Transformed::yes(lit(
                ScalarValue::from_integer(v.as_integer()?, &to.data_type).ok()?,
            ))),
            Expr::Literal(_) => None,
            _ => Some(Transformed::no(e)),
        })
        .map(|r| r.data);
    }
    if let Expr::Between {
        low,
        high,
        negated: false,
        ..
    } = p
    {
        let c = resolved_col_ref(schema, source)?;
        let endpoint = if matches!(edge, Lt | LtEq) {
            c.lte(*high.clone())
        } else {
            c.gte(*low.clone())
        };
        return transfer(&endpoint, edge, schema, source, dest);
    }
    let Expr::BinaryExpr {
        left, op, right, ..
    } = p
    else {
        return None;
    };
    let (op, value) = if literal(right) {
        (*op, right)
    } else {
        (op.flip_comparison()?, left)
    };
    if value.get_type() != from.data_type || from.data_type != to.data_type {
        return None;
    }
    let op = match (edge, op) {
        (_, Eq) => edge,
        (LtEq, LtEq) => LtEq,
        (GtEq, GtEq) => GtEq,
        (Lt | LtEq, Lt | LtEq) => Lt,
        (Gt | GtEq, Gt | GtEq) => Gt,
        _ => return None,
    };
    Some(goose_ir::binary(target, op, *value.clone()))
}

type Scope = HashMap<u64, LogicalProperties>;

/// Only infallible producers are present. A read must also be safe to project.
pub(super) type SafeCtes = HashMap<u64, Arc<Schema>>;

fn safe_replay(producer: &Schema, consumer: &Schema) -> bool {
    producer == consumer
        || cte_replay_slots(producer, consumer)
            .iter()
            .all(Option::is_some)
}

type ScopeLog = HashMap<u64, Vec<(usize, Option<Rc<LogicalProperties>>)>>;

#[derive(Default)]
struct ScopeLayer {
    parent: Option<Rc<ScopeLayer>>,
    map: Rc<std::cell::RefCell<ScopeLog>>,
    limit: usize,
    def_count: usize,
}

impl ScopeLayer {
    fn matches_ctes(&self, ctes: &[goose_ir::CteDef]) -> bool {
        if self.def_count != ctes.len() {
            return false;
        }
        let map = self.map.borrow();
        ctes.iter().all(|d| {
            map.get(&d.id).is_some_and(|entries| {
                entries
                    .iter()
                    .rev()
                    .find(|(step, _)| *step < self.limit)
                    .is_some_and(|(_, val)| val.is_some())
            })
        })
    }

    fn apply_to(
        &self,
        active: Option<&ScopeLayer>,
        scope: &mut Scope,
        undo: &mut Vec<(u64, Option<LogicalProperties>)>,
    ) {
        let mut chain = Vec::new();
        let mut cur = Some(self);
        while let Some(layer) = cur {
            if active.is_some_and(|a| std::ptr::eq(layer, a)) {
                break;
            }
            chain.push(layer);
            cur = layer.parent.as_deref();
        }
        for layer in chain.into_iter().rev() {
            for (&id, entries) in layer.map.borrow().iter() {
                if let Some((_, val)) = entries.iter().rev().find(|(step, _)| *step < layer.limit) {
                    let prev = match val {
                        Some(props) => scope.insert(id, (**props).clone()),
                        None => scope.remove(&id),
                    };
                    undo.push((id, prev));
                }
            }
        }
    }
}

#[derive(Clone, Default)]
struct VariantFacts {
    lit_shift: isize,
    col_shift: isize,
    eq_literals: Vec<(isize, Expr)>,
    eq_cols: Vec<(isize, isize)>,
}

impl VariantFacts {
    fn is_empty(&self) -> bool {
        self.eq_literals.is_empty() && self.eq_cols.is_empty()
    }

    fn push_lit(&mut self, slot: usize, lit_expr: Expr) {
        let key = slot as isize - self.lit_shift;
        if !self
            .eq_literals
            .iter()
            .any(|(s, e)| *s == key && same_physical_expr(e, &lit_expr))
        {
            self.eq_literals.push((key, lit_expr));
        }
    }

    fn push_pair(&mut self, a: usize, b: usize) {
        if a == b {
            return;
        }
        let (a, b) = if a < b { (a, b) } else { (b, a) };
        let pair = (a as isize - self.col_shift, b as isize - self.col_shift);
        if !self.eq_cols.contains(&pair) {
            self.eq_cols.push(pair);
        }
    }

    fn record_predicate(&mut self, pred: &Expr, schema: &Schema) {
        for c in split_conjunction(pred.clone()) {
            if !super::predicate_pushdown::expr_is_total_for_filter(&c, schema) {
                break;
            }
            let Some(bound_c) = bound(&c, schema) else {
                continue;
            };
            let Expr::BinaryExpr {
                left,
                op: BinaryOp::Eq,
                right,
                ..
            } = &bound_c
            else {
                continue;
            };
            if left.get_type() != DataType::Variant || right.get_type() != DataType::Variant {
                continue;
            }
            if literal(right)
                && let Some(s) = resolved_slot(left, schema)
            {
                self.push_lit(s, (**right).clone());
            } else if literal(left)
                && let Some(s) = resolved_slot(right, schema)
            {
                self.push_lit(s, (**left).clone());
            } else if let (Some(l), Some(r)) =
                (resolved_slot(left, schema), resolved_slot(right, schema))
            {
                self.push_pair(l, r);
            }
        }
    }
}

fn derive_variant_facts(plan: &LogicalPlan, mut child_facts: Vec<VariantFacts>) -> VariantFacts {
    match plan {
        LogicalPlan::SubqueryAlias { .. } => child_facts.pop().unwrap_or_default(),
        LogicalPlan::Filter { input, predicate } => {
            let mut out = child_facts.pop().unwrap_or_default();
            let schema = input.schema_ref();
            if schema
                .fields
                .iter()
                .any(|f| f.data_type == DataType::Variant)
            {
                out.record_predicate(predicate, &schema);
            }
            out
        }
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner | JoinType::Cross,
            on,
            filter,
            ..
        } => {
            let mut kids = child_facts.into_iter();
            let mut out = kids.next().unwrap_or_default();
            let mut right_facts = kids.next().unwrap_or_default();
            let left_schema = left.schema_ref();
            let right_schema = right.schema_ref();
            let lw = left_schema.len();
            if !right_facts.is_empty() {
                // Bump right offsets in O(1) and rebase only the smaller collection into the
                // larger collection's coordinate frame so arbitrary join trees stay O(N log N).
                let right_lit_shift = right_facts.lit_shift + lw as isize;
                if right_facts.eq_literals.len() > out.eq_literals.len() {
                    let delta = out.lit_shift - right_lit_shift;
                    right_facts
                        .eq_literals
                        .extend(out.eq_literals.into_iter().map(|(s, e)| (s + delta, e)));
                    out.eq_literals = right_facts.eq_literals;
                    out.lit_shift = right_lit_shift;
                } else if !right_facts.eq_literals.is_empty() {
                    let delta = right_lit_shift - out.lit_shift;
                    out.eq_literals.extend(
                        right_facts
                            .eq_literals
                            .into_iter()
                            .map(|(s, e)| (s + delta, e)),
                    );
                }
                let right_col_shift = right_facts.col_shift + lw as isize;
                if right_facts.eq_cols.len() > out.eq_cols.len() {
                    let delta = out.col_shift - right_col_shift;
                    right_facts
                        .eq_cols
                        .extend(out.eq_cols.into_iter().map(|(a, b)| (a + delta, b + delta)));
                    out.eq_cols = right_facts.eq_cols;
                    out.col_shift = right_col_shift;
                } else if !right_facts.eq_cols.is_empty() {
                    let delta = right_col_shift - out.col_shift;
                    out.eq_cols.extend(
                        right_facts
                            .eq_cols
                            .into_iter()
                            .map(|(a, b)| (a + delta, b + delta)),
                    );
                }
            }
            let has_variant = left_schema
                .fields
                .iter()
                .chain(&right_schema.fields)
                .any(|f| f.data_type == DataType::Variant);
            if has_variant {
                for (a, b) in on {
                    if let (Some(a), Some(b)) = (bound(a, &left_schema), bound(b, &right_schema))
                        && a.get_type() == DataType::Variant
                        && b.get_type() == DataType::Variant
                        && let (Some(la), Some(rb)) = (
                            resolved_slot(&a, &left_schema),
                            resolved_slot(&b, &right_schema),
                        )
                    {
                        out.push_pair(la, lw + rb);
                    }
                }
                if let Some(f) = filter {
                    out.record_predicate(f, &left_schema.merge(&right_schema));
                }
            }
            out
        }
        _ => VariantFacts::default(),
    }
}

struct BoundaryInfo<'a> {
    plan: &'a LogicalPlan,
    cached_scope: Option<Rc<ScopeLayer>>,
    slot: usize,
    opaque_single: Option<bool>,
    opaque_multi: Option<bool>,
    exact: Option<&'a ExactDomainMap>,
    props_domain: Option<&'a ProvenDomain>,
}

struct Facts<'a> {
    allow_ineq: bool,
    // Each edge describes the target relative to the source.
    neighbors: BTreeMap<usize, Vec<(usize, BinaryOp)>>,
    predicates: Vec<(usize, Expr)>,
    seen: HashSet<ExprKey>,
    domains: BTreeMap<usize, ProvenDomain>,
    // Start checks for translated filters at the region boundary, avoiding
    // another walk down the join tree for every inferred predicate.
    boundaries: HashMap<usize, BoundaryInfo<'a>>,
}
impl<'a> Facts<'a> {
    fn new(allow_ineq: bool) -> Self {
        Self {
            allow_ineq,
            neighbors: BTreeMap::new(),
            predicates: Vec::new(),
            seen: HashSet::new(),
            domains: BTreeMap::new(),
            boundaries: HashMap::new(),
        }
    }
    fn edge(&mut self, schema: &Schema, l: &Expr, op: BinaryOp, r: &Expr) {
        use BinaryOp::*;
        if !self.allow_ineq && op != Eq {
            return;
        }
        let ty = l.get_type();
        // Variant equality is transitive for filter propagation (never column substitution).
        if ty != r.get_type()
            || (!is_substitutable_eq_type(&ty) && !(op == Eq && ty == DataType::Variant))
        {
            return;
        }
        if op != Eq
            && (!matches!(op, Lt | LtEq | Gt | GtEq)
                || matches!(ty, DataType::Boolean | DataType::Null))
        {
            return;
        }
        let key = |e: &Expr| match e {
            Expr::Cast { expr, data_type }
                if self.allow_ineq
                    && op == Eq
                    && data_type.is_integer()
                    && expr.get_type().is_integer()
                    && expr.get_type().widens_to(data_type) =>
            {
                resolved_slot(expr, schema)
            }
            _ => resolved_slot(e, schema),
        };
        if let (Some(l), Some(r)) = (key(l), key(r))
            && (l != r || matches!(op, Lt | Gt))
        {
            self.neighbors
                .entry(l)
                .or_default()
                .push((r, op.flip_comparison().unwrap()));
            self.neighbors.entry(r).or_default().push((l, op));
        }
    }
    // A strict edge on a cycle iff an `Lt` edge connects two vertices in the same
    // strongly connected component of the `{Eq, Lt, LtEq}` subgraph (O(V + E) Tarjan SCC).
    fn strict_cycle(&self) -> bool {
        use BinaryOp::*;
        if self.neighbors.is_empty() {
            return false;
        }
        let n = self.neighbors.len();
        let mut index = HashMap::<usize, usize>::with_capacity(n);
        let mut lowlink = HashMap::<usize, usize>::with_capacity(n);
        let mut on_stack = HashSet::<usize>::with_capacity(n);
        let mut comp = HashMap::<usize, usize>::with_capacity(n);
        let mut tarjan_stack = Vec::<usize>::with_capacity(n);
        let mut dfs = Vec::<(usize, usize)>::new();
        let mut next_index = 0usize;
        let mut next_comp = 0usize;

        for &start in self.neighbors.keys() {
            if index.contains_key(&start) {
                continue;
            }
            index.insert(start, next_index);
            lowlink.insert(start, next_index);
            next_index += 1;
            tarjan_stack.push(start);
            on_stack.insert(start);
            dfs.push((start, 0));
            while let Some((v, cursor)) = dfs.last_mut() {
                let v = *v;
                let edges = self.neighbors.get(&v).map(Vec::as_slice).unwrap_or(&[]);
                if *cursor < edges.len() {
                    let (w, op) = edges[*cursor];
                    *cursor += 1;
                    if !matches!(op, Eq | Lt | LtEq) {
                        continue;
                    }
                    match index.entry(w) {
                        std::collections::hash_map::Entry::Vacant(e) => {
                            e.insert(next_index);
                            lowlink.insert(w, next_index);
                            next_index += 1;
                            tarjan_stack.push(w);
                            on_stack.insert(w);
                            dfs.push((w, 0));
                        }
                        std::collections::hash_map::Entry::Occupied(e) => {
                            if on_stack.contains(&w) {
                                let wi = *e.get();
                                let lv = lowlink.get_mut(&v).unwrap();
                                if wi < *lv {
                                    *lv = wi;
                                }
                            }
                        }
                    }
                } else {
                    dfs.pop();
                    if let Some(&(parent, _)) = dfs.last() {
                        let lv = lowlink[&v];
                        let lp = lowlink.get_mut(&parent).unwrap();
                        if lv < *lp {
                            *lp = lv;
                        }
                    }
                    if lowlink[&v] == index[&v] {
                        let cid = next_comp;
                        next_comp += 1;
                        while let Some(w) = tarjan_stack.pop() {
                            on_stack.remove(&w);
                            comp.insert(w, cid);
                            if w == v {
                                break;
                            }
                        }
                    }
                }
            }
        }
        for (&src, edges) in &self.neighbors {
            let Some(&sc) = comp.get(&src) else {
                continue;
            };
            for &(dst, op) in edges {
                if op == Lt && comp.get(&dst) == Some(&sc) {
                    return true;
                }
            }
        }
        false
    }

    fn record(&mut self, schema: &Schema, p: &Expr) {
        for e in split_conjunction(p.clone()) {
            if let Expr::BinaryExpr {
                left, op, right, ..
            } = &e
            {
                self.edge(schema, left, *op, right);
            }
            if let Some(i) = constrained_column(&e, schema)
                && ExprKey::new(&e, schema).is_some_and(|k| self.seen.insert(k))
            {
                self.predicates.push((i, e));
            }
        }
    }
    #[stacksafe::stacksafe]
    fn collect(
        &mut self,
        p: &'a LogicalPlan,
        scope: &mut Scope,
        root: &Schema,
        joins_safe: bool,
        view: PropView<'a>,
    ) {
        match p {
            LogicalPlan::Filter { input, predicate } => {
                let in_schema = input.schema_ref();
                let mut saw_fallible = false;
                for c in split_conjunction(predicate.clone()) {
                    if !super::predicate_pushdown::expr_is_total_for_filter(&c, &in_schema) {
                        saw_fallible = true;
                        break;
                    }
                    if let Some(pred) = bound_in_root(&c, &in_schema, root) {
                        self.record(root, &pred);
                    }
                    if self.allow_ineq {
                        for box_pred in super::disjunction::scan_bounds(&c, &in_schema) {
                            if let Some(pred) = bound_in_root(&box_pred, &in_schema, root) {
                                self.record(root, &pred);
                            }
                        }
                    }
                }
                // A total filter can still read proven domains at a projection boundary.
                if !saw_fallible
                    && (joins_safe
                        || (!in_region(input) && expr_is_infallible(predicate, Some(&in_schema))))
                {
                    self.collect(input, scope, root, joins_safe, view.child(0));
                }
            }
            LogicalPlan::Join {
                left,
                right,
                join_type: JoinType::Inner | JoinType::Cross,
                on,
                filter,
                ..
            } if joins_safe => {
                for (a, b) in on {
                    if let (Some(a), Some(b)) = (
                        bound_in_root(a, &left.schema_ref(), root),
                        bound_in_root(b, &right.schema_ref(), root),
                    ) {
                        self.edge(root, &a, BinaryOp::Eq, &b);
                    }
                }
                if let Some(p) = filter
                    && let Some(pred) =
                        bound_in_root(p, &left.schema().merge(&right.schema()), root)
                {
                    self.record(root, &pred);
                }
                self.collect(left, scope, root, true, view.child(0));
                self.collect(right, scope, root, true, view.child(1));
            }
            LogicalPlan::SubqueryAlias { .. }
            | LogicalPlan::Union { .. }
            | LogicalPlan::SetOperation { .. }
            | LogicalPlan::Distinct { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::WithCtes { .. }
            | LogicalPlan::Project { .. }
            | LogicalPlan::Aggregate { .. }
            | LogicalPlan::Expand { .. } => {
                let schema = match view.schema() {
                    Some(s) => std::borrow::Cow::Borrowed(s),
                    None => p.schema_ref(),
                };
                let owned;
                let props = match view.props() {
                    Some(cached) => cached,
                    None => {
                        owned = LogicalProperties::in_scope_mut(p, scope);
                        &owned
                    }
                };
                let root_col = |i: usize| child_slot_in_root(&schema, i, root);
                for i in 0..schema.len() {
                    if let Some((output, _)) = root_col(i) {
                        self.boundaries.insert(
                            output,
                            BoundaryInfo {
                                plan: p,
                                cached_scope: view.cte_scope(),
                                slot: i,
                                opaque_single: view.slot_opaque_single(i),
                                opaque_multi: view.slot_opaque_multi(i),
                                exact: view.exact_domains(),
                                props_domain: view.props().and_then(|pr| pr.domain(i)),
                            },
                        );
                        if let Some(d) = props.domain(i) {
                            self.domains.insert(output, compact(d.clone()));
                        }
                        if self.allow_ineq {
                            for pred in restrictions(props, i, root, output) {
                                self.record(root, &pred);
                            }
                        }
                    }
                }
                if self.allow_ineq {
                    for class in &props.equivalences {
                        for pair in class.windows(2) {
                            if let (Some((_, a)), Some((_, b))) =
                                (root_col(pair[0]), root_col(pair[1]))
                            {
                                self.edge(root, &a, BinaryOp::Eq, &b);
                            }
                        }
                    }
                    if let Some(vf) = view.variant_facts() {
                        for (slot_idx, lit_expr) in &vf.eq_literals {
                            if let Ok(slot_idx) = usize::try_from(*slot_idx + vf.lit_shift)
                                && let Some((_, col)) = root_col(slot_idx)
                            {
                                self.record(root, &col.eq(lit_expr.clone()));
                            }
                        }
                        for &(a, b) in &vf.eq_cols {
                            if let (Ok(a), Ok(b)) = (
                                usize::try_from(a + vf.col_shift),
                                usize::try_from(b + vf.col_shift),
                            ) && let (Some((_, fa)), Some((_, fb))) = (root_col(a), root_col(b))
                            {
                                self.edge(root, &fa, BinaryOp::Eq, &fb);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
}
fn key_constraints(
    plan: &LogicalPlan,
    props: &LogicalProperties,
    i: usize,
    include_properties: bool,
) -> Vec<Expr> {
    let schema = plan.schema_ref();
    let mut direct = constraints(plan, i, !include_properties);
    if !include_properties {
        return direct;
    }
    let known = direct
        .iter()
        .filter_map(|p| ProvenDomain::from_predicate(p, &schema).map(|(_, d)| d))
        .map(compact)
        .reduce(|a, b| {
            #[cfg(test)]
            TEST_KEY_INTERVALS.with(|c| c.set(c.get() + a.ranges().len() + b.ranges().len()));
            compact(a.intersect(&b))
        });
    for pred in restrictions(props, i, &schema, i) {
        if let Some((_, d)) = ProvenDomain::from_predicate(&pred, &schema)
            && !known.as_ref().is_some_and(|old| old.is_subset_of(&d))
        {
            direct.push(pred);
        }
    }
    direct
}

fn bare_resolves(schema: &Schema, i: usize) -> bool {
    schema
        .fields
        .get(i)
        .is_some_and(|f| slot(&goose_ir::col_ref(f), schema) == Some(i))
}

// Return restrictions on the rows that reach an output column. Only descend through
// operators which preserve that column's values, including nonempty grouping keys.
// When `bare_only` is true (fallible destination), exclude constraints newly enabled
// by qualified duplicate-slot resolution so error preservation matches baseline behavior.
#[stacksafe::stacksafe]
fn constraints(plan: &LogicalPlan, key: usize, bare_only: bool) -> Vec<Expr> {
    let mut out = Vec::new();
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            let input_schema = input.schema_ref();
            if !bare_only || bare_resolves(&input_schema, key) {
                out.extend(
                    split_conjunction(predicate.clone())
                        .into_iter()
                        .filter_map(|p| bound(&p, &input_schema))
                        .filter(|p| constrained_column(p, &input_schema) == Some(key)),
                );
            }
            out.extend(constraints(input, key, bare_only));
        }
        LogicalPlan::SubqueryAlias { input, .. } | LogicalPlan::WithCtes { body: input, .. } => {
            out.extend(constraints(input, key, bare_only))
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        }
        | LogicalPlan::Aggregate {
            input,
            group_exprs: exprs,
            schema,
            ..
        } => {
            if matches!(plan,LogicalPlan::Aggregate{default_groups,..} if !default_groups.is_empty())
            {
                return out;
            }
            if bare_only && !bare_resolves(schema, key) {
                return out;
            }
            if let Some(expr) = exprs.get(key).map(unalias)
                && let Some(target) = resolved_col_ref(schema, key)
            {
                let target_field = schema.field(key);
                if let Expr::Literal(val) = expr {
                    if !val.is_null()
                        && is_substitutable_eq_type(&target_field.data_type)
                        && val.data_type() == target_field.data_type
                    {
                        out.push(target.eq(lit(val.clone())));
                    }
                } else if let Some(src) = resolved_slot(expr, &input.schema_ref()) {
                    let in_schema = input.schema_ref();
                    if !bare_only || bare_resolves(&in_schema, src) {
                        out.extend(
                            constraints(input, src, bare_only)
                                .into_iter()
                                .map(|p| rename_constraint(p, &target)),
                        );
                    }
                }
            }
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            let width = left.schema_ref().len();
            if key < width
                && matches!(
                    join_type,
                    JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
                )
            {
                out.extend(constraints(left, key, bare_only));
            }
            if key >= width && matches!(join_type, JoinType::Inner | JoinType::Right) {
                out.extend(constraints(right, key - width, bare_only));
            }
        }
        _ => {}
    }
    out
}
fn rename_constraint(p: Expr, target: &Expr) -> Expr {
    transform_expr_up(p, &mut |e| {
        Ok(if column_key(&e).is_some() {
            Transformed::yes(target.clone())
        } else {
            Transformed::no(e)
        })
    })
    .unwrap()
    .data
}
pub(super) fn plan_is_infallible(plan: &LogicalPlan) -> bool {
    plan_is_infallible_in_scope(plan, &Scope::new())
}

pub(super) fn join_exprs_safe(
    left: &Schema,
    right: &Schema,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
) -> bool {
    on.iter().all(|(a, b)| {
        expr_is_infallible(a, Some(left))
            && expr_is_infallible(b, Some(right))
            && match (a.data_type(left), b.data_type(right)) {
                (Ok(ta), Ok(tb)) => {
                    ta == tb
                        || (ta.is_numeric() && tb.is_numeric())
                        || ta == DataType::Null
                        || tb == DataType::Null
                }
                _ => false,
            }
    }) && filter.is_none_or(|f| expr_is_infallible(f, Some(&left.merge(right))))
}

#[stacksafe::stacksafe]
pub(super) fn plan_is_infallible_in_scope(plan: &LogicalPlan, scope: &Scope) -> bool {
    if matches!(plan, LogicalPlan::WithCtes { .. }) {
        return LogicalProperties::in_scope(plan, scope).infallible;
    }
    node_is_infallible(plan, scope)
        && plan
            .children()
            .into_iter()
            .all(|child| plan_is_infallible_in_scope(child, scope))
}

#[stacksafe::stacksafe]
pub(super) fn plan_is_infallible_in_scope_mut(plan: &LogicalPlan, scope: &mut Scope) -> bool {
    if matches!(plan, LogicalPlan::WithCtes { .. }) {
        return LogicalProperties::in_scope_mut(plan, scope).infallible;
    }
    node_is_infallible(plan, scope)
        && plan
            .children()
            .into_iter()
            .all(|child| plan_is_infallible_in_scope_mut(child, scope))
}

fn node_is_infallible_bool(plan: &LogicalPlan, cte_safe: &SafeCtes) -> bool {
    match plan {
        LogicalPlan::CteRef { id, schema } => {
            cte_safe.get(id).is_some_and(|p| safe_replay(p, schema))
        }
        other => node_is_infallible(other, &Scope::new()),
    }
}

pub(super) fn node_is_structurally_infallible(plan: &LogicalPlan, cte_safe: &SafeCtes) -> bool {
    match plan {
        LogicalPlan::TableScan(s) => s.filters.iter().all(Expr::is_infallible),
        LogicalPlan::Values { .. }
        | LogicalPlan::EmptyRelation { .. }
        | LogicalPlan::SubqueryAlias { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::Distinct { .. }
        | LogicalPlan::WithCtes { .. } => true,
        LogicalPlan::Filter { predicate, .. } => predicate.is_infallible(),
        LogicalPlan::Project { exprs, .. } => exprs.iter().all(Expr::is_infallible),
        LogicalPlan::Sort { exprs, .. } => exprs.iter().all(|s| s.expr.is_infallible()),
        LogicalPlan::Join {
            left,
            right,
            on,
            filter,
            join_type: JoinType::Inner | JoinType::Cross,
            ..
        } => {
            let ls = left.schema_ref();
            let rs = right.schema_ref();
            on.iter().all(|(a, b)| {
                a.is_infallible()
                    && b.is_infallible()
                    && a.data_type(&ls)
                        .is_ok_and(|ty| b.data_type(&rs).ok().as_ref() == Some(&ty))
            }) && filter.as_ref().is_none_or(Expr::is_infallible)
        }
        LogicalPlan::Aggregate {
            group_exprs,
            aggr_exprs,
            default_groups,
            ..
        } => {
            default_groups.is_empty()
                && aggr_exprs.iter().all(|e| e == &goose_ir::count_star())
                && group_exprs.iter().all(Expr::is_infallible)
        }
        LogicalPlan::CteRef { id, schema } => {
            cte_safe.get(id).is_some_and(|p| safe_replay(p, schema))
        }
        _ => false,
    }
}

#[stacksafe::stacksafe]
pub(super) fn plan_is_structurally_infallible(plan: &LogicalPlan, cte_safe: &mut SafeCtes) -> bool {
    if let LogicalPlan::WithCtes { ctes, body } = plan {
        let mut undo = Vec::with_capacity(ctes.len());
        let mut safe = true;
        for def in ctes {
            let prev = cte_safe.remove(&def.id);
            undo.push((def.id, prev));
            let def_safe = plan_is_structurally_infallible(&def.plan, cte_safe);
            safe &= def_safe;
            if def_safe {
                cte_safe.insert(def.id, Arc::new(def.plan.schema()));
            }
        }
        let body_safe = plan_is_structurally_infallible(body, cte_safe);
        for (id, prev) in undo.into_iter().rev() {
            match prev {
                Some(v) => {
                    cte_safe.insert(id, v);
                }
                None => {
                    cte_safe.remove(&id);
                }
            }
        }
        return safe && body_safe;
    }
    node_is_structurally_infallible(plan, cte_safe)
        && plan
            .children()
            .into_iter()
            .all(|child| plan_is_structurally_infallible(child, cte_safe))
}

pub(super) fn node_is_infallible(plan: &LogicalPlan, scope: &Scope) -> bool {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            expr_is_infallible(predicate, Some(&input.schema_ref()))
        }
        LogicalPlan::TableScan(s) => s
            .filters
            .iter()
            .all(|e| expr_is_infallible(e, Some(&s.schema))),
        LogicalPlan::Project { input, exprs, .. } => {
            let source = input.schema_ref();
            exprs.iter().all(|e| expr_is_infallible(e, Some(&source)))
        }
        LogicalPlan::Join {
            left,
            right,
            on,
            filter,
            join_type: JoinType::Inner | JoinType::Cross,
            ..
        } => join_exprs_safe(&left.schema_ref(), &right.schema_ref(), on, filter.as_ref()),
        LogicalPlan::SubqueryAlias { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::Values { .. }
        | LogicalPlan::EmptyRelation { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::Distinct { .. } => true,
        LogicalPlan::Sort { exprs, .. } => exprs.iter().all(|s| s.expr.is_infallible()),
        LogicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            let source = input.schema_ref();
            goose_ir::plan::validate_expand_schema(&source, projections, schema).is_ok()
                && projections
                    .iter()
                    .flatten()
                    .all(|e| expr_is_infallible(e, Some(&source)))
        }
        LogicalPlan::CteRef { id, schema } => scope.get(id).is_some_and(|p| {
            p.infallible && p.schema.as_deref().is_some_and(|s| safe_replay(s, schema))
        }),
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            default_groups,
            ..
        } => {
            default_groups.is_empty()
                && aggr_exprs.iter().all(|e| e == &goose_ir::count_star())
                && group_exprs
                    .iter()
                    .all(|e| expr_is_infallible(e, Some(&input.schema_ref())))
        }
        _ => false,
    }
}

#[derive(Default)]
struct DirectConsts {
    entries: HashMap<isize, ScalarValue>,
    shift: isize,
}

impl DirectConsts {
    fn new() -> Self {
        Self::default()
    }

    fn get(&self, slot: usize) -> Option<&ScalarValue> {
        self.entries.get(&(slot as isize - self.shift))
    }

    fn insert(&mut self, slot: usize, val: ScalarValue) {
        self.entries.insert(slot as isize - self.shift, val);
    }

    fn shift_by(&mut self, delta: usize) {
        self.shift += delta as isize;
    }

    fn merge_join(mut l: Self, mut r: Self, lw: usize) -> Self {
        r.shift_by(lw);
        if l.entries.len() < r.entries.len() {
            std::mem::swap(&mut l, &mut r);
        }
        let diff = r.shift - l.shift;
        for (k, v) in r.entries {
            l.entries.insert(k + diff, v);
        }
        l
    }
}

fn derive_direct_consts(plan: &LogicalPlan, mut children: Vec<DirectConsts>) -> DirectConsts {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            // Only singletons escape this pass. Keep small gaps for narrow
            // ranges, then widen so a later equality can still prove a value.
            let mut out = children.pop().unwrap_or_default();
            let schema = input.schema_ref();
            let mut domains = HashMap::<usize, ProvenDomain>::new();
            for c in split_conjunction(predicate.clone()) {
                if let Some(bound_c) = bound(&c, &schema)
                    && let Some((slot, d)) = ProvenDomain::from_predicate(&bound_c, &schema)
                {
                    let d = compact(d);
                    domains
                        .entry(slot)
                        .and_modify(|old| {
                            #[cfg(test)]
                            TEST_DIRECT_CONST_INTERVALS.with(|c| {
                                c.set(c.get() + old.ranges().len() + d.ranges().len());
                            });
                            *old = compact(old.intersect(&d));
                        })
                        .or_insert(d);
                }
            }
            for (slot, d) in domains {
                let dt = &schema.field(slot).data_type;
                if is_substitutable_eq_type(dt)
                    && let Some(val) = d.singleton_literal()
                    && !val.is_null()
                    && val.data_type() == *dt
                {
                    out.insert(slot, val);
                }
            }
            out
        }
        LogicalPlan::SubqueryAlias { .. } | LogicalPlan::WithCtes { .. } => {
            children.pop().unwrap_or_default()
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        }
        | LogicalPlan::Aggregate {
            input,
            group_exprs: exprs,
            schema,
            ..
        } => {
            if matches!(
                plan,
                LogicalPlan::Aggregate { default_groups, .. } if !default_groups.is_empty()
            ) {
                return DirectConsts::new();
            }
            let child = children.pop().unwrap_or_default();
            let in_schema = input.schema_ref();
            let mut out = DirectConsts::new();
            for (i, expr) in exprs.iter().enumerate() {
                let Some(target) = schema.fields.get(i) else {
                    continue;
                };
                if !is_substitutable_eq_type(&target.data_type) {
                    continue;
                }
                match unalias(expr) {
                    Expr::Literal(val) if !val.is_null() && val.data_type() == target.data_type => {
                        out.insert(i, val.clone());
                    }
                    other => {
                        if let Some(src) = resolved_slot(other, &in_schema)
                            && let Some(val) = child.get(src)
                            && val.data_type() == target.data_type
                        {
                            out.insert(i, val.clone());
                        }
                    }
                }
            }
            out
        }
        LogicalPlan::Join {
            left, join_type, ..
        } => {
            let mut kids = children.into_iter();
            let l = kids.next().unwrap_or_default();
            let mut r = kids.next().unwrap_or_default();
            let lw = left.schema_ref().len();
            // Match `constraints()` join-kind restrictions (Cross is excluded).
            match join_type {
                JoinType::Inner => DirectConsts::merge_join(l, r, lw),
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => l,
                JoinType::Right => {
                    r.shift_by(lw);
                    r
                }
                _ => DirectConsts::new(),
            }
        }
        _ => DirectConsts::new(),
    }
}

fn substitute_constant_columns(
    plan: LogicalPlan,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    #[stacksafe::stacksafe]
    fn walk(
        mut plan: LogicalPlan,
        scope: &mut Scope,
        analysis: &CteBlockAnalysis,
        allow_ineq: bool,
    ) -> Result<
        (
            Transformed<LogicalPlan>,
            LogicalProperties,
            bool,
            DirectConsts,
        ),
        goose_ir::IrError,
    > {
        if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
            let with_ptr = ctes.as_ptr() as usize;
            let mut undo = Vec::with_capacity(ctes.len());
            let outcome =
                (|| -> Result<(bool, LogicalProperties, bool, DirectConsts), goose_ir::IrError> {
                    let mut changed = false;
                    let mut safe = true;
                    for def in ctes.iter_mut() {
                        let prev = scope.remove(&def.id);
                        undo.push((def.id, prev));
                        let cte_allow = allow_ineq && !analysis.is_blocked(with_ptr, def.id);
                        let (res, mut props, def_safe, _) =
                            walk(def.plan.take(), scope, analysis, cte_allow)?;
                        def.plan = res.data;
                        changed |= res.transformed;
                        safe &= def_safe;
                        props.infallible |= def_safe;
                        scope.insert(def.id, props);
                    }
                    let (body_res, mut body_props, body_safe, body_direct) =
                        walk(body.take(), scope, analysis, allow_ineq)?;
                    **body = body_res.data;
                    body_props.infallible &= safe;
                    Ok((
                        changed || body_res.transformed,
                        body_props,
                        safe && body_safe,
                        body_direct,
                    ))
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
            let (transformed, props, safe, direct) = outcome?;
            return Ok((
                Transformed {
                    data: plan,
                    transformed,
                },
                props,
                safe,
                direct,
            ));
        }

        let mut child_props = Vec::new();
        let mut child_safes = Vec::new();
        let mut child_directs = Vec::new();
        let mut children_safe = true;
        let children_transformed = match &mut plan {
            LogicalPlan::Join {
                join_type: JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti,
                left,
                right,
                ..
            }
            | LogicalPlan::AsofJoin { left, right, .. } => {
                let (r_res, r_props, r_safe, r_direct) =
                    walk(right.take(), scope, analysis, allow_ineq)?;
                **right = r_res.data;
                let (l_res, l_props, l_safe, l_direct) =
                    walk(left.take(), scope, analysis, allow_ineq && r_safe)?;
                **left = l_res.data;
                child_props = vec![l_props, r_props];
                child_safes = vec![l_safe, r_safe];
                child_directs = vec![l_direct, r_direct];
                children_safe = l_safe && r_safe;
                l_res.transformed || r_res.transformed
            }
            LogicalPlan::Join {
                join_type: JoinType::Right,
                left,
                right,
                ..
            } => {
                let (l_res, l_props, l_safe, l_direct) =
                    walk(left.take(), scope, analysis, allow_ineq)?;
                **left = l_res.data;
                let (r_res, r_props, r_safe, r_direct) =
                    walk(right.take(), scope, analysis, allow_ineq && l_safe)?;
                **right = r_res.data;
                child_props = vec![l_props, r_props];
                child_safes = vec![l_safe, r_safe];
                child_directs = vec![l_direct, r_direct];
                children_safe = l_safe && r_safe;
                l_res.transformed || r_res.transformed
            }
            LogicalPlan::Join {
                join_type: JoinType::Full,
                left,
                right,
                ..
            } => {
                let l_safe_pre = analysis.is_box_safe(left);
                let r_safe_pre = analysis.is_box_safe(right);
                let (l_res, l_props, l_safe, l_direct) =
                    walk(left.take(), scope, analysis, allow_ineq && r_safe_pre)?;
                **left = l_res.data;
                let (r_res, r_props, r_safe, r_direct) =
                    walk(right.take(), scope, analysis, allow_ineq && l_safe_pre)?;
                **right = r_res.data;
                child_props = vec![l_props, r_props];
                child_safes = vec![l_safe, r_safe];
                child_directs = vec![l_direct, r_direct];
                children_safe = l_safe && r_safe;
                l_res.transformed || r_res.transformed
            }
            _ => {
                let res = goose_ir::map_plan_children(plan, |c| {
                    let (out, props, safe, direct) = walk(c, scope, analysis, allow_ineq)?;
                    child_props.push(props);
                    child_safes.push(safe);
                    child_directs.push(direct);
                    children_safe &= safe;
                    Ok(out)
                })?;
                plan = res.data;
                res.transformed
            }
        };
        let safe = children_safe && node_is_infallible(&plan, scope);
        let mut custom_props: Option<LogicalProperties> = None;
        let mut custom_direct: Option<DirectConsts> = None;
        let rewritten: Transformed<LogicalPlan> = match &mut plan {
            // Even an empty branch can prevent a filter from entering a fallible
            // sibling. Check all branches before changing the set of inputs.
            LogicalPlan::Union {
                inputs,
                all,
                schema,
            } if allow_ineq
                && child_props.iter().zip(&child_safes).all(|(prop, safe)| {
                    #[cfg(test)]
                    TEST_UNION_BRANCH_CHECKS.with(|c| c.set(c.get() + 1));
                    prop.infallible || *safe
                }) =>
            {
                let orig_len = inputs.len();
                let mut kept_inputs = Vec::with_capacity(orig_len);
                let mut kept_props = Vec::with_capacity(orig_len);
                let mut kept_directs = Vec::with_capacity(orig_len);
                for ((branch, prop), direct) in std::mem::take(inputs)
                    .into_iter()
                    .zip(std::mem::take(&mut child_props))
                    .zip(std::mem::take(&mut child_directs))
                {
                    if !prop.is_contradictory() {
                        kept_inputs.push(branch);
                        kept_props.push(prop);
                        kept_directs.push(direct);
                    }
                }
                if kept_inputs.len() == orig_len {
                    *inputs = kept_inputs;
                    child_props = kept_props;
                    child_directs = kept_directs;
                    Transformed::no(plan)
                } else if kept_inputs.is_empty() {
                    let empty = LogicalPlan::EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    };
                    custom_props = Some(LogicalProperties::from_children(&empty, vec![]));
                    custom_direct = Some(DirectConsts::new());
                    Transformed::yes(empty)
                } else if kept_inputs.len() == 1 {
                    // A one-input union still supplies the output column identities.
                    let distinct = !*all;
                    *all = true;
                    let only_prop = kept_props.pop().unwrap();
                    let only_direct = kept_directs.pop().unwrap();
                    let unwrapped = kept_inputs[0].schema() == *schema
                        && kept_inputs[0]
                            .schema_ref()
                            .fields
                            .iter()
                            .zip(&schema.fields)
                            .all(|(a, b)| a.qualifier == b.qualifier);
                    let single = if unwrapped {
                        kept_inputs.pop().unwrap()
                    } else {
                        *inputs = kept_inputs;
                        plan
                    };
                    let single_prop = if unwrapped {
                        only_prop
                    } else {
                        LogicalProperties::from_children(&single, vec![only_prop])
                    };
                    let single_direct = if unwrapped {
                        only_direct
                    } else {
                        DirectConsts::new()
                    };
                    if distinct {
                        let dist = LogicalPlan::Distinct {
                            input: Box::new(single),
                        };
                        custom_props =
                            Some(LogicalProperties::from_children(&dist, vec![single_prop]));
                        custom_direct = Some(DirectConsts::new());
                        Transformed::yes(dist)
                    } else {
                        custom_props = Some(single_prop);
                        custom_direct = Some(single_direct);
                        Transformed::yes(single)
                    }
                } else {
                    *inputs = kept_inputs;
                    custom_props = Some(LogicalProperties::from_children(&plan, kept_props));
                    custom_direct = Some(DirectConsts::new());
                    Transformed::yes(plan)
                }
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let in_consts = &child_props[0].constants;
                if in_consts.is_empty() {
                    Transformed::no(plan)
                } else {
                    let in_direct = &child_directs[0];
                    let in_schema = input.schema();
                    let mut changed = false;
                    for (expr, field) in exprs.iter_mut().zip(&schema.fields) {
                        let orig = expr.take();
                        let res = transform_expr_up(orig.clone(), &mut |e| {
                            if let Expr::Column { .. } = &e
                                && let Some(slot) = super::bindings::slot(&e, &in_schema)
                                && let Some(val) = in_consts.get(&slot)
                                && (allow_ineq || in_direct.get(slot) == Some(val))
                            {
                                let in_f = in_schema.field(slot);
                                if is_substitutable_eq_type(&in_f.data_type)
                                    && val.data_type() == in_f.data_type
                                {
                                    return Ok(Transformed::yes(lit(val.clone())));
                                }
                            }
                            Ok(Transformed::no(e))
                        })?;
                        // Skip substitutions that alter the expression's inferred return type
                        // (e.g. replacing a dynamic scale column in ROUND(decimal, n) with a
                        // literal).
                        if res.transformed
                            && res.data.data_type(&in_schema).ok().as_ref()
                                == Some(&field.data_type)
                        {
                            changed = true;
                            *expr = if res.data.output_name() == field.name {
                                res.data
                            } else {
                                res.data.alias(&field.name)
                            };
                        } else {
                            *expr = orig;
                        }
                    }
                    Transformed {
                        data: plan,
                        transformed: changed,
                    }
                }
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                default_groups,
                schema,
            } if default_groups.is_empty() && group_exprs.len() >= 2 => {
                let in_consts = &child_props[0].constants;
                let in_direct = &child_directs[0];
                let in_schema = input.schema();
                let mut const_slots: Vec<Option<ScalarValue>> =
                    Vec::with_capacity(group_exprs.len());
                let mut const_count = 0usize;
                for (i, g) in group_exprs.iter().enumerate() {
                    let c = expression_constant(g, &in_schema, in_consts)
                        .cloned()
                        .filter(|v| {
                            v.data_type() == schema.field(i).data_type
                                && (allow_ineq
                                    || matches!(unalias(g), Expr::Literal(lv) if lv == v)
                                    || resolved_slot(unalias(g), &in_schema)
                                        .is_some_and(|s| in_direct.get(s) == Some(v)))
                        });
                    if c.is_some() {
                        const_count += 1;
                    }
                    const_slots.push(c);
                }
                if const_count > 0
                    && const_count < group_exprs.len()
                    && let Some(mut proj_exprs) = (0..schema.len())
                        .map(|i| resolved_col_ref(schema, i))
                        .collect::<Option<Vec<_>>>()
                {
                    let orig_schema = schema.clone();
                    let mut kept_groups = Vec::with_capacity(group_exprs.len() - const_count);
                    let mut kept_fields = Vec::with_capacity(orig_schema.len() - const_count);
                    let old_groups = std::mem::take(group_exprs);
                    for (i, (g, c)) in old_groups.into_iter().zip(const_slots).enumerate() {
                        let orig_f = orig_schema.field(i);
                        if let Some(val) = c {
                            let e = lit(val);
                            proj_exprs[i] = if e.output_name() == orig_f.name {
                                e
                            } else {
                                e.alias(&orig_f.name)
                            };
                        } else {
                            kept_groups.push(g);
                            kept_fields.push(orig_f.clone());
                        }
                    }
                    kept_fields
                        .extend_from_slice(&orig_schema.fields[kept_groups.len() + const_count..]);
                    let agg = LogicalPlan::Aggregate {
                        input: Box::new(input.take()),
                        group_exprs: kept_groups,
                        aggr_exprs: std::mem::take(aggr_exprs),
                        default_groups: vec![],
                        schema: Schema::new(kept_fields),
                    };
                    let agg_props =
                        LogicalProperties::from_children(&agg, std::mem::take(&mut child_props));
                    let agg_direct = derive_direct_consts(&agg, std::mem::take(&mut child_directs));
                    let proj = LogicalPlan::Project {
                        input: Box::new(agg),
                        exprs: proj_exprs,
                        schema: orig_schema,
                    };
                    custom_props = Some(LogicalProperties::from_children(&proj, vec![agg_props]));
                    custom_direct = Some(derive_direct_consts(&proj, vec![agg_direct]));
                    Transformed::yes(proj)
                } else {
                    Transformed::no(plan)
                }
            }
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
                ..
            } if matches!(
                join_type,
                JoinType::Inner
                    | JoinType::Left
                    | JoinType::Right
                    | JoinType::Full
                    | JoinType::LeftSemi
                    | JoinType::LeftAnti
            ) && on.len() >= 2 =>
            {
                let lc = &child_props[0].constants;
                let rc = &child_props[1].constants;
                if lc.is_empty() && rc.is_empty() {
                    Transformed::no(plan)
                } else {
                    let ls = left.schema();
                    let rs = right.schema();
                    let mut kept = Vec::with_capacity(on.len());
                    let mut dropped = false;
                    let orig_len = on.len();
                    for (idx, pair) in std::mem::take(on).into_iter().enumerate() {
                        let remaining = orig_len - idx - 1;
                        let same_const = match (
                            expression_constant(&pair.0, &ls, lc),
                            expression_constant(&pair.1, &rs, rc),
                        ) {
                            (Some(lv), Some(rv)) => lv == rv && lv.data_type() == rv.data_type(),
                            _ => false,
                        };
                        if same_const && kept.len() + remaining >= 1 {
                            dropped = true;
                        } else {
                            kept.push(pair);
                        }
                    }
                    *on = kept;
                    Transformed {
                        data: plan,
                        transformed: dropped,
                    }
                }
            }
            _ => Transformed::no(plan),
        };
        let props =
            custom_props.unwrap_or_else(|| derive_node_props(&rewritten.data, scope, child_props));
        let direct =
            custom_direct.unwrap_or_else(|| derive_direct_consts(&rewritten.data, child_directs));
        Ok((
            Transformed {
                data: rewritten.data,
                transformed: children_transformed || rewritten.transformed,
            },
            props,
            safe,
            direct,
        ))
    }

    let analysis = CteBlockAnalysis::analyze(&plan);
    let mut root_scope = Scope::new();
    let (res, _, _, _) = walk(plan, &mut root_scope, &analysis, true)?;
    Ok(res)
}

fn propagate_key_bounds(
    (source, source_props): (&LogicalPlan, &LogicalProperties),
    (target, target_props): (&mut LogicalPlan, &mut LogicalProperties),
    on: &[(Expr, Expr)],
    reverse: bool,
    filter: Option<&Expr>,
    scope: &mut Scope,
    target_infallible: bool,
) -> Result<bool, goose_ir::IrError> {
    let mut pending = Vec::new();
    let mut seen = HashSet::new();
    let mut keys = HashSet::new();
    // Charge candidates before checking the destination so the same prefix
    // is considered on every pass, even after the first batch was installed.
    let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES;
    let (src_schema, dst_schema) = (source.schema(), target.schema());
    let (l, r) = if reverse {
        (&dst_schema, &src_schema)
    } else {
        (&src_schema, &dst_schema)
    };
    if !join_exprs_safe(l, r, on, filter) {
        return Ok(false);
    }
    'keys: for (a, b) in on {
        let (from, to) = if reverse { (b, a) } else { (a, b) };
        let (Some(li), Some(ri)) = (
            resolved_slot(from, &src_schema),
            resolved_slot(to, &dst_schema),
        ) else {
            continue;
        };
        let (lf, rf) = (src_schema.field(li), dst_schema.field(ri));
        if lf.data_type != rf.data_type
            || (!is_substitutable_eq_type(&lf.data_type) && lf.data_type != DataType::Variant)
        {
            continue;
        }
        if !target_infallible
            && (!bare_resolves(&src_schema, li) || !bare_resolves(&dst_schema, ri))
        {
            continue;
        }
        if !keys.insert((li, ri)) {
            continue;
        }
        if keys.len() > MAX_SUBSTITUTED_PREDICATE_NODES {
            break;
        }
        let preds = key_constraints(source, source_props, li, target_infallible);
        let Some(column) = resolved_col_ref(&dst_schema, ri) else {
            continue;
        };
        for predicate in preds {
            let mut cost = usize::from(budget < MAX_SUBSTITUTED_PREDICATE_NODES);
            if predicate.any_expr(&mut |_| {
                cost += 1;
                cost > budget
            }) {
                break 'keys;
            }
            budget -= cost;
            let implied = rename_constraint(predicate, &column);
            if !goose_function::expr_is_infallible(&implied, Some(&dst_schema))
                || !ExprKey::new(&implied, &dst_schema).is_some_and(|key| seen.insert(key))
            {
                continue;
            }
            let should_push =
                if let Some((_, d)) = ProvenDomain::from_predicate(&implied, &dst_schema) {
                    !target_props
                        .domain(ri)
                        .is_some_and(|old| old.is_subset_of(&d))
                } else {
                    rf.data_type == DataType::Variant
                };
            if should_push && enforced(target, &implied, scope) == Enforced::No {
                pending.push(implied);
            }
        }
    }
    let Some(implied) = combine_conjunction(pending) else {
        return Ok(false);
    };
    if !super::predicate_pushdown::push_implied(target, implied.clone())? {
        return Ok(false);
    }
    if matches!(target, LogicalPlan::EmptyRelation { .. }) {
        *target_props = LogicalProperties::from_children(target, vec![]);
    } else {
        target_props.min_rows = 0;
        target_props.apply_filter_predicate(&implied, &dst_schema);
        target_props.infallible &= implied.is_infallible();
    }
    Ok(true)
}

// Each substitution has a size limit. Bound the number of distinct proofs
// across all the resulting conjuncts and branches as well.
const MAX_ENFORCED_VISITS: usize = 512;

/// Only a definite miss justifies adding an optional inferred filter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Enforced {
    Yes,
    No,
    Exhausted,
}

impl Enforced {
    pub(super) fn all(checks: impl IntoIterator<Item = Self>) -> Self {
        let mut result = Self::Yes;
        for check in checks {
            match check {
                Self::No => return Self::No,
                Self::Exhausted => result = Self::Exhausted,
                Self::Yes => {}
            }
        }
        result
    }
}

#[derive(Clone, Copy)]
struct Proof<'a> {
    pred: &'a Expr,
    id: u32,
    bytes: usize,
}

struct EnforcedState {
    visits_remaining: usize,
    bytes_remaining: usize,
    pred_interner: HashMap<ExprKey<Cow<'static, Expr>>, u32>,
    memo: HashMap<(usize, u32), Enforced>,
}

impl EnforcedState {
    fn new() -> Self {
        Self {
            visits_remaining: MAX_ENFORCED_VISITS,
            bytes_remaining: MAX_PROJECTED_PREDICATE_BYTES,
            pred_interner: HashMap::new(),
            memo: HashMap::new(),
        }
    }

    fn reserve_copy(&mut self, bytes: usize) -> bool {
        if self.visits_remaining == 0 || bytes > self.bytes_remaining {
            return false;
        }
        self.bytes_remaining -= bytes;
        #[cfg(test)]
        TEST_ENFORCED_COPY_BYTES.set(TEST_ENFORCED_COPY_BYTES.get() + bytes);
        true
    }

    fn substitute<'a>(
        &mut self,
        pred: &Expr,
        replacement: impl Fn(&Expr) -> Option<&'a Expr>,
    ) -> Result<Expr, Enforced> {
        if self.visits_remaining == 0 {
            return Err(Enforced::Exhausted);
        }
        let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES;
        let mut bytes = self.bytes_remaining;
        let Some(mapped) = substitute_columns(pred, replacement, &mut budget, &mut bytes) else {
            return Err(if bytes == 0 {
                Enforced::Exhausted
            } else {
                Enforced::No
            });
        };
        self.reserve_copy(self.bytes_remaining - bytes);
        Ok(mapped)
    }

    // Only enter here for the initial predicate or after substitution.
    // Pass-through edges reuse the borrowed expression and its ID directly.
    fn prove(
        &mut self,
        plan: &LogicalPlan,
        pred: &Expr,
        scope: &mut Scope,
        pending_ctes: &[&[goose_ir::CteDef]],
        cached_scope: Option<&ScopeLayer>,
        active_layer: Option<&ScopeLayer>,
    ) -> Enforced {
        let bytes = predicate_bytes(pred);
        if bytes > MAX_PROJECTED_PREDICATE_BYTES {
            return Enforced::Exhausted;
        }
        let Some(key) = ExprKey::borrowed(pred) else {
            return Enforced::No;
        };
        let id = if let Some(&id) = self.pred_interner.get(&key) {
            id
        } else {
            if !self.reserve_copy(bytes) {
                return Enforced::Exhausted;
            }
            let id = self.pred_interner.len() as u32;
            self.pred_interner.insert(key.into_owned(), id);
            id
        };
        enforced_in_scope(
            plan,
            Proof { pred, id, bytes },
            scope,
            pending_ctes,
            cached_scope,
            active_layer,
            self,
        )
    }
}

// Predicate pushdown may have translated a bound into a computed expression
// whose domain is no longer visible at the project output.
pub(super) fn enforced(plan: &LogicalPlan, pred: &Expr, scope: &mut Scope) -> Enforced {
    EnforcedState::new().prove(plan, pred, scope, &[], None, None)
}

fn branch_matches_pred(pred: &Expr, schema: &Schema, branch: &Schema) -> bool {
    !pred.any_expr(&mut |e| match e {
        Expr::Column { .. } => slot(e, schema).is_none_or(|i| {
            slot(e, branch) != Some(i) || schema.field(i).data_type != branch.field(i).data_type
        }),
        Expr::OuterColumn { .. } | Expr::WindowFunction(_) => true,
        _ => false,
    })
}

fn leading_column_slot(mut expr: &Expr, schema: &Schema) -> Option<usize> {
    loop {
        match expr {
            Expr::Column { .. } => return slot(expr, schema),
            Expr::Alias { expr: inner, .. }
            | Expr::UnaryExpr { expr: inner, .. }
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::InList { expr: inner, .. }
            | Expr::Between { expr: inner, .. } => expr = inner,
            Expr::BinaryExpr { left, right, .. } => {
                expr = if matches!(**left, Expr::Literal(_)) {
                    right
                } else {
                    left
                };
            }
            _ => return None,
        }
    }
}

#[stacksafe::stacksafe]
fn enforced_in_scope(
    plan: &LogicalPlan,
    proof: Proof<'_>,
    scope: &mut Scope,
    pending_ctes: &[&[goose_ir::CteDef]],
    cached_scope: Option<&ScopeLayer>,
    active_layer: Option<&ScopeLayer>,
    state: &mut EnforcedState,
) -> Enforced {
    // A traversal only descends through bodies, never into CTE definitions.
    // Each plan node therefore has one lexical scope, whether pending or applied.
    let key = (std::ptr::from_ref(plan) as usize, proof.id);
    if let Some(&result) = state.memo.get(&key) {
        return result;
    }
    if state.visits_remaining == 0 {
        return Enforced::Exhausted;
    }
    state.visits_remaining -= 1;
    #[cfg(test)]
    TEST_ENFORCED_VISITS.set(TEST_ENFORCED_VISITS.get() + 1);
    let result = check_enforced(
        plan,
        proof,
        scope,
        pending_ctes,
        cached_scope,
        active_layer,
        state,
    );
    state.memo.insert(key, result);
    result
}

fn check_enforced(
    plan: &LogicalPlan,
    proof: Proof<'_>,
    scope: &mut Scope,
    pending_ctes: &[&[goose_ir::CteDef]],
    cached_scope: Option<&ScopeLayer>,
    active_layer: Option<&ScopeLayer>,
    state: &mut EnforcedState,
) -> Enforced {
    let pred = proof.pred;
    // Substitution can expose constants, double negations and equalities.
    // Check the same form that pushdown stores at the next boundary.
    if matches!(pred, Expr::Literal(ScalarValue::Boolean(true))) {
        return Enforced::Yes;
    }
    let mapped_enforced =
        |input: &LogicalPlan, mapped: Expr, scope: &mut Scope, state: &mut EnforcedState| {
            normalize_predicate(mapped, &input.schema_ref()).map_or(Enforced::No, |norm| {
                // Factoring can expose terms enforced on different join inputs.
                Enforced::all(split_conjunction(norm.data).iter().map(|part| {
                    state.prove(input, part, scope, pending_ctes, cached_scope, active_layer)
                }))
            })
        };
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            let schema = input.schema_ref();
            if same_physical_expr(pred, predicate) && branch_matches_pred(pred, &schema, &schema) {
                return Enforced::Yes;
            }
            if !state.reserve_copy(proof.bytes) {
                return Enforced::Exhausted;
            }
            let conjuncts = split_conjunction(predicate.clone());
            if matches!(
                pred,
                Expr::BinaryExpr {
                    op: BinaryOp::And,
                    ..
                }
            ) {
                // Factoring after substitution can also expose a conjunction.
                let stored: HashSet<_> = conjuncts
                    .iter()
                    .filter_map(|c| ExprKey::new(c, &schema))
                    .collect();
                if split_conjunction(pred.clone())
                    .iter()
                    .all(|part| ExprKey::new(part, &schema).is_some_and(|k| stored.contains(&k)))
                {
                    return Enforced::Yes;
                }
            } else if let Some(key) = ExprKey::new(pred, &schema)
                && conjuncts
                    .iter()
                    .any(|e| ExprKey::new(e, &schema).as_ref() == Some(&key))
            {
                return Enforced::Yes;
            }
            if let Some(pred_slot) = leading_column_slot(pred, &schema)
                && conjuncts
                    .iter()
                    .any(|c| leading_column_slot(c, &schema) == Some(pred_slot))
                && let Some((target_slot, target_dom)) = ProvenDomain::from_predicate(pred, &schema)
            {
                const MAX_FILTER_ACC_WORK: usize = 4096;
                let mut acc = ExactSlotDomain::default();
                let mut acc_work = 0usize;
                let mut exhausted = false;
                let mut saw = false;
                for c in &conjuncts {
                    if leading_column_slot(c, &schema) != Some(target_slot) {
                        continue;
                    }
                    if let Some((c_slot, c_dom)) = ProvenDomain::from_predicate(c, &schema)
                        && c_slot == target_slot
                    {
                        if c_dom.is_subset_of(&target_dom) {
                            return Enforced::Yes;
                        }
                        if !exhausted {
                            let step = acc
                                .base
                                .as_ref()
                                .map_or(0, |b| b.ranges().len() + c_dom.ranges().len());
                            acc_work = acc_work.saturating_add(step);
                            if acc_work <= MAX_FILTER_ACC_WORK {
                                acc.record_domain(c_dom);
                                saw = true;
                            } else {
                                exhausted = true;
                            }
                        }
                    }
                }
                #[cfg(test)]
                TEST_FILTER_ACC_WORK.with(|w| w.set(w.get().saturating_add(acc_work)));
                if exhausted {
                    return Enforced::Exhausted;
                }
                if saw {
                    match acc.implies(&target_dom, None) {
                        Some(true) => return Enforced::Yes,
                        None => return Enforced::Exhausted,
                        Some(false) => {}
                    }
                }
            }
            enforced_in_scope(
                input,
                proof,
                scope,
                pending_ctes,
                cached_scope,
                active_layer,
                state,
            )
        }
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner | JoinType::Cross,
            on,
            filter,
            schema,
        } => {
            if !state.reserve_copy(proof.bytes) {
                return Enforced::Exhausted;
            }
            let norm_pred = positional_key(pred, schema, 0);
            let in_filter = filter.as_ref().is_some_and(|f| {
                split_conjunction(f.clone()).iter().any(|e| {
                    positional_key(e, schema, 0)
                        .zip(norm_pred.as_ref())
                        .is_some_and(|(a, b)| same_physical_expr(&a, b))
                })
            });
            if in_filter {
                return Enforced::Yes;
            }
            let (left_schema, right_schema) = (left.schema_ref(), right.schema_ref());
            let in_on = matches!(
                &norm_pred,
                Some(Expr::BinaryExpr {
                    left: pl,
                    op: BinaryOp::Eq,
                    right: pr,
                    ..
                }) if on.iter().any(|(a, b)| {
                    let Some((na, nb)) = positional_key(a, &left_schema, 0)
                        .zip(positional_key(b, &right_schema, left_schema.len()))
                    else {
                        return false;
                    };
                    (same_physical_expr(pl, &na) && same_physical_expr(pr, &nb))
                        || (same_physical_expr(pl, &nb) && same_physical_expr(pr, &na))
                })
            );
            if in_on {
                return Enforced::Yes;
            }
            let width = left.schema_ref().len();
            let mut result = Enforced::No;
            for (side, input) in [left, right].into_iter().enumerate() {
                if pred.any_expr(&mut |e| {
                    matches!(e, Expr::Column { .. })
                        && slot(e, schema).is_none_or(|i| usize::from(i >= width) != side)
                }) {
                    continue;
                }
                // A proof on either eligible input suffices for an inner join.
                match enforced_in_scope(
                    input,
                    proof,
                    scope,
                    pending_ctes,
                    cached_scope,
                    active_layer,
                    state,
                ) {
                    Enforced::Yes => return Enforced::Yes,
                    Enforced::Exhausted => result = Enforced::Exhausted,
                    Enforced::No => {}
                }
            }
            result
        }
        LogicalPlan::Union { inputs, schema, .. }
        | LogicalPlan::SetOperation { inputs, schema, .. } => {
            if inputs.is_empty() {
                return Enforced::No;
            }
            // A single miss settles the conjunction. Check leaves first so a
            // deep sibling cannot consume the budget before an obvious miss.
            let leaf = |p: &&LogicalPlan| {
                matches!(
                    p,
                    LogicalPlan::TableScan(_)
                        | LogicalPlan::Values { .. }
                        | LogicalPlan::CteRef { .. }
                        | LogicalPlan::EmptyRelation { .. }
                )
            };
            let branches = inputs
                .iter()
                .filter(leaf)
                .chain(inputs.iter().filter(|p| !leaf(p)));
            for branch in branches {
                #[cfg(test)]
                TEST_ENFORCED_BRANCHES.set(TEST_ENFORCED_BRANCHES.get() + 1);
                let target = branch.schema_ref();
                let result = if branch_matches_pred(pred, schema, &target) {
                    enforced_in_scope(
                        branch,
                        proof,
                        scope,
                        pending_ctes,
                        cached_scope,
                        active_layer,
                        state,
                    )
                } else {
                    if !state.reserve_copy(proof.bytes) {
                        return Enforced::Exhausted;
                    }
                    let Some(mapped) = map_columns(pred, |c| branch_column(c, schema, &target))
                    else {
                        return Enforced::No;
                    };
                    mapped_enforced(branch, mapped, scope, state)
                };
                if result != Enforced::Yes {
                    return result;
                }
            }
            Enforced::Yes
        }
        LogicalPlan::Distinct { input }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Window { input, .. } => enforced_in_scope(
            input,
            proof,
            scope,
            pending_ctes,
            cached_scope,
            active_layer,
            state,
        ),
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            default_groups,
            schema,
            ..
        } if default_groups.is_empty() && !group_exprs.is_empty() => {
            let replacement = |c: &Expr| group_exprs.get(slot(c, schema)?).map(unalias);
            match state.substitute(pred, replacement) {
                Ok(mapped) => mapped_enforced(input, mapped, scope, state),
                Err(result) => result,
            }
        }
        LogicalPlan::SubqueryAlias { input, .. } => {
            if !state.reserve_copy(proof.bytes) {
                return Enforced::Exhausted;
            }
            let schema = plan.schema_ref();
            let source = input.schema_ref();
            map_columns(pred, |c| resolved_col_ref(&source, slot(c, &schema)?))
                .map_or(Enforced::No, |mapped| {
                    mapped_enforced(input, mapped, scope, state)
                })
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let replacement = |c: &Expr| exprs.get(slot(c, schema)?).map(unalias);
            let direct = match state.substitute(pred, replacement) {
                Ok(mapped) => mapped_enforced(input, mapped, scope, state),
                Err(result) => result,
            };
            if direct != Enforced::No || !offset::may_invert(pred, schema, exprs) {
                return direct;
            }
            let mut undo = Vec::new();
            if let Some(layer) = cached_scope {
                layer.apply_to(active_layer, scope, &mut undo);
            }
            for ctes in pending_ctes {
                for def in *ctes {
                    let prev = scope.remove(&def.id);
                    undo.push((def.id, prev));
                    let mut props = LogicalProperties::in_scope_mut(&def.plan, scope);
                    props.infallible |= plan_is_infallible_in_scope_mut(&def.plan, scope);
                    scope.insert(def.id, props);
                }
            }
            let input_props = LogicalProperties::in_scope_mut(input, scope);
            let input_schema = input.schema_ref();
            let result = offset::inverse(pred, schema, exprs, input, &input_props).map_or(
                Enforced::No,
                |inv| {
                    if ProvenDomain::from_predicate(&inv, &input_schema).is_some_and(|(s, d)| {
                        input_props
                            .domain(s)
                            .is_some_and(|existing| existing.is_subset_of(&d))
                    }) {
                        Enforced::Yes
                    } else {
                        state.prove(input, &inv, scope, &[], None, None)
                    }
                },
            );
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
            result
        }
        LogicalPlan::WithCtes { ctes, body } => {
            if let Some(layer) = cached_scope
                && pending_ctes.is_empty()
                && layer.matches_ctes(ctes)
            {
                return enforced_in_scope(
                    body,
                    proof,
                    scope,
                    &[],
                    Some(layer),
                    active_layer,
                    state,
                );
            }
            let mut next = Vec::with_capacity(pending_ctes.len() + 1);
            next.extend_from_slice(pending_ctes);
            next.push(ctes.as_slice());
            enforced_in_scope(body, proof, scope, &next, cached_scope, active_layer, state)
        }
        LogicalPlan::Expand {
            input,
            projections,
            schema,
        } => {
            let source = input.schema_ref();
            let replacement = |c: &Expr| {
                super::predicate_pushdown::expand_invariant_slot(
                    projections,
                    slot(c, schema)?,
                    &source,
                )
            };
            match state.substitute(pred, replacement) {
                Ok(mapped) => mapped_enforced(input, mapped, scope, state),
                Err(result) => result,
            }
        }
        _ => Enforced::No,
    }
}

fn in_region(p: &LogicalPlan) -> bool {
    matches!(
        p,
        LogicalPlan::Filter { .. }
            | LogicalPlan::Join {
                join_type: JoinType::Inner | JoinType::Cross,
                ..
            }
    )
}

/// Two-pass O(N) analysis precomputing which CTE definitions in each `WithCtes`
/// node are reachable from the preserved side of a fallible outer/semi/anti/ASOF join,
/// plus precomputed per-node infallibility keyed by stable heap address.
pub(super) struct CteBlockAnalysis {
    blocked_by_with: HashMap<usize, HashSet<u64>>,
    node_safe: HashMap<usize, bool>,
    cross_eq_cache: HashMap<usize, HashMap<[usize; 4], bool>>,
    pub(super) bounds: offset::BoundsCache,
    schema_lens: HashMap<usize, usize>,
}

impl CteBlockAnalysis {
    pub(super) fn analyze(root: &LogicalPlan) -> Self {
        #[stacksafe::stacksafe]
        fn pass1_safe(
            plan: &LogicalPlan,
            in_subquery: bool,
            cte_safe: &mut SafeCtes,
            node_safe: &mut HashMap<usize, bool>,
            subquery_nodes: &mut Vec<usize>,
        ) -> bool {
            let ptr = plan as *const LogicalPlan as usize;
            if in_subquery {
                subquery_nodes.push(ptr);
            }
            if let LogicalPlan::WithCtes { ctes, body } = plan {
                let mut undo = Vec::with_capacity(ctes.len());
                let mut safe = true;
                for def in ctes {
                    let prev = cte_safe.remove(&def.id);
                    undo.push((def.id, prev));
                    let def_safe =
                        pass1_safe(&def.plan, in_subquery, cte_safe, node_safe, subquery_nodes);
                    safe &= def_safe;
                    if def_safe {
                        cte_safe.insert(def.id, Arc::new(def.plan.schema()));
                    }
                }
                let body_safe = pass1_safe(body, in_subquery, cte_safe, node_safe, subquery_nodes);
                for (id, prev) in undo.into_iter().rev() {
                    match prev {
                        Some(v) => {
                            cte_safe.insert(id, v);
                        }
                        None => {
                            cte_safe.remove(&id);
                        }
                    }
                }
                let total = safe && body_safe;
                node_safe.insert(ptr, total);
                return total;
            }
            super::cte::visit_direct_subqueries(plan, &mut |sub| {
                pass1_safe(sub, true, cte_safe, node_safe, subquery_nodes);
            });
            let mut children_safe = true;
            for child in plan.children() {
                children_safe &=
                    pass1_safe(child, in_subquery, cte_safe, node_safe, subquery_nodes);
            }
            let total = children_safe && node_is_infallible_bool(plan, cte_safe);
            node_safe.insert(ptr, total);
            total
        }

        #[stacksafe::stacksafe]
        fn pass2_mark(
            plan: &LogicalPlan,
            in_subquery: bool,
            blocked: bool,
            node_safe: &HashMap<usize, bool>,
            owner_of: &mut HashMap<u64, usize>,
            blocked_by_with: &mut HashMap<usize, HashSet<u64>>,
            subquery_ctes: &mut Vec<usize>,
        ) {
            if let LogicalPlan::WithCtes { ctes, body } = plan {
                let with_ptr = ctes.as_ptr() as usize;
                if in_subquery {
                    subquery_ctes.push(with_ptr);
                }
                blocked_by_with.entry(with_ptr).or_default();
                let mut undo = Vec::with_capacity(ctes.len());
                for def in ctes {
                    let prev = owner_of.insert(def.id, with_ptr);
                    undo.push((def.id, prev));
                }
                pass2_mark(
                    body,
                    in_subquery,
                    blocked,
                    node_safe,
                    owner_of,
                    blocked_by_with,
                    subquery_ctes,
                );
                for (def, (id, prev)) in ctes.iter().rev().zip(undo.into_iter().rev()) {
                    match prev {
                        Some(owner) => {
                            owner_of.insert(id, owner);
                        }
                        None => {
                            owner_of.remove(&id);
                        }
                    }
                    let def_blocked = blocked
                        || blocked_by_with
                            .get(&with_ptr)
                            .is_some_and(|s| s.contains(&def.id));
                    pass2_mark(
                        &def.plan,
                        in_subquery,
                        def_blocked,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                }
                return;
            }
            super::cte::visit_direct_subqueries(plan, &mut |sub| {
                pass2_mark(
                    sub,
                    true,
                    blocked,
                    node_safe,
                    owner_of,
                    blocked_by_with,
                    subquery_ctes,
                );
            });
            if let LogicalPlan::CteRef { id, .. } = plan {
                if blocked
                    && let Some(&owner) = owner_of.get(id)
                    && let Some(set) = blocked_by_with.get_mut(&owner)
                {
                    set.insert(*id);
                }
                return;
            }
            match plan {
                LogicalPlan::Join {
                    join_type: JoinType::Left | JoinType::LeftAnti,
                    left,
                    right,
                    ..
                }
                | LogicalPlan::AsofJoin { left, right, .. } => {
                    let right_safe = node_safe
                        .get(&(right.as_ref() as *const LogicalPlan as usize))
                        .copied()
                        .unwrap_or(false);
                    pass2_mark(
                        right,
                        in_subquery,
                        blocked,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                    pass2_mark(
                        left,
                        in_subquery,
                        blocked || !right_safe,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                }
                LogicalPlan::Join {
                    join_type: JoinType::Right,
                    left,
                    right,
                    ..
                } => {
                    let left_safe = node_safe
                        .get(&(left.as_ref() as *const LogicalPlan as usize))
                        .copied()
                        .unwrap_or(false);
                    pass2_mark(
                        left,
                        in_subquery,
                        blocked,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                    pass2_mark(
                        right,
                        in_subquery,
                        blocked || !left_safe,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                }
                LogicalPlan::Join { left, right, .. } => {
                    // Inner, Semi, Full, Cross, Mark, and Single joins can propagate
                    // or transfer constraints across sides; block CTE definitions on
                    // either side when the opposite side is fallible.
                    let left_safe = node_safe
                        .get(&(left.as_ref() as *const LogicalPlan as usize))
                        .copied()
                        .unwrap_or(false);
                    let right_safe = node_safe
                        .get(&(right.as_ref() as *const LogicalPlan as usize))
                        .copied()
                        .unwrap_or(false);
                    pass2_mark(
                        left,
                        in_subquery,
                        blocked || !right_safe,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                    pass2_mark(
                        right,
                        in_subquery,
                        blocked || !left_safe,
                        node_safe,
                        owner_of,
                        blocked_by_with,
                        subquery_ctes,
                    );
                }
                _ => {
                    for child in plan.children() {
                        pass2_mark(
                            child,
                            in_subquery,
                            blocked,
                            node_safe,
                            owner_of,
                            blocked_by_with,
                            subquery_ctes,
                        );
                    }
                }
            }
        }

        let mut cte_safe = HashMap::new();
        let mut node_safe = HashMap::new();
        let mut subquery_nodes = Vec::new();
        pass1_safe(
            root,
            false,
            &mut cte_safe,
            &mut node_safe,
            &mut subquery_nodes,
        );
        let mut owner_of = HashMap::new();
        let mut blocked_by_with = HashMap::new();
        let mut subquery_ctes = Vec::new();
        pass2_mark(
            root,
            false,
            false,
            &node_safe,
            &mut owner_of,
            &mut blocked_by_with,
            &mut subquery_ctes,
        );
        // Strip expression-subquery plan addresses after pass 2: rules only query main-tree
        // plan pointers, so discarding subquery addresses prevents stale entries if expression
        // folding or rewriting drops a subquery plan.
        for ptr in subquery_nodes {
            node_safe.remove(&ptr);
        }
        for with_ptr in subquery_ctes {
            blocked_by_with.remove(&with_ptr);
        }
        Self {
            blocked_by_with,
            node_safe,
            cross_eq_cache: HashMap::new(),
            bounds: offset::BoundsCache::default(),
            schema_lens: HashMap::new(),
        }
    }

    pub(super) fn is_blocked(&self, with_ptr: usize, cte_id: u64) -> bool {
        self.blocked_by_with
            .get(&with_ptr)
            .is_none_or(|set| set.contains(&cte_id))
    }

    pub(super) fn forget_with_ctes(&mut self, with_ptr: usize) {
        self.blocked_by_with.remove(&with_ptr);
    }

    pub(super) fn is_box_safe(&self, plan: &LogicalPlan) -> bool {
        self.node_safe
            .get(&(plan as *const LogicalPlan as usize))
            .copied()
            .unwrap_or(false)
    }

    pub(super) fn get_cross_eq(&self, ptr: usize, spans: &[usize; 4]) -> Option<bool> {
        self.cross_eq_cache.get(&ptr)?.get(spans).copied()
    }

    pub(super) fn set_cross_eq(&mut self, ptr: usize, spans: [usize; 4], val: bool) {
        self.cross_eq_cache
            .entry(ptr)
            .or_default()
            .insert(spans, val);
    }

    #[stacksafe::stacksafe]
    pub(super) fn cached_schema_len(&mut self, plan: &LogicalPlan) -> usize {
        let ptr = plan as *const LogicalPlan as usize;
        if let Some(&len) = self.schema_lens.get(&ptr) {
            return len;
        }
        let len = match plan {
            LogicalPlan::Join { schema, .. }
            | LogicalPlan::Project { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::SubqueryAlias { schema, .. }
            | LogicalPlan::Union { schema, .. }
            | LogicalPlan::SetOperation { schema, .. }
            | LogicalPlan::Values { schema, .. }
            | LogicalPlan::EmptyRelation { schema, .. }
            | LogicalPlan::Window { schema, .. }
            | LogicalPlan::Expand { schema, .. }
            | LogicalPlan::AsofJoin { schema, .. }
            | LogicalPlan::CteRef { schema, .. } => schema.len(),
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::TopN { input, .. }
            | LogicalPlan::Distinct { input } => self.cached_schema_len(input),
            LogicalPlan::WithCtes { body, .. } => self.cached_schema_len(body),
            _ => plan.schema_ref().len(),
        };
        self.schema_lens.insert(ptr, len);
        len
    }

    /// Taking or replacing a node invalidates every proof keyed by its address.
    pub(super) fn forget_node(&mut self, plan: &LogicalPlan) -> Option<bool> {
        let ptr = std::ptr::from_ref(plan) as usize;
        self.schema_lens.remove(&ptr);
        self.bounds.forget_node(ptr);
        #[cfg(test)]
        TEST_CROSS_INVALIDATE_STEPS.with(|c| c.set(c.get() + 1));
        self.cross_eq_cache.remove(&ptr);
        self.node_safe.remove(&ptr)
    }

    pub(super) fn set_node_safe(&mut self, plan: &LogicalPlan, safe: bool) {
        self.node_safe
            .insert(plan as *const LogicalPlan as usize, safe);
    }

    #[stacksafe::stacksafe]
    pub(super) fn forget_subtree(&mut self, plan: &LogicalPlan) {
        self.forget_node(plan);
        if let LogicalPlan::WithCtes { ctes, .. } = plan {
            self.blocked_by_with.remove(&(ctes.as_ptr() as usize));
        }
        super::cte::visit_direct_subqueries(plan, &mut |sub| self.forget_subtree(sub));
        for child in plan.children() {
            self.forget_subtree(child);
        }
    }

    #[stacksafe::stacksafe]
    pub(super) fn is_safe_plan(&mut self, plan: &LogicalPlan, scope: &mut Scope) -> bool {
        let ptr = plan as *const LogicalPlan as usize;
        if let Some(&safe) = self.node_safe.get(&ptr) {
            return safe;
        }
        #[cfg(test)]
        TEST_SAFETY_FALLBACK_NODES.with(|c| c.set(c.get() + 1));
        let safe = if let LogicalPlan::WithCtes { ctes, body } = plan {
            let mut undo = Vec::with_capacity(ctes.len());
            let mut all_safe = true;
            for def in ctes {
                let prev = scope.remove(&def.id);
                undo.push((def.id, prev));
                let def_safe = self.is_safe_plan(&def.plan, scope);
                all_safe &= def_safe;
                let props = LogicalProperties {
                    schema: Some(Arc::new(def.plan.schema())),
                    infallible: def_safe,
                    ..Default::default()
                };
                scope.insert(def.id, props);
            }
            let body_safe = self.is_safe_plan(body, scope);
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
            all_safe && body_safe
        } else if let LogicalPlan::Filter { input, predicate } = plan {
            expr_is_infallible(predicate, Some(&input.schema_ref()))
                && self.is_safe_plan(input, scope)
        } else {
            node_is_infallible(plan, scope)
                && plan
                    .children()
                    .into_iter()
                    .all(|child| self.is_safe_plan(child, scope))
        };
        self.node_safe.insert(ptr, safe);
        safe
    }
}

fn is_boundary_node(p: &LogicalPlan) -> bool {
    matches!(
        p,
        LogicalPlan::SubqueryAlias { .. }
            | LogicalPlan::Union { .. }
            | LogicalPlan::SetOperation { .. }
            | LogicalPlan::Distinct { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::WithCtes { .. }
            | LogicalPlan::Project { .. }
            | LogicalPlan::Aggregate { .. }
            | LogicalPlan::Expand { .. }
    )
}

fn domain_contains_point(domain: &ProvenDomain, pt: &ScalarValue) -> bool {
    let before = DomainCut::Before(pt.clone());
    let after = DomainCut::After(pt.clone());
    domain
        .ranges()
        .binary_search_by(|r| {
            if r.end().cmp_cut(&before).is_le() {
                std::cmp::Ordering::Less
            } else if r.start().cmp_cut(&after).is_ge() {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_ok()
}

fn widen_integer_cut(cut: &DomainCut, dst_dt: &DataType) -> Option<DomainCut> {
    match cut {
        DomainCut::Start => Some(DomainCut::Start),
        DomainCut::End => Some(DomainCut::End),
        DomainCut::Before(v) => Some(DomainCut::Before(
            ScalarValue::from_integer(v.as_integer()?, dst_dt).ok()?,
        )),
        DomainCut::After(v) => Some(DomainCut::After(
            ScalarValue::from_integer(v.as_integer()?, dst_dt).ok()?,
        )),
    }
}

fn widen_integer_domain(d: &ProvenDomain, dst_dt: &DataType) -> Option<ProvenDomain> {
    let mut ranges = Vec::with_capacity(d.ranges().len());
    for r in d.ranges() {
        let lo = widen_integer_cut(r.start(), dst_dt)?;
        let hi = widen_integer_cut(r.end(), dst_dt)?;
        ranges.push(ValueRange::new(lo, hi)?);
    }
    ValueDomain::try_from_parts(dst_dt.clone(), ranges, d.may_be_null(), false)
        .ok()
        .map(ProvenDomain::new)
}

#[derive(Clone, Default)]
struct ExactSlotDomain {
    base: Option<Rc<ProvenDomain>>,
    // Immutable shared layers avoid copying large parent exclusion sets when
    // individual projected aliases receive their own `c_i <> val_i` filters.
    excluded_layers: Vec<Rc<HashSet<ScalarValue>>>,
    excludes_null: bool,
    excludes_nan: bool,
    overflow: bool,
}

impl ExactSlotDomain {
    const MAX_EXCLUDED_LAYERS: usize = 8;

    fn excluded_len(&self) -> usize {
        self.excluded_layers.iter().map(|s| s.len()).sum()
    }

    fn contains_excluded(&self, pt: &ScalarValue) -> bool {
        self.excluded_layers.iter().any(|s| s.contains(pt))
    }

    fn insert_excluded(&mut self, pt: ScalarValue) {
        if self.contains_excluded(&pt) {
            return;
        }
        if let Some(last) = self.excluded_layers.last_mut()
            && Rc::strong_count(last) == 1
        {
            Rc::make_mut(last).insert(pt);
            return;
        }
        if self.excluded_layers.len() < Self::MAX_EXCLUDED_LAYERS {
            let mut set = HashSet::new();
            set.insert(pt);
            self.excluded_layers.push(Rc::new(set));
        } else {
            self.overflow = true;
        }
    }

    fn cost(&self) -> usize {
        self.excluded_len() + self.base.as_ref().map_or(0, |b| b.ranges().len()) + 1
    }

    fn record_domain(&mut self, d: ProvenDomain) -> usize {
        if self.overflow {
            return 0;
        }
        let before = self.cost();
        let comp = d.complement();
        if !comp.ranges().is_empty() && comp.ranges().iter().all(|r| r.exact_point().is_some()) {
            for r in comp.ranges() {
                if let Some(pt) = r.exact_point() {
                    self.insert_excluded(pt.clone());
                    if self.overflow {
                        return 0;
                    }
                }
            }
            if !d.may_be_null() {
                self.excludes_null = true;
            }
            if !d.may_be_nan() {
                self.excludes_nan = true;
            }
            return self.cost().saturating_sub(before);
        }
        // This cache answers exact implication queries. A widened base
        // would lose evidence, so use the bounded fallback on overflow.
        if d.ranges().len() > MAX_DOMAIN_RANGES {
            self.overflow = true;
            return 0;
        }
        let merged = if let Some(old) = &self.base {
            if old.is_subset_of(&d) {
                return 0;
            }
            old.intersect(&d)
        } else {
            d
        };
        if merged.ranges().len() > MAX_DOMAIN_RANGES {
            self.overflow = true;
        } else {
            self.base = Some(Rc::new(merged));
        }
        self.cost().saturating_sub(before)
    }

    fn implies(
        &self,
        candidate: &ProvenDomain,
        props_domain: Option<&ProvenDomain>,
    ) -> Option<bool> {
        #[cfg(test)]
        TEST_IMPLIES_CALLS.with(|c| c.set(c.get() + 1));
        if self.overflow {
            return None;
        }
        let dt = candidate.data_type();
        let comp = candidate.complement();
        let null_ok = candidate.may_be_null()
            || self.excludes_null
            || props_domain.is_some_and(|p| !p.may_be_null())
            || self.base.as_ref().is_some_and(|b| !b.may_be_null());
        let nan_ok = candidate.may_be_nan()
            || self.excludes_nan
            || props_domain.is_some_and(|p| !p.may_be_nan())
            || self.base.as_ref().is_some_and(|b| !b.may_be_nan());
        if !null_ok || !nan_ok {
            return Some(false);
        }
        if !comp.ranges().is_empty() && comp.ranges().iter().all(|r| r.exact_point().is_some()) {
            let all_excluded = comp.ranges().iter().all(|r| {
                r.exact_point().is_some_and(|pt| {
                    self.contains_excluded(pt)
                        || props_domain.is_some_and(|p| !domain_contains_point(p, pt))
                        || self
                            .base
                            .as_ref()
                            .is_some_and(|b| !domain_contains_point(b, pt))
                })
            });
            return Some(all_excluded);
        }
        let gap = match (self.base.as_deref(), props_domain) {
            (Some(b), Some(p)) => b.intersect(p).intersect(&comp),
            (Some(b), None) => b.intersect(&comp),
            (None, Some(p)) => p.intersect(&comp),
            (None, None) => comp,
        };
        let excluded_total = self.excluded_len();
        let ranges_ok = gap
            .ranges()
            .iter()
            .all(|r| r.all_discrete_points(dt, excluded_total, |pt| self.contains_excluded(pt)));
        Some(ranges_ok)
    }

    fn widen_integer(&self, dst_dt: &DataType) -> Option<Self> {
        #[cfg(test)]
        TEST_WIDEN_CALLS.with(|c| c.set(c.get() + 1));
        let base = match self.base.as_deref() {
            Some(b) => Some(Rc::new(widen_integer_domain(b, dst_dt)?)),
            None => None,
        };
        let total = self.excluded_len();
        let excluded_layers = if total == 0 {
            Vec::new()
        } else {
            let mut widened = HashSet::with_capacity(total);
            for layer in &self.excluded_layers {
                for pt in layer.iter() {
                    widened.insert(ScalarValue::from_integer(pt.as_integer()?, dst_dt).ok()?);
                }
            }
            vec![Rc::new(widened)]
        };
        Some(Self {
            base,
            excluded_layers,
            excludes_null: self.excludes_null,
            excludes_nan: false,
            overflow: self.overflow,
        })
    }
}

#[derive(Clone, Default)]
struct ExactDomainMap {
    shift: isize,
    total_cost: usize,
    slots: HashMap<isize, Rc<ExactSlotDomain>>,
}

impl ExactDomainMap {
    fn slot_entry(&self, slot: usize) -> Option<&Rc<ExactSlotDomain>> {
        self.slots.get(&(slot as isize - self.shift))
    }

    fn record(&mut self, slot: usize, d: ProvenDomain) {
        let key = slot as isize - self.shift;
        let entry = self.slots.entry(key).or_default();
        self.total_cost += Rc::make_mut(entry).record_domain(d);
    }

    fn collect_multi_domains(predicate: &Expr, schema: &Schema) -> Vec<(usize, ProvenDomain)> {
        let mut out = Vec::new();
        for term in split_conjunction(predicate.clone()) {
            if let Some((i, d)) = ProvenDomain::from_predicate(&term, schema)
                && d.ranges().len() > 1
            {
                out.push((i, d));
            }
        }
        out
    }

    fn absorb_disjoint(&mut self, other: Self, offset: usize) {
        if other.slots.is_empty() {
            return;
        }
        let other_shift = other.shift + offset as isize;
        let delta = other_shift - self.shift;
        self.total_cost += other.total_cost;
        for (k, entry) in other.slots {
            self.slots.insert(k + delta, entry);
        }
    }
}

#[derive(Clone)]
struct DeferredList<T> {
    shift: isize,
    items: Vec<(isize, T)>,
}

impl<T> Default for DeferredList<T> {
    fn default() -> Self {
        Self {
            shift: 0,
            items: Vec::new(),
        }
    }
}

impl<T> DeferredList<T> {
    fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    fn push(&mut self, slot: usize, item: T) {
        self.items.push((slot as isize - self.shift, item));
    }

    fn extend_unshifted(&mut self, iter: impl IntoIterator<Item = (usize, T)>) {
        for (slot, item) in iter {
            self.push(slot, item);
        }
    }

    fn merge_disjoint(mut left: Self, mut right: Self, lw: usize) -> Self {
        if right.is_empty() {
            return left;
        }
        if left.is_empty() {
            right.shift += lw as isize;
            return right;
        }
        right.shift += lw as isize;
        if left.items.len() >= right.items.len() {
            let delta = right.shift - left.shift;
            left.items
                .extend(right.items.into_iter().map(|(s, v)| (s + delta, v)));
            left
        } else {
            let delta = left.shift - right.shift;
            right
                .items
                .extend(left.items.into_iter().map(|(s, v)| (s + delta, v)));
            right
        }
    }

    fn drain_resolved(&mut self) -> impl Iterator<Item = (usize, T)> + '_ {
        let shift = self.shift;
        self.shift = 0;
        self.items
            .drain(..)
            .map(move |(s, v)| ((s + shift) as usize, v))
    }
}

#[derive(Clone, Default)]
struct EnforcedFacts {
    has_any_filter: bool,
    opaque_single: Option<Rc<Vec<bool>>>,
    opaque_multi: Option<Rc<Vec<bool>>>,
    exact: Option<Rc<ExactDomainMap>>,
    // Accumulated while deferred inside a region so `Rc<ExactDomainMap>` cached in `PropArena`
    // is never deep-cloned before `arena.truncate(mark)` releases its references.
    deferred_bases: DeferredList<Rc<ExactDomainMap>>,
    pending: DeferredList<ProvenDomain>,
}

impl EnforcedFacts {
    fn flush(&mut self) {
        if self.deferred_bases.is_empty() && self.pending.is_empty() {
            return;
        }
        let mut bases: Vec<(usize, Rc<ExactDomainMap>)> =
            self.deferred_bases.drain_resolved().collect();
        if let Some(base) = self.exact.take() {
            bases.push((0, base));
        }
        let mut map = if bases.is_empty() {
            ExactDomainMap::default()
        } else {
            let best_idx = bases
                .iter()
                .enumerate()
                .max_by_key(|(_, (_, m))| m.total_cost)
                .map(|(i, _)| i)
                .unwrap_or(0);
            let (best_off, best_rc) = bases.swap_remove(best_idx);
            let mut primary = Rc::unwrap_or_clone(best_rc);
            primary.shift += best_off as isize;
            for (off, rc) in bases {
                primary.absorb_disjoint(Rc::unwrap_or_clone(rc), off);
            }
            primary
        };
        for (slot, d) in self.pending.drain_resolved() {
            map.record(slot, d);
        }
        self.exact = (!map.slots.is_empty()).then(|| Rc::new(map));
    }
}

/// Flat arena storing cached properties ONLY for boundary nodes (None for in-region Filter/Join
/// nodes) so deep chains neither retain duplicate copies nor recurse on drop.
struct PropEntry {
    props: Option<Rc<LogicalProperties>>,
    cte_scope: Option<Rc<ScopeLayer>>,
    variant_facts: Option<Rc<VariantFacts>>,
    enforced: EnforcedFacts,
    children: Vec<Option<usize>>,
}

#[derive(Default)]
struct PropArena {
    entries: Vec<PropEntry>,
}

impl PropArena {
    fn push(
        &mut self,
        props: Option<Rc<LogicalProperties>>,
        children: Vec<Option<usize>>,
    ) -> usize {
        self.push_full(props, None, None, EnforcedFacts::default(), children)
    }

    fn push_full(
        &mut self,
        props: Option<Rc<LogicalProperties>>,
        cte_scope: Option<Rc<ScopeLayer>>,
        variant_facts: Option<Rc<VariantFacts>>,
        enforced: EnforcedFacts,
        children: Vec<Option<usize>>,
    ) -> usize {
        let id = self.entries.len();
        self.entries.push(PropEntry {
            props,
            cte_scope,
            variant_facts,
            enforced,
            children,
        });
        id
    }

    fn truncate(&mut self, len: usize) {
        self.entries.truncate(len);
    }
}

#[derive(Clone, Copy)]
struct PropView<'a> {
    arena: &'a PropArena,
    node: Option<usize>,
}

impl<'a> PropView<'a> {
    fn root(arena: &'a PropArena, node: Option<usize>) -> Self {
        Self { arena, node }
    }

    fn empty(arena: &'a PropArena) -> Self {
        Self::root(arena, None)
    }

    fn entry(&self) -> Option<&'a PropEntry> {
        self.node.and_then(|id| self.arena.entries.get(id))
    }

    fn props(&self) -> Option<&'a LogicalProperties> {
        self.entry().and_then(|e| e.props.as_deref())
    }

    fn schema(&self) -> Option<&'a Schema> {
        self.props()?.schema.as_deref()
    }

    fn cte_scope(&self) -> Option<Rc<ScopeLayer>> {
        self.entry()
            .and_then(|e| e.cte_scope.as_ref().map(Rc::clone))
    }

    fn variant_facts(&self) -> Option<&'a VariantFacts> {
        self.entry().and_then(|e| e.variant_facts.as_deref())
    }

    fn slot_opaque_single(&self, slot: usize) -> Option<bool> {
        let entry = self.entry()?;
        entry.props.as_ref()?;
        Some(
            entry
                .enforced
                .opaque_single
                .as_deref()
                .and_then(|v| v.get(slot).copied())
                .unwrap_or(false),
        )
    }

    fn slot_opaque_multi(&self, slot: usize) -> Option<bool> {
        let entry = self.entry()?;
        entry.props.as_ref()?;
        Some(
            entry
                .enforced
                .opaque_multi
                .as_deref()
                .and_then(|v| v.get(slot).copied())
                .unwrap_or(false),
        )
    }

    fn exact_domains(&self) -> Option<&'a ExactDomainMap> {
        self.entry().and_then(|e| e.enforced.exact.as_deref())
    }

    fn child(&self, index: usize) -> Self {
        let child_node = self
            .entry()
            .and_then(|e| e.children.get(index).copied().flatten());
        Self {
            arena: self.arena,
            node: child_node,
        }
    }
}

struct PropagateOut {
    plan: Transformed<LogicalPlan>,
    safe: bool,
    props: LogicalProperties,
    schema: Arc<Schema>,
    cache_id: Option<usize>,
    variant_facts: VariantFacts,
    cte_scope: Option<Rc<ScopeLayer>>,
    enforced: EnforcedFacts,
}

fn concat_opaque(
    lo: Option<Rc<Vec<bool>>>,
    ro: Option<Rc<Vec<bool>>>,
    lw: usize,
    rw: usize,
) -> Option<Rc<Vec<bool>>> {
    match (lo, ro) {
        (None, None) => None,
        (lo, ro) => {
            let mut out = vec![false; lw + rw];
            if let Some(lv) = lo {
                for (dst, &src) in out[..lw].iter_mut().zip(lv.iter()) {
                    *dst = src;
                }
            }
            if let Some(rv) = ro {
                for (dst, &src) in out[lw..].iter_mut().zip(rv.iter()) {
                    *dst = src;
                }
            }
            Some(Rc::new(out))
        }
    }
}

fn derive_enforced_state(
    plan: &LogicalPlan,
    child_states: Vec<EnforcedFacts>,
    child_schemas: &[Arc<Schema>],
    out_schema: &Schema,
    defer: bool,
) -> EnforcedFacts {
    match plan {
        LogicalPlan::Filter { predicate, .. } => {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            st.has_any_filter = true;
            st.pending
                .extend_unshifted(ExactDomainMap::collect_multi_domains(predicate, out_schema));
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Join {
            join_type: JoinType::Inner | JoinType::Cross,
            on,
            filter,
            ..
        } => {
            let mut iter = child_states.into_iter();
            let mut left = iter.next().unwrap_or_default();
            let mut right = iter.next().unwrap_or_default();
            let any_f =
                left.has_any_filter || right.has_any_filter || filter.is_some() || !on.is_empty();
            let lw = child_schemas.first().map_or(0, |s| s.len());
            let rw = child_schemas.get(1).map_or(0, |s| s.len());
            let opaque_single = concat_opaque(left.opaque_single, right.opaque_single, lw, rw);
            let opaque_multi = concat_opaque(left.opaque_multi, right.opaque_multi, lw, rw);
            if let Some(lb) = left.exact.take() {
                left.deferred_bases.push(0, lb);
            }
            if let Some(rb) = right.exact.take() {
                right.deferred_bases.push(0, rb);
            }
            let deferred_bases =
                DeferredList::merge_disjoint(left.deferred_bases, right.deferred_bases, lw);
            let mut pending = DeferredList::merge_disjoint(left.pending, right.pending, lw);
            if let Some(f) = filter {
                pending.extend_unshifted(ExactDomainMap::collect_multi_domains(f, out_schema));
            }
            let mut st = EnforcedFacts {
                has_any_filter: any_f,
                opaque_single,
                opaque_multi,
                exact: None,
                deferred_bases,
                pending,
            };
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Distinct { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Window { .. }
        | LogicalPlan::SubqueryAlias { .. } => {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Project { exprs, .. } => {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            if !st.has_any_filter {
                return EnforcedFacts::default();
            }
            st.flush();
            let src_schema = child_schemas.first().map(Arc::as_ref);
            let mut mapped_src = Vec::with_capacity(exprs.len());
            for (idx, expr) in exprs.iter().enumerate() {
                let inner = unalias(expr);
                let out_field = out_schema.fields.get(idx);
                let mapping = if matches!(inner, Expr::Column { .. })
                    && let Some(src) = src_schema.and_then(|s| slot(inner, s))
                    && let Some((sf, of)) =
                        src_schema.and_then(|s| s.fields.get(src)).zip(out_field)
                    && sf.data_type == of.data_type
                {
                    Some((src, false))
                } else if let Expr::Cast {
                    expr: cast_in,
                    data_type: cast_dt,
                } = inner
                    && let inner_col = unalias(cast_in)
                    && matches!(inner_col, Expr::Column { .. })
                    && let Some(src) = src_schema.and_then(|s| slot(inner_col, s))
                    && let Some((sf, of)) =
                        src_schema.and_then(|s| s.fields.get(src)).zip(out_field)
                    && *cast_dt == of.data_type
                    && sf.data_type.is_integer()
                    && of.data_type.is_integer()
                    && sf.data_type.widens_to(&of.data_type)
                {
                    Some((src, true))
                } else {
                    None
                };
                mapped_src.push(mapping);
            }
            let old_map = st.exact.as_deref();
            let mut widened_cache =
                HashMap::<(usize, DataType), Option<Rc<ExactSlotDomain>>>::new();
            let mut new_slots = HashMap::<isize, Rc<ExactSlotDomain>>::new();
            let mut new_cost = 0usize;
            let mut out_single = Vec::with_capacity(exprs.len());
            let mut out_multi = Vec::with_capacity(exprs.len());
            let mut any_opaque_single = false;
            let mut any_opaque_multi = false;
            for (idx, mapping) in mapped_src.into_iter().enumerate() {
                let (is_single, is_multi) = if let Some((src, is_widen)) = mapping {
                    let s_op = is_widen
                        || st
                            .opaque_single
                            .as_deref()
                            .and_then(|v| v.get(src).copied())
                            .unwrap_or(false);
                    let src_m_op = st
                        .opaque_multi
                        .as_deref()
                        .and_then(|v| v.get(src).copied())
                        .unwrap_or(false);
                    let m_op = is_widen || src_m_op;
                    if let Some(old) = old_map
                        && let Some(dom) = old.slots.get(&(src as isize - old.shift))
                    {
                        if is_widen {
                            let dst_dt = out_schema.field(idx).data_type.clone();
                            let widened = widened_cache
                                .entry((Rc::as_ptr(dom) as usize, dst_dt.clone()))
                                .or_insert_with(|| dom.widen_integer(&dst_dt).map(Rc::new))
                                .clone();
                            if let Some(w) = widened {
                                new_cost = new_cost.saturating_add(w.cost());
                                new_slots.insert(idx as isize, w);
                            }
                        } else {
                            new_cost = new_cost.saturating_add(dom.cost());
                            new_slots.insert(idx as isize, Rc::clone(dom));
                        }
                    }
                    (s_op, m_op)
                } else {
                    (true, true)
                };
                any_opaque_single |= is_single;
                any_opaque_multi |= is_multi;
                out_single.push(is_single);
                out_multi.push(is_multi);
            }
            let exact = (!new_slots.is_empty()).then(|| {
                Rc::new(ExactDomainMap {
                    shift: 0,
                    total_cost: new_cost,
                    slots: new_slots,
                })
            });
            EnforcedFacts {
                has_any_filter: true,
                opaque_single: any_opaque_single.then(|| Rc::new(out_single)),
                opaque_multi: any_opaque_multi.then(|| Rc::new(out_multi)),
                exact,
                deferred_bases: DeferredList::default(),
                pending: DeferredList::default(),
            }
        }
        LogicalPlan::Aggregate { .. }
        | LogicalPlan::Expand { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::SetOperation { .. } => {
            let any_f = child_states.iter().any(|s| s.has_any_filter);
            let all_opaque = any_f.then(|| Rc::new(vec![true; out_schema.len()]));
            EnforcedFacts {
                has_any_filter: any_f,
                opaque_single: all_opaque.clone(),
                opaque_multi: all_opaque,
                exact: None,
                deferred_bases: DeferredList::default(),
                pending: DeferredList::default(),
            }
        }
        _ => EnforcedFacts::default(),
    }
}

#[derive(Clone, Copy)]
struct PropagateFlags {
    defer: bool,
    keep_cache: bool,
    allow_ineq: bool,
}

struct RewriteCtx<'a> {
    scope: &'a mut Scope,
    scope_layer: Option<&'a ScopeLayer>,
    safe: bool,
    allow_ineq: bool,
    inputs: &'a [bool],
    props: Option<&'a LogicalProperties>,
    child_props: &'a mut [LogicalProperties],
    view: PropView<'a>,
}

fn derive_rewritten_props(
    rewritten: &LogicalPlan,
    orig_props: LogicalProperties,
    orig_schema: &Schema,
    scope: &mut Scope,
) -> LogicalProperties {
    match rewritten {
        LogicalPlan::EmptyRelation { .. } => LogicalProperties::from_children(rewritten, vec![]),
        LogicalPlan::Filter { .. } => LogicalProperties::from_children_with_schemas(
            rewritten,
            vec![orig_props],
            &[orig_schema],
        ),
        _ => LogicalProperties::in_scope_mut(rewritten, scope),
    }
}

pub(super) fn derive_node_props(
    plan: &LogicalPlan,
    scope: &Scope,
    child_props: Vec<LogicalProperties>,
) -> LogicalProperties {
    if let LogicalPlan::CteRef { id, schema } = plan {
        return scope
            .get(id)
            .unwrap_or(&LogicalProperties::default())
            .for_cte_consumer(schema);
    }
    LogicalProperties::from_children(plan, child_props)
}

pub(super) fn derive_node_props_with_schemas(
    plan: &LogicalPlan,
    scope: &Scope,
    child_props: Vec<LogicalProperties>,
    child_schemas: &[Arc<Schema>],
) -> LogicalProperties {
    if matches!(plan, LogicalPlan::CteRef { .. }) {
        return derive_node_props(plan, scope, child_props);
    }
    let refs: Vec<&Schema> = child_schemas.iter().map(Arc::as_ref).collect();
    LogicalProperties::from_children_with_schemas(plan, child_props, &refs)
}

#[stacksafe::stacksafe]
fn propagate(
    mut plan: LogicalPlan,
    scope: &mut Scope,
    scope_layer: Option<&Rc<ScopeLayer>>,
    flags: PropagateFlags,
    analysis: &CteBlockAnalysis,
    arena: &mut PropArena,
    rewrite: &mut impl FnMut(
        LogicalPlan,
        RewriteCtx<'_>,
    ) -> Result<Transformed<LogicalPlan>, goose_ir::IrError>,
) -> Result<PropagateOut, goose_ir::IrError> {
    let mark = arena.entries.len();
    if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
        let with_ptr = ctes.as_ptr() as usize;
        let layer_map = Rc::new(std::cell::RefCell::new(ScopeLog::with_capacity(ctes.len())));
        let mut step = 0usize;
        let mut undo = Vec::with_capacity(ctes.len());
        let outcome = (|| -> Result<_, goose_ir::IrError> {
            let mut changed = false;
            let mut safe = true;
            for (idx, def) in ctes.iter_mut().enumerate() {
                let prev = scope.remove(&def.id);
                undo.push((def.id, prev));
                let cur_layer = if idx == 0 && scope_layer.is_none() {
                    None
                } else {
                    layer_map
                        .borrow_mut()
                        .entry(def.id)
                        .or_default()
                        .push((step, None));
                    step += 1;
                    Some(Rc::new(ScopeLayer {
                        parent: scope_layer.map(Rc::clone),
                        map: Rc::clone(&layer_map),
                        limit: step,
                        def_count: idx,
                    }))
                };
                let cte_ineq = flags.allow_ineq && !analysis.is_blocked(with_ptr, def.id);
                let out = propagate(
                    def.plan.take(),
                    scope,
                    cur_layer.as_ref(),
                    PropagateFlags {
                        defer: false,
                        keep_cache: false,
                        allow_ineq: cte_ineq,
                    },
                    analysis,
                    arena,
                    rewrite,
                )?;
                safe &= out.safe;
                def.plan = out.plan.data;
                changed |= out.plan.transformed;
                let mut def_props = out.props;
                def_props.infallible |= out.safe;
                layer_map
                    .borrow_mut()
                    .entry(def.id)
                    .or_default()
                    .push((step, Some(Rc::new(def_props.clone()))));
                step += 1;
                scope.insert(def.id, def_props);
            }
            let layer = Rc::new(ScopeLayer {
                parent: scope_layer.map(Rc::clone),
                map: Rc::clone(&layer_map),
                limit: step,
                def_count: ctes.len(),
            });
            let body_out = propagate(
                body.take(),
                scope,
                Some(&layer),
                PropagateFlags {
                    defer: false,
                    keep_cache: false,
                    allow_ineq: flags.allow_ineq,
                },
                analysis,
                arena,
                rewrite,
            )?;
            **body = body_out.plan.data;
            let mut body_props = body_out.props;
            body_props.infallible &= safe;
            let cte_scope = Some(Rc::clone(&layer));
            let body_schema = body_out.schema;
            let body_enforced = body_out.enforced;
            arena.truncate(mark);
            let cache_id = flags.keep_cache.then(|| {
                arena.push_full(
                    Some(Rc::new(body_props.clone())),
                    cte_scope.clone(),
                    None,
                    body_enforced.clone(),
                    Vec::new(),
                )
            });
            Ok((
                changed || body_out.plan.transformed,
                safe && body_out.safe,
                body_props,
                body_schema,
                cache_id,
                cte_scope,
                body_enforced,
            ))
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
        let (transformed, safe, props, schema, cache_id, cte_scope, enforced) = outcome?;
        return Ok(PropagateOut {
            plan: Transformed {
                data: plan,
                transformed,
            },
            safe,
            props,
            schema,
            cache_id,
            variant_facts: VariantFacts::default(),
            cte_scope,
            enforced,
        });
    }
    // Evaluate the non-preserved side of outer/semi/anti/ASOF joins first so its bottom-up
    // infallibility and LogicalProperties feed `propagate_key_bounds` in O(N) total time.
    match &mut plan {
        LogicalPlan::Join {
            join_type: JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti,
            left,
            right,
            ..
        }
        | LogicalPlan::AsofJoin { left, right, .. } => {
            let r_out = propagate(
                right.take(),
                scope,
                scope_layer,
                PropagateFlags {
                    defer: false,
                    keep_cache: false,
                    allow_ineq: flags.allow_ineq,
                },
                analysis,
                arena,
                rewrite,
            )?;
            **right = r_out.plan.data;
            let l_out = propagate(
                left.take(),
                scope,
                scope_layer,
                PropagateFlags {
                    defer: false,
                    keep_cache: false,
                    allow_ineq: flags.allow_ineq && r_out.safe,
                },
                analysis,
                arena,
                rewrite,
            )?;
            **left = l_out.plan.data;
            let safe = l_out.safe && r_out.safe && node_is_infallible(&plan, scope);
            let mut child_props = vec![l_out.props, r_out.props];
            let mut result = rewrite(
                plan,
                RewriteCtx {
                    scope,
                    scope_layer: scope_layer.map(Rc::as_ref),
                    safe,
                    allow_ineq: flags.allow_ineq,
                    inputs: &[l_out.safe, r_out.safe],
                    props: None,
                    child_props: &mut child_props,
                    view: PropView::empty(arena),
                },
            )?;
            let props = LogicalProperties::from_children_with_schemas(
                &result.data,
                child_props,
                &[&l_out.schema, &r_out.schema],
            );
            let schema = props.schema.clone().expect("derived schema");
            result.transformed |= l_out.plan.transformed || r_out.plan.transformed;
            arena.truncate(mark);
            return Ok(PropagateOut {
                plan: result,
                safe,
                props,
                schema,
                cache_id: None,
                variant_facts: VariantFacts::default(),
                cte_scope: None,
                enforced: EnforcedFacts::default(),
            });
        }
        LogicalPlan::Join {
            join_type: JoinType::Right,
            left,
            right,
            ..
        } => {
            let l_out = propagate(
                left.take(),
                scope,
                scope_layer,
                PropagateFlags {
                    defer: false,
                    keep_cache: false,
                    allow_ineq: flags.allow_ineq,
                },
                analysis,
                arena,
                rewrite,
            )?;
            **left = l_out.plan.data;
            let r_out = propagate(
                right.take(),
                scope,
                scope_layer,
                PropagateFlags {
                    defer: false,
                    keep_cache: false,
                    allow_ineq: flags.allow_ineq && l_out.safe,
                },
                analysis,
                arena,
                rewrite,
            )?;
            **right = r_out.plan.data;
            let safe = l_out.safe && r_out.safe && node_is_infallible(&plan, scope);
            let mut child_props = vec![l_out.props, r_out.props];
            let mut result = rewrite(
                plan,
                RewriteCtx {
                    scope,
                    scope_layer: scope_layer.map(Rc::as_ref),
                    safe,
                    allow_ineq: flags.allow_ineq,
                    inputs: &[l_out.safe, r_out.safe],
                    props: None,
                    child_props: &mut child_props,
                    view: PropView::empty(arena),
                },
            )?;
            let props = LogicalProperties::from_children_with_schemas(
                &result.data,
                child_props,
                &[&l_out.schema, &r_out.schema],
            );
            let schema = props.schema.clone().expect("derived schema");
            result.transformed |= l_out.plan.transformed || r_out.plan.transformed;
            arena.truncate(mark);
            return Ok(PropagateOut {
                plan: result,
                safe,
                props,
                schema,
                cache_id: None,
                variant_facts: VariantFacts::default(),
                cte_scope: None,
                enforced: EnforcedFacts::default(),
            });
        }
        LogicalPlan::Join {
            join_type: JoinType::Full,
            left,
            right,
            ..
        } => {
            let l_safe_pre = analysis.is_box_safe(left);
            let r_safe_pre = analysis.is_box_safe(right);
            let l_out = propagate(
                left.take(),
                scope,
                scope_layer,
                PropagateFlags {
                    defer: false,
                    keep_cache: false,
                    allow_ineq: flags.allow_ineq && r_safe_pre,
                },
                analysis,
                arena,
                rewrite,
            )?;
            **left = l_out.plan.data;
            let r_out = propagate(
                right.take(),
                scope,
                scope_layer,
                PropagateFlags {
                    defer: false,
                    keep_cache: false,
                    allow_ineq: flags.allow_ineq && l_safe_pre,
                },
                analysis,
                arena,
                rewrite,
            )?;
            **right = r_out.plan.data;
            let safe = l_out.safe && r_out.safe && node_is_infallible(&plan, scope);
            let child_props = vec![l_out.props, r_out.props];
            let props = LogicalProperties::from_children_with_schemas(
                &plan,
                child_props,
                &[&l_out.schema, &r_out.schema],
            );
            let schema = props.schema.clone().expect("derived schema");
            let transformed = l_out.plan.transformed || r_out.plan.transformed;
            arena.truncate(mark);
            return Ok(PropagateOut {
                plan: Transformed {
                    data: plan,
                    transformed,
                },
                safe,
                props,
                schema,
                cache_id: None,
                variant_facts: VariantFacts::default(),
                cte_scope: None,
                enforced: EnforcedFacts::default(),
            });
        }
        _ => {}
    }
    // Collect facts once per connected region, not once for every join prefix.
    let region = in_region(&plan);
    let child_keep_cache = region;
    let mut inputs = Vec::new();
    let mut child_props = Vec::new();
    let mut child_schemas = Vec::new();
    let mut child_ids = Vec::new();
    let mut child_variants = Vec::new();
    let mut child_scopes = Vec::new();
    let mut child_enforced = Vec::new();
    let children = goose_ir::map_plan_children(plan, |p| {
        let out = propagate(
            p,
            scope,
            scope_layer,
            PropagateFlags {
                defer: region,
                keep_cache: child_keep_cache,
                allow_ineq: flags.allow_ineq,
            },
            analysis,
            arena,
            rewrite,
        )?;
        inputs.push(out.safe);
        child_props.push(out.props);
        child_schemas.push(out.schema);
        child_ids.push(out.cache_id);
        child_variants.push(out.variant_facts);
        child_scopes.push(out.cte_scope);
        child_enforced.push(out.enforced);
        Ok(out.plan)
    })?;
    let forwarded_scope = match &children.data {
        LogicalPlan::SubqueryAlias { .. }
        | LogicalPlan::Project { .. }
        | LogicalPlan::Distinct { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Window { .. }
        | LogicalPlan::Aggregate { .. }
        | LogicalPlan::Expand { .. }
        | LogicalPlan::Filter { .. } => child_scopes.into_iter().next().flatten(),
        _ => None,
    };
    let safe = inputs.iter().all(|&s| s)
        && (node_is_infallible(&children.data, scope)
            || (flags.allow_ineq
                && matches!(
                    &children.data,
                    LogicalPlan::Project { exprs, .. }
                        if child_props.first().is_some_and(|p| {
                            super::predicate_pushdown::project_siblings_infallible(
                                exprs,
                                &child_schemas[0],
                                p,
                            )
                        })
                )));
    if region && safe && flags.defer {
        let node_props =
            derive_node_props_with_schemas(&children.data, scope, child_props, &child_schemas);
        let node_schema = node_props.schema.clone().expect("derived schema");
        let enforced = derive_enforced_state(
            &children.data,
            child_enforced,
            &child_schemas,
            &node_schema,
            true,
        );
        let variant_facts = derive_variant_facts(&children.data, child_variants);
        let id = arena.push(None, child_ids);
        return Ok(PropagateOut {
            plan: children,
            safe: true,
            props: node_props,
            schema: node_schema,
            cache_id: Some(id),
            variant_facts,
            cte_scope: forwarded_scope,
            enforced,
        });
    }
    if region && !safe {
        // Finish safe child regions before considering a fallible filter.
        let first_child_safe = inputs.first().copied().unwrap_or(false);
        let mut flags_iter = inputs.into_iter();
        let mut cprops_iter = child_props.into_iter();
        let mut cschemas_iter = child_schemas.iter();
        let mut cids_iter = child_ids.into_iter();
        let mut cenforced_iter = child_enforced.into_iter();
        let mut next_props = Vec::new();
        let mut next_ids = Vec::new();
        let mut next_enforced = Vec::new();
        let mut result = goose_ir::map_plan_children(children.data, |p| {
            let child_safe = flags_iter.next() == Some(true);
            let cprop = cprops_iter.next().unwrap_or_default();
            let cschema = cschemas_iter.next().expect("child schema");
            let cid = cids_iter.next().flatten();
            let cenforced = cenforced_iter.next().unwrap_or_default();
            if child_safe && in_region(&p) {
                let res = rewrite(
                    p,
                    RewriteCtx {
                        scope,
                        scope_layer: scope_layer.map(Rc::as_ref),
                        safe: true,
                        allow_ineq: flags.allow_ineq,
                        inputs: &[true],
                        props: Some(&cprop),
                        child_props: &mut [],
                        view: PropView::root(arena, cid),
                    },
                )?;
                if res.transformed {
                    next_props.push(derive_rewritten_props(&res.data, cprop, cschema, scope));
                    next_ids.push(None);
                    next_enforced.push(derive_enforced_state(
                        &res.data,
                        vec![cenforced],
                        std::slice::from_ref(cschema),
                        cschema,
                        true,
                    ));
                } else {
                    next_props.push(cprop);
                    next_ids.push(cid);
                    next_enforced.push(cenforced);
                }
                Ok(res)
            } else {
                next_props.push(cprop);
                next_ids.push(cid);
                next_enforced.push(cenforced);
                Ok(Transformed::no(p))
            }
        })?;
        result.transformed |= children.transformed;
        let updated_props =
            derive_node_props_with_schemas(&result.data, scope, next_props, &child_schemas);
        let node_schema = updated_props.schema.clone().expect("derived schema");
        if matches!(result.data, LogicalPlan::Join { .. }) {
            arena.truncate(mark);
            let enforced = derive_enforced_state(
                &result.data,
                next_enforced,
                &child_schemas,
                &node_schema,
                false,
            );
            return Ok(PropagateOut {
                plan: result,
                safe: false,
                props: updated_props,
                schema: node_schema,
                cache_id: None,
                variant_facts: VariantFacts::default(),
                cte_scope: None,
                enforced,
            });
        }
        let node_id = arena.push(None, next_ids);
        let mut filter = rewrite(
            result.data,
            RewriteCtx {
                scope,
                scope_layer: scope_layer.map(Rc::as_ref),
                safe: false,
                allow_ineq: flags.allow_ineq,
                inputs: &[first_child_safe],
                props: Some(&updated_props),
                child_props: &mut [],
                view: PropView::root(arena, Some(node_id)),
            },
        )?;
        let final_props = if filter.transformed {
            derive_rewritten_props(&filter.data, updated_props, &node_schema, scope)
        } else {
            updated_props
        };
        filter.transformed |= result.transformed;
        arena.truncate(mark);
        let final_enforced = if filter.transformed {
            if let LogicalPlan::Filter { input, .. } = &filter.data {
                let base = derive_enforced_state(
                    input,
                    next_enforced,
                    &child_schemas,
                    &node_schema,
                    false,
                );
                derive_enforced_state(
                    &filter.data,
                    vec![base],
                    std::slice::from_ref(&node_schema),
                    &node_schema,
                    false,
                )
            } else {
                EnforcedFacts::default()
            }
        } else {
            derive_enforced_state(
                &filter.data,
                next_enforced,
                &child_schemas,
                &node_schema,
                false,
            )
        };
        return Ok(PropagateOut {
            plan: filter,
            safe: false,
            props: final_props,
            schema: node_schema,
            cache_id: None,
            variant_facts: VariantFacts::default(),
            cte_scope: forwarded_scope,
            enforced: final_enforced,
        });
    }
    let node_props =
        derive_node_props_with_schemas(&children.data, scope, child_props, &child_schemas);
    let node_schema = node_props.schema.clone().expect("derived schema");
    let variant_facts = derive_variant_facts(&children.data, child_variants);
    if region {
        let node_id = arena.push(None, child_ids);
        let mut result = rewrite(
            children.data,
            RewriteCtx {
                scope,
                scope_layer: scope_layer.map(Rc::as_ref),
                safe,
                allow_ineq: flags.allow_ineq,
                inputs: &inputs,
                props: Some(&node_props),
                child_props: &mut [],
                view: PropView::root(arena, Some(node_id)),
            },
        )?;
        let final_props = if result.transformed {
            derive_rewritten_props(&result.data, node_props, &node_schema, scope)
        } else {
            node_props
        };
        let final_variants = if result.transformed {
            derive_variant_facts(&result.data, vec![variant_facts])
        } else {
            variant_facts
        };
        let keep_id = if flags.keep_cache && !result.transformed {
            Some(node_id)
        } else {
            arena.truncate(mark);
            None
        };
        let defer_flush = keep_id.is_some();
        // Truncate arena BEFORE deriving enforced state so any boundary `Rc<ExactDomainMap>`
        // drops back to refcount 1 and updates in-place in O(1).
        let final_enforced = if result.transformed {
            if let LogicalPlan::Filter { input, .. } = &result.data {
                let base = derive_enforced_state(
                    input,
                    child_enforced,
                    &child_schemas,
                    &node_schema,
                    defer_flush,
                );
                derive_enforced_state(
                    &result.data,
                    vec![base],
                    std::slice::from_ref(&node_schema),
                    &node_schema,
                    defer_flush,
                )
            } else {
                EnforcedFacts::default()
            }
        } else {
            derive_enforced_state(
                &result.data,
                child_enforced,
                &child_schemas,
                &node_schema,
                defer_flush,
            )
        };
        result.transformed |= children.transformed;
        return Ok(PropagateOut {
            plan: result,
            safe,
            props: final_props,
            schema: node_schema,
            cache_id: keep_id,
            variant_facts: final_variants,
            cte_scope: forwarded_scope,
            enforced: final_enforced,
        });
    }
    arena.truncate(mark);
    let enforced = derive_enforced_state(
        &children.data,
        child_enforced,
        &child_schemas,
        &node_schema,
        false,
    );
    if !flags.keep_cache {
        return Ok(PropagateOut {
            plan: children,
            safe,
            props: node_props,
            schema: node_schema,
            cache_id: None,
            variant_facts,
            cte_scope: forwarded_scope,
            enforced,
        });
    }
    if is_boundary_node(&children.data) {
        let vf = (!variant_facts.is_empty()).then(|| Rc::new(variant_facts.clone()));
        let id = arena.push_full(
            Some(Rc::new(node_props.clone())),
            forwarded_scope.clone(),
            vf,
            enforced.clone(),
            Vec::new(),
        );
        return Ok(PropagateOut {
            plan: children,
            safe,
            props: node_props,
            schema: node_schema,
            cache_id: Some(id),
            variant_facts,
            cte_scope: forwarded_scope,
            enforced,
        });
    }
    Ok(PropagateOut {
        plan: children,
        safe,
        props: node_props,
        schema: node_schema,
        cache_id: None,
        variant_facts,
        cte_scope: forwarded_scope,
        enforced,
    })
}

impl OptimizerRule for EquivalencePropagation {
    fn name(&self) -> &'static str {
        "EquivalencePropagation"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        fn rewrite(
            mut p: LogicalPlan,
            ctx: RewriteCtx<'_>,
        ) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
            let scope = ctx.scope;
            let safe = ctx.safe;
            let allow_ineq = ctx.allow_ineq;
            let inputs = ctx.inputs;
            let changed = match &mut p {
                LogicalPlan::Join {
                    join_type: JoinType::Right,
                    left,
                    right,
                    on,
                    filter,
                    ..
                } => {
                    let [left_props, right_props] = ctx.child_props else {
                        unreachable!("join requires two child property entries");
                    };
                    Some(propagate_key_bounds(
                        (right, right_props),
                        (left, left_props),
                        on,
                        true,
                        filter.as_ref(),
                        scope,
                        inputs[0],
                    )?)
                }
                LogicalPlan::Join {
                    join_type: JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti,
                    left,
                    right,
                    on,
                    filter,
                    ..
                } => {
                    let [left_props, right_props] = ctx.child_props else {
                        unreachable!("join requires two child property entries");
                    };
                    Some(propagate_key_bounds(
                        (left, left_props),
                        (right, right_props),
                        on,
                        false,
                        filter.as_ref(),
                        scope,
                        inputs[1],
                    )?)
                }
                LogicalPlan::AsofJoin {
                    left,
                    right,
                    on,
                    left_time,
                    right_time,
                    ..
                } if expr_is_infallible(left_time, Some(&left.schema_ref()))
                    && expr_is_infallible(right_time, Some(&right.schema_ref())) =>
                {
                    let [left_props, right_props] = ctx.child_props else {
                        unreachable!("asof join requires two child property entries");
                    };
                    Some(propagate_key_bounds(
                        (left, left_props),
                        (right, right_props),
                        on,
                        false,
                        None,
                        scope,
                        inputs[1],
                    )?)
                }
                _ => None,
            };
            if let Some(transformed) = changed {
                return Ok(Transformed {
                    data: p,
                    transformed,
                });
            }
            if !in_region(&p) {
                return Ok(Transformed::no(p));
            }
            let props = ctx.props.expect("in-region node properties");
            let schema = p.schema();
            let mut facts = Facts::new(allow_ineq);
            facts.collect(
                &p,
                scope,
                &schema,
                safe || inputs.first() == Some(&true),
                ctx.view,
            );
            // A fallible contradiction must still run. Stop the entire region so
            // no tighter bound can circulate through the cycle next round.
            if props.is_contradictory() || facts.strict_cycle() {
                return Ok(if allow_ineq && (props.infallible || safe) {
                    Transformed::yes(LogicalPlan::EmptyRelation {
                        produce_one_row: false,
                        schema: p.schema(),
                    })
                } else {
                    Transformed::no(p)
                });
            }
            if facts.neighbors.is_empty() || facts.predicates.is_empty() {
                return Ok(Transformed::no(p));
            }
            let input_safe = match &p {
                LogicalPlan::Filter { .. } => safe || inputs.first().copied().unwrap_or(false),
                _ => safe || props.infallible,
            };
            if !input_safe {
                return Ok(Transformed::no(p));
            }
            // Compare with the restrictions before crossing edges. The join's output
            // properties already include equalities that may still need pushing to scans.
            #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
            struct TypeTag(u8, u8, i8);
            fn type_tag(dt: &DataType) -> TypeTag {
                match dt {
                    DataType::Null => TypeTag(0, 0, 0),
                    DataType::Boolean => TypeTag(1, 0, 0),
                    DataType::Int8 => TypeTag(2, 0, 0),
                    DataType::Int16 => TypeTag(3, 0, 0),
                    DataType::Int32 => TypeTag(4, 0, 0),
                    DataType::Int64 => TypeTag(5, 0, 0),
                    DataType::UInt8 => TypeTag(6, 0, 0),
                    DataType::UInt16 => TypeTag(7, 0, 0),
                    DataType::UInt32 => TypeTag(8, 0, 0),
                    DataType::UInt64 => TypeTag(9, 0, 0),
                    DataType::Float32 => TypeTag(10, 0, 0),
                    DataType::Float64 => TypeTag(11, 0, 0),
                    DataType::Date32 => TypeTag(12, 0, 0),
                    DataType::TimestampMicros => TypeTag(13, 0, 0),
                    DataType::Utf8 => TypeTag(14, 0, 0),
                    DataType::Binary => TypeTag(15, 0, 0),
                    DataType::Decimal(p, s) => TypeTag(16, *p, *s),
                    DataType::Variant => TypeTag(17, 0, 0),
                }
            }
            #[derive(Eq, PartialEq)]
            enum BoundRank {
                Other,
                Upper(TypeTag, DomainCut),
                Lower(TypeTag, DomainCut),
                Equality,
            }
            impl Ord for BoundRank {
                fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                    let disc = |r: &Self| match r {
                        Self::Other => 0u8,
                        Self::Upper(..) => 1,
                        Self::Lower(..) => 2,
                        Self::Equality => 3,
                    };
                    match (self, other) {
                        (Self::Upper(t1, c1), Self::Upper(t2, c2)) => {
                            t1.cmp(t2).then_with(|| c2.cmp_cut(c1))
                        }
                        (Self::Lower(t1, c1), Self::Lower(t2, c2)) => {
                            t1.cmp(t2).then_with(|| c1.cmp_cut(c2))
                        }
                        _ => disc(self).cmp(&disc(other)),
                    }
                }
            }
            impl PartialOrd for BoundRank {
                fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                    Some(self.cmp(other))
                }
            }
            struct QueueItem {
                rank: BoundRank,
                seq: usize,
                source: usize,
                pred: Expr,
                eq_only: bool,
            }
            impl Eq for QueueItem {}
            impl PartialEq for QueueItem {
                fn eq(&self, other: &Self) -> bool {
                    self.rank == other.rank && self.seq == other.seq
                }
            }
            impl Ord for QueueItem {
                fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                    self.rank
                        .cmp(&other.rank)
                        .then_with(|| other.seq.cmp(&self.seq))
                }
            }
            impl PartialOrd for QueueItem {
                fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                    Some(self.cmp(other))
                }
            }
            let is_ineq_transferable = |e: &Expr, field: &Field| -> bool {
                match e {
                    Expr::BinaryExpr {
                        left,
                        op:
                            BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq,
                        right,
                        ..
                    } => {
                        let lit_expr = if literal(right) {
                            right
                        } else if literal(left) {
                            left
                        } else {
                            return false;
                        };
                        lit_expr.get_type() == field.data_type
                    }
                    Expr::Between {
                        low,
                        high,
                        negated: false,
                        ..
                    } => low.get_type() == field.data_type && high.get_type() == field.data_type,
                    _ => false,
                }
            };
            let bound_endpoint =
                |e: &Expr, field: &Field| -> Option<(bool /* is_lower */, DomainCut)> {
                    let Expr::BinaryExpr {
                        left, op, right, ..
                    } = e
                    else {
                        return None;
                    };
                    let (op, val_expr) = if literal(right) {
                        (*op, right.as_ref())
                    } else if literal(left) {
                        (op.flip_comparison()?, left.as_ref())
                    } else {
                        return None;
                    };
                    if val_expr.get_type() != field.data_type {
                        return None;
                    }
                    let Expr::Literal(v) = val_expr else {
                        return None;
                    };
                    if v.is_null()
                        || matches!(v, ScalarValue::Float32(x) if x.is_nan())
                        || matches!(v, ScalarValue::Float64(x) if x.is_nan())
                    {
                        return None;
                    }
                    match op {
                        BinaryOp::Gt => Some((true, DomainCut::After(v.clone()))),
                        BinaryOp::GtEq => Some((true, DomainCut::Before(v.clone()))),
                        BinaryOp::Lt => Some((false, DomainCut::Before(v.clone()))),
                        BinaryOp::LtEq => Some((false, DomainCut::After(v.clone()))),
                        _ => None,
                    }
                };
            let bound_rank = |e: &Expr, field: &Field| -> BoundRank {
                if !is_ineq_transferable(e, field) {
                    return BoundRank::Other;
                }
                if matches!(
                    e,
                    Expr::BinaryExpr {
                        op: BinaryOp::Eq,
                        ..
                    }
                ) {
                    return BoundRank::Equality;
                }
                if let Some((is_lower, cut)) = bound_endpoint(e, field) {
                    let tag = type_tag(&field.data_type);
                    return if is_lower {
                        BoundRank::Lower(tag, cut)
                    } else {
                        BoundRank::Upper(tag, cut)
                    };
                }
                BoundRank::Other
            };

            let mut known = facts.domains;
            let mut queued_ineq = HashMap::<usize, ProvenDomain>::new();
            let mut dispatched_ineq = HashMap::<usize, ProvenDomain>::new();
            let mut queue = std::collections::BinaryHeap::with_capacity(facts.predicates.len());
            let mut next_seq = 0usize;
            for (i, pred) in facts.predicates {
                let field = schema.field(i);
                if let Some((_, d)) = ProvenDomain::from_predicate(&pred, &schema) {
                    let d = compact(d);
                    known
                        .entry(i)
                        .and_modify(|a| tighten_known(a, &d))
                        .or_insert_with(|| d.clone());
                    if expr_is_infallible(&pred, Some(&schema))
                        && is_ineq_transferable(&pred, field)
                    {
                        queued_ineq
                            .entry(i)
                            .and_modify(|a| *a = compact(a.intersect(&d)))
                            .or_insert(d);
                    }
                }
                // Split BETWEEN endpoints independently so mixed-type bounds (e.g. Int64 low,
                // Float64 high) still prioritize each eligible endpoint in the heap while
                // restricting any residual BETWEEN to `Eq` edges only.
                if let Expr::Between {
                    low,
                    high,
                    negated: false,
                    ..
                } = &pred
                    && expr_is_infallible(&pred, Some(&schema))
                {
                    let Some(column) = resolved_col_ref(&schema, i) else {
                        continue;
                    };
                    let mut both_split = true;
                    for (bound_expr, is_low) in [(low.as_ref(), true), (high.as_ref(), false)] {
                        let endpoint = if is_low {
                            column.clone().gte(bound_expr.clone())
                        } else {
                            column.clone().lte(bound_expr.clone())
                        };
                        if bound_endpoint(&endpoint, field).is_some() {
                            if let Some((_, ed)) = ProvenDomain::from_predicate(&endpoint, &schema)
                            {
                                let ed = compact(ed);
                                queued_ineq
                                    .entry(i)
                                    .and_modify(|a| *a = compact(a.intersect(&ed)))
                                    .or_insert(ed);
                            }
                            let rank = bound_rank(&endpoint, field);
                            let seq = next_seq;
                            next_seq += 1;
                            queue.push(QueueItem {
                                rank,
                                seq,
                                source: i,
                                pred: endpoint,
                                eq_only: false,
                            });
                        } else {
                            both_split = false;
                        }
                    }
                    if !both_split {
                        let seq = next_seq;
                        next_seq += 1;
                        queue.push(QueueItem {
                            rank: BoundRank::Other,
                            seq,
                            source: i,
                            pred,
                            eq_only: true,
                        });
                    }
                    continue;
                }
                let rank = bound_rank(&pred, field);
                let seq = next_seq;
                next_seq += 1;
                queue.push(QueueItem {
                    rank,
                    seq,
                    source: i,
                    pred,
                    eq_only: false,
                });
            }

            let mut best_lower = HashMap::<usize, (usize, DomainCut, Expr)>::new();
            let mut best_upper = HashMap::<usize, (usize, DomainCut, Expr)>::new();
            let mut other_inferred = Vec::<(usize, usize, Expr)>::new();
            let mut inferred_seq = 0usize;

            while let Some(QueueItem {
                source,
                pred: predicate,
                eq_only,
                ..
            }) = queue.pop()
            {
                if !expr_is_infallible(&predicate, Some(&schema)) {
                    continue;
                }
                let field = schema.field(source);
                if is_ineq_transferable(&predicate, field)
                    && let Some((_, d)) = ProvenDomain::from_predicate(&predicate, &schema)
                {
                    if dispatched_ineq
                        .get(&source)
                        .is_some_and(|old| old.is_subset_of(&d))
                    {
                        continue;
                    }
                    let d = compact(d);
                    dispatched_ineq
                        .entry(source)
                        .and_modify(|a| *a = compact(a.intersect(&d)))
                        .or_insert(d);
                }
                for &(i, edge) in facts.neighbors.get(&source).into_iter().flatten() {
                    if eq_only && edge != BinaryOp::Eq {
                        continue;
                    }
                    let dest = schema.field(i);
                    let Some(rewrite) = transfer(&predicate, edge, &schema, source, i) else {
                        continue;
                    };
                    if let Some((_, d)) = ProvenDomain::from_predicate(&rewrite, &schema) {
                        if queued_ineq.get(&i).is_some_and(|old| old.is_subset_of(&d)) {
                            continue;
                        }
                        // Each literal visits a column once per comparison direction and
                        // strictness.
                        if !ExprKey::new(&rewrite, &schema).is_some_and(|k| facts.seen.insert(k)) {
                            continue;
                        }
                        if is_ineq_transferable(&rewrite, dest) {
                            let queued = compact(d.clone());
                            queued_ineq
                                .entry(i)
                                .and_modify(|a| *a = compact(a.intersect(&queued)))
                                .or_insert(queued);
                        }
                        let rank = bound_rank(&rewrite, dest);
                        let seq = next_seq;
                        next_seq += 1;
                        queue.push(QueueItem {
                            rank,
                            seq,
                            source: i,
                            eq_only: matches!(rewrite, Expr::Between { negated: false, .. }),
                            pred: rewrite.clone(),
                        });
                        if known.get(&i).is_some_and(|old| old.is_subset_of(&d)) {
                            continue;
                        }
                        let d = compact(d);
                        known
                            .entry(i)
                            .and_modify(|a| tighten_known(a, &d))
                            .or_insert(d);
                    } else if dest.data_type == DataType::Variant {
                        if !ExprKey::new(&rewrite, &schema).is_some_and(|k| facts.seen.insert(k)) {
                            continue;
                        }
                        let seq = next_seq;
                        next_seq += 1;
                        queue.push(QueueItem {
                            rank: BoundRank::Other,
                            seq,
                            source: i,
                            eq_only: matches!(rewrite, Expr::Between { negated: false, .. }),
                            pred: rewrite.clone(),
                        });
                    } else {
                        continue;
                    }
                    let seq = inferred_seq;
                    inferred_seq += 1;
                    if let Some((is_lower, cut)) = bound_endpoint(&rewrite, dest) {
                        if is_lower {
                            match best_lower.entry(i) {
                                std::collections::hash_map::Entry::Occupied(mut e) => {
                                    if cut.cmp_cut(&e.get().1) == std::cmp::Ordering::Greater {
                                        *e.get_mut() = (seq, cut, rewrite);
                                    }
                                }
                                std::collections::hash_map::Entry::Vacant(v) => {
                                    v.insert((seq, cut, rewrite));
                                }
                            }
                        } else {
                            match best_upper.entry(i) {
                                std::collections::hash_map::Entry::Occupied(mut e) => {
                                    if cut.cmp_cut(&e.get().1) == std::cmp::Ordering::Less {
                                        *e.get_mut() = (seq, cut, rewrite);
                                    }
                                }
                                std::collections::hash_map::Entry::Vacant(v) => {
                                    v.insert((seq, cut, rewrite));
                                }
                            }
                        }
                    } else {
                        other_inferred.push((seq, i, rewrite));
                    }
                }
            }
            let mut col_first_seq = HashMap::<usize, usize>::new();
            let mut candidates =
                Vec::with_capacity(other_inferred.len() + best_lower.len() + best_upper.len());
            for (seq, i, pred) in other_inferred {
                col_first_seq
                    .entry(i)
                    .and_modify(|m| *m = (*m).min(seq))
                    .or_insert(seq);
                candidates.push((seq, 0u8, i, pred));
            }
            for (i, (seq, _, pred)) in best_lower {
                col_first_seq
                    .entry(i)
                    .and_modify(|m| *m = (*m).min(seq))
                    .or_insert(seq);
                candidates.push((seq, 1u8, i, pred));
            }
            for (i, (seq, _, pred)) in best_upper {
                col_first_seq
                    .entry(i)
                    .and_modify(|m| *m = (*m).min(seq))
                    .or_insert(seq);
                candidates.push((seq, 2u8, i, pred));
            }
            candidates.sort_by_key(|(seq, kind, i, _)| (col_first_seq[i], *kind, *seq));
            let mut implies_memo =
                HashMap::<(usize, ProvenDomain, Option<ProvenDomain>), Option<bool>>::new();
            let mut inferred = Vec::with_capacity(candidates.len());
            for (_, _, i, rewrite) in candidates {
                if !facts.boundaries.get(&i).is_some_and(|b| {
                    if let Some((_, d)) = ProvenDomain::from_predicate(&rewrite, &schema) {
                        // Consult `ExactDomainMap` for both single-interval and multi-range
                        // candidates, memoizing by shared `ExactSlotDomain` identity so aliases
                        // never repeat expensive discrete exclusion scans.
                        let exact_implied = b.exact.and_then(|m| {
                            let Some(entry) = m.slot_entry(b.slot) else {
                                return Some(false);
                            };
                            if Rc::strong_count(entry) > 1 {
                                let key = (
                                    Rc::as_ptr(entry) as usize,
                                    d.clone(),
                                    b.props_domain.cloned(),
                                );
                                *implies_memo
                                    .entry(key)
                                    .or_insert_with(|| entry.implies(&d, b.props_domain))
                            } else {
                                entry.implies(&d, b.props_domain)
                            }
                        });
                        // A fragmented exact cache cannot disprove enforcement
                        // through casts. Skip this optional inference on overflow.
                        if b.exact.is_some() && exact_implied != Some(false) {
                            return true;
                        }
                        let is_not_opaque = if d.ranges().len() <= 1 {
                            b.opaque_single == Some(false)
                        } else {
                            b.opaque_multi == Some(false)
                        };
                        if is_not_opaque {
                            return false;
                        }
                    }
                    EnforcedState::new().prove(
                        b.plan,
                        &rewrite,
                        scope,
                        &[],
                        b.cached_scope.as_deref(),
                        ctx.scope_layer,
                    ) != Enforced::No
                }) {
                    inferred.push(rewrite);
                }
            }
            match combine_conjunction(inferred) {
                Some(predicate) => Ok(Transformed::yes(LogicalPlan::Filter {
                    input: Box::new(p),
                    predicate,
                })),
                None => Ok(Transformed::no(p)),
            }
        }
        let analysis = CteBlockAnalysis::analyze(&plan);
        let mut arena = PropArena::default();
        let mut root_scope = Scope::new();
        let out = propagate(
            plan,
            &mut root_scope,
            None,
            PropagateFlags {
                defer: false,
                keep_cache: false,
                allow_ineq: true,
            },
            &analysis,
            &mut arena,
            &mut rewrite,
        )?;
        let changed = out.plan;
        let substituted = substitute_constant_columns(changed.data)?;
        Ok((
            substituted.data,
            changed.transformed || substituted.transformed,
        ))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::col_ref;
    use goose_ir::lit;

    use super::*;
    use crate::test_utils::filter;
    use crate::test_utils::inner_join;
    use crate::test_utils::project;
    use crate::test_utils::scan;

    #[test]
    fn union_pruning_checks_every_survivor_before_removing_inputs() {
        let safe = scan("t", &["n"]);
        let schema = safe.schema();
        let empty = LogicalPlan::Values {
            schema: schema.clone(),
            rows: vec![],
        };
        let fallible = LogicalPlan::Project {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "s",
                Schema::new(vec![Field::new("v", DataType::Utf8, true)]),
            ))),
            exprs: vec![goose_ir::cast(col("v"), DataType::Int64).alias("n")],
            schema: schema.clone(),
        };
        for (last, can_prune) in [(fallible, false), (safe.clone(), true)] {
            let mut inputs = vec![empty.clone(); 256];
            inputs.extend([safe.clone(), last]);
            let count = inputs.len();
            let union = LogicalPlan::Union {
                inputs,
                schema: schema.clone(),
                all: true,
            };
            TEST_UNION_BRANCH_CHECKS.with(|c| c.set(0));
            let out = substitute_constant_columns(union).unwrap();
            assert_eq!(out.transformed, can_prune);
            assert_eq!(TEST_UNION_BRANCH_CHECKS.with(std::cell::Cell::get), count);
            let LogicalPlan::Union { inputs, .. } = &out.data else {
                panic!()
            };
            assert_eq!(inputs.len(), if can_prune { 2 } else { count });
        }
    }

    fn exclusions(n: usize) -> Expr {
        (1..=n as i64)
            .map(|i| col("k").neq(lit(2 * i)))
            .reduce(Expr::and)
            .unwrap()
    }

    #[test]
    fn propagation_bounds_interval_visits_on_both_ends_of_an_equality() {
        const N: usize = 4096;
        let plan = filter(
            scan("t", &["k", "z"]),
            col("k").eq(col("z")).and(exclusions(N)),
        );
        TEST_KNOWN_INTERVALS.with(|c| c.set(0));
        let (out, changed) = EquivalencePropagation.optimize(plan).unwrap();
        assert!(changed);
        let work = TEST_KNOWN_INTERVALS.with(std::cell::Cell::get);
        assert!(
            (2 * (N - 1)..=2 * (MAX_PROP_DOMAIN_RANGES + 2) * N).contains(&work),
            "{work} input intervals"
        );
        let LogicalPlan::Filter { predicate, .. } = &out else {
            panic!()
        };
        let inferred = split_conjunction(predicate.clone());
        assert_eq!(inferred.len(), N);
        assert!(inferred.iter().all(
            |p| matches!(p, Expr::BinaryExpr {left, op: BinaryOp::NotEq, ..} if **left == col("z"))
        ));
    }

    #[test]
    fn outer_join_batches_exclusions_and_indexes_the_scan_once() {
        use super::super::predicate_pushdown::TEST_IMPLIED_PUSHDOWNS;
        use super::super::predicate_pushdown::TEST_PUSH_IMPLIED_CALLS;
        use super::super::predicate_pushdown::TEST_SCAN_FILTER_PROBES;
        const N: usize = 4096;
        let source = LogicalPlan::Project {
            input: Box::new(filter(scan("t", &["a", "k"]), exclusions(N))),
            exprs: vec![col("a").alias("x"), col("k").alias("x")],
            schema: Schema::new(
                ["u", "v"]
                    .map(|q| Field::new("x", DataType::Int64, true).with_qualifier(q))
                    .to_vec(),
            ),
        };
        let key = |q: &str, name: &str| goose_ir::col_typed(Some(q.into()), name, DataType::Int64);
        for existing in [0, N] {
            let mut target = TableScanSpec::new(
                "r",
                Schema::new(vec![Field::new("k", DataType::Int64, true)]),
            );
            target.filters = (1..=existing as i64)
                .map(|v| col("k").neq(lit(-v)))
                .collect();
            let join = crate::test_utils::join(
                source.clone(),
                LogicalPlan::TableScan(target),
                JoinType::Left,
                vec![(key("v", "x"), key("r", "k"))],
                None,
            );
            TEST_KEY_INTERVALS.with(|c| c.set(0));
            TEST_PUSH_IMPLIED_CALLS.with(|c| c.set(0));
            TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
            TEST_SCAN_FILTER_PROBES.with(|c| c.set(0));
            let (out, changed) = EquivalencePropagation.optimize(join).unwrap();
            assert!(changed);
            let intervals = TEST_KEY_INTERVALS.with(std::cell::Cell::get);
            assert!(
                (N..=(MAX_PROP_DOMAIN_RANGES + 2) * N).contains(&intervals),
                "{intervals} input intervals"
            );
            assert_eq!(TEST_PUSH_IMPLIED_CALLS.with(std::cell::Cell::get), 1);
            assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 1);
            let LogicalPlan::Join { right, .. } = &out else {
                panic!()
            };
            let LogicalPlan::Filter { input, predicate } = right.as_ref() else {
                panic!()
            };
            let LogicalPlan::TableScan(scan) = input.as_ref() else {
                panic!()
            };
            let added = split_conjunction(predicate.clone());
            assert_eq!(added.len(), MAX_SUBSTITUTED_PREDICATE_NODES / 4);
            assert_eq!(&scan.filters[existing..], added);
            assert_eq!(
                TEST_SCAN_FILTER_PROBES.with(std::cell::Cell::get),
                existing + added.len()
            );
            TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(0));
            TEST_PUSH_IMPLIED_CALLS.with(|c| c.set(0));
            let (again, changed) = EquivalencePropagation.optimize(out.clone()).unwrap();
            assert_eq!(TEST_PUSH_IMPLIED_CALLS.with(std::cell::Cell::get), 0);
            assert_eq!(TEST_IMPLIED_PUSHDOWNS.with(std::cell::Cell::get), 0);
            assert!(!changed && again == out);
        }
    }

    #[test]
    fn direct_constants_bound_interval_work_and_keep_late_equalities() {
        const N: usize = 4096;
        let exclusions = exclusions(N);
        for (predicate, expected) in [
            (exclusions.clone(), None),
            (
                exclusions.and(col("k").eq(lit(5i64))),
                Some(ScalarValue::Int64(5)),
            ),
        ] {
            let plan = filter(scan("t", &["k"]), predicate);
            TEST_DIRECT_CONST_INTERVALS.with(|c| c.set(0));
            let constants = derive_direct_consts(&plan, vec![DirectConsts::new()]);
            assert_eq!(constants.get(0), expected.as_ref());
            let work = TEST_DIRECT_CONST_INTERVALS.with(std::cell::Cell::get);
            assert!((N..=18 * N).contains(&work), "{work} input intervals");
        }
    }

    #[test]
    fn domain_predicates_require_unique_slot_round_trips() {
        let field = |q: &str| Field::new("x", DataType::Int64, false).with_qualifier(q);
        let schema = Schema::new(vec![field("l"), field("r")]);
        let r = goose_ir::qualified_col("r", "x");
        let pred = r.clone().eq(lit(1i64)).or(r.eq(lit(3i64)));
        let (index, domain) = ProvenDomain::from_predicate(&pred, &schema).unwrap();
        assert_eq!(index, 1);
        let emitted = domain_to_predicates(&schema, index, &domain);
        assert!(
            matches!(emitted.as_slice(), [Expr::InList { expr, .. }] if slot(expr, &schema) == Some(1))
        );
        let bounds = goose_ir::stats::scan_bounds(&emitted[0], &schema);
        assert_eq!(bounds.len(), 2);
        assert!(
            bounds
                .iter()
                .all(|p| constrained_column(p, &schema) == Some(index))
        );
        let ambiguous = Schema::new(vec![field("r"), field("r")]);
        assert!(goose_ir::stats::scan_bounds(&emitted[0], &ambiguous).is_empty());
        for i in 0..2 {
            assert!(domain_to_predicates(&ambiguous, i, &domain).is_empty());
        }
    }

    fn infer(input: LogicalPlan) -> LogicalPlan {
        crate::assert_converges(&input);
        EquivalencePropagation.optimize(input).unwrap().0
    }

    #[test]
    fn projected_conjunction_enforcement_reuses_both_proofs_at_each_level() {
        const DEPTH: usize = 24;
        let schema = Schema::new(
            ["c", "d"]
                .map(|n| Field::new(n, DataType::Boolean, false))
                .to_vec(),
        );
        let c = col_ref(schema.field(0));
        let d = col_ref(schema.field(1));
        let both = c.clone().and(d.clone());
        let mut left = filter(
            LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone())),
            both.clone(),
        );
        for _ in 0..DEPTH {
            left = LogicalPlan::Project {
                input: Box::new(left),
                exprs: vec![both.clone().alias("c"), both.clone().alias("d")],
                schema: schema.clone(),
            };
        }
        TEST_ENFORCED_VISITS.set(0);
        assert_eq!(
            enforced(&left, &c.clone().or(d.clone()), &mut Scope::new()),
            Enforced::Yes
        );
        assert!((DEPTH..=2 * DEPTH + 1).contains(&TEST_ENFORCED_VISITS.get()));
        let right = scan("s", &["b"]);
        let b = col_ref(right.schema_ref().field(0));
        let plan = filter(
            crate::test_utils::join(left, right, JoinType::Cross, vec![], None),
            c.and(b.clone().eq(lit(0i64))).or(d.and(b.eq(lit(10i64)))),
        );
        TEST_ENFORCED_VISITS.set(0);
        let (first, changed) = crate::PredicatePushdown.optimize(plan).unwrap();
        assert!(changed);
        let (second, changed) = crate::PredicatePushdown.optimize(first.clone()).unwrap();
        assert!(!changed);
        assert_eq!(first, second);
        assert!((2 * DEPTH..=5 * DEPTH).contains(&TEST_ENFORCED_VISITS.get()));
    }

    #[test]
    fn enforcement_reuses_large_predicates_and_cached_proofs_after_exhaustion() {
        let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
        let s = col_ref(schema.field(0));
        let pred = s.clone().eq(lit("a".repeat(1024 * 1024)));
        let mut plan = filter(
            LogicalPlan::TableScan(TableScanSpec::new("t", schema)),
            pred.clone(),
        );
        for i in 0..500 {
            let input = Box::new(plan);
            plan = match i % 3 {
                0 => LogicalPlan::Distinct { input },
                1 => LogicalPlan::Limit {
                    input,
                    skip: 0,
                    fetch: Some(5),
                },
                _ => LogicalPlan::Sort {
                    input,
                    exprs: vec![],
                },
            };
        }
        let mut state = EnforcedState::new();
        let mut scope = Scope::new();
        assert_eq!(
            state.prove(&plan, &pred, &mut scope, &[], None, None),
            Enforced::Yes
        );
        assert_eq!(state.memo.len(), 501);
        assert_eq!(state.pred_interner.len(), 1);
        state.visits_remaining = 0;
        assert_eq!(
            state.prove(&plan, &pred, &mut scope, &[], None, None),
            Enforced::Yes
        );
        assert_eq!(
            Enforced::all([Enforced::Exhausted, Enforced::No]),
            Enforced::No
        );

        // Remapping a second copy of the literal would exceed the byte limit.
        let projected = project(plan, vec![s.alias("renamed")]);
        let renamed = col_ref(projected.schema_ref().field(0)).eq(lit("a".repeat(1024 * 1024)));
        let mut state = EnforcedState::new();
        assert_eq!(
            state.prove(&projected, &renamed, &mut scope, &[], None, None),
            Enforced::Exhausted
        );
        assert_eq!(state.pred_interner.len(), 1);
    }

    #[test]
    fn wide_union_enforcement_stops_before_copying_a_large_literal() {
        const BYTES: usize = 1024 * 1024;
        let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
        let pred = col_ref(schema.field(0)).eq(lit("a".repeat(BYTES)));
        for (name, expected, visits) in
            [("s", Enforced::No, 2), ("renamed", Enforced::Exhausted, 1)]
        {
            let branch = LogicalPlan::TableScan(TableScanSpec::new(
                "t",
                Schema::new(vec![Field::new(name, DataType::Utf8, true)]),
            ));
            let plan = LogicalPlan::Union {
                inputs: vec![branch; 4096],
                schema: schema.clone(),
                all: true,
            };
            TEST_ENFORCED_BRANCHES.set(0);
            TEST_ENFORCED_VISITS.set(0);
            TEST_ENFORCED_COPY_BYTES.set(0);
            let mut state = EnforcedState::new();
            let mut scope = Scope::new();
            assert_eq!(
                state.prove(&plan, &pred, &mut scope, &[], None, None),
                expected
            );
            state.visits_remaining = 0;
            assert_eq!(
                state.prove(&plan, &pred, &mut scope, &[], None, None),
                expected
            );
            assert_eq!(TEST_ENFORCED_BRANCHES.get(), 1);
            assert_eq!(TEST_ENFORCED_VISITS.get(), visits);
            // The interner owns the only copy, including the one-byte column name.
            assert_eq!(
                TEST_ENFORCED_COPY_BYTES.get(),
                BYTES + 3 * size_of::<Expr>() + 1
            );
        }
    }

    #[test]
    fn projected_inequality_reaches_a_fixed_point() {
        let t = LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
        ));
        let q = project(
            t,
            vec![goose_ir::try_cast(col("s"), DataType::Int64).alias("x")],
        );
        let union = LogicalPlan::Union {
            inputs: vec![q.clone(), q.clone()],
            schema: q.schema(),
            all: true,
        };
        let wide = LogicalPlan::Union {
            inputs: vec![q.clone(); 256],
            schema: q.schema(),
            all: true,
        };
        let set = LogicalPlan::SetOperation {
            inputs: vec![q.clone(), q.clone()],
            schema: q.schema(),
            all: false,
            op: goose_ir::SetOp::Intersect,
        };
        let distinct = LogicalPlan::Distinct {
            input: Box::new(q.clone()),
        };
        let sort = LogicalPlan::Sort {
            input: Box::new(q.clone()),
            exprs: vec![goose_ir::SortExpr::new(
                col_ref(q.schema_ref().field(0)),
                true,
                false,
            )],
        };
        let pred = col_ref(q.schema_ref().field(0)).lt(lit(5i64));
        for left in [q, union, set, distinct, sort, wide] {
            let (pushed, changed) = crate::PredicatePushdown
                .optimize(filter(left.clone(), pred.clone()))
                .unwrap();
            assert!(changed);
            let wide = matches!(&left, LogicalPlan::Union { inputs, .. } if inputs.len() == 256);
            assert_eq!(
                enforced(&pushed, &pred, &mut Scope::new()),
                if wide {
                    Enforced::Exhausted
                } else {
                    Enforced::Yes
                }
            );
            let join = crate::test_utils::join(
                if wide { pushed } else { left },
                scan("u", &["b"]),
                JoinType::Inner,
                vec![],
                Some(col("x").lt(col("b"))),
            );
            crate::assert_converges(&filter(join, col("b").lte(lit(5i64))));
        }
    }

    #[test]
    fn inverted_date_bound_reaches_a_fixed_point() {
        let schema = Schema::new(vec![
            Field::new("d", DataType::Date32, true),
            Field::new("b", DataType::Date32, true),
        ]);
        let d = col_ref(schema.field(0));
        let b = col_ref(schema.field(1));
        let t = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
        let date = |s| lit(ScalarValue::Date32(goose_ir::parse_date32(s).unwrap()));
        let bounded = filter(
            t,
            d.clone()
                .lte(date("2021-01-01"))
                .and(b.clone().lte(date("2020-06-01"))),
        );
        let x = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::DateAdd,
            vec![lit("day"), lit(1i64), d],
        );
        let q = project(bounded, vec![x.alias("x"), b.clone()]);
        let plan = filter(q, col("x").lt(b));
        crate::assert_converges(&plan);
        let (inferred, changed) = EquivalencePropagation.optimize(plan).unwrap();
        assert!(changed);
        let (pushed, _) = crate::PredicatePushdown.optimize(inferred).unwrap();
        assert!(!EquivalencePropagation.optimize(pushed).unwrap().1);
    }

    #[test]
    fn contradictory_join_finishes_before_fallible_filter() {
        let join = crate::test_utils::join(
            scan("t", &["a", "c"]),
            scan("u", &["b"]),
            JoinType::Inner,
            vec![],
            Some(col("a").lt(col("b")).and(col("b").lt(col("a")))),
        );
        let out = infer(filter(join, (lit(1i64) / col("c")).gt(lit(0.0))));
        assert!(matches!(
            out.children()[0],
            LogicalPlan::EmptyRelation {
                produce_one_row: false,
                ..
            }
        ));
    }

    #[test]
    fn deep_join_region() {
        let mut plan = scan("t0", &["k0"]);
        for i in 1..256 {
            let key = format!("k{i}");
            plan = inner_join(
                plan,
                scan(&format!("t{i}"), &[&key]),
                vec![(col(format!("k{}", i - 1)), col(key))],
            );
        }
        assert!(!EquivalencePropagation.optimize(plan).unwrap().1);
    }

    #[test]
    fn advisory_scan_filters_are_not_facts() {
        let mut t = scan("t", &["a", "b"]);
        let LogicalPlan::TableScan(s) = &mut t else {
            unreachable!()
        };
        s.filters.push(col("b").lte(lit(3i64)));
        let plan = filter(t, col("a").lt(col("b")));
        assert_eq!(
            EquivalencePropagation.optimize(plan.clone()).unwrap(),
            (plan, false)
        );
    }

    #[test]
    fn strict_cycles_stop_even_when_errors_prevent_pruning() {
        let cycle = col("a")
            .lte(lit(100i64))
            .and(col("b").lte(lit(100i64)))
            .and(col("a").lt(col("b")))
            .and(col("b").lt(col("a")));
        let t = scan("t", &["a", "b"]);
        assert!(matches!(
            infer(filter(t.clone(), cycle.clone())),
            LogicalPlan::EmptyRelation {
                produce_one_row: false,
                ..
            }
        ));
        let plan = filter(t, (lit(1i64) / col("a")).gt(lit(0.0)).and(cycle));
        crate::assert_converges(&plan);
        assert_eq!(
            EquivalencePropagation.optimize(plan.clone()).unwrap(),
            (plan, false)
        );
    }

    #[test]
    fn narrow_cte_reference_cannot_supply_a_missing_equivalent_slot() {
        let plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                materialized: true,
                plan: filter(scan("t", &["a", "b"]), col("a").eq(col("b"))),
            }],
            body: Box::new(filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: scan("t", &["a"]).schema(),
                },
                col("a").gt(lit(1i64)),
            )),
        };
        assert_eq!(
            EquivalencePropagation.optimize(plan.clone()).unwrap(),
            (plan, false)
        );
    }

    #[test]
    fn projected_group_and_union_bounds_reach_matching_keys() {
        let arm = |n: i64| {
            project(
                filter(scan("t", &["x"]), col("x").gte(lit(n))),
                vec![col("x").alias("a")],
            )
        };
        let schema = arm(1i64).schema();
        let grouped = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::Union {
                all: true,
                inputs: vec![arm(1), arm(5)],
                schema: schema.clone(),
            }),
            group_exprs: vec![col("a")],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema,
        };
        let join = inner_join(grouped, scan("u", &["b", "c"]), vec![(col("a"), col("b"))]);
        let out = infer(filter(join, col("c").gt(col("b"))));
        assert!(out.any_expr(&mut |e| e == &col("b").gte(lit(1i64))));
        assert!(out.any_expr(&mut |e| e == &col("c").gt(lit(1i64))));
    }

    #[test]
    fn strictness_travels_in_both_directions_but_never_through_floats() {
        let chain = col("a")
            .lt(col("b"))
            .and(col("b").lte(lit(10i64)))
            .and(col("c").gte(col("d")))
            .and(col("d").gt(lit(5i64)));
        let out = infer(filter(scan("t", &["a", "b", "c", "d"]), chain));
        assert!(out.any_expr(&mut |e| e == &col("a").lt(lit(10i64))));
        assert!(out.any_expr(&mut |e| e == &col("c").gt(lit(5i64))));
        let floats = LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(
                ["a", "b"]
                    .map(|k| Field::new(k, DataType::Float64, true))
                    .to_vec(),
            ),
        ));
        for pred in [
            col("a").eq(col("b")).and(col("b").eq(lit(-0.0f64))),
            col("a").lt(col("b")).and(col("b").lte(lit(f64::NAN))),
        ] {
            let p = filter(floats.clone(), pred);
            assert_eq!(infer(p.clone()), p);
        }
    }

    #[test]
    fn widening_equality_checks_each_literal() {
        let narrow = LogicalPlan::TableScan(TableScanSpec::new(
            "s",
            Schema::new(vec![Field::new("x", DataType::Int32, true)]),
        ));
        let input = inner_join(
            narrow,
            scan("t", &["y"]),
            vec![(goose_ir::cast(col("x"), DataType::Int64), col("y"))],
        );
        let out = infer(filter(
            input.clone(),
            col("y").gte(lit(3i64)).and(col("y").lt(lit(8i64))),
        ));
        assert!(out.any_expr(&mut |e| e == &col("x").gte(lit(3i32))));
        assert!(out.any_expr(&mut |e| e == &col("x").lt(lit(8i32))));
        let out = infer(filter(input.clone(), col("x").gt(lit(2i32))));
        assert!(out.any_expr(&mut |e| e == &col("y").gt(lit(2i64))));
        let p = filter(input, col("y").lt(lit(i64::MAX)));
        assert_eq!(infer(p.clone()), p);
    }

    #[test]
    fn pruning_preserves_errors_and_distinctness() {
        let t = scan("t", &["a"]);
        let dead = filter(
            t.clone(),
            col("a").lt(lit(1i64)).and(col("a").gt(lit(2i64))),
        );
        let join = inner_join(
            filter(t.clone(), col("a").eq(lit(1i64))),
            filter(scan("u", &["b"]), col("b").eq(lit(2i64))),
            vec![(col("a"), col("b"))],
        );
        for p in [dead.clone(), join] {
            assert!(matches!(
                infer(p),
                LogicalPlan::EmptyRelation {
                    produce_one_row: false,
                    ..
                }
            ));
        }
        let union = |inputs| LogicalPlan::Union {
            all: false,
            inputs,
            schema: t.schema(),
        };
        assert!(matches!(
            infer(union(vec![dead, t.clone()])),
            LogicalPlan::Distinct { .. }
        ));
        let fail = filter(
            t.clone(),
            (lit(1i64) / col("a"))
                .gt(lit(0.0f64))
                .and(col("a").lt(lit(1i64)))
                .and(col("a").gt(lit(2i64))),
        );
        let p = union(vec![fail, t.clone()]);
        assert_eq!(
            EquivalencePropagation.optimize(p.clone()).unwrap(),
            (p, false)
        );
    }

    #[test]
    fn propagates_preserved_keys_through_inner_joins_and_onto_the_optional_input() {
        let scan = |name: &str| {
            LogicalPlan::TableScan(TableScanSpec::new(
                name,
                Schema::new(vec![Field::new(name, DataType::Int64, true)]),
            ))
        };
        let join = |a: LogicalPlan, b: LogicalPlan, key: &str, to: &str, ty| LogicalPlan::Join {
            schema: a.schema().merge(&b.schema()),
            left: Box::new(a),
            right: Box::new(b),
            on: vec![(col(key), col(to))],
            join_type: ty,
            filter: None,
        };
        let input = join(
            join(
                join(scan("a"), scan("b"), "a", "b", JoinType::Inner),
                scan("c"),
                "b",
                "c",
                JoinType::Inner,
            ),
            scan("d"),
            "c",
            "d",
            JoinType::Left,
        );
        let pred = col("a").gt(lit(5i64)).and(Expr::InList {
            expr: Box::new(col("a")),
            list: vec![lit(6i64), lit(9i64)],
            negated: false,
        });
        let plan = crate::Optimizer::new()
            .optimize(LogicalPlan::Filter {
                input: Box::new(input),
                predicate: pred,
            })
            .unwrap();
        fn verify(plan: &LogicalPlan) {
            if let LogicalPlan::TableScan(spec) = plan {
                assert!(spec.filters.contains(&col(&spec.table_name).gte(lit(6i64))));
                assert!(
                    spec.filters
                        .iter()
                        .any(|e| matches!(e, Expr::InList { .. }))
                );
            }
            for child in plan.children() {
                verify(child);
            }
        }
        verify(&plan);
    }

    #[test]
    fn substitutes_constant_dimension_column_and_drops_constant_group_and_join_keys() {
        let fact = LogicalPlan::TableScan(TableScanSpec::new(
            "sales",
            Schema::new(vec![
                Field::new("s_date_sk", DataType::Int32, false),
                Field::new("s_item_sk", DataType::Int32, false),
                Field::new("s_amt", DataType::Int64, false),
            ]),
        ));
        let dim = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "date_dim",
                Schema::new(vec![
                    Field::new("d_date_sk", DataType::Int32, false),
                    Field::new("d_year", DataType::Int32, false),
                ]),
            ))),
            predicate: col("d_year").eq(lit(2000i32)),
        };
        let joined = LogicalPlan::Join {
            schema: fact.schema().merge(&dim.schema()),
            left: Box::new(fact),
            right: Box::new(dim),
            on: vec![(col("s_date_sk"), col("d_date_sk"))],
            join_type: JoinType::Inner,
            filter: None,
        };
        let agg = LogicalPlan::Aggregate {
            input: Box::new(joined),
            group_exprs: vec![col("d_year"), col("s_item_sk")],
            aggr_exprs: vec![goose_ir::sum(col("s_amt"))],
            default_groups: vec![],
            schema: Schema::new(vec![
                Field::new("d_year", DataType::Int32, false),
                Field::new("s_item_sk", DataType::Int32, false),
                Field::new("SUM(s_amt)", DataType::Int64, true),
            ]),
        };
        let optimized = crate::Optimizer::new().optimize(agg).unwrap();
        let mut saw_agg = false;
        let mut saw_const_year = false;
        fn walk(p: &LogicalPlan, saw_agg: &mut bool, saw_const_year: &mut bool) {
            match p {
                LogicalPlan::Aggregate { group_exprs, .. } => {
                    *saw_agg = true;
                    assert_eq!(
                        group_exprs.len(),
                        1,
                        "constant d_year group key must be dropped"
                    );
                }
                LogicalPlan::Project { exprs, .. }
                    if exprs
                        .iter()
                        .any(|e| matches!(unalias(e), Expr::Literal(ScalarValue::Int32(2000)))) =>
                {
                    *saw_const_year = true;
                }
                _ => {}
            }
            for c in p.children() {
                walk(c, saw_agg, saw_const_year);
            }
        }
        walk(&optimized, &mut saw_agg, &mut saw_const_year);
        assert!(saw_agg);
        assert!(saw_const_year);
    }

    #[test]
    fn right_deep_left_semi_chain_stays_linear() {
        let mut plan = scan("t256", &["k"]);
        for i in (0..256).rev() {
            let left = scan(&format!("t{i}"), &["k"]);
            let schema = left.schema();
            plan = LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(plan),
                join_type: JoinType::LeftSemi,
                on: vec![(col("k"), col("k"))],
                filter: None,
                schema,
            };
        }
        let (_, changed) = EquivalencePropagation.optimize(plan).unwrap();
        assert!(!changed);

        // Alternating Filter / Distinct and Filter / SubqueryAlias / Distinct chains reuse
        // bottom-up boundary properties in O(N) without retaining intermediate Filter copies.
        let mut alt = scan("t", &["k"]);
        for i in 0..256 {
            let distinct = LogicalPlan::Distinct {
                input: Box::new(alt),
            };
            let distinct_schema = distinct.schema();
            let aliased = LogicalPlan::SubqueryAlias {
                input: Box::new(distinct),
                alias: format!("q{i}"),
                schema: distinct_schema,
            };
            alt = filter(aliased, col("k").gt(lit(0i64)));
        }
        let (_, changed) = EquivalencePropagation.optimize(alt).unwrap();
        assert!(!changed);

        // Deep uninterrupted Filter chain over a large constant retains only boundary properties.
        let mut deep_const = project(
            scan("big", &["k"]),
            vec![
                col("k"),
                lit(ScalarValue::Utf8("x".repeat(64 << 10))).alias("blob"),
            ],
        );
        for i in 0..256_i64 {
            deep_const = filter(deep_const, col("k").gt(lit(i)));
        }
        let (_, changed) = EquivalencePropagation.optimize(deep_const).unwrap();
        assert!(!changed);

        // Alternating SubqueryAlias / Filter chain over a large constant stays O(N) time
        // and O(1) arena memory (never retains intermediate copies or re-walks the chain).
        let mut deep_alias_const = project(
            scan("big_a", &["k"]),
            vec![
                col("k"),
                lit(ScalarValue::Utf8("x".repeat(64 << 10))).alias("blob"),
            ],
        );
        for i in 0..256_i64 {
            let s = deep_alias_const.schema();
            deep_alias_const = LogicalPlan::SubqueryAlias {
                input: Box::new(deep_alias_const),
                alias: format!("a{i}"),
                schema: s,
            };
            deep_alias_const = filter(deep_alias_const, col("k").gt(lit(i)));
        }
        let (_, changed) = EquivalencePropagation.optimize(deep_alias_const).unwrap();
        assert!(!changed);

        // Joining a WithCtes subtree with 64 chained CTE definitions against constrained keys
        // reuses the propagated scope without quadratic/cubic scope rebuilding in `enforced`.
        let base_cte = scan("c_base", &["k0", "k1"]);
        let base_cte_schema = base_cte.schema();
        let mut chain_ctes = vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: base_cte,
        }];
        for id in 2..=64_u64 {
            chain_ctes.push(goose_ir::CteDef {
                id,
                materialized: true,
                plan: LogicalPlan::CteRef {
                    id: id - 1,
                    schema: base_cte_schema.clone(),
                },
            });
        }
        let chain_with = LogicalPlan::WithCtes {
            ctes: chain_ctes,
            body: Box::new(LogicalPlan::CteRef {
                id: 64,
                schema: base_cte_schema,
            }),
        };
        let chain_rhs = filter(
            scan("c_rhs", &["r0", "r1"]),
            col("r0").lte(lit(10i64)).and(col("r1").lte(lit(20i64))),
        );
        let chain_join = inner_join(
            chain_with,
            chain_rhs.clone(),
            vec![(col("k0"), col("r0")), (col("k1"), col("r1"))],
        );
        crate::assert_converges(&chain_join);

        // Wrapping the chained WithCtes + identity Project in SubqueryAlias still preserves
        // cached CTE scopes and rejects non-affine projections before scope materialization.
        let base_cte2 = scan("c_base2", &["k0", "k1"]);
        let base_cte2_schema = base_cte2.schema();
        let mut chain_ctes2 = vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: base_cte2,
        }];
        for id in 2..=64_u64 {
            chain_ctes2.push(goose_ir::CteDef {
                id,
                materialized: true,
                plan: LogicalPlan::CteRef {
                    id: id - 1,
                    schema: base_cte2_schema.clone(),
                },
            });
        }
        let wrapped_with = LogicalPlan::WithCtes {
            ctes: chain_ctes2,
            body: Box::new(project(
                LogicalPlan::CteRef {
                    id: 64,
                    schema: base_cte2_schema,
                },
                vec![col("k0"), col("k1")],
            )),
        };
        let wrapped_schema = wrapped_with.schema();
        let aliased_with = LogicalPlan::SubqueryAlias {
            input: Box::new(wrapped_with),
            alias: "cw".to_owned(),
            schema: wrapped_schema,
        };
        let wrapped_join = inner_join(
            aliased_with,
            chain_rhs,
            vec![
                (goose_ir::qualified_col("cw", "k0"), col("r0")),
                (goose_ir::qualified_col("cw", "k1"), col("r1")),
            ],
        );
        crate::assert_converges(&wrapped_join);

        // SubqueryAlias over a Variant equality filter still propagates `a = lit AND a = b -> b =
        // lit` without substituting the Variant column itself.
        let v_a = LogicalPlan::TableScan(TableScanSpec::new(
            "va",
            Schema::new(vec![Field::new("a", DataType::Variant, false)]),
        ));
        let v_b = LogicalPlan::TableScan(TableScanSpec::new(
            "vb",
            Schema::new(vec![Field::new("b", DataType::Variant, false)]),
        ));
        let v_lit = lit(ScalarValue::Variant(
            goose_ir::variant::VariantValue::decimal128(10, 1),
        ));
        let v_filtered = filter(v_a, col("a").eq(v_lit.clone()));
        let v_schema = v_filtered.schema();
        let v_aliased = LogicalPlan::SubqueryAlias {
            input: Box::new(v_filtered),
            alias: "qa".to_owned(),
            schema: v_schema,
        };
        let v_join = inner_join(
            v_aliased,
            v_b,
            vec![(goose_ir::qualified_col("qa", "a"), col("b"))],
        );
        let (v_out, v_changed) = EquivalencePropagation
            .optimize(project(
                v_join,
                vec![goose_ir::qualified_col("qa", "a"), col("b")],
            ))
            .unwrap();
        assert!(v_changed);
        let LogicalPlan::Project {
            input: v_in,
            exprs: v_exprs,
            ..
        } = &v_out
        else {
            panic!("expected project: {v_out}")
        };
        assert!(v_exprs.iter().all(|e| matches!(e, Expr::Column { .. })));
        assert!(v_in.any_expr(&mut |e| {
            matches!(
                e,
                Expr::BinaryExpr {
                    left,
                    op: BinaryOp::Eq,
                    right,
                    ..
                } if matches!(&**left, Expr::Column { name, .. } if name == "b") && **right == v_lit
            )
        }));

        // Expand inference (`x AS k` with `k < v AND v <= 5` -> `x < 5` pushed below Expand)
        // must both push the bound to the child and converge without alias oscillation.
        let exp_input = scan("e", &["x", "a", "b"]);
        let exp_schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]);
        let expand = LogicalPlan::Expand {
            input: Box::new(exp_input),
            projections: vec![
                vec![col("x").alias("k"), col("a")],
                vec![col("x").alias("k"), col("b")],
            ],
            schema: exp_schema,
        };
        let exp_plan = filter(expand, col("k").lt(col("v")).and(col("v").lte(lit(5i64))));
        crate::assert_converges(&exp_plan);
        let opt_exp = crate::Optimizer::new().optimize(exp_plan).unwrap();
        let mut pushed_to_child = false;
        let mut cur = &opt_exp;
        while let LogicalPlan::Filter { input, .. } = cur {
            cur = input;
        }
        if let LogicalPlan::Expand { input, .. } = cur
            && let LogicalPlan::Filter { predicate, .. } = input.as_ref()
        {
            pushed_to_child = split_conjunction(predicate.clone())
                .iter()
                .any(|p| p == &col("x").lt(lit(5i64)));
        }
        assert!(
            pushed_to_child,
            "expected inferred bound `x < 5` to reach Expand child, got {opt_exp:?}"
        );

        // Materialized WithCtes joined on `x < v` with `v <= 5` converges without oscillation.
        let cte_src = scan("wc", &["x"]);
        let cte_schema = cte_src.schema();
        let cte_left = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                materialized: true,
                plan: cte_src,
            }],
            body: Box::new(LogicalPlan::CteRef {
                id: 1,
                schema: cte_schema.clone(),
            }),
        };
        let cte_right = filter(scan("wr", &["v"]), col("v").lte(lit(5i64)));
        let cte_join_schema = cte_schema.merge(&cte_right.schema());
        let cte_join = LogicalPlan::Join {
            left: Box::new(cte_left),
            right: Box::new(cte_right),
            join_type: JoinType::Inner,
            on: vec![],
            filter: Some(col("x").lt(col("v"))),
            schema: cte_join_schema,
        };
        crate::assert_converges(&cte_join);

        // SubqueryAlias over Filter -> Limit -> Filter preserves proven domain across Limit.
        let lim_inner = filter(
            LogicalPlan::Limit {
                input: Box::new(filter(scan("al", &["k", "s"]), col("k").lte(lit(5i64)))),
                skip: 0,
                fetch: Some(10),
            },
            col("s").gt(lit(0i64)),
        );
        let lim_schema = lim_inner.schema();
        let aliased_lim = LogicalPlan::SubqueryAlias {
            input: Box::new(lim_inner),
            alias: "q".to_owned(),
            schema: lim_schema,
        };
        let lim_rhs = scan("ar", &["j"]);
        let lim_join_schema = aliased_lim.schema().merge(&lim_rhs.schema());
        let lim_join = LogicalPlan::Join {
            left: Box::new(aliased_lim),
            right: Box::new(lim_rhs),
            join_type: JoinType::Inner,
            on: vec![(col("k"), col("j"))],
            filter: None,
            schema: lim_join_schema,
        };
        let (lim_out, lim_changed) = EquivalencePropagation.optimize(lim_join).unwrap();
        assert!(lim_changed);
        let LogicalPlan::Filter { predicate, .. } = &lim_out else {
            panic!("expected inferred j <= 5 filter above join");
        };
        assert!(
            split_conjunction(predicate.clone())
                .iter()
                .any(|p| p == &col("j").lte(lit(5i64)))
        );

        // Malformed Expand schema (Float64 literal for Int64 output) must not collapse on
        // contradiction in EquivalencePropagation.
        let bad_expand = LogicalPlan::Expand {
            input: Box::new(LogicalPlan::EmptyRelation {
                produce_one_row: true,
                schema: Schema::empty(),
            }),
            projections: vec![vec![lit(ScalarValue::Float64(f64::NAN))]],
            schema: Schema::new(vec![Field::new("k", DataType::Int64, true)]),
        };
        let (bad_out, bad_changed) = EquivalencePropagation
            .optimize(filter(
                bad_expand,
                col("k").eq(lit(1i64)).and(col("k").eq(lit(2i64))),
            ))
            .unwrap();
        assert!(!bad_changed);
        assert!(!matches!(bad_out, LogicalPlan::EmptyRelation { .. }));

        // Cached Variant facts must NOT replay when `allow_ineq` is false (fallible outer join
        // right side): extending `v_join` with a fallible LEFT JOIN must not push `c = lit`.
        let vr = LogicalPlan::TableScan(TableScanSpec::new(
            "vr",
            Schema::new(vec![
                Field::new("c", DataType::Variant, false),
                Field::new("s", DataType::Utf8, false),
            ]),
        ));
        let vr_proj = project(
            vr,
            vec![
                col("c"),
                Expr::Cast {
                    expr: Box::new(col("s")),
                    data_type: DataType::Int64,
                }
                .alias("n"),
            ],
        );
        let v_a2 = LogicalPlan::TableScan(TableScanSpec::new(
            "va2",
            Schema::new(vec![Field::new("a", DataType::Variant, false)]),
        ));
        let v_b2 = LogicalPlan::TableScan(TableScanSpec::new(
            "vb2",
            Schema::new(vec![Field::new("b", DataType::Variant, false)]),
        ));
        let v_f2 = filter(v_a2, col("a").eq(v_lit.clone()));
        let v_s2 = v_f2.schema();
        let v_al2 = LogicalPlan::SubqueryAlias {
            input: Box::new(v_f2),
            alias: "qa2".to_owned(),
            schema: v_s2,
        };
        let v_inner2 = inner_join(
            v_al2,
            v_b2,
            vec![(goose_ir::qualified_col("qa2", "a"), col("b"))],
        );
        let lj_schema = v_inner2.schema().merge(&vr_proj.schema());
        let v_left_fallible = LogicalPlan::Join {
            left: Box::new(v_inner2),
            right: Box::new(vr_proj),
            join_type: JoinType::Left,
            on: vec![(col("b"), col("c"))],
            filter: None,
            schema: lj_schema,
        };
        let opt_v_left = crate::Optimizer::new().optimize(v_left_fallible).unwrap();
        let LogicalPlan::Join { right: opt_vr, .. } = &opt_v_left else {
            panic!("expected left join: {opt_v_left}")
        };
        assert!(
            !opt_vr.any_expr(&mut |e| *e == v_lit),
            "Variant equality must not push into fallible LEFT JOIN right side: {opt_v_left}"
        );

        // Cached CTE scope must forward through Union branches so DATE_ADD inversion converges.
        let date_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "dt_src",
            Schema::new(vec![Field::new("d", DataType::Date32, false)]),
        ));
        let dt_cte = filter(date_scan, col("d").lte(lit(ScalarValue::Date32(18628))));
        let dt_cte_schema = dt_cte.schema();
        let make_dt_branch = || {
            let cte_ref = LogicalPlan::CteRef {
                id: 77,
                schema: dt_cte_schema.clone(),
            };
            let plus_one = Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::DateAdd,
                args: vec![lit("day"), lit(1i64), col("d")],
                data_type: DataType::Date32,
            }
            .alias("d1");
            project(cte_ref, vec![plus_one])
        };
        let dt_b1 = make_dt_branch();
        let dt_union_schema = dt_b1.schema();
        let dt_union = LogicalPlan::Union {
            inputs: vec![dt_b1, make_dt_branch()],
            all: true,
            schema: dt_union_schema,
        };
        let dt_with = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 77,
                materialized: true,
                plan: dt_cte,
            }],
            body: Box::new(dt_union),
        };
        let dt_rhs = LogicalPlan::TableScan(TableScanSpec::new(
            "dt_rhs",
            Schema::new(vec![Field::new("d2", DataType::Date32, false)]),
        ));
        let dt_join = filter(
            inner_join(dt_with, dt_rhs, vec![(col("d1"), col("d2"))]),
            col("d2").gte(lit(ScalarValue::Date32(18000))),
        );
        crate::assert_converges(&dt_join);

        // Right-deep chain of 400 cross joins with Variant equalities merges without cubic blowup.
        let make_v_leaf = |i: usize| {
            let name = format!("v{i}");
            let sc = LogicalPlan::TableScan(TableScanSpec::new(
                format!("vt{i}"),
                Schema::new(vec![Field::new(&name, DataType::Variant, false)]),
            ));
            filter(sc, col(&name).eq(v_lit.clone()))
        };
        let mut deep_v = make_v_leaf(399);
        for i in (0..399).rev() {
            let l = make_v_leaf(i);
            let s = l.schema().merge(&deep_v.schema());
            deep_v = LogicalPlan::Join {
                left: Box::new(l),
                right: Box::new(deep_v),
                join_type: JoinType::Cross,
                on: vec![],
                filter: None,
                schema: s,
            };
        }
        let _ = EquivalencePropagation.optimize(deep_v).unwrap();

        // Flat WithCtes with 500 definitions constructs ScopeLayer in linear time.
        let mut flat_ctes = Vec::with_capacity(500);
        let base_cte = scan("flat_base", &["x"]);
        let base_s = base_cte.schema();
        for id in 1..=500u64 {
            flat_ctes.push(goose_ir::CteDef {
                id,
                materialized: true,
                plan: base_cte.clone(),
            });
        }
        let flat_with = LogicalPlan::WithCtes {
            ctes: flat_ctes,
            body: Box::new(LogicalPlan::CteRef {
                id: 500,
                schema: base_s,
            }),
        };
        let _ = EquivalencePropagation.optimize(flat_with).unwrap();

        // Chain `x0 < x1 < ... < x499` with `xi > i` skips subsumed weaker predicates without
        // quadratic queue/seen blowup.
        let chain_cols: Vec<String> = (0..500).map(|i| format!("x{i}")).collect();
        let chain_refs: Vec<&str> = chain_cols.iter().map(String::as_str).collect();
        let mut chain_preds = Vec::with_capacity(999);
        for i in 0..499 {
            chain_preds.push(col(&chain_cols[i]).lt(col(&chain_cols[i + 1])));
        }
        for (i, name) in chain_cols.iter().enumerate() {
            chain_preds.push(col(name).gt(lit(i as i64)));
        }
        let chain_plan = filter(
            scan("ineq_chain", &chain_refs),
            combine_conjunction(chain_preds).unwrap(),
        );
        let (_, chain_changed) = EquivalencePropagation.optimize(chain_plan).unwrap();
        assert!(!chain_changed);

        // Reverse chain `x0 < x1 < ... < x499` with `xi > 500 - i` propagates strongest endpoint
        // first and emits only the final 499 bounds (not 124,750 intermediate bounds).
        let mut rev_preds = Vec::with_capacity(999);
        for i in 0..499 {
            rev_preds.push(col(&chain_cols[i]).lt(col(&chain_cols[i + 1])));
        }
        for (i, name) in chain_cols.iter().enumerate() {
            rev_preds.push(col(name).gt(lit((500 - i) as i64)));
        }
        let rev_plan = filter(
            scan("rev_ineq_chain", &chain_refs),
            combine_conjunction(rev_preds).unwrap(),
        );
        let (rev_out, rev_changed) = EquivalencePropagation.optimize(rev_plan).unwrap();
        assert!(rev_changed);
        let LogicalPlan::Filter { predicate, .. } = &rev_out else {
            panic!("expected outer inferred filter");
        };
        assert_eq!(split_conjunction(predicate.clone()).len(), 499);

        // Reverse BETWEEN chain `x0 < x1 < ... < x499` with `xi BETWEEN (500 - i) AND 2000`
        // splits endpoints into heap priorities so both lower and upper transfer in O(N).
        let mut bet_preds = Vec::with_capacity(999);
        for i in 0..499 {
            bet_preds.push(col(&chain_cols[i]).lt(col(&chain_cols[i + 1])));
        }
        for (i, name) in chain_cols.iter().enumerate() {
            bet_preds.push(Expr::Between {
                expr: Box::new(col(name)),
                low: Box::new(lit((500 - i) as i64)),
                high: Box::new(lit(2000i64)),
                negated: false,
            });
        }
        let bet_plan = filter(
            scan("bet_chain", &chain_refs),
            combine_conjunction(bet_preds).unwrap(),
        );
        let (bet_out, bet_changed) = EquivalencePropagation.optimize(bet_plan).unwrap();
        assert!(bet_changed);
        let LogicalPlan::Filter { predicate, .. } = &bet_out else {
            panic!("expected outer inferred filter for BETWEEN chain");
        };
        // 499 lower bounds (`x1 > 500` .. `x499 > 500`) + 499 upper bounds (`x0 < 2000` .. `x498 <
        // 2000`).
        assert_eq!(split_conjunction(predicate.clone()).len(), 998);

        // 400-leaf right-deep inner join with independent singletons merges DirectConsts in
        // O(N log N) via lazy shift + small-to-large merging.
        let mut rd_plan = filter(scan("rd0", &["k0", "j0"]), col("k0").eq(lit(0i64)));
        for i in 1..400 {
            let tbl = format!("rd{i}");
            let kname = format!("k{i}");
            let jname = format!("j{i}");
            let leaf = filter(scan(&tbl, &[&kname, &jname]), col(&kname).eq(lit(i as i64)));
            let ls = rd_plan.schema();
            let rs = leaf.schema();
            rd_plan = LogicalPlan::Join {
                left: Box::new(leaf),
                right: Box::new(rd_plan),
                join_type: JoinType::Inner,
                on: vec![(col(&jname), col("j0"))],
                filter: None,
                schema: rs.merge(&ls),
            };
        }
        let _ = EquivalencePropagation.optimize(rd_plan).unwrap();

        // Reversed mixed-type BETWEEN chain (`xi BETWEEN (500 - i) AND 2000.5f64` in
        // reverse order) still prioritizes the matching Int64 lower bound in O(N).
        let mut mixed_bet_preds = Vec::with_capacity(999);
        for i in 0..499 {
            mixed_bet_preds.push(col(&chain_cols[i]).lt(col(&chain_cols[i + 1])));
        }
        for i in (0..500).rev() {
            mixed_bet_preds.push(Expr::Between {
                expr: Box::new(col(&chain_cols[i])),
                low: Box::new(lit((500 - i) as i64)),
                high: Box::new(lit(2000.5f64)),
                negated: false,
            });
        }
        let mixed_bet_plan = filter(
            scan("mixed_bet_chain", &chain_refs),
            combine_conjunction(mixed_bet_preds).unwrap(),
        );
        let (mixed_bet_out, mixed_bet_changed) =
            EquivalencePropagation.optimize(mixed_bet_plan).unwrap();
        assert!(mixed_bet_changed);
        let LogicalPlan::Filter { predicate, .. } = &mixed_bet_out else {
            panic!("expected outer inferred filter for mixed BETWEEN chain");
        };
        assert_eq!(split_conjunction(predicate.clone()).len(), 499);

        // 200 nested Filter(Distinct(prev), x < y AND x > i) ABOVE a Project with an
        // unrelated computed column `TRIM(s) AS z` over Filter(s IS NOT NULL, Scan):
        // per-slot opacity keeps `x`/`y` non-opaque so each level skips enforcement walk in O(1).
        let base_s = LogicalPlan::TableScan(goose_ir::TableScanSpec::new(
            "nested_dist",
            Schema::new(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("y", DataType::Int64, true),
                Field::new("s", DataType::Utf8, true),
            ]),
        ));
        let mut nested_dist = LogicalPlan::Project {
            input: Box::new(filter(base_s, Expr::IsNotNull(Box::new(col("s"))))),
            exprs: vec![
                col("x"),
                col("y"),
                Expr::ScalarFunction {
                    func: goose_ir::ScalarFunc::Trim,
                    args: vec![col("s")],
                    data_type: DataType::Utf8,
                }
                .alias("z"),
            ],
            schema: Schema::new(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("y", DataType::Int64, true),
                Field::new("z", DataType::Utf8, true),
            ]),
        };
        for i in 1..=200i64 {
            nested_dist = filter(
                LogicalPlan::Distinct {
                    input: Box::new(nested_dist),
                },
                col("x").lt(col("y")).and(col("x").gt(lit(i))),
            );
        }
        let (_, nested_dist_changed) = EquivalencePropagation.optimize(nested_dist).unwrap();
        assert!(nested_dist_changed);

        // 200 nested Filter(Distinct(prev), x = y AND x <> i) rooted at a SubqueryAlias over
        // Filter(x IS NOT NULL, Scan): SubqueryAlias preserves ExactDomainMap so checks stay O(1).
        let neq_scan = scan("nested_neq", &["x", "y"]);
        let neq_x = neq_scan.schema_ref().field(0).clone();
        let aliased_schema = Schema::new(vec![
            Field::new("x", DataType::Int64, true).with_qualifier("s"),
            Field::new("y", DataType::Int64, true).with_qualifier("s"),
        ]);
        let mut nested_neq: LogicalPlan = LogicalPlan::SubqueryAlias {
            input: Box::new(filter(neq_scan, goose_ir::is_not_null(col_ref(&neq_x)))),
            alias: "s".to_string(),
            schema: aliased_schema,
        };
        let aliased_x = nested_neq.schema_ref().field(0).clone();
        let aliased_y = nested_neq.schema_ref().field(1).clone();
        for i in 1..=200i64 {
            nested_neq = filter(
                LogicalPlan::Distinct {
                    input: Box::new(nested_neq),
                },
                col_ref(&aliased_x)
                    .eq(col_ref(&aliased_y))
                    .and(col_ref(&aliased_x).neq(lit(i))),
            );
        }
        let (_, nested_neq_changed) = EquivalencePropagation.optimize(nested_neq).unwrap();
        assert!(nested_neq_changed);

        // Deferred Filter inside CrossJoin under Project(x, ...) for 200 levels must not
        // deep-clone ExactDomainMap while PropArena still holds its boundary Rc.
        let mut proj_cj: LogicalPlan = scan("pcj_0", &["x"]);
        let pcj_x = proj_cj.schema_ref().field(0).clone();
        for i in 1..=200i64 {
            let right_scan = scan(&format!("pcj_y_{i}"), &[&format!("y_{i}")]);
            let flt = filter(proj_cj, col_ref(&pcj_x).neq(lit(i)));
            let cj = LogicalPlan::Join {
                schema: flt.schema().merge(&right_scan.schema()),
                left: Box::new(flt),
                right: Box::new(right_scan),
                join_type: JoinType::Cross,
                on: vec![],
                filter: None,
            };
            proj_cj = LogicalPlan::Project {
                input: Box::new(cj),
                exprs: vec![col_ref(&pcj_x)],
                schema: Schema::new(vec![pcj_x.clone()]),
            };
        }
        let _ = EquivalencePropagation.optimize(proj_cj).unwrap();

        // Discarded projection slots must NOT leak into subsequent join slots:
        // Join(Filter(a <> 1, L(a)), Distinct(CrossJoin(Project(x, Filter(y <> 1, A(x, y))),
        // B(y))), a = y) must still infer `y <> 1` for B(y).
        let leak_l = scan("leak_l", &["a"]);
        let leak_a_field = Field::new("a", DataType::Int64, true);
        let leak_x_field = Field::new("x", DataType::Int64, true);
        let leak_y_field = Field::new("y", DataType::Int64, true);
        let leak_a_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "leak_a",
            Schema::new(vec![leak_x_field.clone(), leak_y_field.clone()]),
        ));
        let leak_b_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "leak_b",
            Schema::new(vec![leak_y_field.clone()]),
        ));
        let leak_proj = LogicalPlan::Project {
            input: Box::new(filter(leak_a_scan, col_ref(&leak_y_field).neq(lit(1i64)))),
            exprs: vec![col_ref(&leak_x_field)],
            schema: Schema::new(vec![leak_x_field.clone()]),
        };
        let leak_rhs = LogicalPlan::Distinct {
            input: Box::new(LogicalPlan::Join {
                schema: Schema::new(vec![leak_x_field, leak_y_field.clone()]),
                left: Box::new(leak_proj),
                right: Box::new(leak_b_scan),
                join_type: JoinType::Cross,
                on: vec![],
                filter: None,
            }),
        };
        let leak_join = LogicalPlan::Join {
            schema: leak_l.schema().merge(&leak_rhs.schema()),
            left: Box::new(filter(leak_l, col_ref(&leak_a_field).neq(lit(1i64)))),
            right: Box::new(leak_rhs),
            join_type: JoinType::Inner,
            on: vec![(col_ref(&leak_a_field), col_ref(&leak_y_field))],
            filter: None,
        };
        let (leak_out, leak_changed) = EquivalencePropagation.optimize(leak_join).unwrap();
        assert!(
            leak_changed
                && matches!(&leak_out, LogicalPlan::Filter { predicate, .. } if predicate.any_expr(&mut |e| e == &col_ref(&leak_y_field).neq(lit(1i64)))),
            "dropped slot A.y <> 1 must not suppress inferring B.y <> 1: {leak_out}"
        );

        // Stronger existing date bound below DATE_ADD('day', 1, d) must suppress weaker
        // inferred bound and reach a fixed point across EquivalencePropagation + FilterMerge.
        let dt_l = LogicalPlan::TableScan(TableScanSpec::new(
            "dt_l",
            Schema::new(vec![Field::new("d", DataType::Date32, true)]),
        ));
        let dt_d = dt_l.schema_ref().field(0).clone();
        let dt_x = Field::new("x", DataType::Date32, true);
        let dt_l_proj = LogicalPlan::Project {
            input: Box::new(filter(
                dt_l,
                col_ref(&dt_d)
                    .gte(lit(ScalarValue::Date32(0)))
                    .and(col_ref(&dt_d).lt(lit(ScalarValue::Date32(3)))),
            )),
            exprs: vec![
                Expr::ScalarFunction {
                    func: goose_ir::ScalarFunc::DateAdd,
                    args: vec![lit("day"), lit(1i64), col_ref(&dt_d)],
                    data_type: DataType::Date32,
                }
                .alias("x"),
            ],
            schema: Schema::new(vec![dt_x.clone()]),
        };
        let dt_r = LogicalPlan::TableScan(TableScanSpec::new(
            "dt_r",
            Schema::new(vec![Field::new("b", DataType::Date32, true)]),
        ));
        let dt_b = dt_r.schema_ref().field(0).clone();
        let dt_r_flt = filter(dt_r, col_ref(&dt_b).lte(lit(ScalarValue::Date32(5))));
        let dt_join = LogicalPlan::Join {
            schema: dt_l_proj.schema().merge(&dt_r_flt.schema()),
            left: Box::new(dt_l_proj),
            right: Box::new(dt_r_flt),
            join_type: JoinType::Inner,
            on: vec![],
            filter: Some(col_ref(&dt_x).lt(col_ref(&dt_b))),
        };
        crate::assert_converges(&dt_join);

        // Widened >64-element IN list on both sides of a Join reaches a fixed point even when
        // the left list is strictly weaker (0,1,2,4,...,128 vs 0,2,4,...,128) or crosses a
        // widening integer cast (Int32 -> Int64).
        let l_scan = scan("li", &["a"]);
        let r_scan = scan("ri", &["b"]);
        let big_in = |field: &Field| Expr::InList {
            expr: Box::new(col_ref(field)),
            list: (0..=64i64).map(|v| lit(v * 2)).collect(),
            negated: false,
        };
        let weaker_in = |field: &Field| {
            let mut list: Vec<Expr> = (0..=64i64).map(|v| lit(v * 2)).collect();
            list.insert(1, lit(1i64));
            Expr::InList {
                expr: Box::new(col_ref(field)),
                list,
                negated: false,
            }
        };
        let l_in = filter(l_scan.clone(), weaker_in(l_scan.schema_ref().field(0)));
        let r_in = LogicalPlan::Distinct {
            input: Box::new(filter(r_scan.clone(), big_in(r_scan.schema_ref().field(0)))),
        };
        let join_in = LogicalPlan::Join {
            schema: l_in.schema().merge(&r_in.schema()),
            left: Box::new(l_in),
            right: Box::new(r_in),
            join_type: JoinType::Inner,
            on: vec![(
                col_ref(l_scan.schema_ref().field(0)),
                col_ref(r_scan.schema_ref().field(0)),
            )],
            filter: None,
        };
        crate::assert_converges(&join_in);
        let (_, in_changed) = EquivalencePropagation.optimize(join_in).unwrap();
        assert!(
            !in_changed,
            "weaker >64-element IN list implied by stronger right IN list must not be re-emitted"
        );
        // Same convergence check across a widening Int32 -> Int64 cast.
        let r_i32 = LogicalPlan::TableScan(TableScanSpec::new(
            "ri32",
            Schema::new(vec![Field::new("b32", DataType::Int32, true)]),
        ));
        let b32_field = r_i32.schema_ref().field(0).clone();
        let b64_field = Field::new("b64", DataType::Int64, true);
        let r_cast = LogicalPlan::Project {
            input: Box::new(filter(
                r_i32,
                Expr::InList {
                    expr: Box::new(col_ref(&b32_field)),
                    list: (0..=64i32).map(|v| lit(v * 2)).collect(),
                    negated: false,
                },
            )),
            exprs: vec![
                Expr::Cast {
                    expr: Box::new(col_ref(&b32_field)),
                    data_type: DataType::Int64,
                }
                .alias("b64"),
            ],
            schema: Schema::new(vec![b64_field.clone()]),
        };
        let l_in2 = filter(l_scan.clone(), weaker_in(l_scan.schema_ref().field(0)));
        let cast_join = LogicalPlan::Join {
            schema: l_in2.schema().merge(&r_cast.schema()),
            left: Box::new(l_in2),
            right: Box::new(r_cast),
            join_type: JoinType::Inner,
            on: vec![(col_ref(l_scan.schema_ref().field(0)), col_ref(&b64_field))],
            filter: None,
        };
        crate::assert_converges(&cast_join);
        let (_, cast_in_changed) = EquivalencePropagation.optimize(cast_join).unwrap();
        assert!(
            !cast_in_changed,
            "weaker >64-element IN list implied across widening Int32->Int64 cast must not be re-emitted"
        );

        // 50-level nested WithCtes prepass runs in O(N) across EquivalencePropagation,
        // PredicatePushdown, and InlineCte via CteBlockAnalysis.
        let mut nested_cte = scan("nc", &["k"]);
        for id in 1..=50u64 {
            let s = nested_cte.schema();
            nested_cte = LogicalPlan::WithCtes {
                ctes: vec![goose_ir::CteDef {
                    id,
                    materialized: true,
                    plan: nested_cte,
                }],
                body: Box::new(LogicalPlan::CteRef { id, schema: s }),
            };
        }
        let (nc1, _) = EquivalencePropagation.optimize(nested_cte).unwrap();
        let (nc2, _) = crate::rules::predicate_pushdown::PredicatePushdown
            .optimize(nc1)
            .unwrap();
        let (nc3, _) = crate::rules::cte::SharedCteFilters.optimize(nc2).unwrap();
        let _ = crate::rules::cte::InlineCte.optimize(nc3).unwrap();

        // 250-outer-CTE WithCtes where EACH outer definition wraps a nested WithCtes
        // containing Filter(k < Date32(6), CteRef) beneath negative DateAdd
        // (`DATE_ADD('day', -1, k) AS x`) and outer Filter(x < b AND b <= Date32(5)):
        // negative `-1` overflows `i32::MIN`, so `offset::inverse` MUST get `k >= Date32(0)`
        // from `inner_id` via `ScopeLayer::apply_to` (stopping at `active_layer` without
        // copying the 250 ancestor defs) to suppress `x < Date32(5)`.
        let mut nested_outer_ctes = Vec::with_capacity(250);
        let kb_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "fb",
            Schema::new(vec![
                Field::new("k", DataType::Date32, true),
                Field::new("b", DataType::Date32, true),
            ]),
        ));
        let k_field = kb_scan.schema_ref().field(0).clone();
        let b_field = kb_scan.schema_ref().field(1).clone();
        let base_kb = filter(
            kb_scan,
            col_ref(&k_field)
                .gte(lit(ScalarValue::Date32(0)))
                .and(col_ref(&k_field).lte(lit(ScalarValue::Date32(100)))),
        );
        let kb_schema = base_kb.schema();
        let x_field = Field::new("x", DataType::Date32, true);
        for id in 1..=250u64 {
            let inner_id = 10_000 + id;
            let filtered_ref = filter(
                LogicalPlan::CteRef {
                    id: inner_id,
                    schema: kb_schema.clone(),
                },
                col_ref(&k_field).lt(lit(ScalarValue::Date32(6))),
            );
            let date_add_expr = Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::DateAdd,
                args: vec![lit("day"), lit(-1i64), col_ref(&k_field)],
                data_type: DataType::Date32,
            };
            let proj_x = LogicalPlan::Project {
                input: Box::new(filtered_ref),
                exprs: vec![date_add_expr.alias("x"), col_ref(&b_field)],
                schema: Schema::new(vec![x_field.clone(), b_field.clone()]),
            };
            let inner_with = LogicalPlan::WithCtes {
                ctes: vec![goose_ir::CteDef {
                    id: inner_id,
                    materialized: true,
                    plan: base_kb.clone(),
                }],
                body: Box::new(proj_x),
            };
            nested_outer_ctes.push(goose_ir::CteDef {
                id,
                materialized: true,
                plan: filter(
                    inner_with,
                    col_ref(&x_field)
                        .lt(col_ref(&b_field))
                        .and(col_ref(&b_field).lte(lit(ScalarValue::Date32(5)))),
                ),
            });
        }
        let nested_outer_schema = nested_outer_ctes[0].plan.schema();
        let flat_plan = LogicalPlan::WithCtes {
            ctes: nested_outer_ctes,
            body: Box::new(LogicalPlan::CteRef {
                id: 250,
                schema: nested_outer_schema,
            }),
        };
        let (flat_out, flat_changed) = EquivalencePropagation.optimize(flat_plan).unwrap();
        assert!(
            !flat_changed
                && !flat_out
                    .any_expr(&mut |e| e == &col_ref(&x_field).lt(lit(ScalarValue::Date32(5)))),
            "ScopeLayer::apply_to + offset::inverse must resolve inner CTE lower bound for negative DateAdd"
        );
        // Directly assert ScopeLayer::apply_to stops at `active` (O(1) overlay, not 250 copies).
        let outer_map = Rc::new(std::cell::RefCell::new(HashMap::new()));
        for id in 1..=250u64 {
            outer_map.borrow_mut().insert(
                id,
                vec![(id as usize, Some(Rc::new(LogicalProperties::default())))],
            );
        }
        let outer_layer = Rc::new(ScopeLayer {
            parent: None,
            map: outer_map,
            limit: 251,
            def_count: 250,
        });
        let inner_map = Rc::new(std::cell::RefCell::new(HashMap::from([(
            10_001u64,
            vec![(0usize, Some(Rc::new(LogicalProperties::default())))],
        )])));
        let inner_layer = ScopeLayer {
            parent: Some(Rc::clone(&outer_layer)),
            map: inner_map,
            limit: 1,
            def_count: 1,
        };
        let mut overlay_scope = Scope::new();
        let mut overlay_undo = Vec::new();
        inner_layer.apply_to(Some(&outer_layer), &mut overlay_scope, &mut overlay_undo);
        assert_eq!(
            overlay_undo.len(),
            1,
            "ScopeLayer::apply_to must only overlay the inner layer when parent is active"
        );

        // Mixed-width literal `y <= 4i32` on Int64 column must NOT suppress transferable
        // `z <= 5i64` -> `y <= 5i64` -> `x < 5i64`.
        let mix_plan = filter(
            scan("mix_w", &["x", "y", "z"]),
            col("x")
                .lt(col("y"))
                .and(col("y").eq(col("z")))
                .and(col("y").lte(lit(4i32)))
                .and(col("z").lte(lit(5i64))),
        );
        let (mix_out, mix_changed) = EquivalencePropagation.optimize(mix_plan).unwrap();
        assert!(mix_changed);
        assert!(
            mix_out.any_expr(&mut |e| e == &col("x").lt(lit(5i64))),
            "expected `x < 5i64` despite non-transferable Int32 literal: {mix_out}"
        );
    }

    #[test]
    fn round24_exact_domain_convergence_and_complexity_regressions() {
        use goose_ir::TableScanSpec;
        use goose_ir::col_typed;

        // 1. Widening integer Cast under Project with a cast-level filter (`CAST(b32 AS BIGINT) >
        //    5`) must keep `opaque_single = true` so `enforced_in_scope` converges in 1 round.
        let l_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "wl",
            Schema::new(vec![Field::new("a", DataType::Int64, true)]),
        ));
        let r_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "wr",
            Schema::new(vec![Field::new("b32", DataType::Int32, true)]),
        ));
        let cast_b32 = Expr::Cast {
            expr: Box::new(col_typed(None, "b32", DataType::Int32)),
            data_type: DataType::Int64,
        };
        let r_proj = LogicalPlan::Project {
            input: Box::new(filter(r_scan, cast_b32.clone().gt(lit(5i64)))),
            exprs: vec![cast_b32.alias("v")],
            schema: Schema::new(vec![Field::new("v", DataType::Int64, true)]),
        };
        let l_filt = filter(l_scan, col_typed(None, "a", DataType::Int64).gt(lit(5i64)));
        let wj_schema = l_filt.schema().merge(&r_proj.schema());
        let wj = LogicalPlan::Join {
            left: Box::new(l_filt),
            right: Box::new(r_proj),
            join_type: JoinType::Inner,
            on: vec![],
            filter: Some(col_typed(None, "a", DataType::Int64).lt(col_typed(
                None,
                "v",
                DataType::Int64,
            ))),
            schema: wj_schema,
        };
        let (_, wj_changed) = EquivalencePropagation.optimize(wj).unwrap();
        assert!(
            !wj_changed,
            "widening cast with already-enforced CAST(b32 AS BIGINT) > 5 must converge immediately"
        );

        // 2. UNION ALL whose branches each enforce stronger sparse IN lists (whose union exceeds
        //    the 64-range LogicalProperties cap and widens to a hull) must converge immediately.
        let u_schema = Schema::new(vec![Field::new("u", DataType::Int64, true)]);
        let mk_in = |c: Expr, vals: Vec<i64>| Expr::InList {
            expr: Box::new(c),
            list: vals.into_iter().map(lit).collect(),
            negated: false,
        };
        let b1_vals: Vec<i64> = (0..65).map(|i| i * 2 + 1).collect();
        let b2_vals: Vec<i64> = (65..130).map(|i| i * 2 + 1).collect();
        let all_vals: Vec<i64> = (0..130).map(|i| i * 2 + 1).collect();
        let b1 = filter(
            LogicalPlan::TableScan(TableScanSpec::new("u1", u_schema.clone())),
            mk_in(col_typed(None, "u", DataType::Int64), b1_vals),
        );
        let b2 = filter(
            LogicalPlan::TableScan(TableScanSpec::new("u2", u_schema.clone())),
            mk_in(col_typed(None, "u", DataType::Int64), b2_vals),
        );
        let union_side = LogicalPlan::Union {
            inputs: vec![b1, b2],
            all: true,
            schema: u_schema,
        };
        let left_u = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "ul",
                Schema::new(vec![Field::new("a", DataType::Int64, true)]),
            )),
            mk_in(col_typed(None, "a", DataType::Int64), all_vals),
        );
        let uj_schema = left_u.schema().merge(&union_side.schema());
        let uj = LogicalPlan::Join {
            left: Box::new(left_u),
            right: Box::new(union_side),
            join_type: JoinType::Inner,
            on: vec![(
                col_typed(None, "a", DataType::Int64),
                col_typed(None, "u", DataType::Int64),
            )],
            filter: None,
            schema: uj_schema,
        };
        let (_, uj_changed) = EquivalencePropagation.optimize(uj).unwrap();
        assert!(
            !uj_changed,
            "UNION ALL branches with stronger sparse IN subsets must converge immediately"
        );

        // 3. Discrete gap [1, 2] covered by excluded_points {1, 2, 4, ..., 128} must converge.
        let left_gap = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "gl",
                Schema::new(vec![Field::new("a", DataType::Int64, true)]),
            )),
            Expr::InList {
                expr: Box::new(col_typed(None, "a", DataType::Int64)),
                list: vec![lit(1i64), lit(2i64)],
                negated: true,
            },
        );
        let even_list: Vec<Expr> = (1..=64i64).map(|i| lit(i * 2)).collect();
        let right_gap = LogicalPlan::Distinct {
            input: Box::new(filter(
                LogicalPlan::TableScan(TableScanSpec::new(
                    "gr",
                    Schema::new(vec![Field::new("b", DataType::Int64, true)]),
                )),
                col_typed(None, "b", DataType::Int64)
                    .neq(lit(1i64))
                    .and(Expr::InList {
                        expr: Box::new(col_typed(None, "b", DataType::Int64)),
                        list: even_list,
                        negated: true,
                    }),
            )),
        };
        let gj_schema = left_gap.schema().merge(&right_gap.schema());
        let gj = LogicalPlan::Join {
            left: Box::new(left_gap),
            right: Box::new(right_gap),
            join_type: JoinType::Inner,
            on: vec![(
                col_typed(None, "a", DataType::Int64),
                col_typed(None, "b", DataType::Int64),
            )],
            filter: None,
            schema: gj_schema,
        };
        let (_, gj_changed) = EquivalencePropagation.optimize(gj).unwrap();
        assert!(
            !gj_changed,
            "a NOT IN (1, 2) must be implied by b <> 1 AND b NOT IN (2, 4, ..., 128)"
        );

        // 4. 1,000 projected aliases of x over large NOT IN share Rc<ExactSlotDomain> in O(1).
        let big_not_in = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "dup",
                Schema::new(vec![Field::new("x", DataType::Int64, true)]),
            )),
            Expr::InList {
                expr: Box::new(col_typed(None, "x", DataType::Int64)),
                list: (1..=2000i64).map(|i| lit(i * 2)).collect(),
                negated: true,
            },
        );
        let dup_exprs: Vec<Expr> = (0..1000)
            .map(|i| col_typed(None, "x", DataType::Int64).alias(format!("c{i}")))
            .collect();
        let dup_fields: Vec<Field> = (0..1000)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
            .collect();
        let dup_proj = LogicalPlan::Project {
            input: Box::new(big_not_in),
            exprs: dup_exprs,
            schema: Schema::new(dup_fields),
        };
        let (_, dup_changed) = EquivalencePropagation.optimize(dup_proj).unwrap();
        assert!(!dup_changed);

        // 5. 200-deep right-deep deferred joins merge pending/bases in O(N log N).
        let mk_leaf = |i: usize| {
            let name = format!("k{i}");
            filter(
                LogicalPlan::TableScan(TableScanSpec::new(
                    format!("rd{i}"),
                    Schema::new(vec![Field::new(&name, DataType::Int64, true)]),
                )),
                col_typed(None, &name, DataType::Int64).neq(lit(1i64)),
            )
        };
        let mut rd = mk_leaf(0);
        for i in 1..200 {
            let l = mk_leaf(i);
            let s = l.schema().merge(&rd.schema());
            rd = LogicalPlan::Join {
                left: Box::new(l),
                right: Box::new(rd),
                join_type: JoinType::Cross,
                on: vec![],
                filter: None,
                schema: s,
            };
        }
        let (_, rd_changed) = EquivalencePropagation.optimize(rd).unwrap();
        assert!(!rd_changed);

        // 6. Redundant `ExactSlotDomain::record_domain` with large UTF-8 IN + 1,000 alternating
        //    Distinct / Filter(NOT BETWEEN 'y' AND 'z') short-circuits via `is_subset_of`.
        let str_list: Vec<Expr> = (0..65)
            .map(|i| lit(format!("a{i:03}_{}", "p".repeat(1024))))
            .collect();
        let mut s_plan = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "str_t",
                Schema::new(vec![Field::new("s", DataType::Utf8, true)]),
            )),
            Expr::InList {
                expr: Box::new(col_typed(None, "s", DataType::Utf8)),
                list: str_list,
                negated: false,
            },
        );
        for _ in 0..500 {
            s_plan = LogicalPlan::Distinct {
                input: Box::new(filter(
                    s_plan,
                    Expr::Between {
                        expr: Box::new(col_typed(None, "s", DataType::Utf8)),
                        low: Box::new(lit("y")),
                        high: Box::new(lit("z")),
                        negated: true,
                    },
                )),
            };
        }
        let (_, s_changed) = EquivalencePropagation.optimize(s_plan).unwrap();
        assert!(!s_changed);

        // 7. Single-interval inference `x >= 3` on `Distinct(Filter(x IN (1,3,...,129) AND x > 1))`
        //    must consult `ExactDomainMap` so widened `[2, 129]` does not re-emit `x >= 3`.
        let odd65: Vec<i64> = (0..65).map(|i| i * 2 + 1).collect();
        let right_odd = LogicalPlan::Distinct {
            input: Box::new(filter(
                LogicalPlan::TableScan(TableScanSpec::new(
                    "odd_r",
                    Schema::new(vec![Field::new("x", DataType::Int64, true)]),
                )),
                mk_in(col_typed(None, "x", DataType::Int64), odd65.clone())
                    .and(col_typed(None, "x", DataType::Int64).gt(lit(1i64))),
            )),
        };
        let left_y = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "odd_l",
                Schema::new(vec![Field::new("y", DataType::Int64, true)]),
            )),
            col_typed(None, "y", DataType::Int64)
                .gte(lit(3i64))
                .and(col_typed(None, "y", DataType::Int64).lte(lit(129i64))),
        );
        let odd_schema = left_y.schema().merge(&right_odd.schema());
        let odd_join = LogicalPlan::Join {
            left: Box::new(left_y),
            right: Box::new(right_odd),
            join_type: JoinType::Inner,
            on: vec![],
            filter: Some(col_typed(None, "y", DataType::Int64).lte(col_typed(
                None,
                "x",
                DataType::Int64,
            ))),
            schema: odd_schema,
        };
        let (_, odd_changed) = EquivalencePropagation.optimize(odd_join).unwrap();
        assert!(
            !odd_changed,
            "single-interval x >= 3 must be recognized via ExactDomainMap"
        );

        // 8. Chained projection over widened cast (`Project(b64 AS v, Project(CAST(b32 AS BIGINT)
        //    AS b64))`) must preserve exact multi-range facts independently of `opaque_multi`.
        let odd_i32: Vec<Expr> = (0..65i32).map(|i| lit(i * 2 + 1)).collect();
        let r_cast_src = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "rc_src",
                Schema::new(vec![Field::new("b32", DataType::Int32, true)]),
            )),
            Expr::InList {
                expr: Box::new(col_typed(None, "b32", DataType::Int32)),
                list: odd_i32,
                negated: false,
            },
        );
        let r_cast = LogicalPlan::Project {
            input: Box::new(r_cast_src),
            exprs: vec![
                Expr::Cast {
                    expr: Box::new(col_typed(None, "b32", DataType::Int32)),
                    data_type: DataType::Int64,
                }
                .alias("b64"),
            ],
            schema: Schema::new(vec![Field::new("b64", DataType::Int64, true)]),
        };
        let r_reproj = LogicalPlan::Project {
            input: Box::new(r_cast),
            exprs: vec![col_typed(None, "b64", DataType::Int64).alias("v")],
            schema: Schema::new(vec![Field::new("v", DataType::Int64, true)]),
        };
        let l_odd64 = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "lc_src",
                Schema::new(vec![Field::new("a", DataType::Int64, true)]),
            )),
            mk_in(col_typed(None, "a", DataType::Int64), odd65),
        );
        let reproj_schema = l_odd64.schema().merge(&r_reproj.schema());
        let reproj_join = LogicalPlan::Join {
            left: Box::new(l_odd64),
            right: Box::new(r_reproj),
            join_type: JoinType::Inner,
            on: vec![(
                col_typed(None, "a", DataType::Int64),
                col_typed(None, "v", DataType::Int64),
            )],
            filter: None,
            schema: reproj_schema,
        };
        let (_, reproj_changed) = EquivalencePropagation.optimize(reproj_join).unwrap();
        assert!(
            !reproj_changed,
            "Project(b64 AS v) over widened cast must forward exact domain"
        );

        // 9. Second projection widening 1,000 Int32 aliases to Int64 deduplicates by Rc pointer.
        let i32_not_in = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "wdup",
                Schema::new(vec![Field::new("x32", DataType::Int32, true)]),
            )),
            Expr::InList {
                expr: Box::new(col_typed(None, "x32", DataType::Int32)),
                list: (1..=2000i32).map(|i| lit(i * 2)).collect(),
                negated: true,
            },
        );
        let alias_proj = LogicalPlan::Project {
            input: Box::new(i32_not_in),
            exprs: (0..1000)
                .map(|i| col_typed(None, "x32", DataType::Int32).alias(format!("a{i}")))
                .collect(),
            schema: Schema::new(
                (0..1000)
                    .map(|i| Field::new(format!("a{i}"), DataType::Int32, true))
                    .collect(),
            ),
        };
        let widen_proj = LogicalPlan::Project {
            input: Box::new(alias_proj),
            exprs: (0..1000)
                .map(|i| {
                    Expr::Cast {
                        expr: Box::new(col_typed(None, format!("a{i}"), DataType::Int32)),
                        data_type: DataType::Int64,
                    }
                    .alias(format!("w{i}"))
                })
                .collect(),
            schema: Schema::new(
                (0..1000)
                    .map(|i| Field::new(format!("w{i}"), DataType::Int64, true))
                    .collect(),
            ),
        };
        TEST_WIDEN_CALLS.with(|c| c.set(0));
        let (_, widen_dup_changed) = EquivalencePropagation.optimize(widen_proj).unwrap();
        assert!(!widen_dup_changed);
        assert_eq!(
            TEST_WIDEN_CALLS.with(std::cell::Cell::get),
            1,
            "widening 1,000 shared Int32 aliases must invoke widen_integer exactly once"
        );

        // 10. Bounded filter enforcement work: 500 `b NOT BETWEEN 4*i AND 4*i+1` conjuncts must
        //     stay bounded in `enforced_in_scope`.
        let many_not_between = combine_conjunction(
            (0..500i64)
                .map(|i| Expr::Between {
                    expr: Box::new(col_typed(None, "b", DataType::Int64)),
                    low: Box::new(lit(i * 4)),
                    high: Box::new(lit(i * 4 + 1)),
                    negated: true,
                })
                .collect(),
        )
        .unwrap();
        let nb_right = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "nbr",
                Schema::new(vec![Field::new("b", DataType::Int64, true)]),
            )),
            many_not_between,
        );
        let nb_left = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "nbl",
                Schema::new(vec![Field::new("a", DataType::Int64, true)]),
            )),
            col_typed(None, "a", DataType::Int64).lt(lit(0i64)),
        );
        let nb_schema = nb_left.schema().merge(&nb_right.schema());
        let nb_join = LogicalPlan::Join {
            left: Box::new(nb_left),
            right: Box::new(nb_right),
            join_type: JoinType::Left,
            on: vec![(
                col_typed(None, "a", DataType::Int64),
                col_typed(None, "b", DataType::Int64),
            )],
            filter: None,
            schema: nb_schema,
        };
        TEST_FILTER_ACC_WORK.with(|w| w.set(0));
        let _ = EquivalencePropagation.optimize(nb_join).unwrap();
        assert!(
            TEST_FILTER_ACC_WORK.with(std::cell::Cell::get) <= 8192,
            "filter accumulator work must stay bounded"
        );

        // 11. UNION ALL with two branches each enforcing `x IN (1,3,...,4095) AND x > 1` joined on
        //     `y <= x` with `y >= 3` must converge without oscillating (even when work budget
        //     hits).
        let odd_4095: Vec<i64> = (0..2048).map(|i| i * 2 + 1).collect();
        let ux_schema = Schema::new(vec![Field::new("x", DataType::Int64, true)]);
        let mk_ux_branch = |name: &str| {
            filter(
                LogicalPlan::TableScan(TableScanSpec::new(name, ux_schema.clone())),
                mk_in(col_typed(None, "x", DataType::Int64), odd_4095.clone())
                    .and(col_typed(None, "x", DataType::Int64).gt(lit(1i64))),
            )
        };
        let ux_union = LogicalPlan::Union {
            inputs: vec![mk_ux_branch("ux1"), mk_ux_branch("ux2")],
            all: true,
            schema: ux_schema,
        };
        let uy_left = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "uy",
                Schema::new(vec![Field::new("y", DataType::Int64, true)]),
            )),
            col_typed(None, "y", DataType::Int64)
                .gte(lit(3i64))
                .and(col_typed(None, "y", DataType::Int64).lte(lit(4095i64))),
        );
        let uy_schema = uy_left.schema().merge(&ux_union.schema());
        let uy_join = LogicalPlan::Join {
            left: Box::new(uy_left),
            right: Box::new(ux_union),
            join_type: JoinType::Inner,
            on: vec![],
            filter: Some(col_typed(None, "y", DataType::Int64).lte(col_typed(
                None,
                "x",
                DataType::Int64,
            ))),
            schema: uy_schema,
        };
        let (_, uy_changed) = EquivalencePropagation.optimize(uy_join).unwrap();
        assert!(
            !uy_changed,
            "UNION ALL branches with x IN (1,3,...,4095) AND x > 1 must converge immediately"
        );

        // 12. Per-alias `c_i <> val_i` filters above 1,000 aliases share the immutable parent
        //     excluded_layers[0] by Rc pointer identity without cloning 2,000 strings 1,000 times.
        let mut parent_dom = ExactSlotDomain::default();
        let big_str_schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
        let big_str_pred = Expr::InList {
            expr: Box::new(col_typed(None, "s", DataType::Utf8)),
            list: (0..2000)
                .map(|i| lit(format!("p{i:04}_{}", "z".repeat(128))))
                .collect(),
            negated: true,
        };
        let (_, d_big) = ProvenDomain::from_predicate(&big_str_pred, &big_str_schema).unwrap();
        parent_dom.record_domain(d_big);
        let shared_parent = Rc::new(parent_dom);
        let mut alias_map = ExactDomainMap {
            shift: 0,
            total_cost: 0,
            slots: (0..1000isize)
                .map(|i| (i, Rc::clone(&shared_parent)))
                .collect(),
        };
        let one_col = Schema::new(vec![Field::new("c", DataType::Utf8, true)]);
        for i in 0..1000usize {
            let p = col_typed(None, "c", DataType::Utf8).neq(lit(format!("extra_{i}")));
            let (_, d) = ProvenDomain::from_predicate(&p, &one_col).unwrap();
            alias_map.record(i, d);
        }
        assert!(
            Rc::ptr_eq(
                &alias_map.slot_entry(0).unwrap().excluded_layers[0],
                &alias_map.slot_entry(999).unwrap().excluded_layers[0],
            ),
            "per-alias updates must preserve shared immutable excluded_layers[0] by Rc identity"
        );
        assert_eq!(alias_map.slot_entry(0).unwrap().excluded_layers.len(), 2);

        // 13. Repeated implication checks across 100 aliases sharing a large exclusion set memoize
        //     `ExactSlotDomain::implies` so the discrete scan runs only once.
        let n_alt = 1000i64;
        let alt_evens: Vec<Expr> = (1..=n_alt).map(|i| lit(i * 2)).collect();
        let alt_odds: Vec<Expr> = (0..n_alt).map(|i| lit(i * 2 + 1)).collect();
        let alt_src = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "alt_r",
                Schema::new(vec![Field::new("x", DataType::Int64, true)]),
            )),
            Expr::InList {
                expr: Box::new(col_typed(None, "x", DataType::Int64)),
                list: alt_evens,
                negated: true,
            }
            .and(Expr::InList {
                expr: Box::new(col_typed(None, "x", DataType::Int64)),
                list: alt_odds,
                negated: true,
            })
            .and(col_typed(None, "x", DataType::Int64).gte(lit(1i64))),
        );
        let alt_aliases = LogicalPlan::Project {
            input: Box::new(alt_src),
            exprs: (0..100)
                .map(|i| col_typed(None, "x", DataType::Int64).alias(format!("c{i}")))
                .collect(),
            schema: Schema::new(
                (0..100)
                    .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
                    .collect(),
            ),
        };
        let alt_left = filter(
            LogicalPlan::TableScan(TableScanSpec::new(
                "alt_l",
                Schema::new(vec![Field::new("y", DataType::Int64, true)]),
            )),
            col_typed(None, "y", DataType::Int64).gte(lit(n_alt * 2 + 1)),
        );
        let alt_eqs = combine_conjunction(
            (0..100)
                .map(|i| {
                    col_typed(None, "y", DataType::Int64).lte(col_typed(
                        None,
                        format!("c{i}"),
                        DataType::Int64,
                    ))
                })
                .collect(),
        )
        .unwrap();
        let alt_join_schema = alt_left.schema().merge(&alt_aliases.schema());
        let alt_join = LogicalPlan::Join {
            left: Box::new(alt_left),
            right: Box::new(alt_aliases),
            join_type: JoinType::Inner,
            on: vec![],
            filter: Some(alt_eqs),
            schema: alt_join_schema,
        };
        TEST_IMPLIES_CALLS.with(|c| c.set(0));
        let (_, alt_changed) = EquivalencePropagation.optimize(alt_join).unwrap();
        assert!(!alt_changed);
        assert_eq!(
            TEST_IMPLIES_CALLS.with(std::cell::Cell::get),
            1,
            "implies must run once across 100 shared aliases via implies_memo"
        );
    }
}
