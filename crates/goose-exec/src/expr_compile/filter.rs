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

use std::collections::BTreeSet;

use goose_ir::hash::TableMap;
use goose_vector::MutableBitmap;
use goose_vector::eval_between_selection;
use goose_vector::eval_cmp_selection_with_active;
use goose_vector::select_boolean;

use super::dag::Block;
use super::dag::NodeId;
use super::dag::Op;
use super::eval::Frame;
use super::*;

pub(super) type FilterId = usize;

#[derive(Debug, Clone)]
pub(super) struct CompiledFilter {
    pub nodes: Vec<FilterNode>,
    pub root: FilterId,
}

#[derive(Debug, Clone)]
pub(super) struct FilterNode {
    pub cost: usize,
    infallible: bool,
    pub plan: Plan,
}

#[derive(Debug, Clone)]
pub(super) enum Plan {
    And(Vec<FilterId>),
    Or(Vec<FilterId>),
    Leaf {
        source: Block,
        id: NodeId,
        values: Block,
    },
}

// Copy just the dependency schedule. The kernels, matchers and nested blocks
// stay shared with projection. Recount uses for the narrower evaluation scope.
fn schedule(block: &DagBlock, outputs: &[NodeId]) -> Block {
    let mut needed = BTreeSet::new();
    let mut pending = outputs.to_vec();
    while let Some(id) = pending.pop() {
        if needed.insert(id) {
            pending.extend(&block.nodes[id].inputs);
        }
    }
    let mut remap: TableMap<NodeId, NodeId> = TableMap::default();
    let mut nodes = Vec::with_capacity(needed.len());
    for id in needed {
        let mut node = block.nodes[id].clone();
        for input in &mut node.inputs {
            *input = remap[&*input];
        }
        remap.insert(id, nodes.len());
        nodes.push(node);
    }
    DagBlock::new(nodes, outputs.iter().map(|i| remap[i]).collect())
}

impl CompiledFilter {
    pub fn compile(block: &Block) -> Self {
        let mut nodes = Vec::new();
        let root = Self::build(&mut nodes, block, block.outputs[0]);
        Self { nodes, root }
    }

    #[cfg(test)]
    pub(super) fn root_node(&self) -> &FilterNode {
        &self.nodes[self.root]
    }

    fn logical(block: &Block, id: NodeId, op: BinaryOp) -> Option<(NodeId, &Block, NodeId)> {
        let node = &block.nodes[id];
        match node.op.as_ref() {
            Op::Binary(entry) if entry.op == op => Some((node.inputs[0], block, node.inputs[1])),
            Op::Guard(entry, rhs) if entry.op == op => Some((node.inputs[0], rhs, rhs.outputs[0])),
            _ => None,
        }
    }

    #[stacksafe::stacksafe]
    fn build(nodes: &mut Vec<FilterNode>, block: &Block, id: NodeId) -> FilterId {
        let node = &block.nodes[id];
        let infallible = node.infallible;
        let general = |count: usize| count.saturating_add(15);
        if Self::logical(block, id, BinaryOp::And).is_some() {
            let mut pending = vec![(block, id)];
            let mut conjuncts = Vec::new();
            let mut seen = BTreeSet::new();
            while let Some((scope, index)) = pending.pop() {
                if !seen.insert((Arc::as_ptr(scope), index)) {
                    continue;
                }
                if let Some((left, rhs, right)) = Self::logical(scope, index, BinaryOp::And) {
                    pending.push((rhs, right));
                    pending.push((scope, left));
                } else {
                    conjuncts.push(Self::build(nodes, scope, index));
                }
            }
            // A later cheap predicate could hide the first error. Exclude
            // each fallible predicate from both neighboring sort ranges.
            for run in conjuncts.split_mut(|&cid| !nodes[cid].infallible) {
                run.sort_by_key(|&cid| nodes[cid].cost);
            }
            let out = nodes.len();
            nodes.push(FilterNode {
                plan: Plan::And(conjuncts),
                infallible,
                cost: general(node.node_count),
            });
            return out;
        }
        if Self::logical(block, id, BinaryOp::Or).is_some() {
            let mut pending = vec![(block, id)];
            let mut disjuncts = Vec::new();
            while let Some((scope, index)) = pending.pop() {
                if let Some((left, rhs, right)) = Self::logical(scope, index, BinaryOp::Or) {
                    pending.push((rhs, right));
                    pending.push((scope, left));
                } else {
                    disjuncts.push(Self::build(nodes, scope, index));
                }
            }
            let out = nodes.len();
            nodes.push(FilterNode {
                plan: Plan::Or(disjuncts),
                infallible,
                cost: general(node.node_count),
            });
            return out;
        }

        let arg = |i: usize| &block.nodes[node.inputs[i]];
        let column = |i| matches!(arg(i).op.as_ref(), Op::Column(_));
        let lit = |i| matches!(arg(i).op.as_ref(), Op::Literal(_));
        let direct = match node.op.as_ref() {
            Op::Binary(entry) => entry.op.is_comparison() || entry.op.is_distinct_comparison(),
            Op::Between { .. } | Op::IsNull(_) | Op::ShortPrefixIn(..) | Op::LiteralIn(_) => true,
            _ => false,
        };
        let values =
            if matches!(node.op.as_ref(), Op::Between { not: None, .. }) && lit(1) && lit(2) {
                schedule(block, &node.inputs[..1])
            } else if direct {
                schedule(block, &node.inputs)
            } else if block.outputs == [id] {
                block.clone()
            } else {
                schedule(block, &[id])
            };
        let cost = match node.op.as_ref() {
            Op::IsNull(_) if column(0) => 1,
            Op::Binary(_)
                if direct && (column(0) && (column(1) || lit(1)) || lit(0) && column(1)) =>
            {
                match arg(0).output_type {
                    DataType::Utf8 | DataType::Binary => 6,
                    DataType::Variant => general(node.node_count),
                    _ => 2,
                }
            }
            Op::Between { .. } if lit(1) && lit(2) => 2,
            Op::LiteralIn(set) => set.cost(),
            Op::ShortPrefixIn(..) => 4,
            Op::CompiledLike(_) => 10,
            Op::CompiledRegex(_) => 20,
            _ => general(node.node_count),
        };
        let out = nodes.len();
        nodes.push(FilterNode {
            cost,
            infallible,
            plan: Plan::Leaf {
                source: block.clone(),
                id,
                values,
            },
        });
        out
    }

    pub fn eval_with_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        self.eval_frame(Frame { batch, slots: None }, active)
    }

    pub(super) fn eval_frame(
        &self,
        frame: Frame<'_>,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        self.eval_node(self.root, frame, active)
    }

    #[stacksafe::stacksafe]
    fn eval_node(
        &self,
        filter_id: FilterId,
        frame: Frame<'_>,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let batch = frame.batch;
        let n = batch.num_rows;
        if n == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
            return Ok(SelectivityVector::empty(n));
        }
        match &self.nodes[filter_id].plan {
            Plan::And(conjuncts) => {
                let mut rows = active.cloned().unwrap_or_else(|| SelectivityVector::all(n));
                for &conjunct in conjuncts {
                    rows = self.eval_node(conjunct, frame, Some(&rows))?;
                    if rows.is_empty_selection() {
                        break;
                    }
                }
                Ok(rows)
            }
            Plan::Or(disjuncts) => {
                let mut matched = SelectivityVector::empty(n);
                let mut remaining = active.cloned().unwrap_or_else(|| SelectivityVector::all(n));
                for &disjunct in disjuncts {
                    if remaining.is_empty_selection() {
                        break;
                    }
                    let hits = self.eval_node(disjunct, frame, Some(&remaining))?;
                    if !hits.is_empty_selection() {
                        remaining = remaining.difference(&hits);
                        matched = matched.union(&hits);
                    }
                }
                Ok(matched)
            }
            Plan::Leaf { source, id, values } => {
                let node = &source.nodes[*id];
                if !node.active_safe
                    && let Some(mask) = active
                    && mask.active_count() < n
                {
                    let rows = mask.to_indices();
                    let compact = batch.take(&rows);
                    let selected = self.eval_node(
                        filter_id,
                        Frame {
                            batch: &compact,
                            slots: frame.slots,
                        },
                        None,
                    )?;
                    let mut bits = MutableBitmap::new_all_unset(n);
                    for row in selected.iter_selected() {
                        bits.set(rows[row] as usize);
                    }
                    return Ok(SelectivityVector::from_bitmap(bits.freeze()));
                }
                let args = values.run(frame, active)?;
                match node.op.as_ref() {
                    Op::Binary(entry) if entry.op.is_distinct_comparison() => {
                        goose_function::cmp::eval_distinct_selection(
                            entry.op, &args[0], &args[1], active,
                        )
                        .map_err(ExecError::from_function)
                    }
                    Op::Binary(entry) if entry.op.is_comparison() => {
                        eval_cmp_selection_with_active(&args[0], entry.op, &args[1], active)
                            .map_err(ExecError::from_vector)
                    }
                    Op::Between { not, .. } => {
                        let input = &args[0];
                        if not.is_none()
                            && let (Op::Literal(lo), Op::Literal(hi)) = (
                                source.nodes[node.inputs[1]].op.as_ref(),
                                source.nodes[node.inputs[2]].op.as_ref(),
                            )
                        {
                            return eval_between_selection(input, lo, hi, active)
                                .map_err(ExecError::from_vector);
                        }
                        let cmp = |op, i: usize, mask: Option<&SelectivityVector>| {
                            eval_cmp_selection_with_active(input, op, &args[i], mask)
                                .map_err(ExecError::from_vector)
                        };
                        if not.is_some() {
                            let below = cmp(BinaryOp::Lt, 1, active)?;
                            let above = cmp(BinaryOp::Gt, 2, active)?;
                            return Ok(below.union(&above));
                        }
                        let lower = cmp(BinaryOp::GtEq, 1, active)?;
                        if lower.is_empty_selection() {
                            return Ok(lower);
                        }
                        cmp(BinaryOp::LtEq, 2, Some(&lower))
                    }
                    Op::IsNull(negated) => {
                        let rows = active.cloned().unwrap_or_else(|| SelectivityVector::all(n));
                        if let Vector::Constant(c) = args[0].as_ref() {
                            return Ok(if c.value.is_null() != *negated {
                                rows
                            } else {
                                SelectivityVector::empty(n)
                            });
                        }
                        let Some(valid) = args[0].null_bitmap() else {
                            return Ok(if *negated {
                                rows
                            } else {
                                SelectivityVector::empty(n)
                            });
                        };
                        let valid = SelectivityVector::from_bitmap(valid);
                        Ok(if *negated {
                            rows.intersect(&valid)
                        } else {
                            rows.difference(&valid)
                        })
                    }
                    Op::LiteralIn(set) => Ok(set.eval_filter(&args[0], active)),
                    Op::ShortPrefixIn(prefix, fallback) => {
                        if let Some(sel) =
                            prefix.eval_filter_input(frame.column(prefix.slot), active)
                        {
                            return Ok(sel);
                        }
                        select_boolean(fallback.value(frame, active)?.as_ref(), true, active)
                            .map_err(ExecError::from_vector)
                    }
                    _ => select_boolean(&args[0], true, active).map_err(ExecError::from_vector),
                }
            }
        }
    }
}
