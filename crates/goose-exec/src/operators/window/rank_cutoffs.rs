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

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::WindowExpr;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::StringView;
use goose_vector::Vector;

use super::WindowKeys;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

// A bounded cache per driver. Collisions and untracked keys pass to the exact window.
const SLOTS: usize = 64;
pub const PROBES: usize = 4;
const MAX_RANK: usize = 100;

#[derive(Default)]
pub struct Boundary {
    heap: BinaryHeap<Reverse<i128>>,
    previous: Option<i128>,
}

impl Boundary {
    pub fn keep(&mut self, score: i128, k: usize) -> bool {
        if self.previous.is_some_and(|cutoff| score < cutoff) {
            return false;
        }
        if self.heap.len() < k {
            if self.heap.is_empty() {
                self.heap = BinaryHeap::with_capacity(k);
            }
            self.heap.push(Reverse(score));
        } else if self.heap.peek().is_some_and(|least| score > least.0) {
            *self.heap.peek_mut().unwrap() = Reverse(score);
        }
        true
    }

    pub fn publish(&mut self, k: usize) {
        if self.heap.len() == k {
            self.previous = self.heap.peek().map(|v| v.0);
        }
    }
}

#[derive(Default)]
pub struct Slot {
    key: Option<StringView>,
    pub boundary: Boundary,
}

pub struct PartitionCutoffs {
    pub slots: [Slot; SLOTS],
    null: Boundary,
    _reservation: MemoryReservation,
}

impl PartitionCutoffs {
    pub fn new(pool: Option<&Arc<MemoryPool>>, k: usize) -> Option<Box<Self>> {
        let mut reservation = MemoryReservation::new(pool.cloned(), "WindowExec partition cutoffs");
        reservation
            .try_grow(size_of::<Self>() + (SLOTS + 1) * k * size_of::<i128>())
            .ok()?;
        Some(Box::new(Self {
            slots: std::array::from_fn(|_| Slot::default()),
            null: Boundary::default(),
            _reservation: reservation,
        }))
    }

    pub fn keep(&mut self, key: &StringView, score: i128, k: usize) -> bool {
        if !key.is_inline() {
            return true;
        }
        // Fingerprint selects a slot; full inline equality identifies the partition.
        let hash = key
            .prefix_u32_le()
            .wrapping_add(key.len)
            .wrapping_mul(0x9e37_79b1);
        let home = (hash >> (u32::BITS - SLOTS.ilog2())) as usize;
        for offset in 0..PROBES {
            let slot = &mut self.slots[(home + offset) % SLOTS];
            if let Some(existing) = &slot.key {
                if !existing.eq_inline(key) {
                    continue;
                }
            } else {
                slot.key = Some(*key);
            }
            return slot.boundary.keep(score, k);
        }
        true
    }
}

/// A driver that already saw k better rows in the same partition can drop a
/// strictly worse row. Keeping ties, NULL sort keys and cache misses is conservative.
pub fn filter_compiled(
    batch: RowVector,
    expr: &WindowExpr,
    programs: &WindowKeys,
    k: usize,
    pool: Option<&Arc<MemoryPool>>,
    state: &mut Option<Box<PartitionCutoffs>>,
) -> exn::Result<RowVector, ExecError> {
    let ([Expr::Column { .. }], [order]) = (expr.partition_by.as_slice(), expr.order_by.as_slice())
    else {
        return Ok(batch);
    };
    if !(1..=MAX_RANK).contains(&k)
        || order.asc
        || !matches!(order.expr, Expr::Column { .. })
        || batch.num_rows > u32::MAX as usize
    {
        return Ok(batch);
    }
    let keys = {
        let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
        match programs.eval(expr, &batch) {
            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => return Ok(batch),
            result => result?,
        }
    };
    let [partition_vector, score_vector] = keys.as_slice() else {
        unreachable!()
    };
    let Vector::Flat(FlatVector::Decimal128 {
        values,
        nulls: score_validity,
        ..
    }) = score_vector
    else {
        return Ok(batch);
    };
    enum PartitionKey<'a> {
        Flat {
            views: &'a [StringView],
            nulls: Option<&'a Bitmap>,
        },
        Dictionary {
            indices: &'a [u32],
            outer_nulls: Option<&'a Bitmap>,
            views: &'a [StringView],
            value_nulls: Option<&'a Bitmap>,
        },
        ConstantNull,
        ConstantInline(StringView),
    }
    let partition_key = match partition_vector {
        Vector::Flat(FlatVector::Utf8 { views, nulls, .. }) => PartitionKey::Flat {
            views: views.as_slice(),
            nulls: nulls.as_ref(),
        },
        Vector::Dictionary(dict) => {
            let FlatVector::Utf8 {
                views,
                nulls: value_nulls,
                ..
            } = dict.values.as_ref()
            else {
                return Ok(batch);
            };
            PartitionKey::Dictionary {
                indices: dict.indices.as_slice(),
                outer_nulls: dict.nulls.as_ref(),
                views: views.as_slice(),
                value_nulls: value_nulls.as_ref(),
            }
        }
        Vector::Constant(cv) if cv.value().is_null() => PartitionKey::ConstantNull,
        Vector::Constant(cv) => {
            let ScalarValue::Utf8(s) = cv.value() else {
                return Ok(batch);
            };
            if s.len() > StringView::INLINE_MAX {
                return Ok(batch);
            }
            PartitionKey::ConstantInline(StringView::new_inline(s.as_bytes()))
        }
        _ => return Ok(batch),
    };
    if state.is_none() {
        *state = PartitionCutoffs::new(pool, k);
    }
    let Some(state) = state else { return Ok(batch) };
    let n = batch.active_rows();
    let mut scratch = MemoryReservation::new(pool.cloned(), "WindowExec partition selection");
    if scratch
        .try_grow(n.saturating_mul(size_of::<u32>()))
        .is_err()
    {
        return Ok(batch);
    }
    let mut keep = Vec::with_capacity(n);
    for row in batch.active_indices() {
        let retained = if score_validity
            .as_ref()
            .is_some_and(|mask| !mask.is_set(row))
        {
            true
        } else {
            match partition_key {
                PartitionKey::Flat { views, nulls } => {
                    if nulls.is_some_and(|mask| !mask.is_set(row)) {
                        state.null.keep(values[row], k)
                    } else {
                        state.keep(&views[row], values[row], k)
                    }
                }
                PartitionKey::Dictionary {
                    indices,
                    outer_nulls,
                    views,
                    value_nulls,
                } => {
                    if outer_nulls.is_some_and(|mask| !mask.is_set(row)) {
                        state.null.keep(values[row], k)
                    } else {
                        let idx = indices[row] as usize;
                        if idx >= views.len() {
                            true
                        } else if value_nulls.is_some_and(|mask| !mask.is_set(idx)) {
                            state.null.keep(values[row], k)
                        } else {
                            state.keep(&views[idx], values[row], k)
                        }
                    }
                }
                PartitionKey::ConstantNull => state.null.keep(values[row], k),
                PartitionKey::ConstantInline(ref view) => state.keep(view, values[row], k),
            }
        };
        if retained {
            keep.push(row as u32);
        }
    }
    for slot in &mut state.slots {
        slot.boundary.publish(k);
    }
    state.null.publish(k);
    Ok(if keep.len() == n {
        batch
    } else {
        batch.take(&keep)
    })
}
