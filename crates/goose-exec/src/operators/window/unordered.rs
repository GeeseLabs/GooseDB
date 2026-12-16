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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::hash::TableMap;
use goose_ir::properties::direct_slot;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use parking_lot::Mutex;

use super::*;
use crate::operators::hash_agg::WideDecimal;

const PARALLEL_MIN_ROWS: usize = 32_768;
const FLAG_K0_NULL: u8 = 1 << 0;
const FLAG_K1_NULL: u8 = 1 << 1;
const FLAG_VAL_VALID: u8 = 1 << 2;
const KEY_NULL_MASK: u8 = FLAG_K0_NULL | FLAG_K1_NULL;

#[derive(Clone, Copy, Default)]
struct DecimalGroup {
    total: WideDecimal,
    extremum: i128,
    count: usize,
}

#[derive(Clone, Copy)]
enum FinalValue {
    Null,
    Float(f64),
    Decimal(i128),
}

impl DecimalGroup {
    #[inline]
    fn update(&mut self, func: WindowFunc, value: i128) {
        match func {
            WindowFunc::Min if self.count == 0 || value < self.extremum => self.extremum = value,
            WindowFunc::Max if self.count == 0 || value > self.extremum => self.extremum = value,
            WindowFunc::Sum | WindowFunc::Avg => self.total.add(value),
            _ => {}
        }
        self.count += 1;
    }

    fn merge(&mut self, func: WindowFunc, other: &Self) {
        if other.count == 0 {
            return;
        }
        match func {
            WindowFunc::Min if self.count == 0 || other.extremum < self.extremum => {
                self.extremum = other.extremum;
            }
            WindowFunc::Max if self.count == 0 || other.extremum > self.extremum => {
                self.extremum = other.extremum;
            }
            WindowFunc::Sum | WindowFunc::Avg => self.total.merge(other.total),
            _ => {}
        }
        self.count += other.count;
    }

    fn finish(
        &self,
        func: WindowFunc,
        ty: &DataType,
        scale: i8,
    ) -> exn::Result<ScalarValue, ExecError> {
        match self.finish_raw(func, ty, scale)? {
            FinalValue::Null => Ok(ScalarValue::Null(ty.clone())),
            FinalValue::Float(v) => Ok(ScalarValue::Float64(v)),
            FinalValue::Decimal(c) => {
                let DataType::Decimal(precision, scale) = ty else {
                    return Err(ExecError::internal("Invalid decimal window result type").into());
                };
                Ok(ScalarValue::Decimal128(c, *precision, *scale))
            }
        }
    }

    fn finish_raw(
        &self,
        func: WindowFunc,
        ty: &DataType,
        scale: i8,
    ) -> exn::Result<FinalValue, ExecError> {
        if self.count == 0 {
            return Ok(FinalValue::Null);
        }
        if func == WindowFunc::Avg {
            return Ok(FinalValue::Float(
                self.total.coefficient() / (self.count as f64 * 10f64.powi(scale.into())),
            ));
        }
        let DataType::Decimal(precision, _) = ty else {
            return Err(ExecError::internal("Invalid decimal window result type").into());
        };
        let coefficient = if func == WindowFunc::Sum {
            self.total.sum()?
        } else {
            self.extremum
        };
        if coefficient.unsigned_abs() >= 10u128.pow((*precision).into()) {
            return Err(ExecError::overflow("Window decimal SUM overflow").into());
        }
        Ok(FinalValue::Decimal(coefficient))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct PackedKey {
    k0: i64,
    k1: i64,
    nulls: u8,
}

#[derive(Clone, Copy)]
enum GroupSlot {
    Acc(DecimalGroup),
    Done(FinalValue),
}

fn group_table_bytes(cap: usize) -> usize {
    if cap == 0 {
        return 0;
    }
    let buckets = cap.saturating_mul(8).div_ceil(7).next_power_of_two().max(4);
    let slot_stride = std::mem::size_of::<(PackedKey, GroupSlot)>() + 1;
    buckets.saturating_mul(slot_stride).saturating_add(16)
}

#[inline(always)]
fn mix_u64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline(always)]
fn partition_index(k0: i64, k1: i64, key_nulls: u8, mask: usize) -> usize {
    let h = mix_u64(
        mix_u64(k0 as u64)
            ^ (k1 as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ (u64::from(key_nulls) << 61),
    );
    (h as usize) & mask
}

enum IntKeyView<'a> {
    I32(&'a [i32], Option<&'a Bitmap>),
    I64(&'a [i64], Option<&'a Bitmap>),
}

impl<'a> IntKeyView<'a> {
    fn from_flat(flat: &'a FlatVector) -> exn::Result<Self, ExecError> {
        match flat {
            FlatVector::Int32 { values, nulls } => Ok(Self::I32(values.as_slice(), nulls.as_ref())),
            FlatVector::Int64 { values, nulls } => Ok(Self::I64(values.as_slice(), nulls.as_ref())),
            _ => Err(ExecError::internal("Invalid integer window key").into()),
        }
    }

    #[inline(always)]
    fn get(&self, row: usize) -> (i64, bool) {
        match self {
            Self::I32(vals, None) => (i64::from(vals[row]), false),
            Self::I32(vals, Some(nulls)) => {
                if nulls.is_set(row) {
                    (i64::from(vals[row]), false)
                } else {
                    (0, true)
                }
            }
            Self::I64(vals, None) => (vals[row], false),
            Self::I64(vals, Some(nulls)) => {
                if nulls.is_set(row) {
                    (vals[row], false)
                } else {
                    (0, true)
                }
            }
        }
    }
}

#[derive(Default)]
struct ScatterShard {
    keys: Vec<(i64, i64)>,
    values: Vec<i128>,
    flags: Vec<u8>,
}

// With no ordering every row is a peer. A whole-partition aggregate needs one
// result per key and one output value per row; the original payload stays in place.
pub(super) fn decimal_window(
    batches: &[RowVector],
    input: &Schema,
    expr: &WindowExpr,
    schema: &Schema,
    workers: usize,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    if !expr.order_by.is_empty()
        || expr.frame.is_some()
        || expr.filter.is_some()
        || expr.partition_by.len() > 2
        || !matches!(
            expr.func,
            WindowFunc::Min | WindowFunc::Max | WindowFunc::Sum | WindowFunc::Avg
        )
    {
        return Ok(None);
    }
    let [arg] = expr.args.as_slice() else {
        return Ok(None);
    };
    let Some(value_slot) = direct_slot(arg, input) else {
        return Ok(None);
    };
    let DataType::Decimal(_, scale) = input.field(value_slot).data_type else {
        return Ok(None);
    };
    let Some(keys) = expr
        .partition_by
        .iter()
        .map(|key| {
            direct_slot(key, input)
                .filter(|&i| matches!(input.field(i).data_type, DataType::Int32 | DataType::Int64))
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let ty = expr.get_type();
    if schema.len() != input.len() + 1
        || schema.field(input.len()).data_type != ty
        || !(matches!(ty, DataType::Decimal(..)) && expr.func != WindowFunc::Avg
            || ty == DataType::Float64 && expr.func == WindowFunc::Avg)
    {
        return Ok(None);
    }

    let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
    if workers > 1 && batches.len() >= 2 && total_rows >= PARALLEL_MIN_ROWS {
        let parallel_res = if keys.is_empty() {
            parallel_ungrouped(
                batches,
                value_slot,
                expr.func,
                &ty,
                scale,
                schema,
                workers,
                total_rows,
                reservation,
                check,
            )
        } else {
            parallel_partitioned(
                batches,
                &keys,
                value_slot,
                expr.func,
                &ty,
                scale,
                schema,
                workers,
                total_rows,
                reservation,
                check,
            )
        };
        match parallel_res {
            Ok(Some(out)) => return Ok(Some(out)),
            Ok(None) => {}
            Err(err) => return Err(err),
        }
    }

    sequential_decimal_window(
        batches,
        &keys,
        value_slot,
        expr.func,
        &ty,
        scale,
        schema,
        reservation,
        check,
    )
    .map(Some)
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper threads window metadata, workers, reservation, and cancellation"
)]
fn parallel_ungrouped(
    batches: &[RowVector],
    value_slot: usize,
    func: WindowFunc,
    ty: &DataType,
    scale: i8,
    schema: &Schema,
    workers: usize,
    total_rows: usize,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    let eff = MorselThreadPool::effective_workers(total_rows, 16, workers).min(batches.len());
    let largest = batches.iter().map(|b| b.num_rows).max().unwrap_or_default();
    let mut temporary =
        MemoryReservation::new(reservation.pool().cloned(), "WindowExec group state");
    if let Err(err) = temporary.try_grow(eff.saturating_mul(largest).saturating_mul(16)) {
        if err.code == ErrorCode::MemoryLimitExceeded {
            return Ok(None);
        }
        return Err(err);
    }

    let num_chunks = eff.saturating_mul(4).min(batches.len()).max(1);
    let chunk_size = batches.len().div_ceil(num_chunks);
    let active_chunks = batches.len().div_ceil(chunk_size);
    let partials: Vec<exn::Result<DecimalGroup, ExecError>> =
        MorselThreadPool::global().map(active_chunks, eff, |ci| {
            let start = ci * chunk_size;
            let end = (start + chunk_size).min(batches.len());
            let mut local = DecimalGroup::default();
            for batch in &batches[start..end] {
                check()?;
                if batch.num_rows == 0 {
                    continue;
                }
                let FlatVector::Decimal128 { values, nulls, .. } =
                    batch.column(value_slot).to_flat()
                else {
                    return Err(ExecError::internal("Invalid decimal window input").into());
                };
                match nulls {
                    None => {
                        for &v in values.as_slice() {
                            local.update(func, v);
                        }
                    }
                    Some(bits) => {
                        for (i, &v) in values.as_slice().iter().enumerate() {
                            if bits.is_set(i) {
                                local.update(func, v);
                            }
                        }
                    }
                }
            }
            Ok(local)
        });

    let mut total = DecimalGroup::default();
    for part in partials {
        total.merge(func, &part?);
    }
    drop(temporary);

    let scalar = total.finish(func, ty, scale)?;
    let descriptors = batches.len().saturating_mul(256 + schema.len() * 16);
    reservation.try_grow(descriptors)?;
    let out_schema = Arc::new(schema.clone());
    let mut result = Vec::with_capacity(batches.len());
    for batch in batches {
        check()?;
        if batch.num_rows != 0 {
            let mut columns = batch.columns.clone();
            columns.push(Arc::new(Vector::new_constant(
                scalar.clone(),
                batch.num_rows,
            )));
            result.push(RowVector {
                schema: out_schema.clone(),
                columns,
                num_rows: batch.num_rows,
                selection: None,
            });
        }
    }
    Ok(Some(result))
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper threads window metadata, keys, workers, reservation, and cancellation"
)]
fn parallel_partitioned(
    batches: &[RowVector],
    keys: &[usize],
    value_slot: usize,
    func: WindowFunc,
    ty: &DataType,
    scale: i8,
    schema: &Schema,
    workers: usize,
    total_rows: usize,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    let eff = MorselThreadPool::effective_workers(total_rows, 16, workers).min(batches.len());
    let num_parts = (eff * 2).next_power_of_two().clamp(16, 128);
    let part_mask = num_parts - 1;
    let largest = batches.iter().map(|b| b.num_rows).max().unwrap_or_default();

    let mut temporary =
        MemoryReservation::new(reservation.pool().cloned(), "WindowExec parallel scatter");
    // 33 bytes per scattered row (16B keys + 16B decimal + 1B flags) plus per-worker flat decode.
    let scatter_bytes = total_rows
        .saturating_mul(33)
        .saturating_add(eff.saturating_mul(largest).saturating_mul(48));
    if let Err(err) = temporary.try_grow(scatter_bytes) {
        if err.code == ErrorCode::MemoryLimitExceeded {
            // Fall back to the lower-memory sequential path (which spills if still over budget).
            return Ok(None);
        }
        return Err(err);
    }

    let pool = MorselThreadPool::global();
    // Pass 1: Exact per-worker partition count followed by exact-capacity scatter so skewed hot
    // keys never over-allocate beyond `total_rows * 33` bytes.
    let batch_chunks = batches.len().div_ceil(eff).max(1);
    let active_workers = batches.len().div_ceil(batch_chunks);
    let scattered: Vec<exn::Result<Vec<ScatterShard>, ExecError>> =
        pool.map(active_workers, active_workers, |wi| {
            let start = wi * batch_chunks;
            let end = (start + batch_chunks).min(batches.len());
            let mut counts = vec![0usize; num_parts];
            for batch in &batches[start..end] {
                check()?;
                if batch.num_rows == 0 {
                    continue;
                }
                let k0_flat = batch.column(keys[0]).to_flat();
                let k0_view = IntKeyView::from_flat(&k0_flat)?;
                if keys.len() == 1 {
                    for row in 0..batch.num_rows {
                        let (k0, k0_null) = k0_view.get(row);
                        let key_nulls = u8::from(k0_null) * FLAG_K0_NULL;
                        counts[partition_index(k0, 0, key_nulls, part_mask)] += 1;
                    }
                } else {
                    let k1_flat = batch.column(keys[1]).to_flat();
                    let k1_view = IntKeyView::from_flat(&k1_flat)?;
                    for row in 0..batch.num_rows {
                        let (k0, k0_null) = k0_view.get(row);
                        let (k1, k1_null) = k1_view.get(row);
                        let key_nulls =
                            (u8::from(k0_null) * FLAG_K0_NULL) | (u8::from(k1_null) * FLAG_K1_NULL);
                        counts[partition_index(k0, k1, key_nulls, part_mask)] += 1;
                    }
                }
            }
            let mut shards: Vec<ScatterShard> = counts
                .iter()
                .map(|&c| ScatterShard {
                    keys: Vec::with_capacity(c),
                    values: Vec::with_capacity(c),
                    flags: Vec::with_capacity(c),
                })
                .collect();
            for batch in &batches[start..end] {
                check()?;
                if batch.num_rows == 0 {
                    continue;
                }
                let FlatVector::Decimal128 { values, nulls, .. } =
                    batch.column(value_slot).to_flat()
                else {
                    return Err(ExecError::internal("Invalid decimal window input").into());
                };
                let vals = values.as_slice();
                let k0_flat = batch.column(keys[0]).to_flat();
                let k0_view = IntKeyView::from_flat(&k0_flat)?;
                if keys.len() == 1 {
                    for (row, &val) in vals.iter().enumerate() {
                        let (k0, k0_null) = k0_view.get(row);
                        let key_nulls = u8::from(k0_null) * FLAG_K0_NULL;
                        let val_valid = nulls.as_ref().is_none_or(|b| b.is_set(row));
                        let flags = key_nulls | (u8::from(val_valid) * FLAG_VAL_VALID);
                        let p = partition_index(k0, 0, key_nulls, part_mask);
                        let shard = &mut shards[p];
                        shard.keys.push((k0, 0));
                        shard.values.push(val);
                        shard.flags.push(flags);
                    }
                } else {
                    let k1_flat = batch.column(keys[1]).to_flat();
                    let k1_view = IntKeyView::from_flat(&k1_flat)?;
                    for (row, &val) in vals.iter().enumerate() {
                        let (k0, k0_null) = k0_view.get(row);
                        let (k1, k1_null) = k1_view.get(row);
                        let key_nulls =
                            (u8::from(k0_null) * FLAG_K0_NULL) | (u8::from(k1_null) * FLAG_K1_NULL);
                        let val_valid = nulls.as_ref().is_none_or(|b| b.is_set(row));
                        let flags = key_nulls | (u8::from(val_valid) * FLAG_VAL_VALID);
                        let p = partition_index(k0, k1, key_nulls, part_mask);
                        let shard = &mut shards[p];
                        shard.keys.push((k0, k1));
                        shard.values.push(val);
                        shard.flags.push(flags);
                    }
                }
            }
            Ok(shards)
        });

    let mut per_part_inputs: Vec<Mutex<Vec<ScatterShard>>> = (0..num_parts)
        .map(|_| Mutex::new(Vec::with_capacity(active_workers)))
        .collect();
    for worker_res in scattered {
        for (p, shard) in worker_res?.into_iter().enumerate() {
            if !shard.flags.is_empty() {
                per_part_inputs[p].get_mut().push(shard);
            }
        }
    }

    // Pass 2: Parallel per-partition aggregation and in-place finalization. Each partition owns
    // its own reservation, charges rehash peaks before growing, and reuses the single table in
    // place so two hash tables are never live simultaneously.
    let mem_pool = reservation.pool().cloned();
    let aborted = AtomicBool::new(false);
    type PartitionMap = (TableMap<PackedKey, GroupSlot>, MemoryReservation);
    let part_maps_res: Vec<exn::Result<PartitionMap, ExecError>> =
        pool.map(num_parts, eff.min(num_parts), |p| {
            let shards = std::mem::take(&mut *per_part_inputs[p].lock());
            let mut part_charge =
                MemoryReservation::new(mem_pool.clone(), "WindowExec parallel groups");
            if aborted.load(Ordering::Relaxed) {
                return Ok((TableMap::default(), part_charge));
            }
            check()?;
            let mut groups: TableMap<PackedKey, GroupSlot> = TableMap::default();
            for shard in shards {
                if aborted.load(Ordering::Relaxed) {
                    return Ok((TableMap::default(), part_charge));
                }
                check()?;
                for ((&(k0, k1), &val), &flags) in
                    shard.keys.iter().zip(&shard.values).zip(&shard.flags)
                {
                    let key = PackedKey {
                        k0,
                        k1,
                        nulls: flags & KEY_NULL_MASK,
                    };
                    let val_valid = (flags & FLAG_VAL_VALID) != 0;
                    if let Some(GroupSlot::Acc(state)) = groups.get_mut(&key) {
                        if val_valid {
                            state.update(func, val);
                        }
                    } else {
                        if groups.len() == groups.capacity() {
                            let cur_bytes = group_table_bytes(groups.capacity());
                            let next_bytes =
                                group_table_bytes(groups.capacity().saturating_mul(2).max(4));
                            let peak_bytes = cur_bytes.saturating_add(next_bytes);
                            if let Err(err) = part_charge.try_resize(peak_bytes) {
                                aborted.store(true, Ordering::Relaxed);
                                return Err(err);
                            }
                        }
                        let mut state = DecimalGroup::default();
                        if val_valid {
                            state.update(func, val);
                        }
                        groups.insert(key, GroupSlot::Acc(state));
                        part_charge.try_resize(group_table_bytes(groups.capacity()))?;
                    }
                }
            }
            for slot in groups.values_mut() {
                let GroupSlot::Acc(st) = *slot else {
                    unreachable!("Pass 2 only inserts Acc slots");
                };
                *slot = GroupSlot::Done(st.finish_raw(func, ty, scale)?);
            }
            Ok((groups, part_charge))
        });

    drop(per_part_inputs);
    drop(temporary);

    let mut part_maps = Vec::with_capacity(num_parts);
    let mut part_charges = Vec::with_capacity(num_parts);
    for m in part_maps_res {
        match m {
            Ok((map, charge)) => {
                part_maps.push(map);
                part_charges.push(charge);
            }
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => return Ok(None),
            Err(err) => return Err(err),
        }
    }

    // Account for concurrent key to_flat() decoding in Pass 3 (e.g. dictionary-encoded keys)
    // before mutating the caller's persistent output reservation.
    let mut emit_decode = MemoryReservation::new(
        reservation.pool().cloned(),
        "WindowExec parallel emit decode",
    );
    let emit_decode_bytes = eff
        .saturating_mul(largest)
        .saturating_mul(keys.len().saturating_mul(16));
    if let Err(err) = emit_decode.try_grow(emit_decode_bytes) {
        if err.code == ErrorCode::MemoryLimitExceeded {
            return Ok(None);
        }
        return Err(err);
    }

    // Reserve flat output column buffers + batch descriptors before Pass 3. If flat output
    // exceeds the remaining budget (e.g. narrow dictionary output on sequential fits while flat
    // Decimal128 does not), fall back cleanly to the sequential dictionary path.
    let val_width = if func == WindowFunc::Avg { 8 } else { 16 };
    let out_bytes = total_rows
        .saturating_mul(val_width)
        .saturating_add(total_rows.div_ceil(8))
        .saturating_add(batches.len().saturating_mul(256 + schema.len() * 16));
    if let Err(err) = reservation.try_grow(out_bytes) {
        if err.code == ErrorCode::MemoryLimitExceeded {
            return Ok(None);
        }
        return Err(err);
    }

    let out_schema = Arc::new(schema.clone());
    let dec_meta = match ty {
        DataType::Decimal(p, s) => Some((*p, *s)),
        _ => None,
    };

    // Pass 3: Parallel chunked probe to emit flat Float64 / Decimal128 output vectors in place.
    let emit_chunks = eff.saturating_mul(4).min(batches.len()).max(1);
    let emit_chunk_size = batches.len().div_ceil(emit_chunks);
    let active_emit_chunks = batches.len().div_ceil(emit_chunk_size);
    let out_chunks_res: Vec<exn::Result<Vec<RowVector>, ExecError>> =
        pool.map(active_emit_chunks, eff, |ci| {
            let start = ci * emit_chunk_size;
            let end = (start + emit_chunk_size).min(batches.len());
            let mut chunk_out = Vec::with_capacity(end - start);
            for batch in &batches[start..end] {
                check()?;
                if batch.num_rows == 0 {
                    continue;
                }
                let n = batch.num_rows;
                let k0_flat = batch.column(keys[0]).to_flat();
                let k0_view = IntKeyView::from_flat(&k0_flat)?;
                let k1_flat = (keys.len() == 2).then(|| batch.column(keys[1]).to_flat());
                let k1_view = k1_flat.as_ref().map(IntKeyView::from_flat).transpose()?;

                let vector = if func == WindowFunc::Avg {
                    let mut vals = MutableBuffer::<f64>::with_capacity(n);
                    let mut valid = MutableBitmap::with_capacity(n);
                    let mut has_null = false;
                    for row in 0..n {
                        let (k0, k0_null) = k0_view.get(row);
                        let (k1, k1_null) = k1_view.as_ref().map_or((0, false), |v| v.get(row));
                        let key_nulls =
                            (u8::from(k0_null) * FLAG_K0_NULL) | (u8::from(k1_null) * FLAG_K1_NULL);
                        let p = partition_index(k0, k1, key_nulls, part_mask);
                        let key = PackedKey {
                            k0,
                            k1,
                            nulls: key_nulls,
                        };
                        match *part_maps[p]
                            .get(&key)
                            .expect("every input key was inserted in pass 2")
                        {
                            GroupSlot::Done(FinalValue::Float(v)) => {
                                vals.push(v);
                                valid.push(true);
                            }
                            GroupSlot::Done(FinalValue::Null) => {
                                vals.push(0.0);
                                valid.push(false);
                                has_null = true;
                            }
                            _ => unreachable!("Avg returns finalized Float or Null"),
                        }
                    }
                    Vector::Flat(FlatVector::Float64 {
                        values: vals.freeze(),
                        nulls: has_null.then(|| valid.freeze()),
                    })
                } else {
                    let (precision, out_scale) = dec_meta.expect("Decimal result type");
                    let mut vals = MutableBuffer::<i128>::with_capacity(n);
                    let mut valid = MutableBitmap::with_capacity(n);
                    let mut has_null = false;
                    for row in 0..n {
                        let (k0, k0_null) = k0_view.get(row);
                        let (k1, k1_null) = k1_view.as_ref().map_or((0, false), |v| v.get(row));
                        let key_nulls =
                            (u8::from(k0_null) * FLAG_K0_NULL) | (u8::from(k1_null) * FLAG_K1_NULL);
                        let p = partition_index(k0, k1, key_nulls, part_mask);
                        let key = PackedKey {
                            k0,
                            k1,
                            nulls: key_nulls,
                        };
                        match *part_maps[p]
                            .get(&key)
                            .expect("every input key was inserted in pass 2")
                        {
                            GroupSlot::Done(FinalValue::Decimal(c)) => {
                                vals.push(c);
                                valid.push(true);
                            }
                            GroupSlot::Done(FinalValue::Null) => {
                                vals.push(0);
                                valid.push(false);
                                has_null = true;
                            }
                            _ => unreachable!("Min/Max/Sum returns finalized Decimal or Null"),
                        }
                    }
                    Vector::Flat(FlatVector::Decimal128 {
                        values: vals.freeze(),
                        precision,
                        scale: out_scale,
                        nulls: has_null.then(|| valid.freeze()),
                    })
                };

                let mut columns = batch.columns.clone();
                columns.push(Arc::new(vector));
                chunk_out.push(RowVector {
                    schema: out_schema.clone(),
                    columns,
                    num_rows: n,
                    selection: None,
                });
            }
            Ok(chunk_out)
        });

    drop(emit_decode);
    drop(part_maps);
    drop(part_charges);

    let mut result = Vec::with_capacity(batches.len());
    for chunk in out_chunks_res {
        result.extend(chunk?);
    }
    Ok(Some(result))
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper threads window metadata, keys, reservation, and cancellation"
)]
fn sequential_decimal_window(
    batches: &[RowVector],
    keys: &[usize],
    value_slot: usize,
    func: WindowFunc,
    ty: &DataType,
    scale: i8,
    schema: &Schema,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut temporary =
        MemoryReservation::new(reservation.pool().cloned(), "WindowExec group state");
    let largest = batches.iter().map(|b| b.num_rows).max().unwrap_or_default();
    // Expanding dictionary values and keys may require fresh flat buffers.
    temporary.try_grow(largest.saturating_mul(48))?;
    let descriptors = batches.len().saturating_mul(256 + schema.len() * 16);
    reservation.try_grow(descriptors)?;
    let mut indices = Vec::with_capacity(batches.len());
    let mut states = vec![DecimalGroup::default()];
    let mut groups = TableMap::default();
    let mut capacity = 0;
    for batch in batches {
        check()?;
        let FlatVector::Decimal128 { values, nulls, .. } = batch.column(value_slot).to_flat()
        else {
            return Err(ExecError::internal("Invalid decimal window input").into());
        };
        if keys.is_empty() {
            for (i, &value) in values.iter().enumerate() {
                if nulls.as_ref().is_none_or(|b| b.is_set(i)) {
                    states[0].update(func, value);
                }
            }
            continue;
        }
        reservation.try_grow(batch.num_rows.saturating_mul(8))?;
        let partition: Vec<_> = keys.iter().map(|&i| batch.column(i).to_flat()).collect();
        let mut gids = Vec::with_capacity(batch.num_rows);
        for row in 0..batch.num_rows {
            let mut key = [0i128; 2];
            for (slot, col) in key.iter_mut().zip(&partition) {
                *slot = if col.nulls().is_some_and(|b| !b.is_set(row)) {
                    i128::MIN
                } else {
                    match col {
                        FlatVector::Int32 { values, .. } => i128::from(values[row]),
                        FlatVector::Int64 { values, .. } => i128::from(values[row]),
                        _ => return Err(ExecError::internal("Invalid integer window key").into()),
                    }
                };
            }
            let gid = if let Some(&gid) = groups.get(&key) {
                gid
            } else {
                if groups.len() == capacity {
                    let next = capacity.max(4) * 2;
                    // Covers the old and growing hash tables, aggregate states,
                    // scalar finalization and the dictionary value buffer.
                    temporary.try_grow((next - capacity) * 384)?;
                    capacity = next;
                }
                let gid = groups.len() as u32;
                if gid != 0 {
                    states.push(DecimalGroup::default());
                }
                groups.insert(key, gid);
                gid
            };
            if nulls.as_ref().is_none_or(|b| b.is_set(row)) {
                states[gid as usize].update(func, values[row]);
            }
            gids.push(gid);
        }
        indices.push(gids);
    }
    let results = states
        .iter()
        .map(|s| s.finish(func, ty, scale))
        .collect::<Result<Vec<_>, _>>()?;
    let dictionary = if keys.is_empty() {
        None
    } else {
        reservation.try_grow(results.len().saturating_mul(32))?;
        Some(Arc::new(
            Vector::from_scalars(ty, &results)
                .map_err(ExecError::from_vector)?
                .to_flat(),
        ))
    };
    let schema = Arc::new(schema.clone());
    let mut indices = indices.into_iter();
    let mut result = Vec::with_capacity(batches.len());
    for batch in batches {
        check()?;
        let vector = match &dictionary {
            Some(values) => Vector::Dictionary(DictionaryVector {
                indices: indices.next().expect("one group index per batch").into(),
                values: values.clone(),
                nulls: None,
            }),
            None => Vector::new_constant(results[0].clone(), batch.num_rows),
        };
        if batch.num_rows != 0 {
            let mut columns = batch.columns.clone();
            columns.push(Arc::new(vector));
            result.push(RowVector {
                schema: schema.clone(),
                columns,
                num_rows: batch.num_rows,
                selection: None,
            });
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use goose_ir::Field;
    use goose_vector::AlignedBuffer;

    use super::*;

    fn make_batch(
        schema: &Arc<Schema>,
        k0: Vec<i64>,
        k0_nulls: Option<Bitmap>,
        k1: Option<(Vec<i32>, Option<Bitmap>)>,
        vals: Vec<i128>,
        val_nulls: Option<Bitmap>,
    ) -> RowVector {
        let mut cols: Vec<Arc<Vector>> = vec![Arc::new(Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from(k0),
            nulls: k0_nulls,
        }))];
        if let Some((k1_vals, k1_nulls)) = k1 {
            cols.push(Arc::new(Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from(k1_vals),
                nulls: k1_nulls,
            })));
        }
        cols.push(Arc::new(Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::from(vals),
            precision: 15,
            scale: 2,
            nulls: val_nulls,
        })));
        RowVector::new(schema.clone(), cols).unwrap()
    }

    fn bitmap_from_bools(flags: &[bool]) -> Bitmap {
        let mut b = MutableBitmap::with_capacity(flags.len());
        for &f in flags {
            b.push(f);
        }
        b.freeze()
    }

    #[test]
    fn parallel_unordered_decimal_matches_sequential_with_nulls_and_extremes() {
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int64, true),
            Field::new("k1", DataType::Int32, true),
            Field::new("v", DataType::Decimal(15, 2), true),
        ]));
        // 40,000 rows across 10 batches triggers parallel path (>= 32,768 rows).
        // Includes i64::MIN, i64::MAX, 0, NULL keys, all-NULL value group, and duplicate keys.
        let mut batches = Vec::new();
        for b in 0..10usize {
            let n = 4000usize;
            let mut k0 = Vec::with_capacity(n);
            let mut k0_v = Vec::with_capacity(n);
            let mut k1 = Vec::with_capacity(n);
            let mut k1_v = Vec::with_capacity(n);
            let mut vals = Vec::with_capacity(n);
            let mut val_v = Vec::with_capacity(n);
            for i in 0..n {
                let g = (b * n + i) % 103;
                match g {
                    0 => {
                        k0.push(i64::MIN);
                        k0_v.push(true);
                        k1.push(0);
                        k1_v.push(true);
                    }
                    1 => {
                        k0.push(0);
                        k0_v.push(false); // NULL k0
                        k1.push(0);
                        k1_v.push(true);
                    }
                    2 => {
                        k0.push(0);
                        k0_v.push(true);
                        k1.push(0);
                        k1_v.push(false); // NULL k1
                    }
                    3 => {
                        k0.push(i64::MAX);
                        k0_v.push(true);
                        k1.push(i32::MIN);
                        k1_v.push(true);
                    }
                    4 => {
                        k0.push(4);
                        k0_v.push(true);
                        k1.push(4);
                        k1_v.push(true);
                    }
                    _ => {
                        k0.push(g as i64);
                        k0_v.push(true);
                        k1.push((g % 7) as i32);
                        k1_v.push(true);
                    }
                }
                if g == 4 {
                    // All-NULL value group
                    vals.push(999);
                    val_v.push(false);
                } else {
                    let is_valid = i % 5 != 0;
                    vals.push(((b * n + i) as i128) * 100 - 5000);
                    val_v.push(is_valid);
                }
            }
            batches.push(make_batch(
                &in_schema,
                k0,
                Some(bitmap_from_bools(&k0_v)),
                Some((k1, Some(bitmap_from_bools(&k1_v)))),
                vals,
                Some(bitmap_from_bools(&val_v)),
            ));
        }

        for (func, out_ty) in [
            (WindowFunc::Avg, DataType::Float64),
            (WindowFunc::Sum, DataType::Decimal(38, 2)),
            (WindowFunc::Min, DataType::Decimal(15, 2)),
            (WindowFunc::Max, DataType::Decimal(15, 2)),
        ] {
            for part_cols in [
                vec![],
                vec![goose_ir::col_ref(in_schema.field(0))],
                vec![
                    goose_ir::col_ref(in_schema.field(0)),
                    goose_ir::col_ref(in_schema.field(1)),
                ],
            ] {
                let mut fields = in_schema.fields.clone();
                fields.push(Field::new("w", out_ty.clone(), true));
                let out_schema = Schema::new(fields);
                let expr = WindowExpr {
                    func,
                    args: vec![goose_ir::col_ref(in_schema.field(2))],
                    partition_by: part_cols,
                    order_by: vec![],
                    frame: None,
                    filter: None,
                    data_type: out_ty.clone(),
                    output_name: "w".to_string(),
                };
                let mut r_seq = MemoryReservation::new(None, "seq");
                let mut r_par = MemoryReservation::new(None, "par");
                let seq = decimal_window(
                    &batches,
                    &in_schema,
                    &expr,
                    &out_schema,
                    1,
                    &mut r_seq,
                    &|| Ok(()),
                )
                .unwrap()
                .unwrap();
                let par = decimal_window(
                    &batches,
                    &in_schema,
                    &expr,
                    &out_schema,
                    4,
                    &mut r_par,
                    &|| Ok(()),
                )
                .unwrap()
                .unwrap();
                assert_eq!(seq.len(), par.len());
                for (sb, pb) in seq.iter().zip(&par) {
                    assert_eq!(sb.num_rows, pb.num_rows);
                    let sc = sb.column(3);
                    let pc = pb.column(3);
                    for r in 0..sb.num_rows {
                        assert_eq!(sc.get_scalar(r), pc.get_scalar(r), "func={func:?} row={r}");
                    }
                }
            }
        }
    }

    #[test]
    fn parallel_unordered_decimal_falls_back_cleanly_under_tight_memory() {
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int64, false),
            Field::new("v", DataType::Decimal(15, 2), false),
        ]));
        let mut batches = Vec::new();
        for b in 0..10usize {
            let n = 4000usize;
            let k0: Vec<i64> = (0..n).map(|i| ((b * n + i) % 10) as i64).collect();
            let vals: Vec<i128> = (0..n).map(|i| (i as i128) * 100).collect();
            batches.push(make_batch(&in_schema, k0, None, None, vals, None));
        }
        let mut fields = in_schema.fields.clone();
        fields.push(Field::new("w", DataType::Float64, true));
        let out_schema = Schema::new(fields);
        let expr = WindowExpr {
            func: WindowFunc::Avg,
            args: vec![goose_ir::col_ref(in_schema.field(1))],
            partition_by: vec![goose_ir::col_ref(in_schema.field(0))],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Float64,
            output_name: "w".to_string(),
        };
        // Tight pool: 1 MiB is below parallel scatter (~1.5 MiB) but enough for sequential
        // fallback.
        let pool = crate::memory_pool::MemoryPool::new(1 << 20);
        let mut r_tight = MemoryReservation::new(Some(pool.clone()), "tight");
        let tight = decimal_window(
            &batches,
            &in_schema,
            &expr,
            &out_schema,
            4,
            &mut r_tight,
            &|| Ok(()),
        )
        .unwrap()
        .unwrap();
        let mut r_ref = MemoryReservation::new(None, "ref");
        let expected = decimal_window(
            &batches,
            &in_schema,
            &expr,
            &out_schema,
            1,
            &mut r_ref,
            &|| Ok(()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(tight.len(), expected.len());
        for (tb, eb) in tight.iter().zip(&expected) {
            for r in 0..tb.num_rows {
                assert_eq!(tb.column(2).get_scalar(r), eb.column(2).get_scalar(r));
            }
        }
        drop(r_tight);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn parallel_ungrouped_falls_back_on_tight_budget_without_leaking_descriptors() {
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int64, false),
            Field::new("v", DataType::Decimal(15, 2), false),
        ]));
        // 4 batches x 16,384 rows = 65,536 rows: parallel decode needs 4 * 16384 * 16 = 1 MiB,
        // while sequential needs 768 KiB (largest * 48) + descriptors.
        let mut batches = Vec::new();
        for b in 0..4usize {
            let n = 16_384usize;
            let k0 = vec![b as i64; n];
            let vals: Vec<i128> = (0..n).map(|i| ((b * n + i) % 1000) as i128 * 100).collect();
            batches.push(make_batch(&in_schema, k0, None, None, vals, None));
        }
        let mut fields = in_schema.fields.clone();
        fields.push(Field::new("w", DataType::Float64, true));
        let out_schema = Schema::new(fields);
        let expr = WindowExpr {
            func: WindowFunc::Avg,
            args: vec![goose_ir::col_ref(in_schema.field(1))],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Float64,
            output_name: "w".to_string(),
        };
        let pool = crate::memory_pool::MemoryPool::new(900 * 1024);
        let mut r_tight = MemoryReservation::new(Some(pool.clone()), "tight-ungrouped");
        let tight = decimal_window(
            &batches,
            &in_schema,
            &expr,
            &out_schema,
            4,
            &mut r_tight,
            &|| Ok(()),
        )
        .unwrap()
        .unwrap();
        let mut r_ref = MemoryReservation::new(None, "ref");
        let expected = decimal_window(
            &batches,
            &in_schema,
            &expr,
            &out_schema,
            1,
            &mut r_ref,
            &|| Ok(()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(tight.len(), expected.len());
        assert_eq!(
            tight[0].column(2).get_scalar(0),
            expected[0].column(2).get_scalar(0)
        );
        drop(r_tight);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn parallel_skewed_single_hot_key_stays_within_exact_budget() {
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int64, false),
            Field::new("v", DataType::Decimal(15, 2), false),
        ]));
        // 256 batches x 1,024 rows = 262,144 rows on a single hot key.
        // Exact scatter + decode is ~8.84 MiB (vs >16 MiB with naive pre-allocation).
        let mut batches = Vec::new();
        for b in 0..256usize {
            let n = 1024usize;
            let k0 = vec![42_i64; n];
            let vals: Vec<i128> = (0..n).map(|i| ((b + i) % 500) as i128 * 100).collect();
            batches.push(make_batch(&in_schema, k0, None, None, vals, None));
        }
        let mut fields = in_schema.fields.clone();
        fields.push(Field::new("w", DataType::Float64, true));
        let out_schema = Schema::new(fields);
        let expr = WindowExpr {
            func: WindowFunc::Avg,
            args: vec![goose_ir::col_ref(in_schema.field(1))],
            partition_by: vec![goose_ir::col_ref(in_schema.field(0))],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Float64,
            output_name: "w".to_string(),
        };
        let mut r_ref = MemoryReservation::new(None, "ref");
        let expected = decimal_window(
            &batches,
            &in_schema,
            &expr,
            &out_schema,
            1,
            &mut r_ref,
            &|| Ok(()),
        )
        .unwrap()
        .unwrap();
        // Succeeds on parallel path under 10 MiB budget (exact scatter) AND falls back cleanly
        // under 4 MiB budget (below scatter, enough for sequential).
        for (limit, expect_parallel) in [(10 * 1024 * 1024, true), (4 * 1024 * 1024, false)] {
            let pool = crate::memory_pool::MemoryPool::new(limit);
            let mut r = MemoryReservation::new(Some(pool.clone()), "skew");
            let out = decimal_window(&batches, &in_schema, &expr, &out_schema, 4, &mut r, &|| {
                Ok(())
            })
            .unwrap()
            .unwrap();
            if expect_parallel {
                // Parallel exact scatter reserves >= 262,144 * 33 = 8,650,752 B.
                assert!(
                    pool.peak_bytes() >= 262_144 * 33,
                    "expected parallel scatter path, peak={}",
                    pool.peak_bytes()
                );
            } else {
                assert!(pool.peak_bytes() <= limit);
            }
            assert_eq!(out.len(), expected.len());
            assert_eq!(
                out[0].column(2).get_scalar(0),
                expected[0].column(2).get_scalar(0)
            );
            assert_eq!(
                out[255].column(2).get_scalar(1023),
                expected[255].column(2).get_scalar(1023)
            );
            drop(r);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }

    #[test]
    fn parallel_output_reservation_oom_falls_back_to_sequential_dictionary() {
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int64, false),
            Field::new("v", DataType::Decimal(15, 2), false),
        ]));
        // 8,192 batches x 8 rows = 65,536 rows on a single hot key with Decimal SUM:
        // parallel scatter fits (~2.16 MiB), flat Decimal128 output + descriptors (~3.55 MiB)
        // exceeds 3 MiB, while sequential dictionary output (~3.02 MiB) fits cleanly.
        let mut batches = Vec::with_capacity(8_192);
        for b in 0..8_192usize {
            let k0 = vec![7_i64; 8];
            let vals: Vec<i128> = (0..8).map(|i| ((b + i) % 100) as i128 * 100).collect();
            batches.push(make_batch(&in_schema, k0, None, None, vals, None));
        }
        let mut fields = in_schema.fields.clone();
        fields.push(Field::new("w", DataType::Decimal(38, 2), true));
        let out_schema = Schema::new(fields);
        let expr = WindowExpr {
            func: WindowFunc::Sum,
            args: vec![goose_ir::col_ref(in_schema.field(1))],
            partition_by: vec![goose_ir::col_ref(in_schema.field(0))],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Decimal(38, 2),
            output_name: "w".to_string(),
        };
        let mut r_ref = MemoryReservation::new(None, "ref");
        let expected = decimal_window(
            &batches,
            &in_schema,
            &expr,
            &out_schema,
            1,
            &mut r_ref,
            &|| Ok(()),
        )
        .unwrap()
        .unwrap();
        let pool = crate::memory_pool::MemoryPool::new(3 * 1024 * 1024);
        let mut r_tight = MemoryReservation::new(Some(pool.clone()), "tight-out");
        let out = decimal_window(
            &batches,
            &in_schema,
            &expr,
            &out_schema,
            4,
            &mut r_tight,
            &|| Ok(()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(out.len(), expected.len());
        assert_eq!(
            out[0].column(2).get_scalar(0),
            expected[0].column(2).get_scalar(0)
        );
        assert_eq!(
            out[8_191].column(2).get_scalar(7),
            expected[8_191].column(2).get_scalar(7)
        );
        drop(r_tight);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
