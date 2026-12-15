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

use goose_ir::DataType;
use goose_ir::RangeOffset;
use goose_ir::decimal;
use goose_ir::types::OrderedF64;
use goose_vector::ColumnBuilder;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;

use super::*;
use crate::error::ExecError;
use crate::operators::hash_agg::WideDecimal;

pub(super) enum Output {
    Int(MutableBuffer<i64>),
    Double(MutableBuffer<f64>),
    Decimal(MutableBuffer<i128>, u8, i8),
    Winners(Vec<u32>),
    Values(Box<ColumnBuilder>),
    Null(usize),
}
pub(super) struct Column {
    values: Output,
    valid: MutableBitmap,
    has_null: bool,
    value_memory: MemoryReservation,
}
impl Column {
    pub(super) fn new(
        dt: &DataType,
        expr: &WindowExpr,
        pool: Option<Arc<MemoryPool>>,
        rows: usize,
    ) -> Self {
        let func = expr.func;
        Self {
            values: match dt {
                DataType::Null => Output::Null(0),
                _ if func.is_offset() && expr.args.len() == 3 => {
                    Output::Values(Box::new(ColumnBuilder::with_capacity(dt, rows)))
                }
                _ if func.is_value() => Output::Winners(vec![]),
                _ if matches!(func, WindowFunc::Min | WindowFunc::Max) => Output::Winners(vec![]),
                DataType::Int64 => Output::Int(MutableBuffer::new()),
                DataType::UInt64 => {
                    Output::Values(Box::new(ColumnBuilder::with_capacity(dt, rows)))
                }
                DataType::Float64 => Output::Double(MutableBuffer::new()),
                DataType::Decimal(p, s) => Output::Decimal(MutableBuffer::new(), *p, *s),
                _ => unreachable!("unexpected window result type {dt:?}"),
            },
            valid: MutableBitmap::new(),
            has_null: false,
            value_memory: MemoryReservation::new(pool, "WindowExecValues"),
        }
    }
    fn present(&mut self, v: bool) {
        self.has_null |= !v;
        self.valid.push(v);
    }
    pub(super) fn integer(&mut self, v: i64, valid: bool) {
        if let Output::Int(b) = &mut self.values {
            b.push(v)
        } else {
            unreachable!()
        };
        self.present(valid);
    }
    pub(super) fn scalar(&mut self, v: ScalarValue) -> exn::Result<(), ExecError> {
        let valid = !v.is_null();
        match (&mut self.values, v) {
            (Output::Int(b), ScalarValue::Int64(x)) => b.push(x),
            (Output::Double(b), ScalarValue::Float64(x)) => b.push(x),
            (Output::Decimal(b, ..), ScalarValue::Decimal128(x, ..)) => b.push(x),
            (Output::Int(b), ScalarValue::Null(_)) => b.push(0),
            (Output::Double(b), ScalarValue::Null(_)) => b.push(0.0),
            (Output::Decimal(b, ..), ScalarValue::Null(_)) => b.push(0),
            (Output::Null(n), ScalarValue::Null(_)) => *n += 1,
            (Output::Values(values), v) => {
                let payload = match &v {
                    ScalarValue::Utf8(s) => s.capacity(),
                    ScalarValue::Binary(b) => b.capacity(),
                    ScalarValue::Variant(v) => v.as_bytes().len(),
                    _ => 0,
                };
                self.value_memory.try_grow(
                    payload
                        .saturating_add(std::mem::size_of::<ScalarValue>())
                        .saturating_mul(2),
                )?;
                return values.append_scalar(&v).map_err(ExecError::from_vector);
            }
            _ => {
                return Err(exn::Exn::new(ExecError::type_mismatch(
                    "Window result type mismatch",
                )));
            }
        };
        self.present(valid);
        Ok(())
    }
    fn gather(&mut self, input: &FlatVector, row: Option<usize>) {
        let valid = row.is_some_and(|i| input.nulls().is_none_or(|bitmap| bitmap.is_set(i)));
        match &mut self.values {
            Output::Winners(rows) => rows.push(row.unwrap_or(0) as u32),
            Output::Null(len) => *len += 1,
            _ => unreachable!("unsupported gather output"),
        }
        self.present(valid);
    }
    pub(super) fn finish(
        self,
        input: Option<&FlatVector>,
    ) -> exn::Result<(Vector, MemoryReservation), ExecError> {
        let memory = self.value_memory;
        let n = self.has_null.then(|| self.valid.freeze());
        let flat = match self.values {
            Output::Int(b) => FlatVector::Int64 {
                values: b.freeze(),
                nulls: n,
            },
            Output::Double(b) => FlatVector::Float64 {
                values: b.freeze(),
                nulls: n,
            },
            Output::Decimal(b, p, s) => FlatVector::Decimal128 {
                values: b.freeze(),
                precision: p,
                scale: s,
                nulls: n,
            },
            Output::Values(values) => return Ok((values.finish(), memory)),
            // The stage reserves winner indices, validity, and result descriptors.
            // Keep variable-width payloads shared with the charged prepared input.
            Output::Winners(rows) => input
                .expect("extremum input")
                .take_shared(&rows)
                .with_validity(n),
            Output::Null(len) => return Ok((Vector::new_null(DataType::Null, len), memory)),
        };
        Ok((Vector::Flat(flat), memory))
    }
}
#[derive(Clone, Copy, Debug)]
pub(super) enum OffsetTarget {
    InBounds(usize),
    OutOfBounds,
    Null,
}

pub(super) fn resolve_offset_target(
    func: WindowFunc,
    offset: Option<ScalarValue>,
    index: usize,
    len: usize,
) -> exn::Result<OffsetTarget, ExecError> {
    // Any integer width is a valid offset. An offset larger than the address space
    // cannot reach a row, so it saturates and resolves to the default value.
    let delta = match offset {
        None => 1,
        Some(ScalarValue::Null(_)) => return Ok(OffsetTarget::Null),
        Some(value) => match value.as_integer() {
            Some(n) if n >= 0 => usize::try_from(n).unwrap_or(usize::MAX),
            Some(_) => exn::bail!(ExecError::invalid_sql("Window offset must be non-negative")),
            None => exn::bail!(ExecError::type_mismatch("Window offset must be an integer")),
        },
    };
    let pos = if func == WindowFunc::Lag {
        index.checked_sub(delta)
    } else {
        index.checked_add(delta)
    };
    Ok(pos
        .filter(|&at| at < len)
        .map_or(OffsetTarget::OutOfBounds, OffsetTarget::InBounds))
}

/// Sliding float sum that never subtracts, so rounding, infinities and NaN depend
/// only on the values inside the frame. Values leave in arrival order through two
/// stacks: each value moves from the back to the front stack at most once, so
/// advancing both frame bounds costs amortized O(1) additions per row.
#[derive(Default)]
struct FloatWindow {
    /// Older values as suffix sums; the last entry is the sum of all of them.
    front: Vec<f64>,
    back: Vec<f64>,
    back_sum: f64,
    /// A caller that restarts its frame can stop retaining values to bound memory.
    unretained: bool,
}

impl FloatWindow {
    fn push(&mut self, value: f64) {
        self.back_sum += value;
        if !self.unretained {
            self.back.push(value);
        }
    }

    /// Removes the oldest value.
    fn pop(&mut self) {
        debug_assert!(!self.unretained, "an unretained window must restart");
        if self.front.is_empty() {
            let mut sum = 0.0;
            for value in self.back.drain(..).rev() {
                sum += value;
                self.front.push(sum);
            }
            self.back_sum = 0.0;
        }
        self.front.pop();
    }

    fn sum(&self) -> f64 {
        self.front
            .last()
            .map_or(self.back_sum, |front| front + self.back_sum)
    }

    fn retained_bytes(&self) -> usize {
        (self.front.capacity() + self.back.capacity()) * size_of::<f64>()
    }
}

/// Exact sliding numeric accumulator shared by in-memory and spilled window frames.
#[derive(Default)]
pub(super) struct SlidingNumericAcc {
    count: i64,
    integer: i128,
    decimal: WideDecimal,
    float: FloatWindow,
}

impl SlidingNumericAcc {
    /// Empties a float frame so the caller can fold its next frame from the start.
    pub(super) fn reset_float(&mut self) {
        self.count = 0;
        self.float = FloatWindow {
            unretained: self.float.unretained,
            ..FloatWindow::default()
        };
    }

    /// Keeps the current float sum but releases the values retained to remove
    /// them later. A frame that drops a value must then restart its fold.
    pub(super) fn stop_retaining(&mut self) {
        self.float = FloatWindow {
            back_sum: self.float.sum(),
            unretained: true,
            ..FloatWindow::default()
        };
    }

    /// Whether float values can leave the frame without restarting it.
    pub(super) fn removes_floats(&self) -> bool {
        !self.float.unretained
    }

    /// Bytes held to remove float values from the frame later.
    pub(super) fn retained_bytes(&self) -> usize {
        self.float.retained_bytes()
    }

    fn add_float(&mut self, value: f64, sign: i64) {
        if sign > 0 {
            self.float.push(value);
        } else {
            self.float.pop();
        }
    }

    fn add_flat(&mut self, func: WindowFunc, vals: Option<&FlatVector>, row: usize, sign: i64) {
        self.count += sign;
        if func == WindowFunc::Count {
            return;
        }
        let s = i128::from(sign);
        match vals.unwrap() {
            FlatVector::Decimal128 { values, .. } if sign > 0 => self.decimal.add(values[row]),
            FlatVector::Decimal128 { values, .. } => self.decimal.sub(values[row]),
            FlatVector::Int8 { values, .. } => self.integer += i128::from(values[row]) * s,
            FlatVector::Int16 { values, .. } => self.integer += i128::from(values[row]) * s,
            FlatVector::Int32 { values, .. } => self.integer += i128::from(values[row]) * s,
            FlatVector::Int64 { values, .. } => self.integer += i128::from(values[row]) * s,
            FlatVector::UInt8 { values, .. } => self.integer += i128::from(values[row]) * s,
            FlatVector::UInt16 { values, .. } => self.integer += i128::from(values[row]) * s,
            FlatVector::UInt32 { values, .. } => self.integer += i128::from(values[row]) * s,
            FlatVector::UInt64 { values, .. } => self.integer += i128::from(values[row]) * s,
            FlatVector::Float32 { values, .. } => self.add_float(f64::from(values[row]), sign),
            FlatVector::Float64 { values, .. } => self.add_float(values[row], sign),
            _ => {}
        }
    }

    pub(super) fn add_scalar(&mut self, func: WindowFunc, value: ScalarValue, sign: i64) {
        if value.is_null() {
            return;
        }
        self.count += sign;
        if func == WindowFunc::Count {
            return;
        }
        match value {
            ScalarValue::Decimal128(v, ..) if sign > 0 => self.decimal.add(v),
            ScalarValue::Decimal128(v, ..) => self.decimal.sub(v),
            ScalarValue::Float32(v) => self.add_float(f64::from(v), sign),
            ScalarValue::Float64(v) => self.add_float(v, sign),
            v => self.integer += v.as_integer().unwrap_or_default() * i128::from(sign),
        }
    }

    pub(super) fn finalize_scalar(
        &self,
        func: WindowFunc,
        input_type: &DataType,
        output_type: &DataType,
    ) -> exn::Result<ScalarValue, ExecError> {
        if func == WindowFunc::Count {
            return Ok(ScalarValue::Int64(self.count));
        }
        if self.count == 0 {
            return Ok(ScalarValue::Null(output_type.clone()));
        }
        match (func, input_type) {
            (WindowFunc::Sum, DataType::Decimal(_, scale)) => {
                let sum = self
                    .decimal
                    .sum()
                    .map_err(|_| ExecError::overflow("Window decimal SUM overflow"))?;
                let prec = match output_type {
                    DataType::Decimal(p, _) => *p,
                    _ => 38,
                };
                if sum.unsigned_abs() >= 10u128.pow(u32::from(prec)) {
                    exn::bail!(ExecError::overflow("Window decimal SUM overflow"));
                }
                Ok(ScalarValue::Decimal128(sum, prec, *scale))
            }
            (WindowFunc::Avg, DataType::Decimal(_, scale)) => Ok(ScalarValue::Float64(
                self.decimal.coefficient() / (self.count as f64 * 10f64.powi(i32::from(*scale))),
            )),
            (WindowFunc::Sum, dt) if dt.is_float() => Ok(ScalarValue::Float64(self.float.sum())),
            (WindowFunc::Sum, dt) if dt.is_unsigned_integer() => Ok(ScalarValue::UInt64(
                u64::try_from(self.integer)
                    .map_err(|_| ExecError::overflow("Window unsigned SUM overflow"))?,
            )),
            (WindowFunc::Sum, _) => Ok(ScalarValue::Int64(
                i64::try_from(self.integer)
                    .map_err(|_| ExecError::overflow("Window integer SUM overflow"))?,
            )),
            (WindowFunc::Avg, dt) => {
                let num = if dt.is_float() {
                    self.float.sum()
                } else {
                    self.integer as f64
                };
                Ok(ScalarValue::Float64(num / self.count as f64))
            }
            _ => Err(ExecError::internal("Unsupported sliding window aggregate").into()),
        }
    }
}

/// Two monotonically advancing endpoints, shared by memory and spill. Each
/// cursor reads at most one partition and stops before the next excluded key.
#[derive(Default)]
pub(super) struct FrameBounds {
    positions: [usize; 2],
}

impl FrameBounds {
    pub(super) fn get(
        &mut self,
        expr: &WindowExpr,
        row: usize,
        peer: &std::ops::Range<usize>,
        partition: &std::ops::Range<usize>,
        mut key: impl FnMut(usize, usize) -> exn::Result<ScalarValue, ExecError>,
    ) -> exn::Result<(usize, usize), ExecError> {
        let frame = expr.frame;
        let lo = frame.map_or(Bound::UnboundedPreceding, |f| f.start);
        let hi = frame.map_or(Bound::CurrentRow, |f| f.end);
        let base = partition.start;
        if !frame.is_some_and(|f| f.has_range_offset()) {
            let range = frame.is_none_or(|f| f.units == WindowFrameUnits::Range);
            let at = |b, p: usize, end| {
                base + endpoint(b, row - base, p - base, partition.len(), end, range)
            };
            let a = at(lo, peer.start, false);
            return Ok((a, at(hi, peer.end, true).max(a)));
        }
        if row != peer.start {
            return Ok(self.interval());
        }
        let current = key(2, row)?;
        if current.is_null() {
            self.positions = [peer.start, peer.end];
            return Ok(self.interval());
        }
        let order = &expr.order_by[0];
        for (i, bound) in [lo, hi].into_iter().enumerate() {
            let pos = &mut self.positions[i];
            if bound == Bound::CurrentRow {
                *pos = if i == 0 { peer.start } else { peer.end };
                continue;
            }
            *pos = (*pos).max(base);
            while *pos < partition.end {
                let candidate = key(i, *pos)?;
                let before = if candidate.is_null() {
                    order.nulls_first
                } else if let Some(offset) = bound.offset() {
                    let subtract = bound.is_preceding() == order.asc;
                    let cmp = compare_offset(&candidate, &current, offset, subtract);
                    let cmp = if order.asc { cmp } else { cmp.reverse() };
                    cmp.is_lt() || (i == 1 && cmp.is_eq())
                } else {
                    bound == Bound::UnboundedFollowing
                };
                if !before {
                    break;
                }
                *pos += 1;
            }
        }
        Ok(self.interval())
    }

    fn interval(&self) -> (usize, usize) {
        let [a, b] = self.positions;
        (a, b.max(a))
    }
}

/// Compare a - b with n / 10^scale in integer units of 2^-1074 / 10^scale.
fn compare_float_difference(a: f64, b: f64, n: u128, scale: i8) -> Ordering {
    if !a.is_finite() || !b.is_finite() {
        return OrderedF64(a).cmp(&OrderedF64(b));
    }
    compare_float_sum([a, -b, 0.0], n, scale)
}

/// Compare a - b with a finite offset without rounding a +/- offset. Infinite
/// and NaN keys only match their own peers.
fn compare_float_offset(a: f64, b: f64, offset: f64) -> Ordering {
    if !a.is_finite() || !b.is_finite() {
        return OrderedF64(a).cmp(&OrderedF64(b));
    }
    compare_float_sum([a, -b, -offset], 0, 0)
}

/// Compare the exact sum of finite doubles with n / 10^scale in integer units of
/// 2^-1074 / 10^scale. Three doubles scaled by at most 10^38 need at most
/// 1024 + 2 + 1074 + 127 bits. Signed accumulators leave room to add four terms
/// before carrying.
fn compare_float_sum(terms: [f64; 3], n: u128, scale: i8) -> Ordering {
    let mut limbs = [0i128; 35];
    let mut add = |mantissa: u128, shift: usize, factor: u128, sign: i128| {
        // The shifted 53-bit mantissa fits in u128. Keep both halves of the product.
        let (lo, hi) = (mantissa << (shift % 64)).carrying_mul(factor, 0);
        let words = [lo as u64, (lo >> 64) as u64, hi as u64, (hi >> 64) as u64];
        for (limb, word) in limbs[shift / 64..].iter_mut().zip(words) {
            *limb += sign * i128::from(word);
        }
    };
    let factor = 10u128.pow(scale as u32);
    for value in terms {
        let bits = value.abs().to_bits();
        let exponent = (bits >> 52) as usize;
        let fraction = bits & ((1 << 52) - 1);
        // In units of the smallest subnormal, exponents 0 and 1 both shift by zero.
        let mantissa = if exponent == 0 {
            fraction
        } else {
            fraction | (1 << 52)
        };
        let sign = if value.is_sign_negative() { -1 } else { 1 };
        add(mantissa.into(), exponent.saturating_sub(1), factor, sign);
    }
    add(1, 1074, n, -1);

    let mut carry = 0;
    let mut remainder = 0u64;
    for limb in limbs {
        let sum = limb + carry;
        remainder |= sum as u64;
        carry = sum >> 64;
    }
    carry.cmp(&0).then(remainder.cmp(&0))
}

/// Compare a key to current +/- offset. Decimal differences can span 39
/// digits, so compare unsigned magnitudes and only scale the coarser side.
fn compare_offset(
    candidate: &ScalarValue,
    current: &ScalarValue,
    offset: RangeOffset,
    subtract: bool,
) -> Ordering {
    let float = |v: &ScalarValue| match v {
        ScalarValue::Float32(x) => f64::from(*x),
        ScalarValue::Float64(x) => *x,
        _ => unreachable!("floating ORDER BY key"),
    };
    let Some((x, scale)) = decimal::coefficient(current) else {
        let (x, y) = (float(current), float(candidate));
        return match offset {
            RangeOffset::Exact(n, s) if subtract => {
                compare_float_difference(x, y, n as u128, s).reverse()
            }
            RangeOffset::Exact(n, s) => compare_float_difference(y, x, n as u128, s),
            RangeOffset::Float(f) if subtract => compare_float_offset(x, y, f.0).reverse(),
            RangeOffset::Float(f) => compare_float_offset(y, x, f.0),
        };
    };
    let (y, _) = decimal::coefficient(candidate).expect("same ORDER BY type");
    let (a, b) = if subtract { (x, y) } else { (y, x) };
    let distance = a.abs_diff(b);
    let cmp = if a < b {
        Ordering::Less
    } else {
        match offset {
            RangeOffset::Exact(n, s) => {
                let factor = 10u128.pow(u32::from(scale.abs_diff(s)));
                if scale < s {
                    distance.saturating_mul(factor).cmp(&(n as u128))
                } else {
                    distance.cmp(&(n as u128).saturating_mul(factor))
                }
            }
            RangeOffset::Float(f) => compare_float_difference(f.0, 0.0, distance, scale).reverse(),
        }
    };
    if subtract { cmp.reverse() } else { cmp }
}

/// Frame endpoints advance monotonically. Keep exact counts, a signed 192-bit accumulator for
/// decimal sums, including bounded ROWS frames, and a two-stack window for float sums.
pub(super) fn compute(
    w: &PreparedWindow,
    batch: &RowVector,
    rows: &[u32],
    peers: &[std::ops::Range<usize>],
    ordering: &[FlatVector],
    out: &mut Column,
) -> exn::Result<(), ExecError> {
    let func = w.expr.func;
    if func.is_offset() {
        return offset_values(w, batch, rows, out);
    }
    if func.is_rank() {
        for (d, peer) in peers.iter().enumerate() {
            for i in peer.clone() {
                out.integer(
                    match func {
                        WindowFunc::RowNumber => i + 1,
                        WindowFunc::Rank => peer.start + 1,
                        WindowFunc::DenseRank => d + 1,
                        _ => unreachable!(),
                    } as i64,
                    true,
                );
            }
        }
        return Ok(());
    }
    let mut bounds = FrameBounds::default();
    let mut frame = |i, peer: &std::ops::Range<usize>| {
        bounds.get(w.expr, i, peer, &(0..rows.len()), |_, at| {
            Ok(ordering[0].get_scalar(rows[at] as usize))
        })
    };
    if matches!(func, WindowFunc::FirstValue | WindowFunc::LastValue) {
        let values = w.values.as_ref().unwrap();
        for peer in peers {
            for i in peer.clone() {
                let (a, b) = frame(i, peer)?;
                let row = (a < b).then(|| {
                    rows[if func == WindowFunc::FirstValue {
                        a
                    } else {
                        b - 1
                    }] as usize
                });
                out.gather(values, row);
            }
        }
        return Ok(());
    }
    let spec = w.aggregate.as_ref().unwrap();
    let vals = w.values.as_ref();
    if spec.input_type == DataType::Null && func != WindowFunc::Count {
        for _ in rows {
            out.scalar(ScalarValue::Null(spec.output_type.clone()))?;
        }
        return Ok(());
    }
    let numeric = spec.input_type.is_numeric();
    let (mut start, mut end) = (0, 0);
    let mut acc = SlidingNumericAcc::default();
    let mut slot = AggSlot::new(spec);
    let mut extremum = std::collections::VecDeque::<usize>::new();
    let compare_extremum = matches!(func, WindowFunc::Min | WindowFunc::Max).then(|| {
        crate::operators::ordering::column_comparator(
            vals.expect("extremum input"),
            func == WindowFunc::Max,
            true,
        )
    });
    let valid = |r| {
        w.selected.as_ref().is_none_or(|mask| mask.is_selected(r))
            && (vals.is_none() || spec.input_type != DataType::Null)
            && vals.and_then(FlatVector::nulls).is_none_or(|b| b.is_set(r))
    };
    for peer in peers {
        for i in peer.clone() {
            let (a, b) = frame(i, peer)?;
            if let Some(compare) = &compare_extremum {
                while extremum.front().is_some_and(|p| *p < a) {
                    extremum.pop_front();
                }
                for j in end.max(a)..b {
                    let r = rows[j] as usize;
                    if !valid(r) {
                        continue;
                    }
                    while extremum
                        .back()
                        .is_some_and(|p| compare(rows[*p] as usize, r).is_lt())
                    {
                        extremum.pop_back();
                    }
                    extremum.push_back(j);
                }
                let winner = extremum.front().map(|&p| rows[p]);
                let Output::Winners(indices) = &mut out.values else {
                    unreachable!()
                };
                indices.push(winner.unwrap_or(0));
                out.present(winner.is_some());
            } else if func == WindowFunc::Count
                || numeric && matches!(func, WindowFunc::Sum | WindowFunc::Avg)
            {
                for &r in &rows[start..a.min(end)] {
                    let r = r as usize;
                    if valid(r) {
                        acc.add_flat(func, vals, r, -1);
                    }
                }
                for &r in &rows[end.max(a)..b] {
                    let r = r as usize;
                    if valid(r) {
                        acc.add_flat(func, vals, r, 1);
                    }
                }
                out.scalar(acc.finalize_scalar(func, &spec.input_type, &spec.output_type)?)?;
            } else {
                if start != a {
                    slot = AggSlot::new(spec);
                    end = a;
                }
                let selected = |r: usize| w.selected.as_ref().is_none_or(|m| m.is_selected(r));
                for &r in &rows[end.max(a)..b] {
                    if selected(r as usize) {
                        slot.add_scalar(&vals.unwrap().get_scalar(r as usize));
                    }
                }
                out.scalar(slot.finalize(&spec.output_type)?)?;
            }
            start = a;
            end = b;
        }
    }
    Ok(())
}

fn offset_values(
    w: &PreparedWindow,
    batch: &RowVector,
    rows: &[u32],
    out: &mut Column,
) -> exn::Result<(), ExecError> {
    let source = w.values.as_ref().unwrap();
    let target = |i, row| {
        resolve_offset_target(
            w.expr.func,
            w.offsets.as_ref().map(|v| v.get_scalar(row)),
            i,
            rows.len(),
        )
    };
    if let Some(default) = w.expr.args.get(2) {
        let mut misses = Vec::new();
        let mut lookup = Vec::with_capacity(rows.len());
        for (i, &r) in rows.iter().enumerate() {
            let value = target(i, r as usize)?;
            if matches!(value, OffsetTarget::OutOfBounds) {
                misses.push(r);
            }
            lookup.push(value);
        }
        let fallback = if misses.is_empty() {
            None
        } else {
            Some(crate::expr_eval::eval_on_rows(default, batch, &misses)?)
        };
        let mut missed = 0;
        // Gather runs of hits directly into the final column. Defaults are still
        // evaluated only on the missed rows, in their original order.
        for run in lookup.chunk_by(|a, b| {
            matches!(
                (a, b),
                (OffsetTarget::InBounds(_), OffsetTarget::InBounds(_))
            )
        }) {
            if matches!(run[0], OffsetTarget::InBounds(_))
                && let Output::Values(values) = &mut out.values
            {
                let indices = run.iter().map(|target| {
                    let OffsetTarget::InBounds(at) = *target else {
                        unreachable!()
                    };
                    rows[at] as usize
                });
                // Preserve the value reservation, including repeated references
                // to the same variable-width payload, before growing the builder.
                let bytes = indices.clone().fold(0usize, |total, r| {
                    let len = match source {
                        _ if source.is_null(r) => 0,
                        FlatVector::Utf8 { views, .. } => views[r].len as usize,
                        FlatVector::Binary { views, .. } => views[r].0.len as usize,
                        FlatVector::Variant { slices, .. } => slices[r].len as usize,
                        _ => 0,
                    };
                    total.saturating_add(size_of::<ScalarValue>() + len)
                });
                out.value_memory.try_grow(bytes.saturating_mul(2))?;
                values
                    .append_rows(source, indices)
                    .map_err(ExecError::from_vector)?;
                continue;
            }
            for &value in run {
                let v = match value {
                    OffsetTarget::InBounds(at) => source.get_scalar(rows[at] as usize),
                    OffsetTarget::OutOfBounds => {
                        let value = fallback.as_ref().unwrap().get_scalar(missed);
                        missed += 1;
                        value
                    }
                    OffsetTarget::Null => ScalarValue::Null(w.expr.get_type()),
                };
                out.scalar(v)?;
            }
        }
    } else {
        for (i, &r) in rows.iter().enumerate() {
            let row = match target(i, r as usize)? {
                OffsetTarget::InBounds(at) => Some(rows[at] as usize),
                _ => None,
            };
            out.gather(source, row);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_range_compares_extreme_keys_without_wrapping() {
        use ScalarValue::*;
        let span = RangeOffset::Exact(u64::MAX.into(), 0);
        for (lo, hi) in [
            (Int64(i64::MIN), Int64(i64::MAX)),
            (UInt64(0), UInt64(u64::MAX)),
        ] {
            assert!(compare_offset(&lo, &hi, span, true).is_eq());
            assert!(compare_offset(&hi, &lo, span, false).is_eq());
        }
        let n = 10i128.pow(38) - 1;
        let lo = Decimal128(-n, 38, 2);
        let hi = Decimal128(n, 38, 2);
        assert!(compare_offset(&lo, &hi, RangeOffset::Exact(n, 2), true).is_lt());
        assert!(compare_offset(&lo, &hi, RangeOffset::Exact(n, 1), true).is_gt());
        for f in [f64::NEG_INFINITY, f64::INFINITY, f64::NAN] {
            assert!(compare_offset(&Float64(f), &Float64(f), span, true).is_eq());
        }
        assert!(
            compare_offset(
                &Float32(-0.0),
                &Float32(0.0),
                RangeOffset::Exact(0, 0),
                false
            )
            .is_eq()
        );
    }

    #[test]
    fn numeric_range_preserves_binary_extremes_and_cancellation() {
        let tiny = f64::from_bits(1);
        assert!(compare_float_difference(tiny, 0.0, 0, 38).is_gt());
        assert!(compare_float_difference(tiny, 0.0, 1, 38).is_lt());
        assert!(compare_float_difference(1.0, tiny, 1, 0).is_lt());
        assert!(compare_float_difference(1.0, -tiny, 1, 0).is_gt());
        assert!(compare_float_difference(f64::MAX, -f64::MAX, u128::MAX, 38).is_gt());
        assert!(compare_float_difference(f64::MAX, f64::MAX, 1, 38).is_lt());
        assert!(compare_float_difference(f64::INFINITY, 0.0, u128::MAX, 0).is_gt());
    }

    #[test]
    fn float_range_offsets_compare_exact_distances() {
        use ScalarValue::*;
        let off = |f| RangeOffset::Float(OrderedF64(f));
        let below_one = 1.0 - f64::EPSILON / 2.0;
        // (2^53 + 2) + 1 rounds to 2^53 + 4, and 1 + (1 - 2^-53) rounds to 2.
        for (lo, hi, f, expected) in [
            (
                Float64(9007199254740994.0),
                Float64(9007199254740996.0),
                1.0,
                Ordering::Greater,
            ),
            (
                Float64(9007199254740994.0),
                Float64(9007199254740996.0),
                2.0,
                Ordering::Equal,
            ),
            (Float64(1.0), Float64(2.0), below_one, Ordering::Greater),
            (Float32(1.0), Float32(2.0), below_one, Ordering::Greater),
            (Float32(1.0), Float32(2.0), 1.0, Ordering::Equal),
            (
                Float64(1e308),
                Float64(f64::INFINITY),
                1e308,
                Ordering::Greater,
            ),
            (Float64(-1e308), Float64(1e308), 1e308, Ordering::Greater),
            (
                Float64(f64::NEG_INFINITY),
                Float64(-1e308),
                1e308,
                Ordering::Greater,
            ),
            (
                Float64(f64::MAX),
                Float64(f64::NAN),
                f64::MAX,
                Ordering::Greater,
            ),
        ] {
            assert_eq!(
                compare_offset(&hi, &lo, off(f), false),
                expected,
                "{lo:?} {hi:?}"
            );
            assert_eq!(compare_offset(&lo, &hi, off(f), true), expected.reverse());
        }
        for f in [f64::NEG_INFINITY, f64::INFINITY, f64::NAN] {
            for subtract in [false, true] {
                assert!(compare_offset(&Float64(f), &Float64(f), off(1e308), subtract).is_eq());
            }
        }
    }

    #[test]
    fn sliding_numeric_acc_checks_output_decimal_precision_and_float_resets() {
        let mut acc = SlidingNumericAcc::default();
        acc.add_scalar(WindowFunc::Sum, ScalarValue::Decimal128(600, 5, 2), 1);
        acc.add_scalar(WindowFunc::Sum, ScalarValue::Decimal128(500, 5, 2), 1);
        assert_eq!(
            acc.finalize_scalar(
                WindowFunc::Sum,
                &DataType::Decimal(5, 2),
                &DataType::Decimal(5, 2),
            )
            .unwrap(),
            ScalarValue::Decimal128(1100, 5, 2)
        );
        // Narrower precision (3, 2) maxes at 999 -> must report overflow.
        assert!(
            acc.finalize_scalar(
                WindowFunc::Sum,
                &DataType::Decimal(5, 2),
                &DataType::Decimal(3, 2),
            )
            .is_err()
        );

        let mut f = SlidingNumericAcc::default();
        f.add_scalar(WindowFunc::Sum, ScalarValue::Float64(1e16), 1);
        f.reset_float();
        f.add_scalar(WindowFunc::Sum, ScalarValue::Float64(1.5), 1);
        assert_eq!(
            f.finalize_scalar(WindowFunc::Sum, &DataType::Float64, &DataType::Float64)
                .unwrap(),
            ScalarValue::Float64(1.5)
        );
    }

    #[test]
    fn float_sum_to_unbounded_following_is_linear_and_exact() {
        use goose_ir::Field;
        use goose_ir::Schema;
        use goose_ir::SortExpr;

        let rows = 200_000usize;
        let input = Schema::new(vec![
            Field::new("o", DataType::Int64, false),
            Field::new("v", DataType::Float64, false),
        ]);
        let mut fields = input.fields.clone();
        fields.push(Field::new("s", DataType::Float64, true));
        let output = Schema::new(fields);
        // Half-integers keep every partial sum exact. The leading NaN must not
        // reach any frame that excludes it, as it would after a subtraction.
        let value = |i: usize| {
            if i == 0 {
                f64::NAN
            } else {
                (i % 7) as f64 * 0.5
            }
        };
        let schema = Arc::new(input.clone());
        let batches: Vec<_> = (0..rows)
            .step_by(4096)
            .map(|start| {
                let end = (start + 4096).min(rows);
                RowVector::new(
                    schema.clone(),
                    vec![
                        Arc::new(Vector::Flat(FlatVector::Int64 {
                            values: (start as i64..end as i64).collect::<Vec<_>>().into(),
                            nulls: None,
                        })),
                        Arc::new(Vector::Flat(FlatVector::Float64 {
                            values: (start..end).map(value).collect::<Vec<_>>().into(),
                            nulls: None,
                        })),
                    ],
                )
                .unwrap()
            })
            .collect();
        let exprs = [WindowExpr {
            func: WindowFunc::Sum,
            args: vec![goose_ir::col("v")],
            partition_by: vec![],
            order_by: vec![SortExpr::new(goose_ir::col("o"), true, false)],
            frame: Some(goose_ir::WindowFrame {
                units: WindowFrameUnits::Rows,
                start: Bound::CurrentRow,
                end: Bound::UnboundedFollowing,
            }),
            filter: None,
            output_name: "s".into(),
            data_type: DataType::Float64,
        }];
        let config = crate::config::ExecutionConfig::default().with_num_drivers(2);
        let started = fastant::Instant::now();
        let out = super::super::execute_batches(&batches, &input, &exprs, None, &output, &config)
            .unwrap();
        // Restarting the fold at every row would take 2 * 10^10 additions.
        let elapsed = started.elapsed();
        assert!(elapsed.as_secs() < 20, "took {elapsed:?}");
        let mut suffix = vec![0.0; rows + 1];
        for i in (1..rows).rev() {
            suffix[i] = suffix[i + 1] + value(i);
        }
        let mut checked = 0;
        for batch in &out {
            for row in batch.active_indices() {
                let (ScalarValue::Int64(o), ScalarValue::Float64(s)) = (
                    batch.column(0).get_scalar(row),
                    batch.column(2).get_scalar(row),
                ) else {
                    panic!("unexpected window output")
                };
                if o == 0 {
                    assert!(s.is_nan());
                } else {
                    assert_eq!(s, suffix[o as usize], "row {o}");
                }
                checked += 1;
            }
        }
        assert_eq!(checked, rows);
    }

    #[test]
    fn resolve_offset_target_validates_bounds_nulls_and_negative_offsets() {
        assert!(matches!(
            resolve_offset_target(WindowFunc::Lag, None, 2, 5).unwrap(),
            OffsetTarget::InBounds(1)
        ));
        assert!(matches!(
            resolve_offset_target(WindowFunc::Lag, Some(ScalarValue::Int64(3)), 2, 5).unwrap(),
            OffsetTarget::OutOfBounds
        ));
        assert!(matches!(
            resolve_offset_target(WindowFunc::Lead, Some(ScalarValue::Int64(2)), 2, 5).unwrap(),
            OffsetTarget::InBounds(4)
        ));
        assert!(matches!(
            resolve_offset_target(
                WindowFunc::Lead,
                Some(ScalarValue::Null(DataType::Int64)),
                2,
                5
            )
            .unwrap(),
            OffsetTarget::Null
        ));
        assert!(
            resolve_offset_target(WindowFunc::Lag, Some(ScalarValue::Int64(-1)), 2, 5).is_err()
        );
    }

    #[test]
    fn resolve_offset_target_accepts_every_integer_width() {
        let cases = [
            (ScalarValue::Int8(2), Some(0)),
            (ScalarValue::Int16(1), Some(1)),
            (ScalarValue::Int32(0), Some(2)),
            (ScalarValue::UInt8(2), Some(0)),
            (ScalarValue::UInt16(3), None),
            (ScalarValue::UInt32(1), Some(1)),
            (ScalarValue::UInt64(u64::MAX), None),
            (ScalarValue::Int64(i64::MAX), None),
        ];
        for (offset, lag) in cases {
            let got = resolve_offset_target(WindowFunc::Lag, Some(offset.clone()), 2, 5).unwrap();
            match (got, lag) {
                (OffsetTarget::InBounds(at), Some(want)) => assert_eq!(at, want, "{offset:?}"),
                (OffsetTarget::OutOfBounds, None) => {}
                _ => panic!("unexpected LAG target for {offset:?}"),
            }
            // LEAD saturates rather than overflowing the row index.
            let lead = resolve_offset_target(WindowFunc::Lead, Some(offset), usize::MAX - 1, 5);
            assert!(matches!(lead.unwrap(), OffsetTarget::OutOfBounds));
        }
        for negative in [
            ScalarValue::Int8(-1),
            ScalarValue::Int16(i16::MIN),
            ScalarValue::Int32(-3),
            ScalarValue::Int64(i64::MIN),
        ] {
            let error = resolve_offset_target(WindowFunc::Lead, Some(negative), 0, 5).unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
        }
        let error = resolve_offset_target(WindowFunc::Lag, Some(ScalarValue::Float64(1.0)), 0, 5)
            .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::TypeMismatch);
    }
}
