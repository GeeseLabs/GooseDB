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

use goose_function::BinaryOpEntry;
use goose_function::ScalarFuncEntry;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::QueryDeadline;
use goose_vector::StringViewBuilder;
use goose_vector::select_boolean;

use super::dag::Block;
use super::dag::DagNode;
use super::dag::Op;
use super::*;

type Value = Arc<Vector>;
type Mask<'a> = Option<&'a SelectivityVector>;

#[derive(Clone, Copy)]
pub(super) struct Frame<'a> {
    pub(super) batch: &'a RowVector,
    pub(super) slots: Option<&'a [usize]>,
}

impl<'a> Frame<'a> {
    pub(super) fn index(self, slot: usize) -> usize {
        self.slots
            .map_or(slot, |s| s.binary_search(&slot).expect("projected slot"))
    }

    pub(super) fn column(self, slot: usize) -> &'a Value {
        self.batch.column(self.index(slot))
    }
}

fn column(input: &Value, ty: &DataType) -> Value {
    let DataType::Decimal(precision, scale) = *ty else {
        return input.clone();
    };
    match input.as_ref() {
        Vector::Flat(FlatVector::Int64 { values, nulls }) => {
            Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_fn(values.len(), |i| i128::from(values[i])),
                precision,
                scale,
                nulls: nulls.clone(),
            }))
        }
        Vector::Constant(c) => match c.value {
            ScalarValue::Int64(v) => Arc::new(Vector::new_constant(
                ScalarValue::Decimal128(i128::from(v), precision, scale),
                c.len,
            )),
            ScalarValue::Null(DataType::Int64) => Arc::new(Vector::new_null(ty.clone(), c.len)),
            _ => input.clone(),
        },
        Vector::Dictionary(d) if d.values.data_type() == DataType::Int64 => {
            Arc::new(Vector::Dictionary(DictionaryVector {
                indices: d.indices.clone(),
                values: column(&d.values, ty),
                nulls: d.nulls.clone(),
            }))
        }
        _ => input.clone(),
    }
}

fn binary(
    entry: &BinaryOpEntry,
    l: &Vector,
    r: &Vector,
    active: Mask<'_>,
    ty: &DataType,
) -> exn::Result<Vector, ExecError> {
    (entry.eval)(entry.op, l, r, active, ty).map_err(ExecError::from_function)
}

fn scalar(
    entry: &ScalarFuncEntry,
    args: &[Value],
    active: Mask<'_>,
    ty: &DataType,
    n: usize,
) -> exn::Result<Vector, ExecError> {
    let refs: Vec<_> = args.iter().map(Arc::as_ref).collect();
    let out = (entry.eval)(&refs, active, ty, n).map_err(ExecError::from_function)?;
    if matches!(&out, Vector::Constant(c) if !c.value.is_null()) {
        return out
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(ExecError::from_vector);
    }
    Ok(out)
}

struct Slot {
    remaining: u32,
    value: Option<Value>,
}

impl Slot {
    fn consume(&mut self) -> Value {
        self.remaining -= 1;
        if self.remaining == 0 {
            self.value.take().unwrap()
        } else {
            self.value.as_ref().unwrap().clone()
        }
    }
}

impl DagBlock {
    pub(super) fn eval(
        &self,
        batch: &RowVector,
        active: Mask<'_>,
    ) -> exn::Result<Vec<Value>, ExecError> {
        self.run(Frame { batch, slots: None }, active)
    }

    pub(super) fn one(&self, batch: &RowVector, active: Mask<'_>) -> exn::Result<Value, ExecError> {
        self.value(Frame { batch, slots: None }, active)
    }

    pub(super) fn value(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
    ) -> exn::Result<Value, ExecError> {
        Ok(self
            .run(frame, active)?
            .pop()
            .expect("single expression block"))
    }

    #[stacksafe::stacksafe]
    pub(super) fn run(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
    ) -> exn::Result<Vec<Value>, ExecError> {
        let mut slots: Vec<Slot> = Vec::with_capacity(self.nodes.len());
        let mut args = Vec::new();
        for node in &self.nodes {
            args.extend(node.inputs.iter().map(|&id| slots[id].consume()));
            let value = node.eval(frame, active, &mut args)?;
            args.clear();
            slots.push(Slot {
                remaining: node.uses,
                value: Some(value),
            });
        }
        Ok(self.outputs.iter().map(|&id| slots[id].consume()).collect())
    }

    pub(super) fn on_rows(&self, frame: Frame<'_>, rows: &[u32]) -> exn::Result<Value, ExecError> {
        if rows.len() == frame.batch.num_rows {
            return self.value(frame, None);
        }
        let indices: Vec<_> = self.used_slots.iter().map(|&i| frame.index(i)).collect();
        let batch = RowVector::new_with_rows(
            Arc::new(
                frame
                    .batch
                    .schema
                    .project(&indices)
                    .map_err(ExecError::from)?,
            ),
            indices
                .iter()
                .map(|&i| Arc::new(frame.batch.column(i).take(rows)))
                .collect(),
            rows.len(),
        )
        .map_err(ExecError::from_vector)?;
        self.value(
            Frame {
                batch: &batch,
                slots: Some(&self.used_slots),
            },
            None,
        )
    }

    fn try_eval(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
        ty: &DataType,
    ) -> exn::Result<Value, ExecError> {
        let n = frame.batch.num_rows;
        if n == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
            return Ok(Arc::new(Vector::new_null(ty.clone(), n)));
        }
        match self.value(frame, active) {
            Err(err) if err.code.is_try_recoverable() => {}
            other => return other,
        }
        let rows = active.unwrap_or(&SelectivityVector::all(n)).to_indices();
        let mut out = vec![ScalarValue::Null(ty.clone()); n];
        self.recover(
            frame,
            &rows,
            &mut out,
            QueryDeadline::current(),
            rows.len() == n,
        )?;
        Vector::from_scalars(ty, &out)
            .map(Arc::new)
            .map_err(ExecError::from_vector)
    }

    fn recover(
        &self,
        frame: Frame<'_>,
        rows: &[u32],
        out: &mut [ScalarValue],
        deadline: QueryDeadline,
        known_failed: bool,
    ) -> exn::Result<(), ExecError> {
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(ExecError::cancelled("Query deadline exceeded"));
        }
        if !known_failed {
            match self.on_rows(frame, rows) {
                Ok(values) => {
                    for (i, &row) in rows.iter().enumerate() {
                        out[row as usize] = values.get_scalar(i);
                    }
                    return Ok(());
                }
                Err(err) if err.code.is_try_recoverable() => {}
                Err(err) => return Err(err),
            }
        }
        if rows.len() > 1 {
            let (left, right) = rows.split_at(rows.len() / 2);
            self.recover(frame, left, out, deadline, false)?;
            self.recover(frame, right, out, deadline, false)?;
        }
        Ok(())
    }
}

impl DagNode {
    fn eval(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
        args: &mut Vec<Value>,
    ) -> exn::Result<Value, ExecError> {
        let n = frame.batch.num_rows;
        let ty = &self.output_type;
        let bitmap = active.and_then(SelectivityVector::bitmap);
        let result = match self.op.as_ref() {
            Op::Column(i) => return Ok(column(frame.column(*i), ty)),
            Op::Literal(v) => Vector::new_constant(v.clone(), n),
            Op::Cast(try_cast) => {
                let cast = if *try_cast {
                    goose_function::cast::eval_try_cast
                } else {
                    goose_function::cast::eval_cast
                };
                cast(&args[0], active, ty).map_err(ExecError::from_function)?
            }
            Op::Unary(entry) => {
                (entry.eval)(entry.op, &args[0], active, ty).map_err(ExecError::from_function)?
            }
            Op::Binary(entry) => binary(entry, &args[0], &args[1], active, ty)?,
            Op::IsNull(negated) => goose_vector::eval_is_null(&args[0], *negated),
            Op::Between { ge, le, and, not } => {
                let lower = binary(ge, &args[0], &args[1], active, ty)?;
                let upper = binary(le, &args[0], &args[2], active, ty)?;
                let out = binary(and, &lower, &upper, active, ty)?;
                if let Some(entry) = not {
                    (entry.eval)(entry.op, &out, active, ty).map_err(ExecError::from_function)?
                } else {
                    out
                }
            }
            Op::ScalarFn(entry) => scalar(entry, args, active, ty, n)?,
            Op::VariantFieldPath(fields, text) => {
                goose_function::variant::eval_variant_field_path(&args[0], fields, *text, active)
                    .map_err(ExecError::from_function)?
            }
            Op::AdjustedDecimalProduct(a) => {
                let factor = &args[0];
                let input = &args[1];
                if let Some(v) = goose_vector::kernels::try_adjusted_decimal_product_selected(
                    factor,
                    input,
                    &a.literal,
                    (a.inner.op, a.left_constant),
                    &a.inner_type,
                    ty,
                    bitmap,
                ) {
                    return Ok(Arc::new(v));
                }
                let literal = Vector::new_constant(a.literal.clone(), n);
                let (l, r) = if a.left_constant {
                    (&literal, input.as_ref())
                } else {
                    (input.as_ref(), &literal)
                };
                let adjusted = binary(a.inner, l, r, active, &a.inner_type)?;
                let (l, r) = if a.factor_first {
                    (factor.as_ref(), &adjusted)
                } else {
                    (&adjusted, factor.as_ref())
                };
                binary(a.mul, l, r, active, ty)?
            }
            Op::InList(negated) => dynamic_in(args, *negated, active, n),
            Op::LiteralIn(set) => set.eval_vector(&args[0], active),
            Op::ShortPrefixIn(prefix, fallback) => {
                let result = if frame.slots.is_none() {
                    prefix.eval_vector(frame.batch)
                } else {
                    prefix.eval_input(frame.column(prefix.slot))
                };
                let Some(out) = result else {
                    return fallback.value(frame, active);
                };
                out
            }
            Op::CompiledLike(matcher) => matcher
                .eval(&args[0], active)
                .map_err(ExecError::from_function)?,
            Op::CompiledRegex(matcher) => matcher
                .eval(&args[0], active)
                .map_err(ExecError::from_function)?,
            Op::Guard(entry, right) => {
                let settled = select_boolean(&args[0], entry.op == BinaryOp::Or, active)
                    .map_err(ExecError::from_vector)?;
                let remaining = active
                    .unwrap_or(&SelectivityVector::all(n))
                    .difference(&settled);
                if remaining.is_empty_selection() {
                    let nulls = Vector::new_null(DataType::Boolean, n);
                    return binary(entry, &args[0], &nulls, active, ty).map(Arc::new);
                }
                let rhs = right.value(frame, Some(&remaining))?;
                binary(entry, &args[0], &rhs, active, ty)?
            }
            Op::Coalesce(entry, rest) => {
                let mut remaining = active.cloned().unwrap_or_else(|| SelectivityVector::all(n));
                for arg in rest {
                    let Some(valid) = args.last().unwrap().null_bitmap() else {
                        break;
                    };
                    remaining = remaining.difference(&SelectivityVector::from_bitmap(valid));
                    if remaining.is_empty_selection() {
                        break;
                    }
                    args.push(arg.value(frame, Some(&remaining))?);
                }
                scalar(entry, args, active, ty, n)?
            }
            Op::Try(block) => return block.try_eval(frame, active, ty),
            Op::Case {
                operand,
                branches,
                otherwise,
                simple,
            } => {
                if let Some(filter) = simple
                    && let Ok(selected) = filter.eval_frame(frame, active)
                {
                    return simple_case(
                        frame,
                        ty,
                        &branches[0].1,
                        otherwise.as_ref(),
                        active,
                        selected,
                    );
                }
                return case(
                    frame,
                    ty,
                    operand.as_ref(),
                    branches,
                    otherwise.as_ref(),
                    active,
                );
            }
        };
        Ok(Arc::new(result))
    }
}

fn dynamic_in(args: &[Value], negated: bool, active: Mask<'_>, n: usize) -> Vector {
    super::matchers::boolean(n, |r| {
        if active.is_some_and(|a| !a.is_selected(r)) || args[0].is_null(r) {
            return None;
        }
        let value = args[0].get_scalar(r);
        let mut result = Some(negated);
        for arg in &args[1..] {
            let item = arg.get_scalar(r);
            if item.is_null() {
                result = None;
            } else if value.sql_partial_cmp(&item).is_some_and(|o| o.is_eq()) {
                return Some(!negated);
            }
        }
        result
    })
}

fn simple_case(
    frame: Frame<'_>,
    ty: &DataType,
    then: &Block,
    otherwise: Option<&Block>,
    active: Mask<'_>,
    selected: SelectivityVector,
) -> exn::Result<Value, ExecError> {
    let n = frame.batch.num_rows;
    let value = then.value(frame, active)?;
    if selected.is_all_selected() {
        return Ok(value);
    }
    let other = match otherwise {
        Some(b) => b.value(frame, active)?,
        None => Arc::new(Vector::new_null(ty.clone(), n)),
    };
    let mask = active.and_then(SelectivityVector::bitmap);
    if selected.is_empty_selection() {
        return other
            .as_ref()
            .clone()
            .with_active_rows(mask)
            .map(Arc::new)
            .map_err(ExecError::from_vector);
    }
    if other.is_null(0) {
        return value
            .as_ref()
            .clone()
            .with_active_rows(selected.bitmap())
            .map(Arc::new)
            .map_err(ExecError::from_vector);
    }
    let mask = selected.into_bitmap();
    let active = active.and_then(SelectivityVector::bitmap);
    let mut result = value.to_flat();
    let validity = result.nulls().map(|n| n.bitwise_or(&mask.bitwise_not()));
    let validity = goose_vector::bitmap::combine_nulls(validity.as_ref(), active);
    let len = n;
    let other_vector = other;
    let other = other_vector.get_scalar(0);
    macro_rules! select_values {
        ($values:expr, $fallback:expr) => {{
            let mut out = MutableBuffer::with_capacity(len);
            for (r, &v) in $values.as_slice().iter().enumerate() {
                out.push(if mask.is_set(r) { v } else { $fallback });
            }
            *$values = out.freeze();
        }};
    }
    goose_vector::match_primitive_types!(|Kind, Prim|
        match (&mut result, other) {
            #((FlatVector::Kind { values, .. }, ScalarValue::Kind(v)) => select_values!(values, v),)*
            (FlatVector::Decimal128 { values, .. }, ScalarValue::Decimal128(v, ..)) => {
                select_values!(values, v)
            }
            (FlatVector::Boolean { values, .. }, ScalarValue::Boolean(v)) => {
                *values = if v {
                    values.bitwise_or(&mask.bitwise_not())
                } else {
                    values.bitwise_and(&mask)
                };
            }
            (FlatVector::Utf8 { views, buffers, .. }, ScalarValue::Utf8(v)) => {
                let mut out = StringViewBuilder::with_capacity(len);
                for r in 0..len {
                    if validity.as_ref().is_some_and(|n| !n.is_set(r)) {
                        out.append_null();
                    } else {
                        out.append_str(if mask.is_set(r) {
                            views[r].as_str(buffers)
                        } else {
                            &v
                        });
                    }
                }
                return Ok(Arc::new(Vector::Flat(out.finish())));
            }
            (FlatVector::Binary { views, buffers, .. }, ScalarValue::Binary(v)) => {
                let mut out = goose_vector::BinaryViewBuilder::with_capacity(len);
                for r in 0..len {
                    if validity.as_ref().is_some_and(|n| !n.is_set(r)) {
                        out.append_null();
                    } else {
                        out.try_append(if mask.is_set(r) {
                            views[r].0.as_bytes(buffers)
                        } else {
                            &v
                        })
                        .map_err(ExecError::from_vector)?;
                    }
                }
                return Ok(Arc::new(Vector::Flat(out.finish())));
            }
            _ => {
                let order:Vec<_>=(0..len).map(|i|if mask.is_set(i){i as u32}else{len as u32}).collect();
                let joined=Vector::concat(ty,&[&value,&other_vector.slice(0,1)]).map_err(ExecError::from_vector)?;
                return joined.take(&order).with_active_rows(active).map(Arc::new).map_err(ExecError::from_vector);
            }
        }
    );
    Ok(Arc::new(Vector::Flat(result.with_validity(validity))))
}

fn case(
    frame: Frame<'_>,
    target: &DataType,
    operand: Option<&Block>,
    branches: &[(Block, Block)],
    otherwise: Option<&Block>,
    active: Mask<'_>,
) -> exn::Result<Value, ExecError> {
    let n = frame.batch.num_rows;
    let mut remaining = active
        .cloned()
        .map_or_else(|| Bitmap::new_all_set(n), SelectivityVector::into_bitmap);
    let eval = |block: &Block, rows: &[u32]| block.on_rows(frame, rows);
    let indices = |bits: &Bitmap| bits.iter_set_bits().map(|r| r as u32).collect::<Vec<_>>();
    let mut base = match operand {
        Some(e) if remaining.any_set() => Some(eval(e, &indices(&remaining))?),
        _ => None,
    };
    let mut order = vec![u32::MAX; n];
    let mut parts = Vec::new();
    let mut written = 0;
    let mut assign = |value: &Block, rows: &[u32]| -> exn::Result<(), ExecError> {
        if rows.is_empty() {
            return Ok(());
        }
        let v = eval(value, rows)?;
        let v = if v.data_type() == *target {
            v
        } else {
            Arc::new(goose_vector::cast_vector(&v, target).map_err(ExecError::from_vector)?)
        };
        for &r in rows {
            order[r as usize] = written;
            written += 1;
        }
        parts.push(v);
        Ok(())
    };
    for (when, then) in branches {
        if !remaining.any_set() {
            break;
        }
        let pending = indices(&remaining);
        let value = eval(when, &pending)?;
        let mut matched = Vec::new();
        let mut rest = MutableBitmap::new_all_unset(n);
        let mut base_rest = Vec::new();
        let comparison = base
            .as_ref()
            .and_then(|v| {
                goose_vector::eval_cmp_selection_with_active(
                    v,
                    goose_ir::BinaryOp::Eq,
                    &value,
                    None,
                )
                .ok()
            })
            .map(|s| s.into_bitmap());
        let bools = if base.is_none() {
            Some(value.to_flat())
        } else {
            None
        };
        for (i, &row) in pending.iter().enumerate() {
            let yes = match (&comparison, &bools) {
                (Some(mask), _) => mask.is_set(i),
                (_, Some(FlatVector::Boolean { values, nulls, .. })) => {
                    values.is_set(i) && nulls.as_ref().is_none_or(|n| n.is_set(i))
                }
                _ => base.as_ref().is_some_and(|v| {
                    v.get_scalar(i)
                        .sql_partial_cmp(&value.get_scalar(i))
                        .is_some_and(|o| o.is_eq())
                }),
            };
            if !yes {
                rest.set(row as usize);
            }
            if yes {
                matched.push(row);
            } else if base.is_some() {
                base_rest.push(i as u32);
            }
        }
        assign(then, &matched)?;
        remaining = rest.freeze();
        if let Some(v) = &mut base
            && !matched.is_empty()
            && !base_rest.is_empty()
        {
            *v = Arc::new(v.take(&base_rest));
        }
    }
    if let Some(value) = otherwise {
        assign(value, &indices(&remaining))?;
    }
    if parts.is_empty() {
        return Ok(Arc::new(Vector::new_null(target.clone(), n)));
    }
    if parts.len() == 1 && written as usize == n {
        return Ok(parts.pop().unwrap());
    }
    if written as usize != n {
        parts.push(Arc::new(Vector::new_null(target.clone(), 1)));
        for v in &mut order {
            if *v == u32::MAX {
                *v = written;
            }
        }
    }
    let vectors: Vec<_> = parts.iter().map(Arc::as_ref).collect();
    Ok(Arc::new(
        Vector::concat(target, &vectors)
            .map_err(ExecError::from_vector)?
            .take(&order),
    ))
}
