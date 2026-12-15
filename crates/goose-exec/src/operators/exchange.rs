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

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_common::ErrorCode;
use goose_ir::Expr;
use goose_ir::Partitioning;
use goose_ir::ScalarFunc;
use goose_ir::SortExpr;
use goose_types::Schema;
use goose_value::ScalarValue;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_expr;
use crate::expr_eval::eval_filter;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::spill_arbiter::CheckCancelled;

// Admit checked-expression copies, literal keys and lookup tables before
// lowering. The retained program replaces this temporary high-water estimate.
fn matcher_workspace(exprs: &[Expr]) -> usize {
    let mut bytes = 0usize;
    let mut patterns = goose_common::hash::TableSet::default();
    for expr in exprs {
        expr.any_expr(&mut |node| {
            match node {
                Expr::InList { list, .. } => {
                    bytes = bytes
                        .saturating_add(list.len().saturating_mul(3 * size_of::<Expr>() + 128));
                }
                Expr::ScalarFunction { func, args, .. }
                    if matches!(
                        func,
                        ScalarFunc::Like
                            | ScalarFunc::RegexpMatches
                            | ScalarFunc::RegexpReplace
                            | ScalarFunc::RegexpExtract
                    ) =>
                {
                    let [_, Expr::Literal(ScalarValue::Utf8(pattern)), tail @ ..] = args.as_slice()
                    else {
                        return false;
                    };
                    if !tail.iter().all(|arg| matches!(arg, Expr::Literal(_)))
                        || !patterns.insert((*func, &args[1..]))
                    {
                        return false;
                    }
                    let budget = if *func == ScalarFunc::Like {
                        pattern.len().min(256) * 64
                    } else {
                        let index = usize::from(*func != ScalarFunc::RegexpMatches);
                        let flags = match tail.get(index) {
                            Some(Expr::Literal(ScalarValue::Utf8(s))) => s.as_str(),
                            _ => "",
                        };
                        goose_function::CompiledRegexMatcher::compile_budget(*func, pattern, flags)
                    };
                    bytes = bytes.saturating_add(budget);
                }
                Expr::Literal(value) => {
                    let payload = match value {
                        ScalarValue::Utf8(s) => s.len(),
                        ScalarValue::Binary(b) => b.len(),
                        ScalarValue::Variant(v) => v.as_bytes().len(),
                        _ => 0,
                    };
                    bytes = bytes.saturating_add(payload.saturating_mul(4));
                }
                _ => {}
            }
            false
        });
    }
    bytes
}

fn is_passthrough_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Column { .. } | Expr::Literal(_) => true,
        Expr::Alias { expr, .. } => is_passthrough_expr(expr),
        _ => false,
    }
}

/// Publish only admitted programs. A failed admission leaves the cache retryable.
/// The charge lives as long as the shared program, independent of batch scratch.
#[derive(Default)]
struct ProgramCache {
    program: OnceLock<Option<CompiledProgram>>,
    charge: parking_lot::Mutex<(
        Option<MemoryReservation>,
        goose_vector::eval_memory::EvalScratchGuard,
    )>,
}

impl ProgramCache {
    fn set_pool(&mut self, pool: Option<&Arc<MemoryPool>>) {
        self.charge.get_mut().0 = pool
            .filter(|p| p.is_bounded())
            .map(|p| MemoryReservation::new(Some(p.clone()), "CompiledProgram"));
    }

    fn get(
        &self,
        exprs: &[Expr],
        compile: impl FnOnce() -> Option<CompiledProgram>,
    ) -> exn::Result<Option<&CompiledProgram>, ExecError> {
        if self.program.get().is_none() {
            let mut charge = self.charge.lock();
            if self.program.get().is_none() {
                let _scope = charge
                    .0
                    .as_ref()
                    .and_then(MemoryReservation::pool)
                    .and_then(MemoryPool::enter_eval_memory_scope);
                let bounded = goose_vector::eval_memory::is_active();
                let mut resize = |bytes| {
                    if let Some(reservation) = &mut charge.0 {
                        reservation.try_resize(bytes)
                    } else {
                        charge.1.try_resize(bytes).map_err(ExecError::from_vector)
                    }
                };
                if bounded {
                    resize(matcher_workspace(exprs))?;
                }
                let program = compile();
                if bounded {
                    let bytes = program
                        .as_ref()
                        .map_or(0, CompiledProgram::approx_memory_bytes);
                    if let Err(err) = resize(bytes) {
                        resize(0)?;
                        if err.code == ErrorCode::MemoryLimitExceeded
                            && !program.as_ref().is_some_and(CompiledProgram::has_matchers)
                            && exprs.iter().all(is_passthrough_expr)
                        {
                            return Ok(None);
                        }
                        return Err(err);
                    }
                }
                let _ = self.program.set(program);
            }
        }
        Ok(self.program.get().and_then(Option::as_ref))
    }
}

/// Share a DAG only when evaluation order cannot affect which expression fails.
pub(crate) struct CompiledKeys {
    exprs: Vec<Expr>,
    programs: KeyPrograms,
}

impl CompiledKeys {
    pub(crate) fn new(exprs: Vec<Expr>, schema: &Arc<Schema>) -> Self {
        Self {
            programs: KeyPrograms::new(&exprs, schema),
            exprs,
        }
    }

    pub(crate) fn sort(keys: &[SortExpr], schema: &Arc<Schema>) -> Self {
        Self::new(keys.iter().map(|k| k.expr.clone()).collect(), schema)
    }

    pub(crate) fn eval(&self, batch: &RowVector) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        self.programs.eval(&self.exprs, batch)
    }

    pub(crate) fn eval_one(
        &self,
        i: usize,
        batch: &RowVector,
    ) -> exn::Result<Arc<Vector>, ExecError> {
        self.programs.eval_one(i, &self.exprs[i], batch)
    }
}

// Join plans already own the keys. Cache only programs and borrow the original
// expressions for compilation and schema-drift fallback.
pub(crate) struct KeyPrograms {
    schema: Arc<Schema>,
    shareable: bool,
    shared: ProgramCache,
    ordered: Vec<ProgramCache>,
}

impl KeyPrograms {
    pub(crate) fn new(exprs: &[Expr], schema: &Arc<Schema>) -> Self {
        Self {
            ordered: exprs.iter().map(|_| ProgramCache::default()).collect(),
            schema: schema.clone(),
            shareable: exprs.len() > 1
                && exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(schema))),
            shared: ProgramCache::default(),
        }
    }

    pub(crate) fn with_pool(mut self, pool: Option<&Arc<MemoryPool>>) -> Self {
        self.shared.set_pool(pool);
        for value in &mut self.ordered {
            value.set_pool(pool);
        }
        self
    }

    // Incremental consumers never need a multi-output program. Bulk consumers
    // can skip compiling individual keys when the shared program is usable.
    fn shared(&self, exprs: &[Expr]) -> exn::Result<Option<&CompiledProgram>, ExecError> {
        if !self.shareable {
            return Ok(None);
        }
        self.shared.get(exprs, || {
            ExprCompiler::compile_arc(exprs, self.schema.clone(), None)
                .ok()
                .filter(CompiledProgram::is_infallible)
        })
    }

    pub(crate) fn eval(
        &self,
        exprs: &[Expr],
        batch: &RowVector,
    ) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        if let Some(result) = self.shared(exprs)?.and_then(|p| p.try_eval_trusted(batch)) {
            return result;
        }
        exprs
            .iter()
            .enumerate()
            .map(|(i, e)| self.eval_one(i, e, batch))
            .collect()
    }

    /// Build concatenates batches one key at a time. Only transpose this loop
    /// when every input satisfies the shared program's infallibility proof.
    pub(crate) fn shared_for_batches(
        &self,
        exprs: &[Expr],
        batches: &[RowVector],
    ) -> exn::Result<Option<&CompiledProgram>, ExecError> {
        Ok(self
            .shared(exprs)?
            .filter(|p| batches.iter().all(|b| p.matches_batch_schema(b))))
    }

    fn single(&self, i: usize, expr: &Expr) -> exn::Result<Option<&CompiledProgram>, ExecError> {
        let exprs = std::slice::from_ref(expr);
        self.ordered[i].get(exprs, || {
            ExprCompiler::compile_arc(exprs, self.schema.clone(), None).ok()
        })
    }

    /// A later matcher must wait until earlier fallible keys have been
    /// evaluated across the entire buffered build, not just its first batch.
    pub(crate) fn prepare(&self, exprs: &[Expr]) -> exn::Result<(), ExecError> {
        if self.shared(exprs)?.is_none() {
            for (i, expr) in exprs.iter().enumerate() {
                self.single(i, expr)?;
                if !goose_function::expr_is_infallible(expr, Some(&self.schema)) {
                    break;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn eval_one(
        &self,
        i: usize,
        expr: &Expr,
        batch: &RowVector,
    ) -> exn::Result<Arc<Vector>, ExecError> {
        self.single(i, expr)?
            .and_then(|p| p.try_eval_one_trusted(batch, batch.selection.as_ref()))
            .unwrap_or_else(|| eval_expr(expr, batch))
    }
}

#[derive(Default)]
pub(crate) struct PreparedValue(ProgramCache);

impl PreparedValue {
    pub(crate) fn new(pool: Option<&Arc<MemoryPool>>) -> Self {
        let mut prepared = Self::default();
        prepared.0.set_pool(pool);
        prepared
    }

    #[cfg(test)]
    pub(crate) fn compiled(&self) -> Option<&CompiledProgram> {
        self.0.program.get().and_then(Option::as_ref)
    }

    pub(crate) fn eval(
        &self,
        expr: &Expr,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Arc<Vector>, ExecError> {
        self.eval_inner(expr, batch, active, false)
    }

    pub(crate) fn eval_preserving_dictionaries(
        &self,
        expr: &Expr,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Arc<Vector>, ExecError> {
        self.eval_inner(expr, batch, active, true)
    }

    fn eval_inner(
        &self,
        expr: &Expr,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
        preserve_dictionaries: bool,
    ) -> exn::Result<Arc<Vector>, ExecError> {
        self.0
            .get(std::slice::from_ref(expr), || {
                ExprCompiler::compile_arc(std::slice::from_ref(expr), batch.schema.clone(), None)
                    .ok()
            })?
            .and_then(|p| {
                if preserve_dictionaries {
                    p.try_eval_one_preserving_dictionaries(batch, active)
                } else {
                    p.try_eval_one_trusted(batch, active)
                }
            })
            .unwrap_or_else(|| crate::expr_eval::eval_expr_with_active(expr, batch, active))
    }
}

#[derive(Default)]
pub(crate) struct PreparedFilter(ProgramCache);

impl PreparedFilter {
    pub(crate) fn new(pool: Option<&Arc<MemoryPool>>) -> Self {
        let mut prepared = Self::default();
        prepared.0.set_pool(pool);
        prepared
    }

    pub(crate) fn eval(
        &self,
        expr: &Expr,
        batch: &RowVector,
    ) -> exn::Result<SelectivityVector, ExecError> {
        self.0
            .get(std::slice::from_ref(expr), || {
                let program =
                    ExprCompiler::compile_filter_arc(expr, batch.schema.clone(), None).ok()?;
                // The interpreter evaluates aliased logical operators as values.
                // A NULL left operand of AND can still require the right operand.
                if !program.is_infallible()
                    && expr.any_expr(&mut |n| matches!(n, Expr::Alias { .. }))
                {
                    return None;
                }
                Some(program)
            })?
            .and_then(|p| p.try_eval_filter_trusted(batch, batch.selection.as_ref()))
            .unwrap_or_else(|| eval_filter(expr, batch))
    }
}

/// Shared by all writers of one exchange. The partitioning owns the expressions.
pub(crate) struct CompiledPartitioning<'a> {
    partitioning: &'a Partitioning,
    pool: Option<Arc<MemoryPool>>,
    keys: Vec<PreparedValue>,
}

impl<'a> CompiledPartitioning<'a> {
    pub(crate) fn new(partitioning: &'a Partitioning) -> Self {
        Self {
            partitioning,
            pool: None,
            keys: match partitioning {
                Partitioning::Hash(exprs, _) => {
                    exprs.iter().map(|_| PreparedValue::default()).collect()
                }
                _ => Vec::new(),
            },
        }
    }

    pub(crate) fn with_pool(mut self, pool: Option<&Arc<MemoryPool>>) -> Self {
        self.pool = pool.cloned();
        for key in &mut self.keys {
            key.0.set_pool(pool);
        }
        self
    }

    pub(crate) fn partition_batch_compiled(
        &self,
        batch: RowVector,
        n: usize,
        rr: &AtomicUsize,
        check: CheckCancelled<'_>,
    ) -> exn::Result<Vec<(usize, RowVector)>, ExecError> {
        let mut out = Vec::new();
        self.scatter_batch_compiled(batch, n, rr, 0, check, |bucket, rows| {
            out.push((bucket, rows));
            Ok(())
        })?;
        Ok(out)
    }

    pub(crate) fn scatter_batch_compiled(
        &self,
        batch: RowVector,
        n: usize,
        rr: &AtomicUsize,
        prepaid: usize,
        check: CheckCancelled<'_>,
        emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        scatter(
            batch,
            self.partitioning,
            Some((self, prepaid)),
            n,
            rr,
            check,
            emit,
        )
    }
}

/// Scatters a `RowVector` into `num_partitions` buckets according to `Partitioning`
/// using vectorized column hashing + `RowVector::take`.
pub fn partition_batch(
    batch: RowVector,
    partitioning: &Partitioning,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
) -> exn::Result<Vec<(usize, RowVector)>, ExecError> {
    let mut out = Vec::new();
    scatter_batch(
        batch,
        partitioning,
        num_partitions,
        rr_counter,
        |bucket, rows| {
            out.push((bucket, rows));
            Ok(())
        },
    )?;
    Ok(out)
}

/// Supply each shard to its consumer before gathering the next one.
pub(crate) fn scatter_batch(
    batch: RowVector,
    partitioning: &Partitioning,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
    emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    scatter(
        batch,
        partitioning,
        None,
        num_partitions,
        rr_counter,
        &|| Ok(()),
        emit,
    )
}

fn scatter(
    batch: RowVector,
    partitioning: &Partitioning,
    compiled: Option<(&CompiledPartitioning<'_>, usize)>,
    num_partitions: usize,
    rr_counter: &AtomicUsize,
    check: CheckCancelled<'_>,
    mut emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    if batch.active_rows() == 0 {
        return Ok(());
    }
    let exprs = match partitioning {
        Partitioning::Single => return emit(0, batch.into_compact()),
        Partitioning::RoundRobin(n) => {
            let target =
                rr_counter.fetch_add(1, Ordering::Relaxed) % (*n).min(num_partitions).max(1);
            return emit(target, batch.into_compact());
        }
        Partitioning::Broadcast => {
            let batch = batch.into_compact();
            for bucket in 0..num_partitions {
                emit(bucket, batch.clone())?;
            }
            return Ok(());
        }
        Partitioning::Hash(exprs, _) if num_partitions <= 1 || exprs.is_empty() => {
            return emit(0, batch.into_compact());
        }
        Partitioning::Hash(exprs, _) => exprs,
    };
    let prepaid = compiled.map_or(0, |(_, bytes)| bytes);
    let compiled = compiled.map(|(program, _)| program);
    let pool = compiled
        .and_then(|c| c.pool.as_ref())
        .filter(|p| p.is_bounded());
    let rows = batch.active_rows();
    let sparse = rows != batch.num_rows;
    let selection = rows.saturating_mul(size_of::<u32>());
    let indices = |input: &RowVector| {
        let mut indices = Vec::with_capacity(rows);
        indices.extend(input.active_indices().map(|row| row as u32));
        indices
    };
    // Keep the compact input charged while either scatter path uses it.
    let mut compact = MemoryReservation::new(pool.cloned(), "Exchange selected input");
    let mut dense = None;
    let mut prepare = || -> exn::Result<_, ExecError> {
        if sparse && exprs.iter().any(|e| !matches!(e, Expr::Column { .. })) {
            let mut charge = MemoryReservation::new(pool.cloned(), "Exchange selection");
            if pool.is_some() {
                charge.try_grow(selection.saturating_sub(prepaid))?;
            }
            let indices = indices(&batch);
            dense = Some(
                if let Some(pool) = pool
                    && prepaid == 0
                {
                    let scope = pool.enter_eval_memory_scope();
                    let columns = (0..batch.columns.len()).collect::<Vec<_>>();
                    let dense = batch
                        .gather_selected(&columns, &indices)
                        .map_err(ExecError::from_vector)?;
                    compact.absorb_eval_scope(scope, goose_vector::eval_memory::held_bytes())?;
                    dense
                } else {
                    batch.take(&indices)
                },
            );
        }
        let batch = dense.as_ref().unwrap_or(&batch);
        let sparse = rows != batch.num_rows;
        let mut workspace = MemoryReservation::new(pool.cloned(), "Exchange scatter");
        if pool.is_some() {
            let needed = rows
                .saturating_mul(size_of::<u64>() + size_of::<u32>())
                .saturating_add(num_partitions.saturating_mul(size_of::<u32>()))
                .saturating_add(if sparse { selection } else { 0 });
            workspace.try_grow(needed.saturating_sub(prepaid))?;
        }
        let selected = sparse.then(|| indices(batch));
        let mut hashes = vec![0u64; batch.active_rows()];
        for (idx, expr) in exprs.iter().enumerate() {
            let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
            let column = match compiled {
                Some(c) => c.keys[idx].eval(expr, batch, batch.selection.as_ref())?,
                None => eval_expr(expr, batch)?,
            };
            let gathered;
            let column = if let Some(rows) = &selected {
                gathered = if pool.is_some() && prepaid == 0 {
                    column
                        .gather_with_indices(rows, &mut None)
                        .map_err(ExecError::from_vector)?
                } else {
                    column.take_shared(rows)
                };
                &gathered
            } else {
                column.as_ref()
            };
            goose_vector::hash_key_column(column, &mut hashes, idx, exprs.len());
        }
        Ok((workspace, selected, hashes))
    };
    let (mut workspace, selected, hashes) = match (prepare(), pool, compiled) {
        (Err(err), Some(pool), Some(compiled)) if err.code == ErrorCode::MemoryLimitExceeded => {
            // Sparse computed keys may fit only on the compact input. For
            // nearly dense selections the gather itself can crowd out keys.
            let bounded =
                |input: &RowVector| prepare_bounded(input, compiled, pool, prepaid, check);
            let plan = match bounded(dense.as_ref().unwrap_or(&batch)) {
                Err(err) if dense.is_some() && err.code == ErrorCode::MemoryLimitExceeded => {
                    drop((dense.take(), compact));
                    bounded(&batch)?
                }
                result => result?,
            };
            let input = dense.as_ref().unwrap_or(&batch);
            return scatter_bounded(input, plan, num_partitions, check, emit);
        }
        (result, _, _) => result?,
    };
    let batch = dense.unwrap_or(batch);
    let n = num_partitions;
    let mask = n.is_power_of_two().then_some(n - 1);
    let bucket_of = |h: u64| match mask {
        Some(m) => h as usize & m,
        None => h as usize % n,
    };
    let mut ends = vec![0u32; n];
    for &h in &hashes {
        ends[bucket_of(h)] += 1;
    }
    let first = bucket_of(hashes[0]);
    if ends[first] as usize == hashes.len() {
        let shard = match selected {
            Some(indices) => batch.take(&indices),
            None => batch.into_compact(),
        };
        drop((hashes, ends, workspace));
        return emit(first, shard);
    }
    let mut start = 0;
    for count in &mut ends {
        let end = start + *count;
        *count = start;
        start = end;
    }
    let mut permutation = vec![0u32; hashes.len()];
    for (row, h) in hashes.into_iter().enumerate() {
        let end = &mut ends[bucket_of(h)];
        permutation[*end as usize] = selected.as_ref().map_or(row as u32, |indices| indices[row]);
        *end += 1;
    }
    drop(selected);
    // The sink can now reuse the hash and selection workspace.
    if pool.is_some() {
        let live = rows.saturating_add(n).saturating_mul(size_of::<u32>());
        workspace.shrink(
            workspace
                .bytes()
                .saturating_sub(live.saturating_sub(prepaid)),
        );
    }
    let mut start = 0;
    for (bucket, end) in ends.into_iter().enumerate() {
        let end = end as usize;
        if start < end {
            emit(bucket, batch.take_shared(&permutation[start..end]))?;
        }
        start = end;
    }
    Ok(())
}

struct BoundedScatter {
    keys: Vec<Arc<Vector>>,
    gather_capacity: Option<usize>,
    _charge: MemoryReservation,
}

// Evaluate every key in expression order and admit the gather list before
// publication. Only this phase can be retried on a different representation.
fn prepare_bounded(
    batch: &RowVector,
    compiled: &CompiledPartitioning<'_>,
    pool: &Arc<MemoryPool>,
    prepaid: usize,
    check: CheckCancelled<'_>,
) -> exn::Result<BoundedScatter, ExecError> {
    let Partitioning::Hash(exprs, _) = compiled.partitioning else {
        unreachable!("only hash partitioning needs bounded scatter");
    };
    check()?;
    let mut charge = MemoryReservation::new(Some(pool.clone()), "Exchange scatter");
    let scope = pool.enter_eval_memory_scope();
    let keys = exprs
        .iter()
        .enumerate()
        .map(|(i, expr)| compiled.keys[i].eval(expr, batch, batch.selection.as_ref()))
        .collect::<exn::Result<Vec<_>, _>>()?;
    charge.absorb_eval_scope(scope, goose_vector::eval_memory::held_bytes())?;
    let gather_capacity = if batch.active_rows() == batch.num_rows
        && keys
            .iter()
            .all(|v| matches!(v.as_ref(), Vector::Constant(_)))
    {
        None
    } else {
        let capacity = ((pool.available_bytes() / 2).saturating_add(prepaid) / size_of::<u32>())
            .clamp(1, batch.active_rows());
        charge.try_grow((capacity * size_of::<u32>()).saturating_sub(prepaid))?;
        Some(capacity)
    };
    Ok(BoundedScatter {
        keys,
        gather_capacity,
        _charge: charge,
    })
}

// Visiting buckets in order keeps local concatenation and each shuffle
// stream stable across chunk sizes. Every sink error is terminal.
fn scatter_bounded(
    batch: &RowVector,
    plan: BoundedScatter,
    partitions: usize,
    check: CheckCancelled<'_>,
    mut emit: impl FnMut(usize, RowVector) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let bucket_of = |row| goose_vector::hash_key_row(&plan.keys, row) as usize % partitions;
    let Some(capacity) = plan.gather_capacity else {
        return emit(bucket_of(0), batch.clone().into_compact());
    };
    let mut indices = Vec::with_capacity(capacity);
    for bucket in 0..partitions {
        check()?;
        for (offset, row) in batch.active_indices().enumerate() {
            if offset != 0 && offset.is_multiple_of(1024) {
                check()?;
            }
            if bucket_of(row) == bucket {
                indices.push(row as u32);
                if indices.len() == capacity {
                    emit(bucket, batch.take_shared(&indices))?;
                    indices.clear();
                }
            }
        }
        if !indices.is_empty() {
            emit(bucket, batch.take_shared(&indices))?;
            indices.clear();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use goose_ir::col;
    use goose_types::DataType;
    use goose_types::Field;
    use goose_types::Schema;
    use goose_value::ScalarValue;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    #[test]
    fn borrowed_keys_admit_literals_in_evaluation_order() {
        use goose_common::ErrorCode;
        use goose_ir::BinaryOp;
        use goose_ir::ScalarFunc;
        use goose_ir::lit;

        let pool = super::MemoryPool::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Arc::new(Vector::new_constant(ScalarValue::Int64(0), 1)),
                Arc::new(Vector::new_constant(ScalarValue::Utf8("a".into()), 1)),
            ],
        )
        .unwrap();
        let keys = [
            goose_ir::binary(lit(1_i64), BinaryOp::IntDiv, col("d")),
            goose_ir::scalar_fn(ScalarFunc::RegexpMatches, vec![col("s"), lit("[ab]{10}")]),
        ];
        let programs = super::KeyPrograms::new(&keys, &schema).with_pool(Some(&pool));
        assert_eq!(
            programs.eval(&keys, &batch).unwrap_err().code,
            ErrorCode::DivisionByZero
        );
        assert!(programs.shared.program.get().is_none());
        drop(programs);
        let literal = lit("x".repeat(2 << 20));
        let key = goose_ir::Expr::InList {
            expr: Box::new(col("s")),
            list: (0..32)
                .map(|i| lit(format!("{i}{}", "x".repeat(65536))))
                .collect(),
            negated: false,
        };
        for expr in [&literal, &key] {
            let keys = std::slice::from_ref(expr);
            let programs = super::KeyPrograms::new(keys, &schema).with_pool(Some(&pool));
            assert_eq!(
                programs.eval(keys, &batch).unwrap_err().code,
                ErrorCode::MemoryLimitExceeded
            );
            assert_eq!(pool.reserved_bytes(), 0);
        }
        let _scope = pool.enter_eval_memory_scope();
        assert_eq!(
            super::eval_expr(&literal, &batch).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
    }

    #[test]
    fn bounded_exchange_routes_large_broadcast_and_preserves_bucket_order() {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let by = goose_ir::Partitioning::Hash(vec![col("k")], 4);
        let pool = super::MemoryPool::new(1 << 20);
        let compiled = super::CompiledPartitioning::new(&by).with_pool(Some(&pool));
        let rr = Default::default();
        let batch = RowVector::new(
            schema.clone(),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Int64(42),
                1_000_000,
            ))],
        )
        .unwrap();
        let out = compiled
            .partition_batch_compiled(batch, 4, &rr, &|| Ok(()))
            .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].1.num_rows, 1_000_000);

        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_fn(100_000, |i| i as i64),
                nulls: None,
            }))],
        )
        .unwrap();
        let expected = super::partition_batch(batch.clone(), &by, 4, &rr).unwrap();
        let actual = compiled
            .partition_batch_compiled(batch, 4, &rr, &|| Ok(()))
            .unwrap();
        assert_eq!(actual, expected);
        drop(compiled);
        assert!(pool.peak_bytes() >= 100_000 * size_of::<u32>());
        assert!(pool.peak_bytes() <= 1 << 20);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    fn consecutive_ints(rows: usize) -> RowVector {
        RowVector::new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
            vec![Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_fn(rows, |i| i as i64),
                nulls: None,
            }))],
        )
        .unwrap()
    }

    #[test]
    fn bounded_exchange_retries_key_admission_before_publication() {
        check_key_admission(consecutive_ints(100_000));
    }

    #[test]
    fn bounded_exchange_retires_dense_gather_before_sparse_retry() {
        let mut selected = goose_vector::MutableBitmap::new_all_set(100_001);
        selected.unset(50_000);
        check_key_admission(consecutive_ints(100_001).with_selection(
            goose_vector::SelectivityVector::from_bitmap(selected.freeze()),
        ));
    }

    fn highly_selective_input() -> RowVector {
        let mut selected = goose_vector::MutableBitmap::new_all_unset(1_000_000);
        for row in (0..1_000_000).step_by(25) {
            selected.set(row);
        }
        consecutive_ints(1_000_000).with_selection(goose_vector::SelectivityVector::from_bitmap(
            selected.freeze(),
        ))
    }

    #[test]
    fn bounded_exchange_keeps_compact_input_for_highly_selective_keys() {
        check_key_admission(highly_selective_input());
    }

    fn computed_partitioning() -> goose_ir::Partitioning {
        goose_ir::Partitioning::Hash(
            vec![goose_ir::binary(
                col("k"),
                goose_ir::BinaryOp::Add,
                goose_ir::lit(1_i64),
            )],
            4,
        )
    }

    fn check_key_admission(input: RowVector) {
        let by = computed_partitioning();
        let rr = Default::default();
        let expected = super::partition_batch(input.clone(), &by, 4, &rr).unwrap();
        for limit in [1 << 20, 1536 << 10] {
            let pool = super::MemoryPool::new(limit);
            let compiled = super::CompiledPartitioning::new(&by).with_pool(Some(&pool));
            let actual = compiled
                .partition_batch_compiled(input.clone(), 4, &rr, &|| Ok(()))
                .unwrap();
            // Gather capacity can split a bucket, without moving any rows.
            let mut offset = 0;
            for (bucket, rows) in &expected {
                let mut start = 0;
                while let Some((id, part)) = actual.get(offset)
                    && id == bucket
                {
                    assert_eq!(part, &rows.slice(start, part.num_rows));
                    start += part.num_rows;
                    offset += 1;
                }
                assert_eq!(start, rows.num_rows);
            }
            assert_eq!(offset, actual.len());
            drop(compiled);
            assert!(pool.peak_bytes() <= limit);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }

    #[test]
    fn exchange_never_retries_a_sink_memory_error() {
        let by = computed_partitioning();
        for input in [consecutive_ints(128), highly_selective_input()] {
            let pool = super::MemoryPool::new(1 << 20);
            let compiled = super::CompiledPartitioning::new(&by).with_pool(Some(&pool));
            let mut calls = 0;
            let err = compiled
                .scatter_batch_compiled(input, 4, &Default::default(), 0, &|| Ok(()), |_, _| {
                    calls += 1;
                    exn::bail!(super::ExecError::memory_limit_exceeded(
                        "sink refused shard"
                    ))
                })
                .unwrap_err();
            assert_eq!(err.code, goose_common::ErrorCode::MemoryLimitExceeded);
            assert_eq!(calls, 1);
            assert_eq!(err.message, "sink refused shard");
            drop(compiled);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }

    #[test]
    fn bounded_exchange_checks_cancellation_inside_first_bucket() {
        let by = goose_ir::Partitioning::Hash(vec![col("k")], 256);
        let pool = super::MemoryPool::new(512 << 10);
        let compiled = super::CompiledPartitioning::new(&by).with_pool(Some(&pool));
        let checks = std::cell::Cell::new(0);
        let check = || {
            checks.set(checks.get() + 1);
            if checks.get() == 5 {
                exn::bail!(super::ExecError::cancelled("stop scatter"));
            }
            Ok(())
        };
        let err = compiled
            .scatter_batch_compiled(
                consecutive_ints(64_000),
                256,
                &Default::default(),
                0,
                &check,
                |_, _| panic!("cancel before finishing the first bucket"),
            )
            .unwrap_err();
        assert_eq!(err.code, goose_common::ErrorCode::Cancelled);
        assert_eq!(checks.get(), 5);
        drop(compiled);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn bounded_exchange_admits_compilation_and_execution() {
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, &vec![ScalarValue::Utf8("ab".into()); 128])
                    .unwrap(),
            )],
        )
        .unwrap();
        let key = goose_ir::scalar_fn(
            goose_ir::ScalarFunc::Repeat,
            vec![col("s"), goose_ir::lit(65536_i64)],
        );
        let pool = super::MemoryPool::new(1 << 20);
        let by = goose_ir::Partitioning::Hash(vec![key], 4);
        let compiled = super::CompiledPartitioning::new(&by).with_pool(Some(&pool));
        let err = compiled
            .partition_batch_compiled(batch, 4, &Default::default(), &|| Ok(()))
            .unwrap_err();
        assert_eq!(err.code, goose_common::ErrorCode::MemoryLimitExceeded);
        drop(compiled);
        assert_eq!(pool.reserved_bytes(), 0);

        let pool = super::MemoryPool::new(1024);
        let cache = super::PreparedValue::new(Some(&pool));
        let key = goose_ir::Expr::InList {
            expr: Box::new(col("s")),
            list: (0..4096)
                .map(|i| goose_ir::lit(format!("item-{i}")))
                .collect(),
            negated: false,
        };
        assert!(
            cache
                .0
                .get(&[key], || panic!("must admit before compiling"))
                .is_err()
        );
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn invalid_literal_regex_is_recoverable_before_cache_admission() {
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Utf8("a".into()),
                1,
            ))],
        )
        .unwrap();
        let pool = super::MemoryPool::new(1 << 20);
        for (pattern, flags) in [("a".repeat(4097), ""), ("[ab]+".into(), "z")] {
            let expr = goose_ir::Expr::Try(Box::new(goose_ir::scalar_fn(
                goose_ir::ScalarFunc::RegexpMatches,
                vec![col("s"), goose_ir::lit(pattern), goose_ir::lit(flags)],
            )));
            let _scope = pool.enter_eval_memory_scope();
            let cache = super::PreparedValue::new(Some(&pool));
            assert!(cache.eval(&expr, &batch, None).unwrap().is_null(0));
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn interpreter_try_recovery_and_cache_refusal_are_bounded() {
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("d", DataType::Int64, false)])),
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(0), 8192))],
        )
        .unwrap();
        let expr = goose_ir::Expr::Try(Box::new(goose_ir::binary(
            goose_ir::lit(1_i64),
            goose_ir::BinaryOp::IntDiv,
            col("d"),
        )));
        let pool = super::MemoryPool::new(256);
        let scope = pool.enter_eval_memory_scope();
        for result in [
            super::eval_expr(&expr, &batch),
            super::PreparedValue::default().eval(&expr, &batch, None),
        ] {
            assert_eq!(
                result.unwrap_err().code,
                goose_common::ErrorCode::MemoryLimitExceeded
            );
        }
        drop(scope);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn concurrent_exchange_writers_reuse_in_list_matcher() {
        let key = goose_ir::Expr::InList {
            expr: Box::new(col("s")),
            list: (0..1024)
                .map(|i| goose_ir::lit(format!("item-{i}")))
                .collect(),
            negated: false,
        };
        let by = goose_ir::Partitioning::Hash(vec![key], 4);
        let pool = super::MemoryPool::new(1 << 20);
        let exchange = super::CompiledPartitioning::new(&by).with_pool(Some(&pool));
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let programs = crate::pool::MorselThreadPool::new(4).map(4, 4, |i| {
            let value = Vector::new_constant(ScalarValue::Utf8(format!("item-{i}")), 8);
            let batch = RowVector::new(schema.clone(), vec![Arc::new(value)]).unwrap();
            let shards = exchange
                .partition_batch_compiled(batch, 4, &Default::default(), &|| Ok(()))
                .unwrap();
            assert_eq!(shards.len(), 1);
            exchange.keys[0].compiled().unwrap()
        });
        assert!(programs.iter().all(|p| std::ptr::eq(*p, programs[0])));
        assert_eq!(pool.reserved_bytes(), programs[0].approx_memory_bytes());
        assert!(pool.reserved_bytes() >= 1024 * size_of::<Vec<u8>>());
        drop(exchange);
        assert_eq!(pool.reserved_bytes(), 0);

        // Matcher-backed programs must reject admission when the pool cannot fit them.
        let tiny_pool = super::MemoryPool::new(512);
        let tiny_exchange = super::CompiledPartitioning::new(&by).with_pool(Some(&tiny_pool));
        let batch = RowVector::new(
            schema.clone(),
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Utf8("item-0".into()),
                4,
            ))],
        )
        .unwrap();
        let err = tiny_exchange
            .partition_batch_compiled(batch, 4, &Default::default(), &|| Ok(()))
            .unwrap_err();
        assert_eq!(err.code, goose_common::ErrorCode::MemoryLimitExceeded);
        assert_eq!(tiny_pool.reserved_bytes(), 0);

        // Plain expressions without matchers fall back uncached under spill pressure, then
        // admit once pool headroom returns.
        let plain_by = goose_ir::Partitioning::Hash(vec![goose_ir::col("s")], 4);
        let tight_pool = super::MemoryPool::new(2048);
        let mut hold = super::MemoryReservation::new(Some(tight_pool.clone()), "spill");
        hold.try_grow(2048).unwrap();
        let plain = super::CompiledPartitioning::new(&plain_by).with_pool(Some(&tight_pool));
        let batch = RowVector::new(
            schema,
            vec![Arc::new(Vector::new_constant(
                ScalarValue::Utf8("item-0".into()),
                4,
            ))],
        )
        .unwrap();
        assert_eq!(
            plain
                .partition_batch_compiled(batch.clone(), 4, &Default::default(), &|| Ok(()))
                .unwrap()
                .len(),
            1
        );
        assert!(plain.keys[0].compiled().is_none());
        assert_eq!(tight_pool.reserved_bytes(), 2048);
        drop(hold);
        assert_eq!(
            plain
                .partition_batch_compiled(batch, 4, &Default::default(), &|| Ok(()))
                .unwrap()
                .len(),
            1
        );
        let cached = plain.keys[0].compiled().unwrap().approx_memory_bytes();
        assert_eq!(tight_pool.reserved_bytes(), cached);
        drop(plain);
        assert_eq!(tight_pool.reserved_bytes(), 0);

        // Computed hash keys whose program admission fails while the scatter workspace
        // fills the pool must fall into bounded preparation instead of unadmitted fallback.
        let n = 87_380;
        let dense_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let dense_batch = RowVector::new(
            dense_schema,
            vec![Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_fn(n, |i| i as i64),
                nulls: None,
            }))],
        )
        .unwrap();
        let computed_by = goose_ir::Partitioning::Hash(
            vec![goose_ir::binary(
                col("k"),
                goose_ir::BinaryOp::Add,
                goose_ir::lit(1_i64),
            )],
            4,
        );
        let expected =
            super::partition_batch(dense_batch.clone(), &computed_by, 4, &Default::default())
                .unwrap();
        let exact_pool = super::MemoryPool::new(1 << 20);
        let compiled_exchange =
            super::CompiledPartitioning::new(&computed_by).with_pool(Some(&exact_pool));
        let mut actual_rows = vec![Vec::<i64>::new(); 4];
        compiled_exchange
            .scatter_batch_compiled(
                dense_batch,
                4,
                &Default::default(),
                0,
                &|| Ok(()),
                |part, shard| {
                    for r in 0..shard.num_rows {
                        let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                            unreachable!();
                        };
                        actual_rows[part].push(v);
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert!(compiled_exchange.keys[0].compiled().is_some());
        assert!(exact_pool.peak_bytes() <= 1 << 20);
        drop(compiled_exchange);
        assert_eq!(exact_pool.reserved_bytes(), 0);
        for (part, rows) in actual_rows.iter().enumerate() {
            let mut exp = Vec::new();
            for (p, shard) in &expected {
                if *p == part {
                    for r in 0..shard.num_rows {
                        let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                            unreachable!();
                        };
                        exp.push(v);
                    }
                }
            }
            assert_eq!(rows, &exp, "partition {part} mismatch");
        }

        // Passthrough column refs whose physical Int64 storage must widen to Decimal128
        // must meter widening in interpreted fallback:
        // (1) when widening alone exceeds 1 MiB (87,380 * 16 = 1.4 MB), reject cleanly;
        // (2) when scatter + widening exceeds 1 MiB (50,000 rows: 600 KB + 800 KB) but
        //     widening alone fits, fall back cleanly to bounded preparation.
        let dec_schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            DataType::Decimal(18, 0),
            false,
        )]));
        let dec_by = goose_ir::Partitioning::Hash(vec![col("k")], 4);
        let oversize_batch = RowVector::new(
            dec_schema.clone(),
            vec![Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_fn(n, |i| i as i64),
                nulls: None,
            }))],
        )
        .unwrap();
        let oversize_pool = super::MemoryPool::new(1 << 20);
        let oversize_exchange =
            super::CompiledPartitioning::new(&dec_by).with_pool(Some(&oversize_pool));
        let err = oversize_exchange
            .scatter_batch_compiled(
                oversize_batch,
                4,
                &Default::default(),
                0,
                &|| Ok(()),
                |_, _| Ok(()),
            )
            .unwrap_err();
        assert_eq!(err.code, goose_common::ErrorCode::MemoryLimitExceeded);
        assert!(oversize_pool.peak_bytes() <= 1 << 20);
        drop(oversize_exchange);
        assert_eq!(oversize_pool.reserved_bytes(), 0);

        let bounded_n = 50_000;
        let dec_batch = RowVector::new(
            dec_schema,
            vec![Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_fn(bounded_n, |i| i as i64),
                nulls: None,
            }))],
        )
        .unwrap();
        let dec_expected =
            super::partition_batch(dec_batch.clone(), &dec_by, 4, &Default::default()).unwrap();
        let dec_pool = super::MemoryPool::new(1 << 20);
        let dec_exchange = super::CompiledPartitioning::new(&dec_by).with_pool(Some(&dec_pool));
        let mut dec_actual = vec![Vec::<i64>::new(); 4];
        dec_exchange
            .scatter_batch_compiled(
                dec_batch,
                4,
                &Default::default(),
                0,
                &|| Ok(()),
                |part, shard| {
                    for r in 0..shard.num_rows {
                        let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                            unreachable!();
                        };
                        dec_actual[part].push(v);
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert!(dec_pool.peak_bytes() <= 1 << 20);
        drop(dec_exchange);
        assert_eq!(dec_pool.reserved_bytes(), 0);
        for (part, rows) in dec_actual.iter().enumerate() {
            let mut exp = Vec::new();
            for (p, shard) in &dec_expected {
                if *p == part {
                    for r in 0..shard.num_rows {
                        let ScalarValue::Int64(v) = shard.columns[0].get_scalar(r) else {
                            unreachable!();
                        };
                        exp.push(v);
                    }
                }
            }
            assert_eq!(rows, &exp, "decimal partition {part} mismatch");
        }
    }

    #[test]
    fn aliased_null_conjunction_still_evaluates_fallible_rhs() {
        use goose_ir::BinaryOp;
        use goose_ir::binary;
        use goose_ir::lit;

        let batch = RowVector::new(
            Arc::new(Schema::new(vec![
                Field::new("p", DataType::Boolean, true),
                Field::new("d", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Vector::new_null(DataType::Boolean, 1)),
                Arc::new(Vector::new_constant(ScalarValue::Int64(0), 1)),
            ],
        )
        .unwrap();
        let pred = col("p")
            .and(binary(lit(8_i64), BinaryOp::IntDiv, col("d")).gt(lit(0_i64)))
            .alias("a");
        let expected = super::eval_filter(&pred, &batch).unwrap_err();
        assert_eq!(expected.code, goose_common::ErrorCode::DivisionByZero);
        let actual = super::PreparedFilter::default()
            .eval(&pred, &batch)
            .unwrap_err();
        assert_eq!(actual.code, expected.code);
    }

    #[test]
    fn compiled_hash_preserves_selection_errors_and_decimal_fallback() {
        use goose_ir::BinaryOp;
        use goose_ir::Partitioning;
        use goose_ir::binary;
        use goose_ir::cast;
        use goose_ir::lit;

        use super::CompiledPartitioning;
        use super::partition_batch;

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let mut batch = RowVector::new(
            schema,
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[0, 1, 2].map(ScalarValue::Int64)).unwrap(),
            )],
        )
        .unwrap();
        let divide = binary(lit(8_i64), BinaryOp::IntDiv, col("x"));
        let rr = Default::default();
        let check = |batch: &RowVector, keys| {
            let by = Partitioning::Hash(keys, 5);
            let compiled = CompiledPartitioning::new(&by);
            let result = compiled.partition_batch_compiled(batch.clone(), 5, &rr, &|| Ok(()));
            let expected = partition_batch(batch.clone(), &by, 5, &rr);
            match expected {
                Ok(rows) => {
                    assert_eq!(result.unwrap(), rows);
                    None
                }
                Err(err) => {
                    assert_eq!(result.unwrap_err().code, err.code);
                    Some(err.code)
                }
            }
        };
        let bad = cast(lit("bad"), DataType::Int64);
        let first = check(&batch, vec![divide.clone(), bad.clone()]).unwrap();
        assert_ne!(first, check(&batch, vec![bad, divide.clone()]).unwrap());
        batch.selection = Some(goose_vector::SelectivityVector::from_bitmap(
            goose_vector::Bitmap::from_bools(&[false, true, true]),
        ));
        assert_eq!(check(&batch, vec![divide, col("x")]), None);
        batch.selection = None;
        batch.schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            DataType::Decimal(1, 0),
            false,
        )]));
        batch.columns[0] = Arc::new(
            Vector::from_scalars(&DataType::Int64, &[1, 10, 3].map(ScalarValue::Int64)).unwrap(),
        );
        let sum = binary(col("x"), BinaryOp::Add, col("x"));
        let by = Partitioning::Hash(vec![sum.clone(), sum], 5);
        let compiled = CompiledPartitioning::new(&by);
        let rows = compiled
            .partition_batch_compiled(batch.clone(), 5, &rr, &|| Ok(()))
            .unwrap();
        assert_eq!(rows, partition_batch(batch.clone(), &by, 5, &rr).unwrap());
        assert!(compiled.keys.iter().all(|key| {
            key.compiled()
                .unwrap()
                .try_eval_one_trusted(&batch, None)
                .is_none()
        }));
    }

    #[test]
    fn selected_scatter_preserves_original_payload_and_bucket_order() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("row", DataType::Int64, false),
        ]));
        let columns = [3, 1]
            .map(|stride| {
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..60)
                            .map(|i| ScalarValue::Int64(i / stride))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                )
            })
            .to_vec();
        let mut batch = RowVector::new(schema, columns).unwrap();
        let mut mask = goose_vector::MutableBitmap::with_capacity(60);
        for i in 0..60 {
            mask.push(i % 3 != 0);
        }
        batch.selection = Some(goose_vector::SelectivityVector::from_bitmap(mask.freeze()));
        let read = |batch| {
            super::partition_batch(
                batch,
                &goose_ir::Partitioning::Hash(vec![col("key")], 7),
                7,
                &Default::default(),
            )
            .unwrap()
            .into_iter()
            .map(|(p, b)| (p, (0..b.num_rows).map(|i| b.get_row(i)).collect::<Vec<_>>()))
            .collect::<Vec<_>>()
        };
        assert_eq!(read(batch.compact()), read(batch));
    }

    #[test]
    fn test_hash_exchange_agrees_for_flat_and_constant_utf8() {
        use std::sync::atomic::AtomicUsize;

        use goose_ir::Partitioning;

        use crate::operators::exchange::partition_batch;

        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, true)]));
        let keys: Vec<_> = [
            "",
            "abcd",
            "abcde",
            "abcdefghijkl",
            "abcdefghijklm",
            "多字节键",
        ]
        .into_iter()
        .map(|s| ScalarValue::Utf8(s.into()))
        .chain([ScalarValue::Null(DataType::Utf8)])
        .collect();
        let partitioning = Partitioning::Hash(vec![col("key")], 17);
        let counter = AtomicUsize::new(0);
        let flat = Arc::new(Vector::from_scalars(&DataType::Utf8, &keys).unwrap());
        let batch = RowVector::new(Arc::clone(&schema), vec![flat]).unwrap();
        let mut flat_partitions = HashMap::new();
        for (partition, rows) in partition_batch(batch, &partitioning, 17, &counter).unwrap() {
            for i in 0..rows.num_rows {
                flat_partitions.insert(rows.column(0).get_scalar(i), partition);
            }
        }
        for key in keys {
            let constant = Arc::new(Vector::new_constant(key.clone(), 1));
            let batch = RowVector::new(Arc::clone(&schema), vec![constant]).unwrap();
            let result = partition_batch(batch, &partitioning, 17, &counter).unwrap();
            assert_eq!(result[0].0, flat_partitions[&key]);
        }
    }

    #[test]
    fn test_contiguous_scatter_single_bucket_zero_copy_and_multi_bucket_stability() {
        use std::sync::atomic::AtomicUsize;

        use goose_ir::Partitioning;

        use crate::operators::exchange::partition_batch;

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("seq", DataType::Int64, false),
        ]));
        let counter = AtomicUsize::new(0);

        // 1. All rows hashing to the same bucket must take the zero-copy fast path.
        let same_k = Arc::new(
            Vector::from_scalars(&DataType::Int64, &vec![ScalarValue::Int64(42); 128]).unwrap(),
        );
        let seq_col = Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &(0..128).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        let single_bucket_batch = RowVector::new(
            Arc::clone(&schema),
            vec![Arc::clone(&same_k), Arc::clone(&seq_col)],
        )
        .unwrap();
        let part64 = Partitioning::Hash(vec![col("k")], 64);
        let single_out = partition_batch(single_bucket_batch, &part64, 64, &counter).unwrap();
        assert_eq!(single_out.len(), 1);
        assert_eq!(single_out[0].1.num_rows, 128);
        assert!(Arc::ptr_eq(&single_out[0].1.columns[0], &same_k));
        assert!(Arc::ptr_eq(&single_out[0].1.columns[1], &seq_col));

        // 2. Multi-bucket scatter preserves ascending row order within each bucket across both
        //    power-of-two (64) and prime (17) bucket counts.
        let keys: Vec<ScalarValue> = (0..512)
            .map(|i| ScalarValue::Int64((i * 37) % 53))
            .collect();
        let seqs: Vec<ScalarValue> = (0..512).map(ScalarValue::Int64).collect();
        let multi_batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &keys).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &seqs).unwrap()),
            ],
        )
        .unwrap();
        for n_buckets in [17usize, 64] {
            let p = Partitioning::Hash(vec![col("k")], n_buckets);
            let scattered = partition_batch(multi_batch.clone(), &p, n_buckets, &counter).unwrap();
            let total_rows: usize = scattered.iter().map(|(_, b)| b.num_rows).sum();
            assert_eq!(total_rows, 512);
            let mut seen_buckets = Vec::new();
            for (b_id, b) in &scattered {
                seen_buckets.push(*b_id);
                let mut prev_seq = -1i64;
                for r in 0..b.num_rows {
                    let ScalarValue::Int64(s) = b.column(1).get_scalar(r) else {
                        unreachable!()
                    };
                    assert!(
                        s > prev_seq,
                        "bucket {b_id} lost row order: {s} <= {prev_seq}"
                    );
                    prev_seq = s;
                }
            }
            let mut sorted_buckets = seen_buckets.clone();
            sorted_buckets.sort_unstable();
            sorted_buckets.dedup();
            assert_eq!(seen_buckets, sorted_buckets);
        }
    }
}
