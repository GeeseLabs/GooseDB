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

use fastant::Instant;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_expr;
use crate::metrics::OperatorMetrics;

pub struct ProjectOp {
    pub exprs: Vec<Expr>,
    pub output_schema: Arc<Schema>,
    pub metrics: Arc<OperatorMetrics>,
    pub compiled: OnceLock<Option<CompiledProgram>>,
}

impl ProjectOp {
    pub fn new(
        exprs: Vec<Expr>,
        output_schema: Arc<Schema>,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        Self {
            exprs,
            output_schema,
            metrics,
            compiled: OnceLock::new(),
        }
    }

    pub fn new_compiled(
        exprs: Vec<Expr>,
        input_schema: &Schema,
        output_schema: Arc<Schema>,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        let mut op = Self::new(exprs, output_schema, metrics);
        op.recompile(input_schema);
        op
    }

    pub(crate) fn recompile(&mut self, input_schema: &Schema) {
        self.compiled = OnceLock::from(ExprCompiler::compile(&self.exprs, input_schema, None).ok());
    }

    pub fn process(&self, mut batch: RowVector) -> exn::Result<RowVector, ExecError> {
        let t0 = Instant::now();
        let in_rows = batch.active_rows() as u64;
        self.metrics.add_rows_in(in_rows);
        self.metrics.add_batches_in(1);

        if batch.num_rows == 0 || in_rows == 0 {
            self.metrics.add_rows_out(0);
            self.metrics.add_batches_out(1);
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(RowVector::empty(Arc::clone(&self.output_schema)));
        }

        let compiled = self.compiled.get_or_init(|| {
            ExprCompiler::compile_arc(&self.exprs, Arc::clone(&batch.schema), None).ok()
        });
        let program = compiled.as_ref().filter(|p| p.matches_batch_schema(&batch));
        if batch.selection.is_some()
            && !program.map_or_else(
                || {
                    self.exprs
                        .iter()
                        .all(|e| goose_function::expr_is_infallible(e, Some(&batch.schema)))
                },
                CompiledProgram::is_infallible,
            )
        {
            batch = batch.compact();
        }

        let cols = if let Some(program) = program {
            program.eval_checked_active(&batch, batch.selection.as_ref())?
        } else {
            self.exprs
                .iter()
                .map(|e| eval_expr(e, &batch))
                .collect::<Result<_, _>>()?
        };

        let mut out =
            RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, batch.num_rows)
                .map_err(ExecError::from_vector)?;
        if let Some(sel) = batch.selection {
            out = out.with_selection(sel);
        }

        self.metrics.add_rows_out(in_rows);
        self.metrics.add_batches_out(1);
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(out)
    }
}
