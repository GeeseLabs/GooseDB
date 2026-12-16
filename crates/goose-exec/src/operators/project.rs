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
    compiled: OnceLock<Option<CompiledProgram>>,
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

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    use super::*;

    #[test]
    fn shared_decimal_widening_keeps_selection_and_division_compacts() {
        let decimal = DataType::Decimal(8, 2);
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", decimal.clone(), false),
            Field::new("n", DataType::Int64, false),
        ]));
        let values = Vector::from_scalars(&DataType::Int64, &[0i64.into(), 2i64.into()]).unwrap();
        let batch = RowVector::new(schema.clone(), vec![values.clone(), values])
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                false, true,
            ])));
        let op = ProjectOp::new_compiled(
            vec![col("d"), col("d")],
            &schema,
            Arc::new(Schema::new(vec![
                Field::new("a", decimal.clone(), false),
                Field::new("b", decimal, false),
            ])),
            OperatorMetrics::new_arc(),
        );
        assert_eq!(op.compiled.get().unwrap().as_ref().unwrap().node_count(), 1);
        let out = op.process(batch.clone()).unwrap();
        assert_eq!(out.selection, batch.selection);
        assert_eq!(
            out.column(0).storage_identity(),
            out.column(1).storage_identity()
        );
        assert_eq!(
            out.column(0).get_scalar(1),
            ScalarValue::Decimal128(2, 8, 2)
        );

        let op = ProjectOp::new_compiled(
            vec![binary(lit(8i64), BinaryOp::IntDiv, col("n"))],
            &schema,
            Arc::new(Schema::new(vec![schema.field(1).clone()])),
            OperatorMetrics::new_arc(),
        );
        assert!(!op.compiled.get().unwrap().as_ref().unwrap().is_infallible());
        let out = op.process(batch).unwrap();
        assert!(out.selection.is_none());
        assert_eq!(out.num_rows, 1);
        assert_eq!(out.column(0).get_scalar(0), ScalarValue::Int64(4));

        // Empty and fully deselected batches defer invalid expression errors cleanly.
        let out_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let invalid = ProjectOp::new_compiled(
            vec![col("missing")],
            &schema,
            Arc::clone(&out_schema),
            OperatorMetrics::new_arc(),
        );
        assert!(invalid.compiled.get().unwrap().is_none());
        let empty_out = invalid.process(RowVector::empty(schema.clone())).unwrap();
        assert_eq!(empty_out.num_rows, 0);
        assert_eq!(empty_out.schema, out_schema);
        let zero_active = RowVector::new(
            schema.clone(),
            vec![
                Vector::new_constant(1i64.into(), 2),
                Vector::new_constant(2i64.into(), 2),
            ],
        )
        .unwrap()
        .with_selection(SelectivityVector::empty(2));
        let empty_selected = invalid.process(zero_active).unwrap();
        assert_eq!(empty_selected.num_rows, 0);
        assert_eq!(empty_selected.schema, out_schema);
    }
}
