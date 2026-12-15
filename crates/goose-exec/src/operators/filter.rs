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
use goose_types::DataType;
use goose_types::Schema;
use goose_vector::RowVector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_filter_with_active;
use crate::metrics::OperatorMetrics;

pub struct FilterOp {
    pub predicate: Expr,
    pub compaction_threshold: f64,
    pub metrics: Arc<OperatorMetrics>,
    compiled: OnceLock<Option<CompiledProgram>>,
}

impl FilterOp {
    pub fn new(predicate: Expr, compaction_threshold: f64, metrics: Arc<OperatorMetrics>) -> Self {
        Self {
            predicate,
            compaction_threshold,
            metrics,
            compiled: OnceLock::new(),
        }
    }

    pub fn new_compiled(
        predicate: Expr,
        input_schema: &Schema,
        compaction_threshold: f64,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        let mut op = Self::new(predicate, compaction_threshold, metrics);
        op.recompile(input_schema);
        op
    }

    pub(crate) fn recompile(&mut self, input_schema: &Schema) {
        self.compiled =
            OnceLock::from(ExprCompiler::compile_filter(&self.predicate, input_schema, None).ok());
    }

    pub fn clone_with_metrics(&self, metrics: Arc<OperatorMetrics>) -> Self {
        Self {
            predicate: self.predicate.clone(),
            compaction_threshold: self.compaction_threshold,
            metrics,
            compiled: self.compiled.clone(),
        }
    }

    /// Only comparisons of already materialized values can move across the output
    /// buffer. Calls, casts and arithmetic keep their evaluation and error ordering.
    pub(crate) fn can_filter_final_groups(&self, schema: &Schema) -> bool {
        let value = |expr: &Expr| matches!(expr, Expr::Column { .. } | Expr::Literal(_));
        match &self.predicate {
            Expr::BinaryExpr {
                left, right, op, ..
            } if (op.is_comparison() || op.is_distinct_comparison())
                && value(left)
                && value(right) =>
            {
                let (Ok(left), Ok(right)) = (left.data_type(schema), right.data_type(schema))
                else {
                    return false;
                };
                // Keep implicit fallible coercions and semi-structured comparisons outside.
                (left == right && !matches!(left, DataType::Variant))
                    || matches!(
                        (left, right),
                        (DataType::Decimal(..), DataType::Decimal(..))
                    )
            }
            Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
                value(expr) && expr.data_type(schema).is_ok()
            }
            _ => false,
        }
    }

    pub fn process(&self, batch: RowVector) -> exn::Result<Option<RowVector>, ExecError> {
        let t0 = Instant::now();
        let in_rows = batch.active_rows() as u64;
        self.metrics.add_rows_in(in_rows);
        self.metrics.add_batches_in(1);

        if batch.num_rows == 0 || in_rows == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(None);
        }

        let compiled = self.compiled.get_or_init(|| {
            ExprCompiler::compile_filter_arc(&self.predicate, Arc::clone(&batch.schema), None).ok()
        });
        let combined = match compiled
            .as_ref()
            .and_then(|program| program.try_eval_filter_trusted(&batch, batch.selection.as_ref()))
        {
            Some(result) => result?,
            None => eval_filter_with_active(&self.predicate, &batch, batch.selection.as_ref())?,
        };
        let active = combined.active_count();
        if active == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(None);
        }

        let mut out = batch.with_selection(combined);
        let ratio = (active as f64) / (out.num_rows as f64);
        if ratio < self.compaction_threshold {
            out = out.compact();
        }

        self.metrics.add_output_bytes(out.decoded_bytes() as u64);
        self.metrics.add_rows_out(active as u64);
        self.metrics.add_batches_out(1);
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Some(out))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_types::Field;
    use goose_value::ScalarValue;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    use super::*;

    #[test]
    fn compiled_membership_guards_division_and_clones_for_ranges() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("d", DataType::Decimal(8, 2), false),
        ]));
        let ints = |values: &[ScalarValue]| {
            Arc::new(Vector::from_scalars(&DataType::Int64, values).unwrap())
        };
        let batch = RowVector::new(
            schema.clone(),
            vec![
                ints(&[0i64.into(), 2i64.into(), ScalarValue::Null(DataType::Int64)]),
                ints(&[100i64.into(), 100i64.into(), 100i64.into()]),
            ],
        )
        .unwrap();
        let pred = Expr::InList {
            expr: Box::new(col("n")),
            list: vec![lit(2i64), lit(4i64)],
            negated: false,
        }
        .and(binary(lit(8i64), BinaryOp::IntDiv, col("n")).eq(lit(4i64)))
        .and(col("d").eq(lit(ScalarValue::Decimal128(100, 8, 2))));
        let op = FilterOp::new_compiled(pred, &schema, 0.0, OperatorMetrics::new_arc());
        let copy = op.clone_with_metrics(OperatorMetrics::new_arc());
        assert!(!Arc::ptr_eq(&op.metrics, &copy.metrics));
        assert!(
            copy.compiled
                .get()
                .unwrap()
                .as_ref()
                .unwrap()
                .matches_batch_schema(&batch)
        );
        let out = copy.process(batch.clone()).unwrap().unwrap();
        assert_eq!(out.active_indices().collect::<Vec<_>>(), [1]);

        let missing =
            FilterOp::new_compiled(col("missing"), &schema, 0.0, OperatorMetrics::new_arc());
        assert!(missing.compiled.get().unwrap().is_none());
        assert!(missing.process(RowVector::empty(schema)).unwrap().is_none());
        assert!(
            missing
                .process(batch.with_selection(SelectivityVector::empty(3)))
                .unwrap()
                .is_none()
        );

        // Out-of-contract decimal coefficients fall back to left-to-right evaluation
        // so filter reordering cannot suppress an observable decimal overflow.
        let dec2 = DataType::Decimal(2, 0);
        let dec_schema = Arc::new(Schema::new(vec![
            Field::new("d", dec2.clone(), false),
            Field::new("v", DataType::Int64, true),
        ]));
        let bad_batch = RowVector::new(
            dec_schema.clone(),
            vec![
                Arc::new(Vector::Flat(goose_vector::FlatVector::Decimal128 {
                    values: goose_vector::AlignedBuffer::from_slice(&[1000i128]),
                    precision: 2,
                    scale: 0,
                    nulls: None,
                })),
                Arc::new(Vector::from_scalars(&DataType::Int64, &[1i64.into()]).unwrap()),
            ],
        )
        .unwrap();
        let dec_pred = col("d")
            .add(col("d"))
            .gt(lit(ScalarValue::Decimal128(0, 3, 0)))
            .and(Expr::IsNull(Box::new(col("v"))));
        let dec_filter =
            FilterOp::new_compiled(dec_pred, &dec_schema, 0.0, OperatorMetrics::new_arc());
        assert!(dec_filter.process(bad_batch).is_err());
    }
}
