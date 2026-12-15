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
use goose_types::Schema;
use goose_vector::RowVector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_expr;
use crate::metrics::OperatorMetrics;

/// One input morsel can feed many alternatives. Deliver each immediately so
/// downstream aggregation can consume it before the next alternative is built.
pub struct ExpandOp {
    projections: Vec<Vec<Expr>>,
    schema: Arc<Schema>,
    pub metrics: Arc<OperatorMetrics>,
    compiled: OnceLock<Option<Vec<CompiledProgram>>>,
}
impl ExpandOp {
    pub fn new(projections: Vec<Vec<Expr>>, schema: Schema) -> Self {
        Self {
            projections,
            schema: Arc::new(schema),
            metrics: OperatorMetrics::new_arc(),
            compiled: OnceLock::new(),
        }
    }

    pub fn new_compiled(
        projections: Vec<Vec<Expr>>,
        input_schema: &Schema,
        schema: Schema,
    ) -> Self {
        let op = Self::new(projections, schema);
        op.programs(Arc::new(input_schema.clone()));
        op
    }

    fn programs(&self, schema: Arc<Schema>) -> Option<&[CompiledProgram]> {
        self.compiled
            .get_or_init(|| {
                self.projections
                    .iter()
                    .map(|set| ExprCompiler::compile_arc(set, Arc::clone(&schema), None))
                    .collect::<Result<Vec<_>, _>>()
                    .ok()
            })
            .as_deref()
    }

    pub fn process(
        &self,
        batch: RowVector,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        self.metrics.add_rows_in(batch.num_rows as u64);
        self.metrics.add_batches_in(1);
        if batch.num_rows == 0 {
            return Ok(());
        }
        let compiled = self.programs(Arc::clone(&batch.schema));
        for (index, set) in self.projections.iter().enumerate() {
            let start = Instant::now();
            let cols = match compiled.and_then(|programs| programs[index].try_eval_trusted(&batch))
            {
                Some(result) => result?,
                None => set
                    .iter()
                    .map(|e| eval_expr(e, &batch))
                    .collect::<Result<Vec<_>, _>>()?,
            };
            let out = RowVector::new_with_rows(self.schema.clone(), cols, batch.num_rows)
                .map_err(ExecError::from_vector)?;
            self.metrics.add_rows_out(out.num_rows as u64);
            self.metrics.add_batches_out(1);
            self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
            emit(out)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::lit;
    use goose_types::DataType;
    use goose_types::Field;
    use goose_value::ScalarValue;
    use goose_vector::Vector;

    use super::*;

    #[test]
    fn compiled_grouping_sets_match_interpreted_alternatives() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(Vector::new_constant(7i64.into(), 2))],
        )
        .unwrap();
        let sets = vec![
            vec![col("k")],
            vec![lit(ScalarValue::Null(DataType::Int64))],
        ];
        let op = ExpandOp::new_compiled(sets.clone(), &schema, schema.clone());
        assert_eq!(
            op.compiled.get().unwrap().as_ref().unwrap().len(),
            sets.len()
        );
        let mut expected = sets.iter();
        op.process(batch.clone(), |out| {
            let column = eval_expr(&expected.next().unwrap()[0], &batch)?;
            assert_eq!(out.num_rows, batch.num_rows);
            for row in 0..out.num_rows {
                assert_eq!(out.column(0).get_scalar(row), column.get_scalar(row));
            }
            Ok(())
        })
        .unwrap();
        assert!(expected.next().is_none());
    }

    #[test]
    fn zero_column_expansion_retains_each_input_row() {
        let schema = Schema::empty();
        let input = RowVector::new_with_rows(Arc::new(schema.clone()), vec![], 3).unwrap();
        let expand = ExpandOp::new(vec![vec![], vec![]], schema);
        let mut counts = vec![];
        expand
            .process(input, |out| {
                assert!(out.columns.is_empty());
                counts.push(out.active_rows());
                Ok(())
            })
            .unwrap();
        assert_eq!(counts, [3, 3]);
    }
}
