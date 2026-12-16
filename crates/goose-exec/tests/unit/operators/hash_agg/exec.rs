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

use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::hash_agg::HashAggMode;
use goose_exec::test_utils::operators::hash_agg::exec::*;
use goose_exec::test_utils::operators::hash_agg::filtered;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::sum;

use crate::unit::operators::scalar_batch;

#[test]
fn rewritten_groups_and_arguments_use_new_slots() {
    let field = |name| Field::new(name, DataType::Int64, false);
    let schema = Schema::new(vec![field("a"), field("b")]);
    let mut agg = HashAggExec::new(
        vec![col("a")],
        &[sum(goose_ir::cast(col("a"), DataType::Int64))],
        &schema,
        HashAggMode::Single,
        Arc::new(schema.clone()),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(agg.compiled_groups.get().unwrap().is_some());
    assert!(agg.prepared_args.is_some());
    agg.rewrite_inputs(|expr| *expr = col("c"));
    assert!(agg.compiled_groups.get().is_none());
    assert!(agg.prepared_args.is_none());
    let batch = scalar_batch(
        Arc::new(Schema::new(vec![field("a"), field("c")])),
        &[&[1i64.into()], &[2i64.into()]],
    );
    let keys = agg.eval_group_exprs(&batch).unwrap();
    assert_eq!(
        keys[0].storage_identity(),
        batch.column(1).storage_identity()
    );
    assert!(agg.compiled_groups.get().unwrap().is_some());
    let args =
        filtered::arguments_for_execution(&agg.agg_specs, &batch, agg.prepared_args.as_ref(), true)
            .unwrap();
    assert!(
        matches!(&args[0], filtered::Argument::Ordinary(Some(v)) if v.storage_identity() == batch.column(1).storage_identity())
    );
}
