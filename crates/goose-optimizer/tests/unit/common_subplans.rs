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
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::qualified_col;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::common_subplans::CommonSubplans;
use goose_optimizer::test_utils::bindings::canonical;
#[test]
fn independently_restrict_repeated_joins_only_when_lookups_are_selective() {
    use goose_ir::col;
    use goose_ir::lit;
    use goose_optimizer::test_utils::MockStats;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::scan;

    let stats = MockStats::rows([("sales", 100_000), ("items", 100), ("days", 365)]).with_ndvs([
        ("sales", "sku", 100),
        ("items", "id", 100),
        ("days", "month", 12),
        ("days", "year", 4),
    ]);
    let sales_items = inner_join(
        scan("sales", &["sku", "sold"]),
        scan("items", &["id"]),
        vec![(col("sku"), col("id"))],
    );
    let branch = |column, value| {
        let mut days = scan("days", &["date", "month", "year"]);
        let LogicalPlan::TableScan(ref mut spec) = days else {
            unreachable!()
        };
        spec.filters = vec![col(column).eq(lit(value))];
        inner_join(sales_items.clone(), days, vec![(col("sold"), col("date"))])
    };
    let union = |l: LogicalPlan, r| LogicalPlan::Union {
        schema: l.schema(),
        inputs: vec![l, r],
    };
    let output = |input| goose_optimizer::test_utils::project(input, vec![col("id")]);
    let divergent = union(
        output(branch("month", 1_i64)),
        LogicalPlan::distinct(output(branch("year", 1999))),
    );
    assert!(CommonSubplans.optimize(divergent.clone()).unwrap().1);
    assert!(
        !CommonSubplans
            .optimize_with_stats(divergent, Some(&stats))
            .unwrap()
            .1
    );
    let similar = union(branch("month", 1), branch("month", 2));
    assert!(
        CommonSubplans
            .optimize_with_stats(similar, Some(&stats))
            .unwrap()
            .1
    );
}

#[test]
fn self_join_qualifiers_cannot_share_the_wrong_side() {
    let scan = |name: &str| {
        LogicalPlan::TableScan(TableScanSpec::new(
            name,
            Schema::new(vec![Field::new("id", DataType::Int64, true)]),
        ))
    };
    let (left, right) = (scan("d1"), scan("d2"));
    let schema = left.schema().merge(&right.schema());
    let p = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(qualified_col("d1", "id").eq(qualified_col("d2", "id"))),
        schema,
    };
    assert!(canonical(&p).is_some());
}
