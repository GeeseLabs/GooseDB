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

use std::collections::HashMap;

use goose_exec::metrics::ExecutionProfile;
use goose_exec::metrics::ExecutionProfileNode;
use goose_exec::metrics::ProfileHashAggMode;
use goose_exec::metrics::ProfileOperatorKind;
use goose_exec::test_utils::ext::CardinalityProfileTestExt;
use goose_exec::test_utils::metrics::cardinality::*;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
use goose_ir::stats::Estimate;
#[test]
fn profiles_check_certificates_independently_of_point_errors() {
    use goose_ir::stats::Provenance;
    let profile = ExecutionProfile {
        root: Some(ExecutionProfileNode {
            kind: ProfileOperatorKind::Project,
            operator: "test".into(),
            metrics: goose_exec::metrics::MetricsSnapshot {
                rows_out: 5,
                ..Default::default()
            },
            rf_meta: Default::default(),
            children: Vec::new(),
        }),
        ..Default::default()
    };
    let render = |estimate| CardinalityProfile::with_result_rows(estimate).format(&profile);
    let bound = render(Estimate::Upper {
        limit: 25.,
        source: Provenance::GroupDomain,
    });
    assert!(bound.contains("actual=5") && bound.contains("bound=25 within_bound=true"));
    assert!(bound.contains("max_q_error=unknown matched=0"));
    let capped = render(Estimate::Capped {
        point: 2.,
        point_source: Provenance::Logical,
        limit: 4.,
        limit_source: Provenance::GroupDomain,
    });
    assert!(capped.contains("estimated=2 actual=5 q_error=2.5"));
    assert!(capped.contains("bound=4 within_bound=false"));
    assert!(capped.contains("bound_violations=1"));
}

#[test]
fn early_grouping_changes_join_input_domain() {
    use goose_exec::metrics::ProfileOperatorKind as K;
    let mut domains = HashMap::new();
    let fact = output_domain(
        &mut domains,
        &(
            K::Scan {
                table_name: "fact".into(),
            },
            vec![],
        ),
    );
    let dimension = output_domain(
        &mut domains,
        &(
            K::Scan {
                table_name: "dimension".into(),
            },
            vec![],
        ),
    );
    let projected = output_domain(&mut domains, &(K::Project, vec![fact]));
    let grouped = output_domain(
        &mut domains,
        &(K::HashAgg(ProfileHashAggMode::Partial), vec![fact]),
    );
    assert_eq!(fact, projected);
    let join = output_domain(&mut domains, &(K::HashJoin, vec![fact, dimension]));
    assert_ne!(
        join,
        output_domain(&mut domains, &(K::HashJoin, vec![grouped, dimension]))
    );
}

#[test]
fn only_complete_pushdowns_to_an_unambiguous_scan_share_its_domain() {
    struct Stats;
    impl StatisticsProvider for Stats {
        fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
            None
        }
    }
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::is_not_null;
    use goose_ir::is_null;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let mut scan = TableScanSpec::new("t", schema.clone());
    let pushed = is_not_null(col("k"));
    scan.filters.push(pushed.clone());
    let filter = |predicate| LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(scan.clone())),
        predicate,
    };
    let full = filter(pushed.clone());
    assert_eq!(
        CardinalityProfile::new(&full, &Stats).pushed_filters_len(),
        1
    );
    let partial = filter(pushed.and(is_null(col("k"))));
    assert!(CardinalityProfile::new(&partial, &Stats).pushed_filters_len() == 0);
    let repeated = LogicalPlan::Union {
        inputs: vec![full, partial],
        schema,
    };
    assert!(CardinalityProfile::new(&repeated, &Stats).pushed_filters_len() == 0);
}

#[test]
fn zero_and_symmetric_errors() {
    assert_eq!(q_error(0., 0.), 1.);
    assert_eq!(q_error(0., 3.), 3.);
    assert_eq!(q_error(3., 0.), 3.);
    assert_eq!(q_error(10., 20.), q_error(20., 10.));
}
