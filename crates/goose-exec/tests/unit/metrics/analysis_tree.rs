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
use goose_exec::metrics::MetricsSnapshot;
use goose_exec::metrics::ProfileOperatorKind;
use goose_exec::test_utils::metrics::analysis_tree::*;
use goose_ir::timeline::OperatorCost;

#[test]
fn unknown_file_count_survives_merge_without_hiding_row_groups() {
    let mut metrics = MetricsSnapshot {
        pruned_files: 1,
        pruned_row_groups: 2,
        ..Default::default()
    };
    metrics.merge_from(&MetricsSnapshot {
        file_counts_incomplete: true,
        ..Default::default()
    });
    let profile = ExecutionProfile {
        root: Some(ExecutionProfileNode {
            kind: ProfileOperatorKind::Scan {
                table_name: "t".into(),
            },
            rf_meta: Default::default(),
            operator: "scan".into(),
            metrics,
            children: vec![],
        }),
        ..Default::default()
    };
    let text = build(
        &profile,
        &Default::default(),
        false,
        &mut HashMap::new(),
        None,
    )
    .render(goose_ir::display::ExplainFormat::Text);
    assert!(
        text.contains("executed_pruned_files=unknown   executed_pruned_row_groups=2"),
        "{text}"
    );
}

#[test]
fn sums_only_observed_instances_and_preserves_missing_cpu() {
    let local = |id| MetricsSnapshot {
        local_operator_ids: vec![id],
        rows_out: 1,
        ..Default::default()
    };
    let mut merged = local(10);
    merged.merge_from(&local(20));
    merged.merge_from(&local(10));
    let lookup = |id| {
        Some(OperatorCost {
            self_cpu_ns: Some(id),
            waits_ns: [("exchange", id)].into(),
        })
    };
    let sum = local_cost(&merged, lookup).unwrap();
    assert_eq!(sum.self_cpu_ns, Some(30));
    assert_eq!(sum.waits_ns["exchange"], 30);
    assert!(local_cost(&merged, |id| (id == 10).then(OperatorCost::default)).is_none());
    assert!(
        local_cost(&merged, |_| Some(OperatorCost::default()))
            .unwrap()
            .self_cpu_ns
            .is_none()
    );
    merged.merge_from(&MetricsSnapshot {
        rows_in: 1,
        ..Default::default()
    });
    assert!(local_cost(&merged, lookup).is_none());
}
