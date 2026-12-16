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

use goose_control::history::*;
use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::MetricsSnapshot;
use goose_exec::ProfileOperatorKind;

#[test]
fn incomplete_file_counts_survive_exchange_aggregation_and_profile_json() {
    let mut profile = ExecutionProfile {
        root: Some(ExecutionProfileNode {
            kind: ProfileOperatorKind::ExchangeSource { exchange_id: 1 },
            operator: "exchange".into(),
            rf_meta: Default::default(),
            metrics: Default::default(),
            children: vec![],
        }),
        ..Default::default()
    };
    assert!(!profile.aggregate_file_counts_incomplete());
    profile.exchange_profiles.insert(
        1,
        ExecutionProfileNode {
            kind: ProfileOperatorKind::Scan {
                table_name: "t".into(),
            },
            operator: "scan".into(),
            rf_meta: Default::default(),
            metrics: MetricsSnapshot {
                pruned_files: 2,
                file_counts_incomplete: true,
                ..Default::default()
            },
            children: vec![],
        },
    );
    assert_eq!(profile.aggregate_pruned_files(), 2);
    assert!(profile.aggregate_file_counts_incomplete());

    let json = serde_json::to_value(execution_profile_to_dto(&profile).unwrap()).unwrap();
    assert!(json["metrics"].get("file_counts_incomplete").is_none());
    let scan = &json["children"][0]["metrics"];
    assert_eq!(scan["pruned_files"], 2);
    assert_eq!(scan["file_counts_incomplete"], true);
    let restored: ProfileNodeDto = serde_json::from_value(json).unwrap();
    assert!(!restored.metrics.file_counts_incomplete);
    assert!(restored.children[0].metrics.file_counts_incomplete);
}

/// Every TopN counter reaches exported profile JSON and reads back; nodes without TopN
/// work omit the object, and profiles written before it existed still parse.
#[test]
fn topn_counters_survive_profile_json() {
    let counters = goose_exec::TopNCounters {
        ingest_ns: 11,
        merge_ns: 12,
        comparisons: 13,
        replacements: 14,
        payload_copies: 15,
        pruned_splits: 16,
    };
    let profile = ExecutionProfile {
        root: Some(ExecutionProfileNode {
            kind: ProfileOperatorKind::TopN,
            operator: "TopNExec (fetch=10)".into(),
            rf_meta: Default::default(),
            metrics: MetricsSnapshot {
                topn: counters,
                ..Default::default()
            },
            children: vec![ExecutionProfileNode {
                kind: ProfileOperatorKind::Scan {
                    table_name: "t".into(),
                },
                operator: "scan".into(),
                rf_meta: Default::default(),
                metrics: Default::default(),
                children: vec![],
            }],
        }),
        ..Default::default()
    };
    let json = serde_json::to_value(execution_profile_to_dto(&profile).unwrap()).unwrap();
    let topn = &json["metrics"]["topn"];
    for (field, value) in [
        ("ingest_ns", 11),
        ("merge_ns", 12),
        ("comparisons", 13),
        ("replacements", 14),
        ("payload_copies", 15),
        ("pruned_splits", 16),
    ] {
        assert_eq!(topn[field], value, "{field}");
    }
    assert!(json["children"][0]["metrics"].get("topn").is_none());
    let restored: ProfileNodeDto = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(
        restored.metrics.topn,
        Some(TopNDto {
            ingest_ns: 11,
            merge_ns: 12,
            comparisons: 13,
            replacements: 14,
            payload_copies: 15,
            pruned_splits: 16,
        })
    );
    assert_eq!(restored.children[0].metrics.topn, None);

    // An older profile without the object, and a partial one, still parse.
    let mut older = json;
    older["metrics"].as_object_mut().unwrap().remove("topn");
    let restored: ProfileNodeDto = serde_json::from_value(older.clone()).unwrap();
    assert_eq!(restored.metrics.topn, None);
    older["metrics"]["topn"] = serde_json::json!({ "pruned_splits": 3 });
    let restored: ProfileNodeDto = serde_json::from_value(older).unwrap();
    assert_eq!(
        restored.metrics.topn,
        Some(TopNDto {
            pruned_splits: 3,
            ..Default::default()
        })
    );
}

mod task_tails {
    use goose_exec::ExecutionProfile;
    use goose_exec::ExecutionProfileNode;
    use goose_exec::ProfileOperatorKind;
    use goose_exec::metrics::shuffle::ShuffleEdge;
    use goose_exec::metrics::shuffle::ShuffleMetric;
    use goose_exec::metrics::shuffle::ShuffleProfile;
    use goose_exec::metrics::tails::Attempt;
    use goose_exec::metrics::tails::TaskStage;
    use goose_exec::metrics::tails::TaskTails;

    const STAGE_BYTES: usize = 16 * 1024;
    const QUERY_BYTES: usize = 1024 * 1024 - 512;

    fn size(value: &impl serde::Serialize) -> usize {
        serde_json::to_vec(value).unwrap().len()
    }
    #[test]
    fn combined_stage_and_capture_budgets_preserve_dense_shuffle_totals() {
        let mut edges = ShuffleProfile::default();
        let mut tails = TaskTails::default();
        let counts = ShuffleMetric::ALL
            .iter()
            .map(|m| (*m, u64::MAX))
            .collect::<std::collections::BTreeMap<_, _>>();
        for exchange in 1..=24 {
            let mut s = TaskStage {
                exchange: Some(exchange),
                ..Default::default()
            };
            let a = Attempt {
                id: Some(u64::MAX),
                shard: usize::MAX,
                worker: "w".repeat(128),
                start_ns: 10,
                end_ns: 16,
                parts: [2, 1, 1, 1, 1, 0],
                rest_breakdown: goose_ir::task_path::RestBreakdown {
                    residual_ns: 1,
                    ..Default::default()
                },
                first_frame_ns: None,
                skew: None,
                success: true,
                input_rows: Some(u64::MAX),
                replay: false,
            };
            s.slowest = vec![a.clone(); 5];
            s.detail = vec![a; 24];
            tails.stages.insert(exchange, s);
            for peer in 0..8 {
                edges.edges.insert(
                    ShuffleEdge {
                        exchange,
                        sender: Some(peer),
                        receiver: Some(u32::MAX),
                    },
                    counts.clone(),
                );
            }
        }
        let profile = ExecutionProfile {
            root: Some(ExecutionProfileNode {
                kind: ProfileOperatorKind::Other,
                rf_meta: Default::default(),
                metrics: Default::default(),
                children: Vec::new(),
                operator: "漢".repeat(400_000),
            }),
            task_tails: Some(tails),
            shuffle: Some(edges),
            ..Default::default()
        };
        let root = goose_control::execution_profile_to_dto(&profile).unwrap();
        assert!(size(&root) <= QUERY_BYTES);
        let shuffle = root.shuffle.unwrap();
        assert!(shuffle.truncated);
        for stage in &shuffle.stages {
            let id = stage["stage"].as_str().unwrap();
            let peers = shuffle
                .edges
                .iter()
                .filter(|e| e.exchange == id)
                .map(|e| size(e) + 1)
                .sum::<usize>();
            assert!(size(stage) + peers + 4 <= STAGE_BYTES);
        }
        assert_eq!(shuffle.edges.len(), 192);
        assert!(
            shuffle
                .edges
                .iter()
                .all(|e| e.counters.len() == counts.len())
        );
    }

    #[test]
    fn query_timing_rest_breakdown_and_ttff_serialize_cleanly() {
        let mut tails = TaskTails::default();
        let mut stage = TaskStage {
            exchange: None,
            is_root: true,
            ..Default::default()
        };
        let bd = goose_ir::task_path::RestBreakdown {
            rpc_overhead_ns: 100,
            stage_setup_ns: 20,
            scan_io_ns: 30,
            pool_queue_wait_ns: 40,
            os_off_cpu_ns: 15,
            exchange_finish_ns: 5,
            residual_ns: 2,
        };
        let rest_sum: u64 = bd.as_array().into_iter().sum();
        let att = Attempt {
            id: Some(1),
            shard: 0,
            worker: "127.0.0.1:9001".into(),
            start_ns: 10,
            end_ns: 10 + 50 + rest_sum,
            input_rows: Some(10),
            success: true,
            replay: false,
            parts: [40, 10, 0, 0, rest_sum, 0],
            rest_breakdown: bd,
            first_frame_ns: Some(77),
            skew: None,
        };
        stage.slowest = vec![att.clone()];
        stage.detail = vec![att];
        tails.stages.insert(1, stage);
        let profile = ExecutionProfile {
            root: Some(ExecutionProfileNode {
                kind: ProfileOperatorKind::Other,
                rf_meta: Default::default(),
                metrics: Default::default(),
                children: Vec::new(),
                operator: "Root".into(),
            }),
            query_timing: Some(goose_exec::metrics::QueryTiming {
                planning_ns: 1_000,
                open_job_ns: 200,
                final_stage_ns: 500,
                result_collect_ns: 50,
                clear_job_ns: 150,
                post_exec_ns: 25,
            }),
            task_tails: Some(tails),
            shuffle: Some(ShuffleProfile::default()),
            ..Default::default()
        };
        let root = goose_control::execution_profile_to_dto(&profile).unwrap();
        let qt = root.query_timing_ns.expect("query_timing_ns present");
        assert_eq!(qt.planning_ns, 1_000);
        assert_eq!(qt.clear_job_ns, 150);
        let st = &root.shuffle.unwrap().stages[0];
        assert_eq!(st["is_root"], true);
        assert!(st["rest_breakdown"].is_object());
        let att = &st["details"][0];
        assert_eq!(att["first_frame_ns"], 77);
        let bd_json = att["rest_breakdown"].as_object().unwrap();
        let sum: u64 = bd_json.values().map(|v| v.as_u64().unwrap()).sum();
        assert_eq!(sum, att["phase_ns"][4].as_u64().unwrap());
    }
}
