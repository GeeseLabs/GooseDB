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

use api::profile::export::memory::*;
use api::profile::memory::MemoryCapture;
use goose_cli::test_utils as api;

#[test]
fn computes_peak_breakdown_warning_and_active_operators() {
    let dir = tempfile::tempdir().unwrap();
    let trace_path = dir.path().join("trace.json");
    std::fs::write(
        &trace_path,
        r#"{
            "traceEvents": [
                {"ph":"X","name":"HashAgg","cat":"compute","pid":42,"tid":1,"ts":10000.0,"dur":20000.0,"args":{"operator_id":7,"phase":"radix_finalize"}},
                {"ph":"X","name":"HashAgg","cat":"compute","pid":42,"tid":2,"ts":12000.0,"dur":18000.0,"args":{"operator_id":7,"phase":"radix_finalize"}},
                {"ph":"X","name":"Scan","cat":"compute","pid":42,"tid":3,"ts":0.0,"dur":5000.0,"args":{"operator_id":1}}
            ],
            "dropped": 0
        }"#,
    )
    .unwrap();

    let mib = 1024 * 1024;
    let capture: MemoryCapture = serde_json::from_value(serde_json::json!({
        "pid":42,"interval_ms":15,"vm_hwm_bytes":1100*mib,
        "samples":[
           {"t_ns":2_000_000,"rss_bytes":200*mib,"allocated_bytes":120*mib,"active_bytes":130*mib,"resident_bytes":150*mib,"retained_bytes":300*mib,"mapped_bytes":160*mib},
           {"t_ns":15_000_000,"rss_bytes":1000*mib,"allocated_bytes":600*mib,"active_bytes":650*mib,"resident_bytes":820*mib,"retained_bytes":1200*mib,"mapped_bytes":900*mib}
        ]
    })).unwrap();
    let report = build_report(capture, 42, 30_000.0, &trace_path).unwrap();
    assert!(report.between_samples_warning);
    assert_eq!(report.vm_hwm_gap_pct, Some(10.0));
    let peak = report.peak_rss.as_ref().unwrap();
    assert_eq!(peak.t_us, 15_000.0);
    let bd = peak.breakdown.as_ref().unwrap();
    assert_eq!(bd.allocated_bytes, 600 * mib);
    assert_eq!(bd.slab_overhead_bytes, 50 * mib);
    assert_eq!(bd.dirty_pages_bytes, 170 * mib);
    assert_eq!(bd.non_jemalloc_rss_bytes, 180 * mib);
    assert_eq!(peak.active_operators.len(), 1);
    assert_eq!(peak.active_operators[0].operator, "HashAgg");
    assert_eq!(
        peak.active_operators[0].phase.as_deref(),
        Some("radix_finalize")
    );
    assert_eq!(peak.active_operators[0].threads, 2);

    // Wrong PID is rejected.
    let wrong = serde_json::from_value(serde_json::json!({"pid":99,"interval_ms":15,"samples":[]}))
        .unwrap();
    assert!(build_report(wrong, 42, 30_000.0, &trace_path).is_err());
}
