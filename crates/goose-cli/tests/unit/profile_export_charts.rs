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

use api::profile::export::charts::*;
use goose_cli::test_utils as api;

#[test]
fn flame_accepts_linux_samply_exec_generation_pid_and_rejects_mismatched_pid() {
    let make_cpu = |pid_json: &str| -> CpuProfile {
        serde_json::from_str(&format!(
            r#"{{
                "libs": [],
                "threads": [{{
                    "pid": {pid_json},
                    "samples": {{ "stack": [0] }},
                    "stackTable": {{ "frame": [0], "prefix": [null] }},
                    "frameTable": {{ "func": [0] }},
                    "funcTable": {{ "name": [0], "resource": [-1] }},
                    "resourceTable": {{ "lib": [] }},
                    "stringArray": ["goose::exec"]
                }}]
            }}"#
        ))
        .unwrap()
    };

    // Linux `perf record` + `samply import` emits `<pid>.1` after exec().
    let chart = flame(make_cpu(r#""3787571.1""#), 3787571).unwrap();
    assert_eq!(chart.extent, 1.0);
    assert_eq!(chart.lanes.len(), 1);

    // Plain integer and string PIDs still accepted.
    assert_eq!(flame(make_cpu("3787571"), 3787571).unwrap().extent, 1.0);
    assert_eq!(
        flame(make_cpu(r#""3787571""#), 3787571).unwrap().extent,
        1.0
    );

    // Different PID or malformed suffix is rejected.
    assert!(flame(make_cpu(r#""9999999.1""#), 3787571).is_err());
    assert!(flame(make_cpu(r#""3787571.abc""#), 3787571).is_err());
    assert!(flame(make_cpu(r#""3787571.1.2""#), 3787571).is_err());
}
