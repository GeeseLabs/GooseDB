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

use api::profile::samples::*;
use goose_cli::test_utils as api;
use serde_json::json;

#[test]
fn filters_half_open_query_window_with_matching_stack_rows() {
    let mut table = json!({"time":[1,2,3,4],"stack":[10,20,30,40],
        "threadCPUDelta":[4,4,5,7],"weight":[1,1,1,1],"length":4,"weightType":"samples"});
    assert_eq!(retain_samples(&mut table, 2.0, 4.0).unwrap(), (2, 2));
    assert_eq!(
        table,
        json!({"time":[2,3],"stack":[20,30],"threadCPUDelta":[null,5],
        "weight":[1,1],"length":2,"weightType":"samples"})
    );
    assert_eq!(id(&json!("123.1")), Some(123));
}
