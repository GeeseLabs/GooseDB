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

use goose_control::ControlError;
use goose_control::http_server::query::*;
use serde_json::Value;
use serde_json::json;

#[test]
fn compact_error_bounds_escaped_utf8_and_preserves_the_hint() {
    let text = "錯\"\\\t".repeat(384);
    let hint = "値\"".repeat(50);
    let err = ControlError::invalid_sql(format!("{text}. Did you mean '{hint}'?"));
    let response = error(&err);
    assert!(response.body.len() < 1024);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    let message = body["error"]["message"].as_str().unwrap();
    assert!(!message.is_empty() && text.starts_with(message));
    assert_eq!(body["error"]["suggestions"], json!([hint]));
}
