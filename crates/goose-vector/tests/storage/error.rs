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

use exn::Exn;
use goose_vector::error::VectorError;
use goose_vector::error::report_from_exn_frame;

#[test]
fn long_outer_frame_still_preserves_inner_root_cause() {
    let root = Exn::new(VectorError::data_corruption("inner root cause: bad page"));
    let long_outer = format!("outer wrapper: {}", "x".repeat(800));
    let wrapped = root.raise(VectorError::data_corruption(long_outer));

    let report = report_from_exn_frame(wrapped.code, wrapped.message.clone(), wrapped.frame());
    assert!(report.truncated);
    assert_eq!(report.causes.len(), 2);
    assert!(report.causes[0].message.starts_with("outer wrapper:"));
    assert!(
        report.causes[1]
            .message
            .contains("inner root cause: bad page")
    );
}
