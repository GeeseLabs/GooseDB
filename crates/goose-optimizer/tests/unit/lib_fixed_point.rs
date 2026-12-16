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

use goose_ir::col;
use goose_ir::lit;
use goose_optimizer::test_utils::filter;
use goose_optimizer::test_utils::inner_join;
use goose_optimizer::test_utils::scan;

#[test]
fn ordered_join_filters_reach_a_fixed_point() {
    let join = inner_join(
        scan("l", &["a", "b"]),
        scan("r", &["k"]),
        vec![(col("a"), col("k"))],
    );
    crate::assert_converges(&filter(
        join,
        col("a").lt(col("b")).and(col("b").lte(lit(10i64))),
    ));
}
