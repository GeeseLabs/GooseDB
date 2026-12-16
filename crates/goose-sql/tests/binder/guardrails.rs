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

use goose_sql::validate_sql_syntax;

#[test]
fn from_first_after_query_prefixes() {
    for sql in [
        "EXPLAIN ANALYZE FROM tbl WHERE x = 1",
        "EXPLAIN VERBOSE FROM tbl WHERE x = 1",
        "CREATE TABLE out_table AS FROM tbl WHERE x = 1",
        "WITH c(x) AS (SELECT coalesce((1), 2)) FROM c WHERE x > 0",
    ] {
        validate_sql_syntax(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }
    assert!(validate_sql_syntax("SELECT (2) FROM a WHERE x IS DISTINCT FROM 3").is_ok());
}
