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

//! Ungrouped `COUNT(DISTINCT x)` over many distinct keys is planned as a
//! grouping on `x` followed by a count. Results must match the per-driver
//! distinct sets it replaces.

use std::collections::HashSet;

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_ir::ScalarValue;

const ROWS: i64 = 300_000;
const KEYS: i64 = 100_000;

fn count(config: &ExecutionConfig, sql: &str) -> ScalarValue {
    let db = Database::from_context(SessionContext::with_config(config.clone()));
    let (batches, _) = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"))
        .collect_with_profile()
        .unwrap_or_else(|e| panic!("collect failed ({sql}): {e}"));
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|row| dense.columns[0].get_scalar(row))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(rows.len(), 1, "one row expected for {sql}");
    rows.into_iter().next().unwrap()
}

#[test]
fn ungrouped_count_distinct_matches_distinct_sets() {
    let nullable = format!(
        "SELECT COUNT(DISTINCT v) FROM (
            SELECT CASE WHEN value % 7 = 0 THEN NULL ELSE value % {KEYS} END AS v
            FROM generate_series(1, {ROWS}) t(value)
        )"
    );
    let expected_nullable = (1..=ROWS)
        .filter(|v| v % 7 != 0)
        .map(|v| v % KEYS)
        .collect::<HashSet<_>>()
        .len() as i64;
    let empty = format!(
        "SELECT COUNT(DISTINCT value) FROM generate_series(1, {ROWS}) t(value) WHERE value < 0"
    );
    // (query, expected count, whether the estimate selects the grouped plan)
    let cases = [
        (nullable.as_str(), expected_nullable, true),
        (empty.as_str(), 0, true),
        (
            "SELECT COUNT(DISTINCT value) FROM generate_series(1, 300000) t(value)",
            ROWS,
            true,
        ),
        (
            "SELECT COUNT(DISTINCT value) FROM generate_series(1, 1000) t(value)",
            1000,
            false,
        ),
    ];
    for drivers in [1, 4] {
        let rewritten = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(1024);
        let generic = rewritten
            .clone()
            .with_disabled_fast_paths(FastPathSet::default().with(FastPath::AggPairCount));
        for (sql, expected, rewritten_plan) in cases {
            for config in [&rewritten, &generic] {
                let before = config.fast_paths.selections();
                assert_eq!(
                    count(config, sql),
                    ScalarValue::Int64(expected),
                    "drivers={drivers} sql={sql}"
                );
                let selected = config
                    .fast_paths
                    .selections()
                    .since(&before)
                    .contains(FastPath::AggPairCount);
                assert_eq!(
                    selected,
                    rewritten_plan && std::ptr::eq(config, &rewritten),
                    "drivers={drivers} sql={sql}"
                );
            }
        }
    }
}
