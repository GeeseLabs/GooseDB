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

//! Verify the bound plan, the plan after every rule that changes it, and the optimizer
//! output for each TPC-H and TPC-DS query on one and sixteen workers. Release builds
//! check each rule here; debug builds also stop at the first rule that breaks the plan.

use std::thread;

use goose_exec::ExecutionConfig;
use goose_io::sample::lookup_sample_query;
use goose_ir::GlobalContext;
use goose_ir::variant::parse_json;
use goose_optimizer::Optimizer;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;

use crate::real_stats_plans::RealStatsCatalog;

/// The first violation for one query and topology, without process-global column IDs.
fn first_violation(
    catalog: &RealStatsCatalog,
    id: &str,
    sql: &str,
    workers: usize,
) -> Option<String> {
    let SqlStatement::Query(logical) =
        sql_to_plan(sql, catalog).unwrap_or_else(|e| panic!("{id} bind: {e}"))
    else {
        panic!("{id} expected a query");
    };
    if let Err(e) = verify_plan(&logical, Phase::Bound) {
        return Some(format!("<bound>: {e}"));
    }
    let config = ExecutionConfig::default();
    let mut found = None;
    let optimized =
        Optimizer::for_worker_pool(workers, config.effective_broadcast_threshold_bytes(workers))
            .optimize_with_observer(logical, Some(catalog), |_, rule, changed, plan| {
                if changed
                    && found.is_none()
                    && let Err(e) = verify_plan(plan, Phase::Bound)
                {
                    found = Some(format!("{rule}: {e}"));
                }
            });
    if found.is_some() {
        return found;
    }
    match optimized {
        Err(e) => Some(
            e.to_string()
                .lines()
                .next()
                .unwrap_or_default()
                .replace("Optimizer rule ", "")
                .replace(" produced an invalid plan", ""),
        ),
        Ok(plan) => verify_plan(&plan, Phase::Optimized)
            .err()
            .map(|e| format!("<optimized>: {e}")),
    }
}

fn check_suite(catalog: &RealStatsCatalog, queries: &[(String, &str)]) {
    // Deeply nested subqueries need more than the test harness stack.
    let threads = GlobalContext::current().available_parallelism().min(4);
    let found: Vec<String> = thread::scope(|scope| {
        let handles: Vec<_> = queries
            .chunks(queries.len().div_ceil(threads))
            .map(|chunk| {
                thread::Builder::new()
                    .stack_size(16 * 1024 * 1024)
                    .spawn_scoped(scope, move || {
                        let mut found = Vec::new();
                        for (id, sql) in chunk {
                            for workers in [1, 16] {
                                if let Some(v) = first_violation(catalog, id, sql, workers) {
                                    found.push(format!("{id} w={workers} {v}"));
                                }
                            }
                        }
                        found
                    })
                    .unwrap()
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|handle| handle.join().unwrap())
            .collect()
    });
    assert!(
        found.is_empty(),
        "plan verification failed:\n{}",
        found.join("\n")
    );
}

#[test]
fn tpch_plans_verify_after_every_rule() {
    let catalog = RealStatsCatalog::load(
        include_str!("../../../../tests/optimizer/real_stats/tpch_sf1_stats.json"),
        8,
    );
    let queries: Vec<_> = (1..=22)
        .map(|n| (format!("Q{n:02}"), lookup_sample_query("tpch", n).unwrap()))
        .collect();
    check_suite(&catalog, &queries);
}

#[test]
fn tpcds_plans_verify_after_every_rule() {
    let catalog = RealStatsCatalog::load(
        include_str!("../../../../tests/optimizer/real_stats/tpcds_sf1_stats.json"),
        24,
    );
    let queries = parse_json(include_str!(
        "../../../../tests/optimizer/real_stats/tpcds_99_queries.json"
    ))
    .unwrap();
    let queries = queries.as_ref().as_object().unwrap();
    let ordered: Vec<_> = (1..=99)
        .map(|n| {
            let id = format!("DS{n:02}");
            let sql = queries.get(&id).and_then(|q| q.as_str()).unwrap();
            (id, sql)
        })
        .collect();
    check_suite(&catalog, &ordered);
}
