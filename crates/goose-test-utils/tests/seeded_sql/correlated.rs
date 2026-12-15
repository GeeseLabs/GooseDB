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

use super::*;

type Row = (Option<i64>, Option<i64>);

fn rows(rng: &mut SplitMixRng) -> Vec<Row> {
    let value = |rng: &mut SplitMixRng| match rng.gen_range(0, 8) {
        0 | 1 => None,
        n => Some(n as i64 - 5),
    };
    (0..rng.gen_range(1, 12))
        .map(|_| (value(rng), value(rng)))
        .collect()
}

fn relation(rows: &[Row], alias: &str) -> String {
    let literal =
        |v: Option<i64>| v.map_or_else(|| "CAST(NULL AS BIGINT)".into(), |x| x.to_string());
    let tuples: Vec<_> = rows
        .iter()
        .map(|&(k, v)| format!("({},{})", literal(k), literal(v)))
        .collect();
    format!("(VALUES {}) {alias}(k,v)", tuples.join(","))
}

#[test]
fn correlated_subqueries_match_per_outer_row_evaluation() {
    let start = setting("GOOSE_SQL_TEST_SEED", 0);
    let ctx = SessionContext::new();
    for offset in 0..setting("GOOSE_SQL_TEST_CASES", 12) {
        let seed = start.wrapping_add(offset);
        let mut rng = SplitMixRng::new(seed ^ 0x98d7_bb01);
        let mut outer = rows(&mut rng);
        let mut inner = rows(&mut rng);
        outer.extend([
            (Some(42), Some(1)),
            (Some(42), Some(1)),
            (Some(43), None),
            (None, None),
        ]);
        inner.extend([(Some(42), Some(1)), (Some(42), None), (None, Some(2))]);
        let inclusive = rng.gen_range(0, 2) != 0;
        let op = if inclusive { "<=" } else { "=" };
        let rhs = format!("FROM {} WHERE i.k {op} o.k", relation(&inner, "i"));
        let comparison = rng.gen_range(0, 6);
        let symbol = ["=", "<>", "<", "<=", ">", ">="][comparison as usize];
        let sql = format!(
            "SELECT o.k, o.v, EXISTS (SELECT 1 {rhs}), o.v IN (SELECT i.v {rhs}),
             (SELECT COUNT(i.v) {rhs}), (SELECT MIN(i.v) {rhs}),
             o.v {symbol} ANY (SELECT i.v {rhs}), o.v {symbol} ALL (SELECT i.v {rhs}),
             (SELECT MAX(g.n) FROM (SELECT COUNT(*) n {rhs}) g)
             FROM {}",
            relation(&outer, "o")
        );
        let case = Case {
            seed,
            drivers: ctx.config().num_drivers,
            sql,
        };
        let query = case.checked(ctx.fixture_query(&case.sql));
        let mut actual = case.checked(concat_batches_to_rows(
            Arc::new(query.schema()),
            &case.checked(query.collect()),
        ));
        let integer = |x: Option<i64>| {
            x.map_or(
                ScalarValue::Null(goose_types::DataType::Int64),
                ScalarValue::Int64,
            )
        };
        let mut expected = Vec::new();
        for &(k, v) in &outer {
            let values: Vec<_> = inner
                .iter()
                .filter(|(inner_key, _)| match (*inner_key, k) {
                    (Some(a), Some(b)) if inclusive => a <= b,
                    (Some(a), Some(b)) => a == b,
                    _ => false,
                })
                .map(|&(_, v)| v)
                .collect();
            let is_member = if v.is_some() && values.contains(&v) {
                ScalarValue::Boolean(true)
            } else if !values.is_empty() && (v.is_none() || values.contains(&None)) {
                ScalarValue::Null(goose_types::DataType::Boolean)
            } else {
                ScalarValue::Boolean(false)
            };
            let comparisons: Vec<_> = values
                .iter()
                .map(|&item| {
                    v.zip(item).map(|(left, right)| match comparison {
                        0 => left == right,
                        1 => left != right,
                        2 => left < right,
                        3 => left <= right,
                        4 => left > right,
                        _ => left >= right,
                    })
                })
                .collect();
            let quantified = |all: bool| {
                if comparisons.contains(&Some(!all)) {
                    ScalarValue::Boolean(!all)
                } else if comparisons.contains(&None) {
                    ScalarValue::Null(goose_types::DataType::Boolean)
                } else {
                    ScalarValue::Boolean(all)
                }
            };
            expected.push(vec![
                integer(k),
                integer(v),
                ScalarValue::Boolean(!values.is_empty()),
                is_member,
                ScalarValue::Int64(values.iter().flatten().count() as i64),
                integer(values.iter().flatten().min().copied()),
                quantified(false),
                quantified(true),
                integer(Some(values.len() as i64)),
            ]);
        }
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected, "seed {seed}\n{}", case.sql);
    }
}

#[test]
fn correlated_union_and_window_match_per_binding_rows() {
    let ctx = SessionContext::new();
    let start = setting("GOOSE_SQL_TEST_SEED", 0);
    for offset in 0..setting("GOOSE_SQL_TEST_CASES", 12) {
        let seed = start.wrapping_add(offset);
        let mut rng = SplitMixRng::new(seed ^ 0xa733_8c5b);
        let mut outer = rows(&mut rng);
        outer.extend([(Some(1), None), (Some(1), None), (None, None)]);
        let mut inner = rows(&mut rng);
        inner.extend([(Some(1), Some(2)), (Some(1), Some(2)), (Some(1), None)]);
        let comparison = (seed % 6) as usize;
        let op = ["=", "<>", "<", "<=", ">", ">="][comparison];
        let all = (seed / 6).is_multiple_of(2);
        let union = if all { "UNION ALL" } else { "UNION" };
        let rank = rng.gen_range(1, 4) as usize;

        let sql = format!(
            "WITH i AS (SELECT * FROM {}), o AS (SELECT * FROM {})
             SELECT o.k,
               (SELECT COUNT(*) FROM (
                  SELECT v FROM i WHERE i.k {op} o.k {union}
                  SELECT k FROM i WHERE i.v {op} o.k
                ) u),
               (SELECT v FROM (
                  SELECT v, ROW_NUMBER() OVER (ORDER BY v NULLS LAST) AS pos
                  FROM i WHERE i.k {op} o.k
                ) w WHERE pos={rank})
             FROM o",
            relation(&inner, "i0"),
            relation(&outer, "o0")
        );
        let case = Case {
            seed,
            drivers: ctx.config().num_drivers,
            sql,
        };
        let query = case.checked(ctx.fixture_query(&case.sql));
        let mut actual = case.checked(concat_batches_to_rows(
            Arc::new(query.schema()),
            &case.checked(query.collect()),
        ));
        let integer = |v: Option<i64>| {
            v.map_or(
                ScalarValue::Null(goose_types::DataType::Int64),
                ScalarValue::Int64,
            )
        };
        let mut expected = Vec::new();
        for &(key, _) in &outer {
            let matches = |input: Option<i64>| {
                input.zip(key).is_some_and(|(a, b)| match comparison {
                    0 => a == b,
                    1 => a != b,
                    2 => a < b,
                    3 => a <= b,
                    4 => a > b,
                    _ => a >= b,
                })
            };
            let mut ranked: Vec<_> = inner
                .iter()
                .filter(|(k, _)| matches(*k))
                .map(|&(_, v)| v)
                .collect();
            let mut set = ranked.clone();
            set.extend(inner.iter().filter(|(_, v)| matches(*v)).map(|&(k, _)| k));
            if !all {
                set.sort_unstable();
                set.dedup();
            }
            ranked.sort_unstable_by_key(|v| (v.is_none(), *v));
            expected.push(vec![
                integer(key),
                integer(Some(set.len() as i64)),
                integer(ranked.get(rank - 1).copied().flatten()),
            ]);
        }
        expected.sort();
        actual.sort();
        assert_eq!(actual, expected, "seed {seed}\n{}", case.sql);
    }
}
