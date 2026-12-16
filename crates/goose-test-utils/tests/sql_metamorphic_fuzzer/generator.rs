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

//! Deterministic seeded SQL generator covering high-risk logical optimizer rule combinations.

use goose_test_utils::fixtures::SplitMixRng;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum QueryFamily {
    MultiJoin,
    ScalarAlgebra3VL,
    Subqueries,
    AggDistinctHaving,
    WindowQualify,
    SetOps,
    MultiRefCteAndFallible,
    OrderLimitOffset,
    CombinedPipeline,
}

impl QueryFamily {
    pub const ALL: &'static [Self] = &[
        Self::MultiJoin,
        Self::ScalarAlgebra3VL,
        Self::Subqueries,
        Self::AggDistinctHaving,
        Self::WindowQualify,
        Self::SetOps,
        Self::MultiRefCteAndFallible,
        Self::OrderLimitOffset,
        Self::CombinedPipeline,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::MultiJoin => "multi_join",
            Self::ScalarAlgebra3VL => "scalar_3vl",
            Self::Subqueries => "subqueries",
            Self::AggDistinctHaving => "agg_distinct_having",
            Self::WindowQualify => "window_qualify",
            Self::SetOps => "set_ops",
            Self::MultiRefCteAndFallible => "cte_and_fallible",
            Self::OrderLimitOffset => "order_limit_offset",
            Self::CombinedPipeline => "combined_pipeline",
        }
    }
}

#[derive(Debug, Clone)]
pub struct GeneratedQuery {
    pub seed: u64,
    pub family: QueryFamily,
    pub sql: String,
    /// Optional semantically equivalent SQL rewrite for metamorphic comparison.
    pub metamorphic_sql: Option<String>,
    /// True when the query contains a guarded fallible expression (`100 / v`, `CAST(s AS BIGINT)`)
    /// where short-circuiting matters (skip non-short-circuiting row interpreter on those).
    pub has_fallible_short_circuit: bool,
}

fn pick<'a, T>(rng: &mut SplitMixRng, items: &'a [T]) -> &'a T {
    &items[rng.gen_range(0, items.len() as u64) as usize]
}

fn pick_table(rng: &mut SplitMixRng) -> &'static str {
    // Weight non-empty tables higher while still hitting `t_empty` regularly.
    match rng.gen_range(0, 12) {
        0 => "t_empty",
        1..=3 => "t0",
        4..=6 => "t1",
        7..=9 => "t2",
        _ => "t3",
    }
}

fn int_lit(rng: &mut SplitMixRng) -> String {
    match rng.gen_range(0, 9) {
        0 => "CAST(NULL AS BIGINT)".into(),
        1 => "0".into(),
        2 => "-1".into(),
        3 => "1".into(),
        4 => "2".into(),
        5 => "3".into(),
        6 => "5".into(),
        7 => "10".into(),
        _ => "-5".into(),
    }
}

fn float_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(
        rng,
        &["0.0", "-0.0", "1.5", "-1.5", "2.5", "CAST(NULL AS DOUBLE)"],
    )
}

fn str_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(
        rng,
        &["'a'", "'b'", "'0'", "'1'", "''", "CAST(NULL AS VARCHAR)"],
    )
}

fn cmp_op(rng: &mut SplitMixRng) -> &'static str {
    pick(rng, &["=", "<>", "<", "<=", ">", ">="])
}

/// Generates a rich 3VL predicate over one or more table aliases (`a`, `b`, ...).
fn gen_predicate(rng: &mut SplitMixRng, aliases: &[&str], depth: usize) -> String {
    if depth > 0 {
        match rng.gen_range(0, 6) {
            0 => {
                let l = gen_predicate(rng, aliases, depth - 1);
                let r = gen_predicate(rng, aliases, depth - 1);
                return format!("({l} AND {r})");
            }
            1 => {
                let l = gen_predicate(rng, aliases, depth - 1);
                let r = gen_predicate(rng, aliases, depth - 1);
                return format!("({l} OR {r})");
            }
            2 => {
                let inner = gen_predicate(rng, aliases, depth - 1);
                return format!("(NOT ({inner}))");
            }
            3 => {
                // Common-factor disjunction `(p AND q) OR (p AND r)` to stress
                // equivalence/factoring.
                let p = gen_predicate(rng, aliases, 0);
                let q = gen_predicate(rng, aliases, 0);
                let r = gen_predicate(rng, aliases, 0);
                return format!("(({p} AND {q}) OR ({p} AND {r}))");
            }
            _ => {}
        }
    }

    let a = *pick(rng, aliases);
    let b = *pick(rng, aliases);
    match rng.gen_range(0, 35) {
        0 => format!("{a}.k {} {}", cmp_op(rng), int_lit(rng)),
        1 => format!("{} {} {a}.v", int_lit(rng), cmp_op(rng)), // constant on left
        2 => format!("{a}.k = {b}.k"),
        3 => format!("{a}.v {} {b}.v", cmp_op(rng)),
        4 => format!("{a}.k IS NULL"),
        5 => format!("{a}.v IS NOT NULL"),
        6 => format!("{a}.k IS DISTINCT FROM {}", int_lit(rng)),
        7 => format!("{a}.k IS NOT DISTINCT FROM {b}.k"),
        8 => format!(
            "{a}.k IN ({}, {}, {})",
            int_lit(rng),
            int_lit(rng),
            int_lit(rng)
        ),
        9 => format!("{a}.k NOT IN ({}, {})", int_lit(rng), int_lit(rng)),
        10 => format!("{a}.v BETWEEN {} AND {}", int_lit(rng), int_lit(rng)),
        11 => format!("{a}.f {} {}", cmp_op(rng), float_lit(rng)),
        12 => format!("{a}.f = {a}.f"), // false on NaN, NULL on NULL
        13 => format!("{a}.f = -0.0"),
        14 => format!("{a}.s {} {}", cmp_op(rng), str_lit(rng)),
        15 => format!("COALESCE({a}.k, {a}.v, 0) {} {}", cmp_op(rng), int_lit(rng)),
        16 => format!(
            "(CASE WHEN {a}.b THEN {a}.k ELSE {a}.v END) {} {}",
            cmp_op(rng),
            int_lit(rng)
        ),
        17 => format!("({a}.v + 0) {} ({b}.v * 1)", cmp_op(rng)),
        18 => format!("({a}.v * 0) = 0"), // NULL when v IS NULL, 0 otherwise
        19 => format!("{a}.b IS NOT DISTINCT FROM TRUE"),
        20 => format!("({a}.k IS NULL OR {a}.v > 0)"),
        21 => format!("(COALESCE({a}.k, 0) = 0)"),
        22 => format!("({a}.k + 1 = {b}.k)"), // arithmetic offset equivalence
        23 => format!("({a}.f = {b}.f)"),     // float -0.0/0.0/NaN equivalence
        24 => format!("(NOT ({a}.v = {}))", int_lit(rng)), // 3VL negated equality (preserves NULL)
        25 => format!("(CAST({a}.k AS DOUBLE) = {b}.f)"), // mixed int/float cast
        26 => format!("({a}.b OR NOT {a}.b)"), // 3VL excluded middle (NULL when b IS NULL)
        27 => format!("(NULLIF({a}.k, 1) IS NULL)"), // NULLIF NULL-folding trap
        28 => format!("(CASE WHEN {a}.k = 1 THEN TRUE WHEN {a}.k = 2 THEN FALSE END)"), /* implicit ELSE NULL */
        29 => format!("({a}.k NOT IN (1, CAST(NULL AS BIGINT)))"), // NULL in NOT IN list
        30 => format!("({a}.k BETWEEN 3 AND 1)"),                  // inverted BETWEEN bounds
        31 => format!("({a}.f IS NOT DISTINCT FROM {b}.f)"),       // NaN / NULL distinctness
        32 => format!("({a}.f IS DISTINCT FROM {b}.f)"),
        33 => format!("({a}.s LIKE '{}')", *pick(rng, &["a%", "%0", "_", "%"])),
        _ => format!("({a}.k = {a}.k OR {a}.b IS NOT DISTINCT FROM FALSE)"),
    }
}

fn gen_scalar_expr(rng: &mut SplitMixRng, alias: &str) -> String {
    match rng.gen_range(0, 10) {
        0 => format!("{alias}.id"),
        1 => format!("{alias}.k"),
        2 => format!("{alias}.v + 0"),
        3 => format!("{alias}.v * 1"),
        4 => format!("{alias}.v - {alias}.v"),
        5 => format!("COALESCE({alias}.k, {alias}.v, -9)"),
        6 => format!("CASE WHEN {alias}.k IS NULL THEN -1 ELSE {alias}.k + 1 END"),
        7 => format!("CASE WHEN {alias}.f = 0.0 THEN 0.0 ELSE {alias}.f END"),
        8 => format!("COALESCE({alias}.s, 'null')"),
        _ => format!("({alias}.k + COALESCE({alias}.v, 0))"),
    }
}

fn gen_join_clause(
    rng: &mut SplitMixRng,
    left_aliases: &[&str],
    right_alias: &str,
    allow_semi_anti: bool,
) -> (String, bool) {
    let join_kind = if allow_semi_anti {
        match rng.gen_range(0, 7) {
            0 | 1 => "INNER JOIN",
            2 => "LEFT JOIN",
            3 => "RIGHT JOIN",
            4 => "FULL JOIN",
            5 => "LEFT SEMI JOIN",
            _ => "LEFT ANTI JOIN",
        }
    } else {
        match rng.gen_range(0, 5) {
            0 | 1 => "INNER JOIN",
            2 => "LEFT JOIN",
            3 => "RIGHT JOIN",
            _ => "FULL JOIN",
        }
    };
    let is_semi_anti = join_kind.contains("SEMI") || join_kind.contains("ANTI");
    let right_tbl = pick_table(rng);
    let left_a = *pick(rng, left_aliases);

    let on_cond = match rng.gen_range(0, 13) {
        0 | 1 => format!("{left_a}.k = {right_alias}.k"),
        2 => format!(
            "{left_a}.k = {right_alias}.k AND {left_a}.v {} {right_alias}.v",
            *pick(rng, &["<", ">", "<>", "<="])
        ),
        3 => format!("{left_a}.id = {right_alias}.k"),
        4 => format!("({left_a}.k = {right_alias}.k OR {left_a}.s = {right_alias}.s)"),
        5 => format!("{left_a}.k IS NOT DISTINCT FROM {right_alias}.k"),
        6 => format!(
            "{left_a}.k = {right_alias}.k AND {}",
            gen_predicate(rng, &[left_a, right_alias], 0)
        ),
        7 => format!("{left_a}.k + 1 = {right_alias}.k"),
        8 => format!("{left_a}.f = {right_alias}.f"),
        // Left-side / both-side filters inside OUTER JOIN ON (must NOT push into preserved side!).
        9 => format!("{left_a}.k = {right_alias}.k AND {left_a}.v > 0"),
        10 => format!("{left_a}.k = {right_alias}.k AND {left_a}.v > 0 AND {right_alias}.v >= 0"),
        11 => format!("COALESCE({left_a}.k, -1) = COALESCE({right_alias}.k, -1)"),
        _ => format!(
            "{left_a}.v {} {right_alias}.v",
            *pick(rng, &["<", ">", "<>"])
        ),
    };
    (
        format!("{join_kind} {right_tbl} AS {right_alias} ON {on_cond}"),
        is_semi_anti,
    )
}

fn gen_multi_join(rng: &mut SplitMixRng) -> (String, Option<String>, bool) {
    match rng.gen_range(0, 10) {
        0 => {
            // Self-join + DISTINCT / existential pattern (stresses ExistentialSelfJoin &
            // CommonSubplans).
            let tbl = pick_table(rng);
            let j = *pick(rng, &["INNER JOIN", "LEFT JOIN", "FULL JOIN"]);
            let p = gen_predicate(rng, &["a", "b"], 1);
            let select_list = match rng.gen_range(0, 3) {
                0 => "DISTINCT a.k",
                1 => "COUNT(*) AS cnt",
                _ => "DISTINCT a.id, a.k, b.k AS bk",
            };
            let sql = format!(
                "SELECT {select_list} FROM {tbl} AS a {j} {tbl} AS b ON a.k = b.k WHERE {p}"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _sj WHERE 1 = 1");
            return (sql, Some(meta), false);
        }
        1 => {
            // Float -0.0 / +0.0 / NaN equivalence projection trap (substituting a.f <-> b.f or 0.0
            // breaks -0.0).
            let t0 = pick_table(rng);
            let t1 = pick_table(rng);
            let j = *pick(rng, &["INNER JOIN", "LEFT JOIN", "FULL JOIN"]);
            let p = *pick(
                rng,
                &["a.f = 0.0", "b.f = -0.0", "a.f = b.f", "a.f IS NOT NULL"],
            );
            let sql = format!(
                "SELECT a.id AS aid, b.id AS bid, a.f AS af, b.f AS bf \
                 FROM {t0} AS a {j} {t1} AS b ON a.f = b.f WHERE {p}"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _flt WHERE 1 = 1");
            return (sql, Some(meta), false);
        }
        2 => {
            // Chained outer join + COALESCE / IS NULL trap.
            let t0 = pick_table(rng);
            let t1 = pick_table(rng);
            let t2 = pick_table(rng);
            let sql = if rng.gen_range(0, 2) == 0 {
                format!(
                    "SELECT a.id, b.id AS bid, c.id AS cid \
                     FROM {t0} AS a \
                     LEFT JOIN {t1} AS b ON a.k = b.k AND a.v > 0 \
                     LEFT JOIN {t2} AS c ON b.k = c.k \
                     WHERE c.k IS NULL OR b.v > 0"
                )
            } else {
                format!(
                    "SELECT a.id, b.id AS bid, c.id AS cid \
                     FROM {t0} AS a \
                     FULL JOIN {t1} AS b ON a.k = b.k AND a.v >= 0 AND b.v >= 0 \
                     INNER JOIN {t2} AS c ON COALESCE(a.k, b.k) = c.k \
                     WHERE {}",
                    gen_predicate(rng, &["a", "b", "c"], 1)
                )
            };
            let meta = format!("SELECT * FROM ({sql}) AS _coj");
            return (sql, Some(meta), false);
        }
        _ => {}
    }

    let num_tables = rng.gen_range(2, 5) as usize; // 2, 3, or 4 tables
    let all_aliases = ["a", "b", "c", "d"];
    let mut from_sql = format!("{} AS a", pick_table(rng));
    let mut visible: Vec<&str> = vec!["a"];

    for &alias in &all_aliases[1..num_tables] {
        let (clause, is_semi_anti) = gen_join_clause(rng, &visible, alias, true);
        from_sql.push(' ');
        from_sql.push_str(&clause);
        if !is_semi_anti {
            visible.push(alias);
        }
    }

    let depth = rng.gen_range(1, 3) as usize;
    let where_pred = gen_predicate(rng, &visible, depth);
    if rng.gen_range(0, 6) == 0 {
        // 0-column projection pruning over multi-way joins.
        let sql = format!("SELECT COUNT(*) AS cnt FROM {from_sql} WHERE {where_pred}");
        let meta = format!("SELECT COUNT(*) AS cnt FROM {from_sql} WHERE NOT (NOT ({where_pred}))");
        return (sql, Some(meta), false);
    }
    let proj: Vec<String> = visible
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{a}.id AS id_{i}, {a}.k AS k_{i}, {a}.v AS v_{i}"))
        .collect();
    let distinct = if rng.gen_range(0, 4) == 0 {
        "DISTINCT "
    } else {
        ""
    };
    let sql = format!(
        "SELECT {distinct}{} FROM {from_sql} WHERE {where_pred}",
        proj.join(", ")
    );
    let meta = format!(
        "SELECT {distinct}{} FROM {from_sql} WHERE (NOT (NOT ({where_pred}))) AND (1 = 1)",
        proj.join(", ")
    );
    (sql, Some(meta), false)
}

fn gen_scalar_3vl(rng: &mut SplitMixRng) -> (String, Option<String>, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let use_join = rng.gen_range(0, 2) == 0;
    let (from_sql, aliases): (String, Vec<&str>) = if use_join {
        let j = *pick(rng, &["INNER JOIN", "LEFT JOIN"]);
        (
            format!("{t0} AS a {j} {t1} AS b ON a.k = b.k"),
            vec!["a", "b"],
        )
    } else {
        (format!("{t0} AS a"), vec!["a"])
    };
    let e1 = gen_scalar_expr(rng, "a");
    let alias2 = *pick(rng, &aliases);
    let e2 = gen_scalar_expr(rng, alias2);
    let p = gen_predicate(rng, &aliases, 2);
    let sql = format!("SELECT a.id, {e1} AS e1, {e2} AS e2, a.f FROM {from_sql} WHERE {p}");
    let meta = format!("SELECT * FROM ({sql}) AS _wrap WHERE 1 = 1");
    (sql, Some(meta), false)
}

fn gen_subqueries(rng: &mut SplitMixRng) -> (String, Option<String>, bool) {
    let outer_tbl = pick_table(rng);
    let inner_tbl = pick_table(rng);
    let inner_tbl2 = pick_table(rng);

    // 25% targeted scalar/HAVING/CASE-EXISTS subquery traps.
    match rng.gen_range(0, 12) {
        0 => {
            // Same-table scalar aggregate subqueries (exercises MergeSameTableAggregates).
            let p1 = gen_predicate(rng, &["s1"], 0);
            let p2 = gen_predicate(rng, &["s2"], 0);
            let sql = format!(
                "SELECT \
                   (SELECT COUNT(*) FROM {outer_tbl} AS s1 WHERE {p1}) AS c1, \
                   (SELECT SUM(s2.v) FROM {outer_tbl} AS s2 WHERE {p2}) AS s2"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _m_agg");
            return (sql, Some(meta), false);
        }
        1 => {
            // Correlated EXISTS inside CASE WHEN in SELECT list.
            let sql = format!(
                "SELECT a.id, a.k, \
                        CASE WHEN EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.k = a.k AND s.v IS NOT NULL) \
                             THEN 1 ELSE 0 END AS has_match \
                 FROM {outer_tbl} AS a \
                 WHERE {}",
                gen_predicate(rng, &["a"], 1)
            );
            let meta = format!("SELECT * FROM ({sql}) AS _ce");
            return (sql, Some(meta), false);
        }
        2 => {
            // Correlated scalar subquery inside HAVING (count comparison against another table).
            let sql = format!(
                "SELECT a.k, COUNT(*) AS cnt \
                 FROM {outer_tbl} AS a \
                 GROUP BY a.k \
                 HAVING COUNT(*) >= (SELECT COUNT(*) FROM {inner_tbl} AS s WHERE s.k = a.k)"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _sh");
            return (sql, Some(meta), false);
        }
        _ => {}
    }

    let sub_pred = match rng.gen_range(0, 13) {
        0 => format!(
            "EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.k = a.k AND {})",
            gen_predicate(rng, &["s"], 1)
        ),
        1 => format!(
            "NOT EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.k = a.k AND {})",
            gen_predicate(rng, &["s"], 0)
        ),
        2 => format!(
            "a.k IN (SELECT s.k FROM {inner_tbl} AS s WHERE {})",
            gen_predicate(rng, &["s"], 0)
        ),
        3 => format!(
            "a.k NOT IN (SELECT s.k FROM {inner_tbl} AS s WHERE {})",
            gen_predicate(rng, &["s"], 0)
        ),
        4 => {
            format!("a.v > (SELECT COALESCE(MIN(s.v), -100) FROM {inner_tbl} AS s WHERE s.k = a.k)")
        }
        5 => {
            // Classic correlated COUNT(*) == 0 bug trap (must yield 0, not NULL, on empty match).
            format!(
                "(SELECT COUNT(*) FROM {inner_tbl} AS s WHERE s.k = a.k AND {}) {}",
                gen_predicate(rng, &["s"], 0),
                *pick(rng, &["= 0", ">= 1", "< 2"])
            )
        }
        6 => {
            // Disjunctive correlated EXISTS (`OR EXISTS`).
            format!(
                "a.v > 5 OR EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.k = a.k AND s.v IS NOT NULL)"
            )
        }
        7 => {
            // Non-equi correlated scalar aggregate.
            format!(
                "(SELECT COALESCE(SUM(s.v), 0) FROM {inner_tbl} AS s WHERE s.k = a.k AND s.v <= a.v) >= 0"
            )
        }
        8 => {
            // Aggregate membership (`IN (SELECT ... GROUP BY ... HAVING ...)`).
            format!("a.k IN (SELECT s.k FROM {inner_tbl} AS s GROUP BY s.k HAVING COUNT(*) >= 1)")
        }
        10 => {
            // Negated IN subquery (`NOT (a.k IN (...))`) with NULLs in inner & outer.
            format!(
                "NOT (a.k IN (SELECT s.k FROM {inner_tbl} AS s WHERE {}))",
                gen_predicate(rng, &["s"], 0)
            )
        }
        11 => {
            // Uncorrelated empty-table scalar subquery (COUNT=0 vs MAX=NULL).
            "a.v >= COALESCE((SELECT MAX(e.v) FROM t_empty AS e), -100) AND (SELECT COUNT(*) FROM t_empty AS e2) = 0".to_owned()
        }
        _ => format!(
            "EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.k = a.k) AND \
             NOT EXISTS (SELECT 1 FROM {inner_tbl2} AS s2 WHERE s2.v = a.v)"
        ),
    };

    let scalar_sel = match rng.gen_range(0, 4) {
        0 => format!(", (SELECT MAX(s3.v) FROM {inner_tbl2} AS s3 WHERE s3.k = a.k) AS sub_max"),
        1 => format!(", (SELECT COUNT(*) FROM {inner_tbl2} AS s3 WHERE s3.k = a.k) AS sub_cnt"),
        _ => String::new(),
    };
    let extra_pred = if rng.gen_range(0, 2) == 0 {
        format!(" AND {}", gen_predicate(rng, &["a"], 1))
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT a.id, a.k, a.v{scalar_sel} FROM {outer_tbl} AS a WHERE ({sub_pred}){extra_pred}"
    );
    let meta = format!("SELECT * FROM ({sql}) AS _sub_wrap");
    (sql, Some(meta), false)
}

fn gen_agg_distinct_having(rng: &mut SplitMixRng) -> (String, Option<String>, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);

    // 25% outer-join-over-aggregate or dual same-table aggregate join (stresses outer_aggregate &
    // MergeSameTableAggregates).
    match rng.gen_range(0, 8) {
        0 => {
            let j = *pick(rng, &["LEFT JOIN", "FULL JOIN", "INNER JOIN"]);
            let p1 = gen_predicate(rng, &["x"], 0);
            let p2 = gen_predicate(rng, &["y"], 0);
            let sql = format!(
                "WITH g1 AS (SELECT x.k, COUNT(*) AS c1, SUM(x.v) AS s1 FROM {t0} AS x WHERE {p1} GROUP BY x.k), \
                      g2 AS (SELECT y.k, COUNT(*) AS c2, MAX(y.v) AS m2 FROM {t0} AS y WHERE {p2} GROUP BY y.k) \
                 SELECT COALESCE(g1.k, g2.k) AS k, g1.c1, g1.s1, g2.c2, g2.m2 \
                 FROM g1 {j} g2 ON g1.k = g2.k \
                 WHERE g1.c1 IS NULL OR g2.c2 IS NULL OR g1.c1 >= 1"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _oa");
            return (sql, Some(meta), false);
        }
        1 => {
            let p = gen_predicate(rng, &["b"], 0);
            let sql = format!(
                "SELECT a.id, a.k, g.cnt, COALESCE(g.cnt, 0) AS cnt0 \
                 FROM {t0} AS a \
                 LEFT JOIN (SELECT b.k, COUNT(*) AS cnt FROM {t1} AS b WHERE {p} GROUP BY b.k) AS g \
                   ON a.k = g.k \
                 WHERE g.cnt IS NULL OR g.cnt >= 1"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _lja");
            return (sql, Some(meta), false);
        }
        _ => {}
    }

    let (from_sql, aliases): (String, Vec<&str>) = match rng.gen_range(0, 3) {
        0 => (format!("{t0} AS a"), vec!["a"]),
        1 => (
            format!("{t0} AS a INNER JOIN {t1} AS b ON a.k = b.k"),
            vec!["a", "b"],
        ),
        _ => (
            format!("{t0} AS a LEFT JOIN {t1} AS b ON a.k = b.k"),
            vec!["a", "b"],
        ),
    };
    let where_sql = if rng.gen_range(0, 3) != 0 {
        format!(" WHERE {}", gen_predicate(rng, &aliases, 1))
    } else {
        String::new()
    };

    if rng.gen_range(0, 4) == 0 {
        // SELECT DISTINCT path (exercises EagerDistinctPushdown).
        let sql = format!("SELECT DISTINCT a.k, a.s FROM {from_sql}{where_sql}");
        let meta = format!("SELECT DISTINCT k, s FROM ({sql}) AS _d");
        return (sql, Some(meta), false);
    }

    let group_mode = rng.gen_range(0, 5);
    let (group_cols, group_clause) = match group_mode {
        0 => ("a.k".to_owned(), " GROUP BY a.k".to_owned()),
        1 => ("a.k, a.s".to_owned(), " GROUP BY a.k, a.s".to_owned()),
        2 => ("a.id".to_owned(), " GROUP BY a.id".to_owned()), // unique PK key
        3 => ("a.f".to_owned(), " GROUP BY a.f".to_owned()),   // IEEE -0.0/+0.0/NaN grouping
        _ => (String::new(), String::new()),                   // global aggregate
    };
    let agg_exprs = match rng.gen_range(0, 3) {
        0 => "COUNT(*) AS cnt, SUM(a.v) AS sum_v, MIN(a.v) AS min_v",
        1 => "COUNT(a.v) AS cnt_v, COUNT(DISTINCT a.v) AS cnt_dv, MAX(a.k) AS max_k",
        _ => "COUNT(*) AS cnt, SUM(COALESCE(a.v, 0)) AS sum_c",
    };
    let select_list = if group_cols.is_empty() {
        agg_exprs.to_owned()
    } else {
        format!("{group_cols}, {agg_exprs}")
    };
    let having_clause = if !group_clause.is_empty() && rng.gen_range(0, 2) == 0 {
        let first_group_col = match group_mode {
            0 | 1 => "a.k",
            2 => "a.id",
            _ => "a.f",
        };
        match rng.gen_range(0, 3) {
            0 => " HAVING COUNT(*) >= 1".to_owned(),
            1 => format!(
                " HAVING SUM(COALESCE(a.v, 0)) {}",
                *pick(rng, &[">= 0", "< 50", "<> -999"])
            ),
            _ => format!(" HAVING {first_group_col} IS NOT NULL OR COUNT(*) > 1"),
        }
    } else {
        String::new()
    };

    let sql =
        format!("SELECT {select_list} FROM {from_sql}{where_sql}{group_clause}{having_clause}");
    let meta = format!("SELECT * FROM ({sql}) AS _agg_wrap");
    (sql, Some(meta), false)
}

fn gen_window_qualify(rng: &mut SplitMixRng) -> (String, Option<String>, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let from_sql = if rng.gen_range(0, 2) == 0 {
        format!("{t0} AS a")
    } else {
        format!("{t0} AS a LEFT JOIN {t1} AS b ON a.k = b.k")
    };
    let wf = *pick(
        rng,
        &[
            "ROW_NUMBER() OVER (PARTITION BY a.k ORDER BY a.id ASC NULLS LAST)",
            "RANK() OVER (PARTITION BY a.k ORDER BY a.v DESC NULLS LAST, a.id ASC)",
            "DENSE_RANK() OVER (PARTITION BY a.s ORDER BY a.id ASC)",
            "COUNT(*) OVER (PARTITION BY a.k)",
            "SUM(a.v) OVER (PARTITION BY a.k ORDER BY a.id ASC)",
        ],
    );
    let use_qualify = rng.gen_range(0, 2) == 0;
    let where_part = if rng.gen_range(0, 2) == 0 {
        format!(" WHERE {}", gen_predicate(rng, &["a"], 1))
    } else {
        String::new()
    };

    let sql = if use_qualify {
        let qual = match rng.gen_range(0, 3) {
            0 => format!("{wf} <= 2"),
            1 => format!("{wf} = 1 AND a.k IS NOT NULL"),
            _ => format!("{wf} >= 1"),
        };
        format!("SELECT a.id, a.k, a.v, {wf} AS w FROM {from_sql}{where_part} QUALIFY {qual}")
    } else {
        let outer_pred = match rng.gen_range(0, 4) {
            0 => "w <= 2 AND k IS NOT NULL",
            1 => "k IN (1, 2, 3) OR w = 1",
            // Non-partition column filter above window: MUST NOT push `v > 0` below window!
            2 => "k IS NOT NULL AND v > 0",
            _ => "w >= 1 AND (v IS NULL OR v >= -10)",
        };
        format!(
            "SELECT id, k, v, w FROM (\
               SELECT a.id, a.k, a.v, {wf} AS w FROM {from_sql}{where_part}\
             ) AS _win WHERE {outer_pred}"
        )
    };
    (sql, None, false)
}

fn gen_set_ops(rng: &mut SplitMixRng) -> (String, Option<String>, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let t2 = pick_table(rng);
    let op1 = *pick(rng, &["UNION", "UNION ALL", "INTERSECT", "EXCEPT"]);
    let p0 = gen_predicate(rng, &["a"], 1);
    let p1 = gen_predicate(rng, &["b"], 1);
    let b0 = format!("SELECT a.k, a.v FROM {t0} AS a WHERE {p0}");
    let b1 = format!("SELECT b.k, b.v FROM {t1} AS b WHERE {p1}");

    // 25% UNION ALL joined with a third table + outer filter (stresses pushdown across UNION).
    if rng.gen_range(0, 4) == 0 {
        let j = *pick(rng, &["INNER JOIN", "LEFT JOIN"]);
        let p_outer = gen_predicate(rng, &["u", "c"], 1);
        let sql = format!(
            "SELECT u.id, u.k, u.v, c.v AS cv FROM (\
               SELECT a.id, a.k, a.v, a.f, a.s, a.b FROM {t0} AS a WHERE {p0} \
               UNION ALL \
               SELECT b.id, b.k, b.v, b.f, b.s, b.b FROM {t1} AS b WHERE {p1}\
             ) AS u {j} {t2} AS c ON u.k = c.k WHERE {p_outer}"
        );
        let meta = format!("SELECT * FROM ({sql}) AS _uj");
        return (sql, Some(meta), false);
    }

    let core = if rng.gen_range(0, 2) == 0 {
        let op2 = *pick(rng, &["UNION ALL", "UNION", "INTERSECT", "EXCEPT"]);
        let p2 = gen_predicate(rng, &["c"], 0);
        let b2 = format!("SELECT c.k, c.v FROM {t2} AS c WHERE {p2}");
        format!("({b0} {op1} {b1}) {op2} ({b2})")
    } else {
        format!("{b0} {op1} {b1}")
    };

    let outer_pred = match rng.gen_range(0, 3) {
        0 => " WHERE u.k IS NOT NULL",
        1 => " WHERE u.v >= -5 OR u.k = 1",
        _ => "",
    };
    let sql = format!("SELECT u.k, u.v FROM ({core}) AS u{outer_pred}");
    let meta = format!("SELECT k, v FROM ({sql}) AS _su WHERE 1 = 1");
    (sql, Some(meta), false)
}

fn gen_cte_and_fallible(rng: &mut SplitMixRng) -> (String, Option<String>, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);

    // 40% guarded fallible barrier (division by zero or string->int cast).
    if rng.gen_range(0, 5) < 2 {
        let use_div = rng.gen_range(0, 2) == 0;
        if use_div {
            let mat = if rng.gen_range(0, 2) == 0 {
                "MATERIALIZED "
            } else {
                ""
            };
            let sql = match rng.gen_range(0, 3) {
                0 => format!(
                    "WITH c AS {mat}(SELECT a.id, a.k, a.v FROM {t0} AS a WHERE a.v <> 0) \
                     SELECT c.id, 100 / c.v AS q FROM c WHERE c.k IS NOT NULL OR c.id > 0"
                ),
                1 => format!(
                    "SELECT a.id, CASE WHEN a.v <> 0 THEN 100 / a.v ELSE 0 END AS q \
                     FROM {t0} AS a LEFT JOIN {t1} AS b ON a.k = b.k \
                     WHERE a.v IS NULL OR (a.v <> 0 AND 100 / a.v > -50)"
                ),
                _ => format!(
                    "WITH c AS {mat}(SELECT a.id, a.k, a.v FROM {t0} AS a WHERE a.v IS NOT NULL AND a.v <> 0) \
                     SELECT c1.id, 100 / c1.v AS q1, 100 / c2.v AS q2 \
                     FROM c AS c1 INNER JOIN c AS c2 ON c1.k = c2.k WHERE c1.id <= c2.id"
                ),
            };
            return (sql, None, true);
        } else {
            let sql = format!(
                "WITH c AS (SELECT a.id, a.k, a.s FROM {t0} AS a WHERE a.s IN ('0', '1')) \
                 SELECT c.id, CAST(c.s AS BIGINT) + COALESCE(c.k, 0) AS n FROM c WHERE c.id > 0"
            );
            return (sql, None, true);
        }
    }

    // 15% nested chained CTE (`c1` -> `c2`, both referenced in outer query).
    if rng.gen_range(0, 7) == 0 {
        let p1 = gen_predicate(rng, &["a"], 1);
        let p2 = gen_predicate(rng, &["x", "y"], 0);
        let sql = format!(
            "WITH c1 AS (SELECT a.id, a.k, a.v, a.f, a.s, a.b FROM {t0} AS a WHERE {p1}), \
                  c2 AS (SELECT x.id, x.k, x.v + COALESCE(y.v, 0) AS sv \
                         FROM c1 AS x LEFT JOIN {t1} AS y ON x.k = y.k WHERE {p2}) \
             SELECT c2.id, c2.k, c2.sv, c1.v \
             FROM c2 LEFT JOIN c1 ON c2.id = c1.id \
             WHERE c2.sv IS NULL OR c1.k IS NOT NULL"
        );
        let meta = format!(
            "WITH c1 AS MATERIALIZED (SELECT a.id, a.k, a.v, a.f, a.s, a.b FROM {t0} AS a WHERE {p1}), \
                  c2 AS MATERIALIZED (SELECT x.id, x.k, x.v + COALESCE(y.v, 0) AS sv \
                         FROM c1 AS x LEFT JOIN {t1} AS y ON x.k = y.k WHERE {p2}) \
             SELECT c2.id, c2.k, c2.sv, c1.v \
             FROM c2 LEFT JOIN c1 ON c2.id = c1.id \
             WHERE c2.sv IS NULL OR c1.k IS NOT NULL"
        );
        return (sql, Some(meta), false);
    }

    // Multi-reference CTE with divergent outer filters + metamorphic AS vs AS MATERIALIZED pair.
    let cte_body = format!(
        "SELECT a.id, a.k, a.v, a.f, a.s, a.b FROM {t0} AS a WHERE {}",
        gen_predicate(rng, &["a"], 1)
    );
    let outer = match rng.gen_range(0, 5) {
        0 => format!(
            "SELECT c1.id AS id1, c2.id AS id2, c1.v + COALESCE(c2.v, 0) AS sv \
             FROM c AS c1 INNER JOIN c AS c2 ON c1.k = c2.k \
             WHERE {} AND {}",
            gen_predicate(rng, &["c1"], 0),
            gen_predicate(rng, &["c2"], 0)
        ),
        1 => format!(
            "SELECT c.id, c.k, c.v FROM c WHERE {} \
             UNION ALL \
             SELECT c.id, c.k, c.v FROM c WHERE {}",
            gen_predicate(rng, &["c"], 0),
            gen_predicate(rng, &["c"], 0)
        ),
        2 => "SELECT c1.id, c1.k, c2.v \
             FROM c AS c1 LEFT JOIN c AS c2 ON c1.k = c2.k \
             WHERE c1.v > 0 OR c2.v IS NULL"
            .to_owned(),
        3 => {
            // 3-reference CTE: filtered + IS NULL filtered + unfiltered (stresses
            // SharedCteFilters!).
            "SELECT c.id, c.k, c.v FROM c WHERE c.k = 1 \
                 UNION ALL \
                 SELECT c.id, c.k, c.v FROM c WHERE c.k IS NULL \
                 UNION ALL \
                 SELECT c.id, c.k, c.v FROM c"
                .to_owned()
        }
        _ => format!(
            "SELECT c1.id, c1.k, b.v \
             FROM c AS c1 LEFT JOIN {t1} AS b ON c1.k = b.k \
             WHERE c1.k IN (SELECT c2.k FROM c AS c2 WHERE c2.v IS NOT NULL)"
        ),
    };
    let sql = format!("WITH c AS ({cte_body}) {outer}");
    let meta = format!("WITH c AS MATERIALIZED ({cte_body}) {outer}");
    (sql, Some(meta), false)
}

fn gen_order_limit_offset(rng: &mut SplitMixRng) -> (String, Option<String>, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let limit = rng.gen_range(0, 6);
    let offset = rng.gen_range(0, 4);
    let dir = *pick(
        rng,
        &["ASC NULLS FIRST", "DESC NULLS LAST", "ASC NULLS LAST"],
    );

    let sql = match rng.gen_range(0, 5) {
        0 => {
            let p = gen_predicate(rng, &["a", "b"], 1);
            format!(
                "SELECT a.id, b.id AS bid, a.k, a.v \
                 FROM {t0} AS a LEFT JOIN {t1} AS b ON a.k = b.k \
                 WHERE {p} \
                 ORDER BY a.k {dir}, a.id ASC NULLS LAST, b.id ASC NULLS LAST \
                 LIMIT {limit} OFFSET {offset}"
            )
        }
        1 => format!(
            "SELECT a.k, COUNT(*) AS cnt, SUM(a.v) AS sv \
             FROM {t0} AS a \
             GROUP BY a.k \
             ORDER BY cnt DESC, a.k ASC NULLS LAST \
             LIMIT {limit} OFFSET {offset}"
        ),
        2 => format!(
            "SELECT id, k, v FROM (\
               SELECT a.id, a.k, a.v FROM {t0} AS a \
               UNION ALL \
               SELECT b.id + 1000 AS id, b.k, b.v FROM {t1} AS b\
             ) AS u \
             ORDER BY u.v {dir}, u.id ASC \
             LIMIT {limit} OFFSET {offset}"
        ),
        3 => {
            // Outer filter above LIMIT/OFFSET: predicate MUST NOT be pushed past LIMIT!
            let p = gen_predicate(rng, &["sub"], 0);
            format!(
                "SELECT sub.id, sub.k, sub.v FROM (\
                   SELECT a.id, a.k, a.v, a.f, a.s, a.b FROM {t0} AS a \
                   ORDER BY a.id ASC LIMIT {} OFFSET {offset}\
                 ) AS sub \
                 WHERE {p} \
                 ORDER BY sub.id ASC",
                limit + 2
            )
        }
        _ => format!(
            "WITH top_a AS (\
               SELECT a.id, a.k, a.v FROM {t0} AS a \
               ORDER BY a.id ASC LIMIT {}\
             ) \
             SELECT top_a.id, top_a.k, b.id AS bid \
             FROM top_a LEFT JOIN {t1} AS b ON top_a.k = b.k \
             ORDER BY top_a.id ASC, b.id ASC NULLS LAST \
             LIMIT {limit} OFFSET {offset}",
            limit + 3
        ),
    };
    (sql, None, false)
}

fn gen_combined_pipeline(rng: &mut SplitMixRng) -> (String, Option<String>, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let t2 = pick_table(rng);
    let p_cte = gen_predicate(rng, &["a"], 1);
    let p_outer = gen_predicate(rng, &["base", "b"], 1);
    let j = *pick(rng, &["INNER JOIN", "LEFT JOIN"]);

    let sql = match rng.gen_range(0, 4) {
        0 => format!(
            "WITH base AS (SELECT a.id, a.k, a.v, a.f, a.s, a.b FROM {t0} AS a WHERE {p_cte}) \
             SELECT base.k, COUNT(*) AS cnt, SUM(COALESCE(b.v, base.v, 0)) AS total \
             FROM base {j} {t1} AS b ON base.k = b.k \
             WHERE {p_outer} AND EXISTS (SELECT 1 FROM {t2} AS c WHERE c.k = base.k OR c.v IS NULL) \
             GROUP BY base.k \
             HAVING COUNT(*) >= 1 \
             ORDER BY base.k ASC NULLS LAST, cnt DESC \
             LIMIT 5"
        ),
        1 => format!(
            "WITH base AS (SELECT a.id, a.k, a.v, a.f, a.s, a.b FROM {t0} AS a WHERE {p_cte}) \
             SELECT id, k, v, rn FROM (\
               SELECT base.id, base.k, base.v, \
                      ROW_NUMBER() OVER (PARTITION BY base.k ORDER BY base.id ASC) AS rn \
               FROM base {j} {t1} AS b ON base.k = b.k \
               WHERE {p_outer}\
             ) AS ranked \
             WHERE rn <= 2 \
             ORDER BY k ASC NULLS LAST, id ASC, rn ASC"
        ),
        2 => {
            // Nested derived-table join over grouped aggregate + outer disjunction.
            let j2 = *pick(rng, &["LEFT JOIN", "FULL JOIN", "RIGHT JOIN"]);
            format!(
                "SELECT d1.id, d1.k AS k1, d2.k AS k2, d2.cnt, d2.mv \
                 FROM (SELECT a.id, a.k, a.v FROM {t0} AS a {j} {t1} AS b ON a.k = b.k WHERE {p_cte}) AS d1 \
                 {j2} (SELECT c.k, COUNT(*) AS cnt, MAX(c.v) AS mv FROM {t2} AS c GROUP BY c.k) AS d2 \
                   ON d1.k = d2.k \
                 WHERE (d1.k = 1 AND d2.cnt >= 1) OR (d1.k = 2 AND d2.cnt >= 1) OR (d1.k IS NULL AND d2.k IS NULL)"
            )
        }
        _ => format!(
            "WITH base AS (SELECT a.id, a.k, a.v, a.f, a.s, a.b FROM {t0} AS a WHERE {p_cte}) \
             SELECT DISTINCT base.id, base.k \
             FROM base {j} {t1} AS b ON base.k = b.k \
             WHERE base.k NOT IN (SELECT c.k FROM {t2} AS c WHERE c.v < 0) AND ({p_outer})"
        ),
    };
    (sql, None, false)
}

pub fn generate_query(seed: u64) -> GeneratedQuery {
    let mut rng = SplitMixRng::new(seed ^ 0x9E37_79B9_7F4A_7C15);
    let family = QueryFamily::ALL[(seed as usize) % QueryFamily::ALL.len()];
    let (sql, metamorphic_sql, has_fallible_short_circuit) = match family {
        QueryFamily::MultiJoin => gen_multi_join(&mut rng),
        QueryFamily::ScalarAlgebra3VL => gen_scalar_3vl(&mut rng),
        QueryFamily::Subqueries => gen_subqueries(&mut rng),
        QueryFamily::AggDistinctHaving => gen_agg_distinct_having(&mut rng),
        QueryFamily::WindowQualify => gen_window_qualify(&mut rng),
        QueryFamily::SetOps => gen_set_ops(&mut rng),
        QueryFamily::MultiRefCteAndFallible => gen_cte_and_fallible(&mut rng),
        QueryFamily::OrderLimitOffset => gen_order_limit_offset(&mut rng),
        QueryFamily::CombinedPipeline => gen_combined_pipeline(&mut rng),
    };
    GeneratedQuery {
        seed,
        family,
        sql,
        metamorphic_sql,
        has_fallible_short_circuit,
    }
}
