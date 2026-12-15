---
title: Specialized Execution Paths
description: Inventory of the specialized aggregation and join paths in goose-exec, the generic path that replaces each one, and the diagnostic switches used to measure them.
---

# Specialized execution paths

GooseDB aggregates and joins through one generic path each, plus specialized paths that run when a query has a particular shape. This page lists every specialized path in `goose-exec` aggregation and join code, where it is selected, and what replaces it when it is switched off. It exists so each path can be kept only when switching it off slows relevant TPC-H or TPC-DS queries by at least 5%.

## Switching a path off

`ExecutionConfig::fast_paths` is a diagnostic field. Its `disabled` set names paths that fall back to their generic path. The default set is empty. The same field counts how often each enabled path was selected. Clones of a configuration share the counters, so a session reports the paths its queries selected.

- Rust callers use `ExecutionConfig::with_disabled_fast_paths`.
- `cargo x bench --disable-fast-path <id>[,<id>]` runs a suite with those paths off. The report records the disabled set, and a comparison with a different set is reported as a configuration mismatch.
- `cargo x bench --fast-path-matrix <all|id[,id]>` runs a baseline, then reruns the queries that selected each path with that path off. It prints a Markdown table and fails when any result differs.
- `scripts/bench-fast-paths.sh [SF] [QUERIES] [ITERATIONS] [PATHS] [THREADS]` generates TPC-H data and runs the matrix.

A count is taken only when the path actually runs, so a disabled path never counts. A TCP worker builds its own configuration, so the switches cover local execution and in-process workers. The ids below are the values accepted by the flags.

## Verification

`cargo test -p goose-dataframe --test behavior fast_path_switches` runs the 22 TPC-H queries at scale factor 0.01 on one and four drivers. It records the paths each query selected, then reruns the query with each of those paths off. Rows must be identical: in order when the query has an ORDER BY, as a sorted multiset otherwise. The snapshot `crates/goose-dataframe/tests/snapshots/fast_path_switches.snap` pins the paths each query selects on one driver.

## Switched paths

In the last column, **Observed** lists the TPC-H queries that selected the path in the one-driver snapshot run over the built-in sample catalog at scale factor 0.01. **Parquet** lists the queries that selected it in `scripts/bench-fast-paths.sh 0.01 "" 3 all 4`, which reads generated Parquet files on four drivers. **Expected** queries come from the query shape: they include queries that select the path only with more drivers, more data or a distributed plan. TPC-DS entries are expected from the query shape and have not been run.

A selection point lists every line that consults the switch. Paths are grouped by the layer that selects them.

### Aggregation: physical planner

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `agg-pair-count` | `crates/goose-exec/src/planner/aggregate.rs:105` | A grouped query has one `COUNT(DISTINCT x)`, and the plan is distributed or the input is at least half the memory limit. | A single aggregate with a per-group distinct set, or `agg-streaming-distinct`. | TPC-H Q16 under a memory limit or distributed. TPC-DS Q16, Q94, Q95 (distributed). |
| `agg-distributed-distinct` | `crates/goose-exec/src/planner/aggregate.rs:146` | A distributed aggregate has DISTINCT arguments that can be split across an exchange. | A single-phase aggregate after gathering the input. | Distributed only. TPC-DS Q16, Q94, Q95. |
| `agg-eager` | `crates/goose-exec/src/planner.rs:606`<br>`crates/goose-exec/src/planner/aggregate.rs:165` | Decomposable aggregates over an inner-join tree, or a DISTINCT, are cheaper to pre-aggregate below the joins. | Aggregate above the joins. | Observed: none; Parquet: Q10. Expected: TPC-H Q3, Q5, Q7, Q9, Q10. TPC-DS star joins such as Q3, Q42, Q52, Q55. |
| `setop-join` | `crates/goose-exec/src/planner.rs:626` | INTERSECT or EXCEPT without ALL whose inputs can be compared as join keys. | `SetOperation` hashing both inputs (`operators/distinct.rs`). | None in TPC-H. TPC-DS Q8, Q14, Q38, Q87. |

### Aggregation: grouping dispatcher

The dispatcher is `execute_grouping_filtered_inner` in `engine/grouping/execute.rs`. The generic path for every row of this table is `execute_standard_grouping` (`engine/grouping/standard.rs`) over the per-driver `AggregateSink`.

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `agg-streaming-child` | `crates/goose-exec/src/engine/grouping/streaming.rs:201` | A Single or Partial aggregate reads a DISTINCT or a grouped Single aggregate directly, and every parent aggregate is order-independent. | The child is materialized, then the parent groups it. | Observed: none; Parquet: none. Expected: TPC-H Q13. |
| `agg-unique-final` | `crates/goose-exec/src/engine/grouping/execute.rs:240,256,331,342` | A Final aggregate reads partial groups that are unique through filters and unique-key inner joins. | Final hash aggregation. | Observed: none; Parquet: none. Expected: TPC-H Q3, Q5, Q9, Q10 when `agg-eager` applies. |
| `agg-extrema-witness` | `crates/goose-exec/src/engine/grouping/execute.rs:297` | Ungrouped MIN/MAX of scanned columns whose table proves exact endpoints. | A full scan. | None in TPC-H. |
| `agg-union-semi-filter` | `crates/goose-exec/src/engine/grouping/execute.rs:305,310` | An aggregate over two or more left joins on the same probe key, followed by a filter that rejects rows unmatched on every side. | No pre-filter; the later filter removes the same groups. | None in TPC-H. |
| `agg-deferred-keys` | `crates/goose-exec/src/engine/grouping/execute.rs:385` | Group keys that are build-side columns of a unique-key join and unused by aggregates. | Group on every key. | Observed: TPC-H Q03, Q18; Parquet: Q03, Q18. Expected: TPC-H Q3, Q10, Q18. |
| `agg-group-dictionary` | `crates/goose-exec/src/engine/grouping/execute.rs:402` | A text group key comes from a unique integer-key join build at least four times smaller than the probe. | Group on the text values. | Observed: TPC-H Q16; Parquet: Q16. Expected: TPC-H Q5, Q7, Q9, Q16, Q21. |
| `agg-unique-key-passthrough` | `crates/goose-exec/src/engine/grouping/execute.rs:441,483` | The input joins a grouped aggregate on a group key and the collected input proves the key unique. | The collected input is replayed into hash grouping. | Expected: TPC-H Q18 at most. |
| `agg-partial-passthrough` | `crates/goose-exec/src/engine/grouping/execute.rs:501` | A distributed Partial aggregate over a scan whose sampled keys are at least 90% unique. | Partial hash aggregation. | Distributed only: TPC-H Q18 subquery. |
| `agg-streaming-distinct` | `crates/goose-exec/src/engine/grouping/execute.rs:537` | Every aggregate is DISTINCT over the same argument, with more than one driver or under raw spill. | Per-group distinct sets. | Observed: none; Parquet: Q16. Expected: TPC-H Q16 on several drivers. TPC-DS Q16, Q94, Q95. |
| `agg-disjoint-ranges` | `crates/goose-exec/src/engine/grouping/execute.rs:576,610` | One integer key over a plain scan whose splits cover disjoint key ranges, with a fused HAVING or as a distributed Partial. | Hash aggregation across drivers. | Observed: none; Parquet: none. Expected: TPC-H Q18 subquery. |
| `agg-scan-pushdown` | `crates/goose-exec/src/engine/grouping/execute.rs:635,650` | Ungrouped COUNT, MIN, MAX and SUM forms over a plain scan that every morsel can compute. | Scan rows into a global aggregate. | Observed: none; Parquet: none. Expected: TPC-H Q6. |
| `agg-narrow-decimal-scan` | `crates/goose-exec/src/engine/grouping/execute.rs:683,686` | Decimal columns of precision 18 or less read by an aggregate directly over a scan. | Decode to 128-bit decimals. | Observed: none; Parquet: none. Expected: TPC-H Q1. |
| `agg-having-fusion` | `crates/goose-exec/src/engine/grouping/execute.rs:564`<br>`crates/goose-exec/src/engine/grouping/streaming.rs:210` | A HAVING filter directly above a grouped Single or Final aggregate. | A separate filter step. | Observed: TPC-H Q18; Parquet: Q18. Expected: TPC-H Q18 subquery. |
| `copartition-agg-join` | `crates/goose-exec/src/engine/pipeline/decompose.rs:182` | A join of two pure deduplicating aggregates keyed on the join keys, with at least 16 MiB of memory per driver. | Aggregate each side, then hash join. | None in TPC-H. |

### Aggregation: other engine selection points

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `agg-grouped-topk` | `crates/goose-exec/src/engine.rs:1791`<br>`crates/goose-exec/src/engine/grouped_topk.rs:73` | `ORDER BY MIN\|MAX(x) LIMIT n` over one integer group key with more than `n` groups. | Hash aggregation into a top-N sink. | None in TPC-H. |
| `agg-topk-complete-groups` | `crates/goose-exec/src/engine.rs:1797` | Top-N over a grouped COUNT/SUM of a scan, sorted on output columns. | Hash aggregation into a top-N sink. | None in TPC-H. |
| `agg-streaming-partial` | `crates/goose-exec/src/engine/grouping/partial.rs:98` | The root of a distributed stage is a Partial aggregate whose states can be flushed repeatedly. | Materialized partial aggregation. | Distributed only: most TPC-H aggregates. |
| `agg-rollup-grouped-input` | `crates/goose-exec/src/engine.rs:956` | A ROLLUP whose finest level groups by the child aggregate's keys. | The child runs as an ordinary input. | None in TPC-H. TPC-DS Q5, Q18, Q22, Q27, Q36, Q67, Q70, Q77, Q80, Q86. |
| `final-extrema-join` | `crates/goose-exec/src/engine/pipeline/decompose.rs:80` | A distributed inner join of an exchange to a grouped integer MIN/MAX over an exchange on the join key. | Join the finalized aggregate. | Distributed only. None in TPC-H: Q2's MIN is a decimal. |

### Aggregation: hash aggregation operator

These run inside `HashAggExec` (`operators/hash_agg/`). The generic path is the adaptive local or partitioned hash table and `filtered::update_with`.

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `agg-fused-decimal` | `crates/goose-exec/src/operators/hash_agg/exec.rs:2374,2391,2416` | Every aggregate is SUM/AVG of a decimal product form or COUNT(*), there are at most 16 groups, and the state is global or keyed by two dictionary columns. | Evaluate arguments, then update each accumulator. | Observed: TPC-H Q19; Parquet: Q01, Q19. Expected: TPC-H Q1, Q19. |
| `agg-fold-majority` | `crates/goose-exec/src/operators/hash_agg/exec.rs:2476` | One integer key holds a majority of the first 32 rows and every aggregate is COUNT(*) or an integer SUM. | Probe every row. | Observed: none; Parquet: none. |
| `agg-radix-run-fold` | `crates/goose-exec/src/operators/hash_agg/exec.rs:1652` | Radix staging of one integer key and one narrow decimal SUM over runs of equal keys. | Stage every row. | Observed: none; Parquet: none. |
| `agg-radix` | `crates/goose-exec/src/operators/hash_agg/exec.rs:926,1952,2042` | Several drivers group on many distinct keys: at least 75% of rows start a group, or memory runs short. | Per-driver partitioned tables merged at the end. | Observed: none; Parquet: none. Expected: TPC-H Q3, Q10, Q18 and high-cardinality TPC-DS groupings. |
| `agg-preagg` | `crates/goose-exec/src/operators/hash_agg/exec.rs:968,2230` | A radix-enabled partitioned table keeps growing with locally repeated keys. | Partitioned tables or raw radix staging. | Expected: TPC-H Q18 subquery at larger scale. |
| `agg-dictionary-pairs` | `crates/goose-exec/src/operators/hash_agg/exec.rs:1484,1489` | Two dictionary-encoded keys with at most 64 code pairs. | Hash both keys. | Observed: none; Parquet: none. Expected: TPC-H Q1 when its keys arrive dictionary-encoded. |
| `agg-short-utf8-pairs` | `crates/goose-exec/src/operators/hash_agg/exec.rs:1507,1512` | Two text keys of at most 3 bytes and at most 16 groups. | Packed or hashed probe. | Observed: TPC-H Q01; Parquet: none. Expected: TPC-H Q1. |
| `agg-utf8-inline` | `crates/goose-exec/src/operators/hash_agg/exec.rs:1401,1404` | One text key with at most 32 short values. | Hash each value. | Observed: TPC-H Q12; Parquet: none. Expected: TPC-H Q12, Q22. |
| `agg-utf8-dictionary-cache` | `crates/goose-exec/src/operators/hash_agg/exec.rs:1290` | One dictionary-encoded text key. | Probe each row's text. | Observed: none; Parquet: Q04. |
| `agg-parallel-local-merge` | `crates/goose-exec/src/operators/hash_agg/adaptive.rs:451` | At least four driver-local tables to merge and enough groups for several merge workers. | Fold every table into the largest one. | Expected: multi-driver grouped queries such as TPC-H Q1, Q5, Q13. |

### Joins

The generic join builds a `HashJoinTable` with hashed keys (`Storage::Generic`) in `engine/pipeline/join_build.rs` and probes it with `HashJoinTable::probe_with_scratch`. Scalar and mark joins use the subquery join executor.

| Id | Selection point | Selected when | Generic path when off | TPC-H / TPC-DS |
| --- | --- | --- | --- | --- |
| `join-direct-lookup` | `crates/goose-exec/src/operators/hash_join/lookup.rs:500,527` | One integer build key whose value span fits the direct-table memory budget and size heuristic. | A packed 64-bit hashed table. | Observed: TPC-H Q02, Q03, Q05, Q07, Q08, Q09, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21; Parquet: Q02, Q03, Q05, Q07, Q08, Q09, Q10, Q13, Q14, Q15, Q16, Q18, Q19, Q20, Q21. Expected: most TPC-H and TPC-DS key joins. |
| `join-direct-probe` | `crates/goose-exec/src/operators/hash_join/probe.rs:889,893` | A unique direct-mapped build probed by an inner, left, semi or anti join without a residual. | The general probe loop. | Observed: TPC-H Q02, Q03, Q05, Q07, Q08, Q09, Q10, Q11, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21; Parquet: Q02, Q03, Q05, Q07, Q08, Q09, Q10, Q13, Q15, Q16, Q18, Q19, Q21. |
| `join-existence-bitset` | `crates/goose-exec/src/operators/hash_join/build.rs:1311,1331`<br>`crates/goose-exec/src/operators/hash_join/lookup.rs:470,489` | A semi/anti join or EXISTS mark join that needs only the existence of one integer key. | A direct or hashed table. | Observed: TPC-H Q04, Q20, Q22; Parquet: Q22. Expected: TPC-H Q4, Q18, Q20, Q22. |
| `join-packed-keys` | `crates/goose-exec/src/operators/hash_join/lookup.rs:572,588` | Two or more integer build keys whose value ranges fit in 128 bits. | Hashed keys. | Observed: TPC-H Q05, Q09, Q20; Parquet: Q05, Q09, Q20. Expected: TPC-H Q9, Q20. TPC-DS returns joins on two keys. |
| `join-narrow-key` | `crates/goose-exec/src/operators/hash_join/lookup.rs:613,644` | One short text, 64-bit decimal or small scalar build key. | Hashed keys. | Observed: TPC-H Q15; Parquet: Q15. |
| `join-sharded-build` | `crates/goose-exec/src/operators/hash_join/lookup.rs:671,688` | More than 131,072 build rows and several drivers. | Atomic chaining of every row. | Expected: TPC-H Q9, Q18, Q21 at larger scale. |
| `join-block-probe` | `crates/goose-exec/src/operators/hash_join/probe.rs:925,1333` | A packed 64-bit build with at least 131,072 buckets. | The general probe loop. | Expected: TPC-H Q9, Q18, Q21 at larger scale. |
| `join-dictionary-probe` | `crates/goose-exec/src/operators/hash_join/probe.rs:852` | One dictionary-encoded probe key with fewer values than rows. | Probe each row's key. | Observed: none; Parquet: none. |
| `join-right-semi-early-stop` | `crates/goose-exec/src/engine/pipeline/stage.rs:183` | A right semi join behind infallible steps. | Read the whole probe. | Observed: none; Parquet: Q04. |
| `join-elided-exact-filter` | `crates/goose-exec/src/engine/pipeline/join_build.rs:361` | A single-key inner or semi join that outputs no build columns, has unique keys and an exact runtime filter the scan accepts. | Hash join. | Observed: none; Parquet: Q02, Q03, Q05, Q08, Q11, Q20, Q21. Expected: TPC-H Q2, Q5, Q8, Q11, Q20, Q21. |
| `join-grace-exact-membership` | `crates/goose-exec/src/engine/pipeline/join_build.rs:257,279` | The same shape as `join-elided-exact-filter` after the build spilled. | Grace hash join. | Only under a memory limit. |
| `join-reversed-membership` | `crates/goose-exec/src/engine/pipeline/decompose.rs:104` | A small preserved side of a semi, anti or left join filters the build scan first. | Hash join with the build on the right. | Observed: TPC-H Q04, Q22; Parquet: Q13, Q22. Expected: TPC-H Q22. |
| `join-witness` | `crates/goose-exec/src/engine/pipeline/decompose.rs:103` | A semi/anti join with one integer key and one integer inequality residual over a small preserved side. | Hash join with a residual. | Observed: TPC-H Q21; Parquet: Q21. Expected: TPC-H Q21. TPC-DS Q16, Q94. |
| `join-witness-stacked` | `crates/goose-exec/src/engine/witness.rs:514` | Two nested witness joins on the same table and key. | Plain witness joins. | Observed: TPC-H Q21; Parquet: Q21. Expected: TPC-H Q21. TPC-DS Q94. |
| `join-not-in-fused` | `crates/goose-exec/src/engine/pipeline/decompose.rs:137`<br>`crates/goose-exec/src/engine/steps.rs:269` | `NOT IN` over an uncorrelated single-key subquery. | A mark join followed by a filter. | Observed: TPC-H Q16; Parquet: Q16. Expected: TPC-H Q16. |
| `join-scalar-constant` | `crates/goose-exec/src/engine.rs:694`<br>`crates/goose-exec/src/operators/subquery_join.rs:434` | An uncorrelated fixed-width scalar subquery. | The per-row subquery join loop. | Observed: TPC-H Q15, Q22; Parquet: Q15, Q22. Expected: TPC-H Q11, Q15, Q22. |
| `join-in-membership-index` | `crates/goose-exec/src/operators/subquery_join.rs:375` | An `IN` mark join without a fallible residual. | Per-row equality over the subquery domain. | Observed: none; Parquet: none. |

## Paths without a switch

| Path | Selection point | Reason |
| --- | --- | --- |
| Floating-point global SUM over a whole batch | `operators/hash_agg/slot/update.rs` (`SumF64`) | No identical fallback. The row-by-row fallback rounds differently. |
| AS OF join | `engine/pipeline/source.rs` (`PhysicalPlan::AsofJoin`) | No generic equivalent: only the sort-merge cursor implements AS OF semantics. |
| Subquery join executor for mark and scalar joins | `engine.rs` (`execute_subquery_join`) | Mandatory: the hash join rejects mark and scalar joins. Its optional parts have switches above. |
| Grace hash join, aggregate spill and raw DISTINCT spill | `engine/pipeline/join_build.rs`, `engine/grouping/execute.rs` | Resource fallbacks under memory pressure, not alternate algorithms. |
| ROLLUP cascade | `operators/hash_agg/rollup.rs` | The only implementation of ROLLUP plans the planner emits. |
| Packed group keys and single-key group stores | `operators/hash_agg/exec.rs` (`Layout::static_fixed`, `new_driver_state`) | The layout also fixes the hash function used by promotion, radix staging and spill. A switch needs those paths audited first. |
| Accumulator kernels | `operators/hash_agg/filtered.rs`, `numeric.rs`, `slot/update.rs`, `count_distinct.rs`, `table/stores.rs` | Decimal SUM/AVG pairs, small-decimal lanes, dense global folds, shifted sums, conditional and compiled arguments, grouped integer distinct sets, dense integer indexes and run reuse. They sit below `update_with`, which has no access to the operator configuration. |
| Runtime filters | `engine/pipeline/join_filters.rs`, `engine/pipeline/source.rs` | Advisory filters with six producers. They prune input rather than replace an aggregation or join algorithm. |
