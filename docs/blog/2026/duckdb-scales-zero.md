---
title: "Building our own clone: duckdb-scales-zero in pure Python and stock DuckDB 2.0.1"
date: 2026-12-14
order: 9
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "6 min read"
tags: [distributed, architecture, benchmarks, sql]
summary: "To test how fast a stateless 'slice SQL and pass Parquet over S3' design actually runs on the exact same 16 AWS nodes and 1 TB dataset, we built an open-source clone in pure Python and unmodified DuckDB 2.0.1: duckdb-scales-zero. It borrows DuckDB's optimizer via EXPLAIN (SQL), commits tasks with conditional PUTs, and races local against distributed execution. It passes all 22 SF1000 TPC-H queries in 879.24 s—and immediately exposes the model's biggest sore spot: 833.6 GiB of S3 shuffle."
translation: /zh/blog/2026/duckdb-scales-zero
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Performance, part 2: scaling 1 TB from one machine to an S3 cluster"
  link: /blog/2026/scaling-to-one-terabyte
next:
  text: "Zero C++ changed: building a three-tier cross-stage runtime filter in pure SQL on duckdb-scales-zero"
  link: /blog/2026/pure-sql-runtime-filter
---

In December 2026, DuckDB Labs published an architecture post on [DuckDB Scales](https://ducklabs.com/news/2026/12/01/duckdb-scales). The pitch is clean: skip custom cluster networking and skip writing a new execution engine. Instead, have a coordinator slice a SQL query into self-contained DuckDB stages, ship them to independent worker processes, pass intermediate Parquet files through object storage, and race a local DuckDB process against the distributed plan so fast queries stay fast.

The post was a great read, except there is no code you can download, poke at, or benchmark on your own AWS account. Because we were already running 1 TB multi-node benchmarks on GooseDB, we wanted to know how far this "split SQL and pass Parquet" architecture really goes on the exact same 16 machines and the exact same S3 dataset. Rather than guessing from a diagram, we built a compact, readable open-source clone that runs all 22 TPC-H queries: [duckdb-scales-zero](https://github.com/leiysky/duckdb-scales-zero) (to be clear up front: this is an independent re-implementation with no affiliation with or endorsement from the DuckDB Foundation or DuckDB Labs).

## No custom optimizer, zero C++ changes: how stock DuckDB goes distributed

The whole engine lives in a small Python coordinator. Every worker runs stock DuckDB 2.0.1 straight off PyPI—no patches, no custom extensions. Three design choices keep it small and honest.

### 1. Borrowing DuckDB's optimizer via `EXPLAIN (SQL)`

The fastest way to bog down a distributed SQL project is rewriting half a SQL binder, column pruner, predicate pushdown pass, and join reorderer in Python. We skipped all of that. The coordinator hands the incoming query to local DuckDB 2.0.1, lets DuckDB run its full logical optimizer, exports the optimized plan back out as SQL via `EXPLAIN (SQL)`, parses it with `json_serialize_sql`, and slices the tree into a stage DAG:

- **Scans**: multi-file Parquet tables stripe files across workers; single-file tables split along disjoint `file_row_group_number` ranges.
- **Aggregates**: decomposable aggregates (`sum`, `count`, `avg`, `min`, `max`, `bool_*`, `bit_*`, `any_value`, including `FILTER`) split into local partial aggregation followed by a hash exchange and final combine. Non-decomposable, `DISTINCT`, or ordered aggregates hash-partition by group key and evaluate per bucket.
- **Joins**: small tables (`<= --broadcast-mb`, default 8 MiB, and more than 4× smaller than the probe side) broadcast so the probe side never shuffles; larger equijoins hash-partition both inputs (reusing already co-partitioned keys); non-equijoins and `CROSS JOIN` broadcast.
- **Windows, Top-K, DISTINCT, set ops, and CTEs**: window functions sharing a `PARTITION BY` hash-partition across workers; `ORDER BY ... LIMIT` pushes local top-K onto every lane before gathering; `DISTINCT`, `UNION`, `INTERSECT`, and `EXCEPT` hash-exchange; CTEs materialize once and get reused downstream.

Each worker receives one self-contained DuckDB SQL statement and writes its output back to shared storage with `COPY (...) TO 's3://...' (FORMAT parquet)`. Running `distduck --explain` or `--explain-sql` prints the exact stage DAG and generated SQL for any query.

### 2. Zero worker-to-worker networking and conditional `PUT` commits

Workers never talk to each other and don't even know how many peers exist. All intermediate files live in shared storage—local filesystem, [S1](https://github.com/leiysky/s1), or any S3-compatible object store (with zero-dependency AWS SigV4 signing and automatic EC2 IMDSv2 role pickup).

Fault tolerance leans directly on object-store conditional writes:

1. Every task attempt writes immutable Parquet files under its own prefix: `s=<stage>/t=<task>/a=<attempt>/`.
2. Once all data files are written, the worker publishes `s=<stage>/t=<task>/commit.json` using conditional `PUT` with `If-None-Match: *` (or an atomic `os.link()` after `fsync` on local disk).
3. The first writer wins (`200 OK`). If a slow worker stalls and a retry races it, the loser gets `412 Precondition Failed` and yields—no duplicate rows, no half-written stages. Orphan attempt prefixes get cleaned up once the stage commits.

### 3. Speculative racing (`--mode race`)

Slicing stages and round-tripping Parquet through S3 makes no sense for a 50 ms query. Under `--mode race`, the coordinator starts a local DuckDB process right away and holds back the distributed DAG for `--delay` seconds:

- Fast queries finish locally before the timer fires—zero worker startup and zero S3 shuffle.
- Heavy queries launch the distributed DAG once the delay passes, sharing the overall thread and memory budget. Whichever leg commits `result.json` first wins, and the coordinator immediately cancels and cleans up the loser.

## Running 1 TB TPC-H on 16 AWS nodes: it works, and immediately shows its weak spot

We put the baseline build (`d2dc697`) on 16 AWS Graviton4 machines (`i8g.2xlarge`, 128 vCPU / 1 TiB RAM total), cold-reading 231 GiB of SF1000 TPC-H Parquet (770 files) directly from plain S3 Standard:

| Metric | `duckdb-scales-zero` (16 × `i8g.2xlarge` baseline) |
| --- | --- |
| Correctness | **22 / 22 exact match** |
| Total 22-query wall time | **879.24 s** (29.82 s median) |
| Q01 scaling (4 → 16 nodes) | **3.28×** |
| Peak single-task RSS | **13.71 GiB** |
| Total S3 shuffle written (22 queries) | **833.62 GiB** |

The good news: a compact Python clone over stock DuckDB really does finish all 22 queries at 1 TB with exact answers, and a scan-bound query like Q01 scales 3.28× from 4 to 16 nodes. The stateless Parquet-exchange model works.

The bad news jumps right off the table: **833.62 GiB of intermediate Parquet written to S3**—3.6× the entire 231 GiB compressed input dataset. The five heaviest join queries alone accounted for 556.0 GiB (66.7% of total shuffle):

- **Q09**: 152.3 GiB (101.72 s)
- **Q08**: 123.7 GiB (74.01 s)
- **Q17**: 103.6 GiB (74.23 s)
- **Q21**: 97.2 GiB (90.80 s)
- **Q05**: 79.2 GiB (62.16 s)

The reason is straightforward. Inside a single DuckDB process, a join pushes key ranges or small hash tables from the build side back into the probe scan as runtime filters. The moment you slice one query into isolated DuckDB processes connected only by Parquet files on S3, that pushdown stops dead at the first `COPY ... TO 's3://...'`. In Q17, the filtered `part` table shrinks to under 200,000 rows, yet the stage scanning `lineitem` has no idea—so it encodes 6 billion rows into 103.6 GiB of Parquet, uploads all of it to S3, and lets the next stage throw 99.8% of it away.

That sets up a fun follow-up question: **without touching a single line of DuckDB C++, how far can pure SQL take cross-stage runtime filtering on `duckdb-scales-zero`—and once shuffle volume is fixed, how close does it get to a native distributed engine?**

Continue to part 2: [Zero C++ changed: building a three-tier cross-stage runtime filter in pure SQL on duckdb-scales-zero](/blog/2026/pure-sql-runtime-filter).
