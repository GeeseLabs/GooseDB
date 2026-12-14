---
title: "Performance, part 2: scaling 1 TB from one machine to an S3 cluster"
date: 2026-12-13
order: 8
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "13 min read"
tags: [benchmarks, distributed, performance, execution]
summary: "Pushing scale to 1 TB (SF1000 across all 121 TPC-H and TPC-DS queries): a 32-core cold-NVMe workstation improves from 101/121 wins (553.61 s) to 117/121 wins (449.82 s vs DuckDB 2.0.1's 825.12 s, 1.83× faster, 22/22 TPC-H sweep), and 16 bare Spot workers finish 1 TB TPC-H straight from cold S3 Standard in 245.95 s (4 min 06 s, zero spill, 21 cents of compute)."
translation: /zh/blog/2026/scaling-to-one-terabyte
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Does shuffle compression still pay for itself?"
  link: /blog/2026/shuffle-compression
next:
  text: "Building our own clone: duckdb-scales-zero in pure Python and stock DuckDB 2.0.1"
  link: /blog/2026/duckdb-scales-zero
---

In [part 1](/blog/2026/single-node-performance), a single 16-core machine finished all 121 SF100 queries in 93.8 s. Now push the scale up to SF1000 — 1 TB, right at the bottom of what people call big data. One machine can still handle it, just not a laptop; you need a 32-core workstation, or you leave the files in object storage and spin up a handful of stateless machines directly over them.

Multiplying data by ten, doubling single-node core count, and stepping out onto an object-storage cluster didn't give the engine ten times more logic. What changed is that scale amplifies data volume, core count, query complexity, and storage latency all at once. **Moving from 100 GB to 1 TB doesn't hit one wall; it exposes three bottlenecks in sequence — static byte caps breaking first, then 32-core serial tails and multi-table state bloat, and finally an object-storage memory inequality sitting on top of 2013's Parquet format tax.**

## Single-node 1 TB: from 101/121 to 117/121

The first hurdle is 10× data on its own. Throwing 1 TB of TPC-H (8 tables, 770 Zstandard Parquet shards, 231.0 GiB, six billion `lineitem` rows) onto one box immediately broke a set of static fallback caps originally written to conserve memory and avoid OOMs.

Q07 hit a hardcoded `16 MiB` runtime-filter budget. At SF1000, `customer` holds 150 million rows with a dense key range, so a zero-false-positive existence bitset takes `17.88 MiB` — just `1.88 MiB` over the cap. Past `16 MiB`, the old code skipped pushdown altogether, leaving all 1.5 billion `orders` rows unpruned; combined with an unknown-NDV risk multiplier that flipped unpruned `orders` onto the hash-join build side, peak RSS snowballed to 67.93 GiB (vs 10.82 GiB for DuckDB in the same round). Q04 hit the mirror-image wall: 57 million filtered `orders` rows semi-joining 3.7 billion `lineitem` rows squeezed through the same `16 MiB` Bloom cap (40%–80% false-positive rate), pushing an integer bitset of `715.3 MiB` — ten times part 1's `71.5 MiB` bitset — straight past a `256 MiB` ceiling into 54.35 GiB.

Keeping fixed byte limits on large-RAM hosts wastes headroom while forcing queries onto slow paths; simply multiplying constants by ten just shifts the wall to 10 TB and starves main hash tables on small containers. So we tied filter budgets proportionally to the query memory pool with a smooth staircase: when an exact bitset doesn't fit, step down to a parallel cache-blocked Bloom filter, and trim bits per key smoothly under pressure instead of dropping to zero or a single thread. Local inner joins flip build sides by estimated bytes, and a native right semi-join lets Q04 stream 3.7 billion `lineitem` rows past a ~7 MiB atomic match bitmap without materializing a single row.

With static caps out of the way, we loaded the full 1 TB benchmark — TPC-H 22 (231.0 GiB) plus all 99 TPC-DS queries (24 tables, 1,583 Zstandard Parquet shards, 242.8 GiB, 6.35 billion rows) — onto a 32-core, 256 GiB AWS `i8g.8xlarge` (192 GiB query limit, local Nitro NVMe RAID-0 on XFS) for a 100% cold-cache back-to-back pairing against DuckDB 2.0.1.

The second hurdle showed up right away. Even our first 32-core baseline beat DuckDB (553.61 s vs 842.31 s, 101/121 wins), yet the hardware counters made the gap plain: weighted 32-core CPU utilization across the 121 queries sat at only 73.3% (74.9% on TPC-H, 72.4% on TPC-DS), with 20 queries still trailing (5 in TPC-H, 15 in TPC-DS). Doubling core count alongside TPC-DS's multi-table complexity pulled serial tails and intermediate state bloat straight into the open.

Two focused optimization passes cut 103.8 s off the exact same 32-core machine (553.61 → 449.82 s), lifted weighted CPU utilization from 73.3% to 83.6%, and lowered total CPU core-seconds by another 7.3% (12,982 → 12,032 core-s) — doing less wasted work while keeping all 32 cores busy. Four concrete cases drove most of that hundred-second drop:

On DS75, wall time fell from 38.97 s to 7.86 s (5.0× faster, flipping to 1.74× ahead of DuckDB's 13.65 s), CPU utilization jumped from 28% to 91%, peak RSS dropped from 32.27 to 16.78 GiB, and spill fell from 3.35 GiB to zero. Across its three-way `UNION` over `LEFT JOIN`s, the old path neither used upstream join keys to pre-prune the three returns-table builds nor checked downstream memory headroom before forcing `UNION` to spill serially while 31 cores sat idle. Adding upstream build pre-pruning and skipping forced flushes when memory fits turned the query around.

On DS47, peak RSS dropped 28× (35.56 → 1.27 GiB, less than half DuckDB's 3.01 GiB) and wall time fell from 6.99 s to 5.20 s. Post-filter NDV upper bounds on small-dimension composite groupings had been estimated far too high, pre-allocating a giant hash table; tightening those bounds eliminated both the memory spike and its initialization cost.

On DS82 (1.69 → 0.15 s, 11.5× faster, 8.8× ahead of DuckDB's 1.28 s) and DS37 (0.82 → 0.14 s), rewriting inner joins whose post-group keys are unprojected into semi-joins — paired with right-semi full-match early stop — lets the scanner abort immediately once every build key has matched instead of reading through hundreds of millions of fact rows.

The remainder came from serial pockets magnified by 32 cores: single-threaded construction and zeroing of wide-range sparse compressed filter tables, serial unordered full-partition window execution, local multi-file Parquet opening capped at 8 threads with metadata deep-copied per scan chunk, redundant repartitioning between distinct aggregation and full outer joins, and cross-join `OR` filters evaluated late rather than precomputed as 1-bit single-side flags. A half-second serial pocket barely shows at 16 cores; at 32 cores, every second leaves 31 cores idle. Clearing those tails dropped Q08 from 14.37 s to 10.50 s (CPU utilization 81% → 96%, overtaking DuckDB's 11.69 s to seal a 22/22 TPC-H sweep), Q17 from 10.83 s to 8.44 s, DS97 from 7.38 s to 6.47 s, and flipped DS15, DS20, DS30, and DS84.

The final 32-core 121-query cold-cache pairing lands as follows:

| Metric (SF1000 1 TB, `1 × i8g.8xlarge`, 32 cores / 192 GiB limit) | GooseDB | DuckDB 2.0.1 | GooseDB / DuckDB |
|---|---:|---:|---:|
| Total wall time (all 121 queries) | 449.82 s | 825.12 s | 0.55× (1.83× faster) |
| Queries faster / per-query geometric mean | 117 / 121 | 4 / 121 | 0.54× |
| TPC-H 22-query total wall time (wins) | 164.42 s (22 / 22) | 210.99 s (0 / 22) | 0.78× (1.28× faster) |
| TPC-DS 99-query total wall time (wins) | 285.41 s (95 / 99) | 614.14 s (4 / 99) | 0.46× (2.15× faster) |
| Weighted 32-core CPU utilization (TPC-H / TPC-DS) | 83.6% (83.9% / 83.4%) | 76.1% (87.7% / 72.1%) | +7.5 pp |
| Total CPU time (user + system) | 12,031.9 core-s | 20,087.8 core-s | 0.60× (−40.1%) |
| Physical NVMe bytes read | 2,256.6 GiB | 4,202.0 GiB | 0.54× (−46.3%) |
| TPC-H max peak RSS | 59.54 GiB (Q09) | 155.26 GiB (Q21) | 0.38× (−61.7%) |
| TPC-DS max peak RSS | 55.79 GiB (DS67) | 194.32 GiB (DS72) | 0.29× (−71.3%) |
| Total bytes spilled across suite | 19.62 GiB (DS14 only) | 2.99 GiB (DS72 only) | — |

449.82 s against 825.12 s: 1.834× faster overall, winning 117 of 121 queries with exact row-by-row parity across the board. TPC-H is a clean 22/22 sweep where even the narrowest margin (Q08) stays more than 10% ahead; TPC-DS wins 95 of 99 at 2.152× faster overall while saving 1.73 TiB of NVMe reads. Memory headroom diverges even further: in TPC-H, DuckDB climbs to 155.26 GiB on Q21 and 91.18 GiB on Q18 against GooseDB's 18.51 and 10.69 GiB; in TPC-DS, DuckDB hits its 192 GiB limit on DS72 (194.32 GiB peak RSS with 2.99 GiB spilled, 36.26 s), while GooseDB finishes in 1.89 s at 16.87 GiB (19.2× faster). Across all 121 queries, GooseDB spills on only DS14 (19.62 GiB spilled at 14.12 GiB RSS vs DuckDB's 73.77 GiB) and still finishes in 13.14 s vs 21.85 s.

<ScaleSingleNodeWidget>

Figure 1. Per-query comparison across all 121 TPC-H and TPC-DS SF1000 (1 TB) queries on one 32-core AWS `i8g.8xlarge` (192 GiB query limit, cold NVMe). The default view sorts by wall-time ratio against DuckDB 2.0.1 (dashed line at 1.0× = tie; 117 faster, 4 trailing, 22/22 TPC-H squares below 1.0×). Filter by suite or switch to "Top-24 Peak RSS" to inspect memory headroom on the heaviest queries.

</ScaleSingleNodeWidget>

The four queries past 1.0× at the right edge of Figure 1 all sit in TPC-DS and add up to 0.397 s in total: DS97 at 6.47 vs 6.26 s (+0.21 s, using half DuckDB's memory at 16.32 vs 30.72 GiB, where streaming 826 million rows out of the `FULL OUTER JOIN` into the outer count aggregation still costs half a second), DS27 at 3.53 vs 3.37 s (+0.16 s, lower CPU but extra cold-scan I/O wait), plus two sub-200 ms queries, DS91 (0.185 vs 0.158 s) and DS21 (0.092 vs 0.090 s), bounded by short-query startup and stage transitions.

One measurement note belongs in plain view. Earlier, across different Spot allocations of the same 16-core `i8g.4xlarge` instance type, the exact same DuckDB 2.0.1 running the 22 TPC-H queries ranged from 415.69 s to 492.84 s — an 18.6% swing, "the machine changes underneath you" from [the benchmarking post](/blog/2026/benchmark-faster) scaled up to cloud hosts. Every pair in Figure 1 and the table above therefore ran back-to-back on the same host in the same round, with one cold pair per query at 1 TB, so individual ratios carry single-pair noise.

## Q18: why the slower shuffle ran 3.37× faster

One 32-core workstation can chew through all 121 queries at 1 TB in seven and a half minutes, yet production data rarely starts on a workstation's local NVMe. Put the 770 TPC-H Parquet files unchanged into S3 Standard in `us-east-1`, and point four stateless `i8g.xlarge` workers (4 cores, 32 GiB RAM, 24 GiB query pool each) straight at them through a regional Gateway Endpoint.

On the same four machines, Q18 (~33.6 GiB exchanged across stages) came back upside down:

- Direct TCP shuffle: 39.9 GiB spilled to local disk, 411.9 s
- S3 object-store shuffle: 0 bytes spilled, 122.4 s — 3.37× faster

Writing intermediate partitions to S3 and pulling them back adds an entire object-storage round trip. How can that beat direct worker-to-worker TCP by more than three to one? Put both execution models on one memory ledger and the answer reduces to one inequality: **pipelined Direct TCP pays `S1 + S2` in peak memory, while materialized S3 shuffle pays `max(S1, S2)`.**

With Direct TCP, upstream and downstream stages run concurrently to skip storage round trips: Stage 1's streaming partial aggregation (`S1`), in-flight network encode/decode buffers, and Stage 2's final aggregation hash table (`S2`) all occupy the worker's memory pool at once. With S3 shuffle, the two stages never overlap in time: Stage 1 writes every partition to object storage, tears down its operators, and hands back every byte before Stage 2 starts and claims the whole pool.

Whenever a worker's memory pool `M` sits inside `max(S1, S2) ≤ M < S1 + S2` — right where four 24 GiB pools land on Q18 — Direct TCP can't hold `S1 + S2` at once, spills 39.9 GiB to local NVMe and reads it back, and loses its pipeline advantage to random disk I/O. S3 shuffle trades one sequential cloud pass for an all-in-memory downstream stage with zero spill. That is the physical footing behind the pure object-storage shuffle architecture noted in [the prologue](/blog/2026/why-we-build-goosedb): under tight memory, object storage acts as an elastic isolation wall between stages.

On tighter 15.4 GiB default pools, Direct TCP initially didn't even spill — it OOMed outright because the network decoder charged the shared pool without being wired to the operators' spill arbiter, blind to gigabytes of spillable hash-table partitions one wall away. Lifting the arbiter to the local job level let it spill cleanly and exposed the inequality above.

That advantage only holds on the left side of the inequality. Add enough cluster memory that `S1 + S2 ≤ M`, and the winner flips.

## 4 → 8 → 16: two flips on the scaling curve

Moving to same-AZ AWS `i8g.2xlarge` workers (8 physical cores, 64 GiB RAM, 52 GiB query memory pool, ~11.9 Gbps measured multi-flow inter-node bandwidth) with empty local disks reading the same 770 Parquet files straight from S3 Standard, we ran all 22 TPC-H queries twice at 4, 8, and 16 nodes: once over Direct TCP with the link-adaptive compression from [the last post](/blog/2026/shuffle-compression), and once entirely over S3 Standard object shuffle.

| Cluster size (direct S3 Standard) | Physical cores / RAM | Q01 (6B-row scan) | Per-query median (Direct TCP) | 22-query total (Direct TCP / local spill) | 22-query total (S3 object shuffle / GET ops) |
|---|---:|---:|---:|---:|---:|
| `4 × i8g.2xlarge` | 32 cores / 256 GiB | 19.33 s | 21.24 s | 619.14 s (12.85 GiB) | 851.31 s (26.4k GETs) |
| `8 × i8g.2xlarge` | 64 cores / 512 GiB | 13.00 s | 12.67 s | 370.33 s (0.00 GiB) | 526.44 s (29.6k GETs) |
| `16 × i8g.2xlarge` | 128 cores / 1 TiB | 5.85 s | 8.66 s | 245.95 s (0.00 GiB) | 379.01 s (53.8k GETs) |

<ScaleClusterCurveWidget>

Figure 2. Measured scaling across 4 (32 cores), 8 (64 cores), and 16 (128 cores) AWS `i8g.2xlarge` workers reading TPC-H SF1000 (1 TB, 770 Parquet files) directly from S3 Standard. The first two views compare Direct TCP adaptive shuffle (solid blue), S3 object-store shuffle (dashed orange), and ideal `1/N` scaling from 4 nodes (dashed gray); switch to "S3 Request Fan-out" to see `GET` counts diverge from flat `PUT` counts while total read volume stays flat (~129 GiB).

</ScaleClusterCurveWidget>

Compared with our first 1 TB cluster curve (719.70, 438.78, and 288.06 s across 4, 8, and 16 nodes over Direct TCP), this pass sped up all three cluster sizes by another 14.0%–15.6% — driven by parallel aggregation output, enforced per-worker memory budgets, worker-owned distributed scan planning, and the consumer-bucketed S3 writer described below.

At 4 nodes (32 cores / 256 GiB), the tail end of the Q18 paradox is still visible: S3 object shuffle edges Direct TCP at 70.74 s vs 78.53 s, and Direct TCP spills 12.85 GiB on six-table Q09 alone. Across all 22 queries, Direct TCP already leads cleanly at 619.14 s vs 851.31 s (S3 is 37.5% slower).

At 8 nodes (64 cores / 512 GiB), aggregate memory doubles and `S1 + S2 ≤ M` holds everywhere. Direct TCP spill drops straight to 0.00 GiB, total wall time falls from 619.14 s to 370.33 s (1.67× speedup, 84% linear efficiency), and the per-query median drops from 21.24 s to 12.67 s (84% efficiency). Q18 flips right here too: Direct TCP finishes in 36.99 s against 40.28 s for S3. Which shuffle wins isn't a static label on the transport; it's a function of node memory and stage footprint.

At 16 nodes (128 cores / 1 TiB), all 22 queries finish in 245.95 s — four minutes and six seconds, zero bytes spilled, per-query median 8.66 s. Q01 pulls six billion rows from cold S3 and aggregates them in 5.85 s (1.03 billion rows/s); lighter Q06 takes 3.60 s (1.67 billion rows/s). Heavy queries keep falling: Q18 to 21.62 s, Q09 to 23.99 s, and Q21 to 24.52 s. At roughly `$0.196` per node-hour on `i8g.2xlarge` Spot instances, those four minutes and six seconds over 1 TB carry a compute bill of 21 cents.

The S3-shuffle line bends the other way, widening its gap behind Direct TCP from 37.5% at 4 nodes to 42.2% at 8 nodes and 54.1% at 16 nodes (379.01 s vs 245.95 s).

We did fix an implementation bug here first. An earlier writer packed compressed frames for all consumers into one multipart object in arrival order; at 16 nodes, frames for one consumer sat separated by 15 other consumers' blocks, blowing past the reader's coalescing gap limit and firing 101,277 GETs (440.67 s total, 17,157 GETs on Q09 alone). Reworking the writer to bucket frames by target consumer inside bounded memory before flushing — no protocol change, no local disk — cut 16-node GETs nearly in half to 53,843 (Q09 down to 7,521) and brought S3 shuffle down to 379.01 s.

Even with that flaw fixed, the scissors in Figure 2's "S3 Request Fan-out" view stay open. From 4 to 16 nodes, total compressed shuffle read back from S3 barely moves (129.1 → 129.1 → 129.9 GiB) and 5 MiB multipart `PUT`s rise only 7.8% (26,588 → 28,670), yet consumer `GET`s more than double (26,382 → 53,843), shrinking the average fetch from 5.01 MiB to 2.47 MiB. `N` producers feeding `N` consumers carry an irreducible `N²` connectivity floor. At public `us-east-1` S3 Standard rates (`$0.005` per 1,000 PUTs, `$0.0004` per 1,000 GETs), one 16-node S3-shuffle pass pays `$0.165` in shuffle requests alone — half of the `~$0.33` Spot compute bill for those 6.3 minutes — while Direct TCP pays none of it.

Topology-aware automatic dual-mode shuffle is already in the engine: same-region direct topologies take Direct TCP automatically, while topologies with outbound-tunnel workers switch automatically to object-storage shuffle. Two finer steps still remain unbuilt: memory-headroom-driven automatic transport switching (borrowing object storage automatically inside the `max(S1, S2) ≤ M < S1 + S2` window to avoid random spill) and two-tier shuffle coalescing to flatten `N²` GET fan-out.

## The floor and the last piece: split I/O scheduling and Parquet's format tax

A sober comparison keeps everything in perspective.

Doubling from 8 to 16 nodes yields 1.51× on total wall time (2.52× over 4 nodes, 63% linear efficiency). Compare single-node against cluster directly: on the same 32 physical cores, one machine on local NVMe finishes the 22 TPC-H queries in 164.42 s while four `i8g.2xlarge` workers reading cold S3 take 619.14 s, a 3.77× gap. Even at 16 nodes and 128 cores (245.95 s), the cluster beats a 16-core local-NVMe box (347.85 s) without copying data to local disks first, yet still sits behind a 32-core local-NVMe workstation. On Q20, 128 cores take 21.33 s against 7.23 s on 32-core local NVMe.

Split 128 shards across 16 workers and each worker sees only 8 files per large table; more than half the queries now finish in 2–9 s. At that point, compute isn't the bottleneck.

To be sure the scan front end wasn't leaving easy latency on the table in S3 metadata handling, the engine already runs full metadata resolve pipelining: when object lengths are known, a single tail `Range GET` pulls the footer, barrier-free async fetches overlap with multi-threaded CPU footer decoding, adjacent column chunks coalesce into wide `Range` requests, and two-stage `PageIndex` probing stops early when pages don't prune.

At the same time, our latest build also split local-disk and object-storage I/O scheduling completely — they should never share one concurrency and prefetch policy. Local NVMe latency sits around a hundred microseconds, so concurrency and read-ahead must stay low to avoid queue contention and cache thrashing; object-storage first-byte latency sits in milliseconds, so concurrency, prefetch depth, and read-buffer budgets must scale up with node cores and memory, saturating parallel throughput first and backing off from live measurements. The `4 / 8 / 16`-node S3 scaling curve above ran on the immediately preceding build — before both that scaled object-storage I/O scheduler and the two 32-core executor optimization passes in section 1 landed — leaving real cluster headroom still on the table.

Yet even with engine-side pipelining and concurrency wrung dry, the remaining floor is unmistakable: stage barriers, S3 first-byte round trips (every extra stage in Q20's multi-level semi-join chain adds another round trip), and 2013's Parquet format tax — Thrift footer encoding and decoding at every file tail, two-hop page indexes to resolve offsets, and whole-block Zstandard decompression before a single predicate can run. A container built for sequential HDFS scans becomes an unavoidable bottleneck when a hundred cores cold-read object storage on queries lasting only a few seconds.

Two final scope notes: the 21-cent compute figure covers the 4 min 06 s Direct TCP pass (`~$0.196`/node-hour on `i8g.2xlarge`, excluding source-scan S3 GETs; the full ~14-minute session including boot, the S3-shuffle arm, and teardown ran about 70 cents), and distributed TPC-DS 99-query runs plus distributed NDV broadcast-vs-shuffle misestimation aren't broken out here.

## Interlude: three small numbers on the road to 1 TB

Alongside the scaling behavior above, getting 1 TB running cleanly also turned up three crisp engineering bugs, each anchored by a small hardcoded constant:

The first was `1,024`. At SF100 each table has a handful of files, so scans opened them and held on; at SF1000 the four large tables split 128 ways, seven-table Q08 touches 770 files, and adaptive `O_DIRECT` can hold both buffered and direct descriptors for the same file — hitting Linux's default `ulimit -n=1024` and exiting with `Too many open files` before returning a row. A bounded Clock second-chance descriptor pool with refcount-pinned in-flight reads decoupled open handles from shard count for good.

The second was `3.8 KiB`. Once we moved to S3, cross-stage runtime filters still carried an `8 MiB` serialization cap and a single slot per column that evicted old filters whenever a newer one had more keys — not higher rejection rate. On Q09, an `l_suppkey` filter rejecting ~1% of rows evicted an `l_partkey` filter rejecting 94.55%, flooding 151.2 GiB onto the network; Q05 shuffled 281.9 GiB and took 317.5 s. Switching to multi-slot filters ordered by measured rejection rate and raising the cap to `128 MiB` immediately exposed the next wall: two workers sent `128 MiB` filter frames back to the coordinator at once, plus `3.8 KiB` of headers, overflowing a hardcoded `256 MiB` coordinator RPC receive pool by 3.8 KiB. Charging stage replies to the owning query's pool and scaling the fallback pool with host RAM cut Q05 shuffle from 281.9 down to 20.9 GiB.

The third was 100,000 QD1 fetches. Scanning the same 164.8 GB `lineitem` table with almost no shuffle, Q06 took 22.2 s while Q19 took 229.6 s. S3 logs explained it instantly: Q19's `OR`-chain pruned 0% of pages, yet the scanner still issued serial queue-depth-1 `ColumnIndex` and `OffsetIndex` fetches across 48,900 row groups — nearly 100,000 tiny GETs — while static selectivity guessed fewer than one surviving row per row group and withheld projected columns from prefetch, forcing a synchronous `Range` fetch on every row group. Replacing both guesses with live feedback — stop probing after 16 consecutive zero-prune row groups, restore withheld columns once real survival crosses a threshold, and decouple compute threads from the async I/O runtime — dropped Q19 from 229.6 s to 37.4 s.

## Nothing left behind

Figure 2 in [the prologue](/blog/2026/why-we-build-goosedb) was labeled "illustrative, not measured": as data grows, the same query should shift gears smoothly rather than hit a wall. Figures 1 and 2 here are measured.

On one 32-core local-NVMe workstation, all 121 SF1000 TPC-H and TPC-DS queries finish in 449.82 s, winning 117 of 121 at 30%–40% of DuckDB's peak memory. Sixteen bare `i8g.2xlarge` Spot instances boot with empty local disks — no warm page cache, no standing metadata cluster, no separately billed directory buckets, no thousand-core fleet — just 770 ordinary Zstandard Parquet files in S3 Standard and one `goose` binary per worker. Four minutes and six seconds later, all 22 TPC-H queries are done: six billion rows stream through memory, zero bytes spill, every result matches DuckDB row for row, and the compute bill for those four minutes is 21 cents. After the S3-shuffle comparison finishes and the temporary prefix verifies empty, all 16 machines terminate, leaving no standing node and no byte of intermediate state in the cloud.

Not one character of SQL changed — only how many machines sat underneath and where the data lived.

Yet from the first post through this ninth one, every line we changed lived inside the engine — prefetching, cardinality estimation, keeping 32 cores busy, adaptive memory control, shuffle transport — while not a single byte in S3 moved. Those 770 files still pay 2013's Parquet format tax.

And at the bottom of Figure 3 in the prologue, one row is still blank.

Next stop isn't just multiplying Parquet by ten again; it crosses two thresholds at once. First, stepping into 10 TB TPC-DS (`SF10000`) on a restrained, community-affordable cluster size for an equal-footing comparison against DuckDB Scales on complex analytical workloads. Second, stepping off 2013's Parquet floor for the first time by bringing `.goose` — a native columnar format designed for cloud object storage — into the open table ecosystem, and measuring the real ceiling when engine and format move together.

<p class="blog-foot">All benchmarks ran on unshared AWS Graviton4 (<code>neoverse-v2</code>) Spot instances in <code>us-east-1</code> under Ubuntu 24.04 (Linux 7.0, swap disabled), with every query verified row for row against DuckDB <code>2.0.1</code>. Single-node 121-query benchmarks ran on <code>1 × i8g.8xlarge</code> (32 physical cores, 256 GiB RAM, 192 GiB query limit, local Nitro NVMe RAID-0 on XFS) using the latest build across TPC-H SF1000 (770 Zstandard Parquet files, 231.0 GiB, 6 billion <code>lineitem</code> rows) and TPC-DS SF1000 (1,583 files, 242.8 GiB, 6.35 billion rows), with fresh processes per run verified 100% cold via <code>posix_fadvise(DONTNEED)</code> and <code>mincore()</code> across one alternating back-to-back pair per query (see the <a href="/benchmarks/reproduce">Reproduce guide</a>). Multi-node scaling and shuffle comparisons ran on the immediately preceding build across same-AZ <code>4 / 8 / 16 × i8g.2xlarge</code> clusters (8 physical cores, 64 GiB RAM, 52 GiB query pool, ~11.9 Gbps measured inter-node bandwidth, ~<code>$0.196</code>/node-hour Spot) reading the same 770 TPC-H Parquet files directly from S3 Standard over a regional S3 Gateway Endpoint.</p>
