---
title: "Performance, part 2: scaling 1 TB from one machine to an S3 cluster"
date: 2026-12-13
order: 8
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "12 min read"
tags: [benchmarks, distributed, performance, execution]
summary: "Pushing scale to 1 TB (SF1000 across all 121 TPC-H and TPC-DS queries): 449.82 s vs DuckDB 2.0.1's 825.12 s on a 32-core cold-NVMe workstation (1.834× faster, 117/121 wins, 22/22 TPC-H sweep), and 245.95 s (4 min 06 s, zero spill, 21 cents of Spot compute) across 16 bare workers reading cold S3 Standard."
translation: /zh/blog/2026/scaling-to-one-terabyte
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Does shuffle compression still pay for itself?"
  link: /blog/2026/shuffle-compression
---

In [part 1](/blog/2026/single-node-performance), a single 16-core machine finished all 121 SF100 queries in 93.8 s. Now multiply the scale by ten to SF1000 — 1 TB, right at the bottom of what people call big data. A single machine can still handle it, just not a laptop; you need a high-profile workstation, or you leave the files in object storage and spin up a handful of stateless machines directly over them.

Going from 100 GB to 1 TB didn't suddenly give the engine ten times more logic. What changed is that scale broke static heuristics that had sat quietly at 100 GB. Pushing all 121 queries through 1 TB on one box and then scaling out across 16 workers on S3 kept teaching the same lesson: **scale doesn't make bad guesses more frequent, it makes them expensive — and the only numbers that grow with scale are the ones you measure at runtime.**

## Single-node 1 TB: when static thresholds give way to runtime adaptation

Before moving to a 32-core workstation, we first threw 1 TB of TPC-H (8 tables, 770 Zstandard Parquet shards, 231.0 GiB, six billion `lineitem` rows) onto a 16-core, 128 GiB cloud box. The memory watermarks came back upside down: Q07 spiked to 67.93 GiB while DuckDB 2.0.1 on the same host in the same round used 10.82 GiB; Q04 climbed to 54.35 GiB and took 25.02 s where DuckDB used 5.17 GiB.

The machine wasn't short on RAM. The culprit was static fallback thresholds written in to save memory and prevent OOMs.

Q07 tripped over a hardcoded `16 MiB` cap. At SF1000, `customer` holds 150 million rows with a dense `c_custkey`, so a zero-false-positive existence bitset takes `1.5e8 / 8 = 18.75 MB`, or `17.88 MiB` — just `1.88 MiB` over the ceiling. Past `16 MiB`, the old runtime-filter code gave up on pushdown altogether, leaving all 1.5 billion `orders` rows unpruned. On top of that, the unknown-NDV risk multiplier from [the cardinality post](/blog/2026/cardinality-estimation) (the same rule that had turned 6.4 GB of Q05 spill into zero) priced the filtered multi-way subtree higher than a raw scan of `orders`, landing all 1.5 billion unpruned rows on the hash-join build side and snowballing into 67.93 GiB. Q10 and Q22 took the other fork of that same cap: `17.88 MiB` missed the parallel exact bitset and fell back to building an overloaded Bloom filter on a single thread.

Q04 hit the mirror-image wall. Fifty-seven million filtered `orders` rows semi-join 3.7 billion `lineitem` rows. The old Bloom filter pushed onto `lineitem` stopped at the same `16 MiB` cap — 2.35 bits per key, a 40%–80% false-positive rate — letting billions of rows leak into the build side. There the integer bitset needed `715.3 MiB`, collided with a `256 MiB` cap, and fell back to a generic hash set. Notice `715.3 MiB`: in part 1, Q04's bitset needed `71.5 MiB` against a `64 MiB` cap, and raising the ceiling to `256 MiB` looked generous. Multiply the data by ten, and the exact same query hits the exact same wall.

On a 128 GiB or 256 GiB host, hardcoding `16 MiB` or `256 MiB` leaves huge headroom idle while forcing queries onto slow fallbacks. Simply multiplying the constants by ten only pushes the wall to 10 TB, and on a 2–4 GiB container an auxiliary bitset that grabs hundreds of MiB forces the main hash table to spill early. Bounded fast paths aren't the mistake; detaching their limits from the query memory pool — and putting a cliff instead of a staircase behind them — is.

So we stopped raising constants and moved to runtime adaptation. Runtime-filter budgets now scale proportionally with the query memory pool: when an exact bitset doesn't fit, it steps down to a parallel cache-blocked Bloom filter, and under tighter pressure it trims bits per key smoothly without dropping to zero or to a single thread. Local inner joins flip build sides by estimated bytes, multi-hop join chains pack upstream keys into compact spillable layouts, and Q04 gains a native right semi-join so 3.7 billion `lineitem` rows stream past a ~7 MiB atomic match bitmap without materializing a single row.

We then loaded the full 1 TB benchmark — all 22 TPC-H queries (231.0 GiB) plus all 99 TPC-DS queries (24 tables, 1,583 Zstandard Parquet shards, 242.8 GiB, 6.35 billion rows) — onto a 32-core, 256 GiB AWS `i8g.8xlarge` (192 GiB query memory limit, local Nitro NVMe RAID-0 on XFS) for a 100% cold-cache back-to-back pairing against DuckDB 2.0.1:

| Metric (SF1000 1 TB, `1 × i8g.8xlarge`, 32 cores / 192 GiB limit) | GooseDB | DuckDB 2.0.1 | GooseDB / DuckDB |
|---|---:|---:|---:|
| Total wall time (all 121 queries) | 449.82 s | 825.12 s | 0.55× (1.83× faster) |
| Queries faster / per-query geometric mean | 117 / 121 | 4 / 121 | 0.54× |
| TPC-H 22-query total wall time (wins) | 164.42 s (22 / 22) | 210.99 s (0 / 22) | 0.78× (1.28× faster) |
| TPC-DS 99-query total wall time (wins) | 285.41 s (95 / 99) | 614.14 s (4 / 99) | 0.46× (2.15× faster) |
| Total CPU time (user + system) | 12,031.9 core-s | 20,087.9 core-s | 0.60× (−40.1%) |
| Physical NVMe bytes read | 2,256.5 GiB | 4,202.0 GiB | 0.54× (−46.3%) |
| TPC-H max peak RSS | 59.54 GiB (Q09) | 155.26 GiB (Q21) | 0.38× (−61.7%) |
| TPC-DS max peak RSS | 55.79 GiB (DS67) | 194.32 GiB (DS72) | 0.29× (−71.3%) |
| Total bytes spilled across suite | 19.62 GiB (DS14 only) | 2.99 GiB (DS72 only) | — |

449.82 s against 825.12 s: 1.834× faster overall, winning 117 of 121 queries with exact row-by-row parity on all 121. TPC-H is a clean 22/22 sweep where even the tightest margin — Q08 at 10.50 s vs 11.69 s — stays more than 10% ahead. TPC-DS lands 95/99 wins at 2.152× faster overall, cutting CPU core-seconds by 46.2% and avoiding 1.73 TiB of physical NVMe reads.

At 1 TB, the memory gap stands out even more than wall time. In TPC-H, DuckDB climbs to 155.26 GiB on Q21, 91.18 GiB on Q18, and 62.14 GiB on Q13; GooseDB finishes those three at 18.51, 10.69, and 25.55 GiB. In TPC-DS, DuckDB hits its 192 GiB ceiling on DS72 (194.32 GiB peak RSS with 2.99 GiB spilled, 36.26 s) and reaches 165.17 GiB on DS67; GooseDB runs DS72 in 1.89 s at 16.87 GiB (19.2× faster) and DS67 at 55.79 GiB. Across all 121 queries, GooseDB spills on exactly one query — DS14 (19.62 GiB spilled at 14.12 GiB peak RSS vs DuckDB's 73.77 GiB) — and still finishes in 13.14 s against 21.85 s.

<ScaleSingleNodeWidget>

Figure 1. Per-query comparison across all 121 TPC-H and TPC-DS SF1000 (1 TB) queries on one 32-core AWS `i8g.8xlarge` (192 GiB query limit, cold NVMe). The default view sorts by wall-time ratio against DuckDB 2.0.1 (dashed line at 1.0× = tie; 117 faster, 4 trailing, 22/22 TPC-H squares below 1.0×). Filter by suite or switch to "Top-24 Peak RSS" to inspect memory headroom on the heaviest queries.

</ScaleSingleNodeWidget>

The four queries past 1.0× at the far right of Figure 1 all sit in TPC-DS and add up to a combined deficit of 0.397 s: DS97 at 6.47 vs 6.26 s (+0.21 s, using half DuckDB's memory at 16.32 vs 30.72 GiB, where the outer count aggregation still pays to stream 826 million rows out of the `FULL OUTER JOIN`), DS27 at 3.53 vs 3.37 s (+0.16 s, lower CPU but extra cold-scan I/O wait), and two sub-200 ms queries, DS91 (0.185 vs 0.158 s) and DS21 (0.092 vs 0.090 s), bounded by short-query startup and stage transitions.

One measurement note belongs up front. Earlier, across different Spot allocations of the same 16-core `i8g.4xlarge` instance type, the exact same DuckDB 2.0.1 running the 22 TPC-H queries ranged from 415.69 s to 492.84 s — an 18.6% swing, "the machine changes underneath you" from [the benchmarking post](/blog/2026/benchmark-faster) scaled up to cloud hosts. Every pair in Figure 1 and the table above therefore ran back-to-back on the same host in the same round, with one cold pair per query at 1 TB, so individual query ratios carry single-pair noise.

## Q18: why the slower shuffle ran 3.37× faster

One 32-core workstation can chew through all 121 queries at 1 TB in seven and a half minutes, yet production data rarely starts on a workstation's local NVMe. Put the 770 TPC-H Parquet files unchanged into S3 Standard in `us-east-1`, and point four stateless `i8g.xlarge` workers (4 cores, 32 GiB RAM, 24 GiB query pool each) straight at them through a regional Gateway Endpoint.

On the same four machines, Q18 (~33.6 GiB exchanged across stages) came back completely inverted:

- Direct TCP shuffle: 39.9 GiB spilled to local disk, 411.9 s
- S3 object-store shuffle: 0 bytes spilled, 122.4 s — 3.37× faster

Writing intermediate partitions out to S3 and pulling them back adds an entire object-storage round trip. How can that beat direct worker-to-worker TCP by more than three to one?

Put both execution models on the same memory ledger and the answer reduces to one inequality: **pipelined Direct TCP pays `S1 + S2` in peak memory, while materialized S3 shuffle pays `max(S1, S2)`.**

With Direct TCP, upstream and downstream stages run at the same time to skip storage round trips: Stage 1's streaming partial aggregation (`S1`), in-flight network encode/decode buffers, and Stage 2's final aggregation hash table (`S2`) all live in the same worker memory pool simultaneously. With S3 shuffle, the two stages never overlap in time: Stage 1 writes every partition to object storage, tears down its operators, and hands back every byte before Stage 2 starts and claims the entire pool for itself.

Whenever a worker's memory pool `M` falls inside `max(S1, S2) ≤ M < S1 + S2` — right where four 24 GiB pools land on Q18 — the two transports diverge sharply. Direct TCP can't hold `S1 + S2` at once, so it spills 39.9 GiB to local NVMe and reads it back, trading away its low-latency pipeline for random disk I/O. S3 shuffle pays one sequential object-store pass and buys an all-in-memory downstream stage with zero spill.

That is the real physical footing behind the pure object-storage shuffle architecture noted in [the prologue](/blog/2026/why-we-build-goosedb) (where workers never talk to each other directly): under tight memory, object storage works as an elastic isolation wall between stages.

That advantage only holds on the left side of the inequality. Add enough cluster memory that `S1 + S2 ≤ M`, and the winner flips.

## 4 → 8 → 16: two flips on the scaling curve

Moving to same-AZ AWS `i8g.2xlarge` workers (8 physical cores, 64 GiB RAM, 52 GiB query memory pool, ~11.9 Gbps measured multi-flow inter-node bandwidth), still with empty local disks reading the same 770 Parquet files straight from S3 Standard, we ran all 22 TPC-H queries twice at 4, 8, and 16 nodes: once over Direct TCP with the link-adaptive compression from [the last post](/blog/2026/shuffle-compression), and once entirely over S3 Standard object shuffle.

| Cluster size (direct S3 Standard) | Physical cores / RAM | Q01 (6B-row scan) | Per-query median (Direct TCP) | 22-query total (Direct TCP / local spill) | 22-query total (S3 object shuffle / GET ops) |
|---|---:|---:|---:|---:|---:|
| `4 × i8g.2xlarge` | 32 cores / 256 GiB | 19.33 s | 21.24 s | 619.14 s (12.85 GiB) | 851.31 s (26.4k GETs) |
| `8 × i8g.2xlarge` | 64 cores / 512 GiB | 13.00 s | 12.67 s | 370.33 s (0.00 GiB) | 526.44 s (29.6k GETs) |
| `16 × i8g.2xlarge` | 128 cores / 1 TiB | 5.85 s | 8.66 s | 245.95 s (0.00 GiB) | 379.01 s (53.8k GETs) |

<ScaleClusterCurveWidget>

Figure 2. Measured scaling across 4 (32 cores), 8 (64 cores), and 16 (128 cores) AWS `i8g.2xlarge` workers reading TPC-H SF1000 (1 TB, 770 Parquet files) directly from S3 Standard. The first two views compare Direct TCP adaptive shuffle (solid blue), S3 object-store shuffle (dashed orange), and ideal `1/N` scaling from 4 nodes (dashed gray); switch to "S3 Request Fan-out" to see `GET` counts diverge from flat `PUT` counts while total read volume stays flat (~129 GiB).

</ScaleClusterCurveWidget>

At 4 nodes (32 cores / 256 GiB), the tail end of the Q18 paradox is still visible: S3 object shuffle edges Direct TCP at 70.74 s vs 78.53 s, and Direct TCP spills 12.85 GiB on six-table Q09 alone. Across all 22 queries, Direct TCP already leads cleanly at 619.14 s vs 851.31 s (S3 is 37.5% slower).

At 8 nodes (64 cores / 512 GiB), aggregate memory doubles and `S1 + S2 ≤ M` holds everywhere. Direct TCP spill drops straight to 0.00 GiB, total wall time falls from 619.14 s to 370.33 s (1.67× speedup, 84% linear efficiency), and the per-query median drops from 21.24 s to 12.67 s (84% efficiency). Q18 flips right here too: Direct TCP finishes in 36.99 s against 40.28 s for S3. Which shuffle wins isn't a static property of the transport; it's a function of node memory and stage peak footprint.

At 16 nodes (128 cores / 1 TiB), all 22 queries finish in 245.95 s — four minutes and six seconds, zero bytes spilled, per-query median 8.66 s. Q01 pulls six billion rows from cold S3 and aggregates them in 5.85 s (1.03 billion rows/s); lighter Q06 takes 3.60 s (1.67 billion rows/s). Heavy queries keep coming down: Q18 to 21.62 s, Q09 to 23.99 s, and Q21 to 24.52 s. At roughly `$0.196` per node-hour for these `i8g.2xlarge` Spot instances, those four minutes and six seconds over 1 TB carry a compute bill of 21 cents.

The S3-shuffle line bends the other way, widening its gap behind Direct TCP from 37.5% at 4 nodes to 42.2% at 8 nodes and 54.1% at 16 nodes (379.01 s vs 245.95 s).

We did catch and fix an implementation flaw here first. An earlier writer packed compressed frames for all consumers into one multipart object in arrival order; at 16 nodes, frames for the same consumer sat separated by 15 other consumers' blocks, blowing past the reader's coalescing gap limit and firing 101,277 GETs (440.67 s total, 17,157 GETs on Q09 alone). Reworking the writer to bucket frames by target consumer inside bounded memory before flushing — no protocol change, no local disk — cut 16-node GETs nearly in half to 53,843 (Q09 down to 7,521) and brought total S3 shuffle down to 379.01 s.

Even with that packing flaw gone, the scissors in Figure 2's "S3 Request Fan-out" view remain open. From 4 to 16 nodes, total compressed shuffle read back from S3 barely moves (129.1 → 129.1 → 129.9 GiB) and 5 MiB multipart `PUT`s rise only 7.8% (26,588 → 28,670), yet consumer `GET`s more than double (26,382 → 53,843), shrinking the average fetch from 5.01 MiB to 2.47 MiB. `N` producers feeding `N` consumers carry an irreducible `N²` connectivity floor. At public `us-east-1` S3 Standard rates (`$0.005` per 1,000 PUTs, `$0.0004` per 1,000 GETs), one 16-node S3-shuffle pass pays `$0.165` in shuffle requests alone — half of the `~$0.33` Spot compute bill for those 6.3 minutes — while Direct TCP pays none of it. S3 Express One Zone can trim first-byte latency (at directory-bucket storage and request prices), yet `N²` is object-store shuffle's own ceiling. Pushing past it requires two-tier shuffle coalescing in the engine, alongside automatic transport selection based on node memory and cluster size — two steps we haven't built yet.

## The floor: once the engine is wrung dry, the format tax remains

A few numbers keep the picture honest.

Doubling from 8 to 16 nodes yields only 1.51× on total wall time (2.52× over 4 nodes, 63% linear efficiency). Compare single-node against cluster directly: on the same 32 physical cores, one machine on local NVMe runs the 22 TPC-H queries in 164.42 s while four `i8g.2xlarge` workers reading cold S3 take 619.14 s, a 3.77× gap. Even at 16 nodes and 128 cores (245.95 s), the cluster beats a 16-core local-NVMe box (347.85 s) without copying data onto local disks first, yet still sits behind a 32-core local-NVMe workstation. On Q20, 128 cores take 21.33 s against 7.23 s on 32-core local NVMe.

Why do 128 cores stop scaling cleanly here? Split 128 shards across 16 workers and each worker sees only 8 files per large table; more than half the queries now finish in 2–9 s. At that point, compute isn't the bottleneck — the floor is.

To be sure we weren't leaving easy latency on the table in S3 metadata handling, the scan front end already runs full metadata resolve pipelining: when object lengths are known, a single tail `Range GET` pulls the footer, barrier-free async fetches overlap with multi-threaded CPU footer decoding, adjacent column chunks coalesce into wide `Range` requests, and two-stage `PageIndex` probing stops early when pages don't prune. What can be pipelined and merged inside the engine is mostly wrung dry.

What's left at the floor comes from three places: stage barriers, S3 first-byte round trips (every extra stage in Q20's multi-level semi-join chain adds another round trip that more machines can't hide), and Parquet's own format tax — Thrift footer encoding and decoding at every file tail, two-hop page indexes to locate offsets, and whole-block Zstandard decompression before a single predicate can run. A container designed in 2013 for sequential HDFS scans turns into a visible bottleneck when a hundred cores cold-read object storage on queries that last a few seconds.

A few scope caveats belong in plain sight too. The 32-core single-node 121-query run used our latest build (after a final single-node tail-optimization pass), whereas the `4 / 8 / 16`-node S3 scaling curve ran on the immediately preceding build (same core executor and consumer-bucket S3 writer, not the exact same commit — read single-node-to-cluster comparisons with that boundary in mind). The 21-cent figure covers the 4 min 06 s Direct TCP pass (`~$0.196`/node-hour on `i8g.2xlarge`, excluding source-scan S3 GETs; the full ~14-minute session including boot, the S3-shuffle arm, and teardown cost about 70 cents). Distributed TPC-DS 99-query runs and how misestimated NDVs shift distributed broadcast-vs-shuffle plans aren't broken out here.

## Interlude: five small numbers on the road to 1 TB

Everything above reflects physical scaling behavior. Getting 1 TB running cleanly also surfaced five classic engineering bugs along the way, each anchored by a small hardcoded number:

The first number was `1,024`. At SF100 each table has a handful of files, so scans opened them and held on without trouble. At SF1000 the four large tables split 128 ways, seven-table Q08 touches 770 files, and adaptive `O_DIRECT` can hold both buffered and direct descriptors for the same file — immediately hitting Linux's default `ulimit -n=1024` and exiting with `Too many open files` before returning a row. A bounded Clock second-chance descriptor pool with refcount-pinned in-flight reads decoupled open handles from shard count for good.

The second hid behind `COUNT(DISTINCT)` in Q16. Near-tied with DuckDB at SF100, Q16 read just 1.80 GiB at 1 TB yet ran 8.8× slower (34.64 vs 3.92 s): under bounded-memory protection, the old grouping operator hoarded all 118 million raw input rows in memory whenever it saw `DISTINCT`, while chained `NOT LIKE` and `NOT IN` blocked dictionary propagation. Moving single-column `COUNT(DISTINCT)` to streaming two-stage dedup inside L2-sized radix partitions and propagating dictionary codes through compound filters brought it straight back to 3.18 s on 16 cores (1.66 s on 32 cores).

The third was `3.8 KiB`. Once we moved to S3, cross-stage runtime filters still carried an `8 MiB` serialization cap and a single slot per column that evicted old filters whenever a newer one had more keys — not higher rejection rate. On Q09, an `l_suppkey` filter rejecting ~1% of rows evicted an `l_partkey` filter rejecting 94.55%, flooding 151.2 GiB onto the network; Q05 shuffled 281.9 GiB and took 317.5 s. Switching to multi-slot filters ordered by measured rejection rate and raising the cap to `128 MiB` immediately exposed the next wall: two workers sent `128 MiB` filter frames back to the coordinator at once, plus `3.8 KiB` of headers, overflowing a hardcoded `256 MiB` coordinator RPC receive pool by 3.8 KiB. Charging stage replies to the owning query's pool and scaling the fallback pool with host RAM cut Q05 shuffle from 281.9 down to 20.9 GiB.

The fourth was 100,000 QD1 fetches. Scanning the same 164.8 GB `lineitem` table with almost no shuffle, Q06 took 22.2 s while Q19 took 229.6 s. S3 logs told the whole story: Q19's `OR`-chain pruned 0% of pages, yet the scanner still issued serial queue-depth-1 `ColumnIndex` and `OffsetIndex` fetches across 48,900 row groups — nearly 100,000 tiny GETs — while static selectivity guessed fewer than one surviving row per row group and withheld projected columns from prefetch, forcing a synchronous `Range` fetch on every single row group. Replacing both guesses with live feedback — stop probing after 16 consecutive zero-prune row groups, restore withheld columns once real survival crosses a threshold, and decouple compute threads from the async I/O runtime — dropped Q19 from 229.6 s to 37.4 s.

The last one closes the Q18 cliffhanger from earlier. On four workers with default 15.4 GiB query pools, Direct TCP didn't initially slow down by spilling — it crashed out of memory. The bug was a missing wire across an interface: the network decoder charged the shared memory pool, but on allocation failure it wasn't connected to the operators' spill arbiter. One wall over, hash tables held gigabytes of spillable partitions that the decoder couldn't see, so it simply errored out. Lifting the spill arbiter to the local job level let Q18 spill safely and revealed the clean `S1 + S2` vs `max(S1, S2)` curve above.

## Nothing left behind

Figure 2 in [the prologue](/blog/2026/why-we-build-goosedb) was labeled "illustrative, not measured": as data grows, the same query should shift gears smoothly rather than hit a wall. Figures 1 and 2 here are measured.

On one 32-core local-NVMe workstation, all 121 SF1000 TPC-H and TPC-DS queries finish in 449.82 s, winning 117 of 121 at 30%–40% of DuckDB's peak memory. Sixteen bare `i8g.2xlarge` Spot instances boot with empty local disks — no warm page cache, no standing metadata cluster, no separately billed directory buckets, no thousand-core fleet — just 770 ordinary Zstandard Parquet files in S3 Standard and one `goose` binary per worker. Four minutes and six seconds later, all 22 TPC-H queries are done: six billion rows stream through memory, zero bytes spill, every result matches DuckDB row for row, and the compute bill for those four minutes is 21 cents. After the S3-shuffle comparison finishes and the temporary prefix verifies empty, all 16 machines terminate, leaving no standing node and no byte of intermediate state in the cloud.

Not one character of SQL changed — only how many machines sat underneath and where the data lived.

Yet from the first post through this ninth one, every line we changed lived inside the engine — prefetching, cardinality estimation, adaptive memory control, shuffle transport — while not a single byte in S3 moved. Those 770 files still pay 2013's Parquet format tax.

And at the bottom of Figure 3 in the prologue, one row is still blank.

Next stop: 10 TB (`SF10000`, 60 billion `lineitem` rows) — still on plain S3 Standard, still under the same open Apache Iceberg table — finally filling in that last row.

<p class="blog-foot">All benchmarks ran on unshared AWS Graviton4 (<code>neoverse-v2</code>) Spot instances in <code>us-east-1</code> under Ubuntu 24.04 (Linux 7.0, swap disabled), with every query verified row for row against DuckDB <code>2.0.1</code>. Single-node 121-query benchmarks ran on <code>1 × i8g.8xlarge</code> (32 physical cores, 256 GiB RAM, 192 GiB query limit, local Nitro NVMe RAID-0 on XFS) using the latest build across TPC-H SF1000 (770 Zstandard Parquet files, 231.0 GiB, 6 billion <code>lineitem</code> rows) and TPC-DS SF1000 (1,583 files, 242.8 GiB, 6.35 billion rows), with fresh processes per run verified 100% cold via <code>posix_fadvise(DONTNEED)</code> and <code>mincore()</code> across one alternating back-to-back pair per query (see the <a href="/benchmarks/reproduce">Reproduce guide</a>). Multi-node scaling and shuffle comparisons ran on the immediately preceding build across same-AZ <code>4 / 8 / 16 × i8g.2xlarge</code> clusters (8 physical cores, 64 GiB RAM, 52 GiB query pool, ~11.9 Gbps measured inter-node bandwidth, ~<code>$0.196</code>/node-hour Spot) reading the same 770 TPC-H Parquet files directly from S3 Standard over a regional S3 Gateway Endpoint.</p>
