---
title: "GooseDB vs. a 192-Core DuckDB vs. Amazon Athena DuckDB: 1 TB on S3, Speed and Real Cost"
date: 2026-12-15
order: 11
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "8 min read"
tags: [benchmarks, distributed, execution, performance]
summary: "Head-to-head on the exact same 1 TB TPC-H dataset in us-east-1 S3 Standard: 128-vCPU GooseDB Direct TCP finishes all 22 queries in 245.95 s for $0.52 full On-Demand ($0.16 Spot)—beating uncapped 480-vCPU Amazon Athena powered by DuckDB (314.10 s, $2.73, 5.29× pricier), 192-core single-node DuckDB 2.0.1 (368.83 s, $1.16), and matched 128-vCPU Athena 32 DPU (659.41 s, $1.95)."
translation: /zh/blog/2026/goosedb-vs-athena-duckdb
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Zero C++ changed: building a three-tier cross-stage runtime filter in pure SQL on duckdb-scales-zero"
  link: /blog/2026/pure-sql-runtime-filter
---

Someone asked me whether I had ever benchmarked GooseDB against Amazon Athena powered by DuckDB. At first that sounded absurd—how do you run a fair head-to-head comparison against a closed-box serverless service? Then I thought again: why not? End-to-end query latency and the actual bill are what users experience anyway. So I went back and re-ran TPC-H SF1000 against it, and after seeing the numbers, I have to admit: I should've given Hannes and his team more credit.

Using the exact same 1 TB TPC-H dataset sitting in `us-east-1` S3 Standard (231.00 GiB across 770 Zstandard Parquet files), we ran three more full 22-query cold sweeps: official Amazon Athena powered by DuckDB at two tiers (capped at 32 DPU to match 128 vCPU, and uncapped auto-scaling peaking at 120 DPU / 480 vCPU), plus vanilla single-node DuckDB 2.0.1 on the largest Graviton4 box AWS sells (`r8g.48xlarge`: 192 vCPU, 1.5 TiB RAM, 50 Gbps NIC).

Here is the short version up front: maxed-out single-node DuckDB 2.0.1 finished all 22 queries in 368.83 s, beating 128-core Athena on all 22 queries and even outrunning 480-core Athena on 9 join-heavy ones. Meanwhile, uncapped official Athena DuckDB threw 480 vCPUs at the workload, finished in 314.10 s, and still came in 1.28× slower than 128-vCPU GooseDB (245.95 s). **Even if you strip away every penny of Spot discount and price GooseDB at full On-Demand EC2 rates, Athena still costs 3.8× to 5.3× more.**

---

## Giving real credit first, then leveling the field

First, let's be clear about where that credit belongs. DuckDB Scales was built by Hannes and the DuckDB Labs team—not bolted on externally by AWS—and is shipping first inside Amazon Athena powered by DuckDB (Public Preview), with the standalone open-source release planned for H1 2027. Real Scales ships both speculative execution (racing a single local DuckDB worker so small queries don't wait on the fleet) and skew handling, neither of which existed in our open-source `duckdb-scales-zero` prototype. I didn't skip standalone Scales out of convenience earlier; there simply isn't a self-hosted binary you can deploy yet.

Actually running Athena's DuckDB preview also surfaces a few very concrete limitations of how it works today. It's a closed-box managed service: `SELECT version()` reports `v2.0-cyanoptera`, while `pragma_platform()`, `duckdb_settings()`, `duckdb_memory()`, and `duckdb_extensions()` are all blocked by the sandbox, so you can't inspect or choose the underlying EC2 hardware. There is also a quiet trap in the preview: querying `read_parquet('s3://...')` or `iceberg_scan(...)` directly pins execution to a single worker (at most 4 DPU), so multi-node Scales never engages unless you register all eight SF1000 Parquet tables in the AWS Glue Data Catalog first. Beyond that, `us-east-1` caps a single query at 124 DPU (peaking at 120 DPU in our runs, metered per millisecond at `$0.35 / DPU-hour`), and because stage hand-offs go through object storage, running against everyday S3 Standard doesn't get the single-digit-millisecond latency of S3 Express One Zone used in DuckDB Labs' 100 TB benchmark.

Once the tables were registered in Glue, we ran two workgroup settings: one capped `max-dpu-count` at 32 DPU (at AWS's published 1 DPU = 4 vCPU / 16 GiB ratio, matching our 16-node GooseDB cluster at 128 vCPU), and one left uncapped (17 of the 22 queries hit 120 DPU, or 480 vCPU and 1.92 TiB RAM). Both disabled result reuse and confirmed full input byte rescans on every query; to be completely fair, the uncapped sweep ran right after the 32-DPU sweep over the same S3 objects, so any invisible AWS-side caching could only have helped Athena.

On the single-node side, we spun up a maxed-out `r8g.48xlarge` in the same region (192 Graviton4 vCPUs, 1.5 TiB RAM, 50 Gbps NIC) running DuckDB 2.0.1 with all 192 threads enabled, object caching turned off, and a fresh process launched per query so every read came cold off S3 Standard. Every system passed 22/22 exact row-count and value verification against every other system.

One deliberate choice on our side is worth explaining too: we ran GooseDB on sixteen tiny `r8g.2xlarge` nodes (just 8 vCPU and 64 GiB RAM each) rather than two big boxes totaling 128 cores. Splitting 128 cores across sixteen small nodes puts maximum pressure on cross-node network exchange—data can't hide inside one giant machine's RAM, so nearly every join and aggregation has to cross the wire. That's the whole point: if streaming TCP shuffle really pays off, sixteen tiny boxes should aggregate enough S3 NIC bandwidth and stream cleanly enough to beat much bigger setups; if the shuffle layer stumbles, sixteen small nodes are the first place it shows.

---

## The full sweep: wall time and full On-Demand cost

Comparing EC2 Spot prices against a fully managed serverless service always invites a fair objection: Spot instances can be interrupted. So in the table below, **full On-Demand EC2** is the headline bill, with Spot listed alongside as a reference.

With local disk caching disabled and zero disk spill throughout (single-node peak RSS topped out at 199.6 GiB out of 1.5 TiB), EC2 runs are priced on diskless Graviton4 instances: `r8g.2xlarge` (8 vCPU, 64 GiB RAM, `$0.47128/hr` On-Demand or `$7.54/hr` for 16 nodes; `$0.1431/hr` Spot or `$2.29/hr` for 16 nodes) and `r8g.48xlarge` (192 vCPU, 1.5 TiB RAM, `$11.31072/hr` On-Demand; `$3.64–$3.99/hr` Spot). Athena powered by DuckDB no longer bills at the old `$5/TB` scanned rate; it meters active compute at `$0.35 / DPU-hour` in 100 ms increments, taken directly from each query's `DpuConsumedInMillis` receipt.

| System (22q cold S3 Standard, `us-east-1`) | Peak compute | Total wall (22q) | Median | vs. GooseDB | Full On-Demand | Spot ref |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| **GooseDB 16× `r8g.2xlarge` (Direct TCP)** | **128 vCPU / 1 TiB** | **245.95 s** | **8.66 s** | **1.00×** | **`$0.52`** | **`$0.16`** |
| Athena DuckDB Scales (Auto, uncapped) | 120 DPU = 480 vCPU / 1.92 TiB | 314.10 s | 11.19 s | 1.28× slower | `$2.73` (7.7924 DPU-h, 5.29×) | — (17.5× vs. Spot) |
| Single-node DuckDB 2.0.1 (`r8g.48xlarge`) | 192 vCPU / 1.5 TiB / 50 Gbps | 368.83 s | 17.54 s | 1.50× slower | `$1.16` (2.25×) | `$0.37–$0.41` |
| GooseDB 16× `r8g.2xlarge` (S3 Shuffle) | 128 vCPU / 1 TiB | 379.01 s | 12.80 s | 1.54× slower | `$0.79` | `$0.24` |
| Athena DuckDB Scales (capped at 32 DPU) | 32 DPU = 128 vCPU / 512 GiB | 659.41 s | 29.23 s | 2.68× slower | `$1.95` (5.5693 DPU-h, 3.78×) | — (12.5× vs. Spot) |
| `duckdb-scales-zero` + pure-SQL RF (16n) | 128 vCPU / 1 TiB | 696.74 s | 29.19 s | 2.83× slower | `$1.46` | `$0.44` |

![1 TB Cold TPC-H on S3 Standard: Wall Time vs. Full On-Demand Cost](/images/goosedb-vs-athena-duckdb/fig1-overview-en.png)

Even with zero Spot discount, the spread is clean. On `r8g.2xlarge` On-Demand pricing, GooseDB 16-node Direct TCP runs all 22 queries for `$7.54048 × 245.95 / 3600 = $0.52`. The exact same sweep costs `$1.16` On-Demand on single-node `r8g.48xlarge` (2.25× more expensive and 1.50× slower), `$1.95` on matched 128-core Athena 32 DPU (`5.5693 × $0.35`, 3.78× more expensive and 2.68× slower), and `$2.73` on uncapped 480-core Athena (`7.7924 × $0.35`, 5.29× more expensive while still 1.28× slower). On Spot, GooseDB drops to `$0.16`—12.5× and 17.5× cheaper than the two Athena tiers.

One other row in that table is worth a double take. Our open-source `duckdb-scales-zero` with pure-SQL runtime filters finished in 696.74 s on 128 vCPUs (`$1.46` on `r8g` On-Demand)—just 5.7% away from official production Athena DuckDB Scales at 32 DPU (659.41 s on the same 128 vCPUs). The bottleneck we saw earlier wasn't a flaw in an amateur prototype. Both engines were hitting the exact same S3 Standard wall.

---

## Maxing out single-node DuckDB at 192 cores—and where the wall is

First, full credit to single-node DuckDB 2.0.1. Given a 192-core, 1.5 TiB `r8g.48xlarge` (peak RSS across all 22 queries topped out at just 199.6 GiB, barely denting RAM), it tore through all 22 queries in 368.83 s with zero network shuffles and zero intermediate files.

That number says a lot. On cold S3 Standard, one DuckDB process beat 128-core Athena 32 DPU on all 22 queries (1.79× faster, and cheaper even at full On-Demand: `$1.16` vs. `$1.95`), and beat 480-core uncapped Athena on 9 of the 22 queries—the join-heavy or selective ones (`Q02, Q08, Q09, Q11, Q13, Q16, Q17, Q21, Q22`). Even against 16-node GooseDB Direct TCP, single-node DuckDB edged ahead on four queries: Q02 (4.54 s vs. 5.00 s), Q13 (6.86 s vs. 9.09 s), Q20 (20.48 s vs. 21.33 s), and Q22 (3.18 s vs. 3.29 s). Whenever your working set fits in one machine and compute or joins dominate over raw S3 scan, zero-shuffle local memory is still tough to beat.

Then you look at CPU utilization, and the vertical-scaling wall shows up in plain sight. Across all 22 queries, those 192 Graviton4 cores averaged a weighted CPU utilization of just 16.1%. Aside from compute-heavy hash aggregation on Q13 (58.8% CPU), every scan-heavy `lineitem` query spent most of its life waiting on the wire: Q06 took 14.14 s at 8.7% CPU, Q12 took 24.29 s at 7.6% CPU, and Q19 took 21.29 s at 10.6% CPU.

Two factors compound here, starting with an AWS hardware quirk that catches people off guard: EC2 network bandwidth does not scale linearly up to the biggest box. An `r8g.48xlarge` packs 192 vCPUs behind a single 50 Gbps NIC—baseline and peak both flat at 50 Gbps (`0.26 Gbps/vCPU`, zero burst headroom). By contrast, a small 8-vCPU `r8g.2xlarge` gets 3.75 Gbps baseline and bursts up to 15 Gbps on Nitro. Putting sixteen of them together gives a third *fewer* cores (128 vs. 192 vCPUs) at a third *lower* hourly price (`$7.54/hr` vs. `$11.31/hr`), yet yields 60 Gbps sustained baseline—already wider than the 192-core box—and 240 Gbps burst peak (`1.88 Gbps/vCPU`).

Real NIC byte counters show both halves of the gap clearly. On Q01, single-node DuckDB actually pushed 44.9 Gbps (`7.60 s`), brushing right against its 50 Gbps hardware wall, while 16-node GooseDB pulled 58.2 Gbps (`5.85 s`) straight past what one `48xlarge` can physically ingest. On selective `lineitem` sweeps across 128 Parquet files—Q06, Q14, and Q19—GooseDB's sixteen independent NICs and prefetch pipelines burst to 93.9 Gbps, 67.5 Gbps, and 67.2 Gbps (finishing Q06 in 3.60 s, Q12 in 7.16 s, and Q19 in 7.12 s). Meanwhile, single-node DuckDB's `httpfs` cold footer and range-GET path didn't even fill its 50 Gbps pipe, dropping to 16.5–23.9 Gbps and leaving 175 of its 192 cores waiting on the wire. Across all 22 queries, the 128-core cluster beats the 192-core box on 18 of 22 queries, finishes 1.50× faster, and costs 2.25× less at full On-Demand rates (`$0.52` vs. `$1.16`).

> **One machine can pack 192 cores and 1.5 TiB of RAM, and AWS's flat 50 Gbps NIC ceiling plus single-process cold S3 concurrency will still lock most of them outside the data.**

![AWS NIC Ceiling vs. Measured Cold S3 Throughput and Single-Node CPU Utilization](/images/goosedb-vs-athena-duckdb/fig2-nic-and-cpu-en.png)

---

## What real Athena DuckDB Scales gets right—and what it pays for

Now for official Amazon Athena powered by DuckDB.

First, speculative execution is genuinely working here—it isn't slideware. On Q22 in uncapped Auto mode, Athena finished on a single 4-DPU worker (16 vCPU) in 13.17 s for half a cent (`$0.0051`), whereas the capped 32-DPU run spun up 28 DPU and billed `$0.0330` for the same query. When a small or selective query finishes locally before the fleet warms up, speculative execution works exactly as advertised.

At 1 TB, though, single-node speculation lost the race on the other 21 queries, and every one of them dropped into multi-worker distributed execution (48 to 120 DPU). From there, the numbers tell a clean story.

At matched 128 vCPUs, GooseDB Direct TCP (245.95 s) swept Athena 32 DPU (659.41 s) on all 22 queries—2.68× faster at 3.78× lower On-Demand cost (`$0.52` vs. `$1.95`), and 12.5× lower on Spot. Even when we turned off GooseDB's TCP streaming exchange and forced it onto S3 Standard Shuffle on the exact same 128 cores, GooseDB S3 Shuffle still finished in 379.01 s (`$0.79` On-Demand), beating Athena 32 DPU by 1.74× on speed while still costing far less. Because the Athena sandbox hides per-stage shuffle byte counts, we can't prove how much of that extra 1.74× comes from intermediate byte volume versus stage scheduling overhead, though our own TCP-vs-S3 ablation strongly points to distributed plan pruning and exchange overhead compounding each other.

Uncapping Athena lets it throw 120 DPU (480 vCPUs, 1.92 TiB RAM)—3.75× our core count—at 17 of the 22 queries. That brute-force fan-out wins four queries outright against 128-core GooseDB: Q07 (10.32 s vs. 14.63 s), Q14 (7.66 s vs. 8.44 s), Q18 (13.38 s vs. 21.62 s), and Q20 (15.88 s vs. 21.33 s). Even with 3.75× the cores, GooseDB still wins the other 18 queries and finishes 1.28× faster overall (245.95 s vs. 314.10 s).

The billing elasticity between Athena's two tiers is even more telling. Scaling peak compute 3.75× from 32 DPU to 120 DPU cut total wall time by 2.10× (56% scaling efficiency), which means going 2.10× faster pushed the total DPU-hour bill up by 39.9% (`5.57 → 7.79` DPU-h, `$1.95 → $2.73`). On heavy multi-way joins, the curve bends hard: Q09 sped up 1.58× (50.13 s → 31.71 s) while its bill jumped 130% (`$0.151 → $0.348`). Q21 sped up from 77.78 s to 34.60 s at a single-query cost of `$0.383`—over 70% of GooseDB's entire 22-query `r8g` On-Demand bill (`$0.52`), and more than double GooseDB's entire 22-query `r8g` Spot bill (`$0.16`).

![The Athena Scaling Tax: 32 DPU to 120 DPU Wall Time vs. Bill Shift](/images/goosedb-vs-athena-duckdb/fig3-athena-scaling-tax-en.png)

To be completely fair to DuckDB Labs, their published 100 TB DuckDB Scales benchmark ran on S3 Express One Zone, not S3 Standard. Single-digit millisecond PUT/GET latency takes a big bite out of object-storage stage-handoff overhead. Most real data lakes, however, live on S3 Standard, and moving petabytes into S3 Express carries its own storage and request bill.

---

## Per-query breakdown and honest caveats

Putting all 22 queries side by side makes each architecture's sweet spot obvious (Athena times are end-to-end wall times; engine execution times sit about 0.2 s/query lower):

![All 22 TPC-H SF1000 Cold S3 Queries Side by Side](/images/goosedb-vs-athena-duckdb/fig4-per-query-22q-en.png)

| Query | GooseDB 16n TCP (128c) | GooseDB 16n S3 (128c) | Athena Auto (≤480c) | Auto peak DPU | Auto bill | Single `r8g` (192c) | `r8g` CPU% / RSS | Athena 32 DPU (128c) | 32-DPU bill |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 5.85 s | 7.02 s | 7.08 s | 120 | `$0.064` | 7.60 s | 25.9% / 43.3 G | 23.58 s | `$0.069` |
| Q02 | 5.00 s | 8.63 s | 10.28 s | 68 | `$0.045` | 4.54 s | 11.1% / 11.3 G | 12.95 s | `$0.035` |
| Q03 | 14.01 s | 21.45 s | 17.82 s | 120 | `$0.140` | 21.69 s | 13.1% / 58.5 G | 44.43 s | `$0.134` |
| Q04 | 8.89 s | 13.26 s | 11.30 s | 120 | `$0.112` | 15.42 s | 13.1% / 32.4 G | 30.22 s | `$0.090` |
| Q05 | 17.81 s | 26.45 s | 18.89 s | 120 | `$0.154` | 21.09 s | 15.2% / 64.1 G | 39.43 s | `$0.118` |
| Q06 | 3.60 s | 4.21 s | 6.26 s | 120 | `$0.055` | 14.14 s | 8.7% / 41.3 G | 15.82 s | `$0.044` |
| Q07 | 14.63 s | 23.69 s | 10.32 s | 120 | `$0.100` | 26.65 s | 12.1% / 78.4 G | 28.34 s | `$0.084` |
| Q08 | 15.93 s | 25.64 s | 19.45 s | 120 | `$0.177` | 17.80 s | 18.8% / 90.4 G | 50.08 s | `$0.151` |
| Q09 | 23.99 s | 43.39 s | 31.71 s | 120 | `$0.348` | 24.44 s | 25.0% / 154.8 G | 50.13 s | `$0.151` |
| Q10 | 15.10 s | 27.58 s | 16.48 s | 120 | `$0.157` | 24.48 s | 12.8% / 102.9 G | 35.89 s | `$0.107` |
| Q11 | 3.23 s | 5.24 s | 9.12 s | 84 | `$0.056` | 5.00 s | 8.3% / 11.6 G | 10.21 s | `$0.028` |
| Q12 | 7.16 s | 11.06 s | 11.08 s | 120 | `$0.110` | 24.29 s | 7.6% / 40.8 G | 37.69 s | `$0.113` |
| Q13 | 9.09 s | 25.28 s | 10.41 s | 72 | `$0.063` | 6.86 s | 58.8% / 120.2 G | 14.38 s | `$0.041` |
| Q14 | 8.44 s | 12.34 s | 7.66 s | 120 | `$0.071` | 17.28 s | 12.8% / 81.0 G | 21.36 s | `$0.063` |
| Q15 | 6.48 s | 9.60 s | 8.98 s | 120 | `$0.084` | 15.03 s | 14.6% / 76.3 G | 20.93 s | `$0.061` |
| Q16 | 3.57 s | 9.64 s | 10.31 s | 48 | `$0.035` | 3.90 s | 12.4% / 24.5 G | 10.96 s | `$0.029` |
| Q17 | 5.33 s | 7.12 s | 18.89 s | 120 | `$0.166` | 13.73 s | 20.7% / 62.2 G | 30.13 s | `$0.089` |
| Q18 | 21.62 s | 27.26 s | 13.38 s | 120 | `$0.137` | 27.41 s | 16.9% / 138.7 G | 30.12 s | `$0.090` |
| Q19 | 7.12 s | 7.78 s | 11.03 s | 120 | `$0.110` | 21.29 s | 10.6% / 83.1 G | 27.46 s | `$0.081` |
| Q20 | 21.33 s | 17.49 s | 15.88 s | 120 | `$0.156` | 20.48 s | 11.2% / 71.3 G | 34.17 s | `$0.102` |
| Q21 | 24.52 s | 34.90 s | 34.60 s | 120 | `$0.383` | 32.52 s | 24.0% / 199.6 G | 77.78 s | `$0.238` |
| Q22 | 3.29 s | 9.97 s | 13.17 s | 4 | `$0.005` | 3.18 s | 25.9% / 17.1 G | 13.33 s | `$0.033` |
| **Total** | **245.95 s** | **379.01 s** | **314.10 s** | **max 120** | **`$2.73`** | **368.83 s** | **16.1% / 199.6 G** | **659.41 s** | **`$1.95`** |

A few honest caveats belong right next to that table. Athena powered by DuckDB is fully managed serverless: zero EC2 provisioning, zero Spot interruptions, and zero idle bill. If you run three 1 TB reports a day, Athena bills pennies and shuts off, whereas leaving sixteen `r8g.2xlarge` nodes idling 24 hours a day costs roughly `$181` On-Demand (`$55` Spot) just to stand around—GooseDB does support on-demand stateless workers and scale-to-zero, but managing elastic capacity is still real engineering work. Athena's DuckDB engine is also still in Public Preview, so these numbers are a snapshot of today's preview on S3 Standard rather than a final verdict on GA. And 480-core Athena did beat 128-core GooseDB cleanly on Q07 and Q18, which is a healthy reminder that our own distributed aggregation and join paths still have room to tighten up.

---

## Postscript

What stuck with me after running all four setups wasn't any single speedup multiple, but how stubbornly physical bottlenecks refuse to negotiate.

A 192-core, 1.5 TiB `r8g.48xlarge` looks unstoppable on paper. Point it at cold S3 Standard, and it turns into 192 people standing in line behind a single garden hose—fifteen of them filling buckets while the other 175 wait their turn. Splitting the work across sixteen small 8-core machines gives everyone a hose of their own, and the moment you do that, the exchange layer decides everything: stream intermediate rows over Direct TCP and 128 cores outrun 480 at a fifth to a third of the full On-Demand cost; stage them through S3 Standard, and even official DuckDB Scales built by DuckDB Labs itself pays the full toll on every barrier.

The next experiment is obvious: push the dataset up to 10 TB, where a single machine runs out of RAM altogether, and watch how wide the gap opens when every engine has to scale out.

---

*Methodology: All runs queried the same TPC-H SF1000 dataset in AWS `us-east-1` (231.00 GiB across 770 Zstandard Parquet files), reading cold from S3 Standard, with 22/22 exact row-count and value agreement across every system. Amazon Athena powered by DuckDB (Preview, Glue Data Catalog tables) disabled result reuse, verified full input rescans, and was billed directly from AWS API `DpuConsumedInMillis` receipts at `$0.35 / DPU-hour`. Single-node DuckDB 2.0.1 (`r8g.48xlarge`, 192 vCPU, 1.5 TiB RAM, 50 Gbps) ran with object caching disabled, zero disk spill, and a fresh process per query; GooseDB (`16× r8g.2xlarge`, 128 vCPU, 1 TiB RAM total) ran with local caching disabled and zero spill. EC2 costs use `us-east-1` official Linux On-Demand and live Spot rates.*
