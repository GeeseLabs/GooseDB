---
title: "GooseDB vs 单机拉满 DuckDB vs 真 Athena DuckDB：1 TB 冷读 S3 的速度与账单"
date: 2026-12-15
order: 11
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "8 分钟阅读"
tags: [benchmarks, distributed, execution, performance]
summary: "在同一份 us-east-1 S3 Standard 1 TB TPC-H（231 GiB ZSTD Parquet）上正面补测官方 Amazon Athena powered by DuckDB（32 DPU / 不限顶 120 DPU）与 192 核单机 DuckDB 2.0.1：128 核 GooseDB Direct TCP 跑出 245.95 秒、全价 On-Demand 仅 $0.52（Spot $0.16），既快过 480 核 Athena Auto（314.10 秒 / $2.73，贵 5.29×）与 192 核单机（368.83 秒 / $1.16），也拆清了 AWS 非线性单卡 50 Gbps 墙与 Athena 扩展税。"
translation: /blog/2026/goosedb-vs-athena-duckdb
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "零改 C++：我们在 duckdb-scales-zero 上用纯 SQL 搓出了一套三层跨 Stage Runtime Filter"
  link: /zh/blog/2026/pure-sql-runtime-filter
---

[上一篇讲 1 TB 多机冷读 S3 实测](./scaling-to-one-terabyte.md)的文章（GooseDB，16 台廉价小机器在 1 TB 冷读 S3 上跑出 245.95 秒）发出去之后，回头重看，其实我应该给 Hannes 和 DuckDB Labs 更多 credit。第一，DuckDB Scales 是 DuckDB Labs 团队自己主导研发的分布式执行扩展，并不是 AWS 在外面硬套的壳子；第二，真 Scales 带有 speculative execution，小查询单机跑赢了直接返回，不会傻等集群；第三，之前那组对比只跑了开源复现版 `duckdb-scales-zero`，既没 speculative execution 也没 skew handling，拿它代表真 Scales 确实不够公道。

措辞不严谨的地方大大方方认账，至于性能本身，争论没有意义，把真东西拉出来跑一遍最省事。

于是我们在同一份 `us-east-1` S3 Standard 上的 1 TB TPC-H（231.00 GiB Zstandard Parquet，770 个文件）里补跑了三组全量 22 题冷读：官方生产预览版的 Amazon Athena powered by DuckDB 两档（限 32 DPU 对齐 128 vCPU，以及默认不限顶最高 120 DPU / 480 vCPU），再加上 AWS 当前能买到的最大号 Graviton4 单机 `r8g.48xlarge`（192 vCPU / 1.5 TiB 内存 / 50 Gbps 网卡）跑原版单机 DuckDB 2.0.1，给足单机和 Scales 两边面子。

结果比预想的更干脆：放开手脚砸 480 核的官方 Athena DuckDB 跑完 22 题花了 314.10 秒，还是比 128 核的 GooseDB（245.95 秒）慢了 1.28 倍；**哪怕一分 Spot 折扣都不吃、按全价 On-Demand 算账，它依然贵了 3.8 到 5.3 倍。**

---

## 先把该给的 credit 给足，再把测试口径摆平

先把事实说清楚。DuckDB Scales 确实是 DuckDB Labs 自己主导研发的分布式执行扩展，和 AWS 合作先落地在 Amazon Athena powered by DuckDB（Public Preview）里，独立开源版预计要到 2027 年上半年才放出。上一篇我们没测它，并不是故意挑软柿子捏，而是目前根本没有可自部署的二进制包。

真把 Athena powered by DuckDB 接进来实测，也会顺带摸清它当下的几条真实局限。它是黑盒托管预览版，`SELECT version()` 返回 `v2.0-cyanoptera`，而 `pragma_platform()`、`duckdb_settings()`、`duckdb_memory()` 和 `duckdb_extensions()` 全部被沙箱拦截，看不到底层 EC2 机型，也不能自选节点规格。预览版里还有一个极容易踩的坑：直接写 `read_parquet('s3://...')` 或 `iceberg_scan(...)` 扫路径，引擎会被静默锁死在单 worker（不超过 4 DPU），根本触发不了多机 Scales，必须把全部 8 张 SF1000 Parquet 表老老实实注册进 AWS Glue Data Catalog。再者，它在 `us-east-1` 的单查询算力顶棚是 124 DPU（实测峰值吃到 120 DPU，按每毫秒 `$0.35 / DPU-hour` 计费），而且因为阶段间数据交换走对象存储，跑在普通 S3 Standard 上并不能享受到官方 100 TB 基准里 S3 Express One Zone 的低延迟红利。

我们在 Glue 建表后分别测了两档 Athena：一档把 `max-dpu-count` 锁在 32 DPU（按官方 1 DPU = 4 vCPU / 16 GiB 算，正好对齐 GooseDB 16 台小机器的 128 vCPU），另一档放开默认上限（22 题里有 17 题吃满 120 DPU，也就是 480 vCPU / 1.92 TiB 内存）。两档都关闭了结果复用并确认每题完整重扫输入字节；客观说，不限顶档紧接在 32 DPU 档之后跑同一批 S3 对象，如果 AWS 服务端黑盒里存在任何透明元数据或底层缓存，也只会偏利 Athena。

另一边，为了把单机垂直扩展的上限摸透，我们在同区域起了一台满配 `r8g.48xlarge`（192 核 Graviton4、1.5 TiB 内存、50 Gbps 网卡）跑原生 DuckDB 2.0.1，开满 192 线程、关闭对象缓存、每条查询独立拉起全新进程确保真冷读 S3 Standard。所有 4 套系统、全部 22 题的结果行数与数值逐题精确对拍一致。

还要顺便解释一下，为什么 GooseDB 故意挑了 16 台非常小的 `r8g.2xlarge`（每台只有 8 vCPU / 64 GiB 内存），而不是买两台大机器凑 128 核。恰恰是因为机器足够小、节点足够碎，数据才藏不进单机内存，几乎每一条 Join 和 Group By 都躲不开跨节点网络重分布——这等于把整个测试故意推向最考验 streaming shuffle 的位置。如果流式 TCP shuffle 真有优势，16 台 8 核小机器就能靠聚合网卡和零落盘交换反杀大机器；如果 shuffle 拖后腿，16 个小节点反而会被网络拆得最惨。

---

## 全景对照：按秒算，也按全价 On-Demand 算

聊成本时如果只拿 Spot 价格去比全托管 Serverless，很容易被质疑“Spot 会被抢占，不算公平对比”。所以这里直接把 **EC2 全价 On-Demand** 摆在主账单里，Spot 作为附加参考并列列出。

由于全程关闭了本地盘缓存且零磁盘 spill，EC2 统一按无本地盘的 `r8g.2xlarge`（`us-east-1` 官方 On-Demand `$0.47128/h`，16 台 `$7.54/h`；Spot `$0.1431/h`，16 台 `$2.29/h`）和 `r8g.48xlarge`（On-Demand `$11.31072/h`；Spot `$3.64–$3.99/h`）计价。Athena powered by DuckDB 预览版已不再按 `$5/TB` 扫描计费，而是按真实消耗的 DPU 毫秒结算（`$0.35 / DPU-hour`，100 ms 起步），数字全部直接取自 AWS API 返回的 `DpuConsumedInMillis`。

| 方案（同桶冷读 S3 Standard，22 题） | 峰值算力 | 22 题总耗时 | 中位耗时 | 相对 GooseDB | 全价 On-Demand | Spot 参考 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| **GooseDB 16×`r8g.2xlarge`（Direct TCP）** | **128 vCPU / 1 TiB** | **245.95 s** | **8.66 s** | **1.00×** | **`$0.52`** | **`$0.16`** |
| Athena DuckDB Scales（默认不限顶） | 120 DPU = 480 vCPU / 1.92 TiB | 314.10 s | 11.19 s | 慢 1.28× | `$2.73`（7.7924 DPU-h，贵 5.29×） | —（比 Spot 贵 17.5×） |
| 单机 DuckDB 2.0.1（`r8g.48xlarge`） | 192 vCPU / 1.5 TiB / 50 Gbps | 368.83 s | 17.54 s | 慢 1.50× | `$1.16`（贵 2.25×） | `$0.37–$0.41` |
| GooseDB 16×`r8g.2xlarge`（S3 Shuffle） | 128 vCPU / 1 TiB | 379.01 s | 12.80 s | 慢 1.54× | `$0.79` | `$0.24` |
| Athena DuckDB Scales（限 32 DPU） | 32 DPU = 128 vCPU / 512 GiB | 659.41 s | 29.23 s | 慢 2.68× | `$1.95`（5.5693 DPU-h，贵 3.78×） | —（比 Spot 贵 12.5×） |
| `duckdb-scales-zero` + 纯 SQL RF（16n） | 128 vCPU / 1 TiB | 696.74 s | 29.19 s | 慢 2.83× | `$1.46` | `$0.44` |

![1 TB TPC-H 冷读 S3 Standard：速度与全价 On-Demand 账单总览](/images/goosedb-vs-athena-duckdb/fig1-overview-zh.png)

哪怕一分 Spot 折扣都不吃，账单的差距依然很干脆：按 `r8g.2xlarge` On-Demand 算，GooseDB 16 节点 Direct TCP 跑完 22 题的活跃算力成本是 `$7.54048 × 245.95 / 3600 = $0.52`。同样跑一轮，192 核单机 `r8g.48xlarge` On-Demand 要 `$1.16`（贵 2.25 倍，还慢 1.50 倍）；同 128 核的 Athena 32 DPU 实付 `5.5693 × $0.35 = $1.95`（贵 3.78 倍，慢 2.68 倍）；不限顶的 Athena 480 核实付 `7.7924 × $0.35 = $2.73`（贵 5.29 倍，依然慢 1.28 倍）。如果放到弹性 Spot 上，GooseDB 降到 `$0.16`，比 Athena 两档分别便宜 12.5 倍和 17.5 倍。

表里还有一行特别耐人寻味：我们之前自己拼出来的开源 `duckdb-scales-zero`（加上纯 SQL runtime filter 之后，128 核跑出 696.74 秒、`r8g` On-Demand 折算 `$1.46`），跟 AWS 线上生产版 Athena 32 DPU（同样 128 核，659.41 秒）在耗时上只差了 5.7%。这说明之前抓出来的瓶颈并不是因为 `duckdb-scales-zero` 写得太粗糙，而是两套系统撞在了同一堵 S3 Standard 对象存储的墙上。

---

## 给单机 DuckDB 塞满 192 核之后，撞上了哪面墙？

先把掌声给到单机 DuckDB 2.0.1。把这 1 TB 数据放进 `r8g.48xlarge`（192 核、1.5 TiB 内存，整套 22 题峰值 RSS 才 199.6 GiB，连内存的零头都没吃满），它用 368.83 秒跑完了全部 22 题，完全不需要任何跨节点网络传输或对象存储落盘。

这个成绩意味着什么？在同桶冷读 S3 Standard 下，单机 DuckDB 2.0.1 22 题全胜 128 核的 Athena 32 DPU（快 1.79 倍，全价 On-Demand 账单 `$1.16` 也比 Athena 32 DPU 的 `$1.95` 便宜），甚至在 9 道重连接或低扫描量查询上（Q02、Q08、Q09、Q11、Q13、Q16、Q17、Q21、Q22）反杀了峰值 480 核的 Athena 不限顶档——哪怕面对 16 节点 GooseDB Direct TCP，它也在 Q02（4.54 s vs 5.00 s）、Q13（6.86 s vs 9.09 s）、Q20（20.48 s vs 21.33 s）和 Q22（3.18 s vs 3.29 s）这 4 题上略胜一筹。只要数据能放进一台大机器的内存里，且瓶颈在计算和连接而不是扫描，零 shuffle 的单机内存执行永远是最干净的路。

但往细处看 CPU 利用率，单机垂直扩展的物理天花板就露出来了。整套 22 题跑下来，`r8g.48xlarge` 这 192 个物理核的加权平均 CPU 利用率只有 16.1%。除了 Q13 这样纯内存哈希聚合主导的查询能把 CPU 顶到 58.8%，一旦碰到扫描 `lineitem` 的纯读题，机器几乎全在干等：Q06 跑了 14.14 秒，192 核利用率只有 8.7%；Q12 跑了 24.29 秒，CPU 利用率跌到 7.6%；Q19 跑了 21.29 秒，也只有 10.6%。

原因叠了两层，第一层很多人默认是线性的，其实不是：AWS 网卡带宽在顶配大机上会撞单卡硬墙。`r8g.48xlarge` 虽然堆了 192 核，但只配了 1 张网卡，基线和峰值锁死在 50 Gbps（折合每核 0.26 Gbps，没有任何突发余量）；反观单台只有 8 核的 `r8g.2xlarge`，单机基线 3.75 Gbps、Nitro 突发 15 Gbps，16 台拼在一起只有 128 核（比 `r8g.48xlarge` 少三分之一，时薪也便宜三分之一：`$7.54/h` vs `$11.31/h`），聚合出来的持续基线就有 60 Gbps（本身就比 192 核大机宽），短查询突发顶棚更是拉到 240 Gbps（每核 1.88 Gbps）。

从网卡计数器量出来的实测吞吐把这两层差距照得一清二楚。在 Q01 上，单机 DuckDB 已经把单卡打到了 44.9 Gbps（7.60 秒），几乎贴着 50 Gbps 物理上限跑，而 16 节点 GooseDB 拉出了 58.2 Gbps（5.85 秒），直接跨过单机硬件天花板。到了 Q06、Q14、Q19 这几道冷扫 128 个 `lineitem` 文件的题，GooseDB 靠 16 张独立网卡加 16 条独立预取管线冲到了 93.9 Gbps、67.5 Gbps 和 67.2 Gbps（Q06 仅 3.60 秒、Q12 7.16 秒、Q19 7.12 秒）；而单机 DuckDB 在 50 Gbps 硬墙之下，单进程 `httpfs` 冷拉大量 Parquet footer 和列 range GET 的有效吞吐还进一步掉到了 16.5–23.9 Gbps，后面站着 192 个 Graviton4 核心，其中 175 个只能原地发呆。最后整套 22 题下来，128 核的小集群还是赢了 192 核单机 18 场、总耗时快 1.50 倍，按全价 On-Demand 算便宜 2.25 倍（`$0.52` vs `$1.16`）。

> **单机能堆出 192 核和 1.5 TiB 内存，但 AWS 的非对称网卡曲线和单进程冷读管线，把它们统统关在了 S3 门外。**

![AWS 非线性网卡曲线与 192 核单机 DuckDB CPU 利用率](/images/goosedb-vs-athena-duckdb/fig2-nic-and-cpu-zh.png)

---

## 真 Athena DuckDB Scales 到底赢了什么，又输给了什么？

现在来看主角之一的官方 Amazon Athena powered by DuckDB。

先看 speculative execution：它确实在真实工作，不是 PPT 特性。在默认不限顶档的 Q22 上，Athena 只用了 4 DPU（也就是单 worker 的 16 vCPU），13.17 秒出结果，整条查询只收了 `$0.0051`（不到一分钱），而同样这题在 32 DPU 档里却拉起了 28 DPU、花了 `$0.0330`。小查询或高过滤比查询在单节点先撞线时，speculative execution 确实把集群调度开销省下来了。

但一旦数据量来到 1 TB，剩下的 21 道题里，单机推测执行全部没跑赢，Athena 悉数切进了多机分布式模式（48 到 120 DPU），接下来的数字就非常诚实了。

先看同算力（128 vCPU 对 128 vCPU）：Athena 32 DPU 跑了 659.41 秒，GooseDB Direct TCP 跑了 245.95 秒——GooseDB 22 题全胜，快 2.68 倍，按全价 On-Demand 便宜 3.78 倍（`$0.52` vs `$1.95`），Spot 则便宜 12.5 倍。更有意思的是拿 GooseDB 自己关掉 TCP、强切到 S3 Standard Shuffle 的模式来比：同样 128 核、同样经 S3 Standard 交换中间数据，GooseDB S3 Shuffle 跑了 379.01 秒（On-Demand `$0.79`），依然比 Athena 32 DPU 快了 1.74 倍且更便宜。这很大程度上说明两件事：除了对象存储 shuffle 本身的物理开销，GooseDB 的分布式计划与跨阶段数据裁剪也帮它少写少读了不少中间字节（这里因 Athena 沙箱不暴露每阶段 shuffle 字节数，只能从时间差和已知的 S3 shuffle 机制做机理推断，不是直接测出的字节对比）。

再看放开手脚砸核数（480 vCPU 对 128 vCPU）：Athena 不限顶档在 17 道题上直接拉满 120 DPU（480 核、1.92 TiB 内存），靠 3.75 倍的算力在 4 道大扫描或深聚合题上反超了 128 核 GooseDB——Q07（10.32 s vs 14.63 s）、Q14（7.66 s vs 8.44 s）、Q18（13.38 s vs 21.62 s）和 Q20（15.88 s vs 21.33 s）。可即便如此，其余 18 题还是 128 核 GooseDB 更快，总耗时 314.10 秒依然慢了 1.28 倍。

更扎心的是 Athena 自己从 32 DPU 扩到 120 DPU 的账单弹性。峰值算力翻了 3.75 倍，总耗时从 659.41 秒压到 314.10 秒，提速 2.10 倍（扩展效率约 56%）；可因为按 DPU-hour 计费，跑快 2.10 倍的代价是总账单反涨了 39.9%（从 5.57 DPU-h / `$1.95` 涨到 7.79 DPU-h / `$2.73`）。拆到重 shuffle 的多表连接上看得更清楚：Q09 从 50.13 秒降到 31.71 秒（快了 1.58 倍），账单却从 `$0.1514` 暴涨到 `$0.3483`（贵了 130%）；Q21 从 77.78 秒降到 34.60 秒，单题账单直接干到了 `$0.3830`——只跑一条 Q21，花掉的钱已经超过 16 节点 GooseDB `r8g` On-Demand 跑完三分之二套 TPC-H 的成本，更超过 `r8g` Spot 跑完全部 22 题（`$0.16`）的两倍。

![Athena DuckDB 32 DPU 至 120 DPU 扩展税与单题账单变化](/images/goosedb-vs-athena-duckdb/fig3-athena-scaling-tax-zh.png)

这里也要替 DuckDB Labs 说句公道话：他们自己发表的 100 TB DuckDB Scales 基准测试跑在 S3 Express One Zone 上，而不是普通 S3 Standard。S3 Express One Zone 把单次 PUT/GET 延迟压到个位数毫秒，能帮对象存储 shuffle 挡掉很大一部分小文件与阶段屏障开销——但绝大多数公司的数据湖本来就躺在 S3 Standard 上，而且 S3 Express 的存储和请求单价本身就是另一笔账。

---

## 逐题数据与公道前提

把全部 22 题的实测数字摊开，三种架构各自擅长什么一目了然（Athena 两档耗时为端到端 wall time，引擎内部耗时与之仅差约 0.2 秒/题的队列开销）：

![全部 22 道 1 TB TPC-H 逐题冷读耗时对比](/images/goosedb-vs-athena-duckdb/fig4-per-query-22q-zh.png)

| 题号 | GooseDB 16n TCP (128c) | GooseDB 16n S3 (128c) | Athena Auto (≤480c) | Auto 峰值 DPU | Auto 账单 | 单机 `r8g` (192c) | `r8g` CPU% / RSS | Athena 32 DPU (128c) | 32-DPU 账单 |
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
| **总计** | **245.95 s** | **379.01 s** | **314.10 s** | **max 120** | **`$2.73`** | **368.83 s** | **16.1% / 199.6 G** | **659.41 s** | **`$1.95`** |

有几个容易被忽略的公道前提，得老实交代清楚。Athena powered by DuckDB 是全托管 Serverless，不用管 EC2 扩缩容、Spot 抢占或者空闲计费；如果一天只跑三条 1 TB 报表，Athena 跑完立刻归零，而一个 24 小时挂着不缩容的 16 节点 `r8g.2xlarge` 集群每天要交约 `$181` On-Demand（或 `$55` Spot）的站岗费。GooseDB 虽然支持按需拉起无状态 worker 和空闲缩零，但弹性运维和冷启动确实是自建集群绕不开的工程账。另外，Athena 本身还在 Public Preview，这些数字只代表当下预览版在 S3 Standard 上的实测截面；反过来，480 核 Athena 在 Q07 和 Q18 上干脆利落地跑赢了 128 核 GooseDB，也提醒我们自己的分布式聚合和连接执行器还有不少可以继续压榨的空间。

---

## 尾声

写完这轮实测，其实最让我感慨的不是谁赢了多少倍，而是物理约束有多诚实。

单机拉满到 192 核 1.5 TiB 内存，看着像一台无所不能的巨兽，结果一接上冷 S3 Standard，就像让 192 个壮汉排成一排去接同一根花园水管里的水，干活的永远只有最前面那十几个，剩下的一百七十多个只能端着桶排队。把水管换粗的办法很土，就是故意拆成 16 台 8 核小机器各接一根管子；可一旦拆成多机，中间数据怎么传立刻决定了你是在水里游泳还是在泥里打滚——走 Direct TCP 流式交换，128 核就能把 480 核按在地上摩擦，连全价 On-Demand 账单都只有对方的五分之一到三分之一；走 S3 Standard 落盘中转，哪怕你是 DuckDB Labs 亲手打造的官方 Scales，也得老老实实替每一次阶段落盘和重读交过路费。

下一步该试的，大概是把数据再放大一个量级到 10 TB，看看当单机内存彻底装不下时，几套方案的曲线还会拉出多大的剪刀差。

---

*测试口径说明：全部实测均在 AWS `us-east-1` 同一份 TPC-H SF1000 数据集（231.00 GiB、770 个 Zstandard 压缩 Parquet 文件）上完成，冷读 S3 Standard，22 条查询在全部系统间逐题核对行数与结果值一致。Athena powered by DuckDB（Preview，Glue Data Catalog 注册表）关闭结果复用并确认全量重扫，按官方 `$0.35 / DPU-hour` 毫秒级账单字段精确结算；单机 DuckDB 2.0.1（`r8g.48xlarge`，192 vCPU / 1.5 TiB RAM / 50 Gbps）禁用对象缓存且 0 磁盘 spill 并按查询重启进程确保冷读；GooseDB 集群（16 × `r8g.2xlarge`，128 vCPU / 1 TiB RAM）关闭本地缓存且 0 spill。EC2 成本统一按 `us-east-1` 官方 Linux On-Demand 与实时 Spot 单价折算。*
