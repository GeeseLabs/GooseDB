---
title: "动手复现一个山寨版：用纯 Python 和 DuckDB 2.0.1 搭出 duckdb-scales-zero"
date: 2026-12-14
order: 9
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "6 min read"
tags: [distributed, architecture, benchmarks, sql]
summary: "为了在完全相同的 16 台 AWS 机器和 S3 数据集上验证“拆 SQL 传 Parquet”这条路到底跑得多快，我们用纯 Python + 未改一行 C++ 的 DuckDB 2.0.1 复现了一套开源原型 duckdb-scales-zero：靠 EXPLAIN (SQL) 借壳优化、靠条件 PUT 原子提交、靠本地/分布式竞速保底低延迟。在 1 TB TPC-H 上 22/22 精确跑通，耗时 879.24 秒——也把这套架构最大的硬伤（833.6 GiB S3 Shuffle）彻底摊在了桌面上。"
translation: /blog/2026/duckdb-scales-zero
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "性能系列 Part 2：把 1 TB 从单机跑上多机对象存储"
  link: /zh/blog/2026/scaling-to-one-terabyte
next:
  text: "零改 C++：我们在 duckdb-scales-zero 上用纯 SQL 搓出了一套三层跨 Stage Runtime Filter"
  link: /zh/blog/2026/pure-sql-runtime-filter
---

DuckDB Labs 在 2026 年 12 月发了一篇介绍 [DuckDB Scales](https://ducklabs.com/news/2026/12/01/duckdb-scales) 架构的文章，思路很讨巧：不写复杂的分布式通信协议，也不重造执行引擎，而是让 Coordinator 把一条 SQL 切成若干自包含的小 SQL stage，派给一群互不见面的独立 DuckDB 进程，中间结果全靠对象存储上的 Parquet 文件接力，顺带用“本地先跑、超时再拉分布式一起赛跑”保住小查询的交互延迟。

文章写得很漂亮，可惜没有放代码出来，也没法在你自己的 AWS 账号上直接跑一遍。我们刚好手头在做 GooseDB 的 1 TB 多机评测，很想知道把这种“拆 SQL + 传 Parquet”的无状态架构搬到完全相同的 16 台机器、同一份 S3 Parquet 上，真实表现到底是什么样。与其对着架构图纸上谈兵，不如自己动手复现一个能跑通全套 22 道 TPC-H 的山寨版——这就是开源的 [duckdb-scales-zero](https://github.com/leiysky/duckdb-scales-zero)（事先声明：完全独立实现，与 DuckDB Foundation 或 DuckDB Labs 没有任何官方关系）。

## 不写优化器，也不改一行 C++：怎么把单机 DuckDB 拆成多机

`duckdb-scales-zero` 整个核心都在一个轻量的 Python Coordinator 里，worker 跑的是从 PyPI 直接装下来的未魔改 DuckDB 2.0.1，连插件都没写。整条链路只有三件关键的事。

### 1. 靠 `EXPLAIN (SQL)` 借壳复用 DuckDB 优化器

分布式系统最容易掉进的坑，是在 Coordinator 里再手搓半套 SQL 绑定、列裁剪、谓词下推和 Join 排序器。我们偷了个懒：直接把用户 SQL 丢给本地 DuckDB 2.0.1，让它自己跑完整个逻辑优化流程，再通过 `EXPLAIN (SQL)` 把优化后的计划重新导出成 SQL，用 `json_serialize_sql` 解析成语法树，最后切成一个 Stage DAG。

切分策略很直接，尽量把能并行的算子都拆开：

- **表扫描**：多文件表按文件条带分片给各 worker；单文件表按 `file_row_group_number` 切成互不重叠的连续区间。
- **聚合**：`sum` / `count` / `avg` / `min` / `max` / `bool_*` / `bit_*` / `any_value`（含 `FILTER`）拆成两阶段局部聚合 + 哈希分桶汇总；不可拆分或带 `DISTINCT`/排序的聚合则直接按分组键哈希重分区后逐桶算。
- **Join**：小表（不超过 `--broadcast-mb`，默认 8 MiB，且比另一侧小 4 倍以上）直接广播，避免动大表；大表等值 Join 双边按 Join 键哈希分桶（已在同键上分过桶的直接复用）；非等值 Join 和 `CROSS JOIN` 走广播。
- **窗口、Top-K、去重与集合运算**：带相同 `PARTITION BY` 的窗口函数按分区键并行跑；`ORDER BY ... LIMIT` 先在每个并行分片本地裁一轮再汇总；`SELECT DISTINCT`、`UNION` / `INTERSECT` / `EXCEPT` 走哈希分桶；CTE 物化一次供下游复用。

每个 stage 最终下发给 worker 的，就是一段彻底自包含的标准 DuckDB SQL，用 `COPY (...) TO 's3://...' (FORMAT parquet)` 把结果吐回共享存储。你可以用 `--explain` 或 `--explain-sql` 直接看它给每条查询切出来的 stage 和完整 SQL。

### 2. 零节点直连 + 条件 `PUT` 原子提交

Worker 之间没有任何 TCP 直连，也不知道彼此的存在。所有中间数据都落在共享存储（本地目录、[S1](https://github.com/leiysky/s1) 或任何兼容 S3 的对象存储，Coordinator 和 Worker 自带零外部依赖的 AWS SigV4 签名，也自动吃 EC2 IMDSv2 实例角色）。

容错完全借力对象存储的条件写：

1. 每次任务尝试（attempt）把 Parquet 写到自己独占的不可变前缀 `s=<stage>/t=<task>/a=<attempt>/`；
2. 全部数据写稳后，向 `s=<stage>/t=<task>/commit.json` 发一次带 `If-None-Match: *` 的条件 `PUT`（本地磁盘则用 `fsync` 后的原子 `os.link()`）；
3. 谁先写成功（HTTP `200`）谁就赢，哪怕旧任务失联触发了重试、两份尝试撞车，后到的也只会收到 `412 Precondition Failed` 并自动认输，绝不会产出重复行或半截文件。Stage 提交完后，孤儿尝试目录再顺手清掉。

### 3. 投机竞速（`--mode race`）

小查询走一遍拆 stage、派任务、写 S3 的全流程肯定不划算。在 `--mode race` 下，Coordinator 会立刻起一个本地 DuckDB 进程直接开跑，同时把分布式计划按住 `--delay` 秒：

- 如果查询够快，本地进程在延迟到期前就写完 `result.json` 胜出，集群零启动、零 shuffle 开销；
- 如果过了延迟还没算完，分布式 DAG 并行起飞，两路共同遵守总线程和总内存预算，谁先原子提交 `result.json` 谁赢，输的那一路立刻取消清理。

## 16 台 AWS 机器跑 1 TB TPC-H：能跑通，也立刻露出了软肋

纸上谈完直接上真机。我们在 16 台 AWS Graviton4 节点（`i8g.2xlarge`，共 128 vCPU / 1 TiB 内存）上冷读同一份存放在普通 S3 Standard 里的 231 GiB SF1000 TPC-H Parquet（770 个文件），跑完了全量 22 题（基线提交 `d2dc697`）：

| 指标 | `duckdb-scales-zero`（16 × `i8g.2xlarge` 基线） |
| --- | --- |
| 正确性校验 | **22 / 22 精确对拍通过** |
| 22 题总耗时 | **879.24 秒**（中位单题 29.82 秒） |
| Q01 扩展性（4 → 16 节点） | **3.28×** |
| 单 Task 峰值内存（RSS） | **13.71 GiB** |
| 全量 22 题 S3 Shuffle 写入总量 | **833.62 GiB** |

好消息是，这套用纯 Python 粘出来的“山寨版”真能稳稳跑完 1 TB 全套 22 题，而且单表聚合（Q01）从 4 节点扩到 16 节点能拉出 3.28× 的加速，说明对象存储无状态分片这套模型本身确实能工作。

坏消息同样刺眼：**833.62 GiB 的 S3 中间文件**——几乎是原始 231 GiB 压缩输入数据的 3.6 倍。其中光最重的 5 道 Join 题就吃掉了 556.0 GiB（占总流量的 66.7%）：

- **Q09**：152.3 GiB（101.72 秒）
- **Q08**：123.7 GiB（74.01 秒）
- **Q17**：103.6 GiB（74.23 秒）
- **Q21**：97.2 GiB（90.80 秒）
- **Q05**：79.2 GiB（62.16 秒）

原因一点都不神秘：单机 DuckDB 在内存里做 Join 时，会把 Build 侧的键值范围和小集合下推给 Probe 侧提前过滤；可一旦把查询切成互相隔离的独立 DuckDB 进程，靠 S3 Parquet 交接，这道 runtime filter 就在第一个 `COPY ... TO 's3://...'` 边界上彻底断掉了。Q17 里过滤完的 `part` 只剩不到 20 万行，扫描 `lineitem` 的 stage 却一无所知，老老实实把 60 亿行按 Join 键编码成 103.6 GiB 的 Parquet 上传到 S3，再让下游拉回来把 99.8% 全扔掉。

问题摆在眼前就很有意思了：**在不改一行 DuckDB C++ 源码的前提下，能不能只靠纯 SQL 技巧，把跨 stage runtime filter 硬生生补回 `duckdb-scales-zero` 上？补完之后，它离原生分布式引擎还差多少？**

这就是下一篇的内容：[零改 C++：我们在 duckdb-scales-zero 上用纯 SQL 搓出了一套三层跨 Stage Runtime Filter](/zh/blog/2026/pure-sql-runtime-filter)。
