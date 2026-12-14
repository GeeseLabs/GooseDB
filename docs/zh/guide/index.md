---
title: 什么是 GooseDB？
description: 用 Python 和命令行直接查询 Parquet 与 Iceberg，或把同一条 SQL 交给数据所在区域的集群。
---

# 什么是 GooseDB？

GooseDB 是用 Rust 编写的开源分析型 SQL 引擎，采用 Apache-2.0 许可证。你可以在应用进程里直接查询本地文件。当表存放在云端时，也可以把查询发给数据所在区域的集群，只取回需要的结果。

## 从哪里开始

| 想做什么 | 从这里开始 |
| --- | --- |
| 在笔记本上查一份数据 | [用 Python 或命令行运行第一条 SQL](./quickstart.md)，再读写 Parquet 和 Iceberg。 |
| 保留本地会话，把某个目录的查询交给远端 | [在两个终端跑同一条 SQL](./local-to-cluster.md)，退出后重新连接，只取回两行。 |
| 部署共享查询服务 | [启动 Coordinator 和 Worker](./cluster/coordinator-and-workers.md)，查看一次查询在哪执行，验证 Worker 的启动和回收。 |

## 一条查询在哪里执行

`goose` 命令行和 Python、Rust、C11 嵌入接口都能在当前进程内执行 SQL。Python 可以通过 Arrow C Stream 把结果交给数据分析库。

客户端可以用 [Goosefile](../reference/workspace-dsl.md) 把目录绑定到一个远端连接。服务端的 Coordinator 接收 SQL，决定自己执行还是分配给 Worker。也可以直接用 Web Console、HTTP 作业接口、TypeScript 或 Go 客户端访问服务。

## 存储与资源

GooseDB 直接读取本地和对象存储中的 Parquet、Iceberg、CSV、TSV、JSON Lines 和 `.goose` 文件，无需先导入。通过挂载显式指定凭据来源。默认情况下，引擎不会自动使用宿主机的云凭据。

本地与集群共用解析器、代价优化器和向量化算子。[执行内核](../architecture/index.md) 与存储访问分离。你可以设置查询内存上限、扫描字节预算和截止时间。内存紧张时，部分算子可以把中间数据[写到临时目录](./caching-and-spill.md)。

## 文档结构

本站点按任务场景与实现深度划分为五个部分，方便快速定位操作步骤、规格说明与底层设计。

- **[指南（Guide）](./quickstart.md)** — 面向日常工程任务的实操手册，涵盖[安装与构建](./installation.md)、[数据源与对象存储](./data-sources.md)、[CLI 与 REPL](./cli-and-repl.md)、[缓存与落盘](./caching-and-spill.md)、[性能剖析](./profiling.md)、语言嵌入与[集群运维](./cluster/coordinator-and-workers.md)。
- **[参考手册（Reference）](../reference/index.md)** — 完整的规格查阅文档，包括 SQL 类型与语法规则、[Workspace DSL（`Goosefile`）](../reference/workspace-dsl.md)、开放格式与 HTTP API 协议。
- **[系统架构（Architecture）](../architecture/index.md)** — 内部设计详解，涵盖 Crate 依赖边界、查询生命周期、内存管理、分布式 Stage 调度与安全隔离边界。
- **[基准测试（Benchmarks）](../benchmarks/index.md)** — 单机 SF100 规模下 TPC-H 与 TPC-DS 共 121 条查询的实测数据、[执行数据流回放](../benchmarks/flow.md)与[复现指南](../benchmarks/reproduce.md)。
- **[博客（Blog）](../blog/index.md)** — 版本公告与核心子系统的深度工程复盘。

## 下一步

- [快速上手](./quickstart.md) · [安装与构建](./installation.md) · [数据源、Iceberg 与云对象存储](./data-sources.md) · [内置示例数据集](./sample-datasets.md)
- [CLI 与交互式 REPL](./cli-and-repl.md) · [缓存、内存预算与外部落盘](./caching-and-spill.md) · [查询剖析与执行流回放](./profiling.md)
- [Python 嵌入（`pygoose`）](./embed/python.md) · [C ABI 与 Rust 嵌入](./embed/c-abi-and-rust.md) · [TypeScript 与 Go 客户端](./embed/sdks.md)
- [Coordinator 与 Worker 集群](./cluster/coordinator-and-workers.md) · [Workspace DSL](../reference/workspace-dsl.md) · [系统架构](../architecture/index.md)
