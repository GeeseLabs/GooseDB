---
title: What is GooseDB?
description: Query Parquet and Iceberg in Python or the CLI, or send the same SQL to a cluster near your data.
---

# What is GooseDB?

GooseDB is an open-source analytical SQL engine written in Rust under the Apache-2.0 license. Query files directly in your application process. When tables live in another region, you can send the query to a cluster there and fetch just the results you need.

## Where to start

| What you want to do | Try this |
| --- | --- |
| Explore data on your laptop | [Run your first query in Python or the CLI](./quickstart.md), then read and write Parquet and Iceberg. |
| Keep your local session and send reads of one catalog to a cluster | [Run the same SQL in two terminals](./local-to-cluster.md), quit the client and reconnect to fetch two rows. |
| Operate a shared SQL service | [Start a coordinator and workers](./cluster/coordinator-and-workers.md), check where a query ran and verify worker startup and drain. |

## Where a query runs

The `goose` CLI and the Python, Rust and C11 interfaces can run SQL inside the calling process. Python results support the Arrow C Stream interface for use with PyArrow, Polars and pandas.

A client [Goosefile](../reference/workspace-dsl.md) can bind a catalog to a remote connection. The coordinator there decides whether to run the query itself or dispatch work to workers. You can also use the Web Console, HTTP jobs API, TypeScript or Go clients directly.

## Storage and resources

Read Parquet, Iceberg v1–v3, CSV, TSV, JSON Lines and `.goose` files on disk or in object storage without importing them. Configure credentials explicitly per mount. GooseDB only uses host cloud variables or instance metadata when configured to do so.

Local and distributed execution share the SQL front end, cost-based optimizer and vectorized operators. Set a memory limit, scan budget and deadline per query. Under memory pressure, operators can [spill intermediate data to scratch storage](./caching-and-spill.md).

## Documentation Map

- **[Guide](./quickstart.md)** — Task-oriented walkthroughs for [installation](./installation.md), [Parquet, Iceberg & cloud storage](./data-sources.md), [CLI & REPL](./cli-and-repl.md), [memory, cache & spill](./caching-and-spill.md), [profiling](./profiling.md), embedding, and cluster operations.
- **[Reference](../reference/index.md)** — Complete specifications for SQL syntax, data types, functions, `goose` CLI flags and TOML config, Workspace DSL (`Goosefile`), client APIs, HTTP endpoints, and file formats.
- **[Architecture](../architecture/index.md)** — Crate boundaries, query lifecycle, cost-based optimizer, morsel-driven execution, memory governance, distributed shuffle, and security internals.
- **[Benchmarks](../benchmarks/index.md)** — SF100 analytical benchmark results, live execution dataflow traces, and reproducible harness instructions.
- **[Blog](../blog/index.md)** — Engineering deep dives and release write-ups.

## Next Steps

- [Quickstart](./quickstart.md) · [Installation & Platforms](./installation.md) · [Parquet, Iceberg & Cloud Storage](./data-sources.md)
- [CLI & Interactive REPL](./cli-and-repl.md) · [Memory Budgets, Cache & Spill](./caching-and-spill.md) · [Profiling & Observability](./profiling.md)
- [Python (`pygoose`)](./embed/python.md) · [Rust & C11 ABI](./embed/c-abi-and-rust.md) · [TypeScript & Go Clients](./embed/sdks.md)
- [Coordinator & Workers](./cluster/coordinator-and-workers.md) · [Security & Deployment](./cluster/security-and-deployment.md) · [Operations Runbook](./cluster/operations-runbook.md)
