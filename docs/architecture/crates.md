# Crate boundaries

GooseDB is a Cargo workspace of 14 crates plus the `xtask` build helper. The split keeps the engine core free of I/O, so the same engine can run embedded or distributed and stays deterministic in tests. This page lists what each crate may depend on and which rules enforce it. For what each crate owns, see the [Architecture overview](./index.md#crates-and-why-the-boundaries-are-where-they-are) and [ARCHITECTURE.md](https://github.com/GeeseLabs/GooseDB/blob/main/ARCHITECTURE.md#crates-and-why-the-boundaries-are-where-they-are).

The minimum supported Rust version is 1.98 (`rust-version` in the workspace `Cargo.toml`).

<ArchDiagram id="crate-boundaries" />

## How the rules are enforced

`cargo x lint` checks that all workspace members inherit their dependency versions and sources from the root `Cargo.toml`. The policy in `xtask/src/policy.rs` also checks each crate's normal dependencies against the boundaries below. Test, example and benchmark targets can add development dependencies.

For most crates the policy is an exact list: adding or removing a dependency fails the check until the policy is updated. Other crates are checked only against a forbidden list.

## Dependency table

| Crate | Allowed normal dependencies | Kind of rule |
| --- | --- | --- |
| `goose-common` | `hashcrew` | Exact |
| `goose-types` | `goose-common` | Exact |
| `goose-variant` | `goose-common`, `goose-types`, `stacksafe` | Exact |
| `goose-value` | `goose-common`, `goose-types`, `goose-variant` | Exact |
| `goose-ir` | `goose-common`, `goose-types`, `goose-value`, `goose-variant`, `stacksafe` | Exact |
| `goose-vector` | `goose-common`, `goose-ir`, `goose-types`, `goose-value`, `goose-variant`, `exn`, `macroweave` | Exact |
| `goose-function` | `goose-common`, `goose-ir`, `goose-types`, `goose-value`, `goose-variant`, `goose-vector`, `exn`, `regex`, `stacksafe` | Exact |
| `goose-optimizer` | `goose-common`, `goose-function`, `goose-ir`, `goose-types`, `goose-value`, `goose-variant`, `goose-vector`, `stacksafe` | Exact |
| `goose-sql` | `goose-common`, `goose-function`, `goose-ir`, `goose-types`, `goose-value`, `exn`, `nom`, `nom-rule`, `stacksafe` | Exact |
| `goose-exec` | `goose-common`, `goose-function`, `goose-ir`, `goose-types`, `goose-value`, `goose-variant`, `goose-vector`, `crossbeam-deque`, `datasketches`, `exn`, `fastant`, `parking_lot`, `stacksafe` | Exact |
| `goose-dataframe` | `goose-common`, `goose-exec`, `goose-function`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-types`, `goose-value`, `goose-variant`, `goose-vector`, `exn`, `parking_lot`, `tikv-jemallocator` | Exact |
| `goose-control` | `asyncband`, `blake3`, `goose-common`, `goose-dataframe`, `goose-exec`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-types`, `goose-value`, `goose-variant`, `goose-vector`, `bytes`, `exn`, `fastant`, `fastrace`, `libc`, `log`, `parking_lot`, `serde`, `serde_json`, `tokio` | Exact |
| `goose-format` | `bytes`, `crc32fast`, `exn`, `goose-common`, `goose-function`, `goose-ir`, `goose-types`, `goose-value`, `goose-vector`, `lz4_flex`, `rkyv`, `zstd` | Exact |
| `goose-parquet` | Synchronous Parquet and Arrow decoding, core data crates and page codecs | Forbidden list |
| `goose-io` | Any, except the crates listed under "Forbidden dependencies" | Forbidden list |
| `goose-cli` | Any, except the crates listed under "Forbidden dependencies" | Forbidden list |
| `goose-test-utils` | Workspace crates plus `exn`, `stacksafe` and `tempfile` | Not checked |
| `goose-bench` | Workspace crates plus `exn`, `fastant`, `parking_lot`, `serde` and `serde_json` | Not checked |
| `goose-test-s3` | Dev-dependencies only | Not checked |

## Forbidden dependencies

**I/O-only crates.** The policy reserves these dependencies for `goose-io`. `goose-format` also uses `crc32fast`, `lz4_flex`, and `zstd` for native page codecs, and `goose-parquet` uses `snap` and `zstd` for compressed pages.

- `arrow-ipc`
- `cache2`, `crc32fast`
- `flate2`, `lz4_flex`
- `opendal`, `opendal-http-transport-reqwest`
- `roaring`, `snap`
- `zstd`

**Core crates.** The core is the five crates that do no I/O: the first four rows of the table and `goose-exec`. Besides the I/O-only crates, the core may not depend on:

- `goose-io`, `goose-format`, `goose-parquet`
- `tokio`, `serde`;
- `arrow-array`, `arrow-buffer`;
- `arrow-schema`, `parquet`.

**`goose-format`** excludes storage and network clients, async runtimes, Parquet/Arrow, and the higher engine crates listed below.

**`goose-parquet`** excludes storage and network clients, async runtimes, Iceberg and the higher engine crates listed below.

**`goose-io`.** It may use the core data crates, which are the first three rows of the table. It may not depend on the SQL front end, the optimizer, the executor or anything above them:

- `goose-sql`, `goose-optimizer`;
- `goose-exec`, `goose-dataframe`;
- `goose-control`, `goose-cli`.

**Upper layers.**

- The embedding crate, `goose-dataframe`, may not depend on the coordinator or the CLI.
- `goose-control` may not depend on `goose-cli`.
- `goose-cli` may not depend on Arrow or Parquet crates:
  - `arrow-array`, `arrow-buffer`;
  - `arrow-ipc`, `arrow-schema`;
  - `parquet`, `goose-format`, `goose-parquet`.

## Host access

Library code does not read the host directly. Environment variables, the clock, the CPU count and cgroup paths are read through one type, the global context (`goose_common::GlobalContext`). The global context runs in one of two modes: `System` reads the real host, `Hermetic` returns fixed values for tests.

`cargo x lint` rejects direct host calls outside two allowed files: `crates/goose-common/src/global.rs` and `crates/goose-dataframe/build.rs`.

## Library code rules

The library crates are the thirteen crates from `goose-common` to `goose-control` in the table. `cargo x lint` checks their `src/` code for three rules:

- No string errors such as `Result<_, String>`; errors use typed error values.
- No `println!` or `eprintln!`; output goes through return values or structured logging.
- No `#[tokio::test]` outside a test-only module.

Code under `#[cfg(test)]`, `#[cfg(all(test, ...))]`, or a file declared by such a module is test code and is exempt. Code under `#[cfg(any(test, feature = "..."))]` compiles into a build that enables the feature, so it is checked as library code. Outside the two host-boundary files, `cargo x lint` also rejects suppressions of `clippy::disallowed_methods` and `clippy::disallowed_types`.

A fourth rule comes from the workspace Clippy settings, which the crates inherit: `#[allow(...)]` attributes are denied. Use `#[expect(..., reason = "...")]` instead.

## Code entry points

- `xtask/src/policy.rs`: dependency and source policy.
- `Cargo.toml`: workspace members and lint levels.
- `crates/goose-common/src/global.rs`: the global context.
