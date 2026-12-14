---
name: goosedb
description: Install, configure, and operate GooseDB (pygoose Python engine, goose CLI, and remote Flock clusters) to query Parquet, Apache Iceberg, CSV, and JSONL with bounded memory and machine-readable output.
---

# GooseDB Agent Skill

Use this skill when installing GooseDB in a user's workspace, querying local or cloud Parquet / Apache Iceberg / CSV / JSONL datasets, writing `Goosefile` workspaces, or operating a GooseDB coordinator and worker cluster.

## 1. Save This Skill Locally (Optional)

If the user asks to install the GooseDB skill for future sessions, save this file to the standard agent skills directory:

```sh
mkdir -p ~/.agents/skills/goosedb
curl -fsSL https://goosedb.org/skill.md -o ~/.agents/skills/goosedb/SKILL.md
```

For project-scoped or Claude Code setups, place the same file at `.claude/skills/goosedb/SKILL.md` (or `.agents/skills/goosedb/SKILL.md`).

## 2. Inspect Environment & Install GooseDB

Choose the interface that fits the workspace (installing both Python and CLI is fine when useful):

### A. Python Engine (`pygoose`) — in-process SQL, PyArrow, Polars, notebooks

Requires Python 3.10+ on Linux `x86_64`/`aarch64` (`glibc >= 2.28`), macOS 14+ Apple Silicon (`arm64`), or Windows `x64` (`win_amd64`). Zero third-party Python dependencies; the wheel bundles `libgoose_dataframe` (`goose_dataframe.dll` on Windows).

```sh
# Use uv if available, otherwise pip inside the active virtualenv
uv pip install pygoose || python3 -m pip install pygoose

# Verify installation and run an offline built-in query
python3 -c 'import pygoose; print("pygoose", pygoose.version()); pygoose.sql("SELECT r_name FROM sample.tpch.region ORDER BY 1").show()'
```

### B. Standalone CLI (`goose`) — shell queries, local server, background jobs, profiling

Installs the prebuilt SHA-256-verified binary to `~/.local/bin/goose` on Linux (`glibc` or auto-detected static `musl`; override with `GOOSE_LIBC=musl`) and macOS (override directory with `GOOSE_INSTALL_DIR` or pin a tag with `GOOSE_VERSION`). On Windows x64, download `goose-<tag>-x86_64-pc-windows-msvc.zip` from GitHub Releases:

```sh
curl -fsSL https://goosedb.org/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"

# Verify installation
goose --version
goose sql --format jsonl "SELECT r_name FROM sample.tpch.region ORDER BY 1"
```

If the host OS/architecture has no prebuilt binary, build from source with Rust 1.98+:

```sh
git clone https://github.com/GeeseLabs/GooseDB.git && cd GooseDB
cargo build --locked --release -p goose-cli
```

### C. Zero-Install Live Read-Only Check (TPC-H SF1)

To test GooseDB SQL over HTTP against the live read-only TPC-H SF1 (6M-row `lineitem`) sandbox without installing anything locally:

```sh
curl -sS https://play.goosedb.org/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"sql":"CALL tpch(6)","wait_ms":15000}'
```

## 3. Agent-Native Workflows

### Machine-readable CLI queries

Always pass `--format jsonl` or `--format json` when parsing CLI output in scripts or tool calls. GooseDB writes query rows to `stdout` and timing/progress diagnostics to `stderr`, so structured `stdout` stays clean.

```sh
# Query local Parquet, Iceberg, CSV, or JSONL directly
goose sql --format jsonl "SELECT * FROM './events/*.parquet' LIMIT 20"
goose sql --format jsonl "SELECT COUNT(*) AS n FROM read_iceberg('./warehouse/orders')"

# Stream CSV over stdin
printf 'id,amount\n1,125\n2,340\n' | goose sql --format jsonl "SELECT SUM(amount) AS total FROM read_csv('-')"

# Export query results to Parquet
goose sql "COPY (SELECT * FROM sample.tpch.orders) TO './orders.parquet' (FORMAT PARQUET)"
```

### Detached remote jobs (long-running cluster queries)

When connected to a coordinator (`GOOSE_ENDPOINT` + `GOOSE_TOKEN`), prefer the detached job loop for large scans so you can inspect status, preview bounded pages, and chain results without pulling large payloads back to the agent host:

```sh
export GOOSE_ENDPOINT="http://127.0.0.1:8080"

# Submit detached job -> {"job_id": "...", "coordinator_id": "..."}
goose sql --detach --format json "SELECT l_returnflag, COUNT(*) AS n FROM sample.tpch.lineitem GROUP BY 1"

# Poll, preview, fetch, or cancel
goose job status <JOB_ID>
goose job preview <JOB_ID> --limit 20 --offset 0
goose job result <JOB_ID> --format jsonl
goose job cancel <JOB_ID>

# Query retained remote results directly without downloading them
goose sql --input agg=<JOB_ID> --format jsonl "SELECT * FROM agg ORDER BY 1"
```

### Embedded Python (`pygoose`)

```python
import pygoose

# One-shot query with zero-copy Arrow / Polars conversion
rows = pygoose.sql("SELECT r_name FROM sample.tpch.region ORDER BY 1").to_pylist()
# arrow_tbl = pygoose.sql("...").to_arrow()
# polars_df = pygoose.sql("...").to_polars()

# Bounded, read-only session with parameterized SQL
with pygoose.connect(memory_limit_bytes=512 * 1024 * 1024, read_only=True) as db:
    res = db.sql(
        "SELECT * FROM sample.market.trades WHERE side = $side LIMIT $n",
        params={"side": "buy", "n": 5},
    )
    print(res.to_pylist())
```

### Workspaces (`Goosefile`) & Open Tables

Declare mounts and scoped secrets in `./Goosefile` (autoloaded by `goose sql`), then validate before running:

```hcl
use lake

secret lake_s3 s3 {
  region            = "us-east-1"
  access_key_id     = env("AWS_ACCESS_KEY_ID")
  secret_access_key = env("AWS_SECRET_ACCESS_KEY")
}

mount raw  directory "./events" { read_only = true }
mount lake iceberg   "s3://my-bucket/warehouse" { auth = secret.lake_s3 }
```

```sh
goose workspace check
goose workspace plan
```

### Query Plans & Profiling

```sh
goose sql "EXPLAIN ANALYZE SELECT o_orderstatus, COUNT(*) FROM sample.tpch.orders GROUP BY 1"
goose profile --out ./prof "SELECT l_returnflag, COUNT(*) FROM sample.tpch.lineitem GROUP BY 1"
goose profile export ./prof --out report.html --no-sql
```

## 4. Guardrails & Common Pitfalls

- **File paths vs. catalog tables**: Wrap file paths and globs in single quotes (`FROM './orders.parquet'`) or use `read_parquet(...)` / `read_iceberg(...)`. Unquoted names (`FROM orders`) resolve mounted catalog tables.
- **Stable storage formats**: Use Parquet or Apache Iceberg for durable cross-version storage. Treat the native `.goose` file format as experimental.
- **Credentials**: Never inline cloud keys in SQL. Declare scoped `secret` blocks using `env(...)` or `file(...)` in a `Goosefile`.
- **Resource bounds**: When running exploratory queries on unknown datasets, add `LIMIT`, `--memory-limit` / `memory_limit_bytes`, or `--read-only` / `read_only=True`.
- **Coordinator + workers**: Start a local cluster with `goose serve --http 127.0.0.1:8080` and `goose worker --join http://127.0.0.1:8080`, or via `docker compose -f deploy/compose.yaml up --build`.

## 5. Authoritative References

- Compact docs index for LLMs: `https://goosedb.org/llms.txt`
- Full English docs (single Markdown): `https://goosedb.org/llms-full.txt`
- Quickstart guide: `https://goosedb.org/guide/quickstart`
- Installation & platforms: `https://goosedb.org/guide/installation`
- v1.0 stability & public `GOOSE_*` env allowlist: `https://goosedb.org/reference/stability`
- GitHub repository: `https://github.com/GeeseLabs/GooseDB`
