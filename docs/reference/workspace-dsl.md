# Goosefile workspaces

Local SQL discovers a single Goosefile in the working directory. Use Goosefile.toml, Goosefile.yaml, Goosefile.yml, Goosefile.json or an extensionless Goosefile. Select a file with `-w FILE` or disable discovery with `--no-workspace`. Remote SQL and the coordinator require explicit configuration.

The optional version is the integer 1. A URI ending in .goose identifies a single-file database. A local directory uses the directory catalog. Specify the type for other catalogs, including Iceberg warehouses. Storage catalogs default to read-only.

```toml
[defaults]
use = "lake"

[catalogs.raw]
uri = "./events"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
read_only = false

[limits]
timeout_ms = 30000
max_scan_bytes = "2 GiB"

[tables.events]
uri = "./events.csv"
format = "csv"

[views.recent]
sql = "SELECT * FROM events LIMIT 10"

[profiles.batch.defaults]
stage_execution_mode = "batch"
```

Put `include = ["base.toml"]` at the top of the file. Includes load in order, followed by this file and then the selected profile. Each relative path uses the directory of the file declaring it. Duplicate resource names are errors. Views require a single read-only query. Use explicit values in a pivot so validation can determine columns without running a discovery query.

```sh
goose workspace init
goose workspace check
goose workspace plan --profile batch --format json
goose workspace diff base.toml candidate.toml
goose workspace schema
```

Initialization preserves existing files. Check and plan operate offline. Reference credentials under `auth` using an environment variable or file in a trusted configuration. See [Data sources](../guide/data-sources.md). An HTTP job accepts a resolved workspace object or text. Remote submissions cannot include host files, environment references, local paths or unresolved profiles.

## Read local and remote catalogs in one session

Configure the connection separately on the client. This catalog routes reads from prod to sg.

```toml
[catalogs.prod]
type = "remote"
compute = "sg"
```
