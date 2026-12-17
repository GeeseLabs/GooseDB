# 5-Minute Zero-Catalog Composable Lakehouse

Run a complete open lakehouse locally in five minutes — **PostgreSQL 16 -> Postberg -> GooseFlow -> GooseDB** — backed by pure S3 / MinIO with **zero external catalog servers** (no Hive Metastore, no Glue, no Polaris, no REST catalog), **zero Kafka/Debezium**, and **zero Flink**.

```text
+---------------+    Logical WAL     +--------------+    Apache Iceberg v3     +---------------+
| PostgreSQL 16 | -----------------> |   Postberg   | -----------------------> |   GooseFlow   |
|  (OLTP shop)  |  zero Kafka/Debez  |  (CDC sync)  |  zero external catalog   | Dynamic Tables|
+---------------+                    +--------------+                          +-------+-------+
                                            |                                          |
                                            | raw Iceberg v3                           | /api/v1/jobs
                                            | snapshots                                | (VERSION AS OF
                                            v                                          |  + CHECK gates)
                                     +-------------------------------------------------+
                                     |                     GooseDB                     |
                                     |   Embedded Console (:8080) + SQL Execution      |
                                     +------------------------+------------------------+
                                                              |
                                                              | iceberg-s3 (S3 conditional writes)
                                                              v
                                                     +-----------------+
                                                     |  MinIO / Pure S3|
                                                     | s3://lakehouse  |
                                                     +-----------------+
```

## Components

| Component | Role | Zero-Infrastructure Choice |
| --- | --- | --- |
| **PostgreSQL 16** | Source OLTP database (`wal_level=logical`) | Seeded `customers` & `orders` tables + `postberg_pub` |
| **Postberg** | Logical-replication CDC into Apache Iceberg v3 | No Kafka, no Debezium, no catalog server |
| **GooseFlow** | Declarative Dynamic Tables (`models.sql`) with `CHECK` gates | Reads live Iceberg snapshot metadata directly; dispatches pinned SQL jobs to GooseDB |
| **GooseDB** | Vectorized SQL engine + embedded Web Console | Queries Postberg Iceberg v3 tables and writes curated `iceberg-s3` tables straight to MinIO |
| **MinIO** | Pure S3-compatible object storage (`s3://lakehouse`) | Zero Hive Metastore / Glue / Polaris / REST catalog |

## 5-Minute Walkthrough

### 1. Start the stack

```sh
docker compose -f deploy/zero-catalog-lakehouse/docker-compose.yml up -d --build
```

> [!TIP]
> By default, `postberg` and `gooseflow` build directly from their GitHub repositories (`GeeseLabs/postberg` and `GeeseLabs/gooseflow`) and `goose` builds from this repository. If you have local checkouts or prebuilt images, override `POSTBERG_BUILD_CONTEXT`, `GOOSEFLOW_BUILD_CONTEXT`, `POSTBERG_IMAGE`, `GOOSEFLOW_IMAGE`, or `GOOSE_IMAGE`.

Wait for all services to report healthy (~15s after images are built):

```sh
docker compose -f deploy/zero-catalog-lakehouse/docker-compose.yml ps
```

### 2. Query the initial CDC snapshot and publish to MinIO (`iceberg-s3`)

```sh
bash deploy/zero-catalog-lakehouse/scripts/query-lakehouse.sh
```

This verifies:

- Postberg backfilled PostgreSQL's `customers` and `orders` into Apache Iceberg v3 (`postberg status --json`).
- GooseDB queries live Iceberg v3 tables directly (`raw.orders JOIN raw.customers`).
- GooseFlow validated and refreshed the `clean_orders` and `regional_revenue` Dynamic Tables with `CHECK` quality gates (`gooseflow flock status`).
- GooseDB writes curated Iceberg v3 snapshots directly to MinIO (`lake.analytics.regional_revenue`) using S3 conditional writes (`type = "iceberg-s3"`).

### 3. Stream live OLTP changes (`INSERT`, `UPDATE`, `DELETE`)

```sh
bash deploy/zero-catalog-lakehouse/scripts/simulate-oltp.sh
```

Wait ~5 seconds for Postberg's 500 ms flush + GooseFlow's next 5 s reconciliation tick, then re-run:

```sh
bash deploy/zero-catalog-lakehouse/scripts/query-lakehouse.sh
```

Observe:

- The inserted customer (`Margaret Hamilton`, `eu-central`), newly paid orders (`1007`, `1008`), updated order (`1005`), and deleted order (`1006`) propagate automatically through Iceberg v3 data files and deletion vectors.
- `lake.analytics.regional_revenue.snapshots` now records multiple Iceberg snapshots on MinIO — query any historical snapshot with `SELECT * FROM lake.analytics.regional_revenue FOR VERSION AS OF <snapshot_id>`.
- Open the embedded GooseDB Web Console at `http://127.0.0.1:8080` (dev token: `goose-lakehouse-token`) and MinIO Console at `http://127.0.0.1:9001` (`minioadmin` / `minioadmin`).

### 4. Clean teardown (zero leftovers)

```sh
docker compose -f deploy/zero-catalog-lakehouse/docker-compose.yml down -v
```
