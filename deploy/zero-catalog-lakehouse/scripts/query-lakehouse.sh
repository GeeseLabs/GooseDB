#!/usr/bin/env bash
# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Runs live analytics via GooseDB against:
#   1. Postberg's zero-catalog Iceberg v3 CDC tables (`orders`, `customers`),
#   2. GooseFlow's Dynamic Table plan/status over GooseDB, and
#   3. Curated zero-catalog `iceberg-s3` tables written directly to MinIO (`s3://lakehouse/curated`)
#      with Iceberg `FOR VERSION AS OF` time travel.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-${SCRIPT_DIR}/docker-compose.yml}"
GOOSE_TOKEN="${GOOSE_CLIENT_TOKEN:-goose-lakehouse-token}"
GOOSE_ENDPOINT="${GOOSE_ENDPOINT:-http://127.0.0.1:8080}"

run_goose_sql() {
  local sql="$1"
  docker compose -f "$COMPOSE_FILE" exec -T -e "GOOSE_TOKEN=${GOOSE_TOKEN}" goose \
    goose sql --no-workspace --endpoint "http://127.0.0.1:8080" -c "$sql"
}

echo "==> [1/4] Postberg replication status (zero-catalog Iceberg v3):"
docker compose -f "$COMPOSE_FILE" exec -T postberg \
  postberg status --config /etc/postberg/postberg.toml --json

echo
echo "==> [2/4] Live GooseDB query over Postberg CDC tables (raw.orders JOIN raw.customers):"
run_goose_sql "
SELECT
  c.region,
  c.tier,
  COUNT(*) AS paid_orders,
  SUM(o.amount_cents) AS revenue_cents
FROM raw.orders AS o
JOIN raw.customers AS c ON o.customer_id = c.customer_id
WHERE o.status = 'paid'
GROUP BY c.region, c.tier
ORDER BY revenue_cents DESC, c.region ASC;
"

echo
echo "==> [3/4] GooseFlow Dynamic Table cascade status (pinned snapshots + CHECK gates):"
docker compose -f "$COMPOSE_FILE" exec -T gooseflow \
  gooseflow flock status /etc/gooseflow/models.sql \
    --warehouse /etc/gooseflow/warehouse.json \
    --catalog-state /warehouse/state/catalog_state.json

echo
echo "==> [4/4] Materialize curated table directly to MinIO via zero-catalog iceberg-s3:"
run_goose_sql "
CREATE OR REPLACE TABLE lake.analytics.regional_revenue AS
SELECT
  c.region,
  c.tier,
  COUNT(*) AS paid_orders,
  SUM(o.amount_cents) AS revenue_cents
FROM raw.orders AS o
JOIN raw.customers AS c ON o.customer_id = c.customer_id
WHERE o.status = 'paid'
GROUP BY c.region, c.tier;
"
run_goose_sql "
SELECT region, tier, paid_orders, revenue_cents
FROM lake.analytics.regional_revenue
ORDER BY revenue_cents DESC, region ASC;
"
run_goose_sql "
SELECT snapshot_id, operation
FROM lake.analytics.regional_revenue.snapshots
ORDER BY committed_at;
"
echo "Web Console available at: ${GOOSE_ENDPOINT} (bearer token: ${GOOSE_TOKEN})"
