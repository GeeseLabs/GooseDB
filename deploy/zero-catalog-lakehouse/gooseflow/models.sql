-- Declarative Dynamic Tables orchestrated by GooseFlow over GooseDB.
--
-- GooseFlow inspects Postberg's live Iceberg v3 snapshot metadata directly
-- (zero external catalog), pins exact `VERSION AS OF <snapshot_id>` cuts,
-- enforces data-quality CHECK gates before publication, and executes on `goose serve`.

CREATE DYNAMIC TABLE clean_orders
  TARGET_LAG = '5 seconds'
  REFRESH_MODE = FULL
  CHECK (positive_amount: amount_cents > 0)
  ASSERT (order_id IS NOT NULL)
AS
SELECT
  order_id,
  customer_id,
  status,
  amount_cents
FROM raw.orders
WHERE status = 'paid';

CREATE DYNAMIC TABLE regional_revenue
  TARGET_LAG = '5 seconds'
  REFRESH_MODE = FULL
  CHECK (non_negative_revenue: revenue_cents >= 0)
AS
SELECT
  c.region,
  c.tier,
  COUNT(*) AS paid_orders,
  SUM(o.amount_cents) AS revenue_cents
FROM raw.orders AS o
JOIN raw.customers AS c
  ON o.customer_id = c.customer_id
WHERE o.status = 'paid'
GROUP BY c.region, c.tier;
