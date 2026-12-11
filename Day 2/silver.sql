-- 1. Silver Orders: Explicit type casting + latest-wins deduplication on order_id
CREATE OR REFRESH MATERIALIZED VIEW o2c.silver.orders AS
WITH ranked_orders AS (
  SELECT CAST(order_id AS STRING) AS order_id,
         CAST(customer_id AS STRING) AS customer_id,
         LOWER(TRIM(CAST(order_status AS STRING))) AS order_status,
         CAST(order_ts AS TIMESTAMP) AS order_ts,
         CAST(updated_at AS TIMESTAMP) AS updated_at,
         ROW_NUMBER() OVER (
           PARTITION BY CAST(order_id AS STRING)
           ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingested_at DESC
         ) AS rn
  FROM o2c.bronze.orders
  WHERE order_id IS NOT NULL
)
SELECT order_id,
       customer_id,
       order_status,
       order_ts,
       CAST(order_ts AS DATE) AS order_date,
       updated_at
FROM ranked_orders
WHERE rn = 1;

-- 2. Silver Items: Explicit type casting + line_amount calculation
CREATE OR REFRESH MATERIALIZED VIEW o2c.silver.items AS
SELECT CAST(order_item_id AS STRING) AS order_item_id,
       CAST(order_id AS STRING) AS order_id,
       CAST(product_id AS STRING) AS product_id,
       CAST(quantity AS INT) AS quantity,
       CAST(unit_price AS DECIMAL(18, 2)) AS unit_price,
       CAST(quantity AS DECIMAL(18, 2)) * CAST(unit_price AS DECIMAL(18, 2)) AS line_amount
FROM o2c.bronze.items
WHERE order_id IS NOT NULL
  AND order_item_id IS NOT NULL;

-- 3. Silver Payments: Aggregated to order_id grain to prevent row multiplication on join
CREATE OR REFRESH MATERIALIZED VIEW o2c.silver.payments AS
SELECT CAST(order_id AS STRING) AS order_id,
       CAST(SUM(CAST(payment_amount AS DECIMAL(18, 2))) AS DECIMAL(18, 2)) AS paid_amount,
       MAX(CAST(payment_ts AS TIMESTAMP)) AS last_payment_ts,
       MAX(
         CASE
           WHEN LOWER(TRIM(CAST(payment_status AS STRING))) IN ('paid', 'captured', 'settled', 'success') THEN 1
           ELSE 0
         END
       ) AS is_paid
FROM o2c.bronze.payments
WHERE order_id IS NOT NULL
GROUP BY CAST(order_id AS STRING);

-- 4. Silver O2C Order Lines: Joined orders, items, and order-level payment status
CREATE OR REFRESH MATERIALIZED VIEW o2c.silver.o2c_order_lines AS
SELECT o.order_id,
       i.order_item_id,
       o.customer_id,
       i.product_id,
       o.order_status,
       o.order_ts,
       o.order_date,
       i.quantity,
       i.unit_price,
       i.line_amount,
       COALESCE(p.paid_amount, CAST(0.00 AS DECIMAL(18, 2))) AS paid_amount,
       COALESCE(p.is_paid, 0) AS is_paid
FROM o2c.silver.orders o
INNER JOIN o2c.silver.items i
  ON o.order_id = i.order_id
LEFT JOIN o2c.silver.payments p
  ON o.order_id = p.order_id;