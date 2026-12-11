-- Databricks Lakeflow Declarative Pipelines SQL.
-- DROP ROW = reject invalid records; warning-only EXPECT = retain and measure.
-- Inspect pipeline event log for passed_records / failed_records / dropped_records.

-- Latest-wins on order_id, including late-arriving updates to existing orders.
CREATE OR REFRESH MATERIALIZED VIEW o2c.silver.orders (
  CONSTRAINT valid_order_key EXPECT (order_id IS NOT NULL AND TRIM(order_id) <> '') ON VIOLATION DROP ROW,
  CONSTRAINT valid_customer_key EXPECT (customer_id IS NOT NULL AND TRIM(customer_id) <> '') ON VIOLATION DROP ROW,
  CONSTRAINT valid_order_timestamp EXPECT (order_ts IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_order_status EXPECT (order_status IN ('created','pending','confirmed','processing','shipped','delivered','completed','cancelled','canceled','refunded'))
) AS
WITH typed AS (
 SELECT NULLIF(TRIM(CAST(order_id AS STRING)), '') AS order_id,
        NULLIF(TRIM(CAST(customer_id AS STRING)), '') AS customer_id,
        LOWER(TRIM(CAST(order_status AS STRING))) AS order_status,
        TRY_CAST(order_ts AS TIMESTAMP) AS order_ts,
        TRY_CAST(updated_at AS TIMESTAMP) AS updated_at,
        _ingested_at, _source_file
 FROM o2c.bronze.orders
), ranked AS (
 SELECT *, ROW_NUMBER() OVER (
   PARTITION BY order_id
   ORDER BY updated_at DESC NULLS LAST, _ingested_at DESC, _source_file DESC
 ) AS rn FROM typed
)
SELECT order_id, customer_id, order_status, order_ts,
       CAST(order_ts AS DATE) AS order_date, updated_at
FROM ranked WHERE rn = 1;

-- Item keys and monetary rules are enforced before joining.
CREATE OR REFRESH MATERIALIZED VIEW o2c.silver.items (
  CONSTRAINT valid_item_keys EXPECT (order_item_id IS NOT NULL AND order_id IS NOT NULL AND product_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_item_values EXPECT (quantity > 0 AND unit_price >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT nonzero_line_value EXPECT (line_amount > 0)
) AS
SELECT NULLIF(TRIM(CAST(order_item_id AS STRING)), '') AS order_item_id,
       NULLIF(TRIM(CAST(order_id AS STRING)), '') AS order_id,
       NULLIF(TRIM(CAST(product_id AS STRING)), '') AS product_id,
       TRY_CAST(quantity AS INT) AS quantity,
       TRY_CAST(unit_price AS DECIMAL(18,2)) AS unit_price,
       CAST(TRY_CAST(quantity AS DECIMAL(18,2)) * TRY_CAST(unit_price AS DECIMAL(18,2)) AS DECIMAL(18,2)) AS line_amount
FROM o2c.bronze.items;

-- Only successful settlement records contribute to paid_amount.
-- Assumption: each payment row is a distinct payment event, not a full
-- snapshot of an earlier event. If payment_id exists, deduplicate by it first.
CREATE OR REFRESH MATERIALIZED VIEW o2c.silver.payment_events (
  CONSTRAINT valid_payment_order EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_payment_amount EXPECT (payment_amount IS NOT NULL AND payment_amount >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT valid_payment_timestamp EXPECT (payment_ts IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT recognized_payment_status EXPECT (payment_status IN ('paid','captured','settled','success','pending','failed','cancelled','canceled','refunded'))
) AS
SELECT NULLIF(TRIM(CAST(order_id AS STRING)), '') AS order_id,
       TRY_CAST(payment_amount AS DECIMAL(18,2)) AS payment_amount,
       TRY_CAST(payment_ts AS TIMESTAMP) AS payment_ts,
       LOWER(TRIM(CAST(payment_status AS STRING))) AS payment_status
FROM o2c.bronze.payments;

CREATE OR REFRESH MATERIALIZED VIEW o2c.silver.payments AS
SELECT order_id,
       CAST(SUM(CASE WHEN payment_status IN ('paid','captured','settled','success')
                     THEN payment_amount ELSE 0 END) AS DECIMAL(18,2)) AS paid_amount,
       MAX(payment_ts) AS last_payment_ts,
       MAX(CASE WHEN payment_status IN ('paid','captured','settled','success') THEN 1 ELSE 0 END) AS is_paid
FROM o2c.silver.payment_events
GROUP BY order_id;

-- One row per item. Allocate each order's settled amount across lines;
-- give rounding remainder to the final line so sums reconcile exactly.
CREATE OR REFRESH MATERIALIZED VIEW o2c.silver.o2c_order_lines (
  CONSTRAINT valid_joined_keys EXPECT (order_id IS NOT NULL AND order_item_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT payment_not_above_order EXPECT (order_paid_amount <= order_gross_amount),
  CONSTRAINT cancelled_with_payment EXPECT (NOT (order_status IN ('cancelled','canceled') AND order_paid_amount > 0))
) AS
WITH joined AS (
 SELECT o.order_id, i.order_item_id, o.customer_id, i.product_id,
        o.order_status, o.order_ts, o.order_date, o.updated_at,
        i.quantity, i.unit_price, i.line_amount,
        COALESCE(p.paid_amount, CAST(0 AS DECIMAL(18,2))) AS order_paid_amount,
        COALESCE(p.is_paid, 0) AS is_paid,
        CAST(SUM(i.line_amount) OVER (PARTITION BY o.order_id) AS DECIMAL(18,2)) AS order_gross_amount,
        ROW_NUMBER() OVER (PARTITION BY o.order_id ORDER BY i.order_item_id DESC) AS line_rn
 FROM o2c.silver.orders o
 JOIN o2c.silver.items i ON o.order_id = i.order_id
 LEFT JOIN o2c.silver.payments p ON o.order_id = p.order_id
), allocated AS (
 SELECT *,
   CASE WHEN order_gross_amount > 0 THEN
     CAST(ROUND(order_paid_amount * line_amount / order_gross_amount, 2) AS DECIMAL(18,2))
   ELSE CAST(0 AS DECIMAL(18,2)) END AS provisional_paid
 FROM joined
)
SELECT order_id, order_item_id, customer_id, product_id, order_status,
       order_ts, order_date, updated_at, quantity, unit_price, line_amount,
       order_paid_amount, order_gross_amount,
       CAST(CASE WHEN line_rn = 1 THEN
         order_paid_amount - SUM(CASE WHEN line_rn <> 1 THEN provisional_paid ELSE 0 END)
                            OVER (PARTITION BY order_id)
       ELSE provisional_paid END AS DECIMAL(18,2)) AS paid_amount,
       is_paid
FROM allocated;
