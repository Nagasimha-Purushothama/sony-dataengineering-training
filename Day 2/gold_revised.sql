-- Gold recomputes from Silver materialized views after late-arriving updates.
-- Paid revenue is the ALLOCATED settled amount, not the order total per item.
CREATE OR REFRESH MATERIALIZED VIEW o2c.gold.fct_order_line AS
SELECT order_id, order_item_id, customer_id, product_id, order_status,
       order_date, order_ts, updated_at, quantity, unit_price, line_amount,
       paid_amount, order_paid_amount, order_gross_amount, is_paid
FROM o2c.silver.o2c_order_lines;

CREATE OR REFRESH MATERIALIZED VIEW o2c.gold.dim_customer AS
SELECT customer_id,
       MIN(order_date) AS first_order_date,
       MAX(order_date) AS last_order_date,
       COUNT(DISTINCT order_id) AS total_orders,
       COUNT(*) AS total_line_items,
       CAST(SUM(line_amount) AS DECIMAL(18,2)) AS lifetime_revenue,
       CAST(SUM(paid_amount) AS DECIMAL(18,2)) AS paid_revenue,
       CAST(SUM(CASE WHEN order_status IN ('cancelled','canceled') THEN line_amount ELSE 0 END) AS DECIMAL(18,2)) AS cancelled_revenue
FROM o2c.gold.fct_order_line GROUP BY customer_id;

CREATE OR REFRESH MATERIALIZED VIEW o2c.gold.daily_revenue AS
SELECT order_date,
       COUNT(DISTINCT order_id) AS order_count,
       COUNT(*) AS line_item_count,
       SUM(quantity) AS total_units,
       CAST(SUM(line_amount) AS DECIMAL(18,2)) AS daily_revenue,
       CAST(SUM(paid_amount) AS DECIMAL(18,2)) AS paid_daily_revenue,
       CAST(SUM(CASE WHEN order_status IN ('cancelled','canceled') THEN line_amount ELSE 0 END) AS DECIMAL(18,2)) AS cancelled_daily_revenue,
       CAST(SUM(CASE WHEN order_status NOT IN ('cancelled','canceled') THEN line_amount - paid_amount ELSE 0 END) AS DECIMAL(18,2)) AS active_unpaid_revenue
FROM o2c.gold.fct_order_line GROUP BY order_date;
