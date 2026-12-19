CREATE DATABASE IF NOT EXISTS gold;

-- GOLD: how much did we sell each day?
CREATE MATERIALIZED VIEW gold.daily_revenue
BUILD IMMEDIATE REFRESH COMPLETE ON COMMIT
DISTRIBUTED BY HASH(order_date) BUCKETS 1
PROPERTIES ("replication_num" = "1")
AS
SELECT CAST(order_time AS DATE)                        AS order_date,
       COUNT(*)                                        AS orders,
       SUM(amount)                                     AS revenue,
       SUM(CASE WHEN amount IS NULL THEN 1 ELSE 0 END) AS waiting_for_amount
FROM silver.orders
GROUP BY CAST(order_time AS DATE);

-- GOLD: who are our best customers?
CREATE MATERIALIZED VIEW gold.customer_revenue
BUILD IMMEDIATE REFRESH COMPLETE ON COMMIT
DISTRIBUTED BY HASH(customer_id) BUCKETS 1
PROPERTIES ("replication_num" = "1")
AS
SELECT customer_id,
       COUNT(*)        AS orders,
       SUM(amount)     AS revenue,
       MAX(order_time) AS last_order
FROM silver.orders
GROUP BY customer_id;

-- GOLD: why do we reject messages? DISTINCT, because a bad message can arrive twice.
CREATE MATERIALIZED VIEW gold.rejected_messages
BUILD IMMEDIATE REFRESH COMPLETE ON COMMIT
DISTRIBUTED BY HASH(reason) BUCKETS 1
PROPERTIES ("replication_num" = "1")
AS
SELECT reason,
       COUNT(DISTINCT raw_message) AS messages
FROM silver.orders_quarantine
GROUP BY reason;
