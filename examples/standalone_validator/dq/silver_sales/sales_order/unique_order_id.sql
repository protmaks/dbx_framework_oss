-- check: one row per order_id
-- expect: duplicates = 0
-- criticality: error
SELECT
  count(*)                                AS cnt,
  count(*) - count(DISTINCT order_id)     AS duplicates
FROM {{catalog}}.silver_sales.sales_order
