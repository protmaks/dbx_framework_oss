-- check: no order has a negative amount
-- expect: no rows
-- criticality: warn
SELECT order_id, amount
FROM {{catalog}}.silver_sales.sales_order
WHERE amount < 0
