SELECT
    customer_id,
    COUNT(*) AS paid_order_count,
    SUM(amount_cents) AS total_amount_cents
FROM "analytics"."stg_orders"
GROUP BY customer_id
