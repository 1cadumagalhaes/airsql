MODEL (
  name analytics.stg_orders,
  kind FULL,
  dialect postgres,
  cron '@daily',
  start '2026-01-01'
);

SELECT
    order_id,
    customer_id,
    order_date,
    created_at,
    CAST(amount_cents AS INTEGER) AS amount_cents
FROM raw.orders
WHERE status = 'paid'
  AND created_at >= @start_ts
  AND created_at < @end_ts
ORDER BY order_id;
