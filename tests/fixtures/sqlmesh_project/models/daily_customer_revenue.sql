MODEL (
  name analytics.daily_customer_revenue,
  kind FULL,
  dialect postgres,
  cron '@daily',
  start '2026-01-01'
);

SELECT
    @start_ds AS metric_date,
    @end_ds AS interval_end_date,
    seg.segment,
    COUNT(o.order_id) AS order_count,
    SUM(o.amount_cents) AS gross_revenue_cents
FROM analytics.stg_orders AS o
INNER JOIN analytics.customer_segments AS seg
    ON o.customer_id = seg.customer_id
GROUP BY seg.segment
ORDER BY seg.segment;
