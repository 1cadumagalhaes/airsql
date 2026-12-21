{{ config(materialized='table') }}

SELECT
    order_id,
    customer_id,
    order_date,
    created_at,
    CAST(amount_cents AS INTEGER) AS amount_cents
FROM {{ source('raw', 'orders') }}
WHERE status = 'paid'
  AND created_at >= '{{ var("start_ts") }}'
  AND created_at < '{{ var("end_ts") }}'
ORDER BY order_id
