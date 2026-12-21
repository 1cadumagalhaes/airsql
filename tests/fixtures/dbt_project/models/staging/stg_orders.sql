{{ config(materialized='view') }}

SELECT
    order_id,
    customer_id,
    amount_cents,
    status
FROM {{ source('raw', 'orders') }}
WHERE status = 'paid'
