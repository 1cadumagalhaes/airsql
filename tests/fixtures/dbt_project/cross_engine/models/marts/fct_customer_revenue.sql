{{ config(materialized='table') }}

SELECT
    c.customer_id,
    c.segment,
    SUM(o.amount_usd) AS total_revenue_usd,
    COUNT(*) AS order_count
FROM {{ source('crm', 'customers') }} AS c
INNER JOIN {{ source('analytics', 'orders') }} AS o
    ON c.customer_id = o.customer_id
WHERE c.country = 'BR'
  AND o.status = 'paid'
GROUP BY c.customer_id, c.segment
