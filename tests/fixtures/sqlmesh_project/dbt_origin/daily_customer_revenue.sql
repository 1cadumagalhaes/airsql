{{ config(materialized='table') }}

SELECT
    '{{ var("start_ds") }}' AS metric_date,
    '{{ var("end_ds_inclusive") }}' AS interval_end_date,
    seg.segment,
    COUNT(o.order_id) AS order_count,
    SUM(o.amount_cents) AS gross_revenue_cents
FROM {{ ref('stg_orders') }} AS o
INNER JOIN {{ source('analytics', 'customer_segments') }} AS seg
    ON o.customer_id = seg.customer_id
GROUP BY seg.segment
ORDER BY seg.segment
