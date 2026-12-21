SELECT
    order_id,
    customer_id,
    amount_cents,
    status
FROM "raw"."orders"
WHERE status = 'paid'
