WITH filtered_orders AS (
    SELECT
        o.id,
        o.user_id,
        o.status,
        o.amount
    FROM public.orders AS o
    WHERE o.status = 'paid'
)
SELECT
    fo.id,
    u.country,
    fo.amount
FROM filtered_orders AS fo
INNER JOIN public.users AS u
    ON fo.user_id = u.id
