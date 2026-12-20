SELECT
    o.id,
    'postgresql://alice:s3cr3t@host/db' AS conn_uri,
    'api_key=sk_live_cli_12345' AS token_hint
FROM public.orders AS o
WHERE o.status = 'paid'
