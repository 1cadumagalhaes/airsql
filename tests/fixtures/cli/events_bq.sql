SELECT
    e.event_id,
    e.user_id,
    e.event_type
FROM proj.ds.events AS e
WHERE e.event_type = 'purchase'
