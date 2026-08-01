INSERT INTO audit (
    order_id,
    user_name,
    event_type,
    event_data
)
VALUES (?, ?, ?, ?::jsonb);