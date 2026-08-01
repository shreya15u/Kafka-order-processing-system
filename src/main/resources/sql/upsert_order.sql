INSERT INTO orders (id, user_name, amount, status)
VALUES (?, ?, ?, ?)
ON CONFLICT (id)
DO UPDATE SET
    status = EXCLUDED.status,
    amount = EXCLUDED.amount;
