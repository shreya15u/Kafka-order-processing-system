CREATE TABLE IF NOT EXISTS orders ( -- orders table → stores order-level info
    id VARCHAR(50) PRIMARY KEY,
    user_name VARCHAR(100) NOT NULL,
    amount NUMERIC(10,2) NOT NULL,
    status VARCHAR(30) NOT NULL,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS order_items ( -- order_items table → stores individual products in the order
    order_item_id SERIAL PRIMARY KEY,
    order_id VARCHAR(50) REFERENCES orders(id),
    product_id VARCHAR(50) NOT NULL,
    quantity INT NOT NULL,
    price NUMERIC(10,2) NOT NULL
);
