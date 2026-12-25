CREATE TABLE products (
    id VARCHAR(100) PRIMARY KEY,
    available_quantity INTEGER NOT NULL
        CHECK (available_quantity >= 0)
);

CREATE TABLE reservations (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE,
    product_id VARCHAR(100) NOT NULL REFERENCES products(id),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO products (id, available_quantity)
VALUES
    ('PRODUCT-101', 1000),
    ('PRODUCT-102', 1000),
    ('PRODUCT-103', 1000);