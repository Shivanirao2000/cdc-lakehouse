-- =============================================================
-- 01_schema.sql  —  Core tables, indexes, replica identity
-- =============================================================

CREATE TABLE IF NOT EXISTS customers (
    id         SERIAL PRIMARY KEY,
    email      VARCHAR(255) NOT NULL UNIQUE,
    full_name  VARCHAR(255) NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    country    VARCHAR(100),
    tier       VARCHAR(50)  NOT NULL DEFAULT 'standard'
);

CREATE TABLE IF NOT EXISTS products (
    id         SERIAL PRIMARY KEY,
    sku        VARCHAR(100) NOT NULL UNIQUE,
    name       VARCHAR(255) NOT NULL,
    category   VARCHAR(100) NOT NULL,
    price      DECIMAL(10,2) NOT NULL,
    stock_qty  INTEGER      NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS orders (
    id           SERIAL PRIMARY KEY,
    customer_id  INTEGER      NOT NULL REFERENCES customers(id),
    status       VARCHAR(50)  NOT NULL DEFAULT 'pending',
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    total_amount DECIMAL(10,2) NOT NULL DEFAULT 0.00
);

CREATE TABLE IF NOT EXISTS order_items (
    id         SERIAL PRIMARY KEY,
    order_id   INTEGER       NOT NULL REFERENCES orders(id),
    product_id INTEGER       NOT NULL REFERENCES products(id),
    quantity   INTEGER       NOT NULL DEFAULT 1,
    unit_price DECIMAL(10,2) NOT NULL
);

CREATE TABLE IF NOT EXISTS payments (
    id         SERIAL PRIMARY KEY,
    order_id   INTEGER       NOT NULL REFERENCES orders(id),
    method     VARCHAR(50)   NOT NULL,
    status     VARCHAR(50)   NOT NULL DEFAULT 'pending',
    amount     DECIMAL(10,2) NOT NULL,
    paid_at    TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS shipments (
    id              SERIAL PRIMARY KEY,
    order_id        INTEGER      NOT NULL REFERENCES orders(id),
    carrier         VARCHAR(100),
    tracking_number VARCHAR(100),
    shipped_at      TIMESTAMPTZ,
    delivered_at    TIMESTAMPTZ
);

-- -----------------------------------------------------------
-- Indexes on FK columns
-- -----------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_orders_customer_id      ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_order_items_order_id    ON order_items(order_id);
CREATE INDEX IF NOT EXISTS idx_order_items_product_id  ON order_items(product_id);
CREATE INDEX IF NOT EXISTS idx_payments_order_id       ON payments(order_id);
CREATE INDEX IF NOT EXISTS idx_shipments_order_id      ON shipments(order_id);

-- Indexes on timestamp columns
CREATE INDEX IF NOT EXISTS idx_customers_created_at    ON customers(created_at);
CREATE INDEX IF NOT EXISTS idx_products_created_at     ON products(created_at);
CREATE INDEX IF NOT EXISTS idx_orders_created_at       ON orders(created_at);
CREATE INDEX IF NOT EXISTS idx_orders_updated_at       ON orders(updated_at);
CREATE INDEX IF NOT EXISTS idx_payments_paid_at        ON payments(paid_at);
CREATE INDEX IF NOT EXISTS idx_shipments_shipped_at    ON shipments(shipped_at);
CREATE INDEX IF NOT EXISTS idx_shipments_delivered_at  ON shipments(delivered_at);

-- -----------------------------------------------------------
-- Replica identity — needed for Debezium to capture full
-- before/after row images on UPDATE and DELETE events
-- -----------------------------------------------------------
ALTER TABLE customers    REPLICA IDENTITY FULL;
ALTER TABLE products     REPLICA IDENTITY FULL;
ALTER TABLE orders       REPLICA IDENTITY FULL;
ALTER TABLE order_items  REPLICA IDENTITY FULL;
ALTER TABLE payments     REPLICA IDENTITY FULL;
ALTER TABLE shipments    REPLICA IDENTITY FULL;
