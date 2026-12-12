-- =====================================================================
-- oltp: the QuickBasket app database (the "source system").
-- No foreign keys on purpose: real app DBs often lack them, and the
-- generator injects orphan / invalid rows that Silver must catch.
-- Every table has updated_at + an index on it for watermark extraction.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS oltp;

CREATE TABLE IF NOT EXISTS oltp.dark_stores (
    store_id      TEXT PRIMARY KEY,
    store_name    TEXT NOT NULL,
    city          TEXT NOT NULL,
    area          TEXT NOT NULL,
    latitude      NUMERIC(8,5),
    longitude     NUMERIC(8,5),
    opened_date   DATE,
    status        TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.products (
    product_id     TEXT PRIMARY KEY,
    product_name   TEXT NOT NULL,
    category       TEXT NOT NULL,
    brand          TEXT,
    mrp            NUMERIC(10,2) NOT NULL,
    selling_price  NUMERIC(10,2) NOT NULL,
    is_active      BOOLEAN NOT NULL DEFAULT TRUE,
    created_at     TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.customers (
    customer_id  BIGINT PRIMARY KEY,
    full_name    TEXT,
    email        TEXT,
    phone        TEXT,
    city         TEXT,
    signup_ts    TIMESTAMPTZ,
    is_deleted   BOOLEAN NOT NULL DEFAULT FALSE,
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.riders (
    rider_id      TEXT PRIMARY KEY,
    full_name     TEXT,
    store_id      TEXT,
    vehicle_type  TEXT,
    joined_date   DATE,
    is_active     BOOLEAN NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.orders (
    order_id        TEXT PRIMARY KEY,
    customer_id     BIGINT,
    store_id        TEXT,
    rider_id        TEXT,
    order_ts        TIMESTAMPTZ NOT NULL,
    status          TEXT NOT NULL,
    item_count      INT,
    order_amount    NUMERIC(12,2),
    payment_method  TEXT,
    cancel_reason   TEXT,
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
    -- promo_code TEXT is added later by the generator (schema drift on sim day 3)
);

CREATE TABLE IF NOT EXISTS oltp.order_items (
    order_item_id  TEXT PRIMARY KEY,
    order_id       TEXT NOT NULL,
    product_id     TEXT,
    quantity       INT,
    unit_price     NUMERIC(10,2),
    line_amount    NUMERIC(12,2),
    item_status    TEXT,
    created_at     TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_dark_stores_updated_at ON oltp.dark_stores (updated_at);
CREATE INDEX IF NOT EXISTS ix_products_updated_at    ON oltp.products (updated_at);
CREATE INDEX IF NOT EXISTS ix_customers_updated_at   ON oltp.customers (updated_at);
CREATE INDEX IF NOT EXISTS ix_riders_updated_at      ON oltp.riders (updated_at);
CREATE INDEX IF NOT EXISTS ix_orders_updated_at      ON oltp.orders (updated_at);
CREATE INDEX IF NOT EXISTS ix_order_items_updated_at ON oltp.order_items (updated_at);
CREATE INDEX IF NOT EXISTS ix_order_items_order_id   ON oltp.order_items (order_id);
