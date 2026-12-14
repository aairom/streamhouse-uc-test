-- Reference data for the Streamhouse Retail demo (SQLite). Idempotent: safe to run repeatedly.
CREATE TABLE IF NOT EXISTS ref_warehouses (
    warehouse_id   TEXT PRIMARY KEY,
    name           TEXT NOT NULL,
    region         TEXT NOT NULL,
    handling_hours REAL NOT NULL            -- typical order-to-ship handling time
);

CREATE TABLE IF NOT EXISTS ref_carriers (
    carrier_id       TEXT PRIMARY KEY,
    name             TEXT NOT NULL,
    transit_hours    REAL NOT NULL,         -- typical in-transit time
    delay_propensity REAL NOT NULL CHECK (delay_propensity BETWEEN 0 AND 1)
);

CREATE TABLE IF NOT EXISTS ref_products (
    sku           TEXT PRIMARY KEY,
    name          TEXT NOT NULL,
    category      TEXT NOT NULL,
    unit_price    REAL NOT NULL CHECK (unit_price > 0),
    popularity    REAL NOT NULL CHECK (popularity > 0),
    initial_stock INTEGER NOT NULL CHECK (initial_stock >= 0)
);

CREATE TABLE IF NOT EXISTS ref_customers (
    customer_id TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    tier        TEXT NOT NULL CHECK (tier IN ('STANDARD', 'PLUS', 'VIP')),
    region      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ref_customers_tier ON ref_customers (tier);
