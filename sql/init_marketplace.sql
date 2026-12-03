-- Banco de dados do Marketplace - Calango Investimentos
-- Tabelas normalizadas + payload JSONB para rastreabilidade e idempotencia

CREATE TABLE IF NOT EXISTS raw_users (
    id INTEGER PRIMARY KEY,
    email VARCHAR(255),
    username VARCHAR(100),
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    city VARCHAR(120),
    phone VARCHAR(60),
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw_products (
    id INTEGER PRIMARY KEY,
    title TEXT,
    price NUMERIC(12, 2),
    category VARCHAR(120),
    description TEXT,
    image TEXT,
    rating_rate NUMERIC(4, 2),
    rating_count INTEGER,
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw_carts (
    id INTEGER PRIMARY KEY,
    user_id INTEGER,
    cart_date TIMESTAMPTZ,
    products_count INTEGER,
    total_items INTEGER,
    payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS pipeline_audit_runs (
    run_id VARCHAR(255) PRIMARY KEY,
    dag_id VARCHAR(255) NOT NULL,
    logical_date TIMESTAMPTZ,
    users_count INTEGER NOT NULL DEFAULT 0,
    products_count INTEGER NOT NULL DEFAULT 0,
    carts_count INTEGER NOT NULL DEFAULT 0,
    total_records INTEGER NOT NULL DEFAULT 0,
    workers_used TEXT,
    status VARCHAR(50) NOT NULL DEFAULT 'SUCCESS',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
