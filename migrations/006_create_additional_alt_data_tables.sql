-- Additional alt-data projection tables (backlog sources):
-- congressional trades, patents, job postings, app rankings, shipping/AIS.

CREATE TABLE IF NOT EXISTS congress_trades (
    idempotency_key   TEXT PRIMARY KEY,
    symbol            TEXT NOT NULL,
    politician        TEXT,
    chamber           TEXT,
    transaction_type  TEXT,
    amount_range      TEXT,
    transaction_date  DATE,
    disclosure_date   DATE,
    asset_description TEXT,
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_congress_symbol ON congress_trades (symbol);
CREATE INDEX IF NOT EXISTS idx_congress_disclosure ON congress_trades (disclosure_date);

CREATE TABLE IF NOT EXISTS patents (
    idempotency_key TEXT PRIMARY KEY,
    symbol          TEXT NOT NULL,
    assignee        TEXT,
    patent_number   TEXT,
    title           TEXT,
    grant_date      DATE,
    filing_date     DATE,
    patent_type     TEXT,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_patents_symbol ON patents (symbol);
CREATE INDEX IF NOT EXISTS idx_patents_grant_date ON patents (grant_date);

CREATE TABLE IF NOT EXISTS job_postings (
    idempotency_key TEXT PRIMARY KEY,
    symbol          TEXT NOT NULL,
    company         TEXT,
    posting_count   INTEGER DEFAULT 0,
    country         TEXT,
    mean_salary     DOUBLE PRECISION,
    source          TEXT NOT NULL DEFAULT 'adzuna',
    as_of           TIMESTAMPTZ NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_jobs_symbol ON job_postings (symbol);
CREATE INDEX IF NOT EXISTS idx_jobs_as_of ON job_postings (as_of);

CREATE TABLE IF NOT EXISTS app_rankings (
    idempotency_key TEXT PRIMARY KEY,
    symbol          TEXT NOT NULL,
    app_id          TEXT,
    app_name        TEXT,
    rank            INTEGER,
    category        TEXT,
    country         TEXT,
    platform        TEXT,
    source          TEXT NOT NULL DEFAULT 'sensortower',
    as_of           TIMESTAMPTZ NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_app_rankings_symbol ON app_rankings (symbol);
CREATE INDEX IF NOT EXISTS idx_app_rankings_as_of ON app_rankings (as_of);

CREATE TABLE IF NOT EXISTS shipping (
    idempotency_key TEXT PRIMARY KEY,
    symbol          TEXT NOT NULL,
    mmsi            TEXT,
    vessel_name     TEXT,
    ship_type       TEXT,
    latitude        DOUBLE PRECISION,
    longitude       DOUBLE PRECISION,
    speed           DOUBLE PRECISION,
    destination     TEXT,
    source          TEXT NOT NULL DEFAULT 'marinetraffic',
    as_of           TIMESTAMPTZ NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_shipping_symbol ON shipping (symbol);
CREATE INDEX IF NOT EXISTS idx_shipping_as_of ON shipping (as_of);
