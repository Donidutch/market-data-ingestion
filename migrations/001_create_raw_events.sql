-- Migration 001: raw_events table
-- Stores every ingested event with its idempotency key for deduplication.

CREATE TABLE IF NOT EXISTS raw_events (
    idempotency_key TEXT PRIMARY KEY,
    source          TEXT        NOT NULL,
    dataset         TEXT        NOT NULL,
    symbol          TEXT        NOT NULL,
    kind            TEXT        NOT NULL,
    payload         TEXT,
    payload_sha256  TEXT        NOT NULL,
    occurred_at     TIMESTAMPTZ NOT NULL,
    received_at     TIMESTAMPTZ NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_raw_events_symbol      ON raw_events(symbol);
CREATE INDEX IF NOT EXISTS idx_raw_events_occurred_at ON raw_events(occurred_at);
CREATE INDEX IF NOT EXISTS idx_raw_events_source      ON raw_events(source, dataset);
