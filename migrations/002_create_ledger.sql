-- Migration 002: ingestion ledger
-- Tracks committed idempotency keys to prevent duplicate processing.

CREATE TABLE IF NOT EXISTS ledger (
    idempotency_key TEXT        PRIMARY KEY,
    committed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ledger_committed_at ON ledger(committed_at);
