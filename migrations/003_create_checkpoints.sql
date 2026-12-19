-- Migration 003: connector checkpoints
-- Stores per-feed cursor/offset so pipelines resume after restart.

CREATE TABLE IF NOT EXISTS checkpoints (
    feed_name    TEXT        PRIMARY KEY,
    cursor       TEXT        NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
