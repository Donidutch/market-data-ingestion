-- Migration 004: quality violation log
-- Records every quality rule violation for audit and alerting.

CREATE TABLE IF NOT EXISTS quality_log (
    id              BIGSERIAL   PRIMARY KEY,
    rule            TEXT        NOT NULL,
    severity        TEXT        NOT NULL,
    feed            TEXT        NOT NULL,
    symbol          TEXT        NOT NULL,
    idempotency_key TEXT,
    message         TEXT        NOT NULL,
    occurred_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_quality_log_feed       ON quality_log(feed);
CREATE INDEX IF NOT EXISTS idx_quality_log_rule       ON quality_log(rule, severity);
CREATE INDEX IF NOT EXISTS idx_quality_log_occurred_at ON quality_log(occurred_at);
