-- Alt data tables for Phase 2: SEC filings, sentiment scores, earnings events

CREATE TABLE IF NOT EXISTS filings (
    idempotency_key TEXT PRIMARY KEY,
    symbol          TEXT NOT NULL,
    company         TEXT,
    cik             TEXT,
    form_type       TEXT NOT NULL,
    filing_date     DATE,
    accession_number TEXT,
    description     TEXT,
    source          TEXT NOT NULL DEFAULT 'sec_edgar',
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_filings_symbol ON filings (symbol);
CREATE INDEX IF NOT EXISTS idx_filings_form_type ON filings (form_type);
CREATE INDEX IF NOT EXISTS idx_filings_filing_date ON filings (filing_date);

CREATE TABLE IF NOT EXISTS sentiment_scores (
    idempotency_key TEXT PRIMARY KEY,
    symbol          TEXT NOT NULL,
    source          TEXT NOT NULL,
    sentiment_score DOUBLE PRECISION,
    mention_count   INTEGER DEFAULT 0,
    bullish         INTEGER DEFAULT 0,
    bearish         INTEGER DEFAULT 0,
    metadata_json   TEXT,
    as_of           TIMESTAMPTZ NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_sentiment_symbol ON sentiment_scores (symbol);
CREATE INDEX IF NOT EXISTS idx_sentiment_source ON sentiment_scores (source);
CREATE INDEX IF NOT EXISTS idx_sentiment_as_of ON sentiment_scores (as_of);

CREATE TABLE IF NOT EXISTS earnings_events (
    idempotency_key TEXT PRIMARY KEY,
    symbol          TEXT NOT NULL,
    source          TEXT NOT NULL,
    earnings_date   DATE,
    eps_estimate    DOUBLE PRECISION,
    eps_actual      DOUBLE PRECISION,
    revenue_estimate DOUBLE PRECISION,
    revenue_actual  DOUBLE PRECISION,
    fiscal_period   TEXT,
    time_of_day     TEXT,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_earnings_symbol ON earnings_events (symbol);
CREATE INDEX IF NOT EXISTS idx_earnings_date ON earnings_events (earnings_date);
