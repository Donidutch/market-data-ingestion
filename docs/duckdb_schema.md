# DuckDB sink schema — public contract

TradingLib reads the tables below directly (same DuckDB file, path passed via
`MARKET_DUCKDB_PATH`). **Treat any change here as a breaking API change**:
update this document, bump the service version, and coordinate with
TradingLib's readers before shipping.

Writer: `ingestion/sinks/duckdb.py` (`DuckDbSink`). Rows are buffered and
flushed via `INSERT OR REPLACE` keyed on `idempotency_key`, so replays and
retries are safe.

## `raw_events`

```sql
CREATE TABLE IF NOT EXISTS raw_events (
    idempotency_key TEXT PRIMARY KEY,   -- dedup key (stable per logical event)
    source          TEXT NOT NULL,      -- feed id, e.g. "yahoo_quotes"
    dataset         TEXT NOT NULL,      -- logical dataset, e.g. "quotes"
    symbol          TEXT NOT NULL,      -- upper-case ticker ("" if N/A)
    kind            TEXT NOT NULL,      -- EventKind enum value (bar, quote, news, ...)
    occurred_at     TIMESTAMPTZ NOT NULL, -- event time (vendor)
    received_at     TIMESTAMPTZ NOT NULL, -- ingest time
    payload_b64     TEXT NOT NULL,      -- base64-encoded raw vendor payload
    payload_sha256  TEXT NOT NULL,      -- integrity hash of the raw payload
    vendor_event_id TEXT,               -- vendor's own id, when provided
    source_offset   BIGINT              -- per-source monotonic offset, when provided
)
```

### Consumer notes (TradingLib)

- Decode `payload_b64` and validate against `payload_sha256` if integrity
  matters for your use case.
- `occurred_at` vs `received_at`: use `occurred_at` for market semantics,
  `received_at` for ingest-lag/freshness monitoring.
- Concurrency: DuckDB allows a single writer per file. The ingestion service
  owns writes to `raw_events`; TradingLib should open the file read-only
  (`duckdb.connect(path, read_only=True)`) while the service is running.
- Other tables in the same file (e.g. TradingLib's own `bars`/market tables)
  are owned by TradingLib; the ingestion service never touches them.

## Evolution policy

- Additive, nullable columns: allowed (minor version bump).
- Renames, type changes, dropped columns, or new NOT NULL constraints:
  breaking — requires a migration plan in `migrations/` and a TradingLib
  coordination PR.
