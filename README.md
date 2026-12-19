# market-data-ingestion

Standalone market/alt-data ingestion service. Pulls quotes, news, earnings,
macro (FRED), Google Trends, transcripts, screeners and options flow from a
pluggable set of feeds, runs them through quality gates (freshness, schema
drift, outliers, sequence), and commits deduplicated `RawEvent`s to one or
more sinks (DuckDB, Postgres, Kafka, Redis, HTTP notify).

Used by [TradingLib](https://github.com/Donidutch/TradingLib) as its data-ingestion sidecar on `:8001`,
but has no dependency on it — the `bridge/` package is the only
TradingLib-facing code.

## Quick start

```bash
make install                                   # uv venv + sync + editable install
.venv/bin/python -m ingestion serve --config configs/ingestion.dev.yaml   # API on :8001
make news                                      # one-shot run of a single feed config
```

Dashboard: `GET http://localhost:8001/dash` (browser) — same code drives the
Textual TUI.

## Layout

```
ingestion/
  domain/      Frozen pydantic RawEvent models — imports nothing but stdlib + pydantic
  core/        Ledger, checkpoints, archive, DLQ (SQLite state) — imports only domain
  commit/      Transaction engine: dedup + quality rules
  quality/     Freshness, schema drift, outlier, sequence gates
  feeds/       Data sources (alpaca, yahoo, fred, finnews, trends, rss, ...)
  connectors/  Feed connector registry
  sinks/       DuckDB, Postgres, Kafka, Redis, http_notify, dashboard tap
  api/         FastAPI app (port 8001): health, status, feeds, backfill, quality, events, dash
bridge/        TradingLib adapter — translates RawEvent → typed trading events;
               may import ingestion.domain ONLY (enforced by import-linter)
configs/       Feed registry YAML
```

Layer boundaries are enforced: `make lint` runs `lint-imports` against
`.importlinter`.

## Development

```bash
make lint        # ruff + import-linter
make typecheck   # mypy --strict
make test        # pytest
make format      # ruff format + autofix
make openapi     # export the HTTP API schema to docs/openapi.json
```

## Integration with TradingLib

- **Shared DuckDB**: the DuckDB sink writes `raw_events` to the path in
  `sinks.duckdb.path` (TradingLib passes `MARKET_DUCKDB_PATH`). The table
  schema is documented in [docs/duckdb_schema.md](docs/duckdb_schema.md) —
  treat it as a public contract.
- **HTTP notify**: bars/quotes/news can be POSTed to the trading gateway
  (`TRADING_GATEWAY_URL`, e.g. `:8000/engine/bar-notify`).
- **Managed mode**: TradingLib's research gateway can spawn this service as a
  subprocess (`ManagedIngestionRunner`). It locates this repo via
  `INGESTION_REPO_PATH` (default: sibling directory of the TradingLib
  checkout) and requires `.venv` to exist — run `make install` first.
- **API schema**: `docs/openapi.json` (regenerate with `make openapi`) is the
  contract TradingLib's proxy routes code against.

See `docs/tradinglib_integration.ipynb` for worked integration patterns.

## Environment

| Variable | Purpose |
|---|---|
| `MARKET_DUCKDB_PATH` | DuckDB sink output (overrides config) |
| `TRADING_GATEWAY_URL` | HTTP notify target gateway |
| `FORWARD_BARS_TO_GATEWAY` | "1" to forward bars via http_notify |
| `FRED_API_KEY` | macro feed |
| `X-API-Key` auth | set `api.api_key` in config (off by default in dev) |
