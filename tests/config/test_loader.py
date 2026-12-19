from __future__ import annotations

from typing import TYPE_CHECKING

from ingestion.core.loader import load_config

if TYPE_CHECKING:
    from pathlib import Path


def test_load_config_accepts_legacy_repo_yaml(tmp_path: Path) -> None:
    legacy_yaml = tmp_path / "ingestion.yaml"
    legacy_yaml.write_text("""
storage:
  backend: duckdb
  path: ./data/ingestion.duckdb

feeds:
  - name: yahoo_news_us
    type: yahoo_news
    symbols: [AAPL, MSFT, NVDA]
    interval: 300
  - name: earnings_us
    type: earnings
    symbols: [AAPL, MSFT, NVDA, AMZN, GOOGL]
    days_before: 1
    days_after: 7
    interval: 21600
  - name: transcripts_us
    type: transcripts
    symbols: [AAPL, MSFT]
    quarter: latest
    interval: 86400
""")

    cfg = load_config(legacy_yaml)

    assert cfg.sinks.duckdb.enabled is True
    assert cfg.sinks.duckdb.path == "./data/ingestion.duckdb"
    assert [feed.poll_interval_s for feed in cfg.feeds] == [300.0, 21600.0, 86400.0]
