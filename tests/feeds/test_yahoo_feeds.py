from __future__ import annotations

import json

from ingestion.connectors.base import ConnectorConfig
from ingestion.domain.events import EventKind


def _cfg(name: str = "yahoo", symbols: list[str] | None = None) -> ConnectorConfig:
    syms = ["AAPL"] if symbols is None else symbols
    return ConnectorConfig(name=name, source="yahoo", dataset="test", symbols=syms)


class TestYahooHistoricalBarsFeed:
    def test_parse_chart_flattens_bars(self) -> None:
        from ingestion.feeds.yahoo.historical_bars import _parse_chart

        sample = {
            "chart": {
                "result": [
                    {
                        "timestamp": [1705320000, 1705406400],
                        "indicators": {
                            "quote": [
                                {
                                    "open": [180.0, 181.0],
                                    "high": [182.5, 183.0],
                                    "low": [179.0, 180.5],
                                    "close": [181.5, 182.7],
                                    "volume": [1_000_000, 1_200_000],
                                }
                            ],
                            "adjclose": [{"adjclose": [181.4, 182.6]}],
                        },
                    }
                ]
            }
        }
        bars = _parse_chart(sample, "AAPL")
        assert len(bars) == 2
        assert bars[0]["symbol"] == "AAPL"
        assert bars[0]["open"] == 180.0
        assert bars[0]["adj_close"] == 181.4
        assert bars[1]["volume"] == 1_200_000

    def test_parse_chart_handles_missing_results(self) -> None:
        from ingestion.feeds.yahoo.historical_bars import _parse_chart

        assert _parse_chart({"chart": {"result": []}}, "AAPL") == []
        assert _parse_chart({}, "AAPL") == []

    def test_parse_event_builds_bar_raw_event(self) -> None:
        from ingestion.feeds.yahoo.historical_bars import YahooHistoricalBarsFeed

        feed = YahooHistoricalBarsFeed(_cfg(symbols=["AAPL"]), checkpoints=None)  # type: ignore[arg-type]
        bar = {
            "symbol": "AAPL",
            "timestamp": 1705320000,
            "open": 180.0,
            "high": 182.5,
            "low": 179.0,
            "close": 181.5,
            "volume": 1_000_000,
        }
        event = feed.parse_event(bar)
        assert event.kind == EventKind.BAR
        assert event.source == "yahoo"
        assert event.dataset == "bars_1d"
        assert event.symbol == "AAPL"
        payload = json.loads(event.payload)
        assert payload["open"] == 180.0
        assert payload["timestamp"] == 1705320000

    def test_next_cursor_advances_to_next_symbol(self) -> None:
        from ingestion.feeds.yahoo.historical_bars import YahooHistoricalBarsFeed

        feed = YahooHistoricalBarsFeed(
            _cfg(symbols=["AAPL", "MSFT"]),
            checkpoints=None,  # type: ignore[arg-type]
        )
        cursor = feed.next_cursor([{"__advance_symbol__": True, "__symbol__": "AAPL"}])
        assert cursor == {"__symbol_index__": 1}

    def test_next_cursor_none_after_last_symbol(self) -> None:
        from ingestion.feeds.yahoo.historical_bars import YahooHistoricalBarsFeed

        feed = YahooHistoricalBarsFeed(
            _cfg(symbols=["AAPL"]),
            checkpoints=None,  # type: ignore[arg-type]
        )
        assert feed.next_cursor([{"__advance_symbol__": True, "__symbol__": "AAPL"}]) is None


class TestYahooQuotesRestFeed:
    def test_parse_event_builds_quote(self) -> None:
        from ingestion.feeds.yahoo.quotes_rest import YahooQuotesRestFeed

        feed = YahooQuotesRestFeed(_cfg(symbols=["AAPL"]))
        raw = {
            "symbol": "AAPL",
            "bid": 185.10,
            "ask": 185.12,
            "bidSize": 100,
            "askSize": 200,
            "regularMarketPrice": 185.11,
            "regularMarketTime": 1705320000,
            "marketState": "REGULAR",
            "currency": "USD",
            "fullExchangeName": "NasdaqGS",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.QUOTE
        assert event.source == "yahoo"
        assert event.dataset == "quotes"
        assert event.symbol == "AAPL"
        payload = json.loads(event.payload)
        assert payload["bid_price"] == 185.10
        assert payload["ask_price"] == 185.12
        assert payload["exchange"] == "NasdaqGS"


class TestYahooQuotesWsFeed:
    def test_subscribe_message(self) -> None:
        from ingestion.feeds.yahoo.quotes_ws import YahooQuotesWsFeed

        feed = YahooQuotesWsFeed(_cfg(symbols=["AAPL", "MSFT"]))
        assert feed.build_subscribe_message() == {"subscribe": ["AAPL", "MSFT"]}

    def test_no_subscribe_without_symbols(self) -> None:
        from ingestion.feeds.yahoo.quotes_ws import YahooQuotesWsFeed

        feed = YahooQuotesWsFeed(_cfg(symbols=[]))
        assert feed.build_subscribe_message() is None

    def test_parse_message_passes_through_base64_text(self) -> None:
        from ingestion.feeds.yahoo.quotes_ws import YahooQuotesWsFeed

        feed = YahooQuotesWsFeed(_cfg(symbols=["AAPL"]))
        event = feed.parse_message("CgRBQVBMEgcxNzYuNDU=")
        assert event is not None
        assert event.kind == EventKind.QUOTE
        assert event.dataset == "quotes_ws"
        payload = json.loads(event.payload)
        assert payload["raw_b64"] == "CgRBQVBMEgcxNzYuNDU="

    def test_parse_message_ignores_control_dicts(self) -> None:
        from ingestion.feeds.yahoo.quotes_ws import YahooQuotesWsFeed

        feed = YahooQuotesWsFeed(_cfg(symbols=["AAPL"]))
        assert feed.parse_message({"subscribe": ["AAPL"]}) is None
        assert feed.parse_message({"type": "ack"}) is None

    def test_ws_url_constant(self) -> None:
        from ingestion.feeds.yahoo.quotes_ws import YahooQuotesWsFeed

        feed = YahooQuotesWsFeed(_cfg())
        assert feed.ws_url.startswith("wss://streamer.finance.yahoo.com")


class TestYahooFundamentalsRestFeed:
    def test_parse_event_emits_raw_kind(self) -> None:
        from ingestion.feeds.yahoo.fundamentals import YahooFundamentalsRestFeed

        feed = YahooFundamentalsRestFeed(_cfg(symbols=["AAPL"]))
        raw = {
            "symbol": "AAPL",
            "modules": {
                "summaryDetail": {"marketCap": {"raw": 2_950_000_000_000}},
                "financialData": {"profitMargins": {"raw": 0.253}},
            },
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.RAW
        assert event.source == "yahoo"
        assert event.dataset == "fundamentals"
        assert event.symbol == "AAPL"
        payload = json.loads(event.payload)
        assert payload["modules"]["summaryDetail"]["marketCap"]["raw"] == 2_950_000_000_000
        assert "as_of" in payload

    def test_default_modules_include_core_fundamentals(self) -> None:
        from ingestion.feeds.yahoo.fundamentals import _DEFAULT_MODULES

        for m in ("summaryDetail", "financialData", "defaultKeyStatistics"):
            assert m in _DEFAULT_MODULES
