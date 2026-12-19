from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

from ingestion.connectors.base import ConnectorConfig
from ingestion.domain.events import EventKind


def _cfg(name: str = "test", symbols: list[str] | None = None) -> ConnectorConfig:
    return ConnectorConfig(name=name, source="alpaca", dataset="test", symbols=symbols or ["AAPL"])


# ---------------------------------------------------------------------------
# AlpacaQuotesWsFeed
# ---------------------------------------------------------------------------


class TestAlpacaQuotesWsFeed:
    def test_parse_quote_message(self) -> None:
        from ingestion.feeds.alpaca.quotes import AlpacaQuotesWsFeed

        feed = AlpacaQuotesWsFeed(_cfg())
        msg = [
            {
                "T": "q",
                "S": "AAPL",
                "bp": 185.10,
                "bs": 100,
                "ap": 185.12,
                "as": 200,
                "t": "2024-01-15T14:30:00Z",
            }
        ]
        event = feed.parse_message(msg)
        assert event is not None
        assert event.kind == EventKind.QUOTE
        assert event.symbol == "AAPL"
        assert event.source == "alpaca"
        assert event.dataset == "quotes"
        payload = json.loads(event.payload)
        assert payload["bid_price"] == 185.10
        assert payload["ask_price"] == 185.12

    def test_ignores_non_quote_messages(self) -> None:
        from ingestion.feeds.alpaca.quotes import AlpacaQuotesWsFeed

        feed = AlpacaQuotesWsFeed(_cfg())
        assert feed.parse_message([{"T": "b", "S": "AAPL"}]) is None
        assert feed.parse_message([{"T": "n"}]) is None
        assert feed.parse_message("not json{{{") is None

    def test_subscribe_message(self) -> None:
        from ingestion.feeds.alpaca.quotes import AlpacaQuotesWsFeed

        feed = AlpacaQuotesWsFeed(_cfg(symbols=["AAPL", "MSFT"]))
        assert feed.build_subscribe_message() == {
            "action": "subscribe",
            "quotes": ["AAPL", "MSFT"],
        }

    def test_no_subscribe_when_no_symbols(self) -> None:
        from ingestion.feeds.alpaca.quotes import AlpacaQuotesWsFeed

        feed = AlpacaQuotesWsFeed(ConnectorConfig(name="t", source="s", dataset="d"))
        assert feed.build_subscribe_message() is None

    def test_paper_vs_live_url(self) -> None:
        from ingestion.feeds.alpaca.quotes import AlpacaQuotesWsFeed

        live = AlpacaQuotesWsFeed(_cfg(), paper=False)
        paper = AlpacaQuotesWsFeed(_cfg(), paper=True)
        assert "test" in paper.ws_url
        assert live.ws_url != paper.ws_url

    def test_idempotency_key_deterministic(self) -> None:
        from ingestion.feeds.alpaca.quotes import AlpacaQuotesWsFeed

        feed = AlpacaQuotesWsFeed(_cfg())
        msg = [{"T": "q", "S": "AAPL", "bp": 1.0, "ap": 1.1, "t": "2024-06-01T10:00:00Z"}]
        e1 = feed.parse_message(msg)
        e2 = feed.parse_message(msg)
        assert e1 is not None and e2 is not None
        assert e1.idempotency_key == e2.idempotency_key


# ---------------------------------------------------------------------------
# TranscriptRestFeed
# ---------------------------------------------------------------------------


class TestTranscriptRestFeed:
    def test_parse_event(self) -> None:
        from ingestion.feeds.alt.transcripts import TranscriptRestFeed

        feed = TranscriptRestFeed(_cfg(symbols=["AAPL"]))
        raw = {
            "transcript": "Good morning...",
            "date": "2024-01-20",
            "_symbol": "AAPL",
            "_year": 2024,
            "_quarter": 1,
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.TRANSCRIPT
        assert event.symbol == "AAPL"
        assert event.source == "alphavantage"
        assert event.dataset == "transcripts"
        assert event.vendor_event_id == "AAPL_2024_Q1"

    def test_parse_event_bad_date_falls_back_to_quarter_start(self) -> None:
        from ingestion.feeds.alt.transcripts import TranscriptRestFeed

        feed = TranscriptRestFeed(_cfg())
        raw = {
            "transcript": "...",
            "date": "NOT_A_DATE",
            "_symbol": "MSFT",
            "_year": 2024,
            "_quarter": 2,
        }
        event = feed.parse_event(raw)
        # Q2 starts April 1
        assert event.occurred_at == datetime(2024, 4, 1, tzinfo=UTC)

    def test_idempotency_key_stable(self) -> None:
        from ingestion.feeds.alt.transcripts import TranscriptRestFeed

        feed = TranscriptRestFeed(_cfg())
        raw = {
            "transcript": "hello",
            "date": "2024-03-15",
            "_symbol": "GOOG",
            "_year": 2024,
            "_quarter": 1,
        }
        assert feed.parse_event(raw).idempotency_key == feed.parse_event(raw).idempotency_key

    async def test_fetch_skips_rate_limited_response(self) -> None:
        from ingestion.feeds.alt.transcripts import TranscriptRestFeed

        cfg = ConnectorConfig(name="t", source="av", dataset="transcripts", symbols=["AAPL"])
        feed = TranscriptRestFeed(cfg, quarters=[1])

        mock_resp = AsyncMock()
        mock_resp.__aenter__ = AsyncMock(return_value=mock_resp)
        mock_resp.__aexit__ = AsyncMock(return_value=False)
        mock_resp.status = 200
        mock_resp.json = AsyncMock(return_value={"Note": "Thank you for using Alpha Vantage!"})
        mock_session = MagicMock()
        mock_session.get = MagicMock(return_value=mock_resp)
        mock_session.closed = False
        feed._session = mock_session

        result = await feed.fetch_page()
        assert result == []


# ---------------------------------------------------------------------------
# AlpacaHistoricalBarsFeed
# ---------------------------------------------------------------------------


class TestAlpacaHistoricalBarsFeed:
    def _make_feed(self, symbols: list[str] | None = None, timeframe: str = "1Day") -> object:
        from ingestion.core.checkpoints import SQLiteCheckpointStore
        from ingestion.feeds.alpaca.historical_bars import AlpacaHistoricalBarsFeed

        checkpoints = MagicMock(spec=SQLiteCheckpointStore)
        checkpoints.load = AsyncMock(return_value=None)
        checkpoints.save = AsyncMock()
        cfg = ConnectorConfig(
            name="hist",
            source="alpaca",
            dataset="bars",
            symbols=symbols or ["AAPL", "MSFT"],
        )
        return AlpacaHistoricalBarsFeed(cfg, checkpoints, timeframe=timeframe)

    def test_parse_event(self) -> None:
        feed = self._make_feed(symbols=["AAPL"])
        raw = {
            "o": 180.0,
            "h": 182.0,
            "l": 179.0,
            "c": 181.0,
            "v": 5_000_000,
            "vw": 180.5,
            "n": 12000,
            "t": "2024-01-15T00:00:00Z",
            "__symbol__": "AAPL",
        }
        from ingestion.feeds.alpaca.historical_bars import AlpacaHistoricalBarsFeed

        assert isinstance(feed, AlpacaHistoricalBarsFeed)
        event = feed.parse_event(raw)
        assert event.kind == EventKind.BAR
        assert event.symbol == "AAPL"
        assert event.dataset == "bars_1day"
        payload = json.loads(event.payload)
        assert payload["open"] == 180.0
        assert payload["symbol"] == "AAPL"

    def test_next_cursor_advance_to_next_symbol(self) -> None:
        feed = self._make_feed(symbols=["AAPL", "MSFT"])
        from ingestion.feeds.alpaca.historical_bars import AlpacaHistoricalBarsFeed

        assert isinstance(feed, AlpacaHistoricalBarsFeed)
        cursor = feed.next_cursor([{"__advance_symbol__": True, "__symbol__": "AAPL"}])
        assert cursor == {"__symbol_index__": 1}

    def test_next_cursor_page_token(self) -> None:
        feed = self._make_feed(symbols=["AAPL"])
        from ingestion.feeds.alpaca.historical_bars import AlpacaHistoricalBarsFeed

        assert isinstance(feed, AlpacaHistoricalBarsFeed)
        cursor = feed.next_cursor([{"__next_page_token__": "tok123", "__symbol__": "AAPL"}])
        assert cursor == {"__symbol_index__": 0, "pt_AAPL": "tok123"}

    def test_next_cursor_none_when_last_symbol_done(self) -> None:
        feed = self._make_feed(symbols=["AAPL"])
        from ingestion.feeds.alpaca.historical_bars import AlpacaHistoricalBarsFeed

        assert isinstance(feed, AlpacaHistoricalBarsFeed)
        assert feed.next_cursor([{"__advance_symbol__": True, "__symbol__": "AAPL"}]) is None

    def test_next_cursor_empty_page_returns_none(self) -> None:
        feed = self._make_feed(symbols=["AAPL"])
        from ingestion.feeds.alpaca.historical_bars import AlpacaHistoricalBarsFeed

        assert isinstance(feed, AlpacaHistoricalBarsFeed)
        assert feed.next_cursor([]) is None


# ---------------------------------------------------------------------------
# Registry completeness
# ---------------------------------------------------------------------------


def test_default_registry_has_all_new_types() -> None:
    from ingestion.feeds.registry import FeedRegistry, _register_builtins

    r = FeedRegistry()
    _register_builtins(r)
    for feed_type in (
        "alpaca_quotes_ws",
        "alpaca_bars_historical",
        "transcript_rest",
        "yahoo_bars_historical",
        "yahoo_quotes_rest",
        "yahoo_quotes_ws",
        "yahoo_fundamentals_rest",
    ):
        assert feed_type in r, f"{feed_type!r} missing from default registry"
