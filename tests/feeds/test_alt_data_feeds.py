"""Tests for Phase 2 alt data feed connectors."""

from __future__ import annotations

import json

from ingestion.connectors.base import ConnectorConfig
from ingestion.domain.events import EventKind


def _cfg(
    name: str = "test",
    source: str = "test",
    symbols: list[str] | None = None,
) -> ConnectorConfig:
    return ConnectorConfig(
        name=name,
        source=source,
        dataset="test",
        symbols=symbols or ["AAPL"],
    )


# ---------------------------------------------------------------------------
# SecEdgarRestFeed
# ---------------------------------------------------------------------------


class TestSecEdgarRestFeed:
    def test_parse_event_filing_kind(self) -> None:
        from ingestion.feeds.alt.sec_edgar import SecEdgarRestFeed

        feed = SecEdgarRestFeed(_cfg(source="sec_edgar"))
        raw = {
            "symbol": "AAPL",
            "company": "Apple Inc.",
            "cik": "0000320193",
            "form_type": "8-K",
            "filing_date": "2026-06-01",
            "accession_number": "0000320193-26-000042",
            "description": "Current report",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.FILING
        assert event.source == "sec_edgar"
        assert event.symbol == "AAPL"
        assert event.vendor_event_id == "0000320193-26-000042"

    def test_parse_event_payload_structure(self) -> None:
        from ingestion.feeds.alt.sec_edgar import SecEdgarRestFeed

        feed = SecEdgarRestFeed(_cfg(source="sec_edgar"))
        raw = {
            "symbol": "MSFT",
            "company": "Microsoft Corp",
            "cik": "0000789019",
            "form_type": "13F-HR",
            "filing_date": "2026-05-15",
            "accession_number": "0000789019-26-000100",
            "description": "13F quarterly report",
        }
        event = feed.parse_event(raw)
        payload = json.loads(event.payload)
        assert payload["form_type"] == "13F-HR"
        assert payload["company"] == "Microsoft Corp"

    def test_parse_event_bad_date_falls_back(self) -> None:
        from ingestion.feeds.alt.sec_edgar import SecEdgarRestFeed

        feed = SecEdgarRestFeed(_cfg(source="sec_edgar"))
        raw = {
            "symbol": "NVDA",
            "company": "NVIDIA",
            "cik": "0001045810",
            "form_type": "4",
            "filing_date": "not-a-date",
            "accession_number": "acc-123",
            "description": "Insider trade",
        }
        event = feed.parse_event(raw)
        assert event.occurred_at.tzinfo is not None

    def test_idempotency_key_deterministic(self) -> None:
        from ingestion.feeds.alt.sec_edgar import SecEdgarRestFeed

        feed = SecEdgarRestFeed(_cfg(source="sec_edgar"))
        raw = {
            "symbol": "AAPL",
            "company": "Apple",
            "cik": "0000320193",
            "form_type": "8-K",
            "filing_date": "2026-06-01",
            "accession_number": "acc-1",
            "description": "",
        }
        e1 = feed.parse_event(raw)
        e2 = feed.parse_event(raw)
        assert e1.idempotency_key == e2.idempotency_key


# ---------------------------------------------------------------------------
# FinnhubNewsRestFeed
# ---------------------------------------------------------------------------


class TestFinnhubNewsRestFeed:
    def test_parse_news_event(self) -> None:
        from ingestion.feeds.alt.finnhub_news import FinnhubNewsRestFeed

        feed = FinnhubNewsRestFeed(_cfg(source="finnhub"), api_key="test")
        raw = {
            "_finnhub_type": "news",
            "_symbol": "AAPL",
            "headline": "Apple Q3 beats estimates",
            "url": "https://example.com/article",
            "source": "MarketWatch",
            "datetime": 1717200000,
            "id": 12345,
            "category": "company news",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.NEWS
        assert event.source == "finnhub"
        assert event.symbol == "AAPL"
        payload = json.loads(event.payload)
        assert payload["headline"] == "Apple Q3 beats estimates"

    def test_parse_earnings_event(self) -> None:
        from ingestion.feeds.alt.finnhub_news import FinnhubNewsRestFeed

        feed = FinnhubNewsRestFeed(_cfg(source="finnhub"), api_key="test")
        raw = {
            "_finnhub_type": "earnings",
            "_symbol": "MSFT",
            "date": "2026-07-15",
            "epsActual": 2.95,
            "epsEstimate": 2.85,
            "symbol": "MSFT",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.EARNINGS
        assert event.symbol == "MSFT"

    def test_skips_without_api_key(self) -> None:
        from ingestion.feeds.alt.finnhub_news import FinnhubNewsRestFeed

        feed = FinnhubNewsRestFeed(_cfg(source="finnhub"), api_key="")
        assert feed._api_key == ""


# ---------------------------------------------------------------------------
# RedditSentimentRestFeed
# ---------------------------------------------------------------------------


class TestRedditSentimentRestFeed:
    def test_parse_event_sentiment_kind(self) -> None:
        from ingestion.feeds.alt.reddit_sentiment import RedditSentimentRestFeed

        feed = RedditSentimentRestFeed(_cfg(source="reddit"))
        raw = {
            "symbol": "NVDA",
            "mention_count": 15,
            "avg_upvote_ratio": 0.85,
            "total_score": 2340,
            "total_comments": 180,
            "subreddits": ["wallstreetbets", "stocks"],
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.SENTIMENT
        assert event.source == "reddit"
        assert event.symbol == "NVDA"
        payload = json.loads(event.payload)
        assert payload["mention_count"] == 15

    def test_ticker_extraction(self) -> None:
        from ingestion.feeds.alt.reddit_sentiment import _extract_tickers

        assert _extract_tickers("$NVDA is mooning, $AAPL too") == {"NVDA", "AAPL"}
        assert _extract_tickers("No tickers here") == set()
        assert _extract_tickers("$IPO and $ETF are noise") == set()
        assert _extract_tickers("$A too short") == set()

    def test_default_subreddits(self) -> None:
        from ingestion.feeds.alt.reddit_sentiment import RedditSentimentRestFeed

        feed = RedditSentimentRestFeed(_cfg(source="reddit"))
        assert "wallstreetbets" in feed._subreddits
        assert "stocks" in feed._subreddits


# ---------------------------------------------------------------------------
# StockTwitsRestFeed
# ---------------------------------------------------------------------------


class TestStockTwitsRestFeed:
    def test_parse_trending_event(self) -> None:
        from ingestion.feeds.alt.stocktwits import StockTwitsRestFeed

        feed = StockTwitsRestFeed(_cfg(source="stocktwits"))
        raw = {
            "symbol": "TSLA",
            "title": "Tesla Inc",
            "watchlist_count": 50000,
            "trending_score": 85,
            "_type": "trending",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.SENTIMENT
        assert event.source == "stocktwits"
        assert event.dataset == "trending"
        payload = json.loads(event.payload)
        assert payload["trending_score"] == 85

    def test_parse_sentiment_event(self) -> None:
        from ingestion.feeds.alt.stocktwits import StockTwitsRestFeed

        feed = StockTwitsRestFeed(_cfg(source="stocktwits"))
        raw = {
            "symbol": "AMD",
            "message_count": 30,
            "bullish": 20,
            "bearish": 5,
            "sentiment_score": 0.6,
            "_type": "sentiment",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.SENTIMENT
        assert event.dataset == "sentiment"
        payload = json.loads(event.payload)
        assert payload["bullish"] == 20
        assert payload["bearish"] == 5

    def test_idempotency_keys_differ_by_dataset(self) -> None:
        from ingestion.feeds.alt.stocktwits import StockTwitsRestFeed

        feed = StockTwitsRestFeed(_cfg(source="stocktwits"))
        trending = {
            "symbol": "TSLA",
            "_type": "trending",
            "title": "",
            "watchlist_count": 0,
            "trending_score": 0,
        }
        sentiment = {
            "symbol": "TSLA",
            "_type": "sentiment",
            "message_count": 0,
            "bullish": 0,
            "bearish": 0,
            "sentiment_score": 0.0,
        }
        e1 = feed.parse_event(trending)
        e2 = feed.parse_event(sentiment)
        assert e1.dataset != e2.dataset


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------


class TestAltDataRegistry:
    def test_new_feeds_registered(self) -> None:
        from ingestion.feeds.registry import get_default_registry

        registry = get_default_registry()
        assert "sec_edgar_rest" in registry
        assert "finnhub_news_rest" in registry
        assert "reddit_sentiment_rest" in registry
        assert "stocktwits_rest" in registry

    def test_registry_returns_correct_classes(self) -> None:
        from ingestion.feeds.alt.finnhub_news import FinnhubNewsRestFeed
        from ingestion.feeds.alt.reddit_sentiment import RedditSentimentRestFeed
        from ingestion.feeds.alt.sec_edgar import SecEdgarRestFeed
        from ingestion.feeds.alt.stocktwits import StockTwitsRestFeed
        from ingestion.feeds.registry import get_default_registry

        registry = get_default_registry()
        assert registry.get("sec_edgar_rest") is SecEdgarRestFeed
        assert registry.get("finnhub_news_rest") is FinnhubNewsRestFeed
        assert registry.get("reddit_sentiment_rest") is RedditSentimentRestFeed
        assert registry.get("stocktwits_rest") is StockTwitsRestFeed


# ---------------------------------------------------------------------------
# YahooFilingsRestFeed (SEC filings via Yahoo Finance — replaces SEC EDGAR)
# ---------------------------------------------------------------------------


class TestYahooFilingsRestFeed:
    def test_parse_event_filing_kind(self) -> None:
        from ingestion.feeds.alt.yahoo_filings import YahooFilingsRestFeed

        feed = YahooFilingsRestFeed(_cfg(source="yahoo_filings"))
        raw = {
            "symbol": "AAPL",
            "form_type": "8-K",
            "filing_date": "2026-05-28",
            "title": "Current report",
            "edgar_url": "https://finance.yahoo.com/sec-filing/AAPL/1",
        }
        event = feed.parse_event(raw)
        assert event.kind == EventKind.FILING
        assert event.source == "yahoo_filings"
        assert event.symbol == "AAPL"
        assert event.vendor_event_id == "https://finance.yahoo.com/sec-filing/AAPL/1"

    def test_idempotency_key_deterministic(self) -> None:
        from ingestion.feeds.alt.yahoo_filings import YahooFilingsRestFeed

        feed = YahooFilingsRestFeed(_cfg(source="yahoo_filings"))
        raw = {"symbol": "MSFT", "form_type": "10-Q", "filing_date": "2026-04-01", "edgar_url": ""}
        assert feed.parse_event(raw).idempotency_key == feed.parse_event(raw).idempotency_key

    def test_registered(self) -> None:
        from ingestion.feeds.registry import get_default_registry

        assert "yahoo_filings_rest" in get_default_registry()
