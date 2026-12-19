"""Tests for Phase 2 bridge translators — filing and sentiment."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from bridge.translator import translate_filing, translate_sentiment
from ingestion.domain.events import EventKind, FilingEvent, RawEvent, SentimentEvent


def _make_raw(kind: EventKind, payload: dict) -> RawEvent:
    payload_bytes = json.dumps(payload, default=str).encode()
    return RawEvent(
        idempotency_key="test-key",
        source="test",
        dataset="test",
        symbol="AAPL",
        kind=kind,
        occurred_at=datetime(2026, 6, 1, tzinfo=UTC),
        received_at=datetime(2026, 6, 1, tzinfo=UTC),
        payload=payload_bytes,
        payload_sha256="abc",
    )


class TestTranslateFiling:
    def test_returns_filing_event(self) -> None:
        raw = _make_raw(
            EventKind.FILING,
            {
                "symbol": "AAPL",
                "company": "Apple Inc.",
                "cik": "0000320193",
                "form_type": "8-K",
                "filing_date": "2026-06-01",
                "accession_number": "acc-42",
                "description": "Current report",
            },
        )
        result = translate_filing(raw)
        assert isinstance(result, FilingEvent)
        assert result.symbol == "AAPL"
        assert result.form_type == "8-K"
        assert result.accession_number == "acc-42"

    def test_missing_fields_default_empty(self) -> None:
        raw = _make_raw(EventKind.FILING, {"symbol": "MSFT"})
        result = translate_filing(raw)
        assert result.company == ""
        assert result.cik == ""
        assert result.form_type == ""

    def test_falls_back_to_event_symbol(self) -> None:
        raw = _make_raw(EventKind.FILING, {})
        result = translate_filing(raw)
        assert result.symbol == "AAPL"


class TestTranslateSentiment:
    def test_returns_sentiment_event(self) -> None:
        raw = _make_raw(
            EventKind.SENTIMENT,
            {
                "symbol": "NVDA",
                "source": "reddit",
                "sentiment_score": 0.75,
                "mention_count": 42,
                "as_of": "2026-06-01T12:00:00+00:00",
                "subreddits": ["wallstreetbets"],
            },
        )
        result = translate_sentiment(raw)
        assert isinstance(result, SentimentEvent)
        assert result.symbol == "NVDA"
        assert result.sentiment_score == 0.75
        assert result.mention_count == 42
        assert "subreddits" in result.metadata

    def test_defaults_on_missing_fields(self) -> None:
        raw = _make_raw(EventKind.SENTIMENT, {"symbol": "AMD"})
        result = translate_sentiment(raw)
        assert result.sentiment_score == 0.0
        assert result.mention_count == 0

    def test_metadata_excludes_core_fields(self) -> None:
        raw = _make_raw(
            EventKind.SENTIMENT,
            {
                "symbol": "TSLA",
                "source": "stocktwits",
                "sentiment_score": -0.3,
                "mention_count": 10,
                "bullish": 3,
                "bearish": 7,
                "extra_field": "value",
            },
        )
        result = translate_sentiment(raw)
        assert "bullish" in result.metadata
        assert "extra_field" in result.metadata
        assert "symbol" not in result.metadata
        assert "sentiment_score" not in result.metadata
