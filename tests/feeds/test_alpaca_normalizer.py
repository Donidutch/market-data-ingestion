from __future__ import annotations

from decimal import Decimal

from ingestion.feeds.alpaca._normalizer import normalize_bar, normalize_news


def test_normalize_bar_maps_short_keys() -> None:
    raw = {
        "T": "b",
        "S": "AAPL",
        "o": "150.25",
        "h": "151.00",
        "l": "149.50",
        "c": "150.75",
        "v": "1000",
        "vw": "150.60",
        "n": 42,
        "t": "2025-01-01T09:30:00Z",
    }
    result = normalize_bar(raw)
    assert result["symbol"] == "AAPL"
    assert result["open"] == "150.25"
    assert result["high"] == "151.00"
    assert result["low"] == "149.50"
    assert result["close"] == "150.75"
    assert result["volume"] == "1000"
    assert result["vwap"] == "150.60"
    assert result["trade_count"] == 42
    assert result["timestamp"] == "2025-01-01T09:30:00Z"
    # Raw T key is passed through unchanged (not in the map)
    assert result["T"] == "b"


def test_normalize_bar_passthrough_unknown_keys() -> None:
    raw = {"S": "MSFT", "o": "300", "custom_field": "xyz"}
    result = normalize_bar(raw)
    assert result["symbol"] == "MSFT"
    assert result["custom_field"] == "xyz"


def test_normalize_bar_decimal_coercible() -> None:
    raw = {"o": "150.25", "h": "151.00", "l": "149.50", "c": "150.75", "v": "1000"}
    result = normalize_bar(raw)
    # Values must be coercible to Decimal for downstream processing
    assert Decimal(result["open"]) == Decimal("150.25")
    assert Decimal(result["close"]) == Decimal("150.75")


def test_normalize_news_maps_fields() -> None:
    raw = {
        "T": "n",
        "id": "abc123",
        "headline": "AAPL hits all-time high",
        "summary": "Apple shares surged...",
        "author": "John Doe",
        "created_at": "2025-01-01T10:00:00Z",
        "updated_at": "2025-01-01T10:05:00Z",
        "url": "https://example.com/news/1",
        "content": "Full content here",
        "symbols": ["AAPL", "MSFT"],
        "source": "Reuters",
    }
    result = normalize_news(raw)
    assert result["vendor_event_id"] == "abc123"
    assert result["headline"] == "AAPL hits all-time high"
    assert result["timestamp"] == "2025-01-01T10:00:00Z"
    assert result["symbols"] == ["AAPL", "MSFT"]
    assert result["source_name"] == "Reuters"


def test_normalize_news_passthrough_unknown_keys() -> None:
    raw = {"id": "x", "extra_field": "value"}
    result = normalize_news(raw)
    assert result["vendor_event_id"] == "x"
    assert result["extra_field"] == "value"


def test_normalize_bar_empty_input() -> None:
    result = normalize_bar({})
    assert result == {}


def test_normalize_news_empty_input() -> None:
    result = normalize_news({})
    assert result == {}
