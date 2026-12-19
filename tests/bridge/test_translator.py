from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

from bridge.translator import translate_bar
from ingestion.domain.events import EventKind, RawEvent


def _make_bar_event() -> RawEvent:
    payload = json.dumps(
        {
            "symbol": "AAPL",
            "timestamp": "2025-01-01T00:00:00+00:00",
            "interval": "1min",
            "open": "150.25",
            "high": "151.00",
            "low": "149.50",
            "close": "150.75",
            "volume": "1000000",
            "vwap": "150.50",
        }
    ).encode()
    return RawEvent(
        idempotency_key="bridge-key",
        source="alpaca",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, tzinfo=UTC),
        payload=payload,
        payload_sha256="abc",
    )


def test_translate_bar_preserves_decimal() -> None:
    bar = translate_bar(_make_bar_event())
    assert isinstance(bar.open, Decimal)
    assert bar.open == Decimal("150.25")
    assert bar.high == Decimal("151.00")
    assert bar.volume == Decimal("1000000")


def test_translate_bar_preserves_utc() -> None:
    bar = translate_bar(_make_bar_event())
    assert bar.timestamp.tzinfo is not None


def test_translate_bar_symbol() -> None:
    bar = translate_bar(_make_bar_event())
    assert bar.symbol == "AAPL"
