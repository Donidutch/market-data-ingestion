from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

from ingestion.domain.events import BarEvent, EventKind, NewsEvent, RawEvent


def test_raw_event_is_frozen() -> None:
    ev = RawEvent(
        idempotency_key="abc123",
        source="alpaca",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, 0, 0, 1, tzinfo=UTC),
        payload=b'{"o":1.0}',
        payload_sha256="deadbeef",
    )
    assert ev.source == "alpaca"
    try:
        ev.source = "yahoo"  # type: ignore[misc]
        raise AssertionError("Should not reach here")
    except AttributeError:
        pass


def test_bar_event_decimal_fields() -> None:
    bar = BarEvent(
        open=Decimal("150.25"),
        high=Decimal("151.00"),
        low=Decimal("149.50"),
        close=Decimal("150.75"),
        volume=Decimal("1000000"),
        symbol="AAPL",
        timestamp=datetime(2025, 1, 1, tzinfo=UTC),
        interval="1min",
    )
    assert bar.open == Decimal("150.25")
    assert isinstance(bar.volume, Decimal)


def test_news_event() -> None:
    news = NewsEvent(
        headline="Fed raises rates",
        body="The Federal Reserve...",
        source_url="https://example.com/article",
        symbols=["SPY", "QQQ"],
        published_at=datetime(2025, 1, 1, tzinfo=UTC),
    )
    assert news.symbols == ["SPY", "QQQ"]
