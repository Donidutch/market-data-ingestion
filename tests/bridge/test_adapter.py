from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime

from bridge.adapter import IngestBaseFeed
from ingestion.domain.events import EventKind, RawEvent
from ingestion.sinks.stream import InMemoryStreamSink


def _make_bar_raw_event(key: str = "adapter-key") -> RawEvent:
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
        }
    ).encode()
    return RawEvent(
        idempotency_key=key,
        source="alpaca",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, tzinfo=UTC),
        payload=payload,
        payload_sha256="abc",
    )


async def test_adapter_streams_translated_events() -> None:
    sink = InMemoryStreamSink(maxsize=100)
    await sink.write(_make_bar_raw_event("k1"))
    await sink.write(_make_bar_raw_event("k2"))
    feed = IngestBaseFeed(name="test-bridge", stream_sink=sink)
    events = []

    async def consume() -> None:
        async for bar in feed.stream():
            events.append(bar)
            if len(events) >= 2:
                break

    await asyncio.wait_for(consume(), timeout=2.0)
    assert len(events) == 2
    assert events[0].symbol == "AAPL"


async def test_adapter_name() -> None:
    sink = InMemoryStreamSink()
    feed = IngestBaseFeed(name="my-feed", stream_sink=sink)
    assert feed.name == "my-feed"
