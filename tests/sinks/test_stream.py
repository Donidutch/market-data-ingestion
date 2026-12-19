from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from ingestion.domain.events import EventKind, RawEvent
from ingestion.sinks.stream import InMemoryStreamSink


def _make_event(key: str = "stream-key") -> RawEvent:
    return RawEvent(
        idempotency_key=key,
        source="test",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, tzinfo=UTC),
        payload=b"{}",
        payload_sha256="abc",
    )


async def test_write_and_get() -> None:
    sink = InMemoryStreamSink(maxsize=100)
    await sink.write(_make_event())
    result = await asyncio.wait_for(sink.get(), timeout=1.0)
    assert result.idempotency_key == "stream-key"


async def test_fifo_order() -> None:
    sink = InMemoryStreamSink(maxsize=100)
    await sink.write(_make_event("first"))
    await sink.write(_make_event("second"))
    r1 = await sink.get()
    r2 = await sink.get()
    assert r1.idempotency_key == "first"
    assert r2.idempotency_key == "second"


async def test_name() -> None:
    assert InMemoryStreamSink().name == "stream"
