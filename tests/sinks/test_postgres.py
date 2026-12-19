from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

from ingestion.domain.events import EventKind, RawEvent
from ingestion.sinks.postgres import PostgresSink


def _make_event(key: str = "pg-key") -> RawEvent:
    return RawEvent(
        idempotency_key=key,
        source="test",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, tzinfo=UTC),
        payload=b'{"o":"150.25"}',
        payload_sha256="abc123",
    )


async def test_write_batches_events() -> None:
    mock_conn = AsyncMock()

    @asynccontextmanager
    async def _acquire():
        yield mock_conn

    mock_pool = MagicMock()
    mock_pool.acquire = _acquire
    sink = PostgresSink(pool=mock_pool, batch_size=2)
    await sink.write(_make_event("k1"))
    assert sink._pending_count == 1
    await sink.write(_make_event("k2"))
    assert sink._pending_count == 0


async def test_name() -> None:
    assert PostgresSink(pool=AsyncMock(), batch_size=10).name == "postgres"
