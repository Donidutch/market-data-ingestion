from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from ingestion.core.ledger import SQLiteEventLedger
from ingestion.domain.events import EventKind, RawEvent

if TYPE_CHECKING:
    from pathlib import Path


def _make_event(key: str = "test-key-1") -> RawEvent:
    return RawEvent(
        idempotency_key=key,
        source="test",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, tzinfo=UTC),
        payload=b'{"o":1.0}',
        payload_sha256="abc123",
    )


@pytest.fixture
async def ledger(tmp_path: Path) -> SQLiteEventLedger:
    led = SQLiteEventLedger(tmp_path / "test.db")
    await led.initialize()
    return led


async def test_new_event_not_seen(ledger: SQLiteEventLedger) -> None:
    assert await ledger.is_seen("nonexistent") is False


async def test_mark_seen_then_is_seen(ledger: SQLiteEventLedger) -> None:
    ev = _make_event()
    await ledger.mark_seen(ev, sink_names=["archive"])
    assert await ledger.is_seen(ev.idempotency_key) is True


async def test_duplicate_mark_seen_is_noop(ledger: SQLiteEventLedger) -> None:
    ev = _make_event()
    await ledger.mark_seen(ev, sink_names=["archive"])
    await ledger.mark_seen(ev, sink_names=["archive", "postgres"])
    assert await ledger.is_seen(ev.idempotency_key) is True


async def test_different_keys_independent(ledger: SQLiteEventLedger) -> None:
    await ledger.mark_seen(_make_event("key-1"), sink_names=["archive"])
    assert await ledger.is_seen("key-1") is True
    assert await ledger.is_seen("key-2") is False


async def test_count(ledger: SQLiteEventLedger) -> None:
    await ledger.mark_seen(_make_event("a"), sink_names=["archive"])
    await ledger.mark_seen(_make_event("b"), sink_names=["archive"])
    assert await ledger.count() == 2
