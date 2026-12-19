from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from ingestion.commit.idempotency import IdempotencyGuard
from ingestion.core.ledger import SQLiteEventLedger
from ingestion.domain.events import EventKind, RawEvent

if TYPE_CHECKING:
    from pathlib import Path


def _make_event(key: str = "idem-key") -> RawEvent:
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


@pytest.fixture
async def ledger(tmp_path: Path) -> SQLiteEventLedger:
    led = SQLiteEventLedger(tmp_path / "test.db")
    await led.initialize()
    return led


async def test_new_event_passes(ledger: SQLiteEventLedger) -> None:
    guard = IdempotencyGuard(ledger)
    assert await guard.is_duplicate(_make_event("new")) is False


async def test_seen_event_is_duplicate(ledger: SQLiteEventLedger) -> None:
    ev = _make_event("dup")
    await ledger.mark_seen(ev, sink_names=["archive"])
    guard = IdempotencyGuard(ledger)
    assert await guard.is_duplicate(ev) is True
