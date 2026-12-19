from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from ingestion.commit.transaction import CommitTransaction
from ingestion.core.archive import RawArchive
from ingestion.core.dlq import DeadLetterQueue
from ingestion.core.ledger import SQLiteEventLedger
from ingestion.domain.events import EventKind, RawEvent

if TYPE_CHECKING:
    from pathlib import Path


def _make_event(key: str = "tx-key") -> RawEvent:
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


class FakeSink:
    def __init__(self, name: str = "fake", *, fail: bool = False) -> None:
        self.name = name
        self.events: list[RawEvent] = []
        self._fail = fail

    async def write(self, event: RawEvent) -> None:
        if self._fail:
            raise RuntimeError("Sink failed")
        self.events.append(event)

    async def close(self) -> None:
        pass


@pytest.fixture
async def components(
    tmp_path: Path,
) -> tuple[SQLiteEventLedger, RawArchive, DeadLetterQueue]:
    ledger = SQLiteEventLedger(tmp_path / "ledger.db")
    await ledger.initialize()
    archive = RawArchive(tmp_path / "archive")
    dlq = DeadLetterQueue(tmp_path / "dlq")
    return ledger, archive, dlq


async def test_commit_new_event(
    components: tuple[SQLiteEventLedger, RawArchive, DeadLetterQueue],
) -> None:
    ledger, archive, dlq = components
    sink = FakeSink()
    tx = CommitTransaction(ledger=ledger, archive=archive, dlq=dlq, secondary_sinks=[sink])
    result = await tx.commit(_make_event())
    assert result.committed is True
    assert result.duplicate is False
    assert len(sink.events) == 1


async def test_commit_duplicate_event(
    components: tuple[SQLiteEventLedger, RawArchive, DeadLetterQueue],
) -> None:
    ledger, archive, dlq = components
    tx = CommitTransaction(ledger=ledger, archive=archive, dlq=dlq, secondary_sinks=[])
    ev = _make_event("dup")
    await tx.commit(ev)
    result = await tx.commit(ev)
    assert result.committed is False
    assert result.duplicate is True


async def test_sink_failure_routes_to_dlq(
    components: tuple[SQLiteEventLedger, RawArchive, DeadLetterQueue],
) -> None:
    ledger, archive, dlq = components
    bad_sink = FakeSink("bad", fail=True)
    good_sink = FakeSink("good")
    tx = CommitTransaction(
        ledger=ledger, archive=archive, dlq=dlq, secondary_sinks=[bad_sink, good_sink]
    )
    result = await tx.commit(_make_event())
    assert result.committed is True
    assert len(good_sink.events) == 1
    assert await dlq.count() == 1


async def test_idempotency_hard_invariant(
    components: tuple[SQLiteEventLedger, RawArchive, DeadLetterQueue],
) -> None:
    ledger, archive, dlq = components
    sink = FakeSink()
    tx = CommitTransaction(ledger=ledger, archive=archive, dlq=dlq, secondary_sinks=[sink])
    events = [_make_event(f"k-{i}") for i in range(5)]
    for ev in events:
        r = await tx.commit(ev)
        assert r.committed is True
    assert len(sink.events) == 5
    sink.events.clear()
    for ev in events:
        r = await tx.commit(ev)
        assert r.duplicate is True
    assert len(sink.events) == 0
