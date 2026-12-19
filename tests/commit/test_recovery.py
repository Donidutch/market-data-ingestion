from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from ingestion.commit.recovery import StartupRecovery
from ingestion.core.archive import RawArchive
from ingestion.core.ledger import SQLiteEventLedger
from ingestion.domain.events import EventKind, RawEvent

if TYPE_CHECKING:
    from pathlib import Path


def _make_event(key: str) -> RawEvent:
    return RawEvent(
        idempotency_key=key,
        source="test",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=datetime(2025, 6, 15, tzinfo=UTC),
        received_at=datetime(2025, 6, 15, tzinfo=UTC),
        payload=b"{}",
        payload_sha256="abc",
    )


@pytest.fixture
async def setup(tmp_path: Path) -> tuple[SQLiteEventLedger, RawArchive, Path]:
    ledger = SQLiteEventLedger(tmp_path / "ledger.db")
    await ledger.initialize()
    archive = RawArchive(tmp_path / "archive")
    return ledger, archive, tmp_path / "archive"


async def test_no_orphans_when_consistent(
    setup: tuple[SQLiteEventLedger, RawArchive, Path],
) -> None:
    ledger, archive, archive_dir = setup
    ev = _make_event("consistent")
    await archive.write(ev)
    await ledger.mark_seen(ev, sink_names=["archive"])
    recovery = StartupRecovery(ledger=ledger, archive_dir=archive_dir)
    orphans = await recovery.find_orphaned_events()
    assert len(orphans) == 0


async def test_finds_archived_but_not_in_ledger(
    setup: tuple[SQLiteEventLedger, RawArchive, Path],
) -> None:
    ledger, archive, archive_dir = setup
    ev = _make_event("orphan")
    await archive.write(ev)
    recovery = StartupRecovery(ledger=ledger, archive_dir=archive_dir)
    orphans = await recovery.find_orphaned_events()
    assert len(orphans) == 1
    assert orphans[0]["idempotency_key"] == "orphan"
