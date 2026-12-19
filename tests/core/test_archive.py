from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from ingestion.core.archive import RawArchive
from ingestion.domain.events import EventKind, RawEvent

if TYPE_CHECKING:
    from pathlib import Path


def _make_event(key: str = "archive-key", ts: datetime | None = None) -> RawEvent:
    if ts is None:
        ts = datetime(2025, 6, 15, 12, 0, 0, tzinfo=UTC)
    return RawEvent(
        idempotency_key=key,
        source="alpaca",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=ts,
        received_at=datetime(2025, 6, 15, 12, 0, 1, tzinfo=UTC),
        payload=b'{"o":"150.25","h":"151.00"}',
        payload_sha256="deadbeef",
    )


async def test_write_creates_date_partitioned_file(tmp_path: Path) -> None:
    archive = RawArchive(tmp_path / "archive")
    path = await archive.write(_make_event())
    assert "2025-06-15" in path


async def test_write_appends_valid_jsonl(tmp_path: Path) -> None:
    archive = RawArchive(tmp_path / "archive")
    await archive.write(_make_event("k1"))
    await archive.write(_make_event("k2"))
    files = list((tmp_path / "archive").rglob("*.jsonl"))
    assert len(files) == 1
    lines = files[0].read_text().strip().split("\n")
    assert len(lines) == 2
    record = json.loads(lines[0])
    assert record["idempotency_key"] == "k1"
    assert "payload_b64" in record


async def test_different_dates_different_files(tmp_path: Path) -> None:
    archive = RawArchive(tmp_path / "archive")
    await archive.write(_make_event("k1", ts=datetime(2025, 6, 15, tzinfo=UTC)))
    await archive.write(_make_event("k2", ts=datetime(2025, 6, 16, tzinfo=UTC)))
    files = list((tmp_path / "archive").rglob("*.jsonl"))
    assert len(files) == 2
