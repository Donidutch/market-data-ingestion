from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from ingestion.core.dlq import DeadLetterQueue
from ingestion.domain.events import EventKind, RawEvent

if TYPE_CHECKING:
    from pathlib import Path


def _make_event(key: str = "dlq-key") -> RawEvent:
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


async def test_write_creates_file(tmp_path: Path) -> None:
    dlq = DeadLetterQueue(tmp_path / "dlq")
    await dlq.write(_make_event(), error="Postgres timeout", sink_name="postgres")
    files = list((tmp_path / "dlq").glob("*.jsonl"))
    assert len(files) == 1


async def test_write_appends_valid_json(tmp_path: Path) -> None:
    dlq = DeadLetterQueue(tmp_path / "dlq")
    await dlq.write(_make_event("k1"), error="err1", sink_name="postgres")
    await dlq.write(_make_event("k2"), error="err2", sink_name="duckdb")
    files = list((tmp_path / "dlq").glob("*.jsonl"))
    lines = files[0].read_text().strip().split("\n")
    assert len(lines) == 2
    record = json.loads(lines[0])
    assert record["idempotency_key"] == "k1"
    assert record["error"] == "err1"


async def test_count(tmp_path: Path) -> None:
    dlq = DeadLetterQueue(tmp_path / "dlq")
    await dlq.write(_make_event("a"), error="e", sink_name="s")
    await dlq.write(_make_event("b"), error="e", sink_name="s")
    assert await dlq.count() == 2
