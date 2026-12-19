from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from ingestion.domain.events import EventKind, RawEvent

duckdb = pytest.importorskip("duckdb", reason="duckdb not installed")
from ingestion.sinks.duckdb import DuckDbSink  # noqa: E402

if TYPE_CHECKING:
    from pathlib import Path


def _make_event(key: str = "duckdb-key") -> RawEvent:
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


async def test_duckdb_sink_write_and_close(tmp_path: Path) -> None:
    sink = DuckDbSink(tmp_path / "test.duckdb", batch_size=10)
    await sink.write(_make_event("k1"))
    await sink.write(_make_event("k2"))
    await sink.close()
    # Verify rows were written
    import duckdb as _duckdb

    conn = _duckdb.connect(str(tmp_path / "test.duckdb"))
    row = conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()
    count = row[0] if row else 0
    conn.close()
    assert count == 2


async def test_duckdb_sink_upsert_semantics(tmp_path: Path) -> None:
    """Same idempotency_key written twice should not duplicate."""
    sink = DuckDbSink(tmp_path / "test.duckdb", batch_size=10)
    await sink.write(_make_event("dup-key"))
    await sink.write(_make_event("dup-key"))
    await sink.close()
    import duckdb as _duckdb

    conn = _duckdb.connect(str(tmp_path / "test.duckdb"))
    row = conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()
    count = row[0] if row else 0
    conn.close()
    assert count == 1


async def test_duckdb_sink_batch_flush(tmp_path: Path) -> None:
    sink = DuckDbSink(tmp_path / "test.duckdb", batch_size=3)
    for i in range(5):
        await sink.write(_make_event(f"k{i}"))
    await sink.close()
    import duckdb as _duckdb

    conn = _duckdb.connect(str(tmp_path / "test.duckdb"))
    row = conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()
    count = row[0] if row else 0
    conn.close()
    assert count == 5
