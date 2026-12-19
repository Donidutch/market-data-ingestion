from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from ingestion.connectors.file import FileConnector
from ingestion.domain.events import EventKind

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture
def csv_file(tmp_path: Path) -> Path:
    path = tmp_path / "bars.csv"
    path.write_text(
        "timestamp,open,high,low,close,volume\n"
        "2025-01-01T09:30:00+00:00,150.25,151.00,149.50,150.75,100000\n"
        "2025-01-01T09:31:00+00:00,150.75,152.00,150.50,151.50,80000\n"
        "2025-01-01T09:32:00+00:00,151.50,153.00,151.00,152.00,90000\n"
    )
    return path


async def test_csv_connector_yields_all_rows(csv_file: Path) -> None:
    conn = FileConnector(fmt="csv", name="test-csv", path=csv_file, symbol="AAPL")
    await conn.connect()
    events = [ev async for ev in conn.stream()]
    await conn.disconnect()
    assert len(events) == 3


async def test_csv_connector_event_fields(csv_file: Path) -> None:
    conn = FileConnector(fmt="csv", name="test-csv", path=csv_file, symbol="AAPL")
    await conn.connect()
    events = [ev async for ev in conn.stream()]

    ev = events[0]
    assert ev.symbol == "AAPL"
    assert ev.kind == EventKind.BAR
    assert ev.source == "local"
    assert ev.dataset == "bars"
    assert ev.occurred_at.year == 2025


async def test_csv_connector_idempotency_key_deterministic(csv_file: Path) -> None:
    conn1 = FileConnector(fmt="csv", name="test-csv", path=csv_file, symbol="AAPL")
    await conn1.connect()
    events1 = [ev async for ev in conn1.stream()]

    conn2 = FileConnector(fmt="csv", name="test-csv", path=csv_file, symbol="AAPL")
    await conn2.connect()
    events2 = [ev async for ev in conn2.stream()]

    assert [e.idempotency_key for e in events1] == [e.idempotency_key for e in events2]


async def test_csv_connector_idempotency_key_is_64_chars(csv_file: Path) -> None:
    conn = FileConnector(fmt="csv", name="test-csv", path=csv_file, symbol="AAPL")
    await conn.connect()
    events = [ev async for ev in conn.stream()]
    assert all(len(ev.idempotency_key) == 64 for ev in events)


async def test_csv_connector_file_not_found(tmp_path: Path) -> None:
    conn = FileConnector(fmt="csv", name="test-csv", path=tmp_path / "missing.csv", symbol="AAPL")
    with pytest.raises(FileNotFoundError):
        await conn.connect()


async def test_csv_connector_missing_columns_raises(tmp_path: Path) -> None:
    bad = tmp_path / "bad.csv"
    bad.write_text("timestamp,open\n2025-01-01T00:00:00+00:00,100\n")
    conn = FileConnector(fmt="csv", name="test-csv", path=bad, symbol="AAPL")
    await conn.connect()
    with pytest.raises(ValueError, match="missing columns"):
        async for _ in conn.stream():
            pass


async def test_csv_connector_skips_malformed_rows(tmp_path: Path) -> None:
    path = tmp_path / "mixed.csv"
    path.write_text(
        "timestamp,open,high,low,close,volume\n"
        "2025-01-01T09:30:00+00:00,150.25,151.00,149.50,150.75,100000\n"
        "bad-date,NOT_A_NUM,151.00,149.50,150.75,100000\n"
        "2025-01-01T09:31:00+00:00,150.75,152.00,150.50,151.50,80000\n"
    )
    conn = FileConnector(fmt="csv", name="test-csv", path=path, symbol="AAPL")
    await conn.connect()
    events = [ev async for ev in conn.stream()]
    # Malformed rows are skipped; valid rows still come through
    assert len(events) == 2


async def test_csv_connector_symbol_from_column(tmp_path: Path) -> None:
    path = tmp_path / "multi.csv"
    path.write_text(
        "timestamp,symbol,open,high,low,close,volume\n"
        "2025-01-01T09:30:00+00:00,MSFT,300.00,301.00,299.00,300.50,50000\n"
    )
    conn = FileConnector(fmt="csv", name="test-csv", path=path)
    await conn.connect()
    events = [ev async for ev in conn.stream()]
    assert events[0].symbol == "MSFT"
