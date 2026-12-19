from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest

from ingestion.connectors.file import FileConnector

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture
def jsonl_file(tmp_path: Path) -> Path:
    path = tmp_path / "test.jsonl"
    events = [
        {
            "source": "alpaca",
            "dataset": "bars",
            "symbol": "AAPL",
            "kind": "bar",
            "occurred_at": "2025-01-01T00:00:00+00:00",
            "payload": {
                "o": "150.25",
                "h": "151.00",
                "l": "149.50",
                "c": "150.75",
                "v": "1000",
            },
        },
        {
            "source": "alpaca",
            "dataset": "bars",
            "symbol": "MSFT",
            "kind": "bar",
            "occurred_at": "2025-01-01T00:01:00+00:00",
            "payload": {
                "o": "300.00",
                "h": "301.00",
                "l": "299.00",
                "c": "300.50",
                "v": "500",
            },
        },
    ]
    with path.open("w") as f:
        for ev in events:
            f.write(json.dumps(ev) + "\n")
    return path


async def test_jsonl_connector_streams_all_events(jsonl_file: Path) -> None:
    conn = FileConnector(fmt="jsonl", name="test-jsonl", path=jsonl_file)
    await conn.connect()
    events = [ev async for ev in conn.stream()]
    await conn.disconnect()
    assert len(events) == 2
    assert events[0].symbol == "AAPL"
    assert events[1].symbol == "MSFT"


async def test_jsonl_connector_computes_idempotency_key(jsonl_file: Path) -> None:
    conn = FileConnector(fmt="jsonl", name="test-jsonl", path=jsonl_file)
    await conn.connect()
    events = [ev async for ev in conn.stream()]
    assert all(len(ev.idempotency_key) == 64 for ev in events)
    conn2 = FileConnector(fmt="jsonl", name="test-jsonl", path=jsonl_file)
    await conn2.connect()
    events2 = [ev async for ev in conn2.stream()]
    assert [e.idempotency_key for e in events] == [e.idempotency_key for e in events2]
