from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from ingestion.core.checkpoints import SQLiteCheckpointStore

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture
async def store(tmp_path: Path) -> SQLiteCheckpointStore:
    s = SQLiteCheckpointStore(tmp_path / "checkpoints.db")
    await s.initialize()
    return s


async def test_load_missing_returns_none(store: SQLiteCheckpointStore) -> None:
    assert await store.load("alpaca", "bars-ws") is None


async def test_save_then_load(store: SQLiteCheckpointStore) -> None:
    await store.save("alpaca", "bars-ws", {"last_ts": "2025-01-01T00:00:00Z", "offset": 42})
    loaded = await store.load("alpaca", "bars-ws")
    assert loaded == {"last_ts": "2025-01-01T00:00:00Z", "offset": 42}


async def test_save_overwrites(store: SQLiteCheckpointStore) -> None:
    await store.save("alpaca", "bars-ws", {"offset": 1})
    await store.save("alpaca", "bars-ws", {"offset": 2})
    assert await store.load("alpaca", "bars-ws") == {"offset": 2}


async def test_different_connectors_independent(store: SQLiteCheckpointStore) -> None:
    await store.save("alpaca", "bars-ws", {"a": 1})
    await store.save("alpaca", "news-ws", {"b": 2})
    assert await store.load("alpaca", "bars-ws") == {"a": 1}
    assert await store.load("alpaca", "news-ws") == {"b": 2}
