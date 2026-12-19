from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pathlib import Path


class SQLiteCheckpointStore:
    """Persists connector cursor state for resume-on-restart."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._conn: sqlite3.Connection | None = None

    async def initialize(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self._path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS checkpoints (
                source TEXT NOT NULL,
                connector_name TEXT NOT NULL,
                state_json TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (source, connector_name)
            )
        """)
        self._conn.commit()

    async def save(self, source: str, connector_name: str, state: dict[str, Any]) -> None:
        assert self._conn is not None
        now = datetime.now(UTC).isoformat()
        self._conn.execute(
            """INSERT OR REPLACE INTO checkpoints
               (source, connector_name, state_json, updated_at)
               VALUES (?, ?, ?, ?)""",
            (source, connector_name, json.dumps(state), now),
        )
        self._conn.commit()

    async def load(self, source: str, connector_name: str) -> dict[str, Any] | None:
        assert self._conn is not None
        row = self._conn.execute(
            "SELECT state_json FROM checkpoints WHERE source = ? AND connector_name = ?",
            (source, connector_name),
        ).fetchone()
        if row is None:
            return None
        return json.loads(row[0])  # type: ignore[no-any-return]

    async def close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None
