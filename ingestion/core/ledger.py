from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    from ingestion.domain.events import RawEvent


class SQLiteEventLedger:
    """Idempotency ledger backed by SQLite in WAL mode.

    Hot-path performance: ~0.5ms per mark_seen on NVMe.
    """

    def __init__(self, path: Path) -> None:
        self._path = path
        self._conn: sqlite3.Connection | None = None

    async def initialize(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self._path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS event_ledger (
                idempotency_key TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                dataset TEXT NOT NULL,
                symbol TEXT NOT NULL,
                kind TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                payload_size INTEGER NOT NULL,
                occurred_at TEXT NOT NULL,
                committed_at TEXT NOT NULL,
                sink_acks_json TEXT NOT NULL
            )
        """)
        self._conn.commit()

    async def is_seen(self, idempotency_key: str) -> bool:
        assert self._conn is not None
        row = self._conn.execute(
            "SELECT 1 FROM event_ledger WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
        return row is not None

    async def mark_seen(self, event: RawEvent, sink_names: list[str]) -> None:
        assert self._conn is not None
        now = datetime.now(UTC).isoformat()
        self._conn.execute(
            """INSERT OR IGNORE INTO event_ledger
               (idempotency_key, source, dataset, symbol, kind,
                payload_sha256, payload_size, occurred_at, committed_at, sink_acks_json)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                event.idempotency_key,
                event.source,
                event.dataset,
                event.symbol,
                event.kind.value,
                event.payload_sha256,
                len(event.payload),
                event.occurred_at.isoformat(),
                now,
                json.dumps(sink_names),
            ),
        )
        self._conn.commit()

    async def count(self) -> int:
        assert self._conn is not None
        row = self._conn.execute("SELECT COUNT(*) FROM event_ledger").fetchone()
        return int(row[0]) if row else 0

    async def close(self) -> None:
        if self._conn:
            self._conn.close()
            self._conn = None
