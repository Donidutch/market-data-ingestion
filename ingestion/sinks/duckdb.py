from __future__ import annotations

import asyncio
import base64
import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ingestion.sinks.base import SinkBase

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent

logger = logging.getLogger(__name__)

try:
    import duckdb as _duckdb

    _DUCKDB_AVAILABLE = True
except ImportError:
    _duckdb = None  # type: ignore[assignment]
    _DUCKDB_AVAILABLE = False


class DuckDbSink(SinkBase):
    """Batched analytical sink backed by DuckDB.

    Appends raw events into a DuckDB ``raw_events`` table with upsert semantics
    (idempotency_key as primary key). Flushes on ``batch_size`` accumulation
    or on ``close()``.

    Opens a fresh connection per flush/query and closes it immediately after,
    rather than holding one open for the sink's lifetime. DuckDB's file lock
    is exclusive across OS processes — holding a connection open continuously
    would starve any external reader (e.g. the research gateway) of access to
    this same file for as long as the ingestion service is running.

    Requires the ``duckdb`` optional dependency: ``pip install ".[duckdb]"``.
    """

    def __init__(
        self,
        db_path: Path | str,
        *,
        batch_size: int = 200,
        flush_interval_s: float = 5.0,
    ) -> None:
        if not _DUCKDB_AVAILABLE:
            raise ImportError(
                "duckdb package is required for DuckDbSink. "
                'Install it with: pip install "ingestion-service[duckdb]"'
            )
        self._db_path = Path(db_path)
        self._batch_size = batch_size
        self._flush_interval_s = flush_interval_s
        self._buffer: list[dict[str, Any]] = []
        self._lock = asyncio.Lock()
        self._flush_task: asyncio.Task[None] | None = None
        self._written: int = 0

    @property
    def name(self) -> str:
        return "duckdb"

    async def write(self, event: RawEvent) -> None:
        if self._flush_task is None or self._flush_task.done():
            self._flush_task = asyncio.create_task(self._periodic_flush())
        async with self._lock:
            self._buffer.append(
                {
                    "idempotency_key": event.idempotency_key,
                    "source": event.source,
                    "dataset": event.dataset,
                    "symbol": event.symbol,
                    "kind": event.kind.value,
                    "occurred_at": event.occurred_at.isoformat(),
                    "received_at": event.received_at.isoformat(),
                    "payload_b64": base64.b64encode(event.payload).decode(),
                    "payload_sha256": event.payload_sha256,
                    "vendor_event_id": event.vendor_event_id,
                    "source_offset": event.source_offset,
                }
            )
            if len(self._buffer) >= self._batch_size:
                await self._flush()

    async def _periodic_flush(self) -> None:
        """Background task: flush the buffer every flush_interval_s."""
        while True:
            await asyncio.sleep(self._flush_interval_s)
            async with self._lock:
                if self._buffer:
                    await self._flush()

    def _create_table(self, conn: Any) -> None:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS raw_events (
                idempotency_key TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                dataset TEXT NOT NULL,
                symbol TEXT NOT NULL,
                kind TEXT NOT NULL,
                occurred_at TIMESTAMPTZ NOT NULL,
                received_at TIMESTAMPTZ NOT NULL,
                payload_b64 TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                vendor_event_id TEXT,
                source_offset BIGINT
            )
            """)

    def health(self) -> dict[str, object]:
        def _fmt_rows(n: int) -> str:
            if n >= 1_000_000:
                return f"{n / 1_000_000:.1f}M rows"
            if n >= 1_000:
                return f"{n / 1_000:.1f}k rows"
            return f"{n} rows"

        def _fmt_size(path: Path) -> str:
            try:
                b = float(path.stat().st_size)
            except OSError:
                return ""
            for unit in ("B", "KB", "MB", "GB"):
                if b < 1024:
                    return f"{b:.0f}{unit}"
                b /= 1024
            return f"{b:.1f}TB"

        buf = len(self._buffer)
        size = _fmt_size(self._db_path)
        detail = (
            _fmt_rows(self._written)
            + (f" · {size}" if size else "")
            + (f" · buf:{buf}" if buf else "")
        )
        return {"name": self.name, "ok": True, "detail": detail}

    async def close(self) -> None:
        if self._flush_task is not None and not self._flush_task.done():
            self._flush_task.cancel()
        async with self._lock:
            if self._buffer:
                await self._flush()

    async def _flush(self) -> None:
        """Caller must hold self._lock."""
        if not self._buffer:
            return
        rows = list(self._buffer)
        self._buffer.clear()
        await asyncio.to_thread(self._write_rows, rows)
        self._written += len(rows)
        logger.debug("DuckDbSink: flushed %d rows", len(rows))

    def _write_rows(self, rows: list[dict[str, Any]]) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        assert _duckdb is not None
        conn = _duckdb.connect(str(self._db_path))
        try:
            self._create_table(conn)
            conn.executemany(
                """
                INSERT OR REPLACE INTO raw_events (
                    idempotency_key, source, dataset, symbol, kind,
                    occurred_at, received_at, payload_b64, payload_sha256,
                    vendor_event_id, source_offset
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        r["idempotency_key"],
                        r["source"],
                        r["dataset"],
                        r["symbol"],
                        r["kind"],
                        r["occurred_at"],
                        r["received_at"],
                        r["payload_b64"],
                        r["payload_sha256"],
                        r["vendor_event_id"],
                        r["source_offset"],
                    )
                    for r in rows
                ],
            )
        finally:
            conn.close()

    async def query(self, sql: str, limit: int = 1000) -> list[dict[str, Any]]:
        """Run a read-only SQL query against a fresh DuckDB connection.

        Only SELECT statements are permitted. Results are capped at *limit* rows.
        """
        stripped = sql.strip()
        if not stripped.upper().startswith("SELECT"):
            raise ValueError("Only SELECT statements are allowed")
        capped = f"SELECT * FROM ({stripped}) __q LIMIT {limit}"
        async with self._lock:
            return await asyncio.to_thread(self._run_query, capped)

    def _run_query(self, sql: str) -> list[dict[str, Any]]:
        assert _duckdb is not None
        conn = _duckdb.connect(str(self._db_path))
        try:
            result = conn.execute(sql)
            cols = [d[0] for d in result.description]
            return [dict(zip(cols, row, strict=False)) for row in result.fetchall()]
        finally:
            conn.close()
