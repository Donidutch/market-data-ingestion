from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from ingestion.sinks.base import SinkBase

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent

logger = logging.getLogger(__name__)


class PostgresSink(SinkBase):
    """Async Postgres sink with batched upsert."""

    def __init__(self, *, pool: Any, batch_size: int = 100) -> None:
        self._pool = pool
        self._batch_size = batch_size
        self._buffer: list[RawEvent] = []
        self._pending_count = 0

    @property
    def name(self) -> str:
        return "postgres"

    async def write(self, event: RawEvent) -> None:
        self._buffer.append(event)
        self._pending_count += 1
        if self._pending_count >= self._batch_size:
            await self._flush()

    async def _flush(self) -> None:
        if not self._buffer:
            return
        batch = self._buffer[:]
        self._buffer.clear()
        self._pending_count = 0
        async with self._pool.acquire() as conn:
            await conn.executemany(
                """INSERT INTO raw_events
                   (idempotency_key, source, dataset, symbol, kind,
                    payload, payload_sha256, occurred_at, received_at, ingested_at)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                   ON CONFLICT (idempotency_key) DO NOTHING""",
                [
                    (
                        ev.idempotency_key,
                        ev.source,
                        ev.dataset,
                        ev.symbol,
                        ev.kind.value,
                        ev.payload.decode("utf-8", errors="replace"),
                        ev.payload_sha256,
                        ev.occurred_at,
                        ev.received_at,
                        datetime.now(UTC),
                    )
                    for ev in batch
                ],
            )
        logger.debug("Flushed %d events to Postgres", len(batch))

    async def close(self) -> None:
        await self._flush()
