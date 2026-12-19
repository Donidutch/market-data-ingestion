from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from ingestion.sinks.base import SinkBase

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent


class InMemoryStreamSink(SinkBase):
    """In-memory asyncio.Queue sink for bridge adapter."""

    def __init__(self, maxsize: int = 10_000) -> None:
        self._queue: asyncio.Queue[RawEvent] = asyncio.Queue(maxsize=maxsize)

    @property
    def name(self) -> str:
        return "stream"

    async def write(self, event: RawEvent) -> None:
        await self._queue.put(event)

    async def get(self) -> RawEvent:
        return await self._queue.get()

    def qsize(self) -> int:
        return self._queue.qsize()

    def health(self) -> dict[str, object]:
        return {"name": self.name, "ok": True, "detail": f"q:{self.qsize()}"}

    async def close(self) -> None:
        pass
