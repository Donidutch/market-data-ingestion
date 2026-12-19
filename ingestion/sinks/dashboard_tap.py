"""Dashboard tap sink — bounded ring buffer + live subscriber queues.

Joins the normal sink fan-out so the dashboard can show ingested events
without touching storage. write() NEVER blocks ingestion: it appends to a
bounded ring and put_nowait()s to each subscriber, dropping the oldest item
on a full subscriber queue.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections import deque
from typing import TYPE_CHECKING

from ingestion.sinks.base import SinkBase

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent


class DashboardTapSink(SinkBase):
    def __init__(
        self, *, ring_size: int = 500, sub_maxsize: int = 1000, max_subscribers: int = 16
    ) -> None:
        self._ring: deque[tuple[int, RawEvent]] = deque(maxlen=ring_size)
        self._subs: set[asyncio.Queue[tuple[int, RawEvent]]] = set()
        self._sub_maxsize = sub_maxsize
        self._max_subscribers = max_subscribers
        self._seq = 0

    @property
    def name(self) -> str:
        return "dashboard_tap"

    async def write(self, event: RawEvent) -> None:
        self._seq += 1
        item = (self._seq, event)
        self._ring.append(item)
        for q in self._subs:
            try:
                q.put_nowait(item)
            except asyncio.QueueFull:
                with contextlib.suppress(asyncio.QueueEmpty):
                    q.get_nowait()
                with contextlib.suppress(asyncio.QueueFull):
                    q.put_nowait(item)

    def subscribe(self) -> asyncio.Queue[tuple[int, RawEvent]]:
        q: asyncio.Queue[tuple[int, RawEvent]] = asyncio.Queue(maxsize=self._sub_maxsize)
        if len(self._subs) < self._max_subscribers:
            self._subs.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[tuple[int, RawEvent]]) -> None:
        self._subs.discard(q)

    def recent(self, n: int = 200) -> list[tuple[int, RawEvent]]:
        if n <= 0:
            return []
        return list(self._ring)[-n:]

    def health(self) -> dict[str, object]:
        return {
            "name": self.name,
            "ok": True,
            "detail": f"{len(self._subs)} subs · ring {len(self._ring)}",
        }

    async def close(self) -> None:
        self._subs.clear()
