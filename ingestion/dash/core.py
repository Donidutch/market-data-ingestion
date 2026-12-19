"""Shared dashboard data layer: a REST+SSE client and a UI-agnostic state reducer."""

from __future__ import annotations

import json
from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import httpx

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@dataclass
class DashState:
    status: dict[str, Any] = field(default_factory=dict)
    feeds: list[dict[str, Any]] = field(default_factory=list)
    sinks: list[dict[str, Any]] = field(default_factory=list)
    events: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=500))
    _stamps: deque[float] = field(default_factory=lambda: deque(maxlen=20_000))
    ev_per_s: float = 0.0

    def on_event(self, evt: dict[str, Any], now: float, window: float = 5.0) -> None:
        self.events.append(evt)
        self._stamps.append(now)
        cutoff = now - window
        while self._stamps and self._stamps[0] < cutoff:
            self._stamps.popleft()
        self.ev_per_s = len(self._stamps) / window


class DashClient:
    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._timeout = timeout
        self._transport = transport

    async def _get(self, path: str) -> Any:
        async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport) as c:
            r = await c.get(f"{self._base}{path}")
            r.raise_for_status()
            return r.json()

    async def get_health(self) -> Any:
        return await self._get("/health")

    async def get_feeds(self) -> Any:
        return await self._get("/feeds")

    async def get_sinks(self) -> Any:
        return await self._get("/sinks")

    async def get_recent(self, n: int = 200) -> Any:
        return await self._get(f"/events/recent?n={n}")

    async def stream_events(self) -> AsyncIterator[dict[str, Any]]:
        async with httpx.AsyncClient(timeout=None, transport=self._transport).stream(
            "GET", f"{self._base}/events/stream"
        ) as resp:
            async for line in resp.aiter_lines():
                if line.startswith("data:"):
                    yield json.loads(line[5:].strip())
