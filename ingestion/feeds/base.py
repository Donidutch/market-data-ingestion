"""
Abstract base for all data feeds (WS and REST).
Every feed implements start(), stop(), and emits events via on_event callback.
"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import Any

from ingestion.core.logging import get_logger
from ingestion.domain.events import Event

log = get_logger(__name__)

EventCallback = Callable[[Event], Awaitable[None]]


class BaseFeed(ABC):
    """Base class for all data ingestion feeds."""

    def __init__(self, name: str, enabled: bool = True):
        self.name = name
        self.enabled = enabled
        self._running = False
        self._on_event: EventCallback | None = None

    @property
    def on_event(self) -> EventCallback | None:
        return self._on_event

    @on_event.setter
    def on_event(self, cb: EventCallback) -> None:
        self._on_event = cb

    async def emit(self, event: Event) -> None:
        if self._on_event:
            await self._on_event(event)

    async def start(self) -> None:
        if not self.enabled:
            log.info("feed_disabled", feed=self.name)
            return
        self._running = True
        log.info("feed_starting", feed=self.name)
        try:
            await self._run()
        except asyncio.CancelledError:
            log.info("feed_cancelled", feed=self.name)
        except Exception:
            log.exception("feed_error", feed=self.name)
        finally:
            self._running = False

    async def stop(self) -> None:
        self._running = False
        await self._cleanup()
        log.info("feed_stopped", feed=self.name)

    @abstractmethod
    async def _run(self) -> None:
        """Main loop — override in subclasses."""
        ...

    async def _cleanup(self) -> None:
        """Optional cleanup hook."""
        return None


class BaseWSFeed(BaseFeed):
    """Base for WebSocket feeds with reconnection logic."""

    def __init__(
        self,
        name: str,
        url: str,
        max_retries: int = 10,
        backoff_base: float = 1.0,
        enabled: bool = True,
    ):
        super().__init__(name, enabled)
        self.url = url
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self._ws: Any = None

    async def _run(self) -> None:
        import websockets

        retries = 0
        while self._running and retries < self.max_retries:
            try:
                async with websockets.connect(self.url) as ws:
                    self._ws = ws
                    retries = 0
                    log.info("ws_connected", feed=self.name, url=self.url)
                    await self._on_connect(ws)
                    async for msg in ws:
                        if not self._running:
                            break
                        await self._on_message(msg)
            except websockets.ConnectionClosed as e:
                log.warning("ws_disconnected", feed=self.name, code=e.code)
            except Exception:
                log.exception("ws_error", feed=self.name)

            retries += 1
            delay = self.backoff_base * (2 ** min(retries, 6))
            log.info("ws_reconnecting", feed=self.name, delay=delay, attempt=retries)
            await asyncio.sleep(delay)

        if retries >= self.max_retries:
            log.error("ws_max_retries", feed=self.name)

    @abstractmethod
    async def _on_connect(self, ws: Any) -> None:
        """Send auth/subscribe messages after connect."""
        ...

    @abstractmethod
    async def _on_message(self, msg: str | bytes) -> None:
        """Parse incoming message and emit events."""
        ...

    async def _cleanup(self) -> None:
        if self._ws:
            await self._ws.close()


class BaseRESTFeed(BaseFeed):
    """Base for REST polling feeds."""

    def __init__(
        self,
        name: str,
        poll_interval: float = 60.0,
        enabled: bool = True,
    ):
        super().__init__(name, enabled)
        self.poll_interval = poll_interval

    async def _run(self) -> None:
        while self._running:
            try:
                await self._poll()
            except Exception:
                log.exception("rest_poll_error", feed=self.name)
            await asyncio.sleep(self.poll_interval)

    @abstractmethod
    async def _poll(self) -> None:
        """Execute one poll cycle — fetch data and emit events."""
        ...
