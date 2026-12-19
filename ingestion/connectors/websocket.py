from __future__ import annotations

import abc
import asyncio
import contextlib
import logging
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import aiohttp

from ingestion.connectors.base import BaseConnector, ConnectorConfig, ConnectorStatus

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from ingestion.domain.events import RawEvent

logger = logging.getLogger(__name__)

_DEFAULT_RECONNECT_DELAY_S: float = 2.0
_MAX_RECONNECT_DELAY_S: float = 60.0
_KEEPALIVE_INTERVAL_S: float = 30.0


# ---------------------------------------------------------------------------
# Sequence tracking (gap detection per symbol)
# ---------------------------------------------------------------------------


@dataclass
class _SymbolState:
    last_seq: int | None = None
    last_seen_at: datetime = field(default_factory=lambda: datetime.now(UTC))


class SequenceTracker:
    """Per-symbol sequence gap detector.

    Tracks the last-seen sequence number per (source, symbol) pair.
    Gaps of <= buffer_s wall-clock seconds are buffered, not raised.
    """

    def __init__(self, buffer_s: float = 5.0) -> None:
        self._buffer_s = buffer_s
        self._state: dict[tuple[str, str], _SymbolState] = {}
        self._lock = threading.Lock()

    def observe(self, source: str, symbol: str, seq: int) -> list[tuple[int, int]]:
        """Record a sequence number. Returns list of (expected, got) gap tuples."""
        key = (source, symbol)
        now = datetime.now(UTC)
        with self._lock:
            state = self._state.get(key)
            if state is None:
                self._state[key] = _SymbolState(last_seq=seq, last_seen_at=now)
                return []

            gaps: list[tuple[int, int]] = []
            if state.last_seq is not None and seq != state.last_seq + 1:
                wall_gap = (now - state.last_seen_at).total_seconds()
                if wall_gap > self._buffer_s:
                    gaps.append((state.last_seq + 1, seq))

            state.last_seq = seq
            state.last_seen_at = now
            return gaps

    def reset(self, source: str, symbol: str) -> None:
        with self._lock:
            self._state.pop((source, symbol), None)

    def reset_all(self) -> None:
        with self._lock:
            self._state.clear()


# ---------------------------------------------------------------------------
# WebSocket connector
# ---------------------------------------------------------------------------


class WebSocketConnector(BaseConnector):
    """Base WebSocket connector with keepalive, exponential-backoff reconnect,
    and optional SequenceTracker for gap detection.

    Subclasses implement:
      - ``ws_url`` — property returning the URL to connect to
      - ``build_subscribe_message()`` — subscription message (or None)
      - ``parse_message(msg)`` — dict/str → RawEvent | None
      - Optionally: ``extract_sequence(event, msg)`` → int | None for seq tracking
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        reconnect_delay_s: float = _DEFAULT_RECONNECT_DELAY_S,
        sequence_buffer_s: float = 5.0,
    ) -> None:
        super().__init__(config)
        self._reconnect_delay_s = reconnect_delay_s
        self._session: aiohttp.ClientSession | None = None
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._sequence_tracker = SequenceTracker(buffer_s=sequence_buffer_s)
        self._event_queue: asyncio.Queue[RawEvent] = asyncio.Queue(maxsize=1000)
        self._keepalive_task: asyncio.Task[None] | None = None

    @property
    @abc.abstractmethod
    def ws_url(self) -> str: ...

    @abc.abstractmethod
    def build_subscribe_message(self) -> dict[str, Any] | None: ...

    def build_auth_message(self) -> dict[str, Any] | None:
        return None

    @abc.abstractmethod
    def parse_message(self, msg: dict[str, Any] | str) -> RawEvent | None: ...

    def extract_sequence(self, event: RawEvent, msg: dict[str, Any] | str) -> int | None:
        return None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession()

    async def on_disconnect(self) -> None:
        if self._keepalive_task is not None and not self._keepalive_task.done():
            self._keepalive_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._keepalive_task
        if self._ws is not None and not self._ws.closed:
            await self._ws.close()
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._ws = None
        self._session = None
        self._sequence_tracker.reset_all()

    async def _produce(self) -> AsyncGenerator[RawEvent, None]:
        delay = self._reconnect_delay_s
        while True:
            try:
                await self._connect_and_subscribe()
                delay = self._reconnect_delay_s
                async for event in self._receive_loop():
                    yield event
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.health.errors_total += 1
                self.health.restarts += 1
                logger.warning(
                    "WebSocket %s disconnected (%s), reconnecting in %.1fs",
                    self.name,
                    exc,
                    delay,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, _MAX_RECONNECT_DELAY_S)
                self._sequence_tracker.reset_all()

    async def _connect_and_subscribe(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        self._ws = await self._session.ws_connect(
            self.ws_url,
            heartbeat=_KEEPALIVE_INTERVAL_S,
        )
        self.health.status = ConnectorStatus.RUNNING
        subscribe_msg = self.build_subscribe_message()
        auth_msg = self.build_auth_message()
        if auth_msg is not None:
            await self._ws.send_json(auth_msg)
        if subscribe_msg is not None:
            await self._ws.send_json(subscribe_msg)
        logger.info("WebSocket %s connected to %s", self.name, self.ws_url)

    async def _receive_loop(self) -> AsyncGenerator[RawEvent, None]:
        assert self._ws is not None
        async for ws_msg in self._ws:
            if ws_msg.type == aiohttp.WSMsgType.TEXT:
                try:
                    try:
                        data: dict[str, Any] | str = ws_msg.json()
                    except Exception:
                        data = ws_msg.data  # plain string (e.g. base64 from Yahoo)
                    event = self.parse_message(data)
                    if event is not None:
                        seq = self.extract_sequence(event, data)
                        if seq is not None:
                            gaps = self._sequence_tracker.observe(event.source, event.symbol, seq)
                            for expected, got in gaps:
                                logger.warning(
                                    "Sequence gap on %s/%s: expected %d, got %d",
                                    event.source,
                                    event.symbol,
                                    expected,
                                    got,
                                )
                        yield event
                except Exception:
                    logger.exception("Error parsing WebSocket message from %s", self.name)
            elif ws_msg.type == aiohttp.WSMsgType.BINARY:
                try:
                    import json

                    data = json.loads(ws_msg.data)
                    event = self.parse_message(data)
                    if event is not None:
                        yield event
                except Exception:
                    logger.exception("Error parsing binary WebSocket message from %s", self.name)
            elif ws_msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                logger.warning("WebSocket %s closed/error: %s", self.name, ws_msg)
                break
