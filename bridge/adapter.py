from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, Protocol

from bridge.translator import (
    translate_app_ranking,
    translate_bar,
    translate_congress_trade,
    translate_earnings,
    translate_filing,
    translate_job_postings,
    translate_news,
    translate_patent,
    translate_sentiment,
    translate_shipping,
    translate_transcript,
)
from ingestion.domain.events import BarEvent, EventKind

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from ingestion.sinks.stream import InMemoryStreamSink


class BaseFeed(Protocol):
    """Minimal TradingLib BaseFeed protocol."""

    @property
    def name(self) -> str: ...
    async def start(self) -> None: ...
    async def stop(self) -> None: ...
    async def stream(self) -> AsyncIterator[object]: ...


logger = logging.getLogger(__name__)

_TRANSLATORS: dict[EventKind, Any] = {
    EventKind.BAR: translate_bar,
    EventKind.NEWS: translate_news,
    EventKind.EARNINGS: translate_earnings,
    EventKind.TRANSCRIPT: translate_transcript,
    EventKind.FILING: translate_filing,
    EventKind.SENTIMENT: translate_sentiment,
    EventKind.CONGRESS_TRADE: translate_congress_trade,
    EventKind.PATENT: translate_patent,
    EventKind.JOB_POSTINGS: translate_job_postings,
    EventKind.APP_RANKING: translate_app_ranking,
    EventKind.SHIPPING: translate_shipping,
}


class IngestBaseFeed:
    """Bridge adapter: reads from InMemoryStreamSink, yields typed events."""

    def __init__(
        self,
        *,
        name: str,
        stream_sink: InMemoryStreamSink,
        kinds: frozenset[EventKind] | None = None,
    ) -> None:
        self._name = name
        self._sink = stream_sink
        self._kinds = kinds or frozenset(EventKind)
        self._running = False

    @property
    def name(self) -> str:
        return self._name

    async def start(self) -> None:
        self._running = True

    async def stop(self) -> None:
        self._running = False

    async def stream(self) -> AsyncIterator[BarEvent | dict[str, Any]]:
        self._running = True
        try:
            while self._running:
                event = await self._sink.get()
                if event.kind not in self._kinds:
                    continue
                translator = _TRANSLATORS.get(event.kind)
                if translator is None:
                    logger.warning("No translator for event kind: %s", event.kind)
                    continue
                yield translator(event)
        except Exception:
            logger.exception("Bridge adapter error")
            raise
