"""
Social sentiment — monitors Reddit, StockTwits for volume
spikes and sentiment shifts around tracked symbols.
"""

from __future__ import annotations

import datetime
from typing import Any, cast

import aiohttp

from ingestion.core.logging import get_logger
from ingestion.domain.events import Event, NewsEvent
from ingestion.feeds.base import BaseRESTFeed

log = get_logger(__name__)

STOCKTWITS_URL = "https://api.stocktwits.com/api/2/streams/symbol/{symbol}.json"


class SocialSentiment(BaseRESTFeed):
    def __init__(self, cfg: dict[str, Any]) -> None:
        super().__init__(
            name="social_sentiment",
            poll_interval=cfg.get("poll_interval_s", 60),
            enabled=cfg.get("enabled", False),
        )
        self.sources: list[str] = cfg.get("sources", [])
        self.symbols: list[str] = []
        self._session: aiohttp.ClientSession | None = None
        self._seen: set[int] = set()

    async def _poll(self) -> None:
        if not self._session:
            self._session = aiohttp.ClientSession()

        if "stocktwits" in self.sources:
            await self._poll_stocktwits()

    async def _poll_stocktwits(self) -> None:
        for symbol in self.symbols[:10]:
            try:
                url = STOCKTWITS_URL.format(symbol=symbol)
                async with self._session.get(url) as resp:  # type: ignore[union-attr]
                    data = await resp.json()

                for msg in data.get("messages", []):
                    msg_id = msg.get("id", 0)
                    if msg_id in self._seen:
                        continue
                    self._seen.add(msg_id)

                    sentiment = msg.get("entities", {}).get("sentiment", {})
                    score: float | None = {"Bullish": 0.5, "Bearish": -0.5}.get(
                        sentiment.get("basic", "")
                    )
                    body = msg.get("body", "")
                    msg_id_str = str(msg_id)

                    await self.emit(
                        cast(
                            "Event",
                            NewsEvent(
                                headline=body[:200],
                                body=body,
                                source_url=f"https://stocktwits.com/message/{msg_id_str}",
                                symbols=[symbol],
                                published_at=datetime.datetime.now(datetime.UTC),
                                sentiment=score,
                            ),
                        )
                    )
            except Exception:
                log.exception("stocktwits_error", symbol=symbol)

    async def _cleanup(self) -> None:
        if self._session:
            await self._session.close()
