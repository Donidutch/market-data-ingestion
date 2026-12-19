"""StockTwits trending + message sentiment connector.

Polls the StockTwits public API for trending symbols and per-ticker
message streams. Emits SENTIMENT events.

Free API — no auth required for public endpoints. Rate limit: 200 req/hr.

Register with type key: ``stocktwits_rest``
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import aiohttp

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

_TRENDING_URL = "https://api.stocktwits.com/api/2/trending/symbols.json"
_STREAM_URL = "https://api.stocktwits.com/api/2/streams/symbol/{symbol}.json"


class StockTwitsRestFeed(RestConnector):
    """Polls StockTwits for trending tickers and message sentiment.

    Parameters
    ----------
    config:
        Standard connector config. ``config.symbols`` determines which
        tickers to poll for messages. If empty, fetches trending only.
        ``config.poll_interval_s`` defaults to 900 s.
    include_trending:
        Fetch trending symbols in addition to per-ticker streams.
    max_messages:
        Max messages per ticker to aggregate sentiment from.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        include_trending: bool = True,
        max_messages: int = 30,
    ) -> None:
        super().__init__(config)
        self._include_trending = include_trending
        self._max_messages = max_messages
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(
            headers={
                "User-Agent": "ingestion-service/0.1",
                "Accept": "application/json",
            }
        )

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._session:
            return []

        results: list[dict[str, Any]] = []

        if self._include_trending:
            trending = await self._fetch_trending()
            results.extend(trending)

        for symbol in self.config.symbols or []:
            sentiment = await self._fetch_symbol_sentiment(symbol)
            if sentiment:
                results.append(sentiment)

        return results

    async def _fetch_trending(self) -> list[dict[str, Any]]:
        if not self._session:
            return []
        try:
            async with self._session.get(
                _TRENDING_URL,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status != 200:
                    logger.warning("StockTwits trending HTTP %d", resp.status)
                    return []
                data = await resp.json(content_type=None)
                symbols = data.get("symbols", [])
                return [
                    {
                        "symbol": s.get("symbol", ""),
                        "title": s.get("title", ""),
                        "watchlist_count": s.get("watchlist_count", 0),
                        "trending_score": s.get("trending_score", 0),
                        "_type": "trending",
                    }
                    for s in symbols
                    if s.get("symbol")
                ]
        except Exception:
            logger.warning("StockTwits trending fetch failed", exc_info=True)
            return []

    async def _fetch_symbol_sentiment(self, symbol: str) -> dict[str, Any] | None:
        if not self._session:
            return None
        url = _STREAM_URL.format(symbol=symbol.upper())
        try:
            async with self._session.get(
                url,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status != 200:
                    logger.warning("StockTwits stream HTTP %d for %s", resp.status, symbol)
                    return None
                data = await resp.json(content_type=None)
                messages = data.get("messages", [])[: self._max_messages]
        except Exception:
            logger.warning("StockTwits stream fetch failed for %s", symbol, exc_info=True)
            return None

        if not messages:
            return None

        bullish = 0
        bearish = 0
        for msg in messages:
            sentiment = msg.get("entities", {}).get("sentiment", {})
            label = sentiment.get("basic") if isinstance(sentiment, dict) else None
            if label == "Bullish":
                bullish += 1
            elif label == "Bearish":
                bearish += 1

        total = bullish + bearish
        sentiment_score = (bullish - bearish) / total if total > 0 else 0.0

        return {
            "symbol": symbol.upper(),
            "message_count": len(messages),
            "bullish": bullish,
            "bearish": bearish,
            "sentiment_score": round(sentiment_score, 3),
            "_type": "sentiment",
        }

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol = str(raw.get("symbol", ""))
        event_type = raw.pop("_type", "sentiment")
        now = datetime.now(UTC)

        if event_type == "trending":
            payload = json.dumps(
                {
                    "symbol": symbol,
                    "title": raw.get("title", ""),
                    "watchlist_count": raw.get("watchlist_count", 0),
                    "trending_score": raw.get("trending_score", 0),
                    "source": "stocktwits",
                    "as_of": now.isoformat(),
                },
                default=str,
            ).encode()
        else:
            payload = json.dumps(
                {
                    "symbol": symbol,
                    "message_count": raw.get("message_count", 0),
                    "bullish": raw.get("bullish", 0),
                    "bearish": raw.get("bearish", 0),
                    "sentiment_score": raw.get("sentiment_score", 0.0),
                    "source": "stocktwits",
                    "as_of": now.isoformat(),
                },
                default=str,
            ).encode()

        sha = sha256_bytes(payload)
        dataset = "trending" if event_type == "trending" else "sentiment"
        key = compute_key(
            source="stocktwits",
            dataset=dataset,
            symbol=symbol,
            occurred_at=now,
            payload_sha256=sha,
        )
        return RawEvent(
            idempotency_key=key,
            source="stocktwits",
            dataset=dataset,
            symbol=symbol,
            kind=EventKind.SENTIMENT,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
        )
