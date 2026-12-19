from __future__ import annotations

import asyncio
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

_QUOTE_URL = "https://query1.finance.yahoo.com/v7/finance/quote"
_USER_AGENT = "Mozilla/5.0 (compatible; ingestion-bot/1.0)"


class YahooQuotesRestFeed(RestConnector):
    """Polls the Yahoo Finance v7 quote endpoint for a batch of symbols.

    Emits one ``RawEvent(kind=QUOTE)`` per symbol per poll cycle.
    """

    def __init__(self, config: ConnectorConfig) -> None:
        super().__init__(config)
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(headers={"User-Agent": _USER_AGENT})

    async def on_disconnect(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if self._session is None or not self.config.symbols:
            return []
        params = {"symbols": ",".join(self.config.symbols)}
        try:
            async with self._session.get(
                _QUOTE_URL, params=params, timeout=aiohttp.ClientTimeout(total=15)
            ) as resp:
                if resp.status != 200:
                    logger.debug("Yahoo quote API HTTP %d, falling back to yfinance", resp.status)
                    return await asyncio.to_thread(_yfinance_quotes, self.config.symbols)
                data: dict[str, Any] = await resp.json(content_type=None)
        except Exception:
            logger.exception("Error fetching Yahoo quotes")
            return []

        response = data.get("quoteResponse") or {}
        results: list[dict[str, Any]] = response.get("result") or []

        # For any symbol missing bid/ask in the v7 response, enrich via get_info()
        missing = [r["symbol"] for r in results if r.get("bid") is None or r.get("ask") is None]
        if missing:
            enriched = await asyncio.to_thread(_yfinance_quotes, missing)
            enriched_map = {e["symbol"]: e for e in enriched}
            for r in results:
                sym = r.get("symbol", "")
                if sym in enriched_map and (r.get("bid") is None or r.get("ask") is None):
                    e = enriched_map[sym]
                    r.setdefault("bid", e.get("bid"))
                    r.setdefault("ask", e.get("ask"))
                    r.setdefault("bidSize", e.get("bidSize"))
                    r.setdefault("askSize", e.get("askSize"))

        return results

    def parse_event(self, raw: Any) -> RawEvent:
        item: dict[str, Any] = raw
        symbol = str(item.get("symbol", ""))
        # Always use received time — regularMarketTime is the last trade time and
        # doesn't change between pre-market polls, causing every poll to hash to
        # the same idempotency key and get deduplicated.
        occurred_at = datetime.now(UTC)

        normalized = {
            "symbol": symbol,
            "timestamp": occurred_at.isoformat(),
            "bid_price": item.get("bid"),
            "ask_price": item.get("ask"),
            "bid_size": item.get("bidSize"),
            "ask_size": item.get("askSize"),
            "last_price": item.get("regularMarketPrice"),
            "market_state": item.get("marketState"),
            "currency": item.get("currency"),
            "exchange": item.get("fullExchangeName") or item.get("exchange"),
        }
        payload = json.dumps(normalized, default=str).encode()
        sha = sha256_bytes(payload)

        return RawEvent(
            idempotency_key=compute_key(
                source="yahoo",
                dataset="quotes",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="yahoo",
            dataset="quotes",
            symbol=symbol,
            kind=EventKind.QUOTE,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
        )


def _yfinance_quotes(symbols: list[str]) -> list[dict[str, Any]]:
    """Blocking yfinance fallback — run via asyncio.to_thread."""
    try:
        import yfinance as yf

        results = []
        for symbol in symbols:
            try:
                info: dict[str, Any] = yf.Ticker(symbol).get_info() or {}
                results.append(
                    {
                        "symbol": symbol,
                        "regularMarketPrice": info.get("regularMarketPrice")
                        or info.get("currentPrice")
                        or info.get("previousClose"),
                        "bid": info.get("bid"),
                        "ask": info.get("ask"),
                        "bidSize": info.get("bidSize"),
                        "askSize": info.get("askSize"),
                        "regularMarketTime": info.get("regularMarketTime"),
                        "currency": info.get("currency"),
                        "fullExchangeName": info.get("fullExchangeName") or info.get("exchange"),
                        "marketState": info.get("marketState"),
                    }
                )
            except Exception:
                logger.debug("yfinance get_info failed for %s", symbol)
        return results
    except Exception:
        logger.exception("yfinance quotes fetch failed")
        return []
