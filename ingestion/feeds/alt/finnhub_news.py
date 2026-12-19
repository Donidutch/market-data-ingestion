"""Finnhub news + earnings calendar connector.

Polls the Finnhub REST API for company news and earnings calendar.
Free tier: 60 calls/min.

Register with type key: ``finnhub_news_rest``
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import aiohttp

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

_NEWS_URL = "https://finnhub.io/api/v1/company-news"
_EARNINGS_URL = "https://finnhub.io/api/v1/calendar/earnings"


class FinnhubNewsRestFeed(RestConnector):
    """Polls Finnhub for company news and earnings calendar.

    Parameters
    ----------
    config:
        Standard connector config. ``config.symbols`` determines which
        tickers to poll. ``config.poll_interval_s`` defaults to 300 s.
    api_key:
        Finnhub API key (free tier at finnhub.io). Skips fetches when empty.
    lookback_days:
        How many days of news to fetch per cycle.
    include_earnings:
        Also fetch the earnings calendar.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        api_key: str = "",
        lookback_days: int = 3,
        include_earnings: bool = True,
    ) -> None:
        super().__init__(config)
        self._api_key = api_key
        self._lookback_days = lookback_days
        self._include_earnings = include_earnings
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession()

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._api_key:
            logger.warning("FinnhubNewsRestFeed: no api_key — skipping fetch")
            return []
        if not self._session:
            return []

        results: list[dict[str, Any]] = []
        now = datetime.now(UTC)
        from_date = (now - timedelta(days=self._lookback_days)).strftime("%Y-%m-%d")
        to_date = now.strftime("%Y-%m-%d")

        for symbol in self.config.symbols or ["AAPL"]:
            items = await self._fetch_news(symbol, from_date, to_date)
            results.extend(items)

        if self._include_earnings:
            earnings = await self._fetch_earnings(from_date, to_date)
            results.extend(earnings)

        return results

    async def _fetch_news(self, symbol: str, from_date: str, to_date: str) -> list[dict[str, Any]]:
        if not self._session:
            return []
        try:
            async with self._session.get(
                _NEWS_URL,
                params={
                    "symbol": symbol,
                    "from": from_date,
                    "to": to_date,
                    "token": self._api_key,
                },
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status != 200:
                    logger.warning("Finnhub news HTTP %d for %s", resp.status, symbol)
                    return []
                data = await resp.json(content_type=None)
                if not isinstance(data, list):
                    return []
                for item in data:
                    item["_finnhub_type"] = "news"
                    item["_symbol"] = symbol
                return data[:50]
        except Exception:
            logger.warning("Finnhub news fetch failed for %s", symbol, exc_info=True)
            return []

    async def _fetch_earnings(self, from_date: str, to_date: str) -> list[dict[str, Any]]:
        if not self._session:
            return []
        try:
            async with self._session.get(
                _EARNINGS_URL,
                params={"from": from_date, "to": to_date, "token": self._api_key},
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status != 200:
                    logger.warning("Finnhub earnings HTTP %d", resp.status)
                    return []
                data = await resp.json(content_type=None)
                rows = data.get("earningsCalendar", []) if isinstance(data, dict) else []
                symbol_set = set(self.config.symbols) if self.config.symbols else None
                results = []
                for row in rows:
                    if symbol_set and row.get("symbol") not in symbol_set:
                        continue
                    row["_finnhub_type"] = "earnings"
                    row["_symbol"] = row.get("symbol", "")
                    results.append(row)
                return results[:100]
        except Exception:
            logger.warning("Finnhub earnings fetch failed", exc_info=True)
            return []

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        finnhub_type = raw.pop("_finnhub_type", "news")
        symbol = str(raw.pop("_symbol", raw.get("symbol", "market")))
        now = datetime.now(UTC)

        if finnhub_type == "earnings":
            date_str = str(raw.get("date", ""))
            try:
                occurred_at = datetime.fromisoformat(date_str).replace(tzinfo=UTC)
            except ValueError:
                occurred_at = now

            payload = json.dumps(raw, default=str).encode()
            sha = sha256_bytes(payload)
            return RawEvent(
                idempotency_key=compute_key(
                    source="finnhub",
                    dataset="earnings",
                    symbol=symbol,
                    occurred_at=occurred_at,
                    payload_sha256=sha,
                ),
                source="finnhub",
                dataset="earnings",
                symbol=symbol,
                kind=EventKind.EARNINGS,
                occurred_at=occurred_at,
                received_at=now,
                payload=payload,
                payload_sha256=sha,
            )

        ts = raw.get("datetime", 0)
        try:
            occurred_at = datetime.fromtimestamp(int(ts), tz=UTC) if ts else now
        except (ValueError, OSError):
            occurred_at = now

        payload = json.dumps(
            {
                "symbol": symbol,
                "headline": raw.get("headline", ""),
                "source_url": raw.get("url", ""),
                "summary": raw.get("summary", ""),
                "source": raw.get("source", "finnhub"),
                "symbols": [symbol],
                "timestamp": occurred_at.isoformat(),
                "sentiment": None,
                "category": raw.get("category", ""),
            },
            default=str,
        ).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="finnhub",
            dataset="news",
            symbol=symbol,
            occurred_at=occurred_at,
            payload_sha256=sha,
            vendor_event_id=str(raw.get("id", "")),
        )
        return RawEvent(
            idempotency_key=key,
            source="finnhub",
            dataset="news",
            symbol=symbol,
            kind=EventKind.NEWS,
            occurred_at=occurred_at,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=str(raw.get("id", "")),
        )
