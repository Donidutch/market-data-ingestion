from __future__ import annotations

import asyncio
import json
import logging
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any

import aiohttp

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

# Current Yahoo Finance RSS URL (feeds.finance.yahoo.com is defunct)
_YAHOO_RSS_URL = "https://finance.yahoo.com/rss/headline?s={symbol}"

_RSS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; ingestion-bot/1.0)",
    "Accept": "application/rss+xml, application/xml, text/xml",
}


class YahooNewsRestFeed(RestConnector):
    """Polls Yahoo Finance RSS feed for news headlines.

    Cycles through all configured symbols and fetches the RSS headline feed
    for each. Falls back to yfinance if the RSS endpoint returns a non-200.
    Parsed items are returned as ``RawEvent(kind=EventKind.NEWS)``.

    Parameters
    ----------
    config:
        Connector configuration. ``config.symbols`` specifies which tickers
        to poll.
    """

    def __init__(self, config: ConnectorConfig) -> None:
        super().__init__(config)
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(headers=_RSS_HEADERS)

    async def on_disconnect(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if self._session is None:
            return []
        items: list[dict[str, Any]] = []
        for symbol in self.config.symbols:
            fetched = await self._fetch_symbol(symbol)
            items.extend(fetched)
        return items

    async def _fetch_symbol(self, symbol: str) -> list[dict[str, Any]]:
        url = _YAHOO_RSS_URL.format(symbol=symbol)
        try:
            async with self._session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:  # type: ignore[union-attr]
                if resp.status == 200:
                    text = await resp.text()
                    parsed = _parse_rss(text, symbol)
                    if parsed:
                        logger.debug("Yahoo RSS %s: %d items", symbol, len(parsed))
                        return parsed
                    logger.debug("Yahoo RSS %s: empty feed, falling back to yfinance", symbol)
                else:
                    logger.debug(
                        "Yahoo RSS %s HTTP %d, falling back to yfinance",
                        symbol,
                        resp.status,
                    )
        except Exception:
            logger.debug("Yahoo RSS %s request failed, falling back to yfinance", symbol)

        # yfinance fallback — runs in thread to avoid blocking event loop
        return await asyncio.to_thread(_yfinance_news, symbol)

    def parse_event(self, raw: Any) -> RawEvent:
        item: dict[str, Any] = raw
        symbol = str(item.get("symbol", ""))
        ts_raw = item.get("pubDate", "") or item.get("providerPublishTime", "")
        try:
            if ts_raw:
                # epoch int (yfinance) or RFC-2822 string (RSS)
                if isinstance(ts_raw, int) or (isinstance(ts_raw, str) and ts_raw.isdigit()):
                    occurred_at = datetime.fromtimestamp(int(ts_raw), tz=UTC)
                else:
                    occurred_at = parsedate_to_datetime(str(ts_raw))
                    if occurred_at.tzinfo is None:
                        occurred_at = occurred_at.replace(tzinfo=UTC)
            else:
                occurred_at = datetime.now(UTC)
        except Exception:
            occurred_at = datetime.now(UTC)

        payload = json.dumps(item, default=str).encode()
        sha = sha256_bytes(payload)
        guid = str(item.get("guid", "") or item.get("uuid", ""))

        return RawEvent(
            idempotency_key=compute_key(
                source="yahoo",
                dataset="news",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
                vendor_event_id=guid or None,
            ),
            source="yahoo",
            dataset="news",
            symbol=symbol,
            kind=EventKind.NEWS,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=guid or None,
        )


def _yfinance_news(symbol: str) -> list[dict[str, Any]]:
    """Blocking yfinance call — run via asyncio.to_thread."""
    try:
        import yfinance as yf

        ticker = yf.Ticker(symbol)
        raw_news = ticker.news or []
        items = []
        for item in raw_news:
            content = item.get("content") if isinstance(item.get("content"), dict) else {}
            title = (content.get("title") if content else None) or item.get("title", "")
            if not title:
                continue
            pub = (content.get("pubDate") if content else None) or item.get("providerPublishTime")
            url = None
            for key in ("clickThroughUrl", "canonicalUrl"):
                val = content.get(key) if content else None
                if isinstance(val, dict):
                    url = val.get("url")
                    break
            if not url:
                url = item.get("link")
            items.append(
                {
                    "symbol": symbol,
                    "title": title,
                    "guid": item.get("uuid", ""),
                    "pubDate": pub,
                    "link": url,
                    "source": "yfinance",
                }
            )
        logger.debug("yfinance %s: %d news items", symbol, len(items))
        return items
    except Exception:
        logger.exception("yfinance news fetch failed for %s", symbol)
        return []


def _parse_rss(xml_text: str, symbol: str) -> list[dict[str, Any]]:
    """Parse an RSS 2.0 XML document into a list of item dicts."""
    items: list[dict[str, Any]] = []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        logger.warning("Failed to parse Yahoo RSS XML for %s", symbol)
        return items

    channel = root.find("channel")
    if channel is None:
        return items

    for item_el in channel.findall("item"):
        record: dict[str, Any] = {"symbol": symbol}
        for child in item_el:
            tag = child.tag.split("}")[-1] if "}" in child.tag else child.tag
            record[tag] = child.text or ""
        items.append(record)
    return items
