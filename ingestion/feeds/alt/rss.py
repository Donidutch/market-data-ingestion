"""Generic RSS/Atom news connector.

Polls a list of RSS 2.0 or Atom 1.0 feed URLs and emits NEWS events for
each unseen article.  Deduplication is handled by the idempotency key in
the commit transaction — no in-memory state needed.

Register with type key: ``rss_rest``
"""

from __future__ import annotations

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

_ATOM_NS = "{http://www.w3.org/2005/Atom}"
_USER_AGENT = "Mozilla/5.0 (compatible; ingestion-service/0.1)"


def _parse_feed_xml(data: bytes) -> list[dict[str, Any]]:
    """Parse RSS 2.0 or Atom 1.0; return flat list of article dicts."""
    try:
        root = ET.fromstring(data)
    except ET.ParseError as exc:
        logger.warning("rss_parse_error: %s", exc)
        return []

    articles: list[dict[str, Any]] = []

    # RSS 2.0 — <item> elements under <channel>
    for item in root.iter("item"):
        link = (item.findtext("link") or "").strip()
        guid_el = item.find("guid")
        guid = (guid_el.text or "").strip() if guid_el is not None else ""
        pub_date = (item.findtext("pubDate") or "").strip()
        articles.append(
            {
                "id": guid or link,
                "link": link,
                "title": (item.findtext("title") or "").strip(),
                "pub_date": pub_date,
                "kind": "rss",
            }
        )

    if articles:
        return articles

    # Atom 1.0 — <entry> elements
    for entry in root.iter(f"{_ATOM_NS}entry"):
        link_el = entry.find(f"{_ATOM_NS}link")
        link = (link_el.get("href", "") if link_el is not None else "").strip()
        id_el = entry.find(f"{_ATOM_NS}id")
        entry_id = (id_el.text or "").strip() if id_el is not None else link
        updated_el = entry.find(f"{_ATOM_NS}updated")
        pub_date = (updated_el.text or "").strip() if updated_el is not None else ""
        title_el = entry.find(f"{_ATOM_NS}title")
        title = (title_el.text or "").strip() if title_el is not None else ""
        articles.append(
            {
                "id": entry_id or link,
                "link": link,
                "title": title,
                "pub_date": pub_date,
                "kind": "atom",
            }
        )

    return articles


def _parse_pub_date(raw: str) -> datetime:
    """Best-effort parse of RFC 2822 (RSS) or ISO 8601 (Atom) date strings."""
    if not raw:
        return datetime.now(UTC)
    try:
        return parsedate_to_datetime(raw).astimezone(UTC)
    except Exception:
        pass
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(UTC)
    except Exception:
        return datetime.now(UTC)


class RssRestFeed(RestConnector):
    """Polls RSS/Atom feed URLs and emits NEWS events per article.

    Parameters
    ----------
    config:
        Standard connector config.
    feeds:
        List of ``{url, symbol, source}`` dicts.  Each entry maps one
        RSS/Atom feed URL to a symbol and source label.  Example::

            feeds:
              - url: "https://feeds.finance.yahoo.com/rss/2.0/headline?s=AAPL"
                symbol: AAPL
                source: yahoo_rss
              - url: "https://feeds.a.dj.com/rss/RSSMarketsMain.xml"
                symbol: market
                source: wsj
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        feeds: list[dict[str, str]] | None = None,
    ) -> None:
        super().__init__(config)
        self._feed_specs: list[dict[str, str]] = feeds or []
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(
            headers={
                "User-Agent": _USER_AGENT,
                "Accept": (
                    "application/rss+xml, application/atom+xml, application/xml;q=0.9, */*;q=0.8"
                ),
            }
        )

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._session or not self._feed_specs:
            return []

        results: list[dict[str, Any]] = []
        for spec in self._feed_specs:
            url = spec.get("url", "")
            symbol = spec.get("symbol", "market")
            source = spec.get("source", "rss")
            if not url:
                continue
            try:
                async with self._session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    resp.raise_for_status()
                    raw = await resp.read()
                for art in _parse_feed_xml(raw):
                    art["_symbol"] = symbol
                    art["_source"] = source
                    results.append(art)
            except Exception:
                logger.warning("RssRestFeed: failed to fetch %s", url, exc_info=True)

        return results

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol: str = raw.get("_symbol", "market")
        source: str = raw.get("_source", "rss")
        article_id: str = raw.get("id", raw.get("link", raw.get("title", "")))
        occurred_at = _parse_pub_date(raw.get("pub_date", ""))

        payload = json.dumps(
            {
                "symbol": symbol,
                "headline": raw.get("title", ""),
                "source": source,
                "url": raw.get("link", ""),
                "timestamp": occurred_at.isoformat(),
                "sentiment": 0.0,
            }
        ).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source=source,
            dataset="news",
            symbol=symbol,
            occurred_at=occurred_at,
            payload_sha256=sha,
            vendor_event_id=article_id or None,
        )
        return RawEvent(
            idempotency_key=key,
            source=source,
            dataset="news",
            symbol=symbol,
            kind=EventKind.NEWS,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=article_id or None,
        )
