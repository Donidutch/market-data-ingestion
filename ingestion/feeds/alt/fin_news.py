"""FinNews RSS connector — CNBC, MarketWatch, SeekingAlpha, Reddit, and more.

Polls public RSS feeds via the FinNews library and emits NEWS events.
No API keys required.

For ticker-capable sources (seekingalpha, yahoo, nasdaq, reddit), pass
``symbols`` to get ticker-specific feeds with ``symbol`` populated.
``topics`` can be combined with ``symbols`` on any source.

Register with type key: ``finnews_rest``
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

_DOLLAR_TICKER = re.compile(r"\$([A-Z]{1,5})\b")

_TICKER_CAPABLE = frozenset({"seekingalpha", "yahoo", "nasdaq", "reddit"})

_FINNEWS_SOURCES = {
    "reddit": "Reddit",
    "cnbc": "CNBC",
    "cnnmoney": "CNNMoney",
    "ft": "FT",
    "fortune": "Fortune",
    "investing": "Investing",
    "marketwatch": "MarketWatch",
    "nasdaq": "Nasdaq",
    "reuters": "Reuters",
    "seekingalpha": "SeekingAlpha",
    "wsj": "WSJ",
    "yahoo": "Yahoo",
    "zacks": "Zacks",
}


def _fetch_items_sync(
    source: str,
    topics: list[str],
    symbols: list[str],
) -> list[dict[str, Any]]:
    """Blocking: pull articles from FinNews."""
    try:
        import FinNews
    except ImportError:
        raise ImportError("FinNews not installed — run: pip install FinNews") from None

    class_name = _FINNEWS_SOURCES.get(source)
    if class_name is None:
        raise ValueError(
            f"Unknown FinNews source {source!r}. Available: {sorted(_FINNEWS_SOURCES)}"
        )

    combined = list(topics) + [f"${s}" for s in symbols]
    if not combined:
        combined = ["*"]

    fn = getattr(FinNews, class_name)()
    fn.add_topics(combined)
    return list(fn.get_news())


class FinNewsRestFeed(RestConnector):
    """Polls a FinNews RSS source and emits NEWS events per article.

    Parameters
    ----------
    config:
        Standard connector config.  ``config.poll_interval_s`` defaults to
        900 s (15 min).
    source:
        FinNews source name: ``cnbc``, ``marketwatch``, ``seekingalpha``,
        ``nasdaq``, ``reuters``, ``reddit``, ``wsj``, ``ft``, ``zacks``,
        ``fortune``, ``investing``, ``cnnmoney``, ``yahoo``.
    symbols:
        Ticker symbols for ticker-capable sources (seekingalpha, yahoo,
        nasdaq, reddit).  Adds ``$SYMBOL`` topic feeds and stamps
        ``symbol`` on matching articles.  Ignored for other sources.
    topics:
        Regular topic names to subscribe to.  Pass ``["*"]`` (default)
        for all available topics on the source.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        source: str = "cnbc",
        symbols: list[str] | None = None,
        topics: list[str] | None = None,
    ) -> None:
        super().__init__(config)
        self._source = source.lower().strip()
        self._symbols = [s.upper() for s in (symbols or [])]
        self._topics = topics or []
        self._symbol_topics: frozenset[str] = frozenset(f"${s}" for s in self._symbols)

        if self._symbols and self._source not in _TICKER_CAPABLE:
            logger.warning(
                "FinNewsRestFeed: source %r does not support ticker feeds — symbols ignored",
                self._source,
            )
            self._symbols = []

    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def fetch_page(self) -> list[dict[str, Any]]:
        try:
            items = await asyncio.to_thread(
                _fetch_items_sync, self._source, self._topics, self._symbols
            )
        except ImportError:
            logger.warning(
                "FinNewsRestFeed: FinNews not installed — skipping (pip install FinNews)"
            )
            return []
        except Exception:
            logger.warning("FinNewsRestFeed[%s]: fetch failed", self._source, exc_info=True)
            return []

        for item in items:
            item["_source"] = self._source
            item["_symbol_topics"] = self._symbol_topics
        return items

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        source: str = raw.get("_source", self._source)
        symbol_topics: frozenset[str] = raw.get("_symbol_topics", frozenset())

        url: str = str(raw.get("link") or raw.get("url") or "").strip()
        headline: str = str(raw.get("title") or "").strip()
        topic: str = str(raw.get("topic") or "")
        now = datetime.now(UTC)

        if topic in symbol_topics:
            symbol = topic[1:].upper()
        else:
            m = _DOLLAR_TICKER.search(headline)
            symbol = m.group(1) if m else "market"

        payload = json.dumps(
            {
                "symbol": symbol,
                "headline": headline,
                "source": source,
                "url": url,
                "timestamp": now.isoformat(),
                "sentiment": 0.0,
            }
        ).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source=source,
            dataset="news",
            symbol=symbol,
            occurred_at=now,
            payload_sha256=sha,
            vendor_event_id=url or headline or None,
        )
        return RawEvent(
            idempotency_key=key,
            source=source,
            dataset="news",
            symbol=symbol,
            kind=EventKind.NEWS,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=url or headline or None,
        )
