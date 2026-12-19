"""Yahoo Finance screener REST connector.

Polls Yahoo Finance predefined screeners for top movers and emits RAW
events (stored in DuckDB; not forwarded via HttpNotifySink).

Register with type key: ``yahoo_screener_rest``
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

_DEFAULT_SCREENERS: list[str] = [
    "small_cap_gainers",
    "day_gainers",
    "most_actives",
    "aggressive_small_caps",
    "growth_technology_stocks",
    "undervalued_growth_stocks",
]


class YahooScreenerRestFeed(RestConnector):
    """Polls Yahoo Finance predefined screeners and emits top movers as RAW events.

    ``change_pct`` = ``regularMarketChangePercent`` from Yahoo Finance.

    Parameters
    ----------
    config:
        Standard connector config.  ``config.poll_interval_s`` defaults to
        900 s (15 min).
    screeners:
        Yahoo Finance screener names to run.  Defaults to a broad set.
    top_n:
        Maximum number of tickers to emit per screener per cycle.
    min_change_pct:
        Minimum absolute % change to include a ticker.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        screeners: list[str] | None = None,
        top_n: int = 10,
        min_change_pct: float = 2.0,
    ) -> None:
        super().__init__(config)
        self._screeners = screeners or _DEFAULT_SCREENERS
        self._top_n = top_n
        self._min_change_pct = min_change_pct

    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def fetch_page(self) -> list[dict[str, Any]]:
        try:
            import yfinance as yf
        except ImportError:
            logger.warning("YahooScreenerRestFeed: yfinance not installed — skipping")
            return []

        results: list[dict[str, Any]] = []
        seen: set[str] = set()

        for screener in self._screeners:
            try:
                result: dict[str, Any] = await asyncio.to_thread(yf.screen, screener)
            except Exception:
                logger.warning(
                    "YahooScreenerRestFeed: screener %r failed", screener, exc_info=True
                )
                continue

            for quote in result.get("quotes", [])[: self._top_n]:
                symbol = str(quote.get("symbol", "")).upper().strip()
                if not symbol or symbol in seen:
                    continue
                change_pct = float(quote.get("regularMarketChangePercent", 0.0) or 0.0)
                if abs(change_pct) < self._min_change_pct:
                    continue
                seen.add(symbol)
                results.append(
                    {
                        "symbol": symbol,
                        "change_pct": round(change_pct, 4),
                        "screener": screener,
                    }
                )

        return results

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol: str = raw["symbol"]
        now = datetime.now(UTC)

        payload = json.dumps(
            {
                "symbol": symbol,
                "change_pct": raw["change_pct"],
                "screener": raw["screener"],
                "source": "yahoo_screener",
                "as_of": now.isoformat(),
            }
        ).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="yahoo_screener",
            dataset="screener",
            symbol=symbol,
            occurred_at=now,
            payload_sha256=sha,
            discriminators={"screener": raw["screener"]},
        )
        return RawEvent(
            idempotency_key=key,
            source="yahoo_screener",
            dataset="screener",
            symbol=symbol,
            kind=EventKind.RAW,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
        )
