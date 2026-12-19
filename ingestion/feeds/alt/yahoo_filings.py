"""SEC filings via Yahoo Finance (yfinance) — emits FILING events.

Uses ``yfinance.Ticker.sec_filings`` instead of hitting SEC EDGAR directly,
which is blocked (HTTP 403) from datacenter IPs. Yahoo proxies the same
filing metadata (form type, date, title, EDGAR url) per ticker.

Register with type key: ``yahoo_filings_rest``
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


def _fetch_filings_sync(symbol: str, max_filings: int) -> list[dict[str, Any]]:
    """Blocking: pull recent SEC filings for ``symbol`` via yfinance."""
    import yfinance as yf

    filings = yf.Ticker(symbol).sec_filings
    if not filings:
        return []
    out: list[dict[str, Any]] = []
    for f in list(filings)[:max_filings]:
        if not isinstance(f, dict):
            continue
        out.append(
            {
                "symbol": symbol.upper(),
                "form_type": str(f.get("type", "")),
                "filing_date": str(f.get("date", "")),
                "title": str(f.get("title", "")),
                "edgar_url": str(f.get("edgarUrl", "")),
                "epoch_date": f.get("epochDate"),
            }
        )
    return out


class YahooFilingsRestFeed(RestConnector):
    """Polls Yahoo Finance for recent SEC filings per ticker.

    Parameters
    ----------
    config:
        Standard connector config. ``config.symbols`` lists tickers to poll.
        ``config.poll_interval_s`` defaults to 3600 s (1 h) — filings are slow.
    max_filings:
        Max recent filings kept per ticker per poll.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        max_filings: int = 15,
    ) -> None:
        super().__init__(config)
        self._max_filings = max_filings

    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def fetch_page(self) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for symbol in self.config.symbols:
            try:
                rows = await asyncio.to_thread(_fetch_filings_sync, symbol, self._max_filings)
            except Exception:
                logger.warning("Yahoo filings fetch failed for %s", symbol, exc_info=True)
                continue
            results.extend(rows)
        return results

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol = str(raw.get("symbol", ""))
        now = datetime.now(UTC)
        filing_date = raw.get("filing_date", "")
        try:
            occurred_at = (
                datetime.fromisoformat(filing_date).replace(tzinfo=UTC) if filing_date else now
            )
        except ValueError:
            occurred_at = now

        payload = json.dumps(raw, default=str).encode()
        sha = sha256_bytes(payload)
        vendor_id = raw.get("edgar_url") or f"{symbol}:{raw.get('form_type')}:{filing_date}"
        key = compute_key(
            source="yahoo_filings",
            dataset="filings",
            symbol=symbol,
            occurred_at=occurred_at,
            payload_sha256=sha,
            vendor_event_id=vendor_id,
        )
        return RawEvent(
            idempotency_key=key,
            source="yahoo_filings",
            dataset="filings",
            symbol=symbol,
            kind=EventKind.FILING,
            occurred_at=occurred_at,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=vendor_id,
        )
