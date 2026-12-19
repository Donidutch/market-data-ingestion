"""Congressional trading disclosures connector.

Polls the free House/Senate Stock Watcher public datasets (S3-hosted JSON,
no key required) for recent equity transactions disclosed by members of
Congress, filters to tracked tickers, and emits CONGRESS_TRADE events.

Data sources (free, public domain):
  - house-stock-watcher-data.s3-us-west-2.amazonaws.com
  - senate-stock-watcher-data.s3-us-west-2.amazonaws.com

Register with type key: ``congress_trades_rest``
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

_HOUSE_URL = (
    "https://house-stock-watcher-data.s3-us-west-2.amazonaws.com/data/all_transactions.json"
)
_SENATE_URL = (
    "https://senate-stock-watcher-data.s3-us-west-2.amazonaws.com/aggregate/all_transactions.json"
)

_DEFAULT_CHAMBERS = ["house", "senate"]


class CongressTradesRestFeed(RestConnector):
    """Polls House/Senate Stock Watcher for member equity trades.

    Parameters
    ----------
    config:
        Standard connector config. ``config.symbols`` filters by ticker
        (empty = all). ``config.poll_interval_s`` defaults to 21600 s (6 h)
        since disclosures update slowly.
    chambers:
        Which chambers to poll (default: house + senate).
    max_records:
        Cap on transactions kept per poll (newest first).
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        chambers: list[str] | None = None,
        max_records: int = 200,
    ) -> None:
        super().__init__(config)
        self._chambers = chambers or _DEFAULT_CHAMBERS
        self._max_records = max_records
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(
            headers={"User-Agent": "ingestion-service/0.1", "Accept": "application/json"}
        )

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._session:
            return []

        symbol_set = {s.upper() for s in self.config.symbols} if self.config.symbols else None
        results: list[dict[str, Any]] = []

        for chamber in self._chambers:
            url = _HOUSE_URL if chamber == "house" else _SENATE_URL
            rows = await self._fetch_chamber(url, chamber)
            for row in rows:
                ticker = str(row.get("ticker", "")).upper().strip()
                if not ticker or ticker in {"--", "N/A"}:
                    continue
                if symbol_set and ticker not in symbol_set:
                    continue
                results.append(self._normalize(row, chamber, ticker))

        results.sort(key=lambda r: r.get("disclosure_date", ""), reverse=True)
        return results[: self._max_records]

    async def _fetch_chamber(self, url: str, chamber: str) -> list[dict[str, Any]]:
        if not self._session:
            return []
        try:
            async with self._session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status != 200:
                    logger.warning("Congress %s HTTP %d", chamber, resp.status)
                    return []
                data = await resp.json(content_type=None)
                return data if isinstance(data, list) else []
        except Exception:
            logger.warning("Congress %s fetch failed", chamber, exc_info=True)
            return []

    @staticmethod
    def _normalize(row: dict[str, Any], chamber: str, ticker: str) -> dict[str, Any]:
        politician = str(row.get("representative") or row.get("senator") or "")
        return {
            "symbol": ticker,
            "politician": politician,
            "chamber": chamber,
            "transaction_type": str(row.get("type", "")),
            "amount_range": str(row.get("amount", "")),
            "transaction_date": str(row.get("transaction_date", "")),
            "disclosure_date": str(row.get("disclosure_date", "")),
            "asset_description": str(row.get("asset_description", "")),
        }

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol = str(raw.get("symbol", ""))
        now = datetime.now(UTC)
        tx_date = raw.get("transaction_date", "")
        try:
            occurred_at = datetime.fromisoformat(tx_date).replace(tzinfo=UTC) if tx_date else now
        except ValueError:
            occurred_at = now

        payload = json.dumps(raw, default=str).encode()
        sha = sha256_bytes(payload)
        vendor_id = sha256_bytes(
            f"{symbol}|{raw.get('politician')}|{tx_date}|{raw.get('transaction_type')}".encode()
        )[:16]
        key = compute_key(
            source="congress",
            dataset="congress_trades",
            symbol=symbol,
            occurred_at=occurred_at,
            payload_sha256=sha,
            vendor_event_id=vendor_id,
        )
        return RawEvent(
            idempotency_key=key,
            source="congress",
            dataset="congress_trades",
            symbol=symbol,
            kind=EventKind.CONGRESS_TRADE,
            occurred_at=occurred_at,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=vendor_id,
        )
