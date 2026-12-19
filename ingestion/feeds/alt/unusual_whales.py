"""Unusual Whales options flow REST connector.

Fetches aggregated options flow from the Unusual Whales free API tier
and emits RAW events (stored in DuckDB; not forwarded via HttpNotifySink).

Register with type key: ``unusual_whales_rest``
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

_FLOW_URL = "https://api.unusualwhales.com/api/option-contracts/flow"


class UnusualWhalesRestFeed(RestConnector):
    """Polls Unusual Whales API and emits top options-flow tickers as RAW events.

    ``premium_k`` = aggregated options premium in $k per ticker.

    Parameters
    ----------
    config:
        Standard connector config.  ``config.poll_interval_s`` defaults to
        900 s (15 min).
    api_key:
        Unusual Whales API key (free tier available at unusualwhales.com).
        Feed skips all fetches when empty.
    top_n:
        Maximum number of tickers to emit per cycle, sorted by premium.
    min_premium_k:
        Minimum total premium in $k to include a ticker.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        api_key: str = "",
        top_n: int = 20,
        min_premium_k: float = 100.0,
    ) -> None:
        super().__init__(config)
        self._api_key = api_key
        self._top_n = top_n
        self._min_premium_k = min_premium_k
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession()

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._api_key:
            logger.warning("UnusualWhalesRestFeed: no api_key — skipping fetch")
            return []
        if not self._session:
            return []

        try:
            headers = {"Authorization": f"Bearer {self._api_key}"}
            async with self._session.get(
                _FLOW_URL,
                headers=headers,
                params={"limit": 200},
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                resp.raise_for_status()
                data: list[dict[str, Any]] = (await resp.json()).get("data", [])
        except Exception:
            logger.warning("UnusualWhalesRestFeed: fetch failed", exc_info=True)
            return []

        # Aggregate premium per ticker
        premiums: dict[str, float] = {}
        for row in data:
            ticker = str(row.get("ticker") or row.get("symbol") or "").upper().strip()
            if not ticker:
                continue
            try:
                premium_k = float(row.get("premium", 0)) / 1000.0
            except (TypeError, ValueError):
                continue
            premiums[ticker] = premiums.get(ticker, 0.0) + premium_k

        top = sorted(premiums.items(), key=lambda x: x[1], reverse=True)
        return [
            {"symbol": sym, "premium_k": round(prem, 2)}
            for sym, prem in top[: self._top_n]
            if prem >= self._min_premium_k
        ]

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol: str = raw["symbol"]
        now = datetime.now(UTC)

        payload = json.dumps(
            {
                "symbol": symbol,
                "premium_k": raw["premium_k"],
                "source": "unusual_whales",
                "as_of": now.isoformat(),
            }
        ).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="unusual_whales",
            dataset="options_flow",
            symbol=symbol,
            occurred_at=now,
            payload_sha256=sha,
        )
        return RawEvent(
            idempotency_key=key,
            source="unusual_whales",
            dataset="options_flow",
            symbol=symbol,
            kind=EventKind.RAW,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
        )
