"""FRED (Federal Reserve Economic Data) REST connector.

Polls the FRED API for macro series observations and emits NEWS events
so the HttpNotifySink can forward them to the trading gateway.

Register with type key: ``fred_rest``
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

_BASE_URL = "https://api.stlouisfed.org/fred/series/observations"

_DEFAULT_SERIES: list[str] = [
    "FEDFUNDS",
    "UNRATE",
    "T10Y2Y",
    "DGS10",
    "VIXCLS",
    "CPIAUCSL",
]


class FredRestFeed(RestConnector):
    """Polls FRED API and emits one NEWS event per macro series per cycle.

    Parameters
    ----------
    config:
        Standard connector config.  ``config.poll_interval_s`` controls
        how often the API is hit; defaults to 3 600 s (hourly).
    api_key:
        FRED API key from https://fred.stlouisfed.org/docs/api/api_key.html.
        Feed silently skips all fetches when empty.
    series:
        FRED series IDs to fetch, e.g. ``["FEDFUNDS", "VIXCLS"]``.
        Defaults to a standard macro set.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        api_key: str = "",
        series: list[str] | None = None,
    ) -> None:
        super().__init__(config)
        self._api_key = api_key
        self._series = series or _DEFAULT_SERIES
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession()

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._api_key:
            logger.warning("FredRestFeed: no api_key configured — skipping fetch")
            return []
        if not self._session:
            return []

        results: list[dict[str, Any]] = []
        for series_id in self._series:
            try:
                params = {
                    "series_id": series_id,
                    "api_key": self._api_key,
                    "file_type": "json",
                    "sort_order": "desc",
                    "limit": "1",
                }
                async with self._session.get(
                    _BASE_URL,
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=10),
                ) as resp:
                    resp.raise_for_status()
                    data: dict[str, Any] = await resp.json()
                obs = data.get("observations", [])
                if obs and obs[0].get("value", ".") != ".":
                    results.append({"series_id": series_id, "observation": obs[0]})
            except Exception:
                logger.warning("FredRestFeed: failed to fetch series %s", series_id, exc_info=True)
        return results

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        series_id: str = raw["series_id"]
        obs: dict[str, Any] = raw["observation"]
        value: str = obs["value"]
        obs_date: str = obs.get("date", "")
        now = datetime.now(UTC)

        payload = json.dumps(
            {
                "symbol": series_id,
                "headline": f"{series_id}: {value}",
                "source": "fred",
                "url": f"https://fred.stlouisfed.org/series/{series_id}",
                "timestamp": now.isoformat(),
                "sentiment": 0.0,
                "value": value,
                "obs_date": obs_date,
            }
        ).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="fred",
            dataset="macro",
            symbol=series_id,
            occurred_at=now,
            payload_sha256=sha,
            discriminators={"obs_date": obs_date},
        )
        return RawEvent(
            idempotency_key=key,
            source="fred",
            dataset="macro",
            symbol=series_id,
            kind=EventKind.NEWS,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
        )
