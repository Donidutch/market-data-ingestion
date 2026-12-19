"""Shipping / satellite-AIS connector (MarineTraffic-style API).

Tracks vessel positions/movements as a supply-chain and commodity signal
(e.g. tanker flows for energy, container traffic for retail). Uses a
configurable AIS REST endpoint requiring an ``api_key``. Without a key the
feed degrades gracefully (logs + skips).

Config maps tickers/commodities to vessel MMSIs via ``mmsi_map``:
    mmsi_map: {XOM: "538007696", USO: "636019825"}

Register with type key: ``shipping_rest``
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

_DEFAULT_API_URL = (
    "https://services.marinetraffic.com/api/exportvessel/v:8/{api_key}/protocol:jsono"
)


class ShippingRestFeed(RestConnector):
    """Polls an AIS REST endpoint for tracked vessel positions.

    Parameters
    ----------
    config:
        Standard connector config. ``config.poll_interval_s`` defaults to
        3600 s (1 h) — vessel positions move slowly relative to polling cost.
    api_key:
        AIS provider API key. Skips fetches when empty.
    mmsi_map:
        Mapping of ticker/commodity → vessel MMSI to track.
    api_url:
        Override the AIS endpoint (``{api_key}`` is substituted).
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        api_key: str = "",
        mmsi_map: dict[str, str] | None = None,
        api_url: str = _DEFAULT_API_URL,
    ) -> None:
        super().__init__(config)
        self._api_key = api_key
        self._mmsi_map = mmsi_map or {}
        self._api_url = api_url
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(
            headers={"Accept": "application/json", "User-Agent": "ingestion-service/0.1"}
        )

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._api_key:
            logger.warning("ShippingRestFeed: no api_key — skipping fetch")
            return []
        if not self._session or not self._mmsi_map:
            return []

        results: list[dict[str, Any]] = []
        for symbol, mmsi in self._mmsi_map.items():
            row = await self._fetch_vessel(symbol, mmsi)
            if row:
                results.append(row)
        return results

    async def _fetch_vessel(self, symbol: str, mmsi: str) -> dict[str, Any] | None:
        if not self._session:
            return None
        url = self._api_url.format(api_key=self._api_key)
        try:
            async with self._session.get(
                url,
                params={"mmsi": mmsi},
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                if resp.status != 200:
                    logger.warning("Shipping HTTP %d for MMSI %s", resp.status, mmsi)
                    return None
                data = await resp.json(content_type=None)
        except Exception:
            logger.warning("Shipping fetch failed for MMSI %s", mmsi, exc_info=True)
            return None

        row = data[0] if isinstance(data, list) and data else data
        if not isinstance(row, dict):
            return None
        return {
            "symbol": symbol,
            "mmsi": str(row.get("MMSI", mmsi)),
            "vessel_name": str(row.get("SHIPNAME", "")),
            "ship_type": str(row.get("TYPE_NAME", row.get("SHIPTYPE", ""))),
            "latitude": _to_float(row.get("LAT")),
            "longitude": _to_float(row.get("LON")),
            "speed": _to_float(row.get("SPEED")),
            "destination": str(row.get("DESTINATION", "")),
        }

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol = str(raw.get("symbol", ""))
        now = datetime.now(UTC)
        payload = json.dumps({**raw, "source": "marinetraffic", "as_of": now.isoformat()}).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="marinetraffic",
            dataset="shipping",
            symbol=symbol,
            occurred_at=now,
            payload_sha256=sha,
            vendor_event_id=str(raw.get("mmsi", "")),
        )
        return RawEvent(
            idempotency_key=key,
            source="marinetraffic",
            dataset="shipping",
            symbol=symbol,
            kind=EventKind.SHIPPING,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=str(raw.get("mmsi", "")),
        )


def _to_float(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0
