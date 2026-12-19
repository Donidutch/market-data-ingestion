"""App download-rankings connector (Sensor Tower-style API).

Tracks mobile-app store rank as a consumer-demand proxy for app-driven
companies. Uses a configurable Sensor Tower-compatible endpoint requiring an
``auth_token``. Without a token the feed degrades gracefully (logs + skips).

Config maps tickers to store app ids via ``app_map``:
    app_map: {ABNB: "401626263", UBER: "368677368"}

Register with type key: ``app_rankings_rest``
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

_DEFAULT_API_URL = "https://api.sensortower.com/v1/{platform}/apps/top"


class AppRankingsRestFeed(RestConnector):
    """Polls an app-store rankings API for tracked companies' apps.

    Parameters
    ----------
    config:
        Standard connector config. ``config.poll_interval_s`` defaults to
        86400 s (daily) — store ranks refresh once per day.
    auth_token:
        API auth token. Skips fetches when empty.
    app_map:
        Mapping of ticker → store app id to query.
    platform:
        ``ios`` or ``android`` (default ``ios``).
    category, country:
        Store category id and country code for the ranking context.
    api_url:
        Override the rankings endpoint (``{platform}`` is substituted).
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        auth_token: str = "",
        app_map: dict[str, str] | None = None,
        platform: str = "ios",
        category: str = "6015",
        country: str = "US",
        api_url: str = _DEFAULT_API_URL,
    ) -> None:
        super().__init__(config)
        self._auth_token = auth_token
        self._app_map = app_map or {}
        self._platform = platform
        self._category = category
        self._country = country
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
        if not self._auth_token:
            logger.warning("AppRankingsRestFeed: no auth_token — skipping fetch")
            return []
        if not self._session or not self._app_map:
            return []

        results: list[dict[str, Any]] = []
        for symbol, app_id in self._app_map.items():
            row = await self._fetch_app(symbol, app_id)
            if row:
                results.append(row)
        return results

    async def _fetch_app(self, symbol: str, app_id: str) -> dict[str, Any] | None:
        if not self._session:
            return None
        url = self._api_url.format(platform=self._platform)
        try:
            async with self._session.get(
                url,
                params={
                    "app_ids": app_id,
                    "category": self._category,
                    "country": self._country,
                    "auth_token": self._auth_token,
                },
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                if resp.status != 200:
                    logger.warning("AppRankings HTTP %d for %s", resp.status, app_id)
                    return None
                data = await resp.json(content_type=None)
        except Exception:
            logger.warning("AppRankings fetch failed for %s", app_id, exc_info=True)
            return None

        entry = _first_entry(data)
        return {
            "symbol": symbol,
            "app_id": app_id,
            "app_name": str(entry.get("name", "")),
            "rank": int(entry.get("rank", 0) or 0),
            "category": self._category,
            "country": self._country,
            "platform": self._platform,
        }

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol = str(raw.get("symbol", ""))
        now = datetime.now(UTC)
        payload = json.dumps(
            {
                "symbol": symbol,
                "app_id": raw.get("app_id", ""),
                "app_name": raw.get("app_name", ""),
                "rank": raw.get("rank", 0),
                "category": raw.get("category", ""),
                "country": raw.get("country", ""),
                "platform": raw.get("platform", ""),
                "source": "sensortower",
                "as_of": now.isoformat(),
            },
            default=str,
        ).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="sensortower",
            dataset="app_rankings",
            symbol=symbol,
            occurred_at=now,
            payload_sha256=sha,
            vendor_event_id=str(raw.get("app_id", "")),
        )
        return RawEvent(
            idempotency_key=key,
            source="sensortower",
            dataset="app_rankings",
            symbol=symbol,
            kind=EventKind.APP_RANKING,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=str(raw.get("app_id", "")),
        )


def _first_entry(data: Any) -> dict[str, Any]:
    """Extract the first ranking record from common response shapes."""
    if isinstance(data, list) and data and isinstance(data[0], dict):
        return data[0]
    if isinstance(data, dict):
        for key in ("apps", "results", "data"):
            seq = data.get(key)
            if isinstance(seq, list) and seq and isinstance(seq[0], dict):
                return seq[0]
        return data
    return {}
