"""
FRED (Federal Reserve Economic Data) poller.
Fetches macro indicators: yield curves, VIX, unemployment, CPI, etc.
Used as regime-detection features.
"""

from __future__ import annotations

import datetime
from decimal import Decimal
from typing import Any, cast

import aiohttp

from ingestion.core.logging import get_logger
from ingestion.domain.events import BarEvent, Event
from ingestion.domain.timeframe import Timeframe as TimeFrame
from ingestion.feeds.base import BaseRESTFeed

log = get_logger(__name__)

BASE_URL = "https://api.stlouisfed.org/fred/series/observations"


class FREDPoller(BaseRESTFeed):
    def __init__(self, cfg: dict[str, Any]) -> None:
        super().__init__(
            name="fred",
            poll_interval=cfg.get("poll_interval_s", 86400),
            enabled=cfg.get("enabled", True),
        )
        self.api_key = cfg.get("api_key", "")
        self.series_ids: list[str] = list(cfg.get("series", []))
        self._session: aiohttp.ClientSession | None = None

    async def _poll(self) -> None:
        if not self._session:
            self._session = aiohttp.ClientSession()

        for series_id in self.series_ids:
            try:
                params = {
                    "series_id": series_id,
                    "api_key": self.api_key,
                    "file_type": "json",
                    "sort_order": "desc",
                    "limit": "1",
                }
                async with self._session.get(BASE_URL, params=params) as resp:
                    data = await resp.json()

                obs = data.get("observations", [])
                if not obs:
                    continue

                latest = obs[0]
                value = latest.get("value", ".")
                if value == ".":
                    continue

                await self.emit(
                    cast(
                        "Event",
                        BarEvent(
                            symbol=f"FRED:{series_id}",
                            timestamp=datetime.datetime.now(datetime.UTC),
                            interval=TimeFrame.D1.value,
                            close=Decimal(value),
                            open=Decimal(value),
                            high=Decimal(value),
                            low=Decimal(value),
                            volume=Decimal(0),
                        ),
                    )
                )
            except Exception:
                log.exception("fred_fetch_error", series=series_id)

    async def _cleanup(self) -> None:
        if self._session:
            await self._session.close()
