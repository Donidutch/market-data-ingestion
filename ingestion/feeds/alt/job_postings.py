"""Job-postings velocity connector (Adzuna API).

Tracks hiring velocity as a fundamental signal: a rising open-postings count
often precedes revenue growth. Uses the Adzuna jobs API (free tier with
``app_id`` + ``app_key``). Without credentials the feed degrades gracefully.

Config maps tickers to employer names via ``company_map``:
    company_map: {AAPL: "Apple", NVDA: "NVIDIA"}

Register with type key: ``job_postings_rest``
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

_BASE_URL = "https://api.adzuna.com/v1/api/jobs/{country}/search/1"


class JobPostingsRestFeed(RestConnector):
    """Polls Adzuna for open-posting counts per tracked company.

    Parameters
    ----------
    config:
        Standard connector config. ``config.poll_interval_s`` defaults to
        43200 s (12 h) — job counts move on a daily cadence.
    app_id, app_key:
        Adzuna credentials (free tier). Skips fetches when either is empty.
    country:
        Adzuna country code (default ``us``).
    company_map:
        Mapping of ticker → employer name to query.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        app_id: str = "",
        app_key: str = "",
        country: str = "us",
        company_map: dict[str, str] | None = None,
    ) -> None:
        super().__init__(config)
        self._app_id = app_id
        self._app_key = app_key
        self._country = country
        self._company_map = company_map or {}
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
        if not (self._app_id and self._app_key):
            logger.warning("JobPostingsRestFeed: missing app_id/app_key — skipping fetch")
            return []
        if not self._session or not self._company_map:
            return []

        results: list[dict[str, Any]] = []
        for symbol, company in self._company_map.items():
            row = await self._fetch_company(symbol, company)
            if row:
                results.append(row)
        return results

    async def _fetch_company(self, symbol: str, company: str) -> dict[str, Any] | None:
        if not self._session:
            return None
        url = _BASE_URL.format(country=self._country)
        try:
            async with self._session.get(
                url,
                params={
                    "app_id": self._app_id,
                    "app_key": self._app_key,
                    "what": company,
                    "content-type": "application/json",
                },
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                if resp.status != 200:
                    logger.warning("Adzuna HTTP %d for %s", resp.status, company)
                    return None
                data = await resp.json(content_type=None)
        except Exception:
            logger.warning("Adzuna fetch failed for %s", company, exc_info=True)
            return None

        if not isinstance(data, dict):
            return None
        return {
            "symbol": symbol,
            "company": company,
            "posting_count": int(data.get("count", 0)),
            "country": self._country,
            "mean_salary": data.get("mean"),
        }

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol = str(raw.get("symbol", ""))
        now = datetime.now(UTC)
        payload = json.dumps(
            {
                "symbol": symbol,
                "company": raw.get("company", ""),
                "posting_count": raw.get("posting_count", 0),
                "country": raw.get("country", ""),
                "mean_salary": raw.get("mean_salary"),
                "source": "adzuna",
                "as_of": now.isoformat(),
            },
            default=str,
        ).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="adzuna",
            dataset="job_postings",
            symbol=symbol,
            occurred_at=now,
            payload_sha256=sha,
        )
        return RawEvent(
            idempotency_key=key,
            source="adzuna",
            dataset="job_postings",
            symbol=symbol,
            kind=EventKind.JOB_POSTINGS,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
        )
