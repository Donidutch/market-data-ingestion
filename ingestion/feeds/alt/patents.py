"""Patent filings connector (USPTO via PatentsView API).

Queries the PatentsView API for recently granted patents assigned to tracked
companies and emits PATENT events. The v1 search endpoint requires a free API
key (``X-Api-Key``); without one the feed degrades gracefully (logs + skips).

Config maps tickers to assignee organization names via ``assignee_map``:
    assignee_map: {AAPL: "Apple Inc.", MSFT: "Microsoft Technology Licensing"}

Register with type key: ``patents_rest``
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

_DEFAULT_API_URL = "https://search.patentsview.org/api/v1/patent/"


class PatentsRestFeed(RestConnector):
    """Polls PatentsView for recent patents by assignee organization.

    Parameters
    ----------
    config:
        Standard connector config. ``config.poll_interval_s`` defaults to
        86400 s (daily) — patent grants publish weekly.
    api_key:
        PatentsView API key. Skips fetches when empty.
    assignee_map:
        Mapping of ticker → assignee organization name to query.
    api_url:
        Override the PatentsView endpoint (default: v1 search).
    max_per_assignee:
        Max patents kept per assignee per poll (newest first).
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        api_key: str = "",
        assignee_map: dict[str, str] | None = None,
        api_url: str = _DEFAULT_API_URL,
        max_per_assignee: int = 20,
    ) -> None:
        super().__init__(config)
        self._api_key = api_key
        self._assignee_map = assignee_map or {}
        self._api_url = api_url
        self._max_per_assignee = max_per_assignee
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        headers = {"Accept": "application/json", "User-Agent": "ingestion-service/0.1"}
        if self._api_key:
            headers["X-Api-Key"] = self._api_key
        self._session = aiohttp.ClientSession(headers=headers)

    async def on_disconnect(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if not self._api_key:
            logger.warning("PatentsRestFeed: no api_key — skipping fetch")
            return []
        if not self._session or not self._assignee_map:
            return []

        results: list[dict[str, Any]] = []
        for symbol, org in self._assignee_map.items():
            results.extend(await self._fetch_assignee(symbol, org))
        return results

    async def _fetch_assignee(self, symbol: str, org: str) -> list[dict[str, Any]]:
        if not self._session:
            return []
        query = json.dumps({"assignees.assignee_organization": org})
        fields = json.dumps(["patent_id", "patent_title", "patent_date", "patent_type"])
        opts = json.dumps({"size": self._max_per_assignee})
        sort = json.dumps([{"patent_date": "desc"}])
        try:
            async with self._session.get(
                self._api_url,
                params={"q": query, "f": fields, "o": opts, "s": sort},
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                if resp.status != 200:
                    logger.warning("PatentsView HTTP %d for %s", resp.status, org)
                    return []
                data = await resp.json(content_type=None)
        except Exception:
            logger.warning("PatentsView fetch failed for %s", org, exc_info=True)
            return []

        patents = data.get("patents", []) if isinstance(data, dict) else []
        out: list[dict[str, Any]] = []
        for p in patents:
            out.append(
                {
                    "symbol": symbol,
                    "assignee": org,
                    "patent_number": str(p.get("patent_id", "")),
                    "title": str(p.get("patent_title", "")),
                    "grant_date": str(p.get("patent_date", "")),
                    "filing_date": str(p.get("patent_earliest_application_date", "")),
                    "patent_type": str(p.get("patent_type", "")),
                }
            )
        return out

    def parse_event(self, raw: dict[str, Any]) -> RawEvent:
        symbol = str(raw.get("symbol", ""))
        now = datetime.now(UTC)
        grant_date = raw.get("grant_date", "")
        try:
            occurred_at = (
                datetime.fromisoformat(grant_date).replace(tzinfo=UTC) if grant_date else now
            )
        except ValueError:
            occurred_at = now

        payload = json.dumps(raw, default=str).encode()
        sha = sha256_bytes(payload)
        key = compute_key(
            source="patentsview",
            dataset="patents",
            symbol=symbol,
            occurred_at=occurred_at,
            payload_sha256=sha,
            vendor_event_id=raw.get("patent_number"),
        )
        return RawEvent(
            idempotency_key=key,
            source="patentsview",
            dataset="patents",
            symbol=symbol,
            kind=EventKind.PATENT,
            occurred_at=occurred_at,
            received_at=now,
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=raw.get("patent_number"),
        )
