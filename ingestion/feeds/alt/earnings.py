from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import aiohttp

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

# NASDAQ earnings calendar endpoint (public, no auth required)
_NASDAQ_CALENDAR_URL = (
    "https://api.nasdaq.com/api/calendar/earnings"
    "?date={date}&dateRange=custom&startdate={start}&enddate={end}&limit=200&offset=0"
)


class EarningsRestFeed(RestConnector):
    """Polls the NASDAQ earnings calendar for upcoming earnings events.

    Fetches today's earnings announcements and emits one
    ``RawEvent(kind=EventKind.EARNINGS)`` per row.

    Parameters
    ----------
    config:
        Connector configuration. ``config.symbols`` can be used to filter
        results; an empty list passes all symbols through.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        days_before: int | None = 7,
        days_after: int | None = 7,
    ) -> None:
        super().__init__(config)
        # FeedConfig.days_before is a generic top-level field defaulting to
        # None; BaseConnector.from_dict forwards it unconditionally whenever
        # a feed's YAML entry omits it, silently overriding this default.
        self._days_before = days_before if days_before is not None else 7
        self._days_after = days_after if days_after is not None else 7
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(
            headers={
                "User-Agent": "Mozilla/5.0 (compatible; ingestion-service/0.1)",
                "Accept": "application/json, text/plain, */*",
            }
        )

    async def on_disconnect(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if self._session is None:
            return []
        today = datetime.now(UTC)
        start = (today - timedelta(days=self._days_before)).strftime("%Y-%m-%d")
        end = (today + timedelta(days=self._days_after)).strftime("%Y-%m-%d")
        url = _NASDAQ_CALENDAR_URL.format(date=today.strftime("%Y-%m-%d"), start=start, end=end)
        try:
            async with self._session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status != 200:
                    logger.warning("NASDAQ earnings API returned HTTP %d", resp.status)
                    return []
                data = await resp.json(content_type=None)
                rows: list[dict[str, Any]] = data.get("data", {}).get("rows", []) or []
                if self.config.symbols:
                    symbol_set = set(self.config.symbols)
                    rows = [r for r in rows if r.get("symbol") in symbol_set]
                return rows
        except Exception:
            logger.exception("Error fetching NASDAQ earnings calendar")
            return []

    def parse_event(self, raw: Any) -> RawEvent:
        item: dict[str, Any] = raw
        symbol = str(item.get("symbol", item.get("companyshortname", "")))
        date_str = str(item.get("reportDate", item.get("time", "")))
        try:
            occurred_at = datetime.fromisoformat(date_str)
            if occurred_at.tzinfo is None:
                occurred_at = occurred_at.replace(tzinfo=UTC)
        except ValueError:
            occurred_at = datetime.now(UTC)

        payload = json.dumps(item, default=str).encode()
        sha = sha256_bytes(payload)

        return RawEvent(
            idempotency_key=compute_key(
                source="nasdaq",
                dataset="earnings",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="nasdaq",
            dataset="earnings",
            symbol=symbol,
            kind=EventKind.EARNINGS,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
        )
