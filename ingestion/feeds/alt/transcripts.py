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

_AV_URL = (
    "https://www.alphavantage.co/query"
    "?function=EARNINGS_CALL_TRANSCRIPT"
    "&symbol={symbol}&year={year}&quarter={quarter}&apikey={api_key}"
)

_DEFAULT_QUARTERS = [1, 2, 3, 4]


class TranscriptRestFeed(RestConnector):
    """Polls AlphaVantage for earnings call transcripts.

    Cycles through all configured symbols, fetching the most recent
    transcript for each quarter of the current year. Emits one
    ``RawEvent(kind=EventKind.TRANSCRIPT)`` per transcript found.

    Parameters
    ----------
    config:
        Connector configuration. ``config.symbols`` lists tickers to poll.
    api_key:
        AlphaVantage API key. Defaults to ``"demo"`` (rate-limited).
    year:
        Calendar year to fetch. Defaults to current UTC year.
    quarters:
        List of quarters (1-4) to fetch. Defaults to all four.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        api_key: str = "demo",
        year: int | None = None,
        quarters: list[int] | None = None,
    ) -> None:
        super().__init__(config)
        self._api_key = api_key
        self._year = year or datetime.now(UTC).year
        self._quarters = quarters or _DEFAULT_QUARTERS
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession()

    async def on_disconnect(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if self._session is None:
            return []
        results: list[dict[str, Any]] = []
        for symbol in self.config.symbols:
            for quarter in self._quarters:
                item = await self._fetch_one(symbol, quarter)
                if item is not None:
                    results.append(item)
        return results

    async def _fetch_one(self, symbol: str, quarter: int) -> dict[str, Any] | None:
        assert self._session is not None
        url = _AV_URL.format(
            symbol=symbol,
            year=self._year,
            quarter=quarter,
            api_key=self._api_key,
        )
        try:
            async with self._session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status != 200:
                    logger.warning(
                        "AlphaVantage transcript API HTTP %d for %s Q%d",
                        resp.status,
                        symbol,
                        quarter,
                    )
                    return None
                data: dict[str, Any] = await resp.json(content_type=None)
                # Rate-limit or missing data
                if not data.get("transcript"):
                    if "Note" in data or "Information" in data:
                        logger.debug(
                            "AlphaVantage no data for %s Q%d year %d",
                            symbol,
                            quarter,
                            self._year,
                        )
                    return None
                data["_symbol"] = symbol
                data["_quarter"] = quarter
                data["_year"] = self._year
                return data
        except Exception:
            logger.exception("Error fetching AlphaVantage transcript for %s Q%d", symbol, quarter)
            return None

    def parse_event(self, raw: Any) -> RawEvent:
        item: dict[str, Any] = raw
        symbol = str(item.get("_symbol", item.get("symbol", "")))
        year = int(item.get("_year", self._year))
        quarter = int(item.get("_quarter", 1))

        date_str = str(item.get("date", ""))
        try:
            occurred_at = datetime.fromisoformat(date_str)
            if occurred_at.tzinfo is None:
                occurred_at = occurred_at.replace(tzinfo=UTC)
        except ValueError:
            # Synthetic fallback: first day of the quarter
            month = (quarter - 1) * 3 + 1
            occurred_at = datetime(year, month, 1, tzinfo=UTC)

        payload = json.dumps(item, default=str).encode()
        sha = sha256_bytes(payload)
        vendor_id = f"{symbol}_{year}_Q{quarter}"

        return RawEvent(
            idempotency_key=compute_key(
                source="alphavantage",
                dataset="transcripts",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
                vendor_event_id=vendor_id,
            ),
            source="alphavantage",
            dataset="transcripts",
            symbol=symbol,
            kind=EventKind.TRANSCRIPT,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
            vendor_event_id=vendor_id,
        )
