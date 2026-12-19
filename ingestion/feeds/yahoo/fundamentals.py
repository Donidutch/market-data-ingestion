from __future__ import annotations

import asyncio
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

_QUOTE_SUMMARY_URL = "https://query1.finance.yahoo.com/v10/finance/quoteSummary/{symbol}"
_USER_AGENT = "Mozilla/5.0 (compatible; ingestion-bot/1.0)"

_DEFAULT_MODULES: tuple[str, ...] = (
    "summaryDetail",
    "financialData",
    "defaultKeyStatistics",
    "assetProfile",
    "price",
    "earnings",
)


class YahooFundamentalsRestFeed(RestConnector):
    """Polls Yahoo Finance quoteSummary endpoint for fundamentals modules.

    Emits one ``RawEvent(kind=RAW, dataset="fundamentals")`` per symbol per
    poll. Use a long ``poll_interval_seconds`` (e.g. 3600+) — fundamentals
    change slowly.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        modules: list[str] | tuple[str, ...] | None = None,
    ) -> None:
        super().__init__(config)
        self._modules = tuple(modules) if modules else _DEFAULT_MODULES
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(headers={"User-Agent": _USER_AGENT})

    async def on_disconnect(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self) -> list[dict[str, Any]]:
        if self._session is None or not self.config.symbols:
            return []

        modules_param = ",".join(self._modules)
        results: list[dict[str, Any]] = []
        for symbol in self.config.symbols:
            url = _QUOTE_SUMMARY_URL.format(symbol=symbol)
            try:
                async with self._session.get(
                    url,
                    params={"modules": modules_param},
                    timeout=aiohttp.ClientTimeout(total=20),
                ) as resp:
                    if resp.status != 200:
                        logger.debug(
                            "Yahoo quoteSummary HTTP %d for %s, falling back to yfinance",
                            resp.status,
                            symbol,
                        )
                        fallback = await asyncio.to_thread(_yfinance_info, symbol)
                        if fallback:
                            results.append({"symbol": symbol, "modules": fallback})
                        continue
                    data: dict[str, Any] = await resp.json(content_type=None)
            except Exception:
                logger.exception("Error fetching Yahoo fundamentals for %s", symbol)
                continue

            summary = (data.get("quoteSummary") or {}).get("result") or []
            if not summary:
                continue
            results.append({"symbol": symbol, "modules": summary[0]})
        return results

    def parse_event(self, raw: Any) -> RawEvent:
        item: dict[str, Any] = raw
        symbol = str(item.get("symbol", ""))
        occurred_at = datetime.now(UTC)

        normalized = {
            "symbol": symbol,
            "as_of": occurred_at.isoformat(),
            "modules": item.get("modules") or {},
        }
        payload = json.dumps(normalized, default=str).encode()
        sha = sha256_bytes(payload)

        return RawEvent(
            idempotency_key=compute_key(
                source="yahoo",
                dataset="fundamentals",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="yahoo",
            dataset="fundamentals",
            symbol=symbol,
            kind=EventKind.RAW,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
        )


def _yfinance_info(symbol: str) -> dict[str, Any]:
    """Blocking yfinance fallback — run via asyncio.to_thread."""
    try:
        import yfinance as yf

        info = yf.Ticker(symbol).info or {}
        return {"yfinance": info}
    except Exception:
        logger.exception("yfinance fundamentals fetch failed for %s", symbol)
        return {}
