from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import aiohttp

from ingestion.connectors.rest import HistoricalRestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes
from ingestion.feeds.alpaca._normalizer import normalize_bar

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig
    from ingestion.core.checkpoints import SQLiteCheckpointStore

logger = logging.getLogger(__name__)

_BARS_URL = "https://data.alpaca.markets/v2/stocks/{symbol}/bars"


class AlpacaHistoricalBarsFeed(HistoricalRestConnector):
    """Paginated REST backfill of Alpaca historical OHLCV bars.

    Fetches bars for each configured symbol using Alpaca's Data API v2.
    Resumes from the last saved checkpoint on restart so interrupted
    backfills continue from where they left off.

    Cursor shape stored per symbol: ``{"__symbol_index__": N, "pt_SYM": "token"}``

    Parameters
    ----------
    config:
        Connector configuration. ``config.symbols`` lists tickers to backfill.
    checkpoints:
        Checkpoint store for persisting page cursors across restarts.
    api_key:
        Alpaca API key (APCA-API-KEY-ID header).
    secret_key:
        Alpaca secret key (APCA-API-SECRET-KEY header).
    timeframe:
        Bar timeframe accepted by the API, e.g. ``"1Min"``, ``"1Hour"``,
        ``"1Day"``.
    start:
        ISO-8601 start datetime (inclusive).
    end:
        ISO-8601 end datetime (inclusive). Defaults to now.
    limit:
        Bars per page; capped at 10 000 (API maximum).
    """

    def __init__(
        self,
        config: ConnectorConfig,
        checkpoints: SQLiteCheckpointStore,
        *,
        api_key: str = "",
        secret_key: str = "",
        timeframe: str = "1Day",
        start: str | None = None,
        end: str | None = None,
        limit: int = 1000,
        page_delay_s: float = 0.2,
    ) -> None:
        super().__init__(config, checkpoints, page_delay_s=page_delay_s)
        self._api_key = api_key
        self._secret_key = secret_key
        self._timeframe = timeframe
        self._start = start
        self._end = end
        self._limit = min(limit, 10_000)
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(
            headers={
                "APCA-API-KEY-ID": self._api_key,
                "APCA-API-SECRET-KEY": self._secret_key,
            }
        )

    async def on_disconnect(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self, cursor: dict[str, Any]) -> list[Any]:
        """Fetch one page for the current symbol in the cursor."""
        if self._session is None:
            return []

        symbol_idx: int = cursor.get("__symbol_index__", 0)
        if symbol_idx >= len(self.config.symbols):
            return []

        symbol = self.config.symbols[symbol_idx]
        page_token: str | None = cursor.get(f"pt_{symbol}")

        params: dict[str, Any] = {
            "timeframe": self._timeframe,
            "limit": self._limit,
            "adjustment": "all",
            "feed": "iex",
        }
        if self._start and page_token is None:
            params["start"] = self._start
        if self._end:
            params["end"] = self._end
        if page_token:
            params["page_token"] = page_token

        url = _BARS_URL.format(symbol=symbol)
        try:
            async with self._session.get(
                url, params=params, timeout=aiohttp.ClientTimeout(total=30)
            ) as resp:
                if resp.status == 422:
                    logger.warning("Alpaca historical bars: 422 for %s — skipping symbol", symbol)
                    return [{"__advance_symbol__": True, "__symbol__": symbol}]
                if resp.status != 200:
                    logger.warning(
                        "Alpaca historical bars API HTTP %d for %s", resp.status, symbol
                    )
                    return []
                data: dict[str, Any] = await resp.json(content_type=None)
                bars: list[dict[str, Any]] = data.get("bars") or []
                next_token: str | None = data.get("next_page_token")

                for bar in bars:
                    bar["__symbol__"] = symbol

                if not bars or next_token is None:
                    bars.append({"__advance_symbol__": True, "__symbol__": symbol})
                else:
                    bars.append({"__next_page_token__": next_token, "__symbol__": symbol})
                return bars
        except Exception:
            logger.exception("Error fetching Alpaca historical bars for %s", symbol)
            return []

    def parse_event(self, raw: Any) -> RawEvent:
        item: dict[str, Any] = raw
        symbol = str(item.get("__symbol__", ""))
        normalized = normalize_bar({k: v for k, v in item.items() if not k.startswith("__")})
        normalized["symbol"] = symbol

        ts_str = str(normalized.get("timestamp", normalized.get("t", "")))
        try:
            occurred_at = datetime.fromisoformat(ts_str)
            if occurred_at.tzinfo is None:
                occurred_at = occurred_at.replace(tzinfo=UTC)
        except ValueError:
            occurred_at = datetime.now(UTC)

        payload = json.dumps(normalized, default=str).encode()
        sha = sha256_bytes(payload)

        return RawEvent(
            idempotency_key=compute_key(
                source="alpaca",
                dataset=f"bars_{self._timeframe.lower()}",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="alpaca",
            dataset=f"bars_{self._timeframe.lower()}",
            symbol=symbol,
            kind=EventKind.BAR,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
        )

    def next_cursor(self, page: list[Any]) -> dict[str, Any] | None:
        if not page:
            return None

        sentinel = page[-1] if isinstance(page[-1], dict) else {}
        symbol = str(sentinel.get("__symbol__", ""))
        symbol_idx = self._symbol_index(symbol)

        if sentinel.get("__advance_symbol__"):
            next_idx = symbol_idx + 1
            if next_idx >= len(self.config.symbols):
                return None  # all symbols exhausted
            return {"__symbol_index__": next_idx}

        if "__next_page_token__" in sentinel:
            return {
                "__symbol_index__": symbol_idx,
                f"pt_{symbol}": sentinel["__next_page_token__"],
            }

        return None

    def _symbol_index(self, symbol: str) -> int:
        try:
            return self.config.symbols.index(symbol)
        except ValueError:
            return 0
