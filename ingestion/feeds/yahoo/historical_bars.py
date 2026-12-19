from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import aiohttp

from ingestion.connectors.rest import HistoricalRestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig
    from ingestion.core.checkpoints import SQLiteCheckpointStore

logger = logging.getLogger(__name__)

_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
_USER_AGENT = "Mozilla/5.0 (compatible; ingestion-bot/1.0)"


class YahooHistoricalBarsFeed(HistoricalRestConnector):
    """Yahoo Finance historical OHLCV bars via the v8 chart endpoint.

    Iterates over configured symbols and emits one ``RawEvent(kind=BAR)`` per
    bar. Yahoo's chart endpoint does not paginate — a single request returns
    the full range — so the cursor only tracks symbol progress.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        checkpoints: SQLiteCheckpointStore,
        *,
        interval: str = "1d",
        range: str = "1mo",
        start: str | int | None = None,
        end: str | int | None = None,
        page_delay_s: float = 0.2,
    ) -> None:
        super().__init__(config, checkpoints, page_delay_s=page_delay_s)
        self._interval = interval
        self._range = range
        self._start = start
        self._end = end
        self._session: aiohttp.ClientSession | None = None

    async def on_connect(self) -> None:
        self._session = aiohttp.ClientSession(headers={"User-Agent": _USER_AGENT})

    async def on_disconnect(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def fetch_page(self, cursor: dict[str, Any]) -> list[Any]:
        if self._session is None:
            return []

        symbol_idx: int = cursor.get("__symbol_index__", 0)
        if symbol_idx >= len(self.config.symbols):
            return []

        symbol = self.config.symbols[symbol_idx]
        params: dict[str, Any] = {"interval": self._interval}
        if self._start is not None and self._end is not None:
            params["period1"] = _to_epoch(self._start)
            params["period2"] = _to_epoch(self._end)
        else:
            params["range"] = self._range
        params["includePrePost"] = "true"
        url = _CHART_URL.format(symbol=symbol)
        try:
            async with self._session.get(
                url, params=params, timeout=aiohttp.ClientTimeout(total=30)
            ) as resp:
                if resp.status != 200:
                    logger.warning("Yahoo chart API HTTP %d for %s", resp.status, symbol)
                    return [{"__advance_symbol__": True, "__symbol__": symbol}]
                data: dict[str, Any] = await resp.json(content_type=None)
        except Exception:
            logger.exception("Error fetching Yahoo chart for %s", symbol)
            return [{"__advance_symbol__": True, "__symbol__": symbol}]

        bars = _parse_chart(data, symbol)
        bars.append({"__advance_symbol__": True, "__symbol__": symbol})
        return bars

    def parse_event(self, raw: Any) -> RawEvent:
        item: dict[str, Any] = raw
        symbol = str(item.get("symbol", item.get("__symbol__", "")))

        ts_raw = item.get("timestamp")
        try:
            if isinstance(ts_raw, int | float):
                occurred_at = datetime.fromtimestamp(float(ts_raw), tz=UTC)
            else:
                occurred_at = datetime.fromisoformat(str(ts_raw))
                if occurred_at.tzinfo is None:
                    occurred_at = occurred_at.replace(tzinfo=UTC)
        except (ValueError, TypeError):
            occurred_at = datetime.now(UTC)

        clean = {k: v for k, v in item.items() if not k.startswith("__")}
        payload = json.dumps(clean, default=str).encode()
        sha = sha256_bytes(payload)
        dataset = f"bars_{self._interval}"

        return RawEvent(
            idempotency_key=compute_key(
                source="yahoo",
                dataset=dataset,
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="yahoo",
            dataset=dataset,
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
        if not sentinel.get("__advance_symbol__"):
            return None
        symbol = str(sentinel.get("__symbol__", ""))
        try:
            idx = self.config.symbols.index(symbol)
        except ValueError:
            return None
        next_idx = idx + 1
        if next_idx >= len(self.config.symbols):
            return None
        return {"__symbol_index__": next_idx}


def _to_epoch(value: str | int | float) -> int:
    if isinstance(value, int | float):
        return int(value)
    try:
        dt = datetime.fromisoformat(str(value))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return int(dt.timestamp())
    except ValueError:
        return int(value)


def _parse_chart(data: dict[str, Any], symbol: str) -> list[dict[str, Any]]:
    """Flatten Yahoo's chart JSON into per-timestamp bar dicts."""
    bars: list[dict[str, Any]] = []
    chart = data.get("chart") or {}
    results = chart.get("result") or []
    if not results:
        return bars

    result = results[0]
    timestamps: list[int] = result.get("timestamp") or []
    indicators = result.get("indicators") or {}
    quotes_list = indicators.get("quote") or []
    if not quotes_list:
        return bars

    quote = quotes_list[0]
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    volumes = quote.get("volume") or []

    adj_close: list[float | None] = []
    adj_block = indicators.get("adjclose") or []
    if adj_block:
        adj_close = adj_block[0].get("adjclose") or []

    for i, ts in enumerate(timestamps):
        o = opens[i] if i < len(opens) else None
        c = closes[i] if i < len(closes) else None
        if o is None and c is None:
            continue
        bar: dict[str, Any] = {
            "symbol": symbol,
            "timestamp": ts,
            "open": o,
            "high": highs[i] if i < len(highs) else None,
            "low": lows[i] if i < len(lows) else None,
            "close": c,
            "volume": volumes[i] if i < len(volumes) else None,
        }
        if i < len(adj_close):
            bar["adj_close"] = adj_close[i]
        bars.append(bar)
    return bars
