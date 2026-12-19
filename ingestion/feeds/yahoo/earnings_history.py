"""Historical earnings-surprise connector — actual vs. estimate EPS per quarter.

Unlike ``earnings_rest`` (NASDAQ's forward-looking calendar of upcoming
earnings dates), this pulls yfinance's ``get_earnings_dates()`` — actual
reported EPS alongside the estimate for each past quarter, which is what
downstream alt-data consumers (``latest_earnings()``) actually need to show
"beat/miss" history instead of an empty forward calendar.

Register with type key: ``yahoo_earnings_history_rest``
"""

from __future__ import annotations

import json
import logging
import math
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)


class YahooEarningsHistoryRestFeed(RestConnector):
    """Polls yfinance for each symbol's historical actual/estimate EPS per quarter.

    Parameters
    ----------
    config:
        Standard connector config. ``config.symbols`` lists tickers to poll.
    limit:
        Max past quarters to keep per symbol (yfinance default order is
        newest-first).
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        limit: int = 20,
    ) -> None:
        super().__init__(config)
        self._limit = limit

    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def fetch_page(self) -> list[dict[str, Any]]:
        import asyncio

        results: list[dict[str, Any]] = []
        for symbol in self.config.symbols:
            rows = await asyncio.to_thread(_fetch_symbol_history, symbol, self._limit)
            results.extend(rows)
        return results

    def parse_event(self, raw: Any) -> RawEvent:
        item: dict[str, Any] = raw
        symbol = str(item.get("symbol", ""))
        occurred_at_str = str(item.get("occurred_at", ""))
        try:
            occurred_at = datetime.fromisoformat(occurred_at_str)
        except ValueError:
            occurred_at = datetime.now(UTC)

        payload = json.dumps(item, default=str).encode()
        sha = sha256_bytes(payload)

        return RawEvent(
            idempotency_key=compute_key(
                source="yahoo",
                dataset="earnings_history",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="yahoo",
            dataset="earnings_history",
            symbol=symbol,
            kind=EventKind.EARNINGS,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
        )


def _fetch_symbol_history(symbol: str, limit: int) -> list[dict[str, Any]]:
    """Blocking yfinance call — run via asyncio.to_thread."""
    try:
        import yfinance as yf

        earnings_dates = yf.Ticker(symbol).get_earnings_dates(limit=limit)
    except Exception:
        logger.warning("yfinance earnings history fetch failed for %s", symbol, exc_info=True)
        return []

    if earnings_dates is None or earnings_dates.empty:
        return []

    rows: list[dict[str, Any]] = []
    for ts, row in earnings_dates.sort_index().iterrows():
        actual = row.get("Reported EPS")
        estimate = row.get("EPS Estimate")
        if actual is None or estimate is None:
            continue
        try:
            actual_f, estimate_f = float(actual), float(estimate)
        except (TypeError, ValueError):
            continue
        if math.isnan(actual_f) or math.isnan(estimate_f):
            # Future quarter already on the calendar (estimate only) or a gap
            # in yfinance's data — not a reported result, skip it.
            continue

        to_pydatetime = getattr(ts, "to_pydatetime", None)
        occurred = to_pydatetime() if callable(to_pydatetime) else ts
        if isinstance(occurred, datetime):
            if occurred.tzinfo is None:
                occurred = occurred.replace(tzinfo=UTC)
        else:
            occurred = datetime.now(UTC)
        quarter_date = occurred.date() if isinstance(occurred, datetime) else date.today()
        q = (quarter_date.month - 1) // 3 + 1
        quarter_label = f"{quarter_date.year}Q{q}"

        rows.append(
            {
                "symbol": symbol,
                "occurred_at": occurred.isoformat(),
                "quarter": quarter_label,
                "epsActual": actual_f,
                "epsEstimate": estimate_f,
            }
        )
    return rows
