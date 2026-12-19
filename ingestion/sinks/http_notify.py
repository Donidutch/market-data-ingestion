"""HTTP notify sink — posts events to the trading gateway."""

from __future__ import annotations

import json
import logging
import time
from typing import TYPE_CHECKING, Any

from ingestion.domain.events import EventKind
from ingestion.sinks.base import SinkBase

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent

logger = logging.getLogger(__name__)


class HttpNotifySink(SinkBase):
    """Best-effort HTTP POST to trading gateway for alt-data events.

    Forwards QUOTE, NEWS, EARNINGS, and TRANSCRIPT events unconditionally.
    BAR forwarding is opt-in via ``forward_bars=True`` — useful when the
    trading engine is configured with ``type: ingestion_bridge`` and should
    receive bars from here rather than opening its own feed connection.
    """

    _NOTIFY_KINDS = frozenset(
        {EventKind.QUOTE, EventKind.NEWS, EventKind.EARNINGS, EventKind.TRANSCRIPT}
    )

    def __init__(
        self,
        *,
        gateway_url: str = "http://localhost:8000",
        api_key: str = "",
        timeout: float = 5.0,
        forward_bars: bool = False,
        circuit_threshold: int = 3,
        circuit_cooldown: float = 30.0,
    ) -> None:
        self._gateway_url = gateway_url.rstrip("/")
        self._api_key = api_key
        self._timeout = timeout
        self._forward_bars = forward_bars
        # Circuit breaker: once the gateway has failed ``circuit_threshold``
        # times in a row we stop attempting POSTs (and stop logging) for
        # ``circuit_cooldown`` seconds, then probe once. Without this a
        # high-rate feed emits one failed connection + one log line per event
        # whenever the gateway is down — i.e. millions of them.
        self._circuit_threshold = max(1, circuit_threshold)
        self._circuit_cooldown = circuit_cooldown
        self._consecutive_failures = 0
        self._circuit_open_until = 0.0
        self._suppressed = 0
        self._endpoint_map: dict[EventKind, str] = {
            EventKind.BAR: "/engine/bar-notify",
            EventKind.QUOTE: "/engine/quote-notify",
            EventKind.NEWS: "/engine/news-notify",
            EventKind.EARNINGS: "/engine/earnings-notify",
            EventKind.TRANSCRIPT: "/engine/transcript-notify",
        }

    @property
    def name(self) -> str:
        return "http_notify"

    async def write(self, event: RawEvent) -> None:
        if event.kind == EventKind.BAR and not self._forward_bars:
            return
        if event.kind not in self._NOTIFY_KINDS and event.kind != EventKind.BAR:
            return

        # Circuit open: the gateway is known-down, skip silently until cooldown.
        if self._circuit_open_until and time.monotonic() < self._circuit_open_until:
            self._suppressed += 1
            return

        endpoint = self._endpoint_map[event.kind]
        payload = self._build_payload(event)
        if payload is None:
            return

        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self._api_key:
            headers["X-API-Key"] = self._api_key

        try:
            import httpx

            async with httpx.AsyncClient(timeout=self._timeout) as client:
                resp = await client.post(
                    f"{self._gateway_url}{endpoint}",
                    json=payload,
                    headers=headers,
                )
        except Exception as exc:
            self._on_unreachable(endpoint, exc)
            return

        # A response arrived — the gateway is reachable; clear breaker state.
        self._on_reachable()
        if resp.status_code == 503:
            # Gateway is up but engine/bus not running (API-only mode) — expected.
            logger.debug("notify %s skipped: 503 engine not running", endpoint)
        elif resp.status_code >= 300:
            logger.warning(
                "notify %s failed: %d %s",
                endpoint,
                resp.status_code,
                resp.text[:200],
            )

    def _on_reachable(self) -> None:
        """A response arrived — reset the breaker and report any recovery."""
        if not (self._consecutive_failures or self._circuit_open_until):
            return
        if self._suppressed:
            logger.info(
                "Trading gateway reachable again — resumed notify "
                "(suppressed %d events while it was down)",
                self._suppressed,
            )
        self._consecutive_failures = 0
        self._circuit_open_until = 0.0
        self._suppressed = 0

    def _on_unreachable(self, endpoint: str, exc: Exception) -> None:
        """A connection attempt failed — count it and trip the breaker at the threshold."""
        self._consecutive_failures += 1
        if self._consecutive_failures < self._circuit_threshold:
            logger.info("Trading gateway unreachable for %s: %s", endpoint, exc)
            return
        suppressed = self._suppressed
        self._suppressed = 0
        self._circuit_open_until = time.monotonic() + self._circuit_cooldown
        if suppressed:
            logger.warning(
                "Trading gateway still unreachable for %s: %s — notify paused "
                "%.0fs more (suppressed %d events)",
                endpoint,
                exc,
                self._circuit_cooldown,
                suppressed,
            )
        else:
            logger.warning(
                "Trading gateway unreachable for %s: %s — pausing notify %.0fs",
                endpoint,
                exc,
                self._circuit_cooldown,
            )

    async def close(self) -> None:
        pass

    def health(self) -> dict[str, object]:
        open_now = bool(self._circuit_open_until) and time.monotonic() < self._circuit_open_until
        if open_now:
            detail = f"circuit OPEN · {self._suppressed} suppressed"
        elif self._consecutive_failures:
            detail = f"{self._consecutive_failures} recent failures"
        else:
            detail = "ok"
        return {"name": self.name, "ok": not open_now, "detail": detail}

    def _build_payload(self, event: RawEvent) -> dict[str, Any] | None:
        try:
            data = json.loads(event.payload)
        except (json.JSONDecodeError, UnicodeDecodeError):
            logger.warning("Cannot decode payload for %s", event.idempotency_key)
            return None

        if event.kind == EventKind.BAR:
            return {
                "items": [
                    {
                        "symbol": data.get("symbol", event.symbol),
                        "ts": data.get("timestamp", event.occurred_at.isoformat()),
                        "open": str(data["open"]),
                        "high": str(data["high"]),
                        "low": str(data["low"]),
                        "close": str(data["close"]),
                        "volume": str(data["volume"]),
                    }
                ]
            }

        if event.kind == EventKind.NEWS:
            symbols = data.get("symbols", [event.symbol])
            headline = data.get("headline") or data.get("title", "")
            url = data.get("source_url") or data.get("url") or data.get("link", "")
            if not headline:
                return None
            return {
                "items": [
                    {
                        "symbol": sym,
                        "headline": headline,
                        "source": data.get("source", event.source),
                        "url": url,
                        "timestamp": event.occurred_at.isoformat(),
                        "sentiment": data.get("sentiment", 0.0),
                    }
                    for sym in symbols
                ]
            }

        if event.kind == EventKind.QUOTE:
            bid_raw = data.get("bid_price", data.get("bid"))
            ask_raw = data.get("ask_price", data.get("ask"))
            if bid_raw in (None, "", "None") or ask_raw in (None, "", "None"):
                logger.debug(
                    "Skipping quote notify for %s: no live bid/ask (bid=%r ask=%r)"
                    " — market closed?",
                    data.get("symbol", event.symbol),
                    bid_raw,
                    ask_raw,
                )
                return None
            bid_size = data.get("bid_size")
            ask_size = data.get("ask_size")
            return {
                "items": [
                    {
                        "symbol": data.get("symbol", event.symbol),
                        "ts": data.get("timestamp", event.occurred_at.isoformat()),
                        "bid": str(bid_raw),
                        "ask": str(ask_raw),
                        "bid_size": str(0 if bid_size in (None, "", "None") else bid_size),
                        "ask_size": str(0 if ask_size in (None, "", "None") else ask_size),
                    }
                ]
            }

        if event.kind == EventKind.EARNINGS:
            return {
                "items": [
                    {
                        "symbol": data.get("symbol", event.symbol),
                        "earnings_date": data.get("earnings_date", event.occurred_at.isoformat()),
                        "eps_estimate": data.get("eps_estimate"),
                        "eps_actual": data.get("eps_actual"),
                        "revenue_estimate": data.get("revenue_estimate"),
                        "revenue_actual": data.get("revenue_actual"),
                        "fiscal_period": data.get("fiscal_period"),
                        "time_of_day": data.get("time_of_day"),
                    }
                ]
            }

        if event.kind == EventKind.TRANSCRIPT:
            return {
                "items": [
                    {
                        "symbol": data.get("symbol", event.symbol),
                        "quarter": data.get("quarter", ""),
                        "title": data.get("title", ""),
                        "full_text": data.get("full_text", ""),
                        "source": event.source,
                        "timestamp": event.occurred_at.isoformat(),
                    }
                ]
            }

        return None
