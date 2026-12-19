from __future__ import annotations

import base64
import json
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from ingestion.connectors.websocket import WebSocketConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

_WS_URL = "wss://streamer.finance.yahoo.com/"

try:  # pragma: no cover - optional dependency
    from yahoo_pricing_pb2 import PricingData  # type: ignore[import-not-found]
except Exception:  # pragma: no cover
    PricingData = None


class YahooQuotesWsFeed(WebSocketConnector):
    """Yahoo Finance real-time streamer over WebSocket.

    The streamer publishes base64-encoded protobuf ``PricingData`` frames.
    Without the protobuf schema bundled we pass the raw base64 through as the
    payload — downstream consumers can decode it. If ``yahoo_pricing_pb2`` is
    importable, decoded fields are merged into the payload.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        reconnect_delay_s: float = 2.0,
        sequence_buffer_s: float = 5.0,
    ) -> None:
        super().__init__(
            config,
            reconnect_delay_s=reconnect_delay_s,
            sequence_buffer_s=sequence_buffer_s,
        )

    @property
    def ws_url(self) -> str:
        return _WS_URL

    def build_subscribe_message(self) -> dict[str, Any] | None:
        if not self.config.symbols:
            return None
        return {"subscribe": list(self.config.symbols)}

    def parse_message(self, msg: dict[str, Any] | str) -> RawEvent | None:
        raw_b64: str | None = None
        if isinstance(msg, str):
            raw_b64 = msg
        elif isinstance(msg, dict):
            if "subscribe" in msg or "type" in msg:
                return None
            data = msg.get("data") or msg.get("message")
            if isinstance(data, str):
                raw_b64 = data
        if not raw_b64:
            return None

        decoded: dict[str, Any] = {"raw_b64": raw_b64}
        symbol = ""
        occurred_at = datetime.now(UTC)

        if PricingData is not None:
            try:
                payload_bytes = base64.b64decode(raw_b64)
                pd = PricingData()
                pd.ParseFromString(payload_bytes)
                symbol = str(getattr(pd, "id", ""))
                ts_ms = int(getattr(pd, "time", 0) or 0)
                if ts_ms > 0:
                    occurred_at = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
                decoded.update(
                    {
                        "symbol": symbol,
                        "price": getattr(pd, "price", None),
                        "bid": getattr(pd, "bid", None),
                        "ask": getattr(pd, "ask", None),
                        "bid_size": getattr(pd, "bidSize", None),
                        "ask_size": getattr(pd, "askSize", None),
                        "day_volume": getattr(pd, "dayVolume", None),
                        "exchange": getattr(pd, "exchange", None),
                    }
                )
            except Exception:
                logger.debug("Could not decode Yahoo PricingData frame", exc_info=True)

        decoded.setdefault("symbol", symbol)
        payload = json.dumps(decoded, default=str).encode()
        sha = sha256_bytes(payload)

        return RawEvent(
            idempotency_key=compute_key(
                source="yahoo",
                dataset="quotes_ws",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="yahoo",
            dataset="quotes_ws",
            symbol=symbol,
            kind=EventKind.QUOTE,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
        )
