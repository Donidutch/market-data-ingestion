from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from ingestion.connectors.websocket import WebSocketConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes
from ingestion.feeds.alpaca._constants import WS_URL_LIVE, WS_URL_PAPER

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)

_QUOTE_MAP = {
    "S": "symbol",
    "ax": "ask_exchange",
    "ap": "ask_price",
    "as": "ask_size",
    "bx": "bid_exchange",
    "bp": "bid_price",
    "bs": "bid_size",
    "c": "conditions",
    "t": "timestamp",
    "z": "tape",
}


def _normalize_quote(raw: dict[str, Any]) -> dict[str, Any]:
    return {_QUOTE_MAP.get(k, k): v for k, v in raw.items()}


class AlpacaQuotesWsFeed(WebSocketConnector):
    """Alpaca Markets real-time NBBO quote feed over WebSocket.

    Subscribes to quote events (``T: "q"``) for the configured symbols.
    Each quote message is emitted as a ``RawEvent(kind=EventKind.QUOTE)``.

    Parameters
    ----------
    config:
        Connector configuration. ``config.symbols`` lists tickers to subscribe.
    api_key:
        Alpaca API key.
    secret_key:
        Alpaca secret key.
    paper:
        Use the paper-trading test endpoint when ``True``.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        api_key: str = "",
        secret_key: str = "",
        paper: bool = False,
    ) -> None:
        super().__init__(config)
        self._api_key = api_key
        self._secret_key = secret_key
        self._paper = paper

    @property
    def ws_url(self) -> str:
        return WS_URL_PAPER if self._paper else WS_URL_LIVE

    def build_subscribe_message(self) -> dict[str, Any] | None:
        if not self.config.symbols:
            return None
        return {"action": "subscribe", "quotes": self.config.symbols}

    def build_auth_message(self) -> dict[str, Any] | None:
        if not self._api_key or not self._secret_key:
            logger.warning("AlpacaQuotesWsFeed missing api_key/secret_key; auth message not sent")
            return None
        return {
            "action": "auth",
            "key": self._api_key,
            "secret": self._secret_key,
        }

    def parse_message(self, msg: list[Any] | dict[str, Any] | str) -> RawEvent | None:
        if isinstance(msg, str):
            try:
                msg = json.loads(msg)
            except Exception:
                return None

        messages: list[Any] = msg if isinstance(msg, list) else [msg]
        for item in messages:
            if not isinstance(item, dict):
                continue
            if item.get("T") != "q":
                continue
            return self._to_raw_event(item)
        return None

    def _to_raw_event(self, item: dict[str, Any]) -> RawEvent:
        normalized = _normalize_quote(item)
        symbol = str(normalized.get("symbol", ""))

        ts_str = str(normalized.get("timestamp", ""))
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
                dataset="quotes",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="alpaca",
            dataset="quotes",
            symbol=symbol,
            kind=EventKind.QUOTE,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
        )
