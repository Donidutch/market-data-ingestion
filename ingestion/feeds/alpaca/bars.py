from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from ingestion.connectors.websocket import WebSocketConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes
from ingestion.feeds.alpaca._constants import WS_URL_LIVE, WS_URL_PAPER
from ingestion.feeds.alpaca._normalizer import normalize_bar

if TYPE_CHECKING:
    from ingestion.connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)


class AlpacaBarsWsFeed(WebSocketConnector):
    """Alpaca Markets real-time OHLCV bar feed over WebSocket.

    Authentication credentials are read from ``ConnectorConfig`` fields
    injected via the extra dict at construction time. Pass ``api_key`` and
    ``secret_key`` in the config's source/dataset or via a subclass.

    The URL switches between live (``iex``) and paper (``test``) based on
    the ``paper`` extra key.

    Parameters
    ----------
    config:
        Connector configuration. Extra keys used:
        ``api_key``, ``secret_key``, ``paper`` (bool-ish string).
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
        return {"action": "subscribe", "bars": self.config.symbols}

    def build_auth_message(self) -> dict[str, Any] | None:
        if not self._api_key or not self._secret_key:
            logger.warning("AlpacaBarsWsFeed missing api_key/secret_key; auth message not sent")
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

        # Alpaca sends a list of messages in one frame
        messages: list[Any] = msg if isinstance(msg, list) else [msg]

        for item in messages:
            if not isinstance(item, dict):
                continue
            if item.get("T") != "b":
                continue
            return self._to_raw_event(item)
        return None

    def extract_sequence(self, event: RawEvent, msg: dict[str, Any] | str) -> int | None:
        if isinstance(msg, list):
            for item in msg:
                if isinstance(item, dict) and item.get("T") == "b":
                    seq = item.get("i")
                    return int(seq) if seq is not None else None
        if isinstance(msg, dict):
            seq = msg.get("i")
            return int(seq) if seq is not None else None
        return None

    def _to_raw_event(self, item: dict[str, Any]) -> RawEvent:
        normalized = normalize_bar(item)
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
                dataset="bars",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="alpaca",
            dataset="bars",
            symbol=symbol,
            kind=EventKind.BAR,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
        )
