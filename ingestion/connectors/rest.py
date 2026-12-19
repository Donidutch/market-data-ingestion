from __future__ import annotations

import abc
import asyncio
import logging
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import httpx

from ingestion.connectors.base import BaseConnector, ConnectorConfig
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from ingestion.core.checkpoints import SQLiteCheckpointStore

logger = logging.getLogger(__name__)


class RestConnector(BaseConnector):
    """REST polling connector. Subclasses implement fetch_page() and parse_event()."""

    def __init__(self, config: ConnectorConfig) -> None:
        super().__init__(config)

    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def _produce(self) -> AsyncGenerator[RawEvent, None]:
        while True:
            page = await self.fetch_page()
            for raw in page:
                yield self.parse_event(raw)
            await asyncio.sleep(self.config.poll_interval_s)

    @abc.abstractmethod
    async def fetch_page(self) -> list[Any]: ...

    @abc.abstractmethod
    def parse_event(self, raw: Any) -> RawEvent: ...


class HistoricalRestConnector(BaseConnector):
    """Paginated REST connector for backfill operations.

    Resumes from last checkpoint on restart. Subclasses implement:
      - ``fetch_page(cursor)`` — fetch a page of raw items given a cursor state
      - ``parse_event(raw)`` — translate a raw item to RawEvent
      - ``next_cursor(page_result)`` — extract next cursor from page result;
        return None to signal end of stream
    """

    def __init__(
        self,
        config: ConnectorConfig,
        checkpoints: SQLiteCheckpointStore,
        *,
        page_delay_s: float = 0.1,
    ) -> None:
        super().__init__(config)
        self._checkpoints = checkpoints
        self._page_delay_s = page_delay_s

    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def _produce(self) -> AsyncGenerator[RawEvent, None]:
        saved = await self._checkpoints.load(self.config.source, self.name)
        cursor: dict[str, Any] = saved or {}
        logger.info("HistoricalRest %s starting from cursor: %s", self.name, cursor)
        while True:
            page = await self.fetch_page(cursor)
            if not page:
                logger.info("HistoricalRest %s: empty page, backfill complete", self.name)
                break

            for raw in page:
                if isinstance(raw, dict) and any(k.startswith("__") for k in raw):
                    continue  # skip internal sentinel rows
                yield self.parse_event(raw)

            next_cur = self.next_cursor(page)
            if next_cur is None:
                logger.info("HistoricalRest %s: no next cursor, backfill complete", self.name)
                break

            cursor = next_cur
            await self._checkpoints.save(self.config.source, self.name, cursor)
            logger.debug("HistoricalRest %s: saved cursor %s", self.name, cursor)

            if self._page_delay_s > 0:
                await asyncio.sleep(self._page_delay_s)

    @abc.abstractmethod
    async def fetch_page(self, cursor: dict[str, Any]) -> list[Any]: ...

    @abc.abstractmethod
    def parse_event(self, raw: Any) -> RawEvent: ...

    @abc.abstractmethod
    def next_cursor(self, page: list[Any]) -> dict[str, Any] | None: ...


class GenericRestConnector(BaseConnector):
    """Config-driven REST connector — no subclassing needed.

    Supports pagination modes: none, cursor, page, since_timestamp.
    Configured entirely from YAML via ``from_dict()``.
    """

    def __init__(
        self,
        config: ConnectorConfig,
        checkpoints: SQLiteCheckpointStore,
        *,
        url: str,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        params: dict[str, str] | None = None,
        pagination_mode: str = "none",
        cursor_param: str = "cursor",
        cursor_response_field: str = "next_cursor",
        page_param: str = "page",
        since_param: str = "since",
        timestamp_response_field: str = "max_timestamp",
        requests_per_second: float = 5.0,
        retry_attempts: int = 3,
        timeout_s: float = 30.0,
    ) -> None:
        super().__init__(config)
        self._checkpoints = checkpoints
        self._url = url
        self._method = method.upper()
        self._headers = headers or {}
        self._base_params = params or {}
        self._pagination_mode = pagination_mode
        self._cursor_param = cursor_param
        self._cursor_response_field = cursor_response_field
        self._page_param = page_param
        self._since_param = since_param
        self._timestamp_response_field = timestamp_response_field
        self._min_interval = 1.0 / requests_per_second if requests_per_second > 0 else 0
        self._retry_attempts = retry_attempts
        self._timeout_s = timeout_s
        self._client: httpx.AsyncClient | None = None
        self._last_request_at = 0.0

    @classmethod
    def from_dict(
        cls,
        cfg: dict[str, Any],
        checkpoints: SQLiteCheckpointStore | None = None,
    ) -> GenericRestConnector:
        if checkpoints is None:
            raise ValueError("GenericRestConnector requires a SQLiteCheckpointStore")
        connector_cfg = cfg.get("connector", cfg)
        name = connector_cfg.get("name", "generic_rest")
        source = connector_cfg.get("source", "rest")
        symbols = connector_cfg.get("symbols", [])
        if isinstance(symbols, str):
            symbols = [s.strip() for s in symbols.split(",")]

        config = ConnectorConfig(
            name=name,
            source=source,
            dataset=connector_cfg.get("dataset", name),
            symbols=symbols,
            poll_interval_s=connector_cfg.get("poll_interval_seconds", 60.0),
        )

        return cls(
            config=config,
            checkpoints=checkpoints,
            url=connector_cfg["url"],
            method=connector_cfg.get("method", "GET"),
            headers=connector_cfg.get("headers"),
            params=connector_cfg.get("params"),
            pagination_mode=connector_cfg.get("pagination_mode", "none"),
            cursor_param=connector_cfg.get("cursor_param", "cursor"),
            cursor_response_field=connector_cfg.get("cursor_response_field", "next_cursor"),
            page_param=connector_cfg.get("page_param", "page"),
            since_param=connector_cfg.get("since_param", "since"),
            timestamp_response_field=connector_cfg.get(
                "timestamp_response_field", "max_timestamp"
            ),
            requests_per_second=connector_cfg.get("requests_per_second", 5.0),
            retry_attempts=connector_cfg.get("retry_attempts", 3),
            timeout_s=connector_cfg.get("timeout_seconds", 30.0),
        )

    async def on_connect(self) -> None:
        self._client = httpx.AsyncClient(
            headers=self._headers,
            timeout=self._timeout_s,
        )

    async def on_disconnect(self) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None

    async def _produce(self) -> AsyncGenerator[RawEvent, None]:
        assert self._client is not None
        saved = await self._checkpoints.load(self.config.source, self.name)
        cursor_state: dict[str, Any] = saved or {}
        is_polling = self._pagination_mode in ("none", "since_timestamp")

        while True:
            params = self._build_params(cursor_state)
            await self._rate_limit()
            resp = await self._fetch_with_retry(params)
            if resp is None:
                if is_polling:
                    await asyncio.sleep(self.config.poll_interval_s)
                    continue
                break

            body = resp.content
            try:
                data = resp.json()
            except Exception:
                data = {}

            yield self._response_to_event(body)

            new_cursor = self._extract_cursor(data, cursor_state)
            if new_cursor != cursor_state:
                cursor_state = new_cursor
                await self._checkpoints.save(self.config.source, self.name, cursor_state)

            if not is_polling and not self._has_more(data, cursor_state):
                break

            await asyncio.sleep(self.config.poll_interval_s)

    def _build_params(self, cursor_state: dict[str, Any]) -> dict[str, str]:
        params = dict(self._base_params)
        if self._pagination_mode == "cursor" and "cursor" in cursor_state:
            params[self._cursor_param] = cursor_state["cursor"]
        elif self._pagination_mode == "page":
            params[self._page_param] = str(cursor_state.get("page", 1))
        elif self._pagination_mode == "since_timestamp" and "since" in cursor_state:
            params[self._since_param] = cursor_state["since"]
        return params

    def _extract_cursor(self, data: Any, prev: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            return prev
        if self._pagination_mode == "cursor":
            val = data.get(self._cursor_response_field)
            if val:
                return {"cursor": val}
        elif self._pagination_mode == "page":
            return {"page": prev.get("page", 1) + 1}
        elif self._pagination_mode == "since_timestamp":
            val = data.get(self._timestamp_response_field)
            if val:
                return {"since": val}
        return prev

    def _has_more(self, data: Any, cursor_state: dict[str, Any]) -> bool:
        if self._pagination_mode == "cursor":
            return bool(isinstance(data, dict) and data.get(self._cursor_response_field))
        if self._pagination_mode == "page":
            return bool(isinstance(data, (list, dict)) and data)
        return True

    def _response_to_event(self, body: bytes) -> RawEvent:
        now = datetime.now(UTC)
        payload_hash = sha256_bytes(body)
        return RawEvent(
            idempotency_key=compute_key(
                source=self.config.source,
                dataset=self.config.dataset,
                symbol=",".join(self.config.symbols),
                occurred_at=now,
                payload_sha256=payload_hash,
            ),
            source=self.config.source,
            dataset=self.config.dataset,
            symbol=",".join(self.config.symbols),
            kind=EventKind.RAW,
            occurred_at=now,
            received_at=now,
            payload=body,
            payload_sha256=payload_hash,
        )

    async def _rate_limit(self) -> None:
        if self._min_interval <= 0:
            return
        elapsed = time.monotonic() - self._last_request_at
        if elapsed < self._min_interval:
            await asyncio.sleep(self._min_interval - elapsed)
        self._last_request_at = time.monotonic()

    async def _fetch_with_retry(self, params: dict[str, str]) -> httpx.Response | None:
        assert self._client is not None
        for attempt in range(self._retry_attempts):
            try:
                resp = await self._client.request(self._method, self._url, params=params)
                resp.raise_for_status()
                return resp
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code < 500 and exc.response.status_code != 429:
                    logger.error(
                        "HTTP %d from %s — not retrying",
                        exc.response.status_code,
                        self._url,
                    )
                    return None
                logger.warning(
                    "HTTP %d (attempt %d/%d)",
                    exc.response.status_code,
                    attempt + 1,
                    self._retry_attempts,
                )
            except httpx.RequestError as exc:
                logger.warning(
                    "Request error (attempt %d/%d): %s",
                    attempt + 1,
                    self._retry_attempts,
                    exc,
                )
            if attempt < self._retry_attempts - 1:
                await asyncio.sleep(min(2**attempt, 30))
        logger.error("All %d retries exhausted for %s", self._retry_attempts, self._url)
        return None
