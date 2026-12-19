from __future__ import annotations

import base64
import logging
from typing import TYPE_CHECKING, Any

from ingestion.sinks.base import SinkBase

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent

logger = logging.getLogger(__name__)

try:
    import redis.asyncio as aioredis  # type: ignore[import-not-found]

    _REDIS_AVAILABLE = True
except ImportError:
    _REDIS_AVAILABLE = False
    aioredis = None

try:
    import orjson

    def _serialize(obj: Any) -> str:
        return orjson.dumps(obj).decode()

except ImportError:
    import json

    def _serialize(obj: Any) -> str:
        return json.dumps(obj, default=str)


class RedisSink(SinkBase):
    """Async Redis Streams sink using redis.asyncio.

    Events are published via XADD to a stream derived from the pattern:
    ``{stream_prefix}:{event.kind.value}`` (e.g. ``ingestion:bar``).

    Each message includes the full event metadata plus the raw payload
    encoded as base64 so consumers can reconstruct the original event.

    Messages are batched internally and flushed when *batch_size* is
    reached or when ``close()`` is called.  Streams are capped at
    *maxlen* entries using Redis ``MAXLEN ~`` approximate trimming.

    Parameters:
        redis_url: Redis connection URL.
        stream_prefix: Prefix for stream keys.
        maxlen: Approximate max length for each stream (MAXLEN ~).
        batch_size: Number of messages to accumulate before flushing.

    Raises:
        ImportError: If ``redis`` (redis-py with async support) is not installed.
    """

    def __init__(
        self,
        *,
        redis_url: str = "redis://localhost:6379/0",
        stream_prefix: str = "ingestion",
        maxlen: int = 10_000,
        batch_size: int = 50,
    ) -> None:
        if not _REDIS_AVAILABLE:
            raise ImportError(
                "redis is required for RedisSink. Install it with: pip install redis"
            )
        self._redis_url = redis_url
        self._stream_prefix = stream_prefix
        self._maxlen = maxlen
        self._batch_size = batch_size
        self._client: Any = None
        self._buffer: list[tuple[str, dict[str, str]]] = []

    @property
    def name(self) -> str:
        return "redis"

    async def _ensure_connected(self) -> None:
        if self._client is None:
            assert aioredis is not None
            self._client = aioredis.from_url(self._redis_url, decode_responses=False)

    def _stream_key(self, event: RawEvent) -> str:
        return f"{self._stream_prefix}:{event.kind.value}"

    def _build_fields(self, event: RawEvent) -> dict[str, str]:
        """Build the field dict for a single XADD message."""
        return {
            "idempotency_key": event.idempotency_key,
            "source": event.source,
            "dataset": event.dataset,
            "symbol": event.symbol,
            "kind": event.kind.value,
            "occurred_at": event.occurred_at.isoformat(),
            "received_at": event.received_at.isoformat(),
            "payload": base64.b64encode(event.payload).decode(),
            "payload_sha256": event.payload_sha256,
        }

    async def write(self, event: RawEvent) -> None:
        """Buffer an event and flush when batch_size is reached."""
        await self._ensure_connected()
        stream_key = self._stream_key(event)
        fields = self._build_fields(event)
        self._buffer.append((stream_key, fields))
        if len(self._buffer) >= self._batch_size:
            await self._flush()

    async def _flush(self) -> None:
        if not self._buffer or self._client is None:
            return
        batch = self._buffer[:]
        self._buffer.clear()
        pipe = self._client.pipeline(transaction=False)
        for stream_key, fields in batch:
            pipe.xadd(stream_key, fields, maxlen=self._maxlen, approximate=True)
        await pipe.execute()
        logger.debug("Flushed %d messages to Redis Streams", len(batch))

    async def close(self) -> None:
        """Flush remaining buffered events and close the Redis connection."""
        await self._flush()
        if self._client is not None:
            await self._client.aclose()
            self._client = None
