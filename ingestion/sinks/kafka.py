from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from ingestion.sinks.base import SinkBase

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent

logger = logging.getLogger(__name__)

try:
    from aiokafka import AIOKafkaProducer

    _AIOKAFKA_AVAILABLE = True
except ImportError:
    _AIOKAFKA_AVAILABLE = False
    AIOKafkaProducer = None

try:
    import orjson

    def _serialize(obj: Any) -> bytes:
        return orjson.dumps(obj)

except ImportError:
    import json

    def _serialize(obj: Any) -> bytes:
        return json.dumps(obj, default=str).encode()


class KafkaSink(SinkBase):
    """Async Kafka sink using aiokafka.

    Events are published to a topic derived from the template:
    ``{topic_prefix}.{event.kind.value}.{event.symbol}``

    Messages are batched internally and flushed when *batch_size* is
    reached or when ``close()`` is called.

    Parameters
    ----------
    bootstrap_servers:
        Comma-separated list of Kafka brokers.
    topic_prefix:
        Prefix prepended to every topic name.
    batch_size:
        Number of messages to accumulate before flushing.

    Raises:
    ------
    ImportError
        Raised at construction time if ``aiokafka`` is not installed.
    """

    def __init__(
        self,
        *,
        bootstrap_servers: str = "localhost:9092",
        topic_prefix: str = "ingestion",
        batch_size: int = 100,
    ) -> None:
        if not _AIOKAFKA_AVAILABLE:
            raise ImportError(
                "aiokafka is required for KafkaSink. Install it with: pip install aiokafka"
            )
        self._bootstrap_servers = bootstrap_servers
        self._topic_prefix = topic_prefix
        self._batch_size = batch_size
        self._producer: Any = None
        self._buffer: list[tuple[str, bytes]] = []

    @property
    def name(self) -> str:
        return "kafka"

    async def _ensure_started(self) -> None:
        if self._producer is None:
            assert AIOKafkaProducer is not None
            self._producer = AIOKafkaProducer(bootstrap_servers=self._bootstrap_servers)
            await self._producer.start()

    def _topic_for(self, event: RawEvent) -> str:
        return f"{self._topic_prefix}.{event.kind.value}.{event.symbol}"

    async def write(self, event: RawEvent) -> None:
        await self._ensure_started()
        topic = self._topic_for(event)
        value = _serialize(
            {
                "idempotency_key": event.idempotency_key,
                "source": event.source,
                "dataset": event.dataset,
                "symbol": event.symbol,
                "kind": event.kind.value,
                "occurred_at": event.occurred_at.isoformat(),
                "received_at": event.received_at.isoformat(),
                "payload_sha256": event.payload_sha256,
            }
        )
        self._buffer.append((topic, value))
        if len(self._buffer) >= self._batch_size:
            await self._flush()

    async def _flush(self) -> None:
        if not self._buffer or self._producer is None:
            return
        batch = self._buffer[:]
        self._buffer.clear()
        for topic, value in batch:
            await self._producer.send(topic, value)
        await self._producer.flush()
        logger.debug("Flushed %d messages to Kafka", len(batch))

    async def close(self) -> None:
        await self._flush()
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None
