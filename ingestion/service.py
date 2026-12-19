from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import TYPE_CHECKING

from ingestion.connectors.base import BaseConnector, ConnectorStatus

if TYPE_CHECKING:
    from ingestion.commit.transaction import CommitResult, CommitTransaction
    from ingestion.domain.contracts import SinkProtocol
    from ingestion.domain.events import RawEvent

logger = logging.getLogger(__name__)


class IngestService:
    """Manages connector lifecycle with supervision."""

    def __init__(self, *, commit_tx: CommitTransaction) -> None:
        self._commit_tx = commit_tx
        self._connectors: dict[str, BaseConnector] = {}
        self._tasks: dict[str, asyncio.Task[None]] = {}

    def add_connector(self, connector: BaseConnector) -> None:
        self._connectors[connector.name] = connector

    async def start(self) -> None:
        for name, connector in self._connectors.items():
            task = asyncio.create_task(self._run_connector(connector), name=f"ingest-{name}")
            self._tasks[name] = task
            logger.info("Started connector: %s", name)

    async def stop(self) -> None:
        for _name, task in self._tasks.items():
            if not task.done():
                task.cancel()
        await asyncio.gather(*self._tasks.values(), return_exceptions=True)
        for name, connector in self._connectors.items():
            if connector.health.status != ConnectorStatus.STOPPED:
                try:
                    await connector.disconnect()
                except Exception:
                    logger.exception("Error disconnecting %s", name)
        self._tasks.clear()
        logger.info("All connectors stopped")

    async def _run_connector(self, connector: BaseConnector) -> None:
        try:
            await connector.connect()
            async for event in connector.stream():
                result = await self._commit_tx.commit(event)
                if result.duplicate:
                    logger.debug("Duplicate: %s", event.idempotency_key)
        except asyncio.CancelledError:
            raise
        except Exception:
            connector.health.status = ConnectorStatus.FAILED
            connector.health.errors_total += 1
            logger.exception("Connector %s failed", connector.name)
        finally:
            if connector.health.status != ConnectorStatus.STOPPED:
                with contextlib.suppress(Exception):
                    await connector.disconnect()

    async def commit_event(self, event: RawEvent) -> CommitResult:
        """Run a single event through the same commit/dedup/sink pipeline as live connectors."""
        return await self._commit_tx.commit(event)

    def get_connector(self, name: str) -> BaseConnector | None:
        return self._connectors.get(name)

    @property
    def connectors(self) -> dict[str, BaseConnector]:
        return dict(self._connectors)

    @property
    def sinks(self) -> list[SinkProtocol]:
        return list(self._commit_tx._sinks)
