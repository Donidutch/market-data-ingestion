from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from ingestion.commit.transaction import CommitTransaction
from ingestion.connectors.base import BaseConnector, ConnectorConfig, ConnectorStatus
from ingestion.core.archive import RawArchive
from ingestion.core.dlq import DeadLetterQueue
from ingestion.core.ledger import SQLiteEventLedger
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes
from ingestion.service import IngestService

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path


class FakeConnector(BaseConnector):
    def __init__(self, name: str, events: list[RawEvent]) -> None:
        super().__init__(ConnectorConfig(name=name, source="test", dataset="bars"))
        self._events = events

    async def on_connect(self) -> None:
        pass

    async def on_disconnect(self) -> None:
        pass

    async def _produce(self) -> AsyncIterator[RawEvent]:
        for ev in self._events:
            yield ev


def _make_events(n: int) -> list[RawEvent]:
    events = []
    for i in range(n):
        payload = f'{{"i":{i}}}'.encode()
        ts = datetime(2025, 1, 1, tzinfo=UTC)
        events.append(
            RawEvent(
                idempotency_key=compute_key(
                    source="test",
                    dataset="bars",
                    symbol="AAPL",
                    occurred_at=ts,
                    payload_sha256=sha256_bytes(payload),
                    vendor_event_id=str(i),
                ),
                source="test",
                dataset="bars",
                symbol="AAPL",
                kind=EventKind.BAR,
                occurred_at=ts,
                received_at=ts,
                payload=payload,
                payload_sha256=sha256_bytes(payload),
                vendor_event_id=str(i),
            )
        )
    return events


@pytest.fixture
async def service(tmp_path: Path) -> IngestService:
    ledger = SQLiteEventLedger(tmp_path / "ledger.db")
    await ledger.initialize()
    archive = RawArchive(tmp_path / "archive")
    dlq = DeadLetterQueue(tmp_path / "dlq")
    tx = CommitTransaction(ledger=ledger, archive=archive, dlq=dlq, secondary_sinks=[])
    return IngestService(commit_tx=tx)


async def test_run_connector_ingests_events(service: IngestService) -> None:
    events = _make_events(3)
    connector = FakeConnector("test-feed", events)
    service.add_connector(connector)
    await service.start()
    await asyncio.sleep(0.1)
    await service.stop()
    assert connector.health.events_total == 3


async def test_stop_drains_gracefully(service: IngestService) -> None:
    connector = FakeConnector("test-feed", _make_events(2))
    service.add_connector(connector)
    await service.start()
    await asyncio.sleep(0.1)
    await service.stop()
    assert connector.health.status == ConnectorStatus.STOPPED
