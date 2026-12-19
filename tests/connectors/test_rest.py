from __future__ import annotations

from datetime import UTC, datetime

import pytest

from ingestion.connectors.base import ConnectorConfig, ConnectorStatus
from ingestion.connectors.rest import RestConnector
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes


class FakeRestConnector(RestConnector):
    def __init__(self, config: ConnectorConfig, responses: list[list[dict[str, str]]]) -> None:
        super().__init__(config)
        self._responses = responses
        self._call_count = 0

    async def fetch_page(self) -> list[dict[str, str]]:
        if self._call_count >= len(self._responses):
            return []
        page = self._responses[self._call_count]
        self._call_count += 1
        return page

    def parse_event(self, raw: dict[str, str]) -> RawEvent:
        payload = str(raw).encode()
        now = datetime.now(UTC)
        return RawEvent(
            idempotency_key=compute_key(
                source=self.config.source,
                dataset=self.config.dataset,
                symbol=raw.get("symbol", ""),
                occurred_at=now,
                payload_sha256=sha256_bytes(payload),
            ),
            source=self.config.source,
            dataset=self.config.dataset,
            symbol=raw.get("symbol", ""),
            kind=EventKind.BAR,
            occurred_at=now,
            received_at=now,
            payload=payload,
            payload_sha256=sha256_bytes(payload),
        )


@pytest.fixture
def config() -> ConnectorConfig:
    return ConnectorConfig(
        name="test-rest",
        source="test",
        dataset="bars",
        symbols=["AAPL"],
        poll_interval_s=0.01,
    )


async def test_rest_connector_yields_events(config: ConnectorConfig) -> None:
    responses = [
        [{"symbol": "AAPL", "price": "150"}],
        [{"symbol": "AAPL", "price": "151"}],
    ]
    conn = FakeRestConnector(config, responses)
    await conn.connect()
    events: list[RawEvent] = []
    async for ev in conn.stream():
        events.append(ev)
        if len(events) >= 2:
            break
    await conn.disconnect()
    assert len(events) == 2
    assert events[0].source == "test"
    assert conn.health.status == ConnectorStatus.STOPPED


async def test_rest_connector_polls_through_empty_pages(config: ConnectorConfig) -> None:
    """An empty page must NOT stop a polling connector — production feeds
    (quotes, news) regularly see quiet polls and have to keep going.
    (The old version of this test expected the stream to end on an empty
    page, which contradicts production semantics and hung forever.)"""
    conn = FakeRestConnector(config, [[], [{"symbol": "AAPL", "price": "150"}]])
    await conn.connect()
    events: list[RawEvent] = []
    async for ev in conn.stream():
        events.append(ev)
        break  # got the event that arrived AFTER the empty page
    await conn.disconnect()
    assert len(events) == 1
    assert conn._call_count == 2  # polled past the empty first page
