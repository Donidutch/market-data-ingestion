from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from ingestion.domain.events import EventKind, RawEvent
from ingestion.sinks.dashboard_tap import DashboardTapSink


def _ev(key: str = "n") -> RawEvent:
    return RawEvent(
        idempotency_key=key,
        source="rss",
        dataset="news",
        symbol="TSLA",
        kind=EventKind.NEWS,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, tzinfo=UTC),
        payload=b"{}",
        payload_sha256="x",
    )


async def test_ring_bounded_and_recent_has_seq():
    sink = DashboardTapSink(ring_size=3)
    for i in range(5):
        await sink.write(_ev(f"e{i}"))
    recent = sink.recent(10)
    assert len(recent) == 3
    assert [seq for seq, _ in recent] == [3, 4, 5]


async def test_fanout_to_subscribers():
    sink = DashboardTapSink()
    q1, q2 = sink.subscribe(), sink.subscribe()
    await sink.write(_ev("a"))
    assert q1.get_nowait()[0] == 1
    assert q2.get_nowait()[0] == 1


async def test_write_never_blocks_when_subscriber_full():
    sink = DashboardTapSink(sub_maxsize=2)
    q = sink.subscribe()
    for i in range(5):
        await asyncio.wait_for(sink.write(_ev(f"e{i}")), timeout=0.5)
    assert q.qsize() == 2
    assert [q.get_nowait()[0] for _ in range(2)] == [4, 5]


async def test_unsubscribe_stops_delivery():
    sink = DashboardTapSink()
    q = sink.subscribe()
    sink.unsubscribe(q)
    await sink.write(_ev("a"))
    assert q.empty()
