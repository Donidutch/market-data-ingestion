from __future__ import annotations

from datetime import UTC, datetime, timedelta

from ingestion.domain.events import EventKind, RawEvent
from ingestion.quality.freshness import FreshnessRule


def _make_event(occurred_at: datetime) -> RawEvent:
    return RawEvent(
        idempotency_key="k",
        source="test",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=occurred_at,
        received_at=datetime.now(UTC),
        payload=b"{}",
        payload_sha256="abc",
    )


async def test_fresh_event_passes() -> None:
    rule = FreshnessRule(threshold_s=3600)
    ev = _make_event(datetime.now(UTC) - timedelta(minutes=5))
    violations = await rule.check(ev)
    assert len(violations) == 0


async def test_stale_event_warns() -> None:
    rule = FreshnessRule(threshold_s=3600)
    ev = _make_event(datetime.now(UTC) - timedelta(hours=2))
    violations = await rule.check(ev)
    assert len(violations) == 1
    assert violations[0].rule == "freshness"
    assert violations[0].severity == "warning"
