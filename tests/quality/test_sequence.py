from __future__ import annotations

from datetime import UTC, datetime

from ingestion.domain.events import EventKind, RawEvent
from ingestion.quality.sequence import SequenceRule


def _make_event(seq: int | None, symbol: str = "AAPL") -> RawEvent:
    return RawEvent(
        idempotency_key=f"seq-{symbol}-{seq}",
        source="test",
        dataset="bars",
        symbol=symbol,
        kind=EventKind.BAR,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, tzinfo=UTC),
        payload=b"{}",
        payload_sha256="abc",
        source_offset=seq,
    )


async def test_first_event_passes() -> None:
    rule = SequenceRule()
    violations = await rule.check(_make_event(100))
    assert len(violations) == 0


async def test_consecutive_events_pass() -> None:
    rule = SequenceRule()
    await rule.check(_make_event(100))
    violations = await rule.check(_make_event(101))
    assert len(violations) == 0


async def test_gap_detected() -> None:
    rule = SequenceRule()
    await rule.check(_make_event(100))
    violations = await rule.check(_make_event(105))
    assert len(violations) == 1
    assert violations[0].rule == "sequence"
    assert violations[0].severity == "warning"
    assert "gap=4" in violations[0].message


async def test_no_source_offset_skipped() -> None:
    rule = SequenceRule()
    violations = await rule.check(_make_event(None))
    assert len(violations) == 0


async def test_different_symbols_tracked_independently() -> None:
    rule = SequenceRule()
    await rule.check(_make_event(100, "AAPL"))
    await rule.check(_make_event(100, "MSFT"))
    # AAPL: 100 -> 200 is a gap
    violations = await rule.check(_make_event(200, "AAPL"))
    assert len(violations) == 1
    # MSFT: 100 -> 101 is fine
    violations = await rule.check(_make_event(101, "MSFT"))
    assert len(violations) == 0
