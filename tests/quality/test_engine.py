from __future__ import annotations

from datetime import UTC, datetime

from ingestion.domain.contracts import QualityViolation
from ingestion.domain.events import EventKind, RawEvent
from ingestion.quality.engine import QualityEngine


def _make_event() -> RawEvent:
    return RawEvent(
        idempotency_key="qe-key",
        source="test",
        dataset="bars",
        symbol="AAPL",
        kind=EventKind.BAR,
        occurred_at=datetime.now(UTC),
        received_at=datetime.now(UTC),
        payload=b"{}",
        payload_sha256="abc",
    )


class AlwaysFailRule:
    async def check(self, event: RawEvent) -> list[QualityViolation]:
        return [QualityViolation(rule="always_fail", severity="critical", message="fail")]


class AlwaysPassRule:
    async def check(self, event: RawEvent) -> list[QualityViolation]:
        return []


async def test_no_rules_passes() -> None:
    result = await QualityEngine(rules=[]).evaluate(_make_event())
    assert result.passed is True


async def test_all_pass() -> None:
    result = await QualityEngine(rules=[AlwaysPassRule(), AlwaysPassRule()]).evaluate(
        _make_event()
    )
    assert result.passed is True


async def test_critical_fails() -> None:
    result = await QualityEngine(rules=[AlwaysPassRule(), AlwaysFailRule()]).evaluate(
        _make_event()
    )
    assert result.passed is False
    assert len(result.violations) == 1
