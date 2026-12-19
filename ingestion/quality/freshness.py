from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from ingestion.domain.contracts import QualityViolation

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent


class FreshnessRule:
    """Flags events older than threshold_s as stale."""

    def __init__(self, threshold_s: float) -> None:
        self._threshold_s = threshold_s

    async def check(self, event: RawEvent) -> list[QualityViolation]:
        now = datetime.now(UTC)
        age_s = (now - event.occurred_at).total_seconds()
        if age_s > self._threshold_s:
            return [
                QualityViolation(
                    rule="freshness",
                    severity="warning",
                    message=f"Event is {age_s:.0f}s old (threshold: {self._threshold_s}s)",
                    field="occurred_at",
                )
            ]
        return []
