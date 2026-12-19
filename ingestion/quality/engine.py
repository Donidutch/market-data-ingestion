from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from ingestion.domain.contracts import QualityViolation
    from ingestion.domain.events import RawEvent


class QualityRule(Protocol):
    async def check(self, event: RawEvent) -> list[QualityViolation]: ...


@dataclass(frozen=True, slots=True)
class QualityResult:
    passed: bool
    violations: list[QualityViolation]


class QualityEngine:
    """Runs quality rules. Event fails if any violation is 'critical'."""

    def __init__(self, rules: list[Any]) -> None:
        self._rules: list[QualityRule] = rules

    async def evaluate(self, event: RawEvent) -> QualityResult:
        all_violations: list[QualityViolation] = []
        for rule in self._rules:
            violations = await rule.check(event)
            all_violations.extend(violations)
        has_critical = any(v.severity == "critical" for v in all_violations)
        return QualityResult(passed=not has_critical, violations=all_violations)
