from __future__ import annotations

import json
import threading
from collections.abc import Mapping
from typing import TYPE_CHECKING

from ingestion.domain.contracts import QualityViolation

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent


class SchemaDriftRule:
    """Payload schema drift detector.

    Learns the set of top-level payload keys from the first event seen per
    (source, dataset) pair. Subsequent events are compared against the baseline:
      - New keys not in the baseline → severity based on ``new_key_severity``
      - Missing keys that were in the baseline → severity based on ``missing_key_severity``

    Severity is configurable. Both default to ``"warning"`` unless the config
    says ``schema_drift_action = "error"``, in which case they become
    ``"critical"``.
    """

    def __init__(self, *, severity: str = "warning") -> None:
        self._severity = severity
        self._baselines: dict[tuple[str, str], frozenset[str]] = {}
        self._lock = threading.Lock()

    async def check(self, event: RawEvent) -> list[QualityViolation]:
        try:
            payload = json.loads(event.payload)
        except (json.JSONDecodeError, ValueError):
            return []

        if not isinstance(payload, Mapping):
            return []

        current_keys = frozenset(str(k) for k in payload)
        key = (event.source, event.dataset)
        violations: list[QualityViolation] = []

        with self._lock:
            baseline = self._baselines.get(key)
            if baseline is None:
                self._baselines[key] = current_keys
                return []

        new_keys = current_keys - baseline
        missing_keys = baseline - current_keys

        for k in sorted(new_keys):
            violations.append(
                QualityViolation(
                    rule="schema_drift",
                    severity=self._severity,
                    message=(
                        f"New payload key '{k}' not in baseline for {event.source}/{event.dataset}"
                    ),
                    field=k,
                )
            )

        for k in sorted(missing_keys):
            violations.append(
                QualityViolation(
                    rule="schema_drift",
                    severity=self._severity,
                    message=(
                        f"Missing payload key '{k}' from baseline"
                        f" for {event.source}/{event.dataset}"
                    ),
                    field=k,
                )
            )

        return violations

    def reset_baseline(self, source: str, dataset: str) -> None:
        """Force re-learn baseline for a (source, dataset) pair."""
        with self._lock:
            self._baselines.pop((source, dataset), None)
