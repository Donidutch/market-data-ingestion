from __future__ import annotations

import threading
from typing import TYPE_CHECKING

from ingestion.domain.contracts import QualityViolation

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent


class SequenceRule:
    """Per-symbol sequence gap detection quality rule.

    Tracks the last-seen sequence number per (source, dataset, symbol) triple.
    A gap between consecutive sequence numbers flags a ``QualityViolation``
    with severity ``"warning"``.

    The sequence number is read from ``event.source_offset``. Events without
    a source_offset are skipped.
    """

    def __init__(self) -> None:
        self._last_seq: dict[tuple[str, str, str], int] = {}
        self._lock = threading.Lock()

    async def check(self, event: RawEvent) -> list[QualityViolation]:
        if event.source_offset is None:
            return []

        key = (event.source, event.dataset, event.symbol)
        seq = event.source_offset

        with self._lock:
            last = self._last_seq.get(key)
            self._last_seq[key] = seq

        if last is None:
            return []

        if seq == last + 1:
            return []

        # Gap detected
        expected = last + 1
        gap = seq - expected
        return [
            QualityViolation(
                rule="sequence",
                severity="warning",
                message=(
                    f"Sequence gap for {event.source}/{event.dataset}/{event.symbol}: "
                    f"expected {expected}, got {seq} (gap={gap})"
                ),
                field="source_offset",
            )
        ]

    def reset(self, source: str, dataset: str, symbol: str) -> None:
        """Reset tracking for a specific stream."""
        with self._lock:
            self._last_seq.pop((source, dataset, symbol), None)
