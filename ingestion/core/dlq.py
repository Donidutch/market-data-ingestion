from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    from ingestion.domain.events import RawEvent


class DeadLetterQueue:
    """Append-only JSONL dead-letter queue, date-partitioned."""

    def __init__(self, base_dir: Path) -> None:
        self._base_dir = base_dir

    def _path_for_today(self) -> Path:
        today = datetime.now(UTC).strftime("%Y-%m-%d")
        return self._base_dir / f"dlq-{today}.jsonl"

    async def write(self, event: RawEvent, *, error: str, sink_name: str) -> None:
        self._base_dir.mkdir(parents=True, exist_ok=True)
        record = {
            "idempotency_key": event.idempotency_key,
            "source": event.source,
            "dataset": event.dataset,
            "symbol": event.symbol,
            "kind": event.kind.value,
            "occurred_at": event.occurred_at.isoformat(),
            "payload_sha256": event.payload_sha256,
            "payload_size": len(event.payload),
            "error": error,
            "sink_name": sink_name,
            "recorded_at": datetime.now(UTC).isoformat(),
        }
        path = self._path_for_today()
        with path.open("a") as f:
            f.write(json.dumps(record) + "\n")

    async def count(self) -> int:
        if not self._base_dir.exists():
            return 0
        total = 0
        for p in self._base_dir.glob("dlq-*.jsonl"):
            total += sum(1 for _ in p.open())
        return total
