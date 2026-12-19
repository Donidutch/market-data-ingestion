from __future__ import annotations

import base64
import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    from ingestion.domain.events import RawEvent


class RawArchive:
    """Date-partitioned JSONL archive — sync primary sink.

    Source of truth for all ingested events. ~0.1ms per event on NVMe.
    """

    def __init__(self, base_dir: Path) -> None:
        self._base_dir = base_dir

    def _path_for_event(self, event: RawEvent) -> Path:
        date_str = event.occurred_at.strftime("%Y-%m-%d")
        return self._base_dir / event.source / event.dataset / f"{date_str}.jsonl"

    async def write(self, event: RawEvent) -> str:
        path = self._path_for_event(event)
        path.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "idempotency_key": event.idempotency_key,
            "source": event.source,
            "dataset": event.dataset,
            "symbol": event.symbol,
            "kind": event.kind.value,
            "occurred_at": event.occurred_at.isoformat(),
            "received_at": event.received_at.isoformat(),
            "payload_b64": base64.b64encode(event.payload).decode("ascii"),
            "payload_sha256": event.payload_sha256,
            "archived_at": datetime.now(UTC).isoformat(),
        }
        if event.vendor_event_id is not None:
            record["vendor_event_id"] = event.vendor_event_id
        if event.source_offset is not None:
            record["source_offset"] = str(event.source_offset)
        with path.open("a") as f:
            f.write(json.dumps(record) + "\n")
        return str(path)

    async def close(self) -> None:
        pass
