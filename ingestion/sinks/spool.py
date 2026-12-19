from __future__ import annotations

import base64
import json
import logging
from pathlib import Path
from typing import Any

from ingestion.domain.events import EventKind, RawEvent
from ingestion.sinks.base import SinkBase

logger = logging.getLogger(__name__)


class SpoolSink(SinkBase):
    """Append-only JSONL spool with cursor-based replay.

    Events are appended as JSON lines to ``spool_path``. A companion
    ``<spool_path>.cursor`` file persists the byte offset of the last
    replayed position so new instances can resume where they left off.
    """

    def __init__(self, *, spool_path: Path | str) -> None:
        self._spool_path = Path(spool_path)
        self._cursor_path = self._spool_path.parent / (self._spool_path.name + ".cursor")
        self._cursor: int = self._load_cursor()

    @property
    def name(self) -> str:
        return "spool"

    def _load_cursor(self) -> int:
        try:
            return int(self._cursor_path.read_text().strip())
        except (FileNotFoundError, ValueError):
            return 0

    def _save_cursor(self, offset: int) -> None:
        self._cursor_path.write_text(str(offset))

    async def write(self, event: RawEvent) -> None:
        self._spool_path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(_event_to_dict(event)) + "\n"
        with self._spool_path.open("a", encoding="utf-8") as f:
            f.write(line)

    async def replay(self, target: SinkBase) -> int:
        """Replay un-seen events to *target*, advance the cursor, return count."""
        if not self._spool_path.exists():
            return 0
        count = 0
        with self._spool_path.open("r", encoding="utf-8") as f:
            f.seek(self._cursor)
            while True:
                line = f.readline()
                if not line:
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    event = _dict_to_event(json.loads(line))
                    await target.write(event)
                    count += 1
                except Exception:
                    logger.warning("SpoolSink: skipping malformed line")
            self._cursor = f.tell()
        self._save_cursor(self._cursor)
        return count

    async def close(self) -> None:
        pass


def _event_to_dict(event: RawEvent) -> dict[str, Any]:
    return {
        "idempotency_key": event.idempotency_key,
        "source": event.source,
        "dataset": event.dataset,
        "symbol": event.symbol,
        "kind": event.kind.value,
        "occurred_at": event.occurred_at.isoformat(),
        "received_at": event.received_at.isoformat(),
        "payload": base64.b64encode(event.payload).decode(),
        "payload_sha256": event.payload_sha256,
        "vendor_event_id": event.vendor_event_id,
        "source_offset": event.source_offset,
    }


def _dict_to_event(data: dict[str, Any]) -> RawEvent:
    from datetime import datetime

    return RawEvent(
        idempotency_key=data["idempotency_key"],
        source=data["source"],
        dataset=data["dataset"],
        symbol=data["symbol"],
        kind=EventKind(data["kind"]),
        occurred_at=datetime.fromisoformat(data["occurred_at"]),
        received_at=datetime.fromisoformat(data["received_at"]),
        payload=base64.b64decode(data["payload"]),
        payload_sha256=data["payload_sha256"],
        vendor_event_id=data.get("vendor_event_id"),
        source_offset=data.get("source_offset"),
    )
