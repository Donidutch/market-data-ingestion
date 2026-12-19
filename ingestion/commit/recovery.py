from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pathlib import Path

    from ingestion.domain.contracts import LedgerProtocol

logger = logging.getLogger(__name__)


class StartupRecovery:
    """Scans archive for events not in ledger (crash recovery)."""

    def __init__(self, *, ledger: LedgerProtocol, archive_dir: Path) -> None:
        self._ledger = ledger
        self._archive_dir = archive_dir

    async def find_orphaned_events(self) -> list[dict[str, Any]]:
        orphans: list[dict[str, Any]] = []
        if not self._archive_dir.exists():
            return orphans
        for jsonl_path in sorted(self._archive_dir.rglob("*.jsonl")):
            with jsonl_path.open() as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    record = json.loads(line)
                    key = record["idempotency_key"]
                    if not await self._ledger.is_seen(key):
                        orphans.append(record)
                        logger.info("Found orphaned event: %s", key)
        return orphans
