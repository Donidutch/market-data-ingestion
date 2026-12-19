from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ingestion.domain.contracts import LedgerProtocol
    from ingestion.domain.events import RawEvent


class IdempotencyGuard:
    """Checks ledger to reject duplicate events."""

    def __init__(self, ledger: LedgerProtocol) -> None:
        self._ledger = ledger

    async def is_duplicate(self, event: RawEvent) -> bool:
        return await self._ledger.is_seen(event.idempotency_key)
