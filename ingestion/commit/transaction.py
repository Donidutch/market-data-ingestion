from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ingestion.core.archive import RawArchive
    from ingestion.core.dlq import DeadLetterQueue
    from ingestion.domain.contracts import LedgerProtocol, SinkProtocol
    from ingestion.domain.events import RawEvent
    from ingestion.quality.engine import QualityEngine

PostCommitHook = Callable[["RawEvent", "CommitResult"], Awaitable[None]]

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class CommitResult:
    committed: bool
    duplicate: bool
    archive_path: str | None = None
    sink_errors: dict[str, str] | None = None


class CommitTransaction:
    """Single-event commit pipeline.

    1. Dedup via ledger
    2. Archive write — SYNC primary (~0.1ms)
    3. Ledger mark — SYNC (~0.5ms)
    4. Fan-out to secondary sinks — ASYNC (failures -> DLQ)
    """

    def __init__(
        self,
        *,
        ledger: LedgerProtocol,
        archive: RawArchive,
        dlq: DeadLetterQueue,
        secondary_sinks: Sequence[SinkProtocol],
        quality_engine: QualityEngine | None = None,
        post_commit_hooks: list[PostCommitHook] | None = None,
    ) -> None:
        self._ledger = ledger
        self._archive = archive
        self._dlq = dlq
        self._sinks = secondary_sinks
        self._quality_engine = quality_engine
        self._post_commit_hooks = post_commit_hooks or []

    async def commit(self, event: RawEvent) -> CommitResult:
        if await self._ledger.is_seen(event.idempotency_key):
            return CommitResult(committed=False, duplicate=True)

        if self._quality_engine is not None:
            quality = await self._quality_engine.evaluate(event)
            if not quality.passed:
                critical = next(v for v in quality.violations if v.severity == "critical")
                await self._dlq.write(event, error=critical.message, sink_name="quality")
                return CommitResult(committed=False, duplicate=False)

        archive_path = await self._archive.write(event)
        sink_names = ["archive"] + [s.name for s in self._sinks]
        await self._ledger.mark_seen(event, sink_names=sink_names)

        sink_errors: dict[str, str] = {}
        tasks = [self._write_sink(sink, event) for sink in self._sinks]
        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for sink, sink_result in zip(self._sinks, results, strict=False):
                if isinstance(sink_result, BaseException):
                    error_msg = f"{type(sink_result).__name__}: {sink_result}"
                    sink_errors[sink.name] = error_msg
                    await self._dlq.write(event, error=error_msg, sink_name=sink.name)
                    logger.warning(
                        "Sink %s failed for %s: %s",
                        sink.name,
                        event.idempotency_key,
                        error_msg,
                    )

        result = CommitResult(
            committed=True,
            duplicate=False,
            archive_path=archive_path,
            sink_errors=sink_errors if sink_errors else None,
        )

        for hook in self._post_commit_hooks:
            try:
                await hook(event, result)
            except Exception:
                logger.warning(
                    "Post-commit hook failed for %s",
                    event.idempotency_key,
                    exc_info=True,
                )

        return result

    @staticmethod
    async def _write_sink(sink: SinkProtocol, event: RawEvent) -> None:
        await sink.write(event)
