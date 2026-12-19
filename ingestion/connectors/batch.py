from __future__ import annotations

import hashlib
import logging
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import Field

from ingestion.connectors.base import BaseConnector, ConnectorConfig
from ingestion.domain.events import EventKind, RawEvent

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from ingestion.core.checkpoints import SQLiteCheckpointStore as CheckpointStore

logger = logging.getLogger(__name__)


class BatchFileConnectorConfig(ConnectorConfig):
    directory: Path
    glob_pattern: str = "*"
    recursive: bool = False
    content_type: str | None = None
    remember_processed_files: bool = True
    min_file_size_bytes: int = Field(default=1, ge=0)
    max_file_size_bytes: int | None = Field(default=None, gt=0)
    require_done_marker: bool = False
    done_marker_suffix: str = ".done"
    stable_mtime_seconds: float = Field(default=0.0, ge=0)
    max_processed_files_checkpoint: int = Field(default=100_000, gt=0)


@dataclass
class _Checkpoint:
    state: dict[str, Any] = field(default_factory=dict)


class BatchFileConnector(BaseConnector):
    def __init__(
        self,
        config: BatchFileConnectorConfig,
        checkpoint_store: CheckpointStore,
    ) -> None:
        super().__init__(config)
        self.config: BatchFileConnectorConfig = config
        self._checkpoint_store = checkpoint_store
        self.checkpoint = _Checkpoint()
        self._stopping = False
        self._error: BaseException | None = None

    async def on_connect(self) -> None:
        state = await self._checkpoint_store.load(self.config.source, self.config.name)
        self.checkpoint.state = dict(state) if state else {}

    async def on_disconnect(self) -> None:
        pass

    def _produce(self) -> AsyncGenerator[RawEvent, None]:
        raise NotImplementedError("Use events() directly for BatchFileConnector")

    def mark_event_emitted(self) -> None:
        self.health.events_total += 1

    def mark_error(self, exc: BaseException, *, failed: bool = False) -> None:
        self._error = exc
        self.health.errors_total += 1
        logger.error("BatchFileConnector error (failed=%s): %s", failed, exc)

    async def stop(self) -> None:
        self._stopping = True
        await self.disconnect()

    def save_checkpoint(self) -> None:
        pass  # Async saves are done via commit_event; sync placeholder for in-loop use

    async def events(self) -> AsyncGenerator[RawEvent, None]:

        await self.connect()
        try:
            pattern = (
                f"**/{self.config.glob_pattern}"
                if self.config.recursive
                else self.config.glob_pattern
            )
            for path in sorted(self.config.directory.glob(pattern)):
                if self._stopping:
                    break
                if not self._eligible_file(path):
                    continue

                before = path.stat()
                digest = self._sha256(path)
                payload = path.read_bytes()
                after = path.stat()
                if before.st_size != after.st_size or before.st_mtime_ns != after.st_mtime_ns:
                    raise RuntimeError(f"Batch file changed while reading: {path}")

                if self._already_processed(path, digest):
                    continue

                source_offset = f"file:{path.resolve()}:sha256:{digest}"
                now = datetime.now(UTC)
                event = RawEvent(
                    source=self.config.source,
                    symbol=self.config.source,
                    kind=EventKind.RAW,
                    occurred_at=now,
                    received_at=now,
                    payload=payload,
                    payload_sha256=digest,
                    dataset=self.config.dataset,
                    idempotency_key=source_offset,
                )
                self.mark_event_emitted()
                yield event

                # Commit the file checkpoint only after the caller has resumed the
                # generator. ConnectorRunner resumes only after all sinks have
                # successfully written the RawEvent. This gives at-least-once
                # delivery rather than silent loss on sink failure.
                self._mark_processed(path, digest)
        except Exception as exc:
            self.mark_error(exc, failed=True)
            raise
        finally:
            await self.stop()

    async def commit_event(self, event: RawEvent) -> None:
        source_offset = str(event.source_offset)
        if source_offset.startswith("file:") and ":sha256:" in source_offset:
            raw_path, digest = source_offset[5:].rsplit(":sha256:", 1)
            if raw_path and digest:
                self._mark_processed(Path(raw_path), digest)

    def _eligible_file(self, path: Path) -> bool:
        if not path.is_file():
            return False
        if (
            self.config.require_done_marker
            and not path.with_name(path.name + self.config.done_marker_suffix).exists()
        ):
            return False
        stat = path.stat()
        if stat.st_size < self.config.min_file_size_bytes:
            return False
        if (
            self.config.max_file_size_bytes is not None
            and stat.st_size > self.config.max_file_size_bytes
        ):
            raise RuntimeError(f"Batch file exceeds max_file_size_bytes: {path}")
        if self.config.stable_mtime_seconds > 0:
            age = time.time() - stat.st_mtime
            if age < self.config.stable_mtime_seconds:
                return False
        return True

    def _sha256(self, path: Path) -> str:
        h = hashlib.sha256()
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()

    def _already_processed(self, path: Path, digest: str) -> bool:
        if not self.config.remember_processed_files:
            return False
        processed: dict[str, Any] = self.checkpoint.state.get("processed_files", {})
        return bool(processed.get(str(path)) == digest)

    def _mark_processed(self, path: Path, digest: str) -> None:
        if not self.config.remember_processed_files:
            return
        processed: dict[str, Any] = self.checkpoint.state.setdefault("processed_files", {})
        processed[str(path)] = digest
        if len(processed) > self.config.max_processed_files_checkpoint:
            # Preserve bounded checkpoint size. Large production installs should
            # replace this with a metadata table keyed by file digest.
            for key in sorted(processed)[
                : len(processed) - self.config.max_processed_files_checkpoint
            ]:
                processed.pop(key, None)
        self.save_checkpoint()
