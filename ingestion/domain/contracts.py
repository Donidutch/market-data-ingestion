from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from ingestion.domain.events import RawEvent


@dataclass(frozen=True, slots=True)
class QualityViolation:
    """A quality check failure."""

    rule: str
    severity: str  # "info", "warning", "critical"
    message: str
    field: str | None = None


@runtime_checkable
class LedgerProtocol(Protocol):
    async def is_seen(self, idempotency_key: str) -> bool: ...
    async def mark_seen(self, event: RawEvent, sink_names: list[str]) -> None: ...


@runtime_checkable
class SinkProtocol(Protocol):
    @property
    def name(self) -> str: ...
    async def write(self, event: RawEvent) -> None: ...
    async def close(self) -> None: ...


@runtime_checkable
class ArchiveProtocol(Protocol):
    async def write(self, event: RawEvent) -> str: ...
    async def close(self) -> None: ...


@runtime_checkable
class CheckpointProtocol(Protocol):
    async def save(self, source: str, connector_name: str, state: dict[str, Any]) -> None: ...
    async def load(self, source: str, connector_name: str) -> dict[str, Any] | None: ...


@runtime_checkable
class DeadLetterProtocol(Protocol):
    async def write(self, event: RawEvent, error: str, sink_name: str) -> None: ...


@runtime_checkable
class ConnectorProtocol(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def source(self) -> str: ...
    async def connect(self) -> None: ...
    async def disconnect(self) -> None: ...
    def stream(self) -> AsyncIterator[RawEvent]: ...
