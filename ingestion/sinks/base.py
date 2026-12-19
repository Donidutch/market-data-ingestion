from __future__ import annotations

import abc
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent


class SinkBase(abc.ABC):
    @property
    @abc.abstractmethod
    def name(self) -> str: ...

    @abc.abstractmethod
    async def write(self, event: RawEvent) -> None: ...

    @abc.abstractmethod
    async def close(self) -> None: ...

    def health(self) -> dict[str, object]:
        """Lightweight status for the dashboard. Override for richer detail."""
        return {"name": self.name, "ok": True}
