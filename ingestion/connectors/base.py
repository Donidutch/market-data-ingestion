from __future__ import annotations

import abc
import enum
import inspect
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from ingestion.core.checkpoints import SQLiteCheckpointStore
    from ingestion.domain.events import RawEvent

logger = logging.getLogger(__name__)


class ConnectorStatus(enum.Enum):
    IDLE = "idle"
    CONNECTING = "connecting"
    RUNNING = "running"
    RECONNECTING = "reconnecting"
    STOPPING = "stopping"
    STOPPED = "stopped"
    FAILED = "failed"


@dataclass(slots=True)
class ConnectorHealth:
    status: ConnectorStatus = ConnectorStatus.IDLE
    last_event_at: datetime | None = None
    events_total: int = 0
    errors_total: int = 0
    restarts: int = 0
    started_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ConnectorConfig:
    name: str
    source: str
    dataset: str
    symbols: list[str] = field(default_factory=list)
    poll_interval_s: float = 60.0
    max_retries: int = 10
    backoff_base_s: float = 1.0
    backoff_max_s: float = 300.0


class BaseConnector(abc.ABC):
    """Abstract base for all data source connectors."""

    def __init__(self, config: ConnectorConfig) -> None:
        self.config = config
        self.health = ConnectorHealth()

    @property
    def name(self) -> str:
        return self.config.name

    @property
    def source(self) -> str:
        return self.config.source

    async def connect(self) -> None:
        self.health.status = ConnectorStatus.CONNECTING
        self.health.started_at = datetime.now(UTC)
        await self.on_connect()
        self.health.status = ConnectorStatus.RUNNING
        logger.info("Connector %s connected", self.name)

    async def disconnect(self) -> None:
        self.health.status = ConnectorStatus.STOPPING
        await self.on_disconnect()
        self.health.status = ConnectorStatus.STOPPED
        logger.info("Connector %s disconnected", self.name)

    async def stream(self) -> AsyncIterator[RawEvent]:
        async for event in self._produce():
            self.health.events_total += 1
            self.health.last_event_at = datetime.now(UTC)
            yield event

    @classmethod
    def from_dict(
        cls,
        cfg: dict[str, Any],
        checkpoints: SQLiteCheckpointStore | None = None,
    ) -> BaseConnector:
        """Build a connector instance from a YAML config dict.

        Builds ConnectorConfig from standard keys, then introspects the
        subclass __init__ for extra kwargs and passes matching YAML keys.
        """
        connector_cfg = cfg.get("connector", cfg)
        name = connector_cfg.get("name", connector_cfg.get("type", "unknown"))
        source = connector_cfg.get("source", connector_cfg.get("type", "unknown"))
        symbols = connector_cfg.get("symbols", [])
        if isinstance(symbols, str):
            symbols = [s.strip() for s in symbols.split(",")]

        config = ConnectorConfig(
            name=name,
            source=source,
            dataset=connector_cfg.get("dataset", name),
            symbols=symbols,
            poll_interval_s=connector_cfg.get(
                "poll_interval_s", connector_cfg.get("poll_interval_seconds", 60.0)
            ),
            max_retries=connector_cfg.get("max_retries", 10),
            backoff_base_s=connector_cfg.get("backoff_base_s", 1.0),
            backoff_max_s=connector_cfg.get("backoff_max_s", 300.0),
        )

        sig = inspect.signature(cls.__init__)
        _SKIP = {"self", "config", "return"}
        kwargs: dict[str, Any] = {}
        for param_name, param in sig.parameters.items():
            if param_name in _SKIP:
                continue
            if param_name == "checkpoints" or param_name == "checkpoint_store":
                if checkpoints is not None:
                    kwargs[param_name] = checkpoints
                continue
            if param.kind in (param.VAR_POSITIONAL, param.VAR_KEYWORD):
                continue
            if param_name in connector_cfg:
                kwargs[param_name] = connector_cfg[param_name]

        return cls(config, **kwargs)

    @abc.abstractmethod
    async def on_connect(self) -> None: ...

    @abc.abstractmethod
    async def on_disconnect(self) -> None: ...

    @abc.abstractmethod
    def _produce(self) -> AsyncIterator[RawEvent]: ...
