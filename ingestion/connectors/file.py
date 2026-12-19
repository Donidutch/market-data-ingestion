from __future__ import annotations

import csv
import json
import logging
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Literal

from ingestion.connectors.base import BaseConnector, ConnectorConfig
from ingestion.domain.events import EventKind, RawEvent
from ingestion.domain.identity import compute_key, sha256_bytes

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path
    from typing import Any

    from ingestion.core.checkpoints import SQLiteCheckpointStore

logger = logging.getLogger(__name__)

_REQUIRED_CSV_COLUMNS = {"timestamp", "open", "high", "low", "close", "volume"}

FileFormat = Literal["csv", "jsonl"]


class FileConnector(BaseConnector):
    """Reads RawEvents from a local CSV or JSONL file.

    Parameters
    ----------
    name:
        Connector name (used for logging and health tracking).
    path:
        Path to the file.
    fmt:
        File format — ``"csv"`` for OHLCV bars, ``"jsonl"`` for event replay.
    symbol:
        Ticker symbol (CSV only). If the CSV has a ``symbol`` column it
        takes precedence per row.
    """

    def __init__(
        self,
        *,
        name: str,
        path: Path,
        fmt: FileFormat = "jsonl",
        symbol: str = "",
    ) -> None:
        dataset = "bars" if fmt == "csv" else "replay"
        config = ConnectorConfig(
            name=name,
            source="local",
            dataset=dataset,
            symbols=[symbol] if symbol else [],
        )
        super().__init__(config)
        self._path = path
        self._fmt = fmt
        self._symbol = symbol

    @classmethod
    def from_dict(
        cls,
        cfg: dict[str, Any],
        checkpoints: SQLiteCheckpointStore | None = None,
    ) -> FileConnector:
        from pathlib import Path as _Path

        connector_cfg = cfg.get("connector", cfg)
        conn_type = connector_cfg.get("type", "jsonl_local")
        fmt: FileFormat = "csv" if "csv" in conn_type else "jsonl"
        symbols = connector_cfg.get("symbols", [])
        if isinstance(symbols, str):
            symbols = [s.strip() for s in symbols.split(",")]
        return cls(
            name=connector_cfg.get("name", conn_type),
            path=_Path(connector_cfg["path"]),
            fmt=fmt,
            symbol=symbols[0] if symbols else "",
        )

    async def on_connect(self) -> None:
        if not self._path.exists():
            raise FileNotFoundError(f"File not found: {self._path}")

    async def on_disconnect(self) -> None:
        pass

    async def _produce(self) -> AsyncGenerator[RawEvent, None]:
        if self._fmt == "csv":
            async for event in self._produce_csv():
                yield event
        else:
            async for event in self._produce_jsonl():
                yield event

    # ---- CSV ----------------------------------------------------------------

    async def _produce_csv(self) -> AsyncGenerator[RawEvent, None]:
        with self._path.open(newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames is None:
                return
            headers_lower = {h.lower() for h in reader.fieldnames}
            missing = _REQUIRED_CSV_COLUMNS - headers_lower
            if missing:
                raise ValueError(f"CSV file {self._path} is missing columns: {missing}")

            for row in reader:
                norm: dict[str, str] = {k.lower(): v for k, v in row.items()}
                event = self._parse_csv_row(norm)
                if event is not None:
                    yield event

    def _parse_csv_row(self, row: dict[str, str]) -> RawEvent | None:
        ts_str = row.get("timestamp", "")
        try:
            occurred_at = datetime.fromisoformat(ts_str)
            if occurred_at.tzinfo is None:
                occurred_at = occurred_at.replace(tzinfo=UTC)
        except ValueError:
            logger.warning("Could not parse timestamp %r — skipping row", ts_str)
            return None

        symbol = row.get("symbol") or self._symbol

        try:
            canonical: dict[str, object] = {
                "symbol": symbol,
                "timestamp": occurred_at.isoformat(),
                "open": str(Decimal(row["open"])),
                "high": str(Decimal(row["high"])),
                "low": str(Decimal(row["low"])),
                "close": str(Decimal(row["close"])),
                "volume": str(Decimal(row["volume"])),
            }
            for k, v in row.items():
                if k not in canonical:
                    canonical[k] = v
        except (InvalidOperation, KeyError):
            logger.warning("Malformed numeric data in CSV row — skipping: %r", row)
            return None

        payload = json.dumps(canonical, default=str).encode()
        sha = sha256_bytes(payload)

        return RawEvent(
            idempotency_key=compute_key(
                source="local",
                dataset="bars",
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=sha,
            ),
            source="local",
            dataset="bars",
            symbol=symbol,
            kind=EventKind.BAR,
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload,
            payload_sha256=sha,
        )

    # ---- JSONL --------------------------------------------------------------

    async def _produce_jsonl(self) -> AsyncGenerator[RawEvent, None]:
        with self._path.open() as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                raw = json.loads(line)
                yield self._parse_jsonl(raw)

    def _parse_jsonl(self, raw: dict[str, object]) -> RawEvent:
        payload_bytes = json.dumps(raw.get("payload", {})).encode()
        occurred_at_str = str(raw.get("occurred_at", ""))
        occurred_at = datetime.fromisoformat(occurred_at_str)
        if occurred_at.tzinfo is None:
            occurred_at = occurred_at.replace(tzinfo=UTC)

        source = str(raw.get("source", "local"))
        dataset = str(raw.get("dataset", "replay"))
        symbol = str(raw.get("symbol", ""))
        payload_sha = sha256_bytes(payload_bytes)

        return RawEvent(
            idempotency_key=compute_key(
                source=source,
                dataset=dataset,
                symbol=symbol,
                occurred_at=occurred_at,
                payload_sha256=payload_sha,
            ),
            source=source,
            dataset=dataset,
            symbol=symbol,
            kind=EventKind(str(raw.get("kind", "raw"))),
            occurred_at=occurred_at,
            received_at=datetime.now(UTC),
            payload=payload_bytes,
            payload_sha256=payload_sha,
        )
