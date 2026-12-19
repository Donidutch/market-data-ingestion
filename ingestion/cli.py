"""Run a single feed from a YAML config file.

Usage:
    python -m ingestion run configs/rest_polling.example.yaml --max-events 100
    python -m ingestion run configs/websocket.example.yaml --log-level debug
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from ingestion.commit.transaction import CommitTransaction
from ingestion.core.archive import RawArchive
from ingestion.core.checkpoints import SQLiteCheckpointStore
from ingestion.core.dlq import DeadLetterQueue
from ingestion.core.ledger import SQLiteEventLedger

if TYPE_CHECKING:
    from ingestion.connectors.base import BaseConnector

logger = logging.getLogger(__name__)


def load_feed_config(path: Path) -> dict[str, Any]:
    with path.open() as f:
        data: dict[str, Any] = yaml.safe_load(f)
    return data


async def run_feed(
    config_path: Path, *, max_events: int | None = None, state_dir: Path | None = None
) -> None:
    cfg = load_feed_config(config_path)
    state = state_dir or Path(cfg.get("state_dir", "./data"))
    state.mkdir(parents=True, exist_ok=True)

    ledger = SQLiteEventLedger(state / "ledger.db")
    await ledger.initialize()

    checkpoints = SQLiteCheckpointStore(state / "checkpoints.db")
    await checkpoints.initialize()

    archive = RawArchive(state / "archive")
    dlq = DeadLetterQueue(state / "dlq")

    secondary_sinks = []
    if notify_cfg := cfg.get("http_notify"):
        from ingestion.sinks.http_notify import HttpNotifySink

        secondary_sinks.append(
            HttpNotifySink(
                gateway_url=notify_cfg.get("gateway_url", "http://localhost:8000"),
                api_key=notify_cfg.get("api_key", ""),
                timeout=float(notify_cfg.get("timeout", 5.0)),
            )
        )
        logger.info(
            "HttpNotifySink → %s",
            notify_cfg.get("gateway_url", "http://localhost:8000"),
        )

    commit_tx = CommitTransaction(
        ledger=ledger,
        archive=archive,
        dlq=dlq,
        secondary_sinks=secondary_sinks,
    )

    connector = _build_connector(cfg, checkpoints)

    emitted = 0
    try:
        await connector.connect()
        logger.info("Running %s (max_events=%s)", connector.name, max_events)
        async for event in connector.stream():
            result = await commit_tx.commit(event)
            if result.committed:
                emitted += 1
                if emitted % 100 == 0:
                    logger.info("Committed %d events", emitted)
            elif result.duplicate:
                logger.debug("Duplicate: %s", event.idempotency_key)

            if max_events is not None and emitted >= max_events:
                logger.info("Reached max_events=%d, stopping", max_events)
                break
    except KeyboardInterrupt:
        logger.info("Interrupted")
    finally:
        await connector.disconnect()
        await ledger.close()
        await checkpoints.close()
        logger.info("Done — %d events committed", emitted)


def _build_connector(cfg: dict[str, Any], checkpoints: SQLiteCheckpointStore) -> BaseConnector:
    # Handle service-style config: ingestion.feeds[0]
    if "ingestion" in cfg:
        feeds = cfg["ingestion"].get("feeds", [])
        if not feeds:
            raise ValueError("No feeds defined under 'ingestion.feeds' in config")
        connector_cfg = feeds[0]
        cfg = {"connector": connector_cfg}
    # Handle service-style config: feeds[0] at root level
    elif "feeds" in cfg and "type" not in cfg and "connector" not in cfg:
        feeds = cfg.get("feeds", [])
        if not isinstance(feeds, list) or not feeds:
            raise ValueError("No feeds defined under 'feeds' in config")
        connector_cfg = feeds[0]
        cfg = {"connector": connector_cfg}
    else:
        connector_cfg = cfg.get("connector", cfg)

    if not isinstance(connector_cfg, dict):
        raise ValueError("Connector config must be a mapping with at least a 'type' field")
    if "type" not in connector_cfg:
        raise ValueError(
            "Missing connector type: expected one of 'connector.type', 'feeds[0].type',"
            " or 'ingestion.feeds[0].type'"
        )

    conn_type = connector_cfg["type"]

    if conn_type == "rest":
        from ingestion.connectors.rest import GenericRestConnector

        return GenericRestConnector.from_dict(cfg, checkpoints)

    from ingestion.feeds.registry import get_default_registry

    registry = get_default_registry()
    cls = registry.get(conn_type)
    return cls.from_dict(cfg, checkpoints)
