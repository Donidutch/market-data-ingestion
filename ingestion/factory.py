from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import TYPE_CHECKING

from ingestion.commit.transaction import CommitTransaction
from ingestion.core.archive import RawArchive
from ingestion.core.checkpoints import SQLiteCheckpointStore
from ingestion.core.dlq import DeadLetterQueue
from ingestion.core.ledger import SQLiteEventLedger
from ingestion.feeds.registry import FeedRegistry, get_default_registry
from ingestion.quality.engine import QualityEngine
from ingestion.quality.freshness import FreshnessRule
from ingestion.quality.outliers import OutlierRule
from ingestion.quality.schema_drift import SchemaDriftRule
from ingestion.quality.sequence import SequenceRule
from ingestion.service import IngestService
from ingestion.sinks.dashboard_tap import DashboardTapSink
from ingestion.sinks.http_notify import HttpNotifySink

if TYPE_CHECKING:
    from ingestion.connectors.base import BaseConnector
    from ingestion.core.models import FeedConfig, IngestionConfig
    from ingestion.sinks.base import SinkBase

logger = logging.getLogger(__name__)


async def build_ingest_service(
    config: IngestionConfig,
    registry: FeedRegistry | None = None,
) -> IngestService:
    """Single composition root — wires all components from config.

    Parameters
    ----------
    config:
        Parsed ingestion configuration.
    registry:
        Optional feed registry override. Defaults to the module-level
        registry populated with all built-in feed types.
    """
    state_dir = Path(config.state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)

    ledger = SQLiteEventLedger(state_dir / "ledger.db")
    await ledger.initialize()

    checkpoints = SQLiteCheckpointStore(state_dir / "checkpoints.db")
    await checkpoints.initialize()

    archive = RawArchive(state_dir / "archive")
    dlq = DeadLetterQueue(state_dir / "dlq")

    secondary_sinks = _build_sinks(config)

    commit_tx = CommitTransaction(
        ledger=ledger,
        archive=archive,
        dlq=dlq,
        secondary_sinks=secondary_sinks,
        quality_engine=QualityEngine(
            rules=[
                FreshnessRule(threshold_s=config.quality.freshness_threshold_s),
                SequenceRule(),
                SchemaDriftRule(
                    severity=(
                        "critical" if config.quality.schema_drift_action == "error" else "warning"
                    )
                ),
                OutlierRule(sigma=config.quality.outlier_sigma),
            ]
        ),
    )

    service = IngestService(commit_tx=commit_tx)

    feed_registry = registry if registry is not None else get_default_registry()

    for feed_cfg in config.feeds:
        connector = _build_connector(feed_cfg, feed_registry, checkpoints)
        if connector is not None:
            service.add_connector(connector)

    return service


def _build_sinks(config: IngestionConfig) -> list[SinkBase]:
    """Build secondary sinks from config and env vars."""
    sinks: list[SinkBase] = []

    # DuckDB
    if config.sinks.duckdb.enabled:
        from ingestion.sinks.duckdb import DuckDbSink

        sinks.append(
            DuckDbSink(config.sinks.duckdb.path, batch_size=config.sinks.duckdb.batch_size)
        )
        logger.info("DuckDbSink → %s", config.sinks.duckdb.path)

    # Postgres
    if config.sinks.postgres.enabled and config.sinks.postgres.dsn:
        try:
            import asyncio

            import asyncpg

            from ingestion.sinks.postgres import PostgresSink

            pool = asyncio.get_event_loop().run_until_complete(
                asyncpg.create_pool(config.sinks.postgres.dsn)
            )
            sinks.append(PostgresSink(pool=pool, batch_size=config.sinks.postgres.batch_size))
            logger.info("PostgresSink → %s", config.sinks.postgres.dsn)
        except Exception:
            logger.exception("Failed to initialise PostgresSink")

    # Kafka
    if config.sinks.kafka.enabled:
        from ingestion.sinks.kafka import KafkaSink

        sinks.append(
            KafkaSink(
                bootstrap_servers=config.sinks.kafka.bootstrap_servers,
                topic_prefix=config.sinks.kafka.topic_prefix,
            )
        )
        logger.info("KafkaSink → %s", config.sinks.kafka.bootstrap_servers)

    # Redis Streams
    if config.sinks.redis.enabled and config.sinks.redis.url:
        try:
            from ingestion.sinks.redis import RedisSink

            sinks.append(
                RedisSink(
                    redis_url=config.sinks.redis.url,
                    stream_prefix=config.sinks.redis.stream_prefix,
                    maxlen=config.sinks.redis.maxlen,
                    batch_size=config.sinks.redis.batch_size,
                )
            )
            logger.info(
                "RedisSink → %s (prefix=%s)",
                config.sinks.redis.url,
                config.sinks.redis.stream_prefix,
            )
        except ImportError:
            logger.warning("redis package not installed — RedisSink disabled")
        except Exception:
            logger.exception("Failed to initialise RedisSink")

    # HttpNotify (env-var driven)
    gateway_url = os.getenv("TRADING_GATEWAY_URL")
    if gateway_url:
        api_key = os.getenv("QUANTAPP_API_KEY", "")
        forward_bars = os.getenv("FORWARD_BARS_TO_GATEWAY", "").lower() in (
            "1",
            "true",
            "yes",
        )
        sinks.append(
            HttpNotifySink(gateway_url=gateway_url, api_key=api_key, forward_bars=forward_bars)
        )
        logger.info("HttpNotifySink → %s (forward_bars=%s)", gateway_url, forward_bars)

    sinks.append(DashboardTapSink())
    logger.info("DashboardTapSink attached (ring=500)")
    return sinks


def _build_connector(
    feed_cfg: FeedConfig,
    registry: FeedRegistry,
    checkpoints: SQLiteCheckpointStore,
) -> BaseConnector | None:
    if feed_cfg.type not in registry:
        logger.warning(
            "Feed %r: unknown type %r — skipping. Available: %s",
            feed_cfg.name,
            feed_cfg.type,
            registry.registered_types(),
        )
        return None

    try:
        cls = registry.get(feed_cfg.type)
        return cls.from_dict(feed_cfg.to_connector_dict(), checkpoints)
    except Exception:
        logger.exception("Failed to build connector for feed %r", feed_cfg.name)
        return None
