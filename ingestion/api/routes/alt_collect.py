"""On-demand single-symbol alt-data collection.

Fetches a small set of alt-data feeds once for one symbol and commits the
results through the same commit/dedup/sink pipeline as the live polling
connectors — for symbols that aren't in the statically-configured feed
list (``configs/alt_data_service.yaml``).

Register with: POST /alt-data/{symbol}/collect
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import APIRouter, HTTPException, Request

from ingestion.connectors.rest import RestConnector
from ingestion.core.models import FeedConfig
from ingestion.feeds.registry import get_default_registry

logger = logging.getLogger(__name__)

router = APIRouter()

# Feed types cheap and reliable enough to run synchronously, one-shot, on request.
_ON_DEMAND_FEEDS: tuple[dict[str, Any], ...] = (
    {"type": "yahoo_filings_rest", "label": "yahoo_filings"},
    {"type": "finnews_rest", "label": "yahoo_news", "source": "yahoo"},
    {"type": "earnings_rest", "label": "earnings"},
    {"type": "yahoo_earnings_history_rest", "label": "earnings_history"},
    {"type": "reddit_sentiment_rest", "label": "reddit_sentiment"},
    {"type": "stocktwits_rest", "label": "stocktwits"},
    {"type": "congress_trades_rest", "label": "congress_trades"},
)


@router.post("/alt-data/{symbol}/collect")
async def collect_symbol(symbol: str, request: Request) -> dict[str, Any]:
    """Trigger a one-shot alt-data fetch for a single symbol outside the static feed config."""
    symbol = symbol.strip().upper()
    if not symbol:
        raise HTTPException(status_code=422, detail="symbol is required")

    service = request.app.state.ingest_service
    registry = get_default_registry()
    results: dict[str, Any] = {}

    for spec in _ON_DEMAND_FEEDS:
        feed_type = spec["type"]
        label = spec["label"]
        extra = {k: v for k, v in spec.items() if k not in ("type", "label")}

        try:
            cls = registry.get(feed_type)
            cfg = FeedConfig(
                name=f"ondemand_{label}_{symbol}", type=feed_type, symbols=[symbol], **extra
            )
            connector = cls.from_dict(cfg.to_connector_dict(), None)
            if not isinstance(connector, RestConnector):
                raise TypeError(f"{cls.__name__} is not a RestConnector (fetch_page unavailable)")
        except Exception as exc:
            logger.warning(
                "on-demand collect: failed to build %s for %s: %s", feed_type, symbol, exc
            )
            results[label] = {"error": str(exc)}
            continue

        try:
            await connector.connect()
            page = await connector.fetch_page()
            committed = 0
            duplicates = 0
            for raw in page:
                event = connector.parse_event(raw)
                result = await service.commit_event(event)
                if result.duplicate:
                    duplicates += 1
                elif result.committed:
                    committed += 1
            results[label] = {
                "fetched": len(page),
                "committed": committed,
                "duplicates": duplicates,
            }
        except Exception as exc:
            logger.warning("on-demand collect: %s failed for %s: %s", feed_type, symbol, exc)
            results[label] = {"error": str(exc)}
        finally:
            try:
                await connector.disconnect()
            except Exception:
                logger.debug(
                    "on-demand collect: disconnect failed for %s", feed_type, exc_info=True
                )

    return {"symbol": symbol, "results": results}
