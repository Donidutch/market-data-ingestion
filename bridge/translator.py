from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from ingestion.domain.events import (
    AppRankingEvent,
    BarEvent,
    CongressTradeEvent,
    FilingEvent,
    JobPostingsEvent,
    PatentEvent,
    RawEvent,
    SentimentEvent,
    ShippingEvent,
)


def _parse_ts(data: dict[str, Any], fallback: datetime) -> datetime:
    ts_raw = data.get("timestamp", fallback.isoformat())
    ts = datetime.fromisoformat(ts_raw) if isinstance(ts_raw, str) else fallback
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    return ts


def translate_bar(event: RawEvent) -> BarEvent:
    """Translate RawEvent bar payload into typed BarEvent. Preserves Decimal."""
    data = json.loads(event.payload)
    ts = _parse_ts(data, event.occurred_at)
    return BarEvent(
        symbol=data.get("symbol", event.symbol),
        timestamp=ts,
        interval=data.get("interval", "1min"),
        open=Decimal(str(data["open"])),
        high=Decimal(str(data["high"])),
        low=Decimal(str(data["low"])),
        close=Decimal(str(data["close"])),
        volume=Decimal(str(data["volume"])),
        vwap=Decimal(str(data["vwap"])) if data.get("vwap") else None,
        trade_count=data.get("trade_count"),
    )


def translate_news(event: RawEvent) -> list[dict[str, Any]]:
    """Translate RawEvent news payload into notify-ready dicts.

    Returns a list because a single news event may reference multiple symbols.
    Each dict matches the NewsNotifyRequest schema on the trading gateway.
    """
    data = json.loads(event.payload)
    symbols = data.get("symbols", [event.symbol])
    ts = _parse_ts(data, event.occurred_at)
    return [
        {
            "symbol": sym,
            "headline": data.get("headline", ""),
            "source": event.source,
            "url": data.get("source_url", data.get("url", "")),
            "timestamp": ts.isoformat(),
            "sentiment": data.get("sentiment", 0.0),
        }
        for sym in symbols
    ]


def translate_earnings(event: RawEvent) -> dict[str, Any]:
    """Translate RawEvent earnings payload into a notify-ready dict."""
    data = json.loads(event.payload)
    return {
        "symbol": data.get("symbol", event.symbol),
        "earnings_date": data.get("earnings_date", event.occurred_at.isoformat()),
        "eps_estimate": data.get("eps_estimate"),
        "eps_actual": data.get("eps_actual"),
        "revenue_estimate": data.get("revenue_estimate"),
        "revenue_actual": data.get("revenue_actual"),
        "fiscal_period": data.get("fiscal_period"),
        "time_of_day": data.get("time_of_day"),
    }


def translate_transcript(event: RawEvent) -> dict[str, Any]:
    """Translate RawEvent transcript payload into a notify-ready dict."""
    data = json.loads(event.payload)
    ts = _parse_ts(data, event.occurred_at)
    return {
        "symbol": data.get("symbol", event.symbol),
        "quarter": data.get("quarter", ""),
        "title": data.get("title", ""),
        "full_text": data.get("full_text", ""),
        "source": event.source,
        "timestamp": ts.isoformat(),
    }


def translate_filing(event: RawEvent) -> FilingEvent:
    """Translate RawEvent filing payload into typed FilingEvent."""
    data = json.loads(event.payload)
    return FilingEvent(
        symbol=data.get("symbol", event.symbol),
        company=data.get("company", ""),
        cik=data.get("cik", ""),
        form_type=data.get("form_type", ""),
        filing_date=data.get("filing_date", ""),
        accession_number=data.get("accession_number", ""),
        description=data.get("description", ""),
    )


def translate_sentiment(event: RawEvent) -> SentimentEvent:
    """Translate RawEvent sentiment payload into typed SentimentEvent."""
    data = json.loads(event.payload)
    ts = _parse_ts(data, event.occurred_at)
    return SentimentEvent(
        symbol=data.get("symbol", event.symbol),
        source=data.get("source", event.source),
        sentiment_score=float(data.get("sentiment_score", 0.0)),
        mention_count=int(data.get("mention_count", 0)),
        as_of=ts,
        metadata={
            k: v
            for k, v in data.items()
            if k not in {"symbol", "source", "sentiment_score", "mention_count", "as_of"}
        },
    )


def _parse_as_of(data: dict[str, Any], fallback: datetime) -> datetime:
    raw = data.get("as_of")
    if not raw:
        return fallback
    try:
        return datetime.fromisoformat(str(raw))
    except ValueError:
        return fallback


def translate_congress_trade(event: RawEvent) -> CongressTradeEvent:
    """Translate RawEvent congressional-trade payload into a typed event."""
    data = json.loads(event.payload)
    return CongressTradeEvent(
        symbol=data.get("symbol", event.symbol),
        politician=data.get("politician", ""),
        chamber=data.get("chamber", ""),
        transaction_type=data.get("transaction_type", ""),
        amount_range=data.get("amount_range", ""),
        transaction_date=data.get("transaction_date", ""),
        disclosure_date=data.get("disclosure_date", ""),
        asset_description=data.get("asset_description", ""),
    )


def translate_patent(event: RawEvent) -> PatentEvent:
    """Translate RawEvent patent payload into a typed PatentEvent."""
    data = json.loads(event.payload)
    return PatentEvent(
        symbol=data.get("symbol", event.symbol),
        assignee=data.get("assignee", ""),
        patent_number=data.get("patent_number", ""),
        title=data.get("title", ""),
        grant_date=data.get("grant_date", ""),
        filing_date=data.get("filing_date", ""),
        patent_type=data.get("patent_type", ""),
    )


def translate_job_postings(event: RawEvent) -> JobPostingsEvent:
    """Translate RawEvent job-postings payload into a typed event."""
    data = json.loads(event.payload)
    return JobPostingsEvent(
        symbol=data.get("symbol", event.symbol),
        company=data.get("company", ""),
        posting_count=int(data.get("posting_count", 0)),
        as_of=_parse_as_of(data, event.occurred_at),
        source=data.get("source", event.source),
        metadata={
            k: v
            for k, v in data.items()
            if k not in {"symbol", "company", "posting_count", "as_of", "source"}
        },
    )


def translate_app_ranking(event: RawEvent) -> AppRankingEvent:
    """Translate RawEvent app-ranking payload into a typed event."""
    data = json.loads(event.payload)
    return AppRankingEvent(
        symbol=data.get("symbol", event.symbol),
        app_id=data.get("app_id", ""),
        app_name=data.get("app_name", ""),
        rank=int(data.get("rank", 0)),
        category=data.get("category", ""),
        country=data.get("country", ""),
        platform=data.get("platform", ""),
        as_of=_parse_as_of(data, event.occurred_at),
    )


def translate_shipping(event: RawEvent) -> ShippingEvent:
    """Translate RawEvent shipping/AIS payload into a typed ShippingEvent."""
    data = json.loads(event.payload)
    return ShippingEvent(
        symbol=data.get("symbol", event.symbol),
        mmsi=data.get("mmsi", ""),
        vessel_name=data.get("vessel_name", ""),
        ship_type=data.get("ship_type", ""),
        latitude=float(data.get("latitude", 0.0)),
        longitude=float(data.get("longitude", 0.0)),
        speed=float(data.get("speed", 0.0)),
        destination=data.get("destination", ""),
        as_of=_parse_as_of(data, event.occurred_at),
    )
