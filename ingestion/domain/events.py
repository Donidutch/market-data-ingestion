from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from datetime import datetime
    from decimal import Decimal
    from typing import Any


class EventKind(enum.Enum):
    BAR = "bar"
    QUOTE = "quote"
    NEWS = "news"
    EARNINGS = "earnings"
    TRANSCRIPT = "transcript"
    FILING = "filing"
    SENTIMENT = "sentiment"
    CONGRESS_TRADE = "congress_trade"
    PATENT = "patent"
    JOB_POSTINGS = "job_postings"
    APP_RANKING = "app_ranking"
    SHIPPING = "shipping"
    RAW = "raw"


@dataclass(frozen=True, slots=True)
class Event:
    """Immutable ingestion event with deterministic idempotency key."""

    idempotency_key: str
    source: str
    dataset: str
    symbol: str
    kind: EventKind
    occurred_at: datetime
    received_at: datetime
    payload: bytes
    payload_sha256: str
    vendor_event_id: str | None = None
    source_offset: int | None = None


@dataclass(frozen=True, slots=True)
class RawEvent:
    """Immutable ingestion event with deterministic idempotency key."""

    idempotency_key: str
    source: str
    dataset: str
    symbol: str
    kind: EventKind
    occurred_at: datetime
    received_at: datetime
    payload: bytes
    payload_sha256: str
    vendor_event_id: str | None = None
    source_offset: int | None = None


@dataclass(frozen=True, slots=True)
class BarEvent:
    """Parsed OHLCV bar — all prices as Decimal."""

    symbol: str
    timestamp: datetime
    interval: str
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    vwap: Decimal | None = None
    trade_count: int | None = None


@dataclass(frozen=True, slots=True)
class NewsEvent:
    """Parsed news event."""

    headline: str
    body: str
    source_url: str
    symbols: list[str]
    published_at: datetime
    sentiment: float | None = None


@dataclass(frozen=True, slots=True)
class QuoteEvent:
    """Parsed quote event — bid/ask as Decimal."""

    symbol: str
    timestamp: datetime
    bid: Decimal
    ask: Decimal
    bid_size: Decimal
    ask_size: Decimal


@dataclass(frozen=True, slots=True)
class FilingEvent:
    """Parsed SEC filing event."""

    symbol: str
    company: str
    cik: str
    form_type: str
    filing_date: str
    accession_number: str
    description: str


@dataclass(frozen=True, slots=True)
class SentimentEvent:
    """Parsed sentiment event from social/community sources."""

    symbol: str
    source: str
    sentiment_score: float
    mention_count: int
    as_of: datetime
    metadata: dict[str, Any]


@dataclass(frozen=True, slots=True)
class CongressTradeEvent:
    """Parsed congressional (House/Senate) stock-trade disclosure."""

    symbol: str
    politician: str
    chamber: str
    transaction_type: str
    amount_range: str
    transaction_date: str
    disclosure_date: str
    asset_description: str


@dataclass(frozen=True, slots=True)
class PatentEvent:
    """Parsed patent grant/application tied to a tracked assignee."""

    symbol: str
    assignee: str
    patent_number: str
    title: str
    grant_date: str
    filing_date: str
    patent_type: str


@dataclass(frozen=True, slots=True)
class JobPostingsEvent:
    """Job-postings velocity snapshot for a company."""

    symbol: str
    company: str
    posting_count: int
    as_of: datetime
    source: str
    metadata: dict[str, Any]


@dataclass(frozen=True, slots=True)
class AppRankingEvent:
    """App-store download/ranking snapshot for a company's app."""

    symbol: str
    app_id: str
    app_name: str
    rank: int
    category: str
    country: str
    platform: str
    as_of: datetime


@dataclass(frozen=True, slots=True)
class ShippingEvent:
    """Vessel position / AIS snapshot, optionally mapped to a ticker/commodity."""

    symbol: str
    mmsi: str
    vessel_name: str
    ship_type: str
    latitude: float
    longitude: float
    speed: float
    destination: str
    as_of: datetime
