from __future__ import annotations

from typing import TYPE_CHECKING

from pydantic import BaseModel, ConfigDict

if TYPE_CHECKING:
    from datetime import datetime
    from decimal import Decimal


class _StrictBase(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)


class RawBar(_StrictBase):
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


class RawNews(_StrictBase):
    headline: str
    body: str
    source_url: str
    symbols: list[str]
    published_at: datetime
    sentiment: float | None = None


class RawQuote(_StrictBase):
    symbol: str
    timestamp: datetime
    bid: Decimal
    ask: Decimal
    bid_size: Decimal
    ask_size: Decimal
