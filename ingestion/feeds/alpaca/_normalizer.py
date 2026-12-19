from __future__ import annotations

from typing import Any


def normalize_bar(raw: dict[str, Any]) -> dict[str, Any]:
    """Map Alpaca WebSocket bar fields to canonical keys.

    Alpaca wire format uses short field names:
      ``o`` → open, ``h`` → high, ``l`` → low, ``c`` → close,
      ``v`` → volume, ``vw`` → vwap, ``n`` → trade_count,
      ``t`` → timestamp, ``S`` → symbol

    Parameters
    ----------
    raw:
        A single bar dict received from the Alpaca WS stream.

    Returns
    -------
    dict[str, Any]
        Canonically named bar dict. Unrecognised keys are passed through.
    """
    _BAR_MAP = {
        "o": "open",
        "h": "high",
        "l": "low",
        "c": "close",
        "v": "volume",
        "vw": "vwap",
        "n": "trade_count",
        "t": "timestamp",
        "S": "symbol",
    }
    result: dict[str, Any] = {}
    for k, v in raw.items():
        canonical = _BAR_MAP.get(k, k)
        result[canonical] = v
    return result


def normalize_news(raw: dict[str, Any]) -> dict[str, Any]:
    """Map Alpaca WebSocket news fields to canonical keys.

    Alpaca wire format:
      ``id`` → vendor_event_id, ``headline`` → headline,
      ``summary`` → summary, ``author`` → author,
      ``created_at`` → timestamp, ``updated_at`` → updated_at,
      ``url`` → url, ``content`` → content,
      ``symbols`` → symbols, ``source`` → source_name,
      ``S`` → symbol (for router compatibility)

    Parameters
    ----------
    raw:
        A single news dict received from the Alpaca WS stream.

    Returns
    -------
    dict[str, Any]
        Canonically named news dict.
    """
    _NEWS_MAP = {
        "id": "vendor_event_id",
        "headline": "headline",
        "summary": "summary",
        "author": "author",
        "created_at": "timestamp",
        "updated_at": "updated_at",
        "url": "url",
        "content": "content",
        "symbols": "symbols",
        "source": "source_name",
        "S": "symbol",
    }
    result: dict[str, Any] = {}
    for k, v in raw.items():
        canonical = _NEWS_MAP.get(k, k)
        result[canonical] = v
    return result
