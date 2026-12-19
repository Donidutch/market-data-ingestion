"""RawEvent → JSON-able dashboard dict."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ingestion.domain.events import RawEvent


def _safe_payload(event: RawEvent) -> object:
    try:
        return json.loads(event.payload)
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError, ValueError):
        try:
            return event.payload.decode("utf-8", "replace")[:500]
        except Exception:
            return None


def _summary(kind: str, data: object) -> str:
    if not isinstance(data, dict):
        return ""
    if kind == "news":
        return str(data.get("headline") or data.get("title") or "")[:80]
    if kind == "quote":
        bid = data.get("bid_price", data.get("bid", "?"))
        ask = data.get("ask_price", data.get("ask", "?"))
        return f"{bid}/{ask}"
    if kind == "bar":
        return f"O{data.get('open', '?')} C{data.get('close', '?')}"
    if kind == "earnings":
        return f"eps {data.get('eps_actual', data.get('eps_estimate', '?'))}"
    return ""


def event_to_dict(seq: int, event: RawEvent) -> dict[str, object]:
    payload = _safe_payload(event)
    kind = event.kind.value
    return {
        "seq": seq,
        "ts": event.occurred_at.isoformat(),
        "kind": kind,
        "symbol": event.symbol,
        "source": event.source,
        "dataset": event.dataset,
        "idempotency_key": event.idempotency_key,
        "summary": _summary(kind, payload),
        "payload": payload,
    }
