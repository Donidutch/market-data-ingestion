from __future__ import annotations

import hashlib
import json
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from datetime import datetime


def stable_json(obj: Any) -> str:
    """Canonical JSON: sorted keys, no whitespace, deterministic."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str)


def sha256_bytes(data: bytes) -> str:
    """SHA-256 hex digest of raw bytes."""
    return hashlib.sha256(data).hexdigest()


def sha256_text(text: str) -> str:
    """SHA-256 hex digest of a UTF-8 string."""
    return sha256_bytes(text.encode("utf-8"))


def compute_key(
    *,
    source: str,
    dataset: str,
    symbol: str,
    occurred_at: datetime,
    payload_sha256: str,
    vendor_event_id: str | None = None,
    source_offset: int | None = None,
    discriminators: dict[str, str] | None = None,
) -> str:
    """Deterministic idempotency key from event identity fields."""
    parts: dict[str, Any] = {
        "source": source,
        "dataset": dataset,
        "symbol": symbol,
        "occurred_at": occurred_at.isoformat(),
        "payload_sha256": payload_sha256,
    }
    if vendor_event_id is not None:
        parts["vendor_event_id"] = vendor_event_id
    if source_offset is not None:
        parts["source_offset"] = source_offset
    if discriminators:
        parts["discriminators"] = discriminators
    return sha256_text(stable_json(parts))
