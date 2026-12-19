from __future__ import annotations

import json
from datetime import UTC, datetime

from ingestion.dash.serialize import event_to_dict
from ingestion.domain.events import EventKind, RawEvent


def _ev() -> RawEvent:
    return RawEvent(
        idempotency_key="rss:tsla:9f2a",
        source="rss_news",
        dataset="news",
        symbol="TSLA",
        kind=EventKind.NEWS,
        occurred_at=datetime(2025, 1, 1, 9, 58, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, 9, 58, tzinfo=UTC),
        payload=json.dumps({"headline": "Tesla cuts prices", "sentiment": -0.3}).encode(),
        payload_sha256="x",
    )


def test_event_to_dict():
    d = event_to_dict(7, _ev())
    assert d["seq"] == 7
    assert d["kind"] == "news"
    assert d["symbol"] == "TSLA"
    assert d["summary"] == "Tesla cuts prices"
    assert d["payload"]["sentiment"] == -0.3
    assert d["idempotency_key"] == "rss:tsla:9f2a"


def test_event_to_dict_handles_non_json_payload():
    ev = _ev()
    object.__setattr__(ev, "payload", b"\xff\xfenot json")
    d = event_to_dict(1, ev)
    assert isinstance(d["payload"], str)
    assert d["summary"] == ""
