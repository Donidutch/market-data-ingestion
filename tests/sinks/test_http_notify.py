"""Circuit-breaker behaviour for the HTTP notify sink.

When the trading gateway is unreachable, the sink must NOT attempt one
connection (and emit one log line) per event — a high-rate feed would produce
millions. After ``circuit_threshold`` consecutive failures it opens the circuit
and skips events until ``circuit_cooldown`` elapses, then probes once.
"""

from __future__ import annotations

from datetime import UTC, datetime

import httpx

import ingestion.sinks.http_notify as http_notify
from ingestion.domain.events import EventKind, RawEvent
from ingestion.sinks.http_notify import HttpNotifySink


def _news_event(key: str = "n") -> RawEvent:
    return RawEvent(
        idempotency_key=key,
        source="test",
        dataset="news",
        symbol="AAPL",
        kind=EventKind.NEWS,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, tzinfo=UTC),
        payload=b'{"headline": "x", "symbols": ["AAPL"]}',
        payload_sha256="abc",
    )


def _install_fake_client(monkeypatch, *, down: dict[str, bool], counter: dict[str, int]) -> None:
    """Replace httpx.AsyncClient with a fake whose POST is wired to ``down``/``counter``."""

    class _Resp:
        status_code = 200
        text = ""

    class _FakeClient:
        def __init__(self, *_a, **_k) -> None:
            pass

        async def __aenter__(self) -> _FakeClient:
            return self

        async def __aexit__(self, *_a) -> bool:
            return False

        async def post(self, *_a, **_k):
            counter["posts"] += 1
            if down["down"]:
                raise httpx.ConnectError("All connection attempts failed")
            return _Resp()

    monkeypatch.setattr(httpx, "AsyncClient", _FakeClient)


async def test_circuit_breaker_stops_storm(monkeypatch) -> None:
    counter = {"posts": 0}
    _install_fake_client(monkeypatch, down={"down": True}, counter=counter)

    sink = HttpNotifySink(circuit_threshold=3, circuit_cooldown=30.0)
    for i in range(1000):
        await sink.write(_news_event(f"n{i}"))

    # Without the breaker this would be 1000 connection attempts. With it, the
    # circuit opens after the 3rd consecutive failure and the rest are skipped.
    assert counter["posts"] == 3


async def test_circuit_recovers_after_cooldown(monkeypatch) -> None:
    clock = {"t": 1000.0}
    monkeypatch.setattr(http_notify.time, "monotonic", lambda: clock["t"])
    counter = {"posts": 0}
    down = {"down": True}
    _install_fake_client(monkeypatch, down=down, counter=counter)

    sink = HttpNotifySink(circuit_threshold=2, circuit_cooldown=30.0)

    # Two consecutive failures trip the breaker.
    for i in range(10):
        await sink.write(_news_event(f"a{i}"))
    assert counter["posts"] == 2

    # Within the cooldown window nothing is attempted.
    clock["t"] += 10
    for i in range(10):
        await sink.write(_news_event(f"b{i}"))
    assert counter["posts"] == 2

    # Cooldown elapsed and gateway back: one probe succeeds and closes the circuit.
    clock["t"] += 31
    down["down"] = False
    await sink.write(_news_event("probe"))
    assert counter["posts"] == 3

    # Circuit closed: subsequent writes flow normally again.
    await sink.write(_news_event("after"))
    assert counter["posts"] == 4
