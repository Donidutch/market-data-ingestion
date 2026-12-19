from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime

from fastapi import FastAPI
from fastapi.testclient import TestClient

from ingestion.api.routes import events as events_route
from ingestion.domain.events import EventKind, RawEvent
from ingestion.sinks.dashboard_tap import DashboardTapSink


def _ev(key="n"):
    return RawEvent(
        idempotency_key=key,
        source="rss",
        dataset="news",
        symbol="TSLA",
        kind=EventKind.NEWS,
        occurred_at=datetime(2025, 1, 1, tzinfo=UTC),
        received_at=datetime(2025, 1, 1, tzinfo=UTC),
        payload=b'{"headline":"hi"}',
        payload_sha256="x",
    )


def _app():
    app = FastAPI()
    app.include_router(events_route.router)
    app.state.dash_tap = DashboardTapSink()
    return app


def test_recent_returns_ring():
    app = _app()
    tap = app.state.dash_tap
    for i in range(3):
        asyncio.run(tap.write(_ev(f"e{i}")))
    client = TestClient(app)
    body = client.get("/events/recent?n=2").json()
    assert [e["seq"] for e in body["events"]] == [2, 3]


async def test_stream_yields_event():
    """Verify the live SSE path: subscribe → write → serialize → data line.

    httpx.ASGITransport buffers the full response body before returning, so
    `async with client.stream(...)` blocks until the generator finishes.  We
    therefore drive the ASGI app directly, which lets us interleave writes with
    streaming reads.
    """
    app = _app()
    tap = app.state.dash_tap

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "headers": [],
        "scheme": "http",
        "path": "/events/stream",
        "raw_path": b"/events/stream",
        "query_string": b"",
        "server": ("testserver", 80),
        "client": ("testclient", 50000),
    }

    lines_received: list[str] = []
    response_started = asyncio.Event()

    async def receive() -> dict:
        await asyncio.sleep(30)  # hold connection open; cancelled before this fires
        return {"type": "http.disconnect"}

    async def send(message: dict) -> None:
        if message["type"] == "http.response.start":
            assert message["status"] == 200
            response_started.set()
        elif message["type"] == "http.response.body":
            body = message.get("body", b"")
            if body:
                for raw_line in body.decode().split("\n"):
                    if raw_line:
                        lines_received.append(raw_line)

    app_task = asyncio.create_task(app(scope, receive, send))

    # Wait for headers, then let the generator reach q.get()
    await asyncio.wait_for(response_started.wait(), timeout=2.0)
    await asyncio.sleep(0.05)  # let the generator subscribe

    await tap.write(_ev("live"))

    # Wait for a data line to arrive
    deadline = asyncio.get_event_loop().time() + 2.0
    while not lines_received:
        if asyncio.get_event_loop().time() > deadline:
            break
        await asyncio.sleep(0.01)

    app_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await app_task

    data_lines = [line for line in lines_received if line.startswith("data:")]
    assert data_lines, f"no data line received; got: {lines_received}"
    assert '"kind": "news"' in data_lines[0], f"unexpected line: {data_lines[0]}"
