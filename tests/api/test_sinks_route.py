from __future__ import annotations

from fastapi import FastAPI
from fastapi.testclient import TestClient

from ingestion.api.routes import sinks as sinks_route
from ingestion.sinks.dashboard_tap import DashboardTapSink
from ingestion.sinks.stream import InMemoryStreamSink


class _FakeService:
    def __init__(self, sinks):
        self._s = sinks

    @property
    def sinks(self):
        return self._s


def _app() -> FastAPI:
    app = FastAPI()
    app.include_router(sinks_route.router)
    app.state.ingest_service = _FakeService([DashboardTapSink(), InMemoryStreamSink()])
    return app


def test_sinks_route_returns_health():
    client = TestClient(_app())
    resp = client.get("/sinks")
    assert resp.status_code == 200
    names = {s["name"] for s in resp.json()["sinks"]}
    assert names == {"dashboard_tap", "stream"}
