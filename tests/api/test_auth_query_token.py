"""The API-key middleware accepts a `?api_key=` query param (for the dashboard
GUI's EventSource, which cannot set request headers) — while still rejecting
missing/wrong keys."""

from __future__ import annotations

from fastapi import FastAPI
from fastapi.testclient import TestClient

from ingestion.api.middleware.auth import APIKeyAuthMiddleware


def _client() -> TestClient:
    app = FastAPI()

    @app.get("/sinks")
    async def sinks() -> dict:
        return {"ok": True}

    app.add_middleware(APIKeyAuthMiddleware, api_key="secret")
    return TestClient(app)


def test_query_param_api_key_authenticates():
    c = _client()
    assert c.get("/sinks").status_code == 401  # no key
    # header still works
    assert c.get("/sinks", headers={"X-API-Key": "secret"}).status_code == 200
    assert c.get("/sinks?api_key=secret").status_code == 200  # query-param channel
    assert c.get("/sinks?api_key=wrong").status_code == 401  # wrong key still rejected
