from __future__ import annotations

from fastapi import FastAPI
from fastapi.testclient import TestClient

from ingestion.api.routes import dash as dash_route


def test_dash_serves_html():
    app = FastAPI()
    app.include_router(dash_route.router)
    resp = TestClient(app).get("/dash")
    assert resp.status_code == 200
    assert "text/html" in resp.headers["content-type"]
    assert "Ingestion" in resp.text
