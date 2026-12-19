from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
import yaml
from httpx import ASGITransport, AsyncClient

from ingestion.api.app import build_app
from ingestion.core.loader import load_config

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path


@pytest.fixture
def config_path(tmp_path: Path) -> Path:
    path = tmp_path / "test.yaml"
    config = {
        "ingestion": {
            "state_dir": str(tmp_path / "data"),
            "feeds": [],
            "sinks": {
                "postgres": {"enabled": False},
                "duckdb": {"enabled": False},
                "kafka": {"enabled": False},
            },
            "quality": {
                "freshness_threshold_s": 3600,
                "schema_drift_action": "warn",
                "outlier_sigma": 4.0,
            },
            "api": {"port": 8001, "log_level": "info"},
        }
    }
    path.write_text(yaml.dump(config))
    return path


@pytest.fixture
async def client(config_path: Path) -> AsyncGenerator[AsyncClient, None]:
    config = load_config(config_path)
    app = build_app(config)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def test_health_returns_200(client: AsyncClient) -> None:
    resp = await client.get("/health")
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "ok"
    assert "uptime_s" in data
    assert "version" in data


async def test_health_includes_request_id_header(client: AsyncClient) -> None:
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.headers["X-Request-Id"]
