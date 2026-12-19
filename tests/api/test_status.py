from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import pytest
import yaml
from httpx import ASGITransport, AsyncClient

from ingestion.api.app import build_app
from ingestion.api.middleware.logging import configure_logging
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
    mock_service = MagicMock()
    mock_service.connectors = {}
    app.state.ingest_service = mock_service
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def test_status_returns_feeds(client: AsyncClient) -> None:
    resp = await client.get("/status")
    assert resp.status_code == 200
    assert "feeds" in resp.json()


async def test_feeds_list(client: AsyncClient) -> None:
    resp = await client.get("/feeds")
    assert resp.status_code == 200
    assert isinstance(resp.json()["data"], list)


def test_configure_logging_accepts_multiple_styles() -> None:
    configure_logging(level="info", style="console", service="test-ingestion")
    configure_logging(level="info", style="json", service="test-ingestion")
    configure_logging(level="info", style="logfmt", service="test-ingestion")
