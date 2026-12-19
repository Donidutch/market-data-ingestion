from __future__ import annotations

import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from ingestion.api.routes.health import set_start_time
from ingestion.factory import build_ingest_service

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from fastapi import FastAPI

    from ingestion.core.models import IngestionConfig


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    config: IngestionConfig = app.state.config
    set_start_time(time.time())
    service = await build_ingest_service(config)
    app.state.ingest_service = service

    from ingestion.sinks.duckdb import DuckDbSink

    app.state.duckdb_sink = next((s for s in service.sinks if isinstance(s, DuckDbSink)), None)

    from ingestion.sinks.dashboard_tap import DashboardTapSink

    app.state.dash_tap = next((s for s in service.sinks if isinstance(s, DashboardTapSink)), None)

    await service.start()
    yield
    await service.stop()
