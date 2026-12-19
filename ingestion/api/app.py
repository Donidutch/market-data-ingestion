from __future__ import annotations

from typing import TYPE_CHECKING, Any

from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi

from ingestion.api.lifespan import lifespan
from ingestion.api.middleware.auth import APIKeyAuthMiddleware
from ingestion.api.routes import (
    alt_collect,
    backfill,
    dash,
    events,
    feeds,
    health,
    metrics,
    quality,
    query,
    sinks,
    status,
)
from ingestion.core.logging import StructlogMiddleware

if TYPE_CHECKING:
    from ingestion.core.models import IngestionConfig


def build_app(config: IngestionConfig) -> FastAPI:
    """FastAPI factory — no module-level side effects."""
    app = FastAPI(title="Ingestion Service", version="0.1.0", lifespan=lifespan)
    app.state.config = config

    # Logging middleware runs outermost (added last = innermost execution)
    app.add_middleware(StructlogMiddleware)

    # Auth middleware — disabled when api_key is None
    app.add_middleware(APIKeyAuthMiddleware, api_key=config.api.api_key)

    app.include_router(health.router)
    app.include_router(status.router)
    app.include_router(dash.router)
    app.include_router(feeds.router)
    app.include_router(backfill.router)
    app.include_router(quality.router)
    app.include_router(metrics.router)
    app.include_router(query.router)
    app.include_router(sinks.router)
    app.include_router(events.router)
    app.include_router(alt_collect.router)

    if config.api.api_key:

        def custom_openapi() -> dict[str, Any]:
            if app.openapi_schema:
                return app.openapi_schema
            schema = get_openapi(title=app.title, version=app.version, routes=app.routes)
            schema.setdefault("components", {}).setdefault("securitySchemes", {})["ApiKeyAuth"] = {
                "type": "apiKey",
                "in": "header",
                "name": "X-API-Key",
            }
            schema["security"] = [{"ApiKeyAuth": []}]
            app.openapi_schema = schema
            return schema

        app.openapi = custom_openapi  # type: ignore[method-assign]

    return app
