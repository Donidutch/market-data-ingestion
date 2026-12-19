from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request

router = APIRouter()


@router.get("/sinks")
async def sinks(request: Request) -> dict[str, Any]:
    service = request.app.state.ingest_service
    return {"sinks": [s.health() for s in service.sinks]}
