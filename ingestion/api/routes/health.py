from __future__ import annotations

import time

from fastapi import APIRouter

from ingestion.api.schemas import HealthResponse

router = APIRouter()

_start_time: float = 0.0


def set_start_time(t: float) -> None:
    global _start_time
    _start_time = t


@router.get("/health")
async def health() -> HealthResponse:
    return HealthResponse(
        status="ok", uptime_s=round(time.time() - _start_time, 1), version="0.1.0"
    )
