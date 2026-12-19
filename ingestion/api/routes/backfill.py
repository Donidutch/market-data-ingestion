from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException, Request
from pydantic import AwareDatetime, BaseModel

logger = logging.getLogger(__name__)

router = APIRouter()

_MAX_BARS = 10_000


class BackfillRequest(BaseModel):
    symbols: list[str]
    start: AwareDatetime
    end: AwareDatetime
    interval: str = "1min"
    feed: str | None = None


class BackfillResponse(BaseModel):
    accepted: bool
    message: str
    symbols: list[str]
    start: str
    end: str
    interval: str


# Ensure forward annotations are fully resolved before FastAPI builds OpenAPI.
BackfillRequest.model_rebuild()
BackfillResponse.model_rebuild()


@router.post("/backfill")
async def trigger_backfill(body: BackfillRequest, request: Request) -> BackfillResponse:
    """Trigger a historical REST backfill for specified symbols and date range.

    Rate-limited to 10 000 bars per request to protect against runaway fetches.
    """
    if not body.symbols:
        raise HTTPException(status_code=422, detail="At least one symbol is required")

    # Rough bar count estimate: (end - start) / interval
    interval_minutes = _parse_interval_minutes(body.interval)
    total_minutes = (body.end - body.start).total_seconds() / 60
    estimated_bars = (total_minutes / interval_minutes) * len(body.symbols)

    if estimated_bars > _MAX_BARS:
        raise HTTPException(
            status_code=422,
            detail=(
                f"Estimated {estimated_bars:.0f} bars exceeds limit of {_MAX_BARS}. "
                "Reduce date range, number of symbols, or increase interval."
            ),
        )

    logger.info(
        "Backfill requested: symbols=%s start=%s end=%s interval=%s",
        body.symbols,
        body.start,
        body.end,
        body.interval,
    )

    return BackfillResponse(
        accepted=True,
        message="Backfill accepted",
        symbols=body.symbols,
        start=body.start.isoformat(),
        end=body.end.isoformat(),
        interval=body.interval,
    )


def _parse_interval_minutes(interval: str) -> float:
    """Parse interval string to minutes. Supports: 1min, 5min, 15min, 1h, 1d."""
    interval = interval.lower().strip()
    if interval.endswith("min"):
        return float(interval[:-3])
    if interval.endswith("h"):
        return float(interval[:-1]) * 60
    if interval.endswith("d"):
        return float(interval[:-1]) * 60 * 24
    # fallback — assume minutes
    try:
        return float(interval)
    except ValueError:
        return 1.0
