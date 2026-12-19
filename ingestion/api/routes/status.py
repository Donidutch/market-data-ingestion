from __future__ import annotations

from fastapi import APIRouter, Request

from ingestion.api.schemas import FeedStatus, StatusResponse

router = APIRouter()


@router.get("/status")
async def status(request: Request) -> StatusResponse:
    service = request.app.state.ingest_service
    feeds = []
    for name, connector in service.connectors.items():
        h = connector.health
        feeds.append(
            FeedStatus(
                name=name,
                status=h.status.value,
                events_total=h.events_total,
                errors_total=h.errors_total,
                restarts=h.restarts,
                last_event_at=h.last_event_at,
            )
        )
    return StatusResponse(feeds=feeds)
