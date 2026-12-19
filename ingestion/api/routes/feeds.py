from __future__ import annotations

from fastapi import APIRouter, Request

from ingestion.api.schemas import FeedListResponse, FeedStatus

router = APIRouter()


@router.get("/feeds")
async def list_feeds(request: Request) -> FeedListResponse:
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
    return FeedListResponse(data=feeds)
