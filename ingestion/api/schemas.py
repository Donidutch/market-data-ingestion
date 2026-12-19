from __future__ import annotations

from datetime import datetime  # noqa: TC003

from pydantic import BaseModel


class HealthResponse(BaseModel):
    status: str
    uptime_s: float
    version: str


class FeedStatus(BaseModel):
    name: str
    status: str
    events_total: int
    errors_total: int
    restarts: int
    last_event_at: datetime | None


class StatusResponse(BaseModel):
    feeds: list[FeedStatus]


class FeedListResponse(BaseModel):
    data: list[FeedStatus]


# `from __future__ import annotations` defers annotations as strings.
# model_rebuild() forces Pydantic v2 to resolve them before FastAPI builds
# the OpenAPI schema — required for any model that references non-builtin types.
HealthResponse.model_rebuild()
FeedStatus.model_rebuild()
StatusResponse.model_rebuild()
FeedListResponse.model_rebuild()
