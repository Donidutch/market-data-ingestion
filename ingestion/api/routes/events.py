from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from ingestion.dash.serialize import event_to_dict

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

router = APIRouter()


@router.get("/events/recent")
async def recent(request: Request, n: int = 200) -> dict[str, Any]:
    tap = getattr(request.app.state, "dash_tap", None)
    if tap is None:
        return {"events": []}
    return {"events": [event_to_dict(seq, ev) for seq, ev in tap.recent(n)]}


@router.get("/events/stream")
async def stream(request: Request) -> StreamingResponse:
    tap = getattr(request.app.state, "dash_tap", None)

    async def gen() -> AsyncIterator[str]:
        if tap is None:
            return
        q = tap.subscribe()
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    seq, ev = await asyncio.wait_for(q.get(), timeout=15.0)
                except TimeoutError:
                    yield ": heartbeat\n\n"
                    continue
                yield f"data: {json.dumps(event_to_dict(seq, ev))}\n\n"
        finally:
            tap.unsubscribe(q)

    return StreamingResponse(gen(), media_type="text/event-stream")
