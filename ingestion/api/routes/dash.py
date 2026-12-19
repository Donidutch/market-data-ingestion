from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import FileResponse

router = APIRouter()

# ingestion/api/routes/dash.py → parents[2] == ingestion/
_INDEX = Path(__file__).resolve().parents[2] / "dash" / "web" / "index.html"


@router.get("/dash")
async def dash() -> FileResponse:
    return FileResponse(_INDEX, media_type="text/html")
