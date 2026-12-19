from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

router = APIRouter()

_MAX_LIMIT = 10_000


class QueryRequest(BaseModel):
    sql: str
    limit: int = 1000


class QueryResponse(BaseModel):
    rows: list[dict[str, Any]]
    count: int


@router.post("/query")
async def run_query(request: Request, body: QueryRequest) -> QueryResponse:
    sink = getattr(request.app.state, "duckdb_sink", None)
    if sink is None:
        raise HTTPException(status_code=503, detail="DuckDB sink is not enabled")

    limit = min(body.limit, _MAX_LIMIT)
    try:
        rows = await sink.query(body.sql, limit=limit)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Query error: {exc}") from exc

    return QueryResponse(rows=rows, count=len(rows))
