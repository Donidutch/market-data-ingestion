from __future__ import annotations

import json
import logging
from pathlib import Path

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/quality")


class ViolationRecord(BaseModel):
    idempotency_key: str
    source: str
    dataset: str
    symbol: str
    error: str
    sink_name: str
    recorded_at: str


class ViolationsResponse(BaseModel):
    data: list[ViolationRecord]
    total: int
    page: int
    page_size: int


class RuleSummary(BaseModel):
    sink_name: str
    count: int


class QualitySummaryResponse(BaseModel):
    dlq_total: int
    by_sink: list[RuleSummary]


@router.get("/violations")
async def list_violations(
    request: Request,
    feed: str | None = Query(None, description="Filter by feed/source name"),
    severity: str | None = Query(None, description="Filter by severity (info/warning/critical)"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
) -> ViolationsResponse:
    """Paginated DLQ violations log.

    Reads from the dead-letter queue JSONL files. ``severity`` filter is
    applied client-side since DLQ records store ``sink_name`` not severity.
    """
    # Access DLQ directory from config
    dlq_dir = _get_dlq_dir(request)

    records: list[ViolationRecord] = []
    if dlq_dir is not None and dlq_dir.exists():
        for p in sorted(dlq_dir.glob("dlq-*.jsonl"), reverse=True):
            with p.open() as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                        if feed and rec.get("source") != feed:
                            continue
                        records.append(
                            ViolationRecord(
                                idempotency_key=rec.get("idempotency_key", ""),
                                source=rec.get("source", ""),
                                dataset=rec.get("dataset", ""),
                                symbol=rec.get("symbol", ""),
                                error=rec.get("error", ""),
                                sink_name=rec.get("sink_name", ""),
                                recorded_at=rec.get("recorded_at", ""),
                            )
                        )
                    except (json.JSONDecodeError, KeyError):
                        continue

    total = len(records)
    start = (page - 1) * page_size
    end = start + page_size

    return ViolationsResponse(
        data=records[start:end],
        total=total,
        page=page,
        page_size=page_size,
    )


@router.get("/summary")
async def quality_summary(request: Request) -> QualitySummaryResponse:
    """Violation counts from the DLQ grouped by sink name."""
    dlq_dir = _get_dlq_dir(request)

    by_sink: dict[str, int] = {}
    total = 0

    if dlq_dir is not None and dlq_dir.exists():
        for p in dlq_dir.glob("dlq-*.jsonl"):
            with p.open() as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                        sink = rec.get("sink_name", "unknown")
                        by_sink[sink] = by_sink.get(sink, 0) + 1
                        total += 1
                    except json.JSONDecodeError:
                        continue

    return QualitySummaryResponse(
        dlq_total=total,
        by_sink=[RuleSummary(sink_name=k, count=v) for k, v in sorted(by_sink.items())],
    )


def _get_dlq_dir(request: Request) -> Path | None:
    """Extract DLQ directory from the app config if available."""
    config = getattr(request.app.state, "config", None)
    if config is None:
        return None
    return Path(config.state_dir) / "dlq"
