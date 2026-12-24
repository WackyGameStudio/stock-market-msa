import logging

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from fastapi.responses import JSONResponse
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.schemas import (
    BatchRunSummary,
    DlqEventItem,
    DlqListResponse,
    DlqReprocessResponse,
    PipelineHealthResponse,
    SourceHealthSummary,
)
from core.processor.dlq import reprocess_dlq
from core.shared.config import get_settings
from core.shared.db import get_db_session
from core.shared.logging import get_trace_id
from core.shared.models import BatchJobRun, DlqEvent, RawIngestQueue, SourcePollStatus

logger = logging.getLogger(__name__)
router = APIRouter(tags=["health"])


@router.get("/v1/health/pipeline", response_model=PipelineHealthResponse)
async def health_pipeline(
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> JSONResponse:
    trace_id = get_trace_id()
    try:
        await session.execute(text("SELECT 1"))
        db_status = "ok"
    except Exception as exc:
        logger.exception("Database health check failed")
        payload = PipelineHealthResponse(
            status="degraded",
            liveness="degraded",
            data_quality_status="degraded",
            db=f"error: {type(exc).__name__}",
            trace_id=trace_id,
        )
        return JSONResponse(status_code=503, content=payload.model_dump(mode="json"))

    freshness_rows = (
        await session.execute(
            select(RawIngestQueue.source, func.max(RawIngestQueue.ingested_at)).group_by(
                RawIngestQueue.source
            )
        )
    ).all()
    source_freshness = {str(src): ts for src, ts in freshness_rows if ts is not None}

    poll_rows = (await session.execute(select(SourcePollStatus))).scalars().all()
    sources: dict[str, SourceHealthSummary] = {}
    any_source_failed = False
    any_source_partial = False
    for row in poll_rows:
        sources[row.source] = SourceHealthSummary(
            source=row.source,
            last_status=row.last_status,
            last_attempt_at=row.last_attempt_at,
            last_success_at=row.last_success_at,
            last_event_ingested_at=row.last_event_ingested_at,
            requests_total=row.requests_total,
            requests_succeeded=row.requests_succeeded,
            requests_failed=row.requests_failed,
            source_items_returned=row.source_items_returned,
            rows_inserted=row.rows_inserted,
            last_error=row.last_error,
        )
        if row.last_status == "FAILED":
            any_source_failed = True
        elif row.last_status == "PARTIAL":
            any_source_partial = True

    queue_pending = int(
        await session.scalar(
            select(func.count(RawIngestQueue.id)).where(RawIngestQueue.status == "PENDING")
        )
        or 0
    )
    queue_failed = int(
        await session.scalar(
            select(func.count(RawIngestQueue.id)).where(RawIngestQueue.status == "FAILED")
        )
        or 0
    )
    dlq_unprocessed = int(
        await session.scalar(
            select(func.count(DlqEvent.id)).where(DlqEvent.reprocessed_at.is_(None))
        )
        or 0
    )

    recent_runs_rows = (
        (
            await session.execute(
                select(BatchJobRun)
                .order_by(BatchJobRun.started_at.desc(), BatchJobRun.id.desc())
                .limit(10)
            )
        )
        .scalars()
        .all()
    )
    recent_runs = [
        BatchRunSummary(
            id=row.id,
            job_name=row.job_name,
            trade_date=row.trade_date,
            status=row.status,
            started_at=row.started_at,
            finished_at=row.finished_at,
            rows_processed=row.rows_processed,
            error_message=row.error_message,
            metrics_json=dict(row.metrics_json or {}),
        )
        for row in recent_runs_rows
    ]

    latest_status_by_job: dict[str, str] = {}
    for run in recent_runs:
        latest_status_by_job.setdefault(run.job_name, run.status)
    any_latest_batch_failed = any(st == "FAILED" for st in latest_status_by_job.values())

    if any_source_failed or any_latest_batch_failed:
        data_quality_status = "degraded"
    elif dlq_unprocessed > 0 or any_source_partial or queue_failed > 0:
        data_quality_status = "warning"
    else:
        data_quality_status = "ok"

    payload = PipelineHealthResponse(
        status=data_quality_status,
        liveness="ok",
        data_quality_status=data_quality_status,
        db=db_status,
        trace_id=trace_id,
        source_freshness=source_freshness,
        sources=sources,
        queue_pending=queue_pending,
        queue_failed=queue_failed,
        dlq_unprocessed=dlq_unprocessed,
        recent_batch_runs=recent_runs,
    )
    return JSONResponse(status_code=200, content=payload.model_dump(mode="json"))


@router.get("/v1/ops/dlq", response_model=DlqListResponse)
async def list_dlq_events(
    limit: int = Query(default=30, ge=1, le=200),
    include_reprocessed: bool = Query(default=False),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> DlqListResponse:
    stmt = select(DlqEvent).order_by(DlqEvent.created_at.desc(), DlqEvent.id.desc()).limit(limit)
    if not include_reprocessed:
        stmt = stmt.where(DlqEvent.reprocessed_at.is_(None))
    rows = (await session.execute(stmt)).scalars().all()
    total_unprocessed = int(
        await session.scalar(
            select(func.count(DlqEvent.id)).where(DlqEvent.reprocessed_at.is_(None))
        )
        or 0
    )
    items = [
        DlqEventItem(
            id=row.id,
            raw_queue_id=row.raw_queue_id,
            source=row.source,
            error_type=row.error_type,
            error_detail=row.error_detail,
            payload_json=dict(row.payload_json or {}),
            reprocessed_at=row.reprocessed_at,
            created_at=row.created_at,
        )
        for row in rows
    ]
    return DlqListResponse(items=items, total_unprocessed=total_unprocessed)


@router.post("/v1/ops/dlq/{dlq_id}/reprocess", response_model=DlqReprocessResponse)
async def reprocess_dlq_event(
    dlq_id: int,
    x_ops_token: str | None = Header(default=None, alias="X-Ops-Token"),
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> DlqReprocessResponse:
    expected_token = get_settings().ops_admin_token.strip()
    if expected_token:
        provided = (x_ops_token or x_api_key or "").strip()
        if provided != expected_token:
            raise HTTPException(status_code=403, detail="Invalid or missing ops admin token")
    dlq_row = await session.get(DlqEvent, dlq_id)
    if dlq_row is None:
        raise HTTPException(status_code=404, detail=f"DLQ event not found: id={dlq_id}")
    requeued = await reprocess_dlq(session, dlq_id=dlq_id)
    await session.commit()
    return DlqReprocessResponse(dlq_id=dlq_id, requeued=requeued, trace_id=get_trace_id())
