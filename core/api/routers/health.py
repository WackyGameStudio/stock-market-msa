import logging

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.schemas import BatchRunSummary, PipelineHealthResponse
from core.shared.db import get_db_session
from core.shared.logging import get_trace_id
from core.shared.models import BatchJobRun, DlqEvent, RawIngestQueue

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/health", tags=["health"])


@router.get("/pipeline", response_model=PipelineHealthResponse)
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
        )
        for row in recent_runs_rows
    ]

    overall = "ok" if dlq_unprocessed == 0 else "warning"
    payload = PipelineHealthResponse(
        status=overall,
        db=db_status,
        trace_id=trace_id,
        source_freshness=source_freshness,
        queue_pending=queue_pending,
        queue_failed=queue_failed,
        dlq_unprocessed=dlq_unprocessed,
        recent_batch_runs=recent_runs,
    )
    return JSONResponse(status_code=200, content=payload.model_dump(mode="json"))
