import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, date, datetime, timedelta
from typing import Any

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.batch.source_status import BatchJobResult, SourceCollectionError
from core.shared.models import BatchJobRun

logger = logging.getLogger(__name__)


class DuplicateBatchRunError(RuntimeError):
    """Raised when the same (job_name, trade_date) is already RUNNING."""


BatchJobCallable = Callable[[AsyncSession, date], Awaitable[int | BatchJobResult]]


async def recover_stale_running_jobs(
    session: AsyncSession,
    *,
    job_name: str,
    trade_date: date,
    stale_timeout_seconds: int = 3600,
    now: datetime | None = None,
) -> int:
    """Mark abandoned RUNNING batch rows older than stale_timeout_seconds as FAILED."""
    if stale_timeout_seconds <= 0:
        return 0
    ref_time = now or datetime.now(tz=UTC)
    cutoff = ref_time - timedelta(seconds=stale_timeout_seconds)
    result = await session.execute(
        update(BatchJobRun)
        .where(
            BatchJobRun.job_name == job_name,
            BatchJobRun.trade_date == trade_date,
            BatchJobRun.status == "RUNNING",
            BatchJobRun.started_at < cutoff,
        )
        .values(
            status="FAILED",
            finished_at=ref_time,
            error_message=(f"Recovered stale RUNNING job older than {stale_timeout_seconds}s"),
        )
    )
    return int(result.rowcount or 0)


async def run_tracked_job(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    job_name: str,
    trade_date: date,
    fn: BatchJobCallable,
    stale_timeout_seconds: int = 3600,
) -> int:
    """Execute a batch job while tracking RUNNING/SUCCESS/FAILED and metrics_json."""
    async with session_factory() as meta_session:
        await recover_stale_running_jobs(
            meta_session,
            job_name=job_name,
            trade_date=trade_date,
            stale_timeout_seconds=stale_timeout_seconds,
        )
        run_row = BatchJobRun(
            job_name=job_name,
            trade_date=trade_date,
            status="RUNNING",
        )
        meta_session.add(run_row)
        try:
            await meta_session.commit()
        except IntegrityError as exc:
            await meta_session.rollback()
            raise DuplicateBatchRunError(
                f"Batch job {job_name!r} for trade_date={trade_date.isoformat()} is already RUNNING"
            ) from exc
        run_id = run_row.id

    try:
        async with session_factory() as job_session:
            outcome = await fn(job_session, trade_date)
            await job_session.commit()
    except Exception as exc:
        err_metrics: dict[str, Any] = {}
        if isinstance(exc, SourceCollectionError):
            err_metrics = exc.metrics.to_dict()
        async with session_factory() as meta_session:
            await meta_session.execute(
                update(BatchJobRun)
                .where(BatchJobRun.id == run_id)
                .values(
                    status="FAILED",
                    finished_at=datetime.now(tz=UTC),
                    error_message=f"{type(exc).__name__}: {exc}"[:4000],
                    metrics_json=err_metrics,
                )
            )
            await meta_session.commit()
        raise

    if isinstance(outcome, BatchJobResult):
        rows_processed = outcome.rows_processed
        metrics_json = outcome.metrics
    else:
        rows_processed = int(outcome)
        metrics_json = {}

    async with session_factory() as meta_session:
        await meta_session.execute(
            update(BatchJobRun)
            .where(BatchJobRun.id == run_id)
            .values(
                status="SUCCESS",
                finished_at=datetime.now(tz=UTC),
                rows_processed=rows_processed,
                metrics_json=metrics_json,
            )
        )
        await meta_session.commit()

    logger.info(
        "batch job finished",
        extra={
            "job_name": job_name,
            "trade_date": trade_date.isoformat(),
            "rows_processed": rows_processed,
            "metrics": metrics_json,
        },
    )
    return rows_processed
