import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, date, datetime

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.shared.models import BatchJobRun

logger = logging.getLogger(__name__)


class DuplicateBatchRunError(RuntimeError):
    """Raised when the same (job_name, trade_date) is already RUNNING."""


BatchJobCallable = Callable[[AsyncSession, date], Awaitable[int]]


async def run_tracked_job(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    job_name: str,
    trade_date: date,
    fn: BatchJobCallable,
) -> int:
    """Execute a batch job while tracking RUNNING/SUCCESS/FAILED in batch_job_runs."""
    async with session_factory() as meta_session:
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
            rows_processed = await fn(job_session, trade_date)
            await job_session.commit()
    except Exception as exc:
        async with session_factory() as meta_session:
            await meta_session.execute(
                update(BatchJobRun)
                .where(BatchJobRun.id == run_id)
                .values(
                    status="FAILED",
                    finished_at=datetime.now(tz=UTC),
                    error_message=f"{type(exc).__name__}: {exc}"[:4000],
                )
            )
            await meta_session.commit()
        raise

    async with session_factory() as meta_session:
        await meta_session.execute(
            update(BatchJobRun)
            .where(BatchJobRun.id == run_id)
            .values(
                status="SUCCESS",
                finished_at=datetime.now(tz=UTC),
                rows_processed=rows_processed,
            )
        )
        await meta_session.commit()

    logger.info(
        "batch job finished",
        extra={
            "job_name": job_name,
            "trade_date": trade_date.isoformat(),
            "rows_processed": rows_processed,
        },
    )
    return rows_processed
