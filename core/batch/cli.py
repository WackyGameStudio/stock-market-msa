import argparse
import asyncio
import logging
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

from core.batch.build_briefing import build_briefing_job
from core.batch.dq_audit import dq_audit_job
from core.batch.runner import BatchJobCallable, run_tracked_job
from core.batch.sec_13f import sec_13f_job
from core.batch.sec_edgar import sec_edgar_job
from core.batch.sync_master import sync_master_job
from core.batch.us_news import us_news_job
from core.processor.worker import process_one_batch
from core.shared.config import get_settings
from core.shared.db import create_engine, create_session_factory
from core.shared.logging import configure_logging

logger = logging.getLogger(__name__)
KST = ZoneInfo("Asia/Seoul")


async def _run_briefing_with_options(
    session,
    trade_date: date,
    *,
    as_of_at: datetime | None = None,
    drain_first: bool = False,
    require_queue_drained: bool = False,
) -> int:
    if drain_first:
        for _ in range(20):
            stats = await process_one_batch(session, batch_size=100)
            if stats["claimed"] == 0:
                break

    today_kst = datetime.now(tz=KST).date()
    if trade_date == today_kst:
        return await build_briefing_job(
            session,
            trade_date,
            as_of_at=as_of_at,
            fetch_live_macro=True,
            require_queue_drained=require_queue_drained,
        )
    return await build_briefing_job(
        session,
        trade_date,
        as_of_at=as_of_at,
        macro_snapshot={
            "as_of": trade_date.isoformat(),
            "status": "historical_macro_unavailable",
            "symbols": {},
        },
        fetch_live_macro=False,
        require_queue_drained=require_queue_drained,
    )


async def _run_briefing_with_live_macro(session, trade_date: date) -> int:
    return await _run_briefing_with_options(session, trade_date)


JOBS: dict[str, BatchJobCallable] = {
    "sync_master": sync_master_job,
    "us_news": us_news_job,
    "sec_edgar": sec_edgar_job,
    "sec_13f": sec_13f_job,
    "build_briefing": _run_briefing_with_live_macro,
    "dq_audit": dq_audit_job,
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="stock-market-msa idempotent batch CLI")
    parser.add_argument("job", choices=tuple(JOBS.keys()), help="Batch job name to execute")
    parser.add_argument(
        "--trade-date",
        default=datetime.now(tz=KST).date().isoformat(),
        help="Target KST trade date in YYYY-MM-DD format",
    )
    parser.add_argument(
        "--as-of",
        default=None,
        help="Optional ISO-8601 cutoff timestamp for build_briefing reproducibility",
    )
    parser.add_argument(
        "--drain-queue",
        action="store_true",
        help="Process pending queue items before running build_briefing",
    )
    parser.add_argument(
        "--require-queue-drained",
        action="store_true",
        help="Fail build_briefing if queue items before as_of remain pending",
    )
    return parser


def _parse_as_of(raw: str | None) -> datetime | None:
    if not raw:
        return None
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


async def _execute(
    job_name: str,
    trade_date: date,
    *,
    as_of_at: datetime | None = None,
    drain_queue: bool = False,
    require_queue_drained: bool = False,
) -> int:
    settings = get_settings()
    engine = create_engine(settings.database_url)
    factory = create_session_factory(engine)
    try:
        if job_name == "build_briefing":

            async def _job(session, td: date) -> int:
                return await _run_briefing_with_options(
                    session,
                    td,
                    as_of_at=as_of_at,
                    drain_first=drain_queue,
                    require_queue_drained=require_queue_drained,
                )

            fn: BatchJobCallable = _job
        else:
            fn = JOBS[job_name]

        return await run_tracked_job(
            factory,
            job_name=job_name,
            trade_date=trade_date,
            fn=fn,
        )
    finally:
        await engine.dispose()


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    args = build_parser().parse_args()
    target_date = date.fromisoformat(args.trade_date)
    as_of_at = _parse_as_of(args.as_of)
    rows = asyncio.run(
        _execute(
            args.job,
            target_date,
            as_of_at=as_of_at,
            drain_queue=args.drain_queue,
            require_queue_drained=args.require_queue_drained,
        )
    )
    logger.info(
        "batch CLI completed",
        extra={"job": args.job, "trade_date": target_date.isoformat(), "rows_processed": rows},
    )


if __name__ == "__main__":
    main()
