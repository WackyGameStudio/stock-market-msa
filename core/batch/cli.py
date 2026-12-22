import argparse
import asyncio
import logging
from datetime import date, datetime
from zoneinfo import ZoneInfo

from core.batch.build_briefing import build_briefing_job
from core.batch.dq_audit import dq_audit_job
from core.batch.runner import BatchJobCallable, run_tracked_job
from core.batch.sec_edgar import sec_edgar_job
from core.batch.sync_master import sync_master_job
from core.batch.us_news import us_news_job
from core.shared.config import get_settings
from core.shared.db import create_engine, create_session_factory
from core.shared.logging import configure_logging

logger = logging.getLogger(__name__)
KST = ZoneInfo("Asia/Seoul")


async def _run_briefing_with_live_macro(session, trade_date: date) -> int:
    return await build_briefing_job(session, trade_date, fetch_live_macro=True)


JOBS: dict[str, BatchJobCallable] = {
    "sync_master": sync_master_job,
    "us_news": us_news_job,
    "sec_edgar": sec_edgar_job,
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
    return parser


async def _execute(job_name: str, trade_date: date) -> int:
    settings = get_settings()
    engine = create_engine(settings.database_url)
    factory = create_session_factory(engine)
    try:
        return await run_tracked_job(
            factory,
            job_name=job_name,
            trade_date=trade_date,
            fn=JOBS[job_name],
        )
    finally:
        await engine.dispose()


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    args = build_parser().parse_args()
    target_date = date.fromisoformat(args.trade_date)
    rows = asyncio.run(_execute(args.job, target_date))
    logger.info(
        "batch CLI completed",
        extra={"job": args.job, "trade_date": target_date.isoformat(), "rows_processed": rows},
    )


if __name__ == "__main__":
    main()
