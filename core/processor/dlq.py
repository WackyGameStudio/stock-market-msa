import argparse
import asyncio
import logging
import traceback
from datetime import UTC, datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from core.shared.config import get_settings
from core.shared.db import create_engine, create_session_factory
from core.shared.logging import configure_logging
from core.shared.models import DlqEvent, RawIngestQueue

logger = logging.getLogger(__name__)


async def isolate_to_dlq(
    session: AsyncSession,
    *,
    raw_queue_id: int,
    source: str,
    payload_json: dict,
    exc: BaseException,
) -> DlqEvent:
    """Record a processing failure in dlq_events and mark the queue row FAILED."""
    now = datetime.now(tz=UTC)
    detail = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    dlq_entry = DlqEvent(
        raw_queue_id=raw_queue_id,
        source=source,
        error_type=type(exc).__name__[:64],
        error_detail=detail[-8000:],
        payload_json=payload_json,
    )
    session.add(dlq_entry)
    await session.execute(
        update(RawIngestQueue)
        .where(RawIngestQueue.id == raw_queue_id)
        .values(
            status="FAILED",
            attempts=RawIngestQueue.attempts + 1,
            lease_until=None,
            processed_at=now,
        )
    )
    await session.flush()
    return dlq_entry


async def reprocess_dlq(
    session: AsyncSession,
    *,
    dlq_id: int | None = None,
    limit: int = 50,
) -> int:
    """Re-enqueue unprocessed DLQ rows back to PENDING and stamp reprocessed_at."""
    stmt = (
        select(DlqEvent)
        .where(DlqEvent.reprocessed_at.is_(None))
        .order_by(DlqEvent.id.asc())
        .limit(limit)
    )
    if dlq_id is not None:
        stmt = stmt.where(DlqEvent.id == dlq_id)

    rows = (await session.execute(stmt)).scalars().all()
    if not rows:
        return 0

    now = datetime.now(tz=UTC)
    requeued = 0
    for dlq_row in rows:
        if dlq_row.raw_queue_id is None:
            continue
        await session.execute(
            update(RawIngestQueue)
            .where(RawIngestQueue.id == dlq_row.raw_queue_id)
            .values(
                status="PENDING",
                available_at=now,
                lease_until=None,
                processed_at=None,
            )
        )
        dlq_row.reprocessed_at = now
        requeued += 1

    await session.flush()
    return requeued


async def _run_cli(dlq_id: int | None, limit: int) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_engine(settings.database_url)
    factory = create_session_factory(engine)
    try:
        async with factory() as session:
            count = await reprocess_dlq(session, dlq_id=dlq_id, limit=limit)
            await session.commit()
            logger.info("dlq reprocess complete", extra={"requeued": count})
    finally:
        await engine.dispose()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="DLQ management CLI")
    sub = parser.add_subparsers(dest="command", required=True)
    reproc = sub.add_parser("reprocess", help="Move unprocessed DLQ rows back to PENDING")
    reproc.add_argument("--id", dest="dlq_id", type=int, default=None)
    reproc.add_argument("--limit", type=int, default=50)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    if args.command == "reprocess":
        asyncio.run(_run_cli(args.dlq_id, args.limit))


if __name__ == "__main__":
    main()
