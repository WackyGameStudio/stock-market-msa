import argparse
import asyncio
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from sqlalchemy import select, update

from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.shared.config import get_settings
from core.shared.db import create_engine, create_session_factory
from core.shared.logging import configure_logging
from core.shared.models import RawIngestQueue

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Replay previously collected raw_ingest_queue rows for off-hours SSE demos."
    )
    parser.add_argument(
        "--source", default=None, help="Optional source filter (e.g. dart, kr_news)"
    )
    parser.add_argument("--limit", type=int, default=10, help="Number of rows to replay")
    parser.add_argument(
        "--interval",
        type=float,
        default=1.5,
        help="Delay in seconds between re-enqueued rows",
    )
    parser.add_argument(
        "--from-json",
        dest="from_json",
        default=None,
        help="Optional JSON file of {source, source_event_id, payload_json} items",
    )
    return parser


async def replay_from_db(
    session_factory,
    *,
    source: str | None,
    limit: int,
    interval: float,
) -> int:
    async with session_factory() as session:
        stmt = select(RawIngestQueue.id).where(RawIngestQueue.status == "DONE")
        if source:
            stmt = stmt.where(RawIngestQueue.source == source)
        stmt = stmt.order_by(RawIngestQueue.ingested_at.desc(), RawIngestQueue.id.desc()).limit(
            limit
        )
        ids = list((await session.scalars(stmt)).all())

    replayed = 0
    for row_id in reversed(ids):
        async with session_factory() as session, session.begin():
            await session.execute(
                update(RawIngestQueue)
                .where(RawIngestQueue.id == row_id)
                .values(status="PENDING", available_at=datetime.now(tz=UTC), processed_at=None)
            )
        replayed += 1
        logger.info("replayed queue row", extra={"raw_queue_id": row_id, "seq": replayed})
        if interval > 0 and replayed < len(ids):
            await asyncio.sleep(interval)
    return replayed


async def replay_from_json(
    session_factory,
    *,
    json_path: Path,
    limit: int,
    interval: float,
) -> int:
    items = json.loads(json_path.read_text(encoding="utf-8"))[:limit]
    replayed = 0
    for idx, item in enumerate(items, start=1):
        rec = RawQueueRecord(
            source=str(item["source"]),
            source_event_id=f"{item['source_event_id']}_replay_{int(datetime.now(tz=UTC).timestamp())}_{idx}",
            payload_json=dict(item["payload_json"]),
            trace_id=uuid4(),
        )
        async with session_factory() as session, session.begin():
            inserted = await enqueue_raw_events(session, [rec])
        replayed += inserted
        logger.info(
            "replayed JSON item", extra={"source": rec.source, "event_id": rec.source_event_id}
        )
        if interval > 0 and idx < len(items):
            await asyncio.sleep(interval)
    return replayed


async def _main_async(args: argparse.Namespace) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_engine(settings.database_url)
    factory = create_session_factory(engine)
    try:
        if args.from_json:
            count = await replay_from_json(
                factory,
                json_path=Path(args.from_json),
                limit=args.limit,
                interval=args.interval,
            )
        else:
            count = await replay_from_db(
                factory,
                source=args.source,
                limit=args.limit,
                interval=args.interval,
            )
        logger.info("replay demo finished", extra={"replayed": count})
    finally:
        await engine.dispose()


def main() -> None:
    asyncio.run(_main_async(build_parser().parse_args()))


if __name__ == "__main__":
    main()
