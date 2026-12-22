import argparse
import asyncio
import logging
from datetime import UTC, datetime

from sqlalchemy import and_, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from core.processor.dart_linker import link_dart_correction
from core.processor.deduplicator import resolve_dedup_cluster
from core.processor.dlq import isolate_to_dlq
from core.processor.entity_resolver import resolve_entities
from core.processor.normalizers import get_normalizer
from core.shared.config import get_settings
from core.shared.db import create_engine, create_session_factory
from core.shared.logging import configure_logging, set_trace_id
from core.shared.models import EventEntityLink, MarketEvent, RawIngestQueue

logger = logging.getLogger(__name__)

MARKET_EVENTS_CHANNEL = "market_events_ch"


async def _claim_pending_rows(
    session: AsyncSession,
    *,
    sources: tuple[str, ...] | None,
    batch_size: int,
) -> list[RawIngestQueue]:
    now = datetime.now(tz=UTC)
    eligibility = or_(
        and_(RawIngestQueue.status == "PENDING", RawIngestQueue.available_at <= now),
        and_(
            RawIngestQueue.status == "PROCESSING",
            RawIngestQueue.lease_until.is_not(None),
            RawIngestQueue.lease_until < now,
        ),
    )
    stmt = (
        select(RawIngestQueue)
        .where(eligibility)
        .order_by(RawIngestQueue.available_at.asc(), RawIngestQueue.id.asc())
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    if sources is not None:
        stmt = stmt.where(RawIngestQueue.source.in_(sources))

    return list((await session.execute(stmt)).scalars().all())


async def _process_single_row(session: AsyncSession, raw_row: RawIngestQueue) -> int:
    set_trace_id(str(raw_row.trace_id))
    normalizer = get_normalizer(raw_row.source)
    normalized = normalizer.normalize(
        raw_row.payload_json,
        ingested_at=raw_row.ingested_at,
        trace_id=raw_row.trace_id,
        raw_queue_id=raw_row.id,
    )

    cluster_id, is_primary = await resolve_dedup_cluster(session, normalized)
    parent_event_id = await link_dart_correction(session, normalized)
    now = datetime.now(tz=UTC)

    upsert_stmt = (
        pg_insert(MarketEvent)
        .values(
            event_kind=normalized.event_kind,
            source=normalized.source,
            source_event_id=normalized.source_event_id,
            title=normalized.title,
            summary_snippet=normalized.summary_snippet,
            canonical_url=normalized.canonical_url,
            published_at=normalized.published_at,
            ingested_at=normalized.ingested_at,
            processed_at=now,
            importance_score=normalized.importance_score,
            importance_tags=normalized.importance_tags,
            dedup_cluster_id=cluster_id,
            is_cluster_primary=is_primary,
            parent_event_id=parent_event_id,
            is_correction=normalized.is_correction,
            correction_type=normalized.correction_type,
            provenance_json=normalized.provenance_json,
        )
        .on_conflict_do_update(
            index_elements=["source", "source_event_id"],
            set_={
                "title": normalized.title,
                "summary_snippet": normalized.summary_snippet,
                "canonical_url": normalized.canonical_url,
                "published_at": normalized.published_at,
                "processed_at": now,
                "importance_score": normalized.importance_score,
                "importance_tags": normalized.importance_tags,
                "dedup_cluster_id": cluster_id,
                "is_cluster_primary": is_primary,
                "parent_event_id": parent_event_id,
                "is_correction": normalized.is_correction,
                "correction_type": normalized.correction_type,
                "provenance_json": normalized.provenance_json,
            },
        )
        .returning(MarketEvent.id)
    )
    event_id = int((await session.execute(upsert_stmt)).scalar_one())

    links = await resolve_entities(session, normalized)
    if links:
        link_rows = [
            {
                "event_id": event_id,
                "entity_id": link.entity_id,
                "published_at": normalized.published_at,
                "match_method": link.match_method,
                "confidence": link.confidence,
            }
            for link in links
        ]
        link_stmt = pg_insert(EventEntityLink).values(link_rows)
        link_stmt = link_stmt.on_conflict_do_update(
            index_elements=["event_id", "entity_id"],
            set_={
                "published_at": link_stmt.excluded.published_at,
                "match_method": link_stmt.excluded.match_method,
                "confidence": link_stmt.excluded.confidence,
            },
        )
        await session.execute(link_stmt)

    await session.execute(
        update(RawIngestQueue)
        .where(RawIngestQueue.id == raw_row.id)
        .values(
            status="DONE",
            attempts=RawIngestQueue.attempts + 1,
            lease_until=None,
            processed_at=now,
        )
    )
    await session.execute(
        text("SELECT pg_notify(:channel, :payload)"),
        {"channel": MARKET_EVENTS_CHANNEL, "payload": str(event_id)},
    )
    return event_id


async def process_one_batch(
    session: AsyncSession,
    *,
    sources: tuple[str, ...] | None = None,
    batch_size: int = 20,
) -> dict[str, int]:
    """Claim and process a batch inside a single transaction with SKIP LOCKED.

    Each row executes in a SAVEPOINT so a single malformed payload is isolated
    to dlq_events without rolling back healthy items in the batch.
    """
    rows = await _claim_pending_rows(session, sources=sources, batch_size=batch_size)
    stats = {"claimed": len(rows), "done": 0, "failed": 0}
    if not rows:
        return stats

    for raw_row in rows:
        raw_queue_id = raw_row.id
        raw_source = raw_row.source
        raw_payload = dict(raw_row.payload_json) if isinstance(raw_row.payload_json, dict) else {}
        try:
            async with session.begin_nested():
                await _process_single_row(session, raw_row)
            stats["done"] += 1
        except Exception as exc:
            logger.warning(
                "processor isolated malformed event to DLQ",
                extra={
                    "raw_queue_id": raw_queue_id,
                    "source": raw_source,
                    "error_type": type(exc).__name__,
                },
            )
            await isolate_to_dlq(
                session,
                raw_queue_id=raw_queue_id,
                source=raw_source,
                payload_json=raw_payload,
                exc=exc,
            )
            stats["failed"] += 1

    return stats


async def run(*, once: bool = False, batch_size: int = 20) -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    sources = settings.parsed_processor_sources
    engine = create_engine(settings.database_url)
    factory = create_session_factory(engine)

    logger.info("processor-enricher started", extra={"sources": sources or "ALL"})
    try:
        while True:
            try:
                async with factory() as session, session.begin():
                    stats = await process_one_batch(
                        session,
                        sources=sources,
                        batch_size=batch_size,
                    )
                if stats["claimed"] > 0:
                    logger.info("processor batch complete", extra=stats)
            except Exception:
                logger.exception("processor batch failed")
                if once:
                    raise

            if once:
                break
            await asyncio.sleep(settings.processor_poll_interval_seconds)
    finally:
        await engine.dispose()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Queue processor and enricher worker")
    parser.add_argument("--once", action="store_true", help="Process a single batch and exit")
    parser.add_argument("--batch-size", type=int, default=20)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    asyncio.run(run(once=args.once, batch_size=args.batch_size))


if __name__ == "__main__":
    main()
