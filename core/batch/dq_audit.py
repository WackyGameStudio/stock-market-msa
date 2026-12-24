import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any

from sqlalchemy import delete, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from core.shared.config import get_settings
from core.shared.models import (
    BatchJobRun,
    DlqEvent,
    MarketEvent,
    PremarketBriefingSnapshot,
    RawIngestQueue,
)

logger = logging.getLogger(__name__)


async def compute_dq_report(session: AsyncSession, trade_date: date) -> dict[str, Any]:
    """Compute daily data quality metrics for monitoring and audit logging."""
    pending_count = int(
        await session.scalar(
            select(func.count(RawIngestQueue.id)).where(RawIngestQueue.status == "PENDING")
        )
        or 0
    )
    failed_count = int(
        await session.scalar(
            select(func.count(RawIngestQueue.id)).where(RawIngestQueue.status == "FAILED")
        )
        or 0
    )
    unprocessed_dlq = int(
        await session.scalar(
            select(func.count(DlqEvent.id)).where(DlqEvent.reprocessed_at.is_(None))
        )
        or 0
    )

    by_source_rows = (
        await session.execute(
            select(MarketEvent.source, func.count(MarketEvent.id))
            .where(func.date(MarketEvent.published_at) == trade_date)
            .group_by(MarketEvent.source)
        )
    ).all()
    counts_by_source = {str(src): int(cnt) for src, cnt in by_source_rows}

    total_events = int(await session.scalar(select(func.count(MarketEvent.id))) or 0)
    primary_events = int(
        await session.scalar(
            select(func.count(MarketEvent.id)).where(MarketEvent.is_cluster_primary.is_(True))
        )
        or 0
    )
    dedup_rate = (
        round((total_events - primary_events) / total_events, 4) if total_events > 0 else 0.0
    )

    mapped_events = int(
        await session.scalar(text("SELECT count(DISTINCT event_id) FROM event_entity_links")) or 0
    )
    mapping_coverage = round(mapped_events / total_events, 4) if total_events > 0 else 0.0

    avg_latency_raw = await session.scalar(
        text("SELECT AVG(EXTRACT(EPOCH FROM (processed_at - ingested_at))) FROM market_events")
    )
    avg_latency_sec = round(float(avg_latency_raw), 2) if avg_latency_raw is not None else 0.0

    return {
        "trade_date": trade_date.isoformat(),
        "queue_pending": pending_count,
        "queue_failed": failed_count,
        "dlq_unprocessed": unprocessed_dlq,
        "events_by_source": counts_by_source,
        "total_events": total_events,
        "dedup_rate": dedup_rate,
        "entity_mapping_coverage": mapping_coverage,
        "avg_enrich_latency_sec": avg_latency_sec,
    }


async def prune_done_queue_rows(
    session: AsyncSession,
    *,
    retention_days: int = 30,
    now: datetime | None = None,
) -> int:
    """Delete DONE raw_ingest_queue rows older than retention_days.

    Preserves PENDING/FAILED rows and any row referenced by an unprocessed DLQ entry.
    """
    ref_time = now or datetime.now(tz=UTC)
    cutoff = ref_time - timedelta(days=retention_days)
    active_dlq_queue_ids = select(DlqEvent.raw_queue_id).where(
        DlqEvent.raw_queue_id.is_not(None),
        DlqEvent.reprocessed_at.is_(None),
    )
    stmt = delete(RawIngestQueue).where(
        RawIngestQueue.status == "DONE",
        RawIngestQueue.processed_at.is_not(None),
        RawIngestQueue.processed_at < cutoff,
        RawIngestQueue.id.not_in(active_dlq_queue_ids),
    )
    result = await session.execute(stmt)
    return int(result.rowcount or 0)


async def prune_old_batch_job_runs(
    session: AsyncSession,
    *,
    retention_days: int = 90,
    now: datetime | None = None,
) -> int:
    """Delete finished (SUCCESS/FAILED) batch_job_runs older than retention_days.

    Always preserves RUNNING rows and recent runs.
    """
    ref_time = now or datetime.now(tz=UTC)
    cutoff = ref_time - timedelta(days=retention_days)
    stmt = delete(BatchJobRun).where(
        BatchJobRun.status != "RUNNING",
        func.coalesce(BatchJobRun.finished_at, BatchJobRun.started_at) < cutoff,
    )
    result = await session.execute(stmt)
    return int(result.rowcount or 0)


async def prune_old_briefing_snapshots(
    session: AsyncSession,
    *,
    retention_days: int = 365,
    now: datetime | None = None,
) -> int:
    """Delete premarket_briefing_snapshots older than retention_days.

    Note: premarket_briefings retains the primary record per trade_date indefinitely.
    """
    ref_time = now or datetime.now(tz=UTC)
    cutoff = ref_time - timedelta(days=retention_days)
    stmt = delete(PremarketBriefingSnapshot).where(PremarketBriefingSnapshot.generated_at < cutoff)
    result = await session.execute(stmt)
    return int(result.rowcount or 0)


async def dq_audit_job(
    session: AsyncSession,
    trade_date: date,
    *,
    retention_days: int | None = None,
    batch_runs_retention_days: int | None = None,
    snapshots_retention_days: int | None = None,
) -> int:
    settings = get_settings()
    queue_days = settings.dq_queue_retention_days if retention_days is None else retention_days
    batch_days = (
        settings.dq_batch_runs_retention_days
        if batch_runs_retention_days is None
        else batch_runs_retention_days
    )
    snapshot_days = (
        settings.dq_briefing_snapshots_retention_days
        if snapshots_retention_days is None
        else snapshots_retention_days
    )

    report = await compute_dq_report(session, trade_date)
    pruned_queue = await prune_done_queue_rows(session, retention_days=queue_days)
    pruned_batches = await prune_old_batch_job_runs(session, retention_days=batch_days)
    pruned_snapshots = await prune_old_briefing_snapshots(session, retention_days=snapshot_days)

    report["pruned_done_queue_rows"] = pruned_queue
    report["pruned_batch_job_runs"] = pruned_batches
    report["pruned_briefing_snapshots"] = pruned_snapshots
    logger.info("dq_audit complete", extra=report)
    return pruned_queue + pruned_batches + pruned_snapshots
