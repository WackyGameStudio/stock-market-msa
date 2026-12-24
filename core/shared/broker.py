"""Broker abstraction separating ingestion/consumption from PostgreSQL queue tables."""

from collections.abc import Sequence
from datetime import datetime
from typing import Any, Protocol

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.shared.models import RawIngestQueue


class IngestBroker(Protocol):
    """Minimal at-least-once broker contract (swappable with Kafka/Redpanda)."""

    async def publish(self, session: AsyncSession, records: Sequence[RawQueueRecord]) -> int: ...

    async def claim(
        self,
        session: AsyncSession,
        *,
        sources: tuple[str, ...] | None,
        batch_size: int,
    ) -> list[Any]: ...

    async def ack(
        self, session: AsyncSession, message_id: int, *, processed_at: datetime
    ) -> None: ...

    async def nack(
        self,
        session: AsyncSession,
        message_id: int,
        *,
        reason: str,
        processed_at: datetime,
    ) -> None: ...


class PostgresQueueBroker:
    """PostgreSQL `raw_ingest_queue` implementation using FOR UPDATE SKIP LOCKED."""

    async def publish(self, session: AsyncSession, records: Sequence[RawQueueRecord]) -> int:
        return await enqueue_raw_events(session, records)

    async def claim(
        self,
        session: AsyncSession,
        *,
        sources: tuple[str, ...] | None,
        batch_size: int,
    ) -> list[RawIngestQueue]:
        eligibility = or_(
            and_(RawIngestQueue.status == "PENDING", RawIngestQueue.available_at <= func.now()),
            and_(
                RawIngestQueue.status == "PROCESSING",
                RawIngestQueue.lease_until.is_not(None),
                RawIngestQueue.lease_until < func.now(),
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

    async def ack(
        self,
        session: AsyncSession,
        message_id: int,
        *,
        processed_at: datetime,
    ) -> None:
        await session.execute(
            update(RawIngestQueue)
            .where(RawIngestQueue.id == message_id)
            .values(
                status="DONE",
                attempts=RawIngestQueue.attempts + 1,
                lease_until=None,
                processed_at=processed_at,
            )
        )

    async def nack(
        self,
        session: AsyncSession,
        message_id: int,
        *,
        reason: str,
        processed_at: datetime,
    ) -> None:
        del reason
        await session.execute(
            update(RawIngestQueue)
            .where(RawIngestQueue.id == message_id)
            .values(
                status="FAILED",
                attempts=RawIngestQueue.attempts + 1,
                lease_until=None,
                processed_at=processed_at,
            )
        )
