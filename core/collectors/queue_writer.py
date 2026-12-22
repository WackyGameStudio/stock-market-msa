from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from core.shared.models import RawIngestQueue


@dataclass(frozen=True, slots=True)
class RawQueueRecord:
    source: str
    source_event_id: str
    payload_json: dict[str, Any]
    trace_id: UUID = field(default_factory=uuid4)


async def enqueue_raw_events(
    session: AsyncSession,
    records: Sequence[RawQueueRecord],
) -> int:
    """Idempotently append raw payloads into raw_ingest_queue.

    Returns the number of newly inserted rows (duplicates are ignored).
    """
    if not records:
        return 0

    rows = [
        {
            "source": rec.source,
            "source_event_id": rec.source_event_id,
            "payload_json": rec.payload_json,
            "trace_id": rec.trace_id,
        }
        for rec in records
    ]
    stmt = (
        pg_insert(RawIngestQueue)
        .values(rows)
        .on_conflict_do_nothing(index_elements=["source", "source_event_id"])
    )
    result = await session.execute(stmt)
    return int(result.rowcount or 0)
