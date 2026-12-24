"""Shared source poll health tracking and structured batch outcome models."""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from core.shared.models import SourcePollStatus


@dataclass(frozen=True, slots=True)
class CollectionMetrics:
    requests_total: int = 0
    requests_succeeded: int = 0
    requests_failed: int = 0
    source_items_returned: int = 0
    rows_inserted: int = 0
    last_error: str | None = None

    @property
    def status(self) -> str:
        if self.requests_total > 0 and self.requests_succeeded == 0:
            return "FAILED"
        if self.requests_failed > 0:
            return "PARTIAL"
        return "OK"

    @property
    def outcome(self) -> str:
        if self.status == "FAILED":
            return "FAILED"
        if self.status == "PARTIAL":
            return "PARTIAL"
        if self.source_items_returned == 0:
            return "OK_EMPTY"
        return "OK"

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "outcome": self.outcome,
            "requests_total": self.requests_total,
            "requests_succeeded": self.requests_succeeded,
            "requests_failed": self.requests_failed,
            "source_items_returned": self.source_items_returned,
            "rows_inserted": self.rows_inserted,
            "last_error": self.last_error,
        }


@dataclass(frozen=True, slots=True)
class BatchJobResult:
    rows_processed: int
    metrics: dict[str, Any] = field(default_factory=dict)


class SourceCollectionError(RuntimeError):
    """Raised when a collector/batch source experiences total request failure."""

    def __init__(self, message: str, *, metrics: CollectionMetrics) -> None:
        super().__init__(message)
        self.metrics = metrics


async def record_source_poll_status(
    session: AsyncSession,
    source: str,
    metrics: CollectionMetrics,
    *,
    now: datetime | None = None,
) -> None:
    """Persist poll status, separating request success time from new-event ingestion time."""
    ts = now or datetime.now(tz=UTC)
    succeeded = metrics.status in ("OK", "PARTIAL")
    new_events = metrics.rows_inserted > 0

    insert_values: dict[str, Any] = {
        "source": source,
        "last_attempt_at": ts,
        "last_success_at": ts if succeeded else None,
        "last_event_ingested_at": ts if new_events else None,
        "last_status": metrics.status,
        "requests_total": metrics.requests_total,
        "requests_succeeded": metrics.requests_succeeded,
        "requests_failed": metrics.requests_failed,
        "source_items_returned": metrics.source_items_returned,
        "rows_inserted": metrics.rows_inserted,
        "last_error": metrics.last_error,
    }

    update_values: dict[str, Any] = {
        "last_attempt_at": ts,
        "last_status": metrics.status,
        "requests_total": metrics.requests_total,
        "requests_succeeded": metrics.requests_succeeded,
        "requests_failed": metrics.requests_failed,
        "source_items_returned": metrics.source_items_returned,
        "rows_inserted": metrics.rows_inserted,
        "last_error": metrics.last_error,
        "last_success_at": (
            ts if succeeded else func.coalesce(SourcePollStatus.last_success_at, None)
        ),
        "last_event_ingested_at": (
            ts if new_events else func.coalesce(SourcePollStatus.last_event_ingested_at, None)
        ),
    }

    stmt = (
        pg_insert(SourcePollStatus)
        .values(**insert_values)
        .on_conflict_do_update(index_elements=["source"], set_=update_values)
    )
    await session.execute(stmt)
