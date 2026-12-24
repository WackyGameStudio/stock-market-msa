"""Shared serialization helpers for API event endpoints."""

from collections.abc import Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.schemas import EntityTag, EventItem
from core.shared.models import EntityMaster, EventEntityLink, MarketEvent


async def hydrate_events(
    session: AsyncSession,
    events: Sequence[MarketEvent],
) -> list[EventItem]:
    """Attach entity tags to events in a single batch query (avoids N+1)."""
    if not events:
        return []

    event_ids = [ev.id for ev in events]
    link_rows = (
        await session.execute(
            select(EventEntityLink, EntityMaster)
            .join(EntityMaster, EntityMaster.id == EventEntityLink.entity_id)
            .where(EventEntityLink.event_id.in_(event_ids))
            .order_by(EventEntityLink.confidence.desc(), EntityMaster.id.asc())
        )
    ).all()

    tags_by_event: dict[int, list[EntityTag]] = {}
    for link, entity in link_rows:
        tags_by_event.setdefault(link.event_id, []).append(
            EntityTag(
                entity_id=entity.id,
                entity_type=entity.entity_type,
                market=entity.market,
                primary_code=entity.primary_code,
                name_ko=entity.name_ko,
                name_en=entity.name_en,
                bt2_group_id=entity.bt2_group_id,
                bt2_group_name=entity.bt2_group_name,
                match_method=link.match_method,
                confidence=float(link.confidence),
            )
        )

    return [
        EventItem(
            id=ev.id,
            event_kind=ev.event_kind,
            source=ev.source,
            source_event_id=ev.source_event_id,
            title=ev.title,
            summary_snippet=ev.summary_snippet,
            canonical_url=ev.canonical_url,
            published_at=ev.published_at,
            ingested_at=ev.ingested_at,
            processed_at=ev.processed_at,
            importance_score=ev.importance_score,
            importance_tags=list(ev.importance_tags or []),
            dedup_cluster_id=ev.dedup_cluster_id,
            is_cluster_primary=ev.is_cluster_primary,
            parent_event_id=ev.parent_event_id,
            root_event_id=ev.root_event_id,
            linkage_status=ev.linkage_status,
            publish_seq=ev.publish_seq,
            is_correction=ev.is_correction,
            correction_type=ev.correction_type,
            provenance_json=dict(ev.provenance_json or {}),
            entities=tags_by_event.get(ev.id, []),
        )
        for ev in events
    ]
