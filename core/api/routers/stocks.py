from datetime import UTC, datetime, timedelta

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.entitlements import (
    EntitlementPolicy,
    apply_events_entitlement,
    get_entitlement_policy,
)
from core.api.schemas import StockTimelineResponse
from core.api.serializers import hydrate_events
from core.shared.db import get_db_session
from core.shared.models import EntityMaster, EventEntityLink, MarketEvent

router = APIRouter(prefix="/v1/stocks", tags=["stocks"])

_CORRELATED_US_SEC_KINDS = ("US_NEWS", "SEC_8K", "SEC_FORM4")


@router.get("/{code}/timeline", response_model=StockTimelineResponse)
async def get_stock_timeline(
    code: str,
    market: str | None = Query(default=None),
    days: int = Query(default=14, ge=1, le=180),
    limit: int = Query(default=30, ge=1, le=100),
    policy: EntitlementPolicy = Depends(get_entitlement_policy),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> StockTimelineResponse:
    raw_code = code.strip().upper()
    preferred_market = market.strip().upper() if market else None

    if preferred_market:
        entity = (
            await session.execute(
                select(EntityMaster).where(
                    EntityMaster.entity_type == "STOCK",
                    EntityMaster.market == preferred_market,
                    EntityMaster.primary_code == raw_code,
                )
            )
        ).scalar_one_or_none()
    else:
        default_market = "KR" if (len(raw_code) == 6 and raw_code.isdigit()) else "US"
        entity = (
            await session.execute(
                select(EntityMaster).where(
                    EntityMaster.entity_type == "STOCK",
                    EntityMaster.market == default_market,
                    EntityMaster.primary_code == raw_code,
                )
            )
        ).scalar_one_or_none()
        if entity is None:
            fallback_market = "US" if default_market == "KR" else "KR"
            entity = (
                await session.execute(
                    select(EntityMaster).where(
                        EntityMaster.entity_type == "STOCK",
                        EntityMaster.market == fallback_market,
                        EntityMaster.primary_code == raw_code,
                    )
                )
            ).scalar_one_or_none()

    if entity is None:
        raise HTTPException(
            status_code=404,
            detail=f"Stock entity not found for code={raw_code!r}",
        )

    cutoff = datetime.now(tz=UTC) - timedelta(days=days)

    # Leg 1: Direct entity links using composite DESC index (no Sort, no DISTINCT).
    direct_rows = (
        await session.execute(
            select(EventEntityLink.event_id, EventEntityLink.published_at)
            .where(
                EventEntityLink.entity_id == entity.id,
                EventEntityLink.published_at >= cutoff,
            )
            .order_by(EventEntityLink.published_at.desc(), EventEntityLink.event_id.desc())
            .limit(limit)
        )
    ).all()

    merged: dict[int, datetime] = {int(row.event_id): row.published_at for row in direct_rows}

    # Leg 2: For KR stocks with a representative group, pull correlated US/SEC events separately.
    if entity.market == "KR" and entity.bt2_group_id:
        group_entity_id = (
            await session.execute(
                select(EntityMaster.id).where(
                    EntityMaster.entity_type == "GROUP",
                    EntityMaster.primary_code == entity.bt2_group_id,
                )
            )
        ).scalar_one_or_none()
        if group_entity_id is not None:
            group_rows = (
                await session.execute(
                    select(EventEntityLink.event_id, EventEntityLink.published_at)
                    .join(MarketEvent, MarketEvent.id == EventEntityLink.event_id)
                    .where(
                        EventEntityLink.entity_id == group_entity_id,
                        EventEntityLink.published_at >= cutoff,
                        MarketEvent.event_kind.in_(_CORRELATED_US_SEC_KINDS),
                    )
                    .order_by(EventEntityLink.published_at.desc(), EventEntityLink.event_id.desc())
                    .limit(limit)
                )
            ).all()
            for row in group_rows:
                eid = int(row.event_id)
                if eid not in merged:
                    merged[eid] = row.published_at

    top_pairs = sorted(merged.items(), key=lambda pair: (pair[1], pair[0]), reverse=True)[:limit]
    top_ids = [eid for eid, _ts in top_pairs]

    if top_ids:
        fetched = (
            (await session.execute(select(MarketEvent).where(MarketEvent.id.in_(top_ids))))
            .scalars()
            .all()
        )
        by_id = {ev.id: ev for ev in fetched}
        ordered_rows = [by_id[eid] for eid in top_ids if eid in by_id]
        items = await hydrate_events(session, ordered_rows)
        items = apply_events_entitlement(items, policy, endpoint="/v1/stocks/{code}/timeline")
    else:
        items = []

    return StockTimelineResponse(
        stock_code=entity.primary_code,
        market=entity.market,
        primary_code=entity.primary_code,
        name_ko=entity.name_ko,
        name_en=entity.name_en,
        bt2_group_id=entity.bt2_group_id,
        bt2_group_name=entity.bt2_group_name,
        items=items,
    )
