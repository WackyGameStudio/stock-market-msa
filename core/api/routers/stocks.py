from datetime import UTC, datetime, timedelta

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.schemas import StockTimelineResponse
from core.api.serializers import hydrate_events
from core.shared.db import get_db_session
from core.shared.models import EntityMaster, EventEntityLink, MarketEvent

router = APIRouter(prefix="/v1/stocks", tags=["stocks"])


@router.get("/{code}/timeline", response_model=StockTimelineResponse)
async def get_stock_timeline(
    code: str,
    days: int = Query(default=14, ge=1, le=180),
    limit: int = Query(default=30, ge=1, le=100),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> StockTimelineResponse:
    stock_code = code.strip()
    entity = (
        await session.execute(
            select(EntityMaster).where(
                EntityMaster.market == "KR",
                EntityMaster.entity_type == "STOCK",
                EntityMaster.primary_code == stock_code,
            )
        )
    ).scalar_one_or_none()
    if entity is None:
        raise HTTPException(
            status_code=404,
            detail=f"Stock entity not found for code={stock_code!r}",
        )

    cutoff = datetime.now(tz=UTC) - timedelta(days=days)
    direct_cond = EventEntityLink.entity_id == entity.id

    entity_filter = direct_cond
    if entity.bt2_group_id:
        group_entity = (
            await session.execute(
                select(EntityMaster.id).where(
                    EntityMaster.entity_type == "GROUP",
                    EntityMaster.primary_code == entity.bt2_group_id,
                )
            )
        ).scalar_one_or_none()
        if group_entity is not None:
            group_us_sec_cond = and_(
                EventEntityLink.entity_id == group_entity,
                MarketEvent.event_kind.in_(("US_NEWS", "SEC_8K", "SEC_FORM4")),
            )
            entity_filter = or_(direct_cond, group_us_sec_cond)

    stmt = (
        select(MarketEvent)
        .join(EventEntityLink, EventEntityLink.event_id == MarketEvent.id)
        .where(
            EventEntityLink.published_at >= cutoff,
            entity_filter,
        )
        .distinct()
        .order_by(MarketEvent.published_at.desc(), MarketEvent.id.desc())
        .limit(limit)
    )
    rows = list((await session.execute(stmt)).scalars().all())
    items = await hydrate_events(session, rows)

    return StockTimelineResponse(
        stock_code=entity.primary_code,
        name_ko=entity.name_ko,
        bt2_group_id=entity.bt2_group_id,
        bt2_group_name=entity.bt2_group_name,
        items=items,
    )
