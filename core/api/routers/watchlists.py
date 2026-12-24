from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.schemas import (
    WatchlistCreateRequest,
    WatchlistItemAddRequest,
    WatchlistItemView,
    WatchlistListResponse,
    WatchlistResponse,
)
from core.shared.db import get_db_session
from core.shared.models import EntityMaster, Watchlist, WatchlistItem

router = APIRouter(prefix="/v1/watchlists", tags=["watchlists"])


async def _resolve_stock_entity(
    session: AsyncSession,
    code: str,
    market: str | None = None,
) -> EntityMaster | None:
    raw_code = code.strip().upper()
    if market:
        return (
            await session.execute(
                select(EntityMaster).where(
                    EntityMaster.entity_type == "STOCK",
                    EntityMaster.market == market.strip().upper(),
                    EntityMaster.primary_code == raw_code,
                )
            )
        ).scalar_one_or_none()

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
    if entity is not None:
        return entity

    fallback_market = "US" if default_market == "KR" else "KR"
    return (
        await session.execute(
            select(EntityMaster).where(
                EntityMaster.entity_type == "STOCK",
                EntityMaster.market == fallback_market,
                EntityMaster.primary_code == raw_code,
            )
        )
    ).scalar_one_or_none()


async def _hydrate_watchlist(session: AsyncSession, wl: Watchlist) -> WatchlistResponse:
    rows = (
        await session.execute(
            select(WatchlistItem, EntityMaster)
            .join(EntityMaster, EntityMaster.id == WatchlistItem.entity_id)
            .where(WatchlistItem.watchlist_id == wl.id)
            .order_by(
                WatchlistItem.priority.desc(),
                EntityMaster.market.asc(),
                EntityMaster.primary_code.asc(),
            )
        )
    ).all()
    items = [
        WatchlistItemView(
            entity_id=entity.id,
            market=entity.market,
            primary_code=entity.primary_code,
            name_ko=entity.name_ko,
            name_en=entity.name_en,
            bt2_group_id=entity.bt2_group_id,
            bt2_group_name=entity.bt2_group_name,
            priority=item.priority,
            alert_min_importance=item.alert_min_importance,
            note=item.note,
            added_at=item.added_at,
        )
        for item, entity in rows
    ]
    return WatchlistResponse(
        id=wl.id,
        name=wl.name,
        description=wl.description,
        is_default=wl.is_default,
        items=items,
        created_at=wl.created_at,
        updated_at=wl.updated_at,
    )


@router.get("", response_model=WatchlistListResponse)
async def list_watchlists(
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> WatchlistListResponse:
    watchlists = (
        (
            await session.execute(
                select(Watchlist).order_by(Watchlist.is_default.desc(), Watchlist.id.asc())
            )
        )
        .scalars()
        .all()
    )
    items = [await _hydrate_watchlist(session, wl) for wl in watchlists]
    return WatchlistListResponse(items=items)


@router.post("", response_model=WatchlistResponse, status_code=201)
async def create_watchlist(
    payload: WatchlistCreateRequest,
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> WatchlistResponse:
    now = datetime.now(tz=UTC)
    wl = Watchlist(
        name=payload.name.strip(),
        description=payload.description,
        is_default=payload.is_default,
        created_at=now,
        updated_at=now,
    )
    session.add(wl)
    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(
            status_code=409,
            detail=f"Watchlist name already exists: {payload.name!r}",
        ) from exc
    await session.refresh(wl)
    return await _hydrate_watchlist(session, wl)


@router.post("/{watchlist_id}/items", response_model=WatchlistResponse)
async def add_watchlist_item(
    watchlist_id: int,
    payload: WatchlistItemAddRequest,
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> WatchlistResponse:
    wl = await session.get(Watchlist, watchlist_id)
    if wl is None:
        raise HTTPException(status_code=404, detail=f"Watchlist not found: id={watchlist_id}")

    entity = await _resolve_stock_entity(session, payload.code, payload.market)
    if entity is None:
        raise HTTPException(
            status_code=404,
            detail=f"Stock entity not found for code={payload.code!r}",
        )

    now = datetime.now(tz=UTC)
    stmt = (
        pg_insert(WatchlistItem)
        .values(
            watchlist_id=wl.id,
            entity_id=entity.id,
            priority=payload.priority,
            alert_min_importance=payload.alert_min_importance,
            note=payload.note,
            added_at=now,
        )
        .on_conflict_do_update(
            index_elements=["watchlist_id", "entity_id"],
            set_={
                "priority": payload.priority,
                "alert_min_importance": payload.alert_min_importance,
                "note": payload.note,
            },
        )
    )
    await session.execute(stmt)
    wl.updated_at = now
    await session.commit()
    await session.refresh(wl)
    return await _hydrate_watchlist(session, wl)


@router.delete("/{watchlist_id}/items/{code}", response_model=WatchlistResponse)
async def remove_watchlist_item(
    watchlist_id: int,
    code: str,
    market: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> WatchlistResponse:
    wl = await session.get(Watchlist, watchlist_id)
    if wl is None:
        raise HTTPException(status_code=404, detail=f"Watchlist not found: id={watchlist_id}")

    entity = await _resolve_stock_entity(session, code, market)
    if entity is None:
        raise HTTPException(status_code=404, detail=f"Stock entity not found for code={code!r}")

    await session.execute(
        delete(WatchlistItem).where(
            WatchlistItem.watchlist_id == wl.id,
            WatchlistItem.entity_id == entity.id,
        )
    )
    wl.updated_at = datetime.now(tz=UTC)
    await session.commit()
    await session.refresh(wl)
    return await _hydrate_watchlist(session, wl)
