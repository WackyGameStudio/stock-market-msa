from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.schemas import EntityResolveItem, EntityResolveResponse
from core.shared.db import get_db_session
from core.shared.models import EntityAlias, EntityMaster

router = APIRouter(prefix="/v1/entities", tags=["entities"])


@router.get("/resolve", response_model=EntityResolveResponse)
async def resolve_entities_api(
    request: Request,
    response: Response,
    q: str = Query(..., min_length=1, max_length=80),
    limit: int = Query(default=20, ge=1, le=50),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> EntityResolveResponse:
    query = q.strip()
    cache = getattr(request.app.state, "cache", None)
    cache_key = f"resolve:{query.lower()}:{limit}"
    if cache is not None:
        cached = await cache.get(cache_key)
        if cached is not None:
            response.headers["X-Cache"] = "HIT"
            return EntityResolveResponse.model_validate_json(cached)
    pattern = f"%{query}%"

    # 1. Direct entity_master matches
    direct_rows = (
        (
            await session.execute(
                select(EntityMaster)
                .where(
                    EntityMaster.is_active.is_(True),
                    or_(
                        EntityMaster.primary_code.ilike(pattern),
                        EntityMaster.corp_code == query,
                        EntityMaster.cik == query.zfill(10) if query.isdigit() else False,
                        EntityMaster.cusip == query.upper() if len(query) == 9 else False,
                        EntityMaster.name_ko.ilike(pattern),
                        EntityMaster.name_en.ilike(pattern),
                    ),
                )
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )

    results: dict[int, EntityResolveItem] = {}
    for ent in direct_rows:
        results[ent.id] = EntityResolveItem(
            id=ent.id,
            entity_type=ent.entity_type,
            market=ent.market,
            primary_code=ent.primary_code,
            corp_code=ent.corp_code.strip() if ent.corp_code else None,
            cik=ent.cik.strip() if ent.cik else None,
            cusip=ent.cusip.strip() if ent.cusip else None,
            name_ko=ent.name_ko,
            name_en=ent.name_en,
            bt2_group_id=ent.bt2_group_id,
            bt2_group_name=ent.bt2_group_name,
            matched_alias=None,
        )

    # 2. Alias matches (uses pg_trgm GIN index on entity_alias.alias_text)
    if len(results) < limit:
        alias_rows = (
            await session.execute(
                select(EntityMaster, EntityAlias.alias_text)
                .join(EntityAlias, EntityAlias.entity_id == EntityMaster.id)
                .where(
                    EntityMaster.is_active.is_(True),
                    EntityAlias.alias_text.ilike(pattern),
                )
                .limit(limit)
            )
        ).all()
        for ent, alias_text in alias_rows:
            if ent.id in results:
                if results[ent.id].matched_alias is None:
                    results[ent.id].matched_alias = alias_text
                continue
            results[ent.id] = EntityResolveItem(
                id=ent.id,
                entity_type=ent.entity_type,
                market=ent.market,
                primary_code=ent.primary_code,
                corp_code=ent.corp_code.strip() if ent.corp_code else None,
                cik=ent.cik.strip() if ent.cik else None,
                cusip=ent.cusip.strip() if ent.cusip else None,
                name_ko=ent.name_ko,
                name_en=ent.name_en,
                bt2_group_id=ent.bt2_group_id,
                bt2_group_name=ent.bt2_group_name,
                matched_alias=alias_text,
            )

    q_lower = query.lower()
    ordered = sorted(
        results.values(),
        key=lambda item: (
            0
            if item.primary_code.lower() == q_lower
            or (item.name_ko or "").lower() == q_lower
            or (item.matched_alias or "").lower() == q_lower
            else 1,
            item.market,
            item.primary_code,
        ),
    )[:limit]

    result = EntityResolveResponse(query=query, items=ordered)
    if cache is not None:
        await cache.set(cache_key, result.model_dump_json(), ttl_seconds=60)
        response.headers["X-Cache"] = "MISS"
    return result
