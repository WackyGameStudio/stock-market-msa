from datetime import date, datetime
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.entitlements import (
    EntitlementPolicy,
    apply_briefing_entitlement,
    get_entitlement_policy,
)
from core.api.schemas import PremarketBriefingResponse
from core.shared.db import get_db_session
from core.shared.models import PremarketBriefing, PremarketBriefingSnapshot

router = APIRouter(prefix="/v1/briefings", tags=["briefings"])
KST = ZoneInfo("Asia/Seoul")


@router.get("/premarket/{trade_date}", response_model=PremarketBriefingResponse)
async def get_premarket_briefing(
    trade_date: str,
    request: Request,
    response: Response,
    version: int | None = Query(default=None, ge=1),
    policy: EntitlementPolicy = Depends(get_entitlement_policy),  # noqa: B008
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> PremarketBriefingResponse:
    if trade_date.strip().lower() == "today":
        target_date = datetime.now(tz=KST).date()
    else:
        try:
            target_date = date.fromisoformat(trade_date.strip())
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Invalid trade_date format (expected YYYY-MM-DD or 'today'): {trade_date!r}"
                ),
            ) from exc

    if version is not None:
        cache = getattr(request.app.state, "cache", None)
        cache_key = f"briefing:{target_date.isoformat()}:v{version}:{policy.tier}"
        if cache is not None:
            cached = await cache.get(cache_key)
            if cached is not None:
                response.headers["X-Cache"] = "HIT"
                return PremarketBriefingResponse.model_validate_json(cached)
        snap = (
            await session.execute(
                select(PremarketBriefingSnapshot).where(
                    PremarketBriefingSnapshot.trade_date == target_date,
                    PremarketBriefingSnapshot.version == version,
                )
            )
        ).scalar_one_or_none()
        if snap is None:
            raise HTTPException(
                status_code=404,
                detail=(
                    f"Premarket briefing snapshot not found for "
                    f"trade_date={target_date.isoformat()}, version={version}"
                ),
            )
        result = PremarketBriefingResponse(
            trade_date=snap.trade_date,
            us_macro_json=dict(snap.us_macro_json or {}),
            us_to_kr_themes_json=list(snap.us_to_kr_themes_json or []),
            dart_overnight_json=list(snap.dart_overnight_json or []),
            news_clusters_json=list(snap.news_clusters_json or []),
            markdown_summary=snap.markdown_summary,
            version=snap.version,
            as_of_at=snap.as_of_at,
            input_status_json=dict(snap.input_status_json or {}),
            generated_at=snap.generated_at,
        )
        result = apply_briefing_entitlement(
            result, policy, endpoint="/v1/briefings/premarket/{trade_date}"
        )
        if cache is not None:
            await cache.set(cache_key, result.model_dump_json(), ttl_seconds=300)
            response.headers["X-Cache"] = "MISS"
        return result

    row = await session.get(PremarketBriefing, target_date)
    if row is None:
        raise HTTPException(
            status_code=404,
            detail=f"Premarket briefing not found for trade_date={target_date.isoformat()}",
        )

    result = PremarketBriefingResponse(
        trade_date=row.trade_date,
        us_macro_json=dict(row.us_macro_json or {}),
        us_to_kr_themes_json=list(row.us_to_kr_themes_json or []),
        dart_overnight_json=list(row.dart_overnight_json or []),
        news_clusters_json=list(row.news_clusters_json or []),
        markdown_summary=row.markdown_summary,
        version=row.version,
        as_of_at=row.as_of_at,
        input_status_json=dict(row.input_status_json or {}),
        generated_at=row.generated_at,
    )
    return apply_briefing_entitlement(
        result, policy, endpoint="/v1/briefings/premarket/{trade_date}"
    )
