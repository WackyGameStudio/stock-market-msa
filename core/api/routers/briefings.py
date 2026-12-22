from datetime import date, datetime
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.schemas import PremarketBriefingResponse
from core.shared.db import get_db_session
from core.shared.models import PremarketBriefing

router = APIRouter(prefix="/v1/briefings", tags=["briefings"])
KST = ZoneInfo("Asia/Seoul")


@router.get("/premarket/{trade_date}", response_model=PremarketBriefingResponse)
async def get_premarket_briefing(
    trade_date: str,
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

    row = await session.get(PremarketBriefing, target_date)
    if row is None:
        raise HTTPException(
            status_code=404,
            detail=f"Premarket briefing not found for trade_date={target_date.isoformat()}",
        )

    return PremarketBriefingResponse(
        trade_date=row.trade_date,
        us_macro_json=dict(row.us_macro_json or {}),
        us_to_kr_themes_json=list(row.us_to_kr_themes_json or []),
        dart_overnight_json=list(row.dart_overnight_json or []),
        news_clusters_json=list(row.news_clusters_json or []),
        markdown_summary=row.markdown_summary,
        version=row.version,
        generated_at=row.generated_at,
    )
