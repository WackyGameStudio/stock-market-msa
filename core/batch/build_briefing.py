import logging
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.batch.us_news import fetch_us_macro_snapshot
from core.shared.config import get_settings
from core.shared.models import EntityMaster, EventEntityLink, MarketEvent, PremarketBriefing

logger = logging.getLogger(__name__)
KST = ZoneInfo("Asia/Seoul")


def briefing_window_utc(trade_date: date) -> tuple[datetime, datetime]:
    """Return [prev_day 15:30 KST, trade_date 08:30 KST] converted to UTC."""
    prev_day = trade_date - timedelta(days=1)
    start_kst = datetime.combine(prev_day, time(15, 30), tzinfo=KST)
    end_kst = datetime.combine(trade_date, time(8, 30), tzinfo=KST)
    return start_kst.astimezone(UTC), end_kst.astimezone(UTC)


def render_briefing_markdown(
    *,
    trade_date: date,
    us_macro: dict[str, Any],
    us_to_kr_themes: list[dict[str, Any]],
    dart_overnight: list[dict[str, Any]],
    news_clusters: list[dict[str, Any]],
) -> str:
    lines: list[str] = [f"# {trade_date.isoformat()} 장전 브리핑", ""]

    lines.append("## 1. 간밤 미장 매크로 (ETF 프록시)")
    symbols = us_macro.get("symbols") or {}
    if not symbols:
        lines.append("- 집계된 매크로 스냅샷 없음")
    else:
        for sym, info in sorted(symbols.items()):
            if info.get("status") == "ok":
                pct = info.get("change_pct")
                pct_str = f"{pct:+.2f}%" if isinstance(pct, (int, float)) else "N/A"
                lines.append(
                    f"- **{sym}** ({info.get('label', sym)}): {info.get('price')} ({pct_str})"
                )
            else:
                lines.append(f"- **{sym}**: 조회 불가 ({info.get('status', 'unavailable')})")
    lines.append("")

    lines.append("## 2. 미장/SEC 이슈 → 연관 국장 그룹")
    if not us_to_kr_themes:
        lines.append("- 연관 미장/SEC 이벤트 없음")
    else:
        for item in us_to_kr_themes[:10]:
            groups = ", ".join(item.get("kr_groups") or []) or "미매핑"
            lines.append(f"- [{item['event_kind']}] {item['title']} → **{groups}**")
    lines.append("")

    lines.append("## 3. 전일 장마감 후 ~ 장전 핵심 DART 공시")
    if not dart_overnight:
        lines.append("- 핵심 DART 공시 없음")
    else:
        for item in dart_overnight[:10]:
            badge = f"[{item['correction_type']}] " if item.get("is_correction") else ""
            lines.append(f"- {badge}{item['title']} (중요도 {item['importance_score']})")
    lines.append("")

    lines.append("## 4. 장전 주요 뉴스 클러스터")
    if not news_clusters:
        lines.append("- 주요 뉴스 클러스터 없음")
    else:
        for item in news_clusters[:10]:
            dup_count = int(item.get("cluster_size", 1))
            suffix = f" (유사 {dup_count}건)" if dup_count > 1 else ""
            lines.append(f"- {item['title']}{suffix}")

    return "\n".join(lines).strip() + "\n"


async def build_briefing_job(
    session: AsyncSession,
    trade_date: date,
    *,
    macro_snapshot: dict[str, Any] | None = None,
    fetch_live_macro: bool = False,
) -> int:
    """Build or idempotently update premarket_briefings for trade_date."""
    window_start, window_end = briefing_window_utc(trade_date)

    # 1. US Macro snapshot
    if macro_snapshot is not None:
        us_macro = macro_snapshot
    elif fetch_live_macro and get_settings().finnhub_api_key:
        async with httpx.AsyncClient() as client:
            us_macro = await fetch_us_macro_snapshot(client, api_key=get_settings().finnhub_api_key)
    else:
        us_macro = {"as_of": trade_date.isoformat(), "symbols": {}}

    # 2. Overnight DART disclosures (OpenDART list.json has date-only precision,
    #    so include prev_day 00:00 KST through trade_date 08:30 KST).
    dart_window_start = datetime.combine(
        trade_date - timedelta(days=1), time(0, 0), tzinfo=KST
    ).astimezone(UTC)
    dart_rows = (
        (
            await session.execute(
                select(MarketEvent)
                .where(
                    MarketEvent.event_kind == "DART_FILING",
                    MarketEvent.published_at >= dart_window_start,
                    MarketEvent.published_at <= window_end,
                )
                .order_by(
                    MarketEvent.importance_score.desc(),
                    MarketEvent.published_at.desc(),
                    MarketEvent.id.desc(),
                )
                .limit(20)
            )
        )
        .scalars()
        .all()
    )
    dart_overnight = [
        {
            "event_id": row.id,
            "title": row.title,
            "importance_score": row.importance_score,
            "importance_tags": list(row.importance_tags or []),
            "is_correction": row.is_correction,
            "correction_type": row.correction_type,
            "canonical_url": row.canonical_url,
            "published_at": row.published_at.isoformat(),
        }
        for row in dart_rows
    ]

    # 3. Primary news clusters with cluster size counts
    news_rows = (
        (
            await session.execute(
                select(MarketEvent)
                .where(
                    MarketEvent.event_kind == "KR_NEWS",
                    MarketEvent.is_cluster_primary.is_(True),
                    MarketEvent.published_at >= window_start,
                    MarketEvent.published_at <= window_end,
                )
                .order_by(
                    MarketEvent.importance_score.desc(),
                    MarketEvent.published_at.desc(),
                    MarketEvent.id.desc(),
                )
                .limit(20)
            )
        )
        .scalars()
        .all()
    )
    cluster_ids = [row.dedup_cluster_id for row in news_rows if row.dedup_cluster_id]
    cluster_counts: dict[str, int] = {}
    if cluster_ids:
        count_rows = (
            await session.execute(
                select(MarketEvent.dedup_cluster_id, func.count(MarketEvent.id))
                .where(MarketEvent.dedup_cluster_id.in_(cluster_ids))
                .group_by(MarketEvent.dedup_cluster_id)
            )
        ).all()
        cluster_counts = {str(cid): int(cnt) for cid, cnt in count_rows if cid is not None}

    news_clusters = [
        {
            "event_id": row.id,
            "cluster_id": row.dedup_cluster_id,
            "cluster_size": cluster_counts.get(row.dedup_cluster_id or "", 1),
            "title": row.title,
            "importance_score": row.importance_score,
            "canonical_url": row.canonical_url,
            "published_at": row.published_at.isoformat(),
        }
        for row in news_rows
    ]

    # 4. US news & SEC events mapped to KR groups
    us_lookback_start = window_start - timedelta(days=2)
    us_rows = (
        (
            await session.execute(
                select(MarketEvent)
                .where(
                    MarketEvent.event_kind.in_(("US_NEWS", "SEC_8K", "SEC_FORM4")),
                    MarketEvent.is_cluster_primary.is_(True),
                    MarketEvent.published_at >= us_lookback_start,
                    MarketEvent.published_at <= window_end,
                )
                .order_by(
                    MarketEvent.importance_score.desc(),
                    MarketEvent.published_at.desc(),
                    MarketEvent.id.desc(),
                )
                .limit(20)
            )
        )
        .scalars()
        .all()
    )

    groups_by_event: dict[int, list[str]] = {}
    if us_rows:
        us_ids = [row.id for row in us_rows]
        group_rows = (
            await session.execute(
                select(EventEntityLink.event_id, EntityMaster.name_ko, EntityMaster.primary_code)
                .join(EntityMaster, EntityMaster.id == EventEntityLink.entity_id)
                .where(
                    EventEntityLink.event_id.in_(us_ids),
                    EntityMaster.entity_type == "GROUP",
                )
                .order_by(EventEntityLink.confidence.desc(), EntityMaster.primary_code.asc())
            )
        ).all()
        for event_id, name_ko, primary_code in group_rows:
            label = str(name_ko or primary_code)
            bucket = groups_by_event.setdefault(int(event_id), [])
            if label not in bucket:
                bucket.append(label)

    us_to_kr_themes = [
        {
            "event_id": row.id,
            "event_kind": row.event_kind,
            "title": row.title,
            "importance_score": row.importance_score,
            "kr_groups": groups_by_event.get(row.id, []),
            "canonical_url": row.canonical_url,
            "published_at": row.published_at.isoformat(),
        }
        for row in us_rows
    ]

    markdown_summary = render_briefing_markdown(
        trade_date=trade_date,
        us_macro=us_macro,
        us_to_kr_themes=us_to_kr_themes,
        dart_overnight=dart_overnight,
        news_clusters=news_clusters,
    )

    existing = await session.get(PremarketBriefing, trade_date)
    if existing is None:
        session.add(
            PremarketBriefing(
                trade_date=trade_date,
                us_macro_json=us_macro,
                us_to_kr_themes_json=us_to_kr_themes,
                dart_overnight_json=dart_overnight,
                news_clusters_json=news_clusters,
                markdown_summary=markdown_summary,
                version=1,
                generated_at=datetime.now(tz=UTC),
            )
        )
    else:
        changed = (
            existing.us_macro_json != us_macro
            or existing.us_to_kr_themes_json != us_to_kr_themes
            or existing.dart_overnight_json != dart_overnight
            or existing.news_clusters_json != news_clusters
            or existing.markdown_summary != markdown_summary
        )
        if changed:
            existing.us_macro_json = us_macro
            existing.us_to_kr_themes_json = us_to_kr_themes
            existing.dart_overnight_json = dart_overnight
            existing.news_clusters_json = news_clusters
            existing.markdown_summary = markdown_summary
            existing.version += 1
            existing.generated_at = datetime.now(tz=UTC)

    await session.flush()
    total_items = len(dart_overnight) + len(news_clusters) + len(us_to_kr_themes)
    logger.info(
        "build_briefing complete",
        extra={
            "trade_date": trade_date.isoformat(),
            "dart_count": len(dart_overnight),
            "news_count": len(news_clusters),
            "us_count": len(us_to_kr_themes),
        },
    )
    return total_items
