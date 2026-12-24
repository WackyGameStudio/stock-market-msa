import logging
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from core.batch.us_news import fetch_us_macro_snapshot
from core.shared.config import get_settings
from core.shared.models import (
    EntityMaster,
    EventEntityLink,
    MarketEvent,
    PremarketBriefing,
    PremarketBriefingSnapshot,
    RawIngestQueue,
)

logger = logging.getLogger(__name__)
KST = ZoneInfo("Asia/Seoul")


class IncompleteBriefingInputsError(RuntimeError):
    """Raised when require_queue_drained=True and queue rows before as_of_at are unfinished."""


def previous_trading_day(
    trade_date: date,
    *,
    holidays: frozenset[date] | None = None,
) -> date:
    """Return the previous non-weekend, non-holiday trading date before trade_date."""
    holiday_set = holidays if holidays is not None else get_settings().parsed_market_holidays
    cursor = trade_date - timedelta(days=1)
    while cursor.weekday() >= 5 or cursor in holiday_set:
        cursor -= timedelta(days=1)
    return cursor


def briefing_window_utc(
    trade_date: date,
    *,
    holidays: frozenset[date] | None = None,
) -> tuple[datetime, datetime]:
    """Return [prev_trading_day 15:30 KST, trade_date 08:30 KST] converted to UTC."""
    prev_day = previous_trading_day(trade_date, holidays=holidays)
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
        status_note = us_macro.get("status")
        if status_note:
            lines.append(f"- 집계된 매크로 스냅샷 없음 ({status_note})")
        else:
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


async def _collect_pending_queue_counts(
    session: AsyncSession,
    *,
    as_of_at: datetime,
) -> dict[str, int]:
    rows = (
        await session.execute(
            select(RawIngestQueue.source, func.count(RawIngestQueue.id))
            .where(
                RawIngestQueue.status.in_(("PENDING", "PROCESSING")),
                RawIngestQueue.ingested_at <= as_of_at,
            )
            .group_by(RawIngestQueue.source)
        )
    ).all()
    return {str(src): int(cnt) for src, cnt in rows}


async def build_briefing_job(
    session: AsyncSession,
    trade_date: date,
    *,
    as_of_at: datetime | None = None,
    macro_snapshot: dict[str, Any] | None = None,
    fetch_live_macro: bool = False,
    require_queue_drained: bool = False,
) -> int:
    """Build or idempotently update premarket_briefings with strict as_of_at reproducibility."""
    window_start, window_end = briefing_window_utc(trade_date)
    prev_day = previous_trading_day(trade_date)
    effective_as_of = as_of_at.astimezone(UTC) if as_of_at is not None else window_end
    event_upper_bound = min(window_end, effective_as_of)

    pending_by_source = await _collect_pending_queue_counts(session, as_of_at=effective_as_of)
    queue_complete = not pending_by_source
    if require_queue_drained and not queue_complete:
        raise IncompleteBriefingInputsError(
            f"Cannot build briefing for {trade_date.isoformat()}: "
            f"pending queue items before {effective_as_of.isoformat()}: {pending_by_source}"
        )

    # 1. US Macro snapshot (never fetch live current quotes for historical backfills)
    today_kst = datetime.now(tz=KST).date()
    if macro_snapshot is not None:
        us_macro = macro_snapshot
        macro_status = str(macro_snapshot.get("status") or "provided")
    elif fetch_live_macro and trade_date == today_kst and get_settings().finnhub_api_key:
        async with httpx.AsyncClient() as client:
            us_macro = await fetch_us_macro_snapshot(client, api_key=get_settings().finnhub_api_key)
        macro_status = "live_fetched"
    elif fetch_live_macro and trade_date != today_kst:
        us_macro = {
            "as_of": trade_date.isoformat(),
            "status": "historical_macro_unavailable",
            "symbols": {},
        }
        macro_status = "historical_macro_unavailable"
    else:
        us_macro = {"as_of": trade_date.isoformat(), "symbols": {}}
        macro_status = "unavailable"

    input_status: dict[str, Any] = {
        "as_of_at": effective_as_of.isoformat(),
        "prev_trading_day": prev_day.isoformat(),
        "pending_by_source": pending_by_source,
        "queue_complete": queue_complete,
        "macro_status": macro_status,
    }

    # 2. Overnight DART disclosures — strictly gated by ingested_at <= effective_as_of
    #    so afternoon filings with date-only rcept_dt NEVER leak into a morning briefing.
    dart_window_start = datetime.combine(prev_day, time(0, 0), tzinfo=KST).astimezone(UTC)
    dart_rows = (
        (
            await session.execute(
                select(MarketEvent)
                .where(
                    MarketEvent.event_kind == "DART_FILING",
                    MarketEvent.published_at >= dart_window_start,
                    MarketEvent.published_at <= event_upper_bound,
                    MarketEvent.ingested_at <= effective_as_of,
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
            "ingested_at": row.ingested_at.isoformat(),
        }
        for row in dart_rows
    ]

    # 3. Primary news clusters strictly within knowledge-time cutoff
    news_rows = (
        (
            await session.execute(
                select(MarketEvent)
                .where(
                    MarketEvent.event_kind == "KR_NEWS",
                    MarketEvent.is_cluster_primary == True,  # noqa: E712
                    MarketEvent.published_at >= window_start,
                    MarketEvent.published_at <= event_upper_bound,
                    MarketEvent.ingested_at <= effective_as_of,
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
                .where(
                    MarketEvent.dedup_cluster_id.in_(cluster_ids),
                    MarketEvent.ingested_at <= effective_as_of,
                )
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
            "ingested_at": row.ingested_at.isoformat(),
        }
        for row in news_rows
    ]

    # 4. US news & SEC events mapped to KR groups strictly within knowledge-time cutoff
    us_lookback_start = window_start - timedelta(days=2)
    us_rows = (
        (
            await session.execute(
                select(MarketEvent)
                .where(
                    MarketEvent.event_kind.in_(("US_NEWS", "SEC_8K", "SEC_FORM4")),
                    MarketEvent.is_cluster_primary == True,  # noqa: E712
                    MarketEvent.published_at >= us_lookback_start,
                    MarketEvent.published_at <= event_upper_bound,
                    MarketEvent.ingested_at <= effective_as_of,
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
            "ingested_at": row.ingested_at.isoformat(),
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

    now = datetime.now(tz=UTC)
    existing = await session.get(PremarketBriefing, trade_date)
    snapshot_version: int | None = None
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
                as_of_at=effective_as_of,
                input_status_json=input_status,
                generated_at=now,
            )
        )
        snapshot_version = 1
    else:
        changed = (
            existing.us_macro_json != us_macro
            or existing.us_to_kr_themes_json != us_to_kr_themes
            or existing.dart_overnight_json != dart_overnight
            or existing.news_clusters_json != news_clusters
            or existing.markdown_summary != markdown_summary
            or existing.as_of_at != effective_as_of
            or existing.input_status_json != input_status
        )
        if changed:
            existing.us_macro_json = us_macro
            existing.us_to_kr_themes_json = us_to_kr_themes
            existing.dart_overnight_json = dart_overnight
            existing.news_clusters_json = news_clusters
            existing.markdown_summary = markdown_summary
            existing.version += 1
            existing.as_of_at = effective_as_of
            existing.input_status_json = input_status
            existing.generated_at = now
            snapshot_version = existing.version

    if snapshot_version is not None:
        await session.execute(
            pg_insert(PremarketBriefingSnapshot)
            .values(
                trade_date=trade_date,
                version=snapshot_version,
                as_of_at=effective_as_of,
                us_macro_json=us_macro,
                us_to_kr_themes_json=us_to_kr_themes,
                dart_overnight_json=dart_overnight,
                news_clusters_json=news_clusters,
                input_status_json=input_status,
                markdown_summary=markdown_summary,
                generated_at=now,
            )
            .on_conflict_do_nothing(index_elements=["trade_date", "version"])
        )

    await session.flush()
    total_items = len(dart_overnight) + len(news_clusters) + len(us_to_kr_themes)
    logger.info(
        "build_briefing complete",
        extra={
            "trade_date": trade_date.isoformat(),
            "as_of_at": effective_as_of.isoformat(),
            "queue_complete": queue_complete,
            "dart_count": len(dart_overnight),
            "news_count": len(news_clusters),
            "us_count": len(us_to_kr_themes),
        },
    )
    return total_items
