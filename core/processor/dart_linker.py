import re
from datetime import timedelta

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.processor.normalizers.base import NormalizedEvent
from core.processor.normalizers.dart import strip_dart_correction_prefix
from core.shared.models import MarketEvent

_LEADING_CORP_BRACKET_RE = re.compile(r"^\s*\[[^\]]+\]\s*")
_WHITESPACE_RE = re.compile(r"\s+")


def _canonical_dart_report_title(title: str) -> str:
    without_corp = _LEADING_CORP_BRACKET_RE.sub("", title.strip(), count=1)
    base, _, _ = strip_dart_correction_prefix(without_corp)
    return _WHITESPACE_RE.sub("", base).lower()


async def link_dart_correction(
    session: AsyncSession,
    event: NormalizedEvent,
    *,
    lookback_days: int = 180,
) -> int | None:
    """Heuristically link a corrected DART disclosure to its original filing.

    OpenDART list.json omits original rcept_no, so we match by (corp_code + stripped title).
    Returns None when the original filing is not present in the lookback window.
    """
    if event.event_kind != "DART_FILING" or not event.is_correction:
        return None
    corp_code = (event.corp_code or event.provenance_json.get("corp_code") or "").strip()
    if not corp_code:
        return None

    target_base = _canonical_dart_report_title(event.base_title or event.title)
    if not target_base:
        return None

    window_start = event.published_at - timedelta(days=lookback_days)
    stmt = (
        select(MarketEvent.id, MarketEvent.title)
        .where(
            MarketEvent.event_kind == "DART_FILING",
            MarketEvent.source_event_id != event.source_event_id,
            MarketEvent.provenance_json["corp_code"].astext == corp_code,
            MarketEvent.published_at >= window_start,
            MarketEvent.published_at <= event.published_at,
        )
        .order_by(
            MarketEvent.is_correction.asc(), MarketEvent.published_at.desc(), MarketEvent.id.desc()
        )
        .limit(100)
    )
    rows = (await session.execute(stmt)).all()
    for candidate_id, candidate_title in rows:
        if _canonical_dart_report_title(candidate_title) == target_base:
            return int(candidate_id)
    return None
