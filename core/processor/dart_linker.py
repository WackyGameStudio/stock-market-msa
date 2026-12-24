import re
from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from core.processor.normalizers.base import NormalizedEvent
from core.processor.normalizers.dart import strip_dart_correction_prefix
from core.shared.models import MarketEvent

_LEADING_CORP_BRACKET_RE = re.compile(r"^\s*\[[^\]]+\]\s*")
_WHITESPACE_RE = re.compile(r"\s+")


@dataclass(frozen=True, slots=True)
class DartLinkResult:
    parent_event_id: int | None
    root_event_id: int | None
    linkage_status: str | None  # CONFIRMED | AMBIGUOUS | UNLINKED | None


def _canonical_dart_report_title(title: str) -> str:
    without_corp = _LEADING_CORP_BRACKET_RE.sub("", title.strip(), count=1)
    base, _, _ = strip_dart_correction_prefix(without_corp)
    return _WHITESPACE_RE.sub("", base).lower()


def _is_strictly_earlier(
    cand_published_at,
    cand_source_event_id: str,
    target_published_at,
    target_source_event_id: str,
) -> bool:
    """Strict causal order preventing back-links and mutual cycles on replay."""
    if cand_published_at < target_published_at:
        return True
    if cand_published_at == target_published_at:
        return cand_source_event_id < target_source_event_id
    return False


async def _would_create_cycle(
    session: AsyncSession,
    candidate_parent_id: int,
    current_event_id: int | None,
    *,
    max_hops: int = 64,
) -> bool:
    """Walk ancestor chain with a visited guard; return True on cycle or self-reach."""
    if current_event_id is not None and candidate_parent_id == current_event_id:
        return True

    visited: set[int] = set()
    cursor: int | None = candidate_parent_id
    for _ in range(max_hops):
        if cursor is None:
            return False
        if current_event_id is not None and cursor == current_event_id:
            return True
        if cursor in visited:
            return True
        visited.add(cursor)
        parent = await session.scalar(
            select(MarketEvent.parent_event_id).where(MarketEvent.id == cursor)
        )
        cursor = int(parent) if parent is not None else None
    return True


async def link_dart_correction(
    session: AsyncSession,
    event: NormalizedEvent,
    *,
    current_event_id: int | None = None,
    lookback_days: int = 180,
) -> DartLinkResult:
    """Acyclically link a corrected DART disclosure to its original root and prior version.

    OpenDART list.json omits original rcept_no, so we match by (corp_code + stripped title)
    under strict causal ordering: candidates must precede (published_at, source_event_id).
    """
    if event.event_kind != "DART_FILING" or not event.is_correction:
        return DartLinkResult(parent_event_id=None, root_event_id=None, linkage_status=None)

    corp_code = (event.corp_code or event.provenance_json.get("corp_code") or "").strip()
    if not corp_code:
        return DartLinkResult(parent_event_id=None, root_event_id=None, linkage_status="UNLINKED")

    target_base = _canonical_dart_report_title(event.base_title or event.title)
    if not target_base:
        return DartLinkResult(parent_event_id=None, root_event_id=None, linkage_status="UNLINKED")

    window_start = event.published_at - timedelta(days=lookback_days)
    stmt = (
        select(
            MarketEvent.id,
            MarketEvent.title,
            MarketEvent.source_event_id,
            MarketEvent.published_at,
            MarketEvent.is_correction,
            MarketEvent.root_event_id,
        )
        .where(
            MarketEvent.event_kind == "DART_FILING",
            MarketEvent.source_event_id != event.source_event_id,
            MarketEvent.provenance_json["corp_code"].astext == corp_code,
            MarketEvent.published_at >= window_start,
            MarketEvent.published_at <= event.published_at,
        )
        .order_by(
            MarketEvent.published_at.desc(),
            MarketEvent.source_event_id.desc(),
            MarketEvent.id.desc(),
        )
        .limit(100)
    )
    rows = (await session.execute(stmt)).all()

    matching = [
        row
        for row in rows
        if _canonical_dart_report_title(row.title) == target_base
        and _is_strictly_earlier(
            row.published_at,
            str(row.source_event_id),
            event.published_at,
            event.source_event_id,
        )
        and (current_event_id is None or int(row.id) != current_event_id)
    ]

    if not matching:
        return DartLinkResult(parent_event_id=None, root_event_id=None, linkage_status="UNLINKED")

    originals = [row for row in matching if not row.is_correction]
    if originals:
        # Ambiguous if multiple distinct original filings share the exact same filing date.
        latest_orig_date = max(row.published_at.date() for row in originals)
        same_date_originals = [
            row for row in originals if row.published_at.date() == latest_orig_date
        ]
        if len(same_date_originals) > 1:
            return DartLinkResult(
                parent_event_id=None, root_event_id=None, linkage_status="AMBIGUOUS"
            )

        root_orig = same_date_originals[0]
        root_id = int(root_orig.id)

        # Pick the most recent strictly earlier filing in the same root chain as direct parent.
        prior_in_chain = [
            row
            for row in matching
            if int(row.id) == root_id
            or (row.root_event_id is not None and row.root_event_id == root_id)
        ]
        prior_in_chain.sort(
            key=lambda r: (r.published_at, str(r.source_event_id), int(r.id)),
            reverse=True,
        )
        for cand in prior_in_chain:
            cand_id = int(cand.id)
            if not await _would_create_cycle(session, cand_id, current_event_id):
                return DartLinkResult(
                    parent_event_id=cand_id,
                    root_event_id=root_id,
                    linkage_status="CONFIRMED",
                )
        return DartLinkResult(
            parent_event_id=None, root_event_id=root_id, linkage_status="CONFIRMED"
        )

    # Orphan corrections (original not in DB yet): link only strictly earlier acyclic correction.
    for cand in matching:
        cand_id = int(cand.id)
        if not await _would_create_cycle(session, cand_id, current_event_id):
            return DartLinkResult(
                parent_event_id=cand_id,
                root_event_id=None,
                linkage_status="UNLINKED",
            )

    return DartLinkResult(parent_event_id=None, root_event_id=None, linkage_status="UNLINKED")


async def relink_orphan_corrections_for_original(
    session: AsyncSession,
    original_event_id: int,
    event: NormalizedEvent,
    *,
    lookahead_days: int = 180,
) -> int:
    """When an original filing arrives late, attach strictly later UNLINKED corrections."""
    if event.event_kind != "DART_FILING" or event.is_correction:
        return 0
    corp_code = (event.corp_code or event.provenance_json.get("corp_code") or "").strip()
    if not corp_code:
        return 0
    target_base = _canonical_dart_report_title(event.base_title or event.title)
    if not target_base:
        return 0

    window_end = event.published_at + timedelta(days=lookahead_days)
    stmt = (
        select(
            MarketEvent.id,
            MarketEvent.title,
            MarketEvent.source_event_id,
            MarketEvent.published_at,
        )
        .where(
            MarketEvent.event_kind == "DART_FILING",
            MarketEvent.is_correction == True,  # noqa: E712
            MarketEvent.root_event_id.is_(None),
            or_(MarketEvent.linkage_status == "UNLINKED", MarketEvent.linkage_status.is_(None)),
            MarketEvent.provenance_json["corp_code"].astext == corp_code,
            MarketEvent.published_at >= event.published_at,
            MarketEvent.published_at <= window_end,
            MarketEvent.id != original_event_id,
        )
        .order_by(
            MarketEvent.published_at.asc(),
            MarketEvent.source_event_id.asc(),
            MarketEvent.id.asc(),
        )
        .limit(100)
    )
    rows = (await session.execute(stmt)).all()
    matching = [
        row
        for row in rows
        if _canonical_dart_report_title(row.title) == target_base
        and _is_strictly_earlier(
            event.published_at,
            event.source_event_id,
            row.published_at,
            str(row.source_event_id),
        )
    ]

    prev_id = original_event_id
    updated = 0
    for row in matching:
        row_id = int(row.id)
        if row_id == prev_id or await _would_create_cycle(session, prev_id, row_id):
            continue
        await session.execute(
            update(MarketEvent)
            .where(MarketEvent.id == row_id)
            .values(
                root_event_id=original_event_id,
                parent_event_id=prev_id,
                linkage_status="CONFIRMED",
            )
        )
        prev_id = row_id
        updated += 1
    return updated


async def resolve_correction_chain(
    session: AsyncSession,
    event_id: int,
    *,
    max_hops: int = 64,
) -> list[int]:
    """Safely walk parent_event_id chain oldest-first with visited cycle protection."""
    chain: list[int] = []
    visited: set[int] = set()
    cursor: int | None = event_id
    for _ in range(max_hops):
        if cursor is None or cursor in visited:
            break
        visited.add(cursor)
        chain.append(cursor)
        parent = await session.scalar(
            select(MarketEvent.parent_event_id).where(MarketEvent.id == cursor)
        )
        cursor = int(parent) if parent is not None else None
    chain.reverse()
    return chain
