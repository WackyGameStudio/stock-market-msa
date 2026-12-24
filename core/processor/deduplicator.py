import hashlib
import re
from datetime import timedelta

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.processor.normalizers.base import NormalizedEvent
from core.shared.models import MarketEvent

_BRACKET_TAG_RE = re.compile(r"\[[^\]]{1,12}\]|\([^)]{1,12}\)")
_NON_ALNUM_KO_RE = re.compile(r"[^0-9A-Za-z가-힣\s]")
_WHITESPACE_RE = re.compile(r"\s+")

OFFICIAL_FILING_KINDS = frozenset({"DART_FILING", "SEC_8K", "SEC_FORM4"})


def is_official_filing(event_kind: str) -> bool:
    """Return True for regulatory filings identified by accession/receipt number."""
    upper = (event_kind or "").strip().upper()
    return upper in OFFICIAL_FILING_KINDS or upper.startswith("SEC_")


def normalize_title_for_dedup(title: str) -> str:
    without_tags = _BRACKET_TAG_RE.sub(" ", title)
    cleaned = _NON_ALNUM_KO_RE.sub(" ", without_tags).lower()
    return _WHITESPACE_RE.sub(" ", cleaned).strip()


def _feature_set(normalized: str) -> set[str]:
    tokens = [tok for tok in normalized.split() if len(tok) >= 2]
    features = set(tokens)
    compact = normalized.replace(" ", "")
    if len(compact) >= 2:
        features.update(compact[i : i + 2] for i in range(len(compact) - 1))
    elif compact:
        features.add(compact)
    return features


def compute_title_similarity(title_a: str, title_b: str) -> float:
    norm_a = normalize_title_for_dedup(title_a)
    norm_b = normalize_title_for_dedup(title_b)
    if not norm_a or not norm_b:
        return 0.0
    if norm_a == norm_b:
        return 1.0

    set_a = _feature_set(norm_a)
    set_b = _feature_set(norm_b)
    if not set_a or not set_b:
        return 0.0

    intersection = len(set_a & set_b)
    union = len(set_a | set_b)
    return intersection / union if union else 0.0


def make_filing_cluster_id(event: NormalizedEvent) -> str:
    """Unique deterministic cluster key for official filings (never collapses distinct filings)."""
    key = f"{event.source}|{event.source_event_id}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


def make_cluster_id(event: NormalizedEvent) -> str:
    if is_official_filing(event.event_kind):
        return make_filing_cluster_id(event)
    base = normalize_title_for_dedup(event.base_title or event.title)
    key = f"{event.event_kind}|{event.published_at.date().isoformat()}|{base}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


async def resolve_dedup_cluster(
    session: AsyncSession,
    event: NormalizedEvent,
    *,
    window_hours: int = 6,
    threshold: float = 0.65,
) -> tuple[str, bool]:
    """Return (dedup_cluster_id, is_cluster_primary) for an event.

    Official regulatory filings (DART, SEC 8-K, Form 4, etc.) are ALWAYS unique
    by (source, source_event_id) and ALWAYS primary — even on replay after an
    earlier buggy run mistakenly marked them as duplicates.
    """
    if is_official_filing(event.event_kind):
        return make_filing_cluster_id(event), True

    # News items keep existing cluster assignment on replay for idempotency.
    existing_cluster = await session.execute(
        select(MarketEvent.dedup_cluster_id, MarketEvent.is_cluster_primary).where(
            MarketEvent.source == event.source,
            MarketEvent.source_event_id == event.source_event_id,
        )
    )
    existing_row = existing_cluster.first()
    if existing_row is not None and existing_row.dedup_cluster_id:
        return str(existing_row.dedup_cluster_id), bool(existing_row.is_cluster_primary)

    window_start = event.published_at - timedelta(hours=window_hours)
    window_end = event.published_at + timedelta(hours=window_hours)

    stmt = (
        select(MarketEvent.dedup_cluster_id, MarketEvent.title)
        .where(
            MarketEvent.event_kind == event.event_kind,
            MarketEvent.is_cluster_primary == True,  # noqa: E712
            MarketEvent.published_at >= window_start,
            MarketEvent.published_at <= window_end,
            MarketEvent.dedup_cluster_id.is_not(None),
        )
        .order_by(MarketEvent.published_at.desc(), MarketEvent.id.desc())
        .limit(200)
    )
    candidates = (await session.execute(stmt)).all()

    best_cluster: str | None = None
    best_score = 0.0
    for cluster_id, candidate_title in candidates:
        score = compute_title_similarity(event.title, candidate_title)
        if score > best_score:
            best_score = score
            best_cluster = cluster_id

    if best_cluster is not None and best_score >= threshold:
        return str(best_cluster), False

    return make_cluster_id(event), True
