import re
from collections.abc import Sequence
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.processor.normalizers.base import NormalizedEvent
from core.shared.models import EntityAlias, EntityMaster, UsKrGroupMap

_ASCII_WORD_RE = re.compile(r"^[A-Za-z0-9._-]+$")


@dataclass(frozen=True, slots=True)
class EntityCandidate:
    id: int
    entity_type: str
    market: str
    primary_code: str
    corp_code: str | None = None
    cik: str | None = None
    name_ko: str | None = None
    name_en: str | None = None
    bt2_group_id: str | None = None


@dataclass(frozen=True, slots=True)
class AliasCandidate:
    entity_id: int
    alias_text: str


@dataclass(frozen=True, slots=True)
class UsKrMapCandidate:
    us_entity_id: int
    kr_bt2_group_id: str
    weight: int = 1


@dataclass(frozen=True, slots=True)
class ResolvedLink:
    entity_id: int
    match_method: str
    confidence: float


def _text_contains_term(text_lower: str, term: str) -> bool:
    needle = term.strip().lower()
    if len(needle) < 2:
        return False
    if _ASCII_WORD_RE.match(needle):
        return (
            re.search(rf"(?<![A-Za-z0-9]){re.escape(needle)}(?![A-Za-z0-9])", text_lower)
            is not None
        )
    return needle in text_lower


def _upsert_link(best: dict[int, ResolvedLink], link: ResolvedLink) -> None:
    current = best.get(link.entity_id)
    if current is None or link.confidence > current.confidence:
        best[link.entity_id] = link


def match_entities_in_memory(
    event: NormalizedEvent,
    entities: Sequence[EntityCandidate],
    aliases: Sequence[AliasCandidate],
    us_kr_maps: Sequence[UsKrMapCandidate] = (),
) -> list[ResolvedLink]:
    """Match an event against entity master rows and aliases deterministically."""
    best: dict[int, ResolvedLink] = {}
    group_entity_by_id: dict[str, int] = {}
    entity_by_id: dict[int, EntityCandidate] = {}

    haystack = " ".join(
        part
        for part in (event.title, event.summary_snippet or "", " ".join(event.entity_hints))
        if part
    ).lower()

    event_corp_code = (event.corp_code or "").strip()
    event_stock_code = (event.stock_code or "").strip()
    event_ticker = (event.ticker or "").strip().upper()
    event_cik = (event.cik or "").strip()

    for entity in entities:
        entity_by_id[entity.id] = entity
        if entity.entity_type == "GROUP":
            group_entity_by_id[entity.primary_code] = entity.id
            continue

        if event_corp_code and entity.corp_code and entity.corp_code.strip() == event_corp_code:
            _upsert_link(best, ResolvedLink(entity.id, "CORP_CODE", 1.0))
        if event_stock_code and entity.market == "KR" and entity.primary_code == event_stock_code:
            _upsert_link(best, ResolvedLink(entity.id, "EXACT_CODE", 1.0))
        if event_ticker and entity.market == "US" and entity.primary_code.upper() == event_ticker:
            _upsert_link(best, ResolvedLink(entity.id, "EXACT_CODE", 1.0))
        if event_cik and entity.cik and entity.cik.strip() == event_cik:
            _upsert_link(best, ResolvedLink(entity.id, "CIK", 1.0))

        # Exact stock code mention in news text (e.g. 6-digit KR code)
        if (
            entity.market == "KR"
            and len(entity.primary_code) == 6
            and entity.primary_code in haystack
        ):
            _upsert_link(best, ResolvedLink(entity.id, "EXACT_CODE", 0.98))

        if entity.name_ko and _text_contains_term(haystack, entity.name_ko):
            _upsert_link(best, ResolvedLink(entity.id, "EXACT_NAME", 0.95))
        if entity.name_en and _text_contains_term(haystack, entity.name_en):
            _upsert_link(best, ResolvedLink(entity.id, "EXACT_NAME", 0.95))

    for alias in aliases:
        if alias.entity_id not in entity_by_id:
            continue
        if _text_contains_term(haystack, alias.alias_text):
            _upsert_link(best, ResolvedLink(alias.entity_id, "ALIAS", 0.85))

    # Attach group entities corresponding to matched stocks
    matched_ids = list(best.keys())
    for entity_id in matched_ids:
        entity = entity_by_id.get(entity_id)
        if entity and entity.bt2_group_id and entity.bt2_group_id in group_entity_by_id:
            group_entity_id = group_entity_by_id[entity.bt2_group_id]
            _upsert_link(best, ResolvedLink(group_entity_id, "GROUP_MAP", 0.80))

    # Attach correlated KR group entities for matched US tickers/indices
    matched_set = set(matched_ids)
    for mapping in us_kr_maps:
        if mapping.us_entity_id in matched_set and mapping.kr_bt2_group_id in group_entity_by_id:
            group_entity_id = group_entity_by_id[mapping.kr_bt2_group_id]
            confidence = round(min(0.95, 0.70 + 0.05 * max(1, min(5, mapping.weight))), 2)
            _upsert_link(best, ResolvedLink(group_entity_id, "US_KR_MAP", confidence))

    return sorted(best.values(), key=lambda link: (-link.confidence, link.entity_id))


async def resolve_entities(
    session: AsyncSession,
    event: NormalizedEvent,
) -> list[ResolvedLink]:
    entity_rows = (
        await session.execute(
            select(
                EntityMaster.id,
                EntityMaster.entity_type,
                EntityMaster.market,
                EntityMaster.primary_code,
                EntityMaster.corp_code,
                EntityMaster.cik,
                EntityMaster.name_ko,
                EntityMaster.name_en,
                EntityMaster.bt2_group_id,
            ).where(EntityMaster.is_active.is_(True))
        )
    ).all()
    entities = [
        EntityCandidate(
            id=row.id,
            entity_type=row.entity_type,
            market=row.market,
            primary_code=row.primary_code,
            corp_code=row.corp_code,
            cik=row.cik,
            name_ko=row.name_ko,
            name_en=row.name_en,
            bt2_group_id=row.bt2_group_id,
        )
        for row in entity_rows
    ]
    if not entities:
        return []

    alias_rows = (
        await session.execute(select(EntityAlias.entity_id, EntityAlias.alias_text))
    ).all()
    aliases = [
        AliasCandidate(entity_id=row.entity_id, alias_text=row.alias_text) for row in alias_rows
    ]

    map_rows = (
        await session.execute(
            select(UsKrGroupMap.us_entity_id, UsKrGroupMap.kr_bt2_group_id, UsKrGroupMap.weight)
        )
    ).all()
    us_kr_maps = [
        UsKrMapCandidate(
            us_entity_id=row.us_entity_id,
            kr_bt2_group_id=row.kr_bt2_group_id,
            weight=row.weight,
        )
        for row in map_rows
    ]

    return match_entities_in_memory(event, entities, aliases, us_kr_maps)
