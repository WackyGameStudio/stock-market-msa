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


@dataclass(slots=True)
class EntityLookupSnapshot:
    """Batch-scoped preloaded entity master snapshot with compiled ASCII word patterns."""

    entities: tuple[EntityCandidate, ...]
    aliases: tuple[AliasCandidate, ...]
    us_kr_maps: tuple[UsKrMapCandidate, ...]
    entity_by_id: dict[int, EntityCandidate]
    group_entity_by_id: dict[str, int]
    by_corp_code: dict[str, EntityCandidate]
    by_kr_code: dict[str, EntityCandidate]
    by_us_ticker: dict[str, EntityCandidate]
    by_cik: dict[str, EntityCandidate]
    compiled_ascii: dict[str, re.Pattern[str]]

    def contains_term(self, text_lower: str, term: str) -> bool:
        needle = term.strip().lower()
        if len(needle) < 2:
            return False
        pattern = self.compiled_ascii.get(needle)
        if pattern is not None:
            return pattern.search(text_lower) is not None
        if _ASCII_WORD_RE.match(needle):
            pattern = re.compile(rf"(?<![A-Za-z0-9]){re.escape(needle)}(?![A-Za-z0-9])")
            self.compiled_ascii[needle] = pattern
            return pattern.search(text_lower) is not None
        return needle in text_lower


def build_entity_snapshot(
    entities: Sequence[EntityCandidate],
    aliases: Sequence[AliasCandidate],
    us_kr_maps: Sequence[UsKrMapCandidate] = (),
) -> EntityLookupSnapshot:
    entity_by_id: dict[int, EntityCandidate] = {}
    group_entity_by_id: dict[str, int] = {}
    by_corp_code: dict[str, EntityCandidate] = {}
    by_kr_code: dict[str, EntityCandidate] = {}
    by_us_ticker: dict[str, EntityCandidate] = {}
    by_cik: dict[str, EntityCandidate] = {}
    compiled_ascii: dict[str, re.Pattern[str]] = {}

    def _precompile(term: str | None) -> None:
        if not term:
            return
        needle = term.strip().lower()
        if len(needle) >= 2 and needle not in compiled_ascii and _ASCII_WORD_RE.match(needle):
            compiled_ascii[needle] = re.compile(
                rf"(?<![A-Za-z0-9]){re.escape(needle)}(?![A-Za-z0-9])"
            )

    for entity in entities:
        entity_by_id[entity.id] = entity
        if entity.entity_type == "GROUP":
            group_entity_by_id[entity.primary_code] = entity.id
            continue
        if entity.corp_code:
            by_corp_code[entity.corp_code.strip()] = entity
        if entity.market == "KR":
            by_kr_code[entity.primary_code] = entity
        elif entity.market == "US":
            by_us_ticker[entity.primary_code.upper()] = entity
        if entity.cik:
            by_cik[entity.cik.strip()] = entity
        _precompile(entity.name_ko)
        _precompile(entity.name_en)

    for alias in aliases:
        _precompile(alias.alias_text)

    return EntityLookupSnapshot(
        entities=tuple(entities),
        aliases=tuple(aliases),
        us_kr_maps=tuple(us_kr_maps),
        entity_by_id=entity_by_id,
        group_entity_by_id=group_entity_by_id,
        by_corp_code=by_corp_code,
        by_kr_code=by_kr_code,
        by_us_ticker=by_us_ticker,
        by_cik=by_cik,
        compiled_ascii=compiled_ascii,
    )


def _upsert_link(best: dict[int, ResolvedLink], link: ResolvedLink) -> None:
    current = best.get(link.entity_id)
    if current is None or link.confidence > current.confidence:
        best[link.entity_id] = link


def match_entities_with_snapshot(
    event: NormalizedEvent,
    snapshot: EntityLookupSnapshot,
) -> list[ResolvedLink]:
    if not snapshot.entities:
        return []

    best: dict[int, ResolvedLink] = {}
    haystack = " ".join(
        part
        for part in (event.title, event.summary_snippet or "", " ".join(event.entity_hints))
        if part
    ).lower()

    event_corp_code = (event.corp_code or "").strip()
    event_stock_code = (event.stock_code or "").strip()
    event_ticker = (event.ticker or "").strip().upper()
    event_cik = (event.cik or "").strip()

    if event_corp_code and event_corp_code in snapshot.by_corp_code:
        _upsert_link(
            best, ResolvedLink(snapshot.by_corp_code[event_corp_code].id, "CORP_CODE", 1.0)
        )
    if event_stock_code and event_stock_code in snapshot.by_kr_code:
        _upsert_link(
            best, ResolvedLink(snapshot.by_kr_code[event_stock_code].id, "EXACT_CODE", 1.0)
        )
    if event_ticker and event_ticker in snapshot.by_us_ticker:
        _upsert_link(best, ResolvedLink(snapshot.by_us_ticker[event_ticker].id, "EXACT_CODE", 1.0))
    if event_cik and event_cik in snapshot.by_cik:
        _upsert_link(best, ResolvedLink(snapshot.by_cik[event_cik].id, "CIK", 1.0))

    for entity in snapshot.entities:
        if entity.entity_type == "GROUP":
            continue
        if (
            entity.market == "KR"
            and len(entity.primary_code) == 6
            and entity.primary_code in haystack
        ):
            _upsert_link(best, ResolvedLink(entity.id, "EXACT_CODE", 0.98))
        if entity.name_ko and snapshot.contains_term(haystack, entity.name_ko):
            _upsert_link(best, ResolvedLink(entity.id, "EXACT_NAME", 0.95))
        if entity.name_en and snapshot.contains_term(haystack, entity.name_en):
            _upsert_link(best, ResolvedLink(entity.id, "EXACT_NAME", 0.95))

    for alias in snapshot.aliases:
        if alias.entity_id not in snapshot.entity_by_id:
            continue
        if snapshot.contains_term(haystack, alias.alias_text):
            _upsert_link(best, ResolvedLink(alias.entity_id, "ALIAS", 0.85))

    matched_ids = list(best.keys())
    for entity_id in matched_ids:
        entity = snapshot.entity_by_id.get(entity_id)
        if entity and entity.bt2_group_id and entity.bt2_group_id in snapshot.group_entity_by_id:
            group_entity_id = snapshot.group_entity_by_id[entity.bt2_group_id]
            _upsert_link(best, ResolvedLink(group_entity_id, "GROUP_MAP", 0.80))

    matched_set = set(matched_ids)
    for mapping in snapshot.us_kr_maps:
        if (
            mapping.us_entity_id in matched_set
            and mapping.kr_bt2_group_id in snapshot.group_entity_by_id
        ):
            group_entity_id = snapshot.group_entity_by_id[mapping.kr_bt2_group_id]
            confidence = round(min(0.95, 0.70 + 0.05 * max(1, min(5, mapping.weight))), 2)
            _upsert_link(best, ResolvedLink(group_entity_id, "US_KR_MAP", confidence))

    return sorted(best.values(), key=lambda link: (-link.confidence, link.entity_id))


def match_entities_in_memory(
    event: NormalizedEvent,
    entities: Sequence[EntityCandidate],
    aliases: Sequence[AliasCandidate],
    us_kr_maps: Sequence[UsKrMapCandidate] = (),
) -> list[ResolvedLink]:
    """Match an event against entity master rows and aliases deterministically."""
    snapshot = build_entity_snapshot(entities, aliases, us_kr_maps)
    return match_entities_with_snapshot(event, snapshot)


async def load_entity_snapshot(session: AsyncSession) -> EntityLookupSnapshot:
    """Load active entities, aliases, and US->KR theme mappings once per batch."""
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
        return build_entity_snapshot((), (), ())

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
    return build_entity_snapshot(entities, aliases, us_kr_maps)


async def resolve_entities(
    session: AsyncSession,
    event: NormalizedEvent,
    *,
    snapshot: EntityLookupSnapshot | None = None,
) -> list[ResolvedLink]:
    effective_snapshot = snapshot if snapshot is not None else await load_entity_snapshot(session)
    return match_entities_with_snapshot(event, effective_snapshot)
