import io
import json
import logging
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from core.batch.sec_edgar import CORE_US_WATCHLIST, SecWatchlistEntry
from core.shared.config import get_settings
from core.shared.models import EntityAlias, EntityMaster, UsKrGroupMap

logger = logging.getLogger(__name__)

DART_CORP_CODE_URL = "https://opendart.fss.or.kr/api/corpCode.xml"
REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_GROUPS_SEED = REPO_ROOT / "seeds" / "sample_groups.json"
DEFAULT_US_KR_MAP_SEED = REPO_ROOT / "seeds" / "us_kr_group_map.json"


def parse_dart_corp_code_zip(zip_bytes: bytes) -> dict[str, tuple[str, str]]:
    """Stream-parse OpenDART corpCode.xml ZIP keeping listed stocks only.

    Returns mapping: {stock_code(6-digit): (corp_code(8-digit), corp_name)}.
    """
    result: dict[str, tuple[str, str]] = {}
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        xml_names = [name for name in zf.namelist() if name.lower().endswith(".xml")]
        if not xml_names:
            raise ValueError("No XML entry found in OpenDART corpCode ZIP")

        with zf.open(xml_names[0]) as xml_stream:
            for _event, elem in ET.iterparse(xml_stream, events=("end",)):
                if elem.tag != "list":
                    continue
                stock_code = (elem.findtext("stock_code") or "").strip()
                corp_code = (elem.findtext("corp_code") or "").strip()
                corp_name = (elem.findtext("corp_name") or "").strip()
                elem.clear()

                # Keep listed 6-char KRX codes only (includes alphanumeric SPAC/new codes).
                if (
                    len(stock_code) == 6
                    and stock_code.isascii()
                    and stock_code.isalnum()
                    and len(corp_code) == 8
                ):
                    result[stock_code.upper()] = (corp_code, corp_name)
    return result


def resolve_taxonomy_groups_path(override_path: str | None = None) -> Path:
    configured = override_path or get_settings().taxonomy_groups_path
    if configured:
        candidate = Path(configured)
        if candidate.is_file():
            return candidate
    return DEFAULT_GROUPS_SEED


def _normalize_bt2_catalog(catalog: dict[str, Any]) -> list[dict[str, Any]]:
    group_names: dict[str, str] = {
        str(gid).strip(): str(gname).strip()
        for gid, gname in (catalog.get("group_names") or {}).items()
        if str(gid).strip()
    }
    raw_groups: dict[str, Any] = catalog.get("groups") or {}
    stock_aliases: dict[str, Any] = catalog.get("stock_aliases") or {}

    grouped_stocks: dict[str, list[dict[str, Any]]] = {}
    for code_raw, rec in raw_groups.items():
        if not isinstance(rec, dict):
            continue
        code = str(code_raw).strip().upper()
        if not (len(code) == 6 and code.isascii() and code.isalnum()):
            continue
        primary_gid = str(rec.get("group") or "").strip()
        if not primary_gid:
            memberships = rec.get("memberships") or []
            primary_gid = str(memberships[0]).strip() if memberships else ""
        if not primary_gid:
            continue
        name = str(rec.get("stock_name_snapshot") or rec.get("name") or code).strip()
        raw_aliases = stock_aliases.get(code) or rec.get("aliases") or []
        aliases: list[str] = []
        for alias_item in raw_aliases:
            cleaned = str(alias_item).strip()
            if cleaned and cleaned != name and cleaned not in aliases:
                aliases.append(cleaned)
        grouped_stocks.setdefault(primary_gid, []).append(
            {
                "code": code,
                "name": name,
                "aliases": aliases,
            }
        )

    order_keys = [
        str(gid).strip()
        for gid in (catalog.get("group_order") or [])
        if str(gid).strip() in grouped_stocks
    ]
    seen_gids = set(order_keys)
    for gid in sorted(grouped_stocks.keys()):
        if gid not in seen_gids:
            order_keys.append(gid)

    out: list[dict[str, Any]] = []
    for gid in order_keys:
        stocks = sorted(grouped_stocks[gid], key=lambda item: item["code"])
        out.append(
            {
                "group_id": gid,
                "group_name": group_names.get(gid, gid),
                "stocks": stocks,
            }
        )
    return out


def load_taxonomy_groups(path: Path) -> list[dict[str, Any]]:
    """Load taxonomy groups from flat seed JSON, bt2 state manifest, or bt2 catalog JSON."""
    data = json.loads(path.read_text(encoding="utf-8"))

    # 1. Flat stock-market-msa format: {"groups": [{"group_id", "group_name", "stocks": [...]}]}
    if isinstance(data.get("groups"), list):
        return data["groups"]

    # 2. bt2 state manifest format: resolve active_release_id -> stock_group_versions/<file>
    if (
        data.get("contract") == "bt2.research.stock-group-state.v1"
        and data.get("active_release_id")
        and isinstance(data.get("releases"), dict)
    ):
        release_id = str(data["active_release_id"])
        release_info = data["releases"].get(release_id)
        if not isinstance(release_info, dict) or not release_info.get("file"):
            raise ValueError(f"Active release {release_id!r} missing file entry in {path}")
        release_path = path.parent / "stock_group_versions" / str(release_info["file"])
        if not release_path.is_file():
            raise FileNotFoundError(f"bt2 release file not found: {release_path}")
        release_data = json.loads(release_path.read_text(encoding="utf-8"))
        catalog = release_data.get("catalog")
        if not isinstance(catalog, dict):
            raise ValueError(f"Invalid bt2 release catalog in {release_path}")
        return _normalize_bt2_catalog(catalog)

    # 3. Direct bt2 catalog/release format
    if isinstance(data.get("catalog"), dict):
        return _normalize_bt2_catalog(data["catalog"])
    if isinstance(data.get("group_names"), dict) and isinstance(data.get("groups"), dict):
        return _normalize_bt2_catalog(data)

    raise ValueError(f"Unsupported taxonomy JSON format in {path}")


async def deactivate_missing_kr_stocks(
    session: AsyncSession,
    *,
    active_stock_codes: set[str],
    existing_active_codes: set[str],
    min_source_count: int = 100,
    min_coverage_ratio: float = 0.8,
) -> int:
    """Safely deactivate KR stocks absent from a complete corpCode.xml snapshot.

    Guards against accidental mass deactivation on empty or partial remote responses.
    """
    if len(active_stock_codes) < min_source_count:
        logger.warning(
            "Skipping KR delisting deactivation: source count below safety threshold",
            extra={
                "source_count": len(active_stock_codes),
                "min_source_count": min_source_count,
            },
        )
        return 0

    if existing_active_codes:
        overlap = len(active_stock_codes & existing_active_codes)
        ratio = overlap / len(existing_active_codes)
        if ratio < min_coverage_ratio:
            logger.warning(
                "Skipping KR delisting deactivation: overlap ratio below safety threshold",
                extra={
                    "overlap": overlap,
                    "existing_active": len(existing_active_codes),
                    "coverage_ratio": round(ratio, 4),
                    "min_coverage_ratio": min_coverage_ratio,
                },
            )
            return 0

    missing = existing_active_codes - active_stock_codes
    if not missing:
        return 0

    now = datetime.now(tz=UTC)
    stmt = (
        update(EntityMaster)
        .where(
            EntityMaster.market == "KR",
            EntityMaster.entity_type == "STOCK",
            EntityMaster.is_active.is_(True),
            EntityMaster.primary_code.in_(missing),
        )
        .values(is_active=False, updated_at=now)
    )
    result = await session.execute(stmt)
    return int(result.rowcount or 0)


async def _upsert_entity(
    session: AsyncSession,
    *,
    entity_type: str,
    market: str,
    primary_code: str,
    name_ko: str | None = None,
    name_en: str | None = None,
    corp_code: str | None = None,
    cik: str | None = None,
    cusip: str | None = None,
    bt2_group_id: str | None = None,
    bt2_group_name: str | None = None,
    preserve_existing_group: bool = False,
) -> int:
    now = datetime.now(tz=UTC)
    insert_stmt = pg_insert(EntityMaster).values(
        entity_type=entity_type,
        market=market,
        primary_code=primary_code,
        name_ko=name_ko,
        name_en=name_en,
        corp_code=corp_code,
        cik=cik,
        cusip=cusip,
        bt2_group_id=bt2_group_id,
        bt2_group_name=bt2_group_name,
        is_active=True,
        updated_at=now,
    )
    update_set: dict = {
        "entity_type": entity_type,
        "is_active": True,
        "updated_at": now,
    }
    if name_ko is not None:
        update_set["name_ko"] = name_ko
    if name_en is not None:
        update_set["name_en"] = name_en
    if corp_code is not None:
        update_set["corp_code"] = corp_code
    if cik is not None:
        update_set["cik"] = cik
    if cusip is not None:
        update_set["cusip"] = cusip
    if not preserve_existing_group:
        if bt2_group_id is not None:
            update_set["bt2_group_id"] = bt2_group_id
        if bt2_group_name is not None:
            update_set["bt2_group_name"] = bt2_group_name

    stmt = insert_stmt.on_conflict_do_update(
        index_elements=["market", "primary_code"],
        set_=update_set,
    ).returning(EntityMaster.id)
    return int((await session.execute(stmt)).scalar_one())


async def sync_master_job(
    session: AsyncSession,
    trade_date: date,
    *,
    groups_path: Path | None = None,
    us_kr_map_path: Path | None = None,
    us_watchlist: Sequence[SecWatchlistEntry] = CORE_US_WATCHLIST,
    corp_code_map: dict[str, tuple[str, str]] | None = None,
    fetch_remote_corp_codes: bool = True,
    deactivate_delisted: bool = True,
    min_delist_source_count: int = 100,
    min_delist_coverage_ratio: float = 0.8,
) -> int:
    """Idempotently sync KR groups, all US watchlist tickers, US->KR map, and DART corp codes.

    Entity loading is strictly decoupled from theme/group relationship mapping so
    unmapped US tickers (e.g. MSFT, AMD) and unlisted-group KR stocks still resolve.
    """
    del trade_date
    selected_groups_path = groups_path or resolve_taxonomy_groups_path()
    selected_map_path = us_kr_map_path or DEFAULT_US_KR_MAP_SEED

    groups_list = load_taxonomy_groups(selected_groups_path)
    us_kr_data = json.loads(selected_map_path.read_text(encoding="utf-8"))

    # Snapshot existing active KR stock codes BEFORE upserts for safe delisting detection.
    existing_active_kr_codes: set[str] = set()
    if deactivate_delisted:
        existing_active_kr_codes = set(
            (
                await session.scalars(
                    select(EntityMaster.primary_code).where(
                        EntityMaster.market == "KR",
                        EntityMaster.entity_type == "STOCK",
                        EntityMaster.is_active.is_(True),
                    )
                )
            ).all()
        )

    rows_touched = 0

    # 1. KR groups and grouped stocks + aliases
    for group in groups_list:
        group_id = str(group["group_id"]).strip()
        group_name = str(group.get("group_name") or group_id).strip()
        await _upsert_entity(
            session,
            entity_type="GROUP",
            market="KR",
            primary_code=group_id,
            name_ko=group_name,
            bt2_group_id=group_id,
            bt2_group_name=group_name,
        )
        rows_touched += 1

        for stock in group.get("stocks", []):
            code = str(stock["code"]).strip()
            name = str(stock.get("name") or code).strip()
            entity_id = await _upsert_entity(
                session,
                entity_type="STOCK",
                market="KR",
                primary_code=code,
                name_ko=name,
                bt2_group_id=group_id,
                bt2_group_name=group_name,
            )
            rows_touched += 1

            alias_entries = [(name, "NAME")]
            for alias_text in stock.get("aliases", []):
                cleaned = str(alias_text).strip()
                if cleaned and cleaned != name:
                    alias_entries.append((cleaned, "NAME"))

            alias_rows = [
                {"entity_id": entity_id, "alias_text": text_val, "alias_type": alias_type}
                for text_val, alias_type in dict.fromkeys(alias_entries)
            ]
            if alias_rows:
                stmt = (
                    pg_insert(EntityAlias)
                    .values(alias_rows)
                    .on_conflict_do_nothing(index_elements=["entity_id", "alias_text"])
                )
                await session.execute(stmt)

    # 2. Load ALL US watchlist tickers independently of theme mappings
    us_entity_ids: dict[str, int] = {}
    for entry in us_watchlist:
        ticker = entry.ticker.strip().upper()
        cik = entry.cik.strip().zfill(10)
        name_en = entry.name.strip()
        us_entity_id = await _upsert_entity(
            session,
            entity_type="STOCK",
            market="US",
            primary_code=ticker,
            name_en=name_en,
            cik=cik,
            cusip=entry.cusip.strip().upper() if entry.cusip else None,
        )
        us_entity_ids[ticker] = us_entity_id
        rows_touched += 1

        alias_rows = [
            {"entity_id": us_entity_id, "alias_text": ticker, "alias_type": "TICKER"},
        ]
        if name_en and name_en.upper() != ticker:
            alias_rows.append(
                {"entity_id": us_entity_id, "alias_text": name_en, "alias_type": "NAME"}
            )
        await session.execute(
            pg_insert(EntityAlias)
            .values(alias_rows)
            .on_conflict_do_nothing(index_elements=["entity_id", "alias_text"])
        )

    # 3. Link US -> KR theme relationships without overwriting watchlist identifiers
    now = datetime.now(tz=UTC)
    for mapping in us_kr_data.get("mappings", []):
        ticker = str(mapping["ticker"]).strip().upper()
        kr_group_id = str(mapping["kr_bt2_group_id"]).strip()
        weight = int(mapping.get("weight", 1))
        relation_note = str(mapping.get("relation_note") or "").strip() or None

        us_entity_id = us_entity_ids.get(ticker)
        if us_entity_id is None:
            existing_id = await session.scalar(
                select(EntityMaster.id).where(
                    EntityMaster.market == "US",
                    EntityMaster.primary_code == ticker,
                )
            )
            if existing_id is not None:
                us_entity_id = int(existing_id)
            else:
                cik = str(mapping.get("cik") or "").strip().zfill(10) or None
                name_en = str(mapping.get("name_en") or ticker).strip()
                us_entity_id = await _upsert_entity(
                    session,
                    entity_type="STOCK",
                    market="US",
                    primary_code=ticker,
                    name_en=name_en,
                    cik=cik,
                )
            us_entity_ids[ticker] = us_entity_id

        map_stmt = (
            pg_insert(UsKrGroupMap)
            .values(
                us_entity_id=us_entity_id,
                kr_bt2_group_id=kr_group_id,
                relation_note=relation_note,
                weight=weight,
                updated_at=now,
            )
            .on_conflict_do_update(
                index_elements=["us_entity_id", "kr_bt2_group_id"],
                set_={
                    "relation_note": relation_note,
                    "weight": weight,
                    "updated_at": now,
                },
            )
        )
        await session.execute(map_stmt)
        rows_touched += 1

    # 4. Upsert ALL listed KR stocks from OpenDART corpCode.xml (preserving existing groups)
    effective_corp_map = corp_code_map
    api_key = get_settings().opendart_api_key
    if effective_corp_map is None and fetch_remote_corp_codes and api_key:
        try:
            async with httpx.AsyncClient(timeout=20.0) as client:
                resp = await client.get(DART_CORP_CODE_URL, params={"crtfc_key": api_key})
                resp.raise_for_status()
                effective_corp_map = parse_dart_corp_code_zip(resp.content)
        except Exception as exc:
            logger.warning(
                "OpenDART corpCode.xml download skipped due to error",
                extra={"error": type(exc).__name__},
            )

    if effective_corp_map:
        for stock_code, (corp_code, corp_name) in effective_corp_map.items():
            cleaned_code = stock_code.strip()
            cleaned_corp = corp_code.strip()
            cleaned_name = corp_name.strip() or None
            entity_id = await _upsert_entity(
                session,
                entity_type="STOCK",
                market="KR",
                primary_code=cleaned_code,
                name_ko=cleaned_name,
                corp_code=cleaned_corp,
                preserve_existing_group=True,
            )
            if cleaned_name:
                await session.execute(
                    pg_insert(EntityAlias)
                    .values(
                        entity_id=entity_id,
                        alias_text=cleaned_name,
                        alias_type="NAME",
                    )
                    .on_conflict_do_nothing(index_elements=["entity_id", "alias_text"])
                )
            rows_touched += 1

    delisted_deactivated = 0
    if effective_corp_map and deactivate_delisted:
        active_codes = {code.strip() for code in effective_corp_map}
        delisted_deactivated = await deactivate_missing_kr_stocks(
            session,
            active_stock_codes=active_codes,
            existing_active_codes=existing_active_kr_codes,
            min_source_count=min_delist_source_count,
            min_coverage_ratio=min_delist_coverage_ratio,
        )

    logger.info(
        "sync_master complete",
        extra={
            "groups_source": str(selected_groups_path),
            "us_watchlist_loaded": len(us_watchlist),
            "rows_touched": rows_touched,
            "corp_codes_loaded": len(effective_corp_map) if effective_corp_map else 0,
            "delisted_deactivated": delisted_deactivated,
        },
    )
    return rows_touched
