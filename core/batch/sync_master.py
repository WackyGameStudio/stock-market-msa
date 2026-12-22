import io
import json
import logging
import xml.etree.ElementTree as ET
import zipfile
from datetime import UTC, date, datetime
from pathlib import Path

import httpx
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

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

                # Filter out ~100k unlisted entities; keep listed 6-digit KRX codes only.
                if len(stock_code) == 6 and stock_code.isdigit() and len(corp_code) == 8:
                    result[stock_code] = (corp_code, corp_name)
    return result


def resolve_taxonomy_groups_path(override_path: str | None = None) -> Path:
    configured = override_path or get_settings().taxonomy_groups_path
    if configured:
        candidate = Path(configured)
        if candidate.is_file():
            return candidate
    return DEFAULT_GROUPS_SEED


async def _upsert_entity(
    session: AsyncSession,
    *,
    entity_type: str,
    market: str,
    primary_code: str,
    name_ko: str | None = None,
    name_en: str | None = None,
    cik: str | None = None,
    bt2_group_id: str | None = None,
    bt2_group_name: str | None = None,
) -> int:
    now = datetime.now(tz=UTC)
    stmt = (
        pg_insert(EntityMaster)
        .values(
            entity_type=entity_type,
            market=market,
            primary_code=primary_code,
            name_ko=name_ko,
            name_en=name_en,
            cik=cik,
            bt2_group_id=bt2_group_id,
            bt2_group_name=bt2_group_name,
            is_active=True,
            updated_at=now,
        )
        .on_conflict_do_update(
            index_elements=["market", "primary_code"],
            set_={
                "entity_type": entity_type,
                "name_ko": name_ko,
                "name_en": name_en,
                "cik": cik,
                "bt2_group_id": bt2_group_id,
                "bt2_group_name": bt2_group_name,
                "is_active": True,
                "updated_at": now,
            },
        )
        .returning(EntityMaster.id)
    )
    return int((await session.execute(stmt)).scalar_one())


async def sync_master_job(
    session: AsyncSession,
    trade_date: date,
    *,
    groups_path: Path | None = None,
    us_kr_map_path: Path | None = None,
    corp_code_map: dict[str, tuple[str, str]] | None = None,
    fetch_remote_corp_codes: bool = True,
) -> int:
    """Idempotently sync groups, KR stocks/aliases, US tickers, US->KR map, and DART corp codes."""
    del trade_date
    selected_groups_path = groups_path or resolve_taxonomy_groups_path()
    selected_map_path = us_kr_map_path or DEFAULT_US_KR_MAP_SEED

    groups_data = json.loads(selected_groups_path.read_text(encoding="utf-8"))
    us_kr_data = json.loads(selected_map_path.read_text(encoding="utf-8"))

    rows_touched = 0
    for group in groups_data.get("groups", []):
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

    # Sync US entities and US->KR group mappings
    now = datetime.now(tz=UTC)
    for mapping in us_kr_data.get("mappings", []):
        ticker = str(mapping["ticker"]).strip().upper()
        cik = str(mapping.get("cik") or "").strip().zfill(10) or None
        name_en = str(mapping.get("name_en") or ticker).strip()
        kr_group_id = str(mapping["kr_bt2_group_id"]).strip()
        weight = int(mapping.get("weight", 1))
        relation_note = str(mapping.get("relation_note") or "").strip() or None

        us_entity_id = await _upsert_entity(
            session,
            entity_type="STOCK",
            market="US",
            primary_code=ticker,
            name_en=name_en,
            cik=cik,
        )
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

    # Optionally update DART corp_code for listed KR stocks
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
        kr_stocks = (
            await session.execute(
                select(EntityMaster.id, EntityMaster.primary_code).where(
                    EntityMaster.market == "KR",
                    EntityMaster.entity_type == "STOCK",
                )
            )
        ).all()
        for entity_id, stock_code in kr_stocks:
            match = effective_corp_map.get(stock_code)
            if match is None:
                continue
            corp_code, _corp_name = match
            await session.execute(
                update(EntityMaster)
                .where(EntityMaster.id == entity_id)
                .values(corp_code=corp_code, updated_at=now)
            )
            rows_touched += 1

    logger.info(
        "sync_master complete",
        extra={
            "groups_source": str(selected_groups_path),
            "rows_touched": rows_touched,
            "corp_codes_loaded": len(effective_corp_map) if effective_corp_map else 0,
        },
    )
    return rows_touched
