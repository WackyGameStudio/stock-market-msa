import asyncio
import logging
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any
from uuid import uuid4

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from core.batch.source_status import (
    BatchJobResult,
    CollectionMetrics,
    SourceCollectionError,
    record_source_poll_status,
)
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.shared.config import get_settings

logger = logging.getLogger(__name__)

SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
SEC_FILING_INDEX_URL = "https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/index.json"
SEC_FILING_FILE_URL = "https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/{filename}"
TARGET_13F_FORMS = frozenset({"13F-HR", "13F-HR/A"})
_AMEND_TYPE_RE = re.compile(r"<amendmentType>\s*([^<]+?)\s*</amendmentType>", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class InstitutionWatchEntry:
    cik: str
    name: str


CORE_13F_INSTITUTIONS: tuple[InstitutionWatchEntry, ...] = (
    InstitutionWatchEntry("0001067983", "Berkshire Hathaway Inc"),
    InstitutionWatchEntry("0001649339", "Scion Asset Management LLC"),
    InstitutionWatchEntry("0001350694", "Bridgewater Associates LP"),
)


def parse_13f_amendment_type_from_primary_xml(xml_text: str) -> str:
    """Extract SEC 13F-HR/A amendmentType (RESTATEMENT | NEW_HOLDINGS | UNRESOLVED)."""
    match = _AMEND_TYPE_RE.search(xml_text)
    if not match:
        return "UNRESOLVED"
    raw = match.group(1).strip().upper()
    if "RESTATE" in raw:
        return "RESTATEMENT"
    if "NEW" in raw:
        return "NEW_HOLDINGS"
    return "UNRESOLVED"


async def fetch_13f_filing_xmls(
    client: httpx.AsyncClient,
    *,
    headers: dict[str, str],
    cik: str,
    accession_number: str,
    request_spacing_seconds: float = 0.12,
) -> dict[str, str]:
    """Fetch primary_doc.xml (amendmentType) and informationTable XML via SEC index.json."""
    cik_num = str(int(cik)) if cik.isdigit() else cik.lstrip("0") or cik
    acc_nodash = accession_number.replace("-", "")
    index_url = SEC_FILING_INDEX_URL.format(cik_num=cik_num, acc_nodash=acc_nodash)
    idx_resp = await client.get(index_url, headers=headers, timeout=15.0)
    idx_resp.raise_for_status()
    items = ((idx_resp.json().get("directory") or {}).get("item")) or []

    primary_name: str | None = None
    info_name: str | None = None
    for entry in items:
        name = str(entry.get("name") or "").strip()
        low = name.lower()
        if not low.endswith(".xml"):
            continue
        if low == "primary_doc.xml":
            primary_name = name
        elif "infotable" in low or "information" in low or info_name is None and "index" not in low:
            info_name = name

    out: dict[str, str] = {}
    if primary_name:
        if request_spacing_seconds > 0:
            await asyncio.sleep(request_spacing_seconds)
        p_url = SEC_FILING_FILE_URL.format(
            cik_num=cik_num, acc_nodash=acc_nodash, filename=primary_name
        )
        p_resp = await client.get(p_url, headers=headers, timeout=15.0)
        p_resp.raise_for_status()
        out["primary_doc_xml"] = p_resp.text

    if info_name:
        if request_spacing_seconds > 0:
            await asyncio.sleep(request_spacing_seconds)
        i_url = SEC_FILING_FILE_URL.format(
            cik_num=cik_num, acc_nodash=acc_nodash, filename=info_name
        )
        i_resp = await client.get(i_url, headers=headers, timeout=20.0)
        i_resp.raise_for_status()
        out["info_table_xml"] = i_resp.text
        out["xml_url"] = i_url
    return out


def parse_13f_submissions_json(
    data: dict[str, Any],
    *,
    institution_cik: str,
    institution_name: str,
    trade_date: date,
    lookback_days: int = 120,
) -> list[RawQueueRecord]:
    recent = (data.get("filings") or {}).get("recent") or {}
    forms = recent.get("form") or []
    accession_numbers = recent.get("accessionNumber") or []
    filing_dates = recent.get("filingDate") or []
    report_dates = recent.get("reportDate") or []
    primary_docs = recent.get("primaryDocument") or []

    window_start = trade_date - timedelta(days=lookback_days)
    records: list[RawQueueRecord] = []
    norm_cik = institution_cik.zfill(10)

    for idx, raw_form in enumerate(forms):
        form = str(raw_form or "").strip().upper()
        if form not in TARGET_13F_FORMS:
            continue
        raw_date = str(filing_dates[idx] if idx < len(filing_dates) else "").strip()
        if len(raw_date) < 10:
            continue
        try:
            filed = date.fromisoformat(raw_date[:10])
        except ValueError:
            continue
        if not (window_start <= filed <= trade_date):
            continue

        accession = str(accession_numbers[idx] if idx < len(accession_numbers) else "").strip()
        if not accession:
            continue
        report_date = str(report_dates[idx] if idx < len(report_dates) else "").strip()[:10]
        primary_doc = str(primary_docs[idx] if idx < len(primary_docs) else "").strip()

        records.append(
            RawQueueRecord(
                source="sec_13f",
                source_event_id=accession,
                payload_json={
                    "accession_number": accession,
                    "form": form,
                    "amendment_type": "UNRESOLVED" if form.endswith("/A") else "ORIGINAL",
                    "institution_cik": norm_cik,
                    "institution_name": str(data.get("name") or institution_name).strip(),
                    "filing_date": raw_date[:10],
                    "period_of_report": report_date or raw_date[:10],
                    "primary_document": primary_doc,
                },
                trace_id=uuid4(),
            )
        )
    return records


async def sec_13f_job(
    session: AsyncSession,
    trade_date: date,
    *,
    client: httpx.AsyncClient | None = None,
    institutions: Sequence[InstitutionWatchEntry] = CORE_13F_INSTITUTIONS,
    lookback_days: int = 120,
    request_spacing_seconds: float = 0.12,
    fetch_info_table_xml: bool | None = None,
) -> BatchJobResult:
    settings = get_settings()
    do_fetch_xml = (
        settings.sec_fetch_13f_xml if fetch_info_table_xml is None else fetch_info_table_xml
    )
    headers = {
        "User-Agent": settings.sec_edgar_user_agent or "stock-market-msa contact@example.com"
    }
    collected: list[RawQueueRecord] = []
    succeeded = 0
    failed = 0
    last_error: str | None = None

    async def _fetch_all(http_client: httpx.AsyncClient) -> None:
        nonlocal succeeded, failed, last_error
        for idx, inst in enumerate(institutions):
            url = SEC_SUBMISSIONS_URL.format(cik=inst.cik.zfill(10))
            try:
                resp = await http_client.get(url, headers=headers, timeout=15.0)
                resp.raise_for_status()
                parsed_records = parse_13f_submissions_json(
                    resp.json(),
                    institution_cik=inst.cik,
                    institution_name=inst.name,
                    trade_date=trade_date,
                    lookback_days=lookback_days,
                )
                if do_fetch_xml:
                    for rec in parsed_records:
                        try:
                            if request_spacing_seconds > 0:
                                await asyncio.sleep(request_spacing_seconds)
                            xml_bundle = await fetch_13f_filing_xmls(
                                http_client,
                                headers=headers,
                                cik=inst.cik,
                                accession_number=rec.source_event_id,
                                request_spacing_seconds=request_spacing_seconds,
                            )
                            if "info_table_xml" in xml_bundle:
                                rec.payload_json["info_table_xml"] = xml_bundle["info_table_xml"]
                                rec.payload_json["xml_url"] = xml_bundle["xml_url"]
                            if (
                                rec.payload_json.get("form") == "13F-HR/A"
                                and "primary_doc_xml" in xml_bundle
                            ):
                                rec.payload_json["amendment_type"] = (
                                    parse_13f_amendment_type_from_primary_xml(
                                        xml_bundle["primary_doc_xml"]
                                    )
                                )
                        except Exception as xml_exc:
                            logger.warning(
                                "SEC 13F XML fetch failed; preserving metadata",
                                extra={
                                    "accession": rec.source_event_id,
                                    "error": type(xml_exc).__name__,
                                },
                            )
                collected.extend(parsed_records)
                succeeded += 1
            except Exception as exc:
                failed += 1
                last_error = f"{inst.name}:{type(exc).__name__}: {exc}"[:500]
                logger.warning(
                    "SEC 13F submissions fetch failed; isolating",
                    extra={"cik": inst.cik, "error": type(exc).__name__},
                )
            if idx < len(institutions) - 1 and request_spacing_seconds > 0:
                await asyncio.sleep(request_spacing_seconds)

    if client is not None:
        await _fetch_all(client)
    else:
        async with httpx.AsyncClient() as owned_client:
            await _fetch_all(owned_client)

    inserted = await enqueue_raw_events(session, collected) if collected else 0
    metrics = CollectionMetrics(
        requests_total=len(institutions),
        requests_succeeded=succeeded,
        requests_failed=failed,
        source_items_returned=len(collected),
        rows_inserted=inserted,
        last_error=last_error,
    )
    await record_source_poll_status(session, "sec_13f", metrics)

    if metrics.status == "FAILED":
        await session.commit()
        raise SourceCollectionError(
            f"SEC 13F total failure: {failed}/{len(institutions)} requests failed",
            metrics=metrics,
        )

    logger.info("sec_13f batch complete", extra=metrics.to_dict())
    return BatchJobResult(rows_processed=inserted, metrics=metrics.to_dict())
