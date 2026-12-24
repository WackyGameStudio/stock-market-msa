"""SEC 13F-HR / 13F-HR/A informationTable XML parser, amendment & QoQ engine."""

from __future__ import annotations

import xml.etree.ElementTree as ET
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from core.shared.models import EntityMaster, InstitutionalHolding

DEFAULT_CUSIP_TICKER_MAP: dict[str, str] = {
    "037833100": "AAPL",
    "67066G104": "NVDA",
    "594918104": "MSFT",
    "023135106": "AMZN",
    "02079K305": "GOOGL",
    "30303M102": "META",
    "88160R101": "TSLA",
    "11135F101": "AVGO",
    "007903107": "AMD",
    "595112103": "MU",
}


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", 1)[1] if "}" in tag else tag


def _find_child(elem: ET.Element, name: str) -> ET.Element | None:
    for child in elem:
        if _local_tag(child.tag) == name:
            return child
    return None


def _child_text(elem: ET.Element | None, *path: str) -> str | None:
    node = elem
    for segment in path:
        if node is None:
            return None
        node = _find_child(node, segment)
    if node is None or node.text is None:
        return None
    stripped = node.text.strip()
    return stripped or None


def _parse_decimal(raw: str | None) -> Decimal:
    if raw is None:
        return Decimal("0")
    cleaned = raw.replace(",", "").replace("$", "").strip()
    if not cleaned:
        return Decimal("0")
    try:
        return Decimal(cleaned)
    except InvalidOperation:
        return Decimal("0")


def _parse_iso_date(raw: str | None) -> date | None:
    if not raw:
        return None
    try:
        return date.fromisoformat(raw.strip()[:10])
    except ValueError:
        return None


@dataclass(frozen=True, slots=True)
class Parsed13FHolding:
    accession_number: str
    form_type: str  # 13F-HR | 13F-HR/A
    amendment_type: str  # ORIGINAL | RESTATEMENT | NEW_HOLDINGS | UNRESOLVED
    amended_accession_number: str | None
    institution_cik: str
    institution_name: str
    row_index: int
    xml_url: str
    xml_xpath: str
    issuer_name: str
    title_of_class: str
    cusip: str
    issuer_ticker: str | None
    value_usd: Decimal
    shares_or_prn_amt: Decimal
    amt_type: str  # SH | PRN
    put_call: str | None  # PUT | CALL | None
    period_of_report: date
    filing_date: date
    public_confirmed_at: datetime | None
    available_at: datetime


@dataclass(frozen=True, slots=True)
class HoldingWithQoQ:
    holding: Parsed13FHolding
    prior_period_of_report: date | None
    prior_shares: Decimal | None
    qoq_shares_change: Decimal | None
    qoq_pct_change: Decimal | None
    comparable: bool
    hold_reason: str | None


def parse_13f_information_table_xml(
    xml_text: str,
    *,
    accession_number: str,
    form_type: str,
    amendment_type: str = "ORIGINAL",
    institution_cik: str,
    institution_name: str,
    period_of_report: date,
    filing_date: date,
    available_at: datetime,
    xml_url: str,
    cusip_to_ticker: Mapping[str, str] | None = None,
    public_confirmed_at: datetime | None = None,
    amended_accession_number: str | None = None,
    value_multiplier: Decimal = Decimal("1"),
) -> list[Parsed13FHolding]:
    """Parse SEC 13F informationTable XML (supports namespaces & 2023+ USD values)."""
    root = ET.fromstring(xml_text)
    ticker_map = cusip_to_ticker if cusip_to_ticker is not None else DEFAULT_CUSIP_TICKER_MAP
    norm_form = form_type.strip().upper()
    norm_amend = amendment_type.strip().upper()
    if norm_form == "13F-HR":
        norm_amend = "ORIGINAL"
    elif norm_amend not in ("RESTATEMENT", "NEW_HOLDINGS", "UNRESOLVED"):
        norm_amend = "UNRESOLVED"

    info_tables = [child for child in root if _local_tag(child.tag) == "infoTable"]
    rows: list[Parsed13FHolding] = []

    for idx, entry in enumerate(info_tables, start=1):
        issuer_name = _child_text(entry, "nameOfIssuer") or "UNKNOWN"
        title_of_class = _child_text(entry, "titleOfClass") or "COM"
        cusip = (_child_text(entry, "cusip") or "").upper().replace("-", "")[:9]
        if len(cusip) != 9:
            continue

        raw_value = _parse_decimal(_child_text(entry, "value"))
        value_usd = (raw_value * value_multiplier).quantize(Decimal("0.0001"))

        amt_el = _find_child(entry, "shrsOrPrnAmt")
        shares = _parse_decimal(_child_text(amt_el, "sshPrnamt")).quantize(Decimal("0.0001"))
        amt_type_raw = (_child_text(amt_el, "sshPrnamtType") or "SH").upper()
        amt_type = "PRN" if amt_type_raw == "PRN" else "SH"

        put_call_raw = _child_text(entry, "putCall")
        put_call: str | None = None
        if put_call_raw:
            pc_upper = put_call_raw.upper()
            if "PUT" in pc_upper:
                put_call = "PUT"
            elif "CALL" in pc_upper:
                put_call = "CALL"

        issuer_ticker = ticker_map.get(cusip)
        rows.append(
            Parsed13FHolding(
                accession_number=accession_number,
                form_type=norm_form,
                amendment_type=norm_amend,
                amended_accession_number=amended_accession_number,
                institution_cik=institution_cik.strip().zfill(10),
                institution_name=institution_name.strip(),
                row_index=idx,
                xml_url=xml_url,
                xml_xpath=f"/informationTable/infoTable[{idx}]",
                issuer_name=issuer_name,
                title_of_class=title_of_class,
                cusip=cusip,
                issuer_ticker=issuer_ticker,
                value_usd=value_usd,
                shares_or_prn_amt=shares,
                amt_type=amt_type,
                put_call=put_call,
                period_of_report=period_of_report,
                filing_date=filing_date,
                public_confirmed_at=public_confirmed_at,
                available_at=available_at,
            )
        )
    return rows


def reconstruct_effective_13f_holdings(
    rows: Sequence[Parsed13FHolding],
    *,
    as_of: datetime | None = None,
) -> list[Parsed13FHolding]:
    """Apply SEC 13F-HR/A semantics per (institution_cik, period_of_report).

    - RESTATEMENT replaces all prior rows for that institution & report quarter.
    - NEW_HOLDINGS adds/updates only the reported positions while keeping prior rows.
    """
    if as_of is not None:
        cutoff = as_of.replace(tzinfo=UTC) if as_of.tzinfo is None else as_of.astimezone(UTC)
        cutoff_date = cutoff.date()
        visible = [
            row for row in rows if row.available_at <= cutoff and row.filing_date <= cutoff_date
        ]
    else:
        visible = list(rows)

    # Group by (institution_cik, period_of_report) then by filing accession in chronological order.
    grouped_filings: dict[tuple[str, date], dict[str, list[Parsed13FHolding]]] = {}
    for row in visible:
        bucket = grouped_filings.setdefault((row.institution_cik, row.period_of_report), {})
        bucket.setdefault(row.accession_number, []).append(row)

    effective: list[Parsed13FHolding] = []
    for _key, filings_by_acc in grouped_filings.items():
        ordered_filings = sorted(
            filings_by_acc.values(),
            key=lambda frows: (
                0 if frows[0].amendment_type == "ORIGINAL" else 1,
                frows[0].filing_date,
                frows[0].available_at,
                frows[0].accession_number,
            ),
        )
        position_map: dict[tuple[str, str, str | None], Parsed13FHolding] = {}
        for frows in ordered_filings:
            amend_type = frows[0].amendment_type
            if amend_type == "RESTATEMENT":
                position_map.clear()
            for row in frows:
                pos_key = (row.cusip, row.amt_type, row.put_call)
                position_map[pos_key] = row
        effective.extend(position_map.values())

    effective.sort(
        key=lambda r: (
            r.period_of_report,
            r.institution_cik,
            r.cusip,
            r.put_call or "",
        ),
        reverse=True,
    )
    return effective


def compute_qoq_holding_changes(
    effective_rows: Sequence[Parsed13FHolding],
    *,
    split_adjusted: bool = True,
) -> list[HoldingWithQoQ]:
    """Compute QoQ share changes for matching (institution, cusip, amt_type, put_call)."""
    by_key: dict[tuple[str, str, str, str | None], list[Parsed13FHolding]] = {}
    for row in effective_rows:
        k = (row.institution_cik, row.cusip, row.amt_type, row.put_call)
        by_key.setdefault(k, []).append(row)

    results: list[HoldingWithQoQ] = []
    for series in by_key.values():
        ordered = sorted(series, key=lambda r: r.period_of_report)
        for idx, curr in enumerate(ordered):
            if idx == 0:
                results.append(
                    HoldingWithQoQ(
                        holding=curr,
                        prior_period_of_report=None,
                        prior_shares=None,
                        qoq_shares_change=None,
                        qoq_pct_change=None,
                        comparable=False,
                        hold_reason="PRIOR_QUARTER_MISSING",
                    )
                )
                continue

            prev = ordered[idx - 1]
            if not split_adjusted:
                results.append(
                    HoldingWithQoQ(
                        holding=curr,
                        prior_period_of_report=prev.period_of_report,
                        prior_shares=prev.shares_or_prn_amt,
                        qoq_shares_change=None,
                        qoq_pct_change=None,
                        comparable=False,
                        hold_reason="SPLIT_ADJUSTMENT_MISSING",
                    )
                )
                continue

            delta = (curr.shares_or_prn_amt - prev.shares_or_prn_amt).quantize(Decimal("0.0001"))
            if prev.shares_or_prn_amt == Decimal("0"):
                pct = None
                hold_reason = "ZERO_BASE_PCT_UNDEFINED"
            else:
                pct = ((delta / prev.shares_or_prn_amt) * Decimal("100")).quantize(Decimal("0.01"))
                hold_reason = None

            results.append(
                HoldingWithQoQ(
                    holding=curr,
                    prior_period_of_report=prev.period_of_report,
                    prior_shares=prev.shares_or_prn_amt,
                    qoq_shares_change=delta,
                    qoq_pct_change=pct,
                    comparable=True,
                    hold_reason=hold_reason,
                )
            )

    results.sort(
        key=lambda item: (
            item.holding.period_of_report,
            item.holding.value_usd,
            item.holding.institution_cik,
        ),
        reverse=True,
    )
    return results


async def persist_13f_holdings(
    session: AsyncSession,
    *,
    event_id: int,
    payload: dict[str, Any],
    available_at: datetime,
) -> int:
    """Parse and idempotently upsert 13F informationTable rows for a market_event."""
    xml_text = payload.get("info_table_xml")
    if not xml_text or not isinstance(xml_text, str):
        return 0

    accession = str(payload.get("accession_number") or "").strip()
    form_type = str(payload.get("form") or "13F-HR").strip().upper()
    amendment_type = str(payload.get("amendment_type") or "ORIGINAL").strip().upper()
    inst_cik = str(payload.get("institution_cik") or payload.get("cik") or "").strip().zfill(10)
    inst_name = str(payload.get("institution_name") or payload.get("company_name") or inst_cik)
    xml_url = str(payload.get("xml_url") or "")
    period_of_report = _parse_iso_date(str(payload.get("period_of_report") or ""))
    filing_date = _parse_iso_date(str(payload.get("filing_date") or "")) or available_at.date()
    if period_of_report is None:
        period_of_report = filing_date
    amended_acc = str(payload.get("amended_accession_number") or "").strip() or None

    raw_confirmed = payload.get("public_confirmed_at")
    public_confirmed_at: datetime | None = None
    if isinstance(raw_confirmed, str) and raw_confirmed.strip():
        try:
            dt = datetime.fromisoformat(raw_confirmed.replace("Z", "+00:00"))
            public_confirmed_at = (
                dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
            )
        except ValueError:
            public_confirmed_at = None

    # Prefer DB-backed entity_master.cusip mappings; fall back to DEFAULT_CUSIP_TICKER_MAP.
    cusip_rows = (
        await session.execute(
            select(EntityMaster.cusip, EntityMaster.primary_code, EntityMaster.id).where(
                EntityMaster.market == "US",
                EntityMaster.cusip.is_not(None),
                EntityMaster.is_active.is_(True),
            )
        )
    ).all()
    db_cusip_to_ticker: dict[str, str] = {}
    db_cusip_to_entity_id: dict[str, int] = {}
    for raw_cusip, primary_code, eid in cusip_rows:
        cleaned_cusip = str(raw_cusip).strip().upper()
        if cleaned_cusip:
            db_cusip_to_ticker[cleaned_cusip] = str(primary_code)
            db_cusip_to_entity_id[cleaned_cusip] = int(eid)

    merged_cusip_map = {**DEFAULT_CUSIP_TICKER_MAP, **db_cusip_to_ticker}

    value_multiplier = Decimal(str(payload.get("value_multiplier") or "1"))
    parsed = parse_13f_information_table_xml(
        xml_text,
        accession_number=accession,
        form_type=form_type,
        amendment_type=amendment_type,
        institution_cik=inst_cik,
        institution_name=inst_name,
        period_of_report=period_of_report,
        filing_date=filing_date,
        available_at=available_at,
        xml_url=xml_url,
        cusip_to_ticker=merged_cusip_map,
        public_confirmed_at=public_confirmed_at,
        amended_accession_number=amended_acc,
        value_multiplier=value_multiplier,
    )
    if not parsed:
        return 0

    tickers = {r.issuer_ticker for r in parsed if r.issuer_ticker}
    entity_id_by_ticker: dict[str, int] = {}
    if tickers:
        rows = (
            await session.execute(
                select(EntityMaster.primary_code, EntityMaster.id).where(
                    EntityMaster.market == "US",
                    EntityMaster.primary_code.in_(tickers),
                )
            )
        ).all()
        entity_id_by_ticker = {str(code): int(eid) for code, eid in rows}

    for h in parsed:
        entity_id = db_cusip_to_entity_id.get(h.cusip)
        if entity_id is None and h.issuer_ticker:
            entity_id = entity_id_by_ticker.get(h.issuer_ticker)
        stmt = (
            pg_insert(InstitutionalHolding)
            .values(
                event_id=event_id,
                entity_id=entity_id,
                accession_number=h.accession_number,
                form_type=h.form_type,
                amendment_type=h.amendment_type,
                amended_accession_number=h.amended_accession_number,
                institution_cik=h.institution_cik,
                institution_name=h.institution_name,
                row_index=h.row_index,
                xml_url=h.xml_url,
                xml_xpath=h.xml_xpath,
                issuer_name=h.issuer_name,
                title_of_class=h.title_of_class,
                cusip=h.cusip,
                issuer_ticker=h.issuer_ticker,
                value_usd=h.value_usd,
                shares_or_prn_amt=h.shares_or_prn_amt,
                amt_type=h.amt_type,
                put_call=h.put_call,
                period_of_report=h.period_of_report,
                filing_date=h.filing_date,
                public_confirmed_at=h.public_confirmed_at,
                available_at=h.available_at,
            )
            .on_conflict_do_update(
                index_elements=["accession_number", "row_index"],
                set_={
                    "event_id": event_id,
                    "entity_id": entity_id,
                    "amendment_type": h.amendment_type,
                    "issuer_ticker": h.issuer_ticker,
                    "value_usd": h.value_usd,
                    "shares_or_prn_amt": h.shares_or_prn_amt,
                    "amt_type": h.amt_type,
                    "put_call": h.put_call,
                    "public_confirmed_at": h.public_confirmed_at,
                },
            )
        )
        await session.execute(stmt)
    return len(parsed)


def orm_row_to_parsed_13f(row: InstitutionalHolding) -> Parsed13FHolding:
    return Parsed13FHolding(
        accession_number=row.accession_number,
        form_type=row.form_type,
        amendment_type=row.amendment_type,
        amended_accession_number=row.amended_accession_number,
        institution_cik=row.institution_cik.strip(),
        institution_name=row.institution_name,
        row_index=row.row_index,
        xml_url=row.xml_url,
        xml_xpath=row.xml_xpath,
        issuer_name=row.issuer_name,
        title_of_class=row.title_of_class,
        cusip=row.cusip.strip(),
        issuer_ticker=row.issuer_ticker,
        value_usd=row.value_usd,
        shares_or_prn_amt=row.shares_or_prn_amt,
        amt_type=row.amt_type,
        put_call=row.put_call,
        period_of_report=row.period_of_report,
        filing_date=row.filing_date,
        public_confirmed_at=row.public_confirmed_at,
        available_at=row.available_at,
    )
