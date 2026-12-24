"""SEC Form 4 / 4/A raw XML parser, partial-amendment reconstructor, and comparison guards."""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from core.shared.models import EntityMaster, InsiderTransaction

_XSL_PREFIX_RE = re.compile(r"^xsl[^/]+/", re.IGNORECASE)
_DEBT_HINT_RE = re.compile(r"\b(note|notes|bond|bonds|debenture|convertible)\b", re.IGNORECASE)
_AMENDMENT_KEY_RE = re.compile(r"\[row_key:([A-Za-z0-9_.:|-]+)\]", re.IGNORECASE)


def build_sec_raw_xml_url(cik: str, accession_number: str, primary_document: str = "") -> str:
    """Strip XSLT rendering directory prefixes (e.g. xslF345X05/) to reach raw Form 4 XML."""
    cik_num = str(int(cik)) if cik.isdigit() else cik.lstrip("0") or cik
    acc_nodash = accession_number.replace("-", "")
    cleaned_doc = _XSL_PREFIX_RE.sub("", primary_document.strip().lstrip("/"))
    if cleaned_doc:
        return f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/{cleaned_doc}"
    return f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/"


def _local_tag(tag: str) -> str:
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def _find_child(elem: ET.Element, name: str) -> ET.Element | None:
    for child in elem:
        if _local_tag(child.tag) == name:
            return child
    return None


def _find_children(elem: ET.Element, name: str) -> list[ET.Element]:
    return [child for child in elem if _local_tag(child.tag) == name]


def _find_value(elem: ET.Element | None, *path: str) -> tuple[str | None, list[str]]:
    """Navigate XML path returning (stripped text value, referenced footnote IDs)."""
    node = elem
    for segment in path:
        if node is None:
            return None, []
        node = _find_child(node, segment)
    if node is None:
        return None, []

    footnote_ids: list[str] = []
    for child in node:
        if _local_tag(child.tag) == "footnoteId":
            fid = (child.attrib.get("id") or "").strip()
            if fid:
                footnote_ids.append(fid)

    value_node = _find_child(node, "value")
    if value_node is not None:
        raw = (value_node.text or "").strip()
        for child in node:
            if _local_tag(child.tag) == "footnoteId":
                fid = (child.attrib.get("id") or "").strip()
                if fid and fid not in footnote_ids:
                    footnote_ids.append(fid)
        for child in value_node:
            if _local_tag(child.tag) == "footnoteId":
                fid = (child.attrib.get("id") or "").strip()
                if fid and fid not in footnote_ids:
                    footnote_ids.append(fid)
        return (raw if raw != "" else None), footnote_ids

    raw = (node.text or "").strip()
    return (raw if raw != "" else None), footnote_ids


def _parse_decimal(raw: str | None) -> Decimal | None:
    if raw is None:
        return None
    cleaned = raw.replace(",", "").replace("$", "").strip()
    if not cleaned:
        return None
    try:
        return Decimal(cleaned)
    except InvalidOperation:
        return None


def _parse_iso_date(raw: str | None) -> date | None:
    if not raw:
        return None
    try:
        return date.fromisoformat(raw.strip()[:10])
    except ValueError:
        return None


def _parse_bool(raw: str | None) -> bool | None:
    if raw is None:
        return None
    norm = raw.strip().lower()
    if norm in ("1", "true", "yes"):
        return True
    if norm in ("0", "false", "no"):
        return False
    return None


def _build_row_key(
    *,
    table_kind: str,
    security_title: str,
    transaction_date: date | None,
    transaction_code: str | None,
    row_index: int,
) -> str:
    sec_norm = re.sub(r"[^a-z0-9]+", "_", security_title.lower()).strip("_")[:48] or "sec"
    dt_str = transaction_date.isoformat() if transaction_date else "nodate"
    code_str = (transaction_code or "na").upper()
    return f"{table_kind}:{sec_norm}:{dt_str}:{code_str}:{row_index}"


@dataclass(frozen=True, slots=True)
class ParsedInsiderTx:
    accession_number: str
    form_type: str
    amended_accession_number: str | None
    is_amendment: bool
    amendment_action: str  # ORIGINAL | MODIFY | ADD | EXPLANATORY_ONLY | UNRESOLVED
    target_row_key: str | None
    xml_url: str
    table_kind: str  # NON_DERIVATIVE | DERIVATIVE | DEBT | EXPLANATORY
    row_index: int
    xml_xpath: str
    issuer_cik: str
    issuer_ticker: str | None
    reporting_owners: list[dict[str, Any]]
    security_title: str
    transaction_date: date | None
    filing_date: date
    available_at: datetime
    transaction_code: str | None
    acquired_disposed_code: str | None
    shares: Decimal | None
    shares_unit: str
    price_per_share: Decimal | None
    price_unit: str
    currency: str
    computed_amount: Decimal | None
    amount_is_computed: bool
    price_missing_reason: str | None
    footnotes: list[dict[str, str]]
    is_10b5_1_plan: bool | None
    shares_owned_following: Decimal | None
    metadata: dict[str, Any] = field(default_factory=dict)


def parse_form4_xml(
    xml_text: str,
    *,
    accession_number: str,
    form_type: str,
    xml_url: str,
    filing_date: date,
    available_at: datetime,
    amended_accession_number: str | None = None,
    fallback_cik: str | None = None,
    fallback_ticker: str | None = None,
) -> list[ParsedInsiderTx]:
    """Parse SEC Form 4 / 4/A ownershipDocument XML into structured transaction rows."""
    root = ET.fromstring(xml_text)
    normalized_form = form_type.strip().upper()
    is_amendment = normalized_form.endswith("/A")

    issuer = _find_child(root, "issuer")
    raw_cik, _ = _find_value(issuer, "issuerCik")
    issuer_cik = (raw_cik or fallback_cik or "").strip().zfill(10)
    raw_ticker, _ = _find_value(issuer, "issuerTradingSymbol")
    issuer_ticker = (raw_ticker or fallback_ticker or "").strip().upper() or None

    aff_10b5_1_raw, _ = _find_value(root, "aff10b5One")
    is_10b5_1 = _parse_bool(aff_10b5_1_raw)

    # Footnote lookup map
    footnotes_map: dict[str, str] = {}
    footnotes_el = _find_child(root, "footnotes")
    if footnotes_el is not None:
        for fn in _find_children(footnotes_el, "footnote"):
            fid = (fn.attrib.get("id") or "").strip()
            if fid:
                footnotes_map[fid] = (fn.text or "").strip()

    # Attach joint reporting owners once per row (never duplicate transaction rows).
    owners: list[dict[str, Any]] = []
    for owner_el in _find_children(root, "reportingOwner"):
        owner_name, _ = _find_value(owner_el, "reportingOwnerId", "rptOwnerName")
        owner_cik, _ = _find_value(owner_el, "reportingOwnerId", "rptOwnerCik")
        is_dir, _ = _find_value(owner_el, "reportingOwnerRelationship", "isDirector")
        is_off, _ = _find_value(owner_el, "reportingOwnerRelationship", "isOfficer")
        is_ten, _ = _find_value(owner_el, "reportingOwnerRelationship", "isTenPercentOwner")
        off_title, _ = _find_value(owner_el, "reportingOwnerRelationship", "officerTitle")
        owners.append(
            {
                "name": owner_name,
                "cik": owner_cik.zfill(10) if owner_cik else None,
                "is_director": bool(_parse_bool(is_dir)),
                "is_officer": bool(_parse_bool(is_off)),
                "is_ten_percent_owner": bool(_parse_bool(is_ten)),
                "officer_title": off_title,
            }
        )

    def _collect_footnotes(fids: Sequence[str]) -> list[dict[str, str]]:
        seen: set[str] = set()
        out: list[dict[str, str]] = []
        for fid in fids:
            if fid in seen:
                continue
            seen.add(fid)
            out.append({"id": fid, "text": footnotes_map.get(fid, "")})
        return out

    def _parse_tx_element(
        tx_el: ET.Element,
        *,
        base_table_kind: str,
        row_index: int,
        xpath: str,
    ) -> ParsedInsiderTx:
        sec_title, sec_fids = _find_value(tx_el, "securityTitle")
        security_title = sec_title or "UNKNOWN"
        table_kind = base_table_kind
        if base_table_kind == "NON_DERIVATIVE" and _DEBT_HINT_RE.search(security_title):
            table_kind = "DEBT"

        tx_date_raw, dt_fids = _find_value(tx_el, "transactionDate")
        tx_date = _parse_iso_date(tx_date_raw)

        tx_code_raw, code_fids = _find_value(tx_el, "transactionCoding", "transactionCode")
        tx_code = tx_code_raw.upper() if tx_code_raw else None

        shares_raw, shares_fids = _find_value(tx_el, "transactionAmounts", "transactionShares")
        shares = _parse_decimal(shares_raw)

        price_raw, price_fids = _find_value(tx_el, "transactionAmounts", "transactionPricePerShare")
        price = _parse_decimal(price_raw)

        acq_disp_raw, ad_fids = _find_value(
            tx_el, "transactionAmounts", "transactionAcquiredDisposedCode"
        )
        acq_disp = acq_disp_raw.upper()[:1] if acq_disp_raw else None

        owned_after_raw, own_fids = _find_value(
            tx_el,
            "postTransactionAmounts",
            "sharesOwnedFollowingTransaction",
        )
        owned_after = _parse_decimal(owned_after_raw)

        all_fids = sec_fids + dt_fids + code_fids + shares_fids + price_fids + ad_fids + own_fids
        footnotes = _collect_footnotes(all_fids)

        # Explicitly distinguish price == 0 from missing price (with/without footnote reason).
        price_missing_reason: str | None = None
        if price is None:
            price_missing_reason = "FOOTNOTE_REFERENCED" if price_fids else "MISSING_NO_FOOTNOTE"

        computed_amount: Decimal | None = None
        if shares is not None and price is not None:
            computed_amount = (shares * price).quantize(Decimal("0.000001"))

        # Check explicit target row key or amendment action in element attrs/footnotes.
        explicit_key = (tx_el.attrib.get("targetRowKey") or "").strip() or None
        explicit_action = (tx_el.attrib.get("amendmentAction") or "").strip().upper() or None
        if explicit_key is None:
            for fn in footnotes:
                m = _AMENDMENT_KEY_RE.search(fn["text"])
                if m:
                    explicit_key = m.group(1).strip()
                    break

        target_row_key = explicit_key or _build_row_key(
            table_kind=table_kind,
            security_title=security_title,
            transaction_date=tx_date,
            transaction_code=tx_code,
            row_index=row_index,
        )

        if not is_amendment:
            amendment_action = "ORIGINAL"
        elif explicit_action in ("MODIFY", "ADD", "EXPLANATORY_ONLY", "UNRESOLVED"):
            amendment_action = explicit_action
        elif explicit_key is not None or amended_accession_number:
            amendment_action = "MODIFY"
        else:
            amendment_action = "UNRESOLVED"

        return ParsedInsiderTx(
            accession_number=accession_number,
            form_type=normalized_form,
            amended_accession_number=amended_accession_number,
            is_amendment=is_amendment,
            amendment_action=amendment_action,
            target_row_key=target_row_key,
            xml_url=xml_url,
            table_kind=table_kind,
            row_index=row_index,
            xml_xpath=xpath,
            issuer_cik=issuer_cik,
            issuer_ticker=issuer_ticker,
            reporting_owners=owners,
            security_title=security_title,
            transaction_date=tx_date,
            filing_date=filing_date,
            available_at=available_at,
            transaction_code=tx_code,
            acquired_disposed_code=acq_disp,
            shares=shares,
            shares_unit="shares",
            price_per_share=price,
            price_unit="USD/share",
            currency="USD",
            computed_amount=computed_amount,
            amount_is_computed=True,
            price_missing_reason=price_missing_reason,
            footnotes=footnotes,
            is_10b5_1_plan=is_10b5_1,
            shares_owned_following=owned_after,
        )

    parsed_rows: list[ParsedInsiderTx] = []

    non_deriv_table = _find_child(root, "nonDerivativeTable")
    if non_deriv_table is not None:
        for idx, tx_el in enumerate(
            _find_children(non_deriv_table, "nonDerivativeTransaction"), start=1
        ):
            parsed_rows.append(
                _parse_tx_element(
                    tx_el,
                    base_table_kind="NON_DERIVATIVE",
                    row_index=idx,
                    xpath=f"/ownershipDocument/nonDerivativeTable/nonDerivativeTransaction[{idx}]",
                )
            )

    deriv_table = _find_child(root, "derivativeTable")
    if deriv_table is not None:
        for idx, tx_el in enumerate(_find_children(deriv_table, "derivativeTransaction"), start=1):
            parsed_rows.append(
                _parse_tx_element(
                    tx_el,
                    base_table_kind="DERIVATIVE",
                    row_index=idx,
                    xpath=f"/ownershipDocument/derivativeTable/derivativeTransaction[{idx}]",
                )
            )

    # Explanatory-only 4/A amendments (no transaction rows) preserve footnote/audit context.
    if not parsed_rows and is_amendment:
        all_footnotes = [{"id": fid, "text": txt} for fid, txt in footnotes_map.items()]
        parsed_rows.append(
            ParsedInsiderTx(
                accession_number=accession_number,
                form_type=normalized_form,
                amended_accession_number=amended_accession_number,
                is_amendment=True,
                amendment_action="EXPLANATORY_ONLY",
                target_row_key=None,
                xml_url=xml_url,
                table_kind="EXPLANATORY",
                row_index=1,
                xml_xpath="/ownershipDocument/footnotes",
                issuer_cik=issuer_cik,
                issuer_ticker=issuer_ticker,
                reporting_owners=owners,
                security_title="EXPLANATORY_NOTE",
                transaction_date=None,
                filing_date=filing_date,
                available_at=available_at,
                transaction_code=None,
                acquired_disposed_code=None,
                shares=None,
                shares_unit="shares",
                price_per_share=None,
                price_unit="USD/share",
                currency="USD",
                computed_amount=None,
                amount_is_computed=False,
                price_missing_reason=None,
                footnotes=all_footnotes,
                is_10b5_1_plan=is_10b5_1,
                shares_owned_following=None,
            )
        )

    return parsed_rows


def reconstruct_effective_transactions(
    rows: Sequence[ParsedInsiderTx],
    *,
    as_of: datetime | None = None,
) -> list[ParsedInsiderTx]:
    """Reconstruct effective Form 4 rows as of `as_of`, applying partial 4/A updates only.

    Per SEC Form 4 General Instruction 9, Form 4/A may amend only specific lines;
    unchanged original rows are always preserved.
    """
    visible = [row for row in rows if as_of is None or row.available_at <= as_of]
    # Originals first, then amendments in chronological availability order.
    visible.sort(
        key=lambda r: (
            1 if r.is_amendment else 0,
            r.available_at,
            r.filing_date,
            r.accession_number,
            r.row_index,
        )
    )

    by_key: dict[str, ParsedInsiderTx] = {}
    unresolved_or_notes: list[ParsedInsiderTx] = []

    for row in visible:
        if row.table_kind == "EXPLANATORY" or row.amendment_action == "EXPLANATORY_ONLY":
            unresolved_or_notes.append(row)
            continue

        key = row.target_row_key
        if not row.is_amendment:
            if key:
                by_key[key] = row
            else:
                unresolved_or_notes.append(row)
            continue

        if row.amendment_action == "MODIFY" and key and key in by_key:
            # Replace ONLY the targeted row; leave untouched original rows intact.
            by_key[key] = row
        elif row.amendment_action == "ADD" and key:
            by_key[key] = row
        elif row.amendment_action == "MODIFY" and key and row.amended_accession_number:
            # Amended original row not yet loaded; keep amendment visible as unresolved.
            unresolved_or_notes.append(row)
        else:
            unresolved_or_notes.append(row)

    result = list(by_key.values()) + unresolved_or_notes
    result.sort(
        key=lambda r: (
            r.transaction_date or r.filing_date,
            r.accession_number,
            r.row_index,
        )
    )
    return result


@dataclass(frozen=True, slots=True)
class InsiderSummary:
    period_label: str
    security_class: str  # NON_DERIVATIVE
    currency: str
    shares_unit: str
    period_basis: str  # transaction_date | filing_date
    total_amount_status: str  # CONFIRMED | UNDETERMINED | EMPTY
    total_amount_usd: Decimal | None
    confirmed_subtotal_usd: Decimal
    row_count: int
    unknown_price_count: int
    excluded_non_common_count: int


def summarize_common_stock_transactions(
    effective_rows: Sequence[ParsedInsiderTx],
    *,
    period_label: str = "unspecified",
    period_basis: str = "filing_date",
) -> InsiderSummary:
    """Summarize NON_DERIVATIVE common stock rows using Decimal arithmetic."""
    common_rows = [r for r in effective_rows if r.table_kind == "NON_DERIVATIVE"]
    excluded = sum(1 for r in effective_rows if r.table_kind in ("DERIVATIVE", "DEBT"))

    if not common_rows:
        return InsiderSummary(
            period_label=period_label,
            security_class="NON_DERIVATIVE",
            currency="USD",
            shares_unit="shares",
            period_basis=period_basis,
            total_amount_status="EMPTY",
            total_amount_usd=Decimal("0"),
            confirmed_subtotal_usd=Decimal("0"),
            row_count=0,
            unknown_price_count=0,
            excluded_non_common_count=excluded,
        )

    confirmed_subtotal = Decimal("0")
    unknown_price_count = 0
    for row in common_rows:
        if row.price_per_share is None or row.computed_amount is None:
            unknown_price_count += 1
        else:
            confirmed_subtotal += row.computed_amount

    confirmed_subtotal = confirmed_subtotal.quantize(Decimal("0.000001"))
    if unknown_price_count > 0:
        return InsiderSummary(
            period_label=period_label,
            security_class="NON_DERIVATIVE",
            currency="USD",
            shares_unit="shares",
            period_basis=period_basis,
            total_amount_status="UNDETERMINED",
            total_amount_usd=None,
            confirmed_subtotal_usd=confirmed_subtotal,
            row_count=len(common_rows),
            unknown_price_count=unknown_price_count,
            excluded_non_common_count=excluded,
        )

    return InsiderSummary(
        period_label=period_label,
        security_class="NON_DERIVATIVE",
        currency="USD",
        shares_unit="shares",
        period_basis=period_basis,
        total_amount_status="CONFIRMED",
        total_amount_usd=confirmed_subtotal,
        confirmed_subtotal_usd=confirmed_subtotal,
        row_count=len(common_rows),
        unknown_price_count=0,
        excluded_non_common_count=excluded,
    )


@dataclass(frozen=True, slots=True)
class ComparisonResult:
    comparable: bool
    delta: Decimal | None
    pct_change: Decimal | None
    hold_reason: str | None


def compare_insider_summaries(
    base: InsiderSummary,
    target: InsiderSummary,
    *,
    split_adjusted: bool = True,
) -> ComparisonResult:
    """Compare two summaries or explicitly hold when units/basis/prices mismatch."""
    if not split_adjusted:
        return ComparisonResult(
            comparable=False,
            delta=None,
            pct_change=None,
            hold_reason="SPLIT_ADJUSTMENT_MISSING",
        )
    if base.currency != target.currency:
        return ComparisonResult(
            comparable=False,
            delta=None,
            pct_change=None,
            hold_reason=f"CURRENCY_MISMATCH:{base.currency}!={target.currency}",
        )
    if base.shares_unit != target.shares_unit:
        return ComparisonResult(
            comparable=False,
            delta=None,
            pct_change=None,
            hold_reason=f"UNIT_MISMATCH:{base.shares_unit}!={target.shares_unit}",
        )
    if base.security_class != target.security_class:
        return ComparisonResult(
            comparable=False,
            delta=None,
            pct_change=None,
            hold_reason=f"SECURITY_CLASS_MISMATCH:{base.security_class}!={target.security_class}",
        )
    if base.period_basis != target.period_basis:
        return ComparisonResult(
            comparable=False,
            delta=None,
            pct_change=None,
            hold_reason=f"PERIOD_BASIS_MISMATCH:{base.period_basis}!={target.period_basis}",
        )
    if base.total_amount_usd is None or target.total_amount_usd is None:
        return ComparisonResult(
            comparable=False,
            delta=None,
            pct_change=None,
            hold_reason="UNDETERMINED_AMOUNT",
        )

    delta = (target.total_amount_usd - base.total_amount_usd).quantize(Decimal("0.000001"))
    if base.total_amount_usd == Decimal("0"):
        return ComparisonResult(
            comparable=True,
            delta=delta,
            pct_change=None,
            hold_reason="ZERO_BASE_PCT_UNDEFINED",
        )
    pct = ((delta / base.total_amount_usd) * Decimal("100")).quantize(Decimal("0.01"))
    return ComparisonResult(comparable=True, delta=delta, pct_change=pct, hold_reason=None)


async def persist_form4_transactions(
    session: AsyncSession,
    *,
    event_id: int,
    payload: dict[str, Any],
    available_at: datetime,
) -> int:
    """Parse and idempotently upsert Form 4 / 4/A XML rows for a market_event."""
    xml_text = payload.get("form4_xml")
    if not xml_text or not isinstance(xml_text, str):
        return 0

    accession = str(payload.get("accession_number") or "").strip()
    form_type = str(payload.get("form") or "4").strip().upper()
    cik = str(payload.get("cik") or "").strip().zfill(10)
    ticker = str(payload.get("ticker") or "").strip().upper() or None
    primary_doc = str(payload.get("primary_document") or "").strip()
    filing_date_raw = str(payload.get("filing_date") or "").strip()
    filing_date = _parse_iso_date(filing_date_raw) or available_at.date()
    amended_acc = str(payload.get("amended_accession_number") or "").strip() or None
    xml_url = str(payload.get("xml_url") or build_sec_raw_xml_url(cik, accession, primary_doc))

    parsed = parse_form4_xml(
        xml_text,
        accession_number=accession,
        form_type=form_type,
        xml_url=xml_url,
        filing_date=filing_date,
        available_at=available_at,
        amended_accession_number=amended_acc,
        fallback_cik=cik,
        fallback_ticker=ticker,
    )
    if not parsed:
        return 0

    entity_id: int | None = None
    lookup_cik = parsed[0].issuer_cik
    lookup_ticker = parsed[0].issuer_ticker
    if lookup_cik.strip("0"):
        entity_id = await session.scalar(
            select(EntityMaster.id).where(EntityMaster.cik == lookup_cik)
        )
    if entity_id is None and lookup_ticker:
        entity_id = await session.scalar(
            select(EntityMaster.id).where(
                EntityMaster.market == "US",
                EntityMaster.primary_code == lookup_ticker,
            )
        )

    for tx in parsed:
        stmt = (
            pg_insert(InsiderTransaction)
            .values(
                event_id=event_id,
                entity_id=entity_id,
                accession_number=tx.accession_number,
                form_type=tx.form_type,
                amended_accession_number=tx.amended_accession_number,
                is_amendment=tx.is_amendment,
                amendment_action=tx.amendment_action,
                target_row_key=tx.target_row_key,
                xml_url=tx.xml_url,
                table_kind=tx.table_kind,
                row_index=tx.row_index,
                xml_xpath=tx.xml_xpath,
                issuer_cik=tx.issuer_cik,
                issuer_ticker=tx.issuer_ticker,
                reporting_owners_json=tx.reporting_owners,
                security_title=tx.security_title,
                transaction_date=tx.transaction_date,
                filing_date=tx.filing_date,
                available_at=tx.available_at,
                transaction_code=tx.transaction_code,
                acquired_disposed_code=tx.acquired_disposed_code,
                shares=tx.shares,
                shares_unit=tx.shares_unit,
                price_per_share=tx.price_per_share,
                price_unit=tx.price_unit,
                currency=tx.currency,
                computed_amount=tx.computed_amount,
                amount_is_computed=tx.amount_is_computed,
                price_missing_reason=tx.price_missing_reason,
                footnotes_json=tx.footnotes,
                is_10b5_1_plan=tx.is_10b5_1_plan,
                shares_owned_following=tx.shares_owned_following,
            )
            .on_conflict_do_update(
                index_elements=["accession_number", "table_kind", "row_index"],
                set_={
                    "event_id": event_id,
                    "entity_id": entity_id,
                    "amended_accession_number": tx.amended_accession_number,
                    "amendment_action": tx.amendment_action,
                    "target_row_key": tx.target_row_key,
                    "xml_url": tx.xml_url,
                    "xml_xpath": tx.xml_xpath,
                    "reporting_owners_json": tx.reporting_owners,
                    "security_title": tx.security_title,
                    "transaction_date": tx.transaction_date,
                    "transaction_code": tx.transaction_code,
                    "acquired_disposed_code": tx.acquired_disposed_code,
                    "shares": tx.shares,
                    "price_per_share": tx.price_per_share,
                    "computed_amount": tx.computed_amount,
                    "price_missing_reason": tx.price_missing_reason,
                    "footnotes_json": tx.footnotes,
                    "is_10b5_1_plan": tx.is_10b5_1_plan,
                    "shares_owned_following": tx.shares_owned_following,
                },
            )
        )
        await session.execute(stmt)
    return len(parsed)


def orm_row_to_parsed_tx(row: InsiderTransaction) -> ParsedInsiderTx:
    """Convert an ORM InsiderTransaction row back into ParsedInsiderTx for reconstruction."""
    return ParsedInsiderTx(
        accession_number=row.accession_number,
        form_type=row.form_type,
        amended_accession_number=row.amended_accession_number,
        is_amendment=row.is_amendment,
        amendment_action=row.amendment_action,
        target_row_key=row.target_row_key,
        xml_url=row.xml_url,
        table_kind=row.table_kind,
        row_index=row.row_index,
        xml_xpath=row.xml_xpath,
        issuer_cik=row.issuer_cik.strip(),
        issuer_ticker=row.issuer_ticker,
        reporting_owners=list(row.reporting_owners_json or []),
        security_title=row.security_title,
        transaction_date=row.transaction_date,
        filing_date=row.filing_date,
        available_at=row.available_at,
        transaction_code=row.transaction_code,
        acquired_disposed_code=row.acquired_disposed_code.strip()
        if row.acquired_disposed_code
        else None,
        shares=row.shares,
        shares_unit=row.shares_unit,
        price_per_share=row.price_per_share,
        price_unit=row.price_unit,
        currency=row.currency,
        computed_amount=row.computed_amount,
        amount_is_computed=row.amount_is_computed,
        price_missing_reason=row.price_missing_reason,
        footnotes=list(row.footnotes_json or []),
        is_10b5_1_plan=row.is_10b5_1_plan,
        shares_owned_following=row.shares_owned_following,
    )
