from datetime import UTC, date, datetime, timedelta

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.schemas import InsiderTransactionItem, InsiderTransactionsResponse
from core.processor.normalizers.sec_form4_xml import (
    orm_row_to_parsed_tx,
    reconstruct_effective_transactions,
    summarize_common_stock_transactions,
)
from core.shared.db import get_db_session
from core.shared.models import InsiderTransaction

router = APIRouter(prefix="/v1/stocks", tags=["insiders"])


@router.get("/{code}/insiders", response_model=InsiderTransactionsResponse)
async def get_stock_insiders(
    code: str,
    days: int = Query(default=90, ge=1, le=365),
    tx_code: str | None = Query(default=None),
    as_of: datetime | None = Query(default=None),  # noqa: B008
    include_derivatives: bool = Query(default=False),
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> InsiderTransactionsResponse:
    ticker = code.strip().upper()
    ref_date = as_of.astimezone(UTC).date() if as_of is not None else datetime.now(tz=UTC).date()
    cutoff_date: date = ref_date - timedelta(days=days)

    stmt = (
        select(InsiderTransaction)
        .where(
            InsiderTransaction.issuer_ticker == ticker,
            InsiderTransaction.filing_date >= cutoff_date,
        )
        .order_by(InsiderTransaction.available_at.asc(), InsiderTransaction.id.asc())
    )
    if as_of is not None:
        effective_as_of = (
            as_of.replace(tzinfo=UTC) if as_of.tzinfo is None else as_of.astimezone(UTC)
        )
        stmt = stmt.where(InsiderTransaction.available_at <= effective_as_of)
    else:
        effective_as_of = None

    orm_rows = list((await session.execute(stmt)).scalars().all())
    parsed_rows = [orm_row_to_parsed_tx(row) for row in orm_rows]
    effective_rows = reconstruct_effective_transactions(parsed_rows, as_of=effective_as_of)

    if tx_code:
        code_norm = tx_code.strip().upper()
        effective_rows = [
            r
            for r in effective_rows
            if r.table_kind == "EXPLANATORY" or (r.transaction_code or "").upper() == code_norm
        ]

    summary = summarize_common_stock_transactions(
        effective_rows,
        period_label=f"last_{days}d",
        period_basis="filing_date",
    )

    visible_rows = (
        effective_rows
        if include_derivatives
        else [r for r in effective_rows if r.table_kind in ("NON_DERIVATIVE", "EXPLANATORY")]
    )[:limit]

    items = [
        InsiderTransactionItem(
            accession_number=r.accession_number,
            form_type=r.form_type,
            amended_accession_number=r.amended_accession_number,
            is_amendment=r.is_amendment,
            amendment_action=r.amendment_action,
            target_row_key=r.target_row_key,
            xml_url=r.xml_url,
            table_kind=r.table_kind,
            row_index=r.row_index,
            xml_xpath=r.xml_xpath,
            issuer_cik=r.issuer_cik,
            issuer_ticker=r.issuer_ticker,
            reporting_owners=r.reporting_owners,
            security_title=r.security_title,
            transaction_date=r.transaction_date,
            filing_date=r.filing_date,
            available_at=r.available_at,
            transaction_code=r.transaction_code,
            acquired_disposed_code=r.acquired_disposed_code,
            shares=str(r.shares) if r.shares is not None else None,
            shares_unit=r.shares_unit,
            price_per_share=str(r.price_per_share) if r.price_per_share is not None else None,
            price_unit=r.price_unit,
            currency=r.currency,
            computed_amount=str(r.computed_amount) if r.computed_amount is not None else None,
            amount_is_computed=r.amount_is_computed,
            price_missing_reason=r.price_missing_reason,
            footnotes=r.footnotes,
            is_10b5_1_plan=r.is_10b5_1_plan,
            shares_owned_following=(
                str(r.shares_owned_following) if r.shares_owned_following is not None else None
            ),
        )
        for r in visible_rows
    ]

    issuer_cik = (
        visible_rows[0].issuer_cik
        if visible_rows
        else (parsed_rows[0].issuer_cik if parsed_rows else None)
    )

    return InsiderTransactionsResponse(
        ticker=ticker,
        issuer_cik=issuer_cik,
        as_of=effective_as_of,
        currency=summary.currency,
        shares_unit=summary.shares_unit,
        total_amount_status=summary.total_amount_status,
        total_amount_usd=str(summary.total_amount_usd)
        if summary.total_amount_usd is not None
        else None,
        confirmed_subtotal_usd=str(summary.confirmed_subtotal_usd),
        unknown_price_count=summary.unknown_price_count,
        excluded_non_common_count=summary.excluded_non_common_count,
        items=items,
    )
