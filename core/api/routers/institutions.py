from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.api.schemas import InstitutionalHoldingItem, InstitutionalHoldingsResponse
from core.processor.normalizers.sec_13f_xml import (
    compute_qoq_holding_changes,
    orm_row_to_parsed_13f,
    reconstruct_effective_13f_holdings,
)
from core.shared.db import get_db_session
from core.shared.models import InstitutionalHolding

router = APIRouter(prefix="/v1/stocks", tags=["institutions"])


@router.get("/{code}/institutions", response_model=InstitutionalHoldingsResponse)
async def get_stock_institutions(
    code: str,
    as_of: datetime | None = Query(default=None),  # noqa: B008
    include_options: bool = Query(default=False),
    split_adjusted: bool = Query(default=True),
    limit: int = Query(default=50, ge=1, le=200),
    session: AsyncSession = Depends(get_db_session),  # noqa: B008
) -> InstitutionalHoldingsResponse:
    ticker = code.strip().upper()
    stmt = (
        select(InstitutionalHolding)
        .where(InstitutionalHolding.issuer_ticker == ticker)
        .order_by(InstitutionalHolding.period_of_report.asc(), InstitutionalHolding.id.asc())
    )
    effective_as_of: datetime | None = None
    if as_of is not None:
        effective_as_of = (
            as_of.replace(tzinfo=UTC) if as_of.tzinfo is None else as_of.astimezone(UTC)
        )
        stmt = stmt.where(
            InstitutionalHolding.available_at <= effective_as_of,
            InstitutionalHolding.filing_date <= effective_as_of.date(),
        )

    orm_rows = list((await session.execute(stmt)).scalars().all())
    parsed_rows = [orm_row_to_parsed_13f(row) for row in orm_rows]
    effective_rows = reconstruct_effective_13f_holdings(parsed_rows, as_of=effective_as_of)

    if not include_options:
        effective_rows = [r for r in effective_rows if r.put_call is None]

    with_qoq = compute_qoq_holding_changes(effective_rows, split_adjusted=split_adjusted)[:limit]
    items = [
        InstitutionalHoldingItem(
            accession_number=x.holding.accession_number,
            form_type=x.holding.form_type,
            amendment_type=x.holding.amendment_type,
            institution_cik=x.holding.institution_cik,
            institution_name=x.holding.institution_name,
            xml_url=x.holding.xml_url,
            xml_xpath=x.holding.xml_xpath,
            issuer_name=x.holding.issuer_name,
            title_of_class=x.holding.title_of_class,
            cusip=x.holding.cusip,
            issuer_ticker=x.holding.issuer_ticker,
            value_usd=str(x.holding.value_usd),
            shares_or_prn_amt=str(x.holding.shares_or_prn_amt),
            amt_type=x.holding.amt_type,
            put_call=x.holding.put_call,
            period_of_report=x.holding.period_of_report,
            filing_date=x.holding.filing_date,
            public_confirmed_at=x.holding.public_confirmed_at,
            available_at=x.holding.available_at,
            prior_period_of_report=x.prior_period_of_report,
            prior_shares=str(x.prior_shares) if x.prior_shares is not None else None,
            qoq_shares_change=(
                str(x.qoq_shares_change) if x.qoq_shares_change is not None else None
            ),
            qoq_pct_change=str(x.qoq_pct_change) if x.qoq_pct_change is not None else None,
            comparable=x.comparable,
            hold_reason=x.hold_reason,
        )
        for x in with_qoq
    ]

    return InstitutionalHoldingsResponse(
        ticker=ticker,
        as_of=effective_as_of,
        currency="USD",
        items=items,
    )
