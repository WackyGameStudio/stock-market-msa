from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from core.processor.normalizers.sec_form4_xml import (
    InsiderSummary,
    build_sec_raw_xml_url,
    compare_insider_summaries,
    parse_form4_xml,
    reconstruct_effective_transactions,
    summarize_common_stock_transactions,
)
from experiments.airflow_briefing_dag import run_briefing_dag
from experiments.kafka_consumer_sim import (
    CrashBeforeOffsetCommit,
    IdempotentMarketConsumer,
    SingleTopicPartition,
)

AAPL_FORM4_ORIGINAL_XML = """<?xml version="1.0"?>
<ownershipDocument>
  <issuer>
    <issuerCik>0000320193</issuerCik>
    <issuerTradingSymbol>AAPL</issuerTradingSymbol>
  </issuer>
  <reportingOwner>
    <reportingOwnerId>
      <rptOwnerCik>0001234567</rptOwnerCik>
      <rptOwnerName>COOK TIMOTHY D</rptOwnerName>
    </reportingOwnerId>
    <reportingOwnerRelationship>
      <isDirector>1</isDirector>
      <isOfficer>1</isOfficer>
      <officerTitle>Chief Executive Officer</officerTitle>
    </reportingOwnerRelationship>
  </reportingOwner>
  <reportingOwner>
    <reportingOwnerId>
      <rptOwnerCik>0007654321</rptOwnerCik>
      <rptOwnerName>CO-TRUST LLC</rptOwnerName>
    </reportingOwnerId>
    <reportingOwnerRelationship>
      <isDirector>0</isDirector>
      <isOfficer>0</isOfficer>
      <isTenPercentOwner>0</isTenPercentOwner>
    </reportingOwnerRelationship>
  </reportingOwner>
  <aff10b5One>1</aff10b5One>
  <nonDerivativeTable>
    <nonDerivativeTransaction>
      <securityTitle><value>Common Stock</value></securityTitle>
      <transactionDate><value>2026-12-20</value></transactionDate>
      <transactionCoding><transactionCode>S</transactionCode></transactionCoding>
      <transactionAmounts>
        <transactionShares><value>10</value></transactionShares>
        <transactionPricePerShare><value>20</value></transactionPricePerShare>
        <transactionAcquiredDisposedCode><value>D</value></transactionAcquiredDisposedCode>
      </transactionAmounts>
      <postTransactionAmounts>
        <sharesOwnedFollowingTransaction><value>100</value></sharesOwnedFollowingTransaction>
      </postTransactionAmounts>
    </nonDerivativeTransaction>
    <nonDerivativeTransaction>
      <securityTitle><value>Common Stock</value></securityTitle>
      <transactionDate><value>2026-12-20</value></transactionDate>
      <transactionCoding><transactionCode>S</transactionCode></transactionCoding>
      <transactionAmounts>
        <transactionShares><value>5</value></transactionShares>
        <transactionPricePerShare><value>30</value></transactionPricePerShare>
        <transactionAcquiredDisposedCode><value>D</value></transactionAcquiredDisposedCode>
      </transactionAmounts>
      <postTransactionAmounts>
        <sharesOwnedFollowingTransaction><value>95</value></sharesOwnedFollowingTransaction>
      </postTransactionAmounts>
    </nonDerivativeTransaction>
  </nonDerivativeTable>
  <derivativeTable>
    <derivativeTransaction>
      <securityTitle><value>Restricted Stock Unit</value></securityTitle>
      <transactionDate><value>2026-12-20</value></transactionDate>
      <transactionCoding><transactionCode>M</transactionCode></transactionCoding>
      <transactionAmounts>
        <transactionShares><value>100</value></transactionShares>
        <transactionPricePerShare><value>0</value></transactionPricePerShare>
        <transactionAcquiredDisposedCode><value>A</value></transactionAcquiredDisposedCode>
      </transactionAmounts>
    </derivativeTransaction>
  </derivativeTable>
</ownershipDocument>"""

AAPL_FORM4_PARTIAL_AMENDMENT_XML = """<?xml version="1.0"?>
<ownershipDocument>
  <issuer>
    <issuerCik>0000320193</issuerCik>
    <issuerTradingSymbol>AAPL</issuerTradingSymbol>
  </issuer>
  <reportingOwner>
    <reportingOwnerId>
      <rptOwnerCik>0001234567</rptOwnerCik>
      <rptOwnerName>COOK TIMOTHY D</rptOwnerName>
    </reportingOwnerId>
    <reportingOwnerRelationship>
      <isDirector>1</isDirector>
      <isOfficer>1</isOfficer>
      <officerTitle>Chief Executive Officer</officerTitle>
    </reportingOwnerRelationship>
  </reportingOwner>
  <nonDerivativeTable>
    <nonDerivativeTransaction>
      <securityTitle><value>Common Stock</value></securityTitle>
      <transactionDate><value>2026-12-20</value></transactionDate>
      <transactionCoding><transactionCode>S</transactionCode></transactionCoding>
      <transactionAmounts>
        <transactionShares><value>10</value></transactionShares>
        <transactionPricePerShare><value>22</value><footnoteId id="F1"/></transactionPricePerShare>
        <transactionAcquiredDisposedCode><value>D</value></transactionAcquiredDisposedCode>
      </transactionAmounts>
    </nonDerivativeTransaction>
  </nonDerivativeTable>
  <footnotes>
    <footnote id="F1">
      Corrected unit price for [row_key:NON_DERIVATIVE:common_stock:2026-12-20:S:1]
    </footnote>
  </footnotes>
</ownershipDocument>"""

AAPL_FORM4_UNKNOWN_PRICE_XML = """<?xml version="1.0"?>
<ownershipDocument>
  <issuer>
    <issuerCik>0000320193</issuerCik>
    <issuerTradingSymbol>AAPL</issuerTradingSymbol>
  </issuer>
  <reportingOwner>
    <reportingOwnerId>
      <rptOwnerCik>0001234567</rptOwnerCik>
      <rptOwnerName>COOK TIMOTHY D</rptOwnerName>
    </reportingOwnerId>
    <reportingOwnerRelationship>
      <isDirector>1</isDirector>
      <isOfficer>1</isOfficer>
      <officerTitle>CEO</officerTitle>
    </reportingOwnerRelationship>
  </reportingOwner>
  <nonDerivativeTable>
    <nonDerivativeTransaction>
      <securityTitle><value>Common Stock</value></securityTitle>
      <transactionDate><value>2026-12-20</value></transactionDate>
      <transactionCoding><transactionCode>A</transactionCode></transactionCoding>
      <transactionAmounts>
        <transactionShares><value>10</value></transactionShares>
        <transactionPricePerShare><footnoteId id="F2"/></transactionPricePerShare>
        <transactionAcquiredDisposedCode><value>A</value></transactionAcquiredDisposedCode>
      </transactionAmounts>
    </nonDerivativeTransaction>
    <nonDerivativeTransaction>
      <securityTitle><value>Common Stock</value></securityTitle>
      <transactionDate><value>2026-12-20</value></transactionDate>
      <transactionCoding><transactionCode>S</transactionCode></transactionCoding>
      <transactionAmounts>
        <transactionShares><value>5</value></transactionShares>
        <transactionPricePerShare><value>30</value></transactionPricePerShare>
        <transactionAcquiredDisposedCode><value>D</value></transactionAcquiredDisposedCode>
      </transactionAmounts>
    </nonDerivativeTransaction>
  </nonDerivativeTable>
  <footnotes>
    <footnote id="F2">Weighted average price unavailable; private settlement terms apply.</footnote>
  </footnotes>
</ownershipDocument>"""


def test_build_sec_raw_xml_url_strips_xsl_prefix() -> None:
    url = build_sec_raw_xml_url(
        "0000320193",
        "0000320193-26-000010",
        "xslF345X05/wk-form4_1234.xml",
    )
    assert url == (
        "https://www.sec.gov/Archives/edgar/data/320193/000032019326000010/wk-form4_1234.xml"
    )


def test_form4_partial_amendment_and_joint_owners_no_double_count() -> None:
    t0 = datetime(2026, 12, 21, 1, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 22, 1, 0, tzinfo=UTC)

    orig_rows = parse_form4_xml(
        AAPL_FORM4_ORIGINAL_XML,
        accession_number="0000320193-26-000001",
        form_type="4",
        xml_url="https://www.sec.gov/orig.xml",
        filing_date=date(2026, 12, 21),
        available_at=t0,
    )
    # 2 common + 1 derivative; joint reporting owners do NOT duplicate rows!
    assert len(orig_rows) == 3
    assert len(orig_rows[0].reporting_owners) == 2
    assert orig_rows[0].currency == "USD"
    assert orig_rows[0].shares_unit == "shares"
    assert orig_rows[0].price_unit == "USD/share"
    assert orig_rows[0].is_10b5_1_plan is True
    # Explicit 0 price on derivative row is NOT treated as missing
    deriv = next(r for r in orig_rows if r.table_kind == "DERIVATIVE")
    assert deriv.price_per_share == Decimal("0")
    assert deriv.price_missing_reason is None

    amend_rows = parse_form4_xml(
        AAPL_FORM4_PARTIAL_AMENDMENT_XML,
        accession_number="0000320193-26-000002",
        form_type="4/A",
        xml_url="https://www.sec.gov/amend.xml",
        filing_date=date(2026, 12, 22),
        available_at=t1,
        amended_accession_number="0000320193-26-000001",
    )
    assert len(amend_rows) == 1
    assert amend_rows[0].is_amendment is True
    assert amend_rows[0].amendment_action == "MODIFY"

    all_rows = orig_rows + amend_rows

    # Before 4/A: 10*20 + 5*30 = 350 USD (derivative excluded)
    eff_before = reconstruct_effective_transactions(all_rows, as_of=t0)
    sum_before = summarize_common_stock_transactions(eff_before)
    assert sum_before.total_amount_status == "CONFIRMED"
    assert sum_before.total_amount_usd == Decimal("350.000000")
    assert sum_before.excluded_non_common_count == 1

    # After 4/A: row 1 updated to 10*22=220, untouched row 2 preserved (5*30=150) => 370 USD
    eff_after = reconstruct_effective_transactions(all_rows, as_of=t1)
    sum_after = summarize_common_stock_transactions(eff_after)
    assert sum_after.total_amount_status == "CONFIRMED"
    assert sum_after.total_amount_usd == Decimal("370.000000")
    assert sum_after.row_count == 2


def test_form4_missing_price_returns_undetermined_and_confirmed_subtotal() -> None:
    rows = parse_form4_xml(
        AAPL_FORM4_UNKNOWN_PRICE_XML,
        accession_number="0000320193-26-000010",
        form_type="4",
        xml_url="https://www.sec.gov/unknown.xml",
        filing_date=date(2026, 12, 21),
        available_at=datetime(2026, 12, 21, 1, 0, tzinfo=UTC),
    )
    assert rows[0].price_per_share is None
    assert rows[0].price_missing_reason == "FOOTNOTE_REFERENCED"
    assert rows[0].footnotes[0]["id"] == "F2"

    summary = summarize_common_stock_transactions(rows)
    assert summary.total_amount_status == "UNDETERMINED"
    assert summary.total_amount_usd is None
    assert summary.confirmed_subtotal_usd == Decimal("150.000000")
    assert summary.unknown_price_count == 1


def test_comparison_guardrails_hold_on_mismatch() -> None:
    usd_sum = InsiderSummary(
        period_label="p1",
        security_class="NON_DERIVATIVE",
        currency="USD",
        shares_unit="shares",
        period_basis="filing_date",
        total_amount_status="CONFIRMED",
        total_amount_usd=Decimal("350"),
        confirmed_subtotal_usd=Decimal("350"),
        row_count=2,
        unknown_price_count=0,
        excluded_non_common_count=0,
    )
    krw_sum = replace(usd_sum, currency="KRW")
    tx_basis_sum = replace(usd_sum, period_basis="transaction_date")
    ok_target = replace(usd_sum, total_amount_usd=Decimal("420"))

    assert compare_insider_summaries(usd_sum, krw_sum).hold_reason == "CURRENCY_MISMATCH:USD!=KRW"
    assert (
        compare_insider_summaries(usd_sum, tx_basis_sum).hold_reason
        == "PERIOD_BASIS_MISMATCH:filing_date!=transaction_date"
    )
    assert (
        compare_insider_summaries(usd_sum, ok_target, split_adjusted=False).hold_reason
        == "SPLIT_ADJUSTMENT_MISSING"
    )
    valid = compare_insider_summaries(usd_sum, ok_target)
    assert valid.comparable is True
    assert valid.delta == Decimal("70.000000")
    assert valid.pct_change == Decimal("20.00")


async def test_airflow_briefing_dag_gates_undrained_queue_and_upstream_failure() -> None:
    td = date(2026, 12, 24)
    as_of = datetime(2026, 12, 23, 23, 30, tzinfo=UTC)

    async def ok_int(_td: date) -> int:
        return 1

    async def fail_sec(_td: date) -> int:
        raise RuntimeError("503 all failed")

    async def pending_3(_as_of: datetime) -> int:
        return 3

    async def pending_0(_as_of: datetime) -> int:
        return 0

    async def dq_pass(_td: date, _as_of: datetime) -> bool:
        return True

    async def build_ok(_td: date, _as_of: datetime) -> int:
        return 5

    # Case 1: Upstream SEC failure blocks briefing
    r1 = await run_briefing_dag(
        trade_date=td,
        as_of_at=as_of,
        sync_master_fn=ok_int,
        us_news_fn=ok_int,
        sec_edgar_fn=fail_sec,
        count_pending_fn=pending_0,
        dq_gate_fn=dq_pass,
        build_briefing_fn=build_ok,
    )
    assert r1.briefing_published is False
    assert r1.task_statuses["sec_edgar"] == "FAILED"
    assert r1.task_statuses["build_briefing"] == "SKIPPED"

    # Case 2: Undrained queue blocks briefing
    r2 = await run_briefing_dag(
        trade_date=td,
        as_of_at=as_of,
        sync_master_fn=ok_int,
        us_news_fn=ok_int,
        sec_edgar_fn=ok_int,
        count_pending_fn=pending_3,
        dq_gate_fn=dq_pass,
        build_briefing_fn=build_ok,
    )
    assert r2.briefing_published is False
    assert r2.task_statuses["wait_for_drain"] == "FAILED"
    assert r2.task_statuses["build_briefing"] == "SKIPPED"

    # Case 3: Clean run publishes briefing
    r3 = await run_briefing_dag(
        trade_date=td,
        as_of_at=as_of,
        sync_master_fn=ok_int,
        us_news_fn=ok_int,
        sec_edgar_fn=ok_int,
        count_pending_fn=pending_0,
        dq_gate_fn=dq_pass,
        build_briefing_fn=build_ok,
    )
    assert r3.briefing_published is True
    assert r3.task_statuses["build_briefing"] == "SUCCESS"


def test_kafka_crash_before_offset_commit_yields_zero_duplicates() -> None:
    part = SingleTopicPartition()
    part.produce("sec_edgar", "acc-1", {"title": "NVDA 8-K"})
    part.produce("sec_edgar", "acc-2", {"title": "AAPL Form 4"})
    consumer = IdempotentMarketConsumer()

    with pytest.raises(CrashBeforeOffsetCommit):
        consumer.consume_all(part, crash_after_db_commit_offset=1)

    # Offset 1 committed DB/alert but crashed before committing offset 2.
    assert part.committed_offset == 1
    assert len(consumer.events_by_key) == 2
    assert len(consumer.sent_alerts) == 2

    # Replay from uncommitted offset 1 must NOT duplicate events or alerts.
    consumer.consume_all(part)
    assert part.committed_offset == 2
    assert len(consumer.events_by_key) == 2
    assert len(consumer.sent_alerts) == 2
