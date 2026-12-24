"""PostgreSQL integration tests for Phase 1 data quality features."""

import os
from datetime import UTC, date, datetime, timedelta

import httpx
import pytest
from sqlalchemy import select, text

from core.api.main import create_app
from core.batch.dq_audit import (
    dq_audit_job,
    prune_old_batch_job_runs,
    prune_old_briefing_snapshots,
)
from core.batch.sync_master import deactivate_missing_kr_stocks, sync_master_job
from core.processor.normalizers.sec_13f_xml import persist_13f_holdings
from core.shared.db import _default_session_factory, create_engine, create_session_factory
from core.shared.models import (
    BatchJobRun,
    EntityMaster,
    InstitutionalHolding,
    MarketEvent,
    PremarketBriefing,
    PremarketBriefingSnapshot,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_PG_INTEGRATION") != "1",
    reason="Set RUN_PG_INTEGRATION=1 with a live PostgreSQL 16 database.",
)


async def _clean_all(factory) -> None:
    async with factory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE TABLE institutional_holdings, insider_transactions, "
                "event_entity_links, dlq_events, market_events, raw_ingest_queue, "
                "premarket_briefing_snapshots, premarket_briefings, batch_job_runs, "
                "entity_alias, us_kr_group_map, entity_master RESTART IDENTITY CASCADE"
            )
        )


async def test_entity_cusip_sync_13f_resolution_and_api_search() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    target_date = date(2026, 12, 24)
    try:
        await _clean_all(factory)
        async with factory() as session, session.begin():
            await sync_master_job(
                session,
                target_date,
                corp_code_map={"005930": ("00126380", "삼성전자")},
                fetch_remote_corp_codes=False,
            )

        async with factory() as session:
            qcom = (
                await session.execute(
                    select(EntityMaster).where(
                        EntityMaster.market == "US",
                        EntityMaster.primary_code == "QCOM",
                    )
                )
            ).scalar_one()
            assert qcom.cusip == "747525103"

        # QCOM (747525103) is NOT in DEFAULT_CUSIP_TICKER_MAP, so resolution must come from DB.
        info_xml = """<?xml version="1.0" encoding="UTF-8"?>
        <informationTable xmlns="http://www.sec.gov/edgar/document/thirteenf/informationtable">
          <infoTable>
            <nameOfIssuer>QUALCOMM INC</nameOfIssuer>
            <titleOfClass>COM</titleOfClass>
            <cusip>747525103</cusip>
            <value>500000</value>
            <shrsOrPrnAmt>
              <sshPrnamt>3000</sshPrnamt>
              <sshPrnamtType>SH</sshPrnamtType>
            </shrsOrPrnAmt>
          </infoTable>
        </informationTable>
        """
        now = datetime(2026, 12, 24, 1, 0, tzinfo=UTC)
        async with factory() as session, session.begin():
            ev = MarketEvent(
                event_kind="SEC_13F",
                source="sec_13f",
                source_event_id="0001067983-26-009999",
                title="[BERKSHIRE] 13F-HR",
                published_at=now,
                ingested_at=now,
                importance_score=70,
            )
            session.add(ev)
            await session.flush()

            inserted = await persist_13f_holdings(
                session,
                event_id=ev.id,
                payload={
                    "accession_number": "0001067983-26-009999",
                    "form": "13F-HR",
                    "amendment_type": "ORIGINAL",
                    "institution_cik": "0001067983",
                    "institution_name": "BERKSHIRE HATHAWAY",
                    "period_of_report": "2026-09-30",
                    "filing_date": "2026-11-14",
                    "xml_url": "https://www.sec.gov/Archives/edgar/data/1067983/test.xml",
                    "info_table_xml": info_xml,
                },
                available_at=now,
            )
            assert inserted == 1

        async with factory() as session:
            holding = (await session.execute(select(InstitutionalHolding))).scalar_one()
            assert holding.cusip == "747525103"
            assert holding.issuer_ticker == "QCOM"
            assert holding.entity_id == qcom.id

        # Verify /v1/entities/resolve finds entity by CUSIP and returns cusip field.
        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            resp = await client.get("/v1/entities/resolve", params={"q": "747525103"})
            assert resp.status_code == 200
            data = resp.json()
            assert len(data["items"]) == 1
            assert data["items"][0]["primary_code"] == "QCOM"
            assert data["items"][0]["cusip"] == "747525103"
    finally:
        await engine.dispose()


async def test_kr_delisting_guard_and_reactivation() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    target_date = date(2026, 12, 24)
    try:
        await _clean_all(factory)
        async with factory() as session, session.begin():
            for code, corp in (
                ("005930", "00126380"),
                ("000660", "00164779"),
                ("035420", "00266961"),
                ("999999", "99999999"),
            ):
                session.add(
                    EntityMaster(
                        entity_type="STOCK",
                        market="KR",
                        primary_code=code,
                        corp_code=corp,
                        name_ko=f"종목{code}",
                        is_active=True,
                    )
                )

        existing = {"005930", "000660", "035420", "999999"}

        # 1. Source count below min_source_count -> skips deactivation
        async with factory() as session, session.begin():
            deactivated = await deactivate_missing_kr_stocks(
                session,
                active_stock_codes={"005930"},
                existing_active_codes=existing,
                min_source_count=3,
                min_coverage_ratio=0.5,
            )
            assert deactivated == 0

        # 2. Coverage ratio below threshold -> skips deactivation
        async with factory() as session, session.begin():
            deactivated = await deactivate_missing_kr_stocks(
                session,
                active_stock_codes={"005930", "111111", "222222"},
                existing_active_codes=existing,
                min_source_count=3,
                min_coverage_ratio=0.75,
            )
            assert deactivated == 0

        # 3. Complete response missing 999999 -> deactivates 999999 only
        async with factory() as session, session.begin():
            deactivated = await deactivate_missing_kr_stocks(
                session,
                active_stock_codes={"005930", "000660", "035420"},
                existing_active_codes=existing,
                min_source_count=3,
                min_coverage_ratio=0.75,
            )
            assert deactivated == 1

        async with factory() as session:
            delisted = (
                await session.execute(
                    select(EntityMaster).where(
                        EntityMaster.market == "KR",
                        EntityMaster.primary_code == "999999",
                    )
                )
            ).scalar_one()
            assert delisted.is_active is False

        # 4. Reappearance via sync_master_job reactivates 999999
        async with factory() as session, session.begin():
            await sync_master_job(
                session,
                target_date,
                corp_code_map={"999999": ("99999999", "재상장종목")},
                fetch_remote_corp_codes=False,
            )
        async with factory() as session:
            relisted = (
                await session.execute(
                    select(EntityMaster).where(
                        EntityMaster.market == "KR",
                        EntityMaster.primary_code == "999999",
                    )
                )
            ).scalar_one()
            assert relisted.is_active is True
    finally:
        await engine.dispose()


async def test_dq_audit_retention_prunes_batch_runs_and_snapshots() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    now = datetime(2026, 12, 24, 9, 0, tzinfo=UTC)
    old_batch_ts = now - timedelta(days=120)
    recent_batch_ts = now - timedelta(days=10)
    old_snap_ts = now - timedelta(days=400)
    recent_snap_ts = now - timedelta(days=30)

    try:
        await _clean_all(factory)
        async with factory() as session, session.begin():
            session.add_all(
                [
                    BatchJobRun(
                        job_name="old_ok",
                        trade_date=date(2026, 8, 1),
                        status="SUCCESS",
                        started_at=old_batch_ts,
                        finished_at=old_batch_ts,
                    ),
                    BatchJobRun(
                        job_name="old_running",
                        trade_date=date(2026, 8, 1),
                        status="RUNNING",
                        started_at=old_batch_ts,
                    ),
                    BatchJobRun(
                        job_name="recent_ok",
                        trade_date=date(2026, 12, 14),
                        status="SUCCESS",
                        started_at=recent_batch_ts,
                        finished_at=recent_batch_ts,
                    ),
                ]
            )
            session.add(
                PremarketBriefing(
                    trade_date=date(2025, 11, 1),
                    us_macro_json={},
                    us_to_kr_themes_json=[],
                    dart_overnight_json=[],
                    news_clusters_json=[],
                    markdown_summary="# primary preserved",
                    version=1,
                    generated_at=old_snap_ts,
                )
            )
            session.add_all(
                [
                    PremarketBriefingSnapshot(
                        trade_date=date(2025, 11, 1),
                        version=1,
                        as_of_at=old_snap_ts,
                        us_macro_json={},
                        us_to_kr_themes_json=[],
                        dart_overnight_json=[],
                        news_clusters_json=[],
                        markdown_summary="# old snap",
                        generated_at=old_snap_ts,
                    ),
                    PremarketBriefingSnapshot(
                        trade_date=date(2026, 11, 24),
                        version=1,
                        as_of_at=recent_snap_ts,
                        us_macro_json={},
                        us_to_kr_themes_json=[],
                        dart_overnight_json=[],
                        news_clusters_json=[],
                        markdown_summary="# recent snap",
                        generated_at=recent_snap_ts,
                    ),
                ]
            )

        async with factory() as session, session.begin():
            assert await prune_old_batch_job_runs(session, retention_days=90, now=now) == 1
            assert await prune_old_briefing_snapshots(session, retention_days=365, now=now) == 1

        async with factory() as session:
            remaining_jobs = set((await session.scalars(select(BatchJobRun.job_name))).all())
            assert remaining_jobs == {"old_running", "recent_ok"}
            remaining_snaps = list((await session.scalars(select(PremarketBriefingSnapshot))).all())
            assert len(remaining_snaps) == 1
            assert remaining_snaps[0].trade_date == date(2026, 11, 24)
            # Primary premarket_briefings row is preserved indefinitely.
            primary = await session.get(PremarketBriefing, date(2025, 11, 1))
            assert primary is not None

        async with factory() as session, session.begin():
            total_pruned = await dq_audit_job(
                session,
                date(2026, 12, 24),
                retention_days=30,
                batch_runs_retention_days=90,
                snapshots_retention_days=365,
            )
            assert total_pruned == 0
    finally:
        await engine.dispose()
