import os
from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from core.batch.build_briefing import build_briefing_job
from core.batch.dq_audit import compute_dq_report, prune_done_queue_rows
from core.batch.runner import DuplicateBatchRunError, run_tracked_job
from core.batch.sync_master import sync_master_job
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.processor.worker import process_one_batch
from core.shared.db import create_engine, create_session_factory
from core.shared.models import (
    BatchJobRun,
    EntityMaster,
    EventEntityLink,
    MarketEvent,
    PremarketBriefing,
    RawIngestQueue,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_PG_INTEGRATION") != "1",
    reason="Set RUN_PG_INTEGRATION=1 with a live PostgreSQL 16 database.",
)


async def _clean_all(factory) -> None:
    async with factory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE TABLE event_entity_links, dlq_events, market_events, "
                "raw_ingest_queue, premarket_briefings, batch_job_runs, "
                "entity_alias, us_kr_group_map, entity_master "
                "RESTART IDENTITY CASCADE"
            )
        )


async def test_sync_master_sec_mapping_and_idempotent_briefing() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    target_date = date(2026, 12, 24)

    try:
        await _clean_all(factory)

        # 1. sync_master run twice must be idempotent
        for _ in range(2):
            async with factory() as session, session.begin():
                await sync_master_job(
                    session,
                    target_date,
                    corp_code_map={"005930": ("00126380", "삼성전자")},
                    fetch_remote_corp_codes=False,
                )

        async with factory() as session:
            samsung = (
                await session.execute(
                    select(EntityMaster).where(
                        EntityMaster.market == "KR",
                        EntityMaster.primary_code == "005930",
                    )
                )
            ).scalar_one()
            assert samsung.corp_code == "00126380"
            nvda = (
                await session.execute(
                    select(EntityMaster).where(
                        EntityMaster.market == "US",
                        EntityMaster.primary_code == "NVDA",
                    )
                )
            ).scalar_one()
            assert nvda.cik == "0001045810"

        # 2. Process SEC 8-K for NVDA -> auto-link to KR group via US_KR_MAP
        async with factory() as session, session.begin():
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="sec_edgar",
                        source_event_id="0001045810-26-000500",
                        payload_json={
                            "accession_number": "0001045810-26-000500",
                            "form": "8-K",
                            "cik": "0001045810",
                            "ticker": "NVDA",
                            "company_name": "NVIDIA CORP",
                            "filing_date": "2026-12-23",
                            "primary_document": "nvda.htm",
                            "items": ["2.02"],
                        },
                    ),
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261223000777",
                        payload_json={
                            "rcept_no": "20261223000777",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "stock_code": "005930",
                            "report_nm": "단일판매ㆍ공급계약체결",
                            "rcept_dt": "20261223",
                        },
                    ),
                ],
            )
            # Pin ingested_at before target_date 08:30 KST cutoff (independent of wall clock).
            await session.execute(
                text("UPDATE raw_ingest_queue SET ingested_at = '2026-12-23T22:00:00+00:00'")
            )
        async with factory() as session, session.begin():
            stats = await process_one_batch(session, batch_size=20)
            assert stats == {"claimed": 2, "done": 2, "failed": 0}

        async with factory() as session:
            sec_event = (
                await session.execute(select(MarketEvent).where(MarketEvent.event_kind == "SEC_8K"))
            ).scalar_one()
            links = (
                await session.execute(
                    select(EventEntityLink, EntityMaster.primary_code)
                    .join(EntityMaster, EntityMaster.id == EventEntityLink.entity_id)
                    .where(EventEntityLink.event_id == sec_event.id)
                )
            ).all()
            link_methods = {code: link.match_method for link, code in links}
            assert "NVDA" in link_methods
            assert link_methods["kr_semiconductor_hbm"] == "US_KR_MAP"

        # 3. build_briefing twice for same trade_date keeps version=1 and identical markdown
        rows_1 = await run_tracked_job(
            factory,
            job_name="build_briefing",
            trade_date=target_date,
            fn=build_briefing_job,
        )
        rows_2 = await run_tracked_job(
            factory,
            job_name="build_briefing",
            trade_date=target_date,
            fn=build_briefing_job,
        )
        assert rows_1 == rows_2 and rows_1 >= 1

        async with factory() as session:
            briefing = await session.get(PremarketBriefing, target_date)
            assert briefing is not None
            assert briefing.version == 1
            assert "반도체/HBM" in briefing.markdown_summary
            assert "단일판매" in briefing.markdown_summary

            runs = (
                (
                    await session.execute(
                        select(BatchJobRun).where(
                            BatchJobRun.job_name == "build_briefing",
                            BatchJobRun.trade_date == target_date,
                        )
                    )
                )
                .scalars()
                .all()
            )
            assert len(runs) == 2
            assert all(r.status == "SUCCESS" for r in runs)
    finally:
        await engine.dispose()


async def test_duplicate_running_batch_blocked_and_dq_prune() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    target_date = date(2026, 12, 24)

    try:
        await _clean_all(factory)

        # Duplicate RUNNING guard via run_tracked_job
        async with factory() as session, session.begin():
            session.add(
                BatchJobRun(
                    job_name="dq_audit",
                    trade_date=target_date,
                    status="RUNNING",
                )
            )

        with pytest.raises(DuplicateBatchRunError):
            await run_tracked_job(
                factory,
                job_name="dq_audit",
                trade_date=target_date,
                fn=lambda _s, _d: _noop(),
            )

        # Prune deletes only DONE older than 30 days
        now = datetime(2026, 12, 24, 7, 0, tzinfo=UTC)
        old_time = now - timedelta(days=45)
        recent_time = now - timedelta(days=5)

        async with factory() as session, session.begin():
            session.add_all(
                [
                    RawIngestQueue(
                        source="kr_news",
                        source_event_id="old_done",
                        payload_json={},
                        status="DONE",
                        trace_id=uuid4(),
                        ingested_at=old_time,
                        processed_at=old_time,
                    ),
                    RawIngestQueue(
                        source="kr_news",
                        source_event_id="recent_done",
                        payload_json={},
                        status="DONE",
                        trace_id=uuid4(),
                        ingested_at=recent_time,
                        processed_at=recent_time,
                    ),
                    RawIngestQueue(
                        source="kr_news",
                        source_event_id="old_pending",
                        payload_json={},
                        status="PENDING",
                        trace_id=uuid4(),
                        ingested_at=old_time,
                        processed_at=None,
                    ),
                ]
            )

        async with factory() as session, session.begin():
            pruned = await prune_done_queue_rows(session, retention_days=30, now=now)
            assert pruned == 1
            report = await compute_dq_report(session, target_date)
            assert report["queue_pending"] == 1

        async with factory() as session:
            remaining = set((await session.scalars(select(RawIngestQueue.source_event_id))).all())
            assert remaining == {"recent_done", "old_pending"}
    finally:
        await engine.dispose()


async def _noop() -> int:
    return 0
