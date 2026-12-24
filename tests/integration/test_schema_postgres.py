import os
from datetime import date
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from core.shared.db import create_engine, create_session_factory

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_PG_INTEGRATION") != "1",
    reason="Set RUN_PG_INTEGRATION=1 with a live PostgreSQL 16 database.",
)


async def test_pg_trgm_tables_and_indexes_exist() -> None:
    engine = create_engine()
    try:
        async with engine.connect() as conn:
            ext = await conn.scalar(
                text("SELECT extname FROM pg_extension WHERE extname = 'pg_trgm'")
            )
            assert ext == "pg_trgm"

            tables = set(
                (
                    await conn.scalars(
                        text(
                            "SELECT tablename FROM pg_tables "
                            "WHERE schemaname = 'public' AND tablename <> 'alembic_version'"
                        )
                    )
                ).all()
            )
            assert tables == {
                "entity_master",
                "entity_alias",
                "us_kr_group_map",
                "raw_ingest_queue",
                "market_events",
                "event_entity_links",
                "premarket_briefings",
                "premarket_briefing_snapshots",
                "batch_job_runs",
                "source_poll_status",
                "dlq_events",
                "insider_transactions",
                "institutional_holdings",
                "watchlists",
                "watchlist_items",
                "research_reports",
            }

            indexes = set(
                (
                    await conn.scalars(
                        text("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'")
                    )
                ).all()
            )
            for required_idx in (
                "uq_entity_master_cusip",
                "ix_raw_ingest_queue_pending",
                "ix_raw_ingest_queue_processing_lease",
                "ix_market_events_primary_published_id_desc",
                "ix_market_events_dart_corp_code",
                "uq_market_events_publish_seq",
                "ix_market_events_title_trgm",
                "ix_market_events_importance_tags_gin",
                "ix_event_entity_links_entity_published_event_desc",
                "uq_batch_job_runs_running",
                "ix_dlq_events_unprocessed_created_desc",
                "ix_insider_transactions_ticker_filing_desc",
                "ix_insider_transactions_entity_avail_desc",
                "ix_institutional_holdings_ticker_period_desc",
                "ix_institutional_holdings_cusip_avail_desc",
                "ix_institutional_holdings_inst_period",
                "ix_research_reports_kind_subject_created_desc",
            ):
                assert required_idx in indexes
    finally:
        await engine.dispose()


async def test_batch_job_running_uniqueness_and_queue_idempotency() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    target_date = date(2026, 12, 23)
    job_name = f"ci_smoke_{uuid4().hex[:8]}"
    source_event_id = f"evt_{uuid4().hex}"

    try:
        async with factory() as session:
            # 1. Queue idempotency via ON CONFLICT DO NOTHING
            insert_sql = text(
                """
                INSERT INTO raw_ingest_queue (source, source_event_id, payload_json, trace_id)
                VALUES (:source, :event_id, CAST(:payload AS jsonb), :trace_id)
                ON CONFLICT (source, source_event_id) DO NOTHING
                """
            )
            params = {
                "source": "dart",
                "event_id": source_event_id,
                "payload": '{"title":"smoke"}',
                "trace_id": str(uuid4()),
            }
            first = await session.execute(insert_sql, params)
            second = await session.execute(insert_sql, params)
            assert first.rowcount == 1
            assert second.rowcount == 0
            await session.execute(
                text("DELETE FROM raw_ingest_queue WHERE source_event_id = :event_id"),
                {"event_id": source_event_id},
            )
            await session.commit()

            # 2. Prevent duplicate RUNNING batch_job_runs for same (job_name, trade_date)
            run_sql = text(
                """
                INSERT INTO batch_job_runs (job_name, trade_date, status)
                VALUES (:job_name, :trade_date, 'RUNNING')
                """
            )
            await session.execute(run_sql, {"job_name": job_name, "trade_date": target_date})
            await session.commit()

            with pytest.raises(IntegrityError):
                await session.execute(run_sql, {"job_name": job_name, "trade_date": target_date})
                await session.flush()

            await session.rollback()
            await session.execute(
                text("DELETE FROM batch_job_runs WHERE job_name = :job_name"),
                {"job_name": job_name},
            )
            await session.commit()
    finally:
        await engine.dispose()
