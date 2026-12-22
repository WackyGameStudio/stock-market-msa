import asyncio
import os
from datetime import UTC, datetime
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy import select, text

from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.processor.dlq import reprocess_dlq
from core.processor.worker import MARKET_EVENTS_CHANNEL, process_one_batch
from core.shared.config import get_settings
from core.shared.db import create_engine, create_session_factory
from core.shared.models import (
    DlqEvent,
    EntityAlias,
    EntityMaster,
    EventEntityLink,
    MarketEvent,
    RawIngestQueue,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_PG_INTEGRATION") != "1",
    reason="Set RUN_PG_INTEGRATION=1 with a live PostgreSQL 16 database.",
)


async def _clean_tables(factory) -> None:
    async with factory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE TABLE event_entity_links, dlq_events, market_events, "
                "raw_ingest_queue, entity_alias, us_kr_group_map, entity_master "
                "RESTART IDENTITY CASCADE"
            )
        )


async def test_idempotency_dedup_correction_entity_links_and_source_filter() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    try:
        await _clean_tables(factory)

        # Seed entity_master + entity_alias
        async with factory() as session, session.begin():
            samsung = EntityMaster(
                entity_type="STOCK",
                market="KR",
                primary_code="005930",
                corp_code="00126380",
                name_ko="삼성전자",
                name_en="Samsung Electronics",
                bt2_group_id="kr_semiconductor_hbm",
                bt2_group_name="반도체/HBM",
            )
            group = EntityMaster(
                entity_type="GROUP",
                market="KR",
                primary_code="kr_semiconductor_hbm",
                name_ko="반도체/HBM",
            )
            session.add_all([samsung, group])
            await session.flush()
            session.add(
                EntityAlias(
                    entity_id=samsung.id,
                    alias_text="삼전",
                    alias_type="NAME",
                )
            )

        # Enqueue duplicate + DART original + DART correction + orphan correction + 2 similar news
        records = [
            RawQueueRecord(
                source="dart",
                source_event_id="20261223000100",
                payload_json={
                    "rcept_no": "20261223000100",
                    "corp_code": "00126380",
                    "corp_name": "삼성전자",
                    "stock_code": "005930",
                    "report_nm": "단일판매ㆍ공급계약체결",
                    "rcept_dt": "20261223",
                },
            ),
            RawQueueRecord(
                source="dart",
                source_event_id="20261223000100",  # duplicate queue entry
                payload_json={
                    "rcept_no": "20261223000100",
                    "corp_code": "00126380",
                    "corp_name": "삼성전자",
                    "stock_code": "005930",
                    "report_nm": "단일판매ㆍ공급계약체결",
                    "rcept_dt": "20261223",
                },
            ),
            RawQueueRecord(
                source="dart",
                source_event_id="20261223000200",
                payload_json={
                    "rcept_no": "20261223000200",
                    "corp_code": "00126380",
                    "corp_name": "삼성전자",
                    "stock_code": "005930",
                    "report_nm": "[기재정정] 단일판매ㆍ공급계약체결",
                    "rcept_dt": "20261223",
                },
            ),
            RawQueueRecord(
                source="dart",
                source_event_id="20261223000300",
                payload_json={
                    "rcept_no": "20261223000300",
                    "corp_code": "00126380",
                    "corp_name": "삼성전자",
                    "stock_code": "005930",
                    "report_nm": "[첨부정정] 분기보고서",
                    "rcept_dt": "20261223",
                },
            ),
            RawQueueRecord(
                source="kr_news",
                source_event_id="news_1",
                payload_json={
                    "feed_name": "mk_stock",
                    "title": "[속보] 삼전 4분기 영업이익 시장 예상치 상회",
                    "link": "https://example.com/1",
                    "published_iso": "2026-12-23T01:00:00+00:00",
                },
            ),
            RawQueueRecord(
                source="kr_news",
                source_event_id="news_2",
                payload_json={
                    "feed_name": "hankyung_finance",
                    "title": "삼전 4분기 영업이익 시장 예상치 상회(종합)",
                    "link": "https://example.com/2",
                    "published_iso": "2026-12-23T01:10:00+00:00",
                },
            ),
        ]
        async with factory() as session, session.begin():
            inserted = await enqueue_raw_events(session, records)
            assert inserted == 5

        # Process ONLY dart first (PROCESSOR_SOURCES filter)
        async with factory() as session, session.begin():
            stats = await process_one_batch(session, sources=("dart",), batch_size=20)
            assert stats == {"claimed": 3, "done": 3, "failed": 0}

        # kr_news rows must still be PENDING
        async with factory() as session:
            pending_news = await session.scalar(
                text(
                    "SELECT count(*) FROM raw_ingest_queue "
                    "WHERE source = 'kr_news' AND status = 'PENDING'"
                )
            )
            assert pending_news == 2

        # Now process kr_news
        async with factory() as session, session.begin():
            stats = await process_one_batch(session, sources=("kr_news",), batch_size=20)
            assert stats == {"claimed": 2, "done": 2, "failed": 0}

        # Verify DART correction linkage, orphan correction, entity links, and dedup cluster
        async with factory() as session:
            events = {
                row.source_event_id: row
                for row in (await session.execute(select(MarketEvent))).scalars().all()
            }
            orig = events["20261223000100"]
            corr = events["20261223000200"]
            orphan = events["20261223000300"]
            assert corr.is_correction is True
            assert corr.parent_event_id == orig.id
            assert orphan.is_correction is True
            assert orphan.parent_event_id is None

            # Similar news clustered with single primary
            news_rows = [row for row in events.values() if row.event_kind == "KR_NEWS"]
            assert len(news_rows) == 2
            assert news_rows[0].dedup_cluster_id == news_rows[1].dedup_cluster_id
            assert sorted(row.is_cluster_primary for row in news_rows) == [False, True]

            # Entity links exist with denormalized published_at
            links = (
                (
                    await session.execute(
                        select(EventEntityLink).where(EventEntityLink.event_id == orig.id)
                    )
                )
                .scalars()
                .all()
            )
            assert len(links) == 2
            assert all(link.published_at == orig.published_at for link in links)
    finally:
        await engine.dispose()


async def test_concurrent_skip_locked_consumes_disjoint_rows() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    try:
        await _clean_tables(factory)

        records = [
            RawQueueRecord(
                source="kr_news",
                source_event_id=f"conc_{i}",
                payload_json={
                    "feed_name": "test_feed",
                    "title": f"고유 헤드라인 번호 {i} 서로 다른 종목 테마 분석",
                    "link": f"https://example.com/conc/{i}",
                    "published_iso": datetime(2026, 12, 23, 1, i, tzinfo=UTC).isoformat(),
                },
            )
            for i in range(10)
        ]
        async with factory() as session, session.begin():
            assert await enqueue_raw_events(session, records) == 10

        async def worker_run() -> dict[str, int]:
            async with factory() as session, session.begin():
                return await process_one_batch(session, batch_size=5)

        res1, res2 = await asyncio.gather(worker_run(), worker_run())
        assert res1["claimed"] + res2["claimed"] == 10
        assert res1["done"] + res2["done"] == 10

        async with factory() as session:
            done_count = await session.scalar(
                text("SELECT count(*) FROM raw_ingest_queue WHERE status = 'DONE'")
            )
            assert done_count == 10
    finally:
        await engine.dispose()


async def test_dlq_isolation_reprocess_and_pg_notify() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    dsn = get_settings().database_url.replace("postgresql+asyncpg://", "postgresql://")
    listener_conn = await asyncpg.connect(dsn)
    notified: list[str] = []

    def _on_notify(_conn, _pid, _channel, payload: str) -> None:
        notified.append(payload)

    try:
        await _clean_tables(factory)
        await listener_conn.add_listener(MARKET_EVENTS_CHANNEL, _on_notify)

        bad_id = f"bad_{uuid4().hex[:6]}"
        good_id = "20261223000999"
        async with factory() as session, session.begin():
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="dart",
                        source_event_id=bad_id,
                        payload_json={"rcept_no": bad_id},  # missing report_nm & rcept_dt
                    ),
                    RawQueueRecord(
                        source="dart",
                        source_event_id=good_id,
                        payload_json={
                            "rcept_no": good_id,
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "report_nm": "영업(잠정)실적(공정공시)",
                            "rcept_dt": "20261223",
                        },
                    ),
                ],
            )

        async with factory() as session, session.begin():
            stats = await process_one_batch(session, batch_size=10)
            assert stats == {"claimed": 2, "done": 1, "failed": 1}

        # Give asyncpg listener a moment to receive committed NOTIFY
        await asyncio.sleep(0.1)
        assert len(notified) == 1
        assert notified[0].isdigit()

        async with factory() as session, session.begin():
            dlq_row = (await session.execute(select(DlqEvent))).scalar_one()
            assert dlq_row.error_type == "ValueError"
            assert dlq_row.reprocessed_at is None

            # Fix the bad payload and reprocess from DLQ
            bad_queue = await session.get(RawIngestQueue, dlq_row.raw_queue_id)
            assert bad_queue is not None
            bad_queue.payload_json = {
                "rcept_no": bad_id,
                "corp_code": "00126380",
                "corp_name": "삼성전자",
                "report_nm": "배당결정",
                "rcept_dt": "20261223",
            }
            requeued = await reprocess_dlq(session, dlq_id=dlq_row.id)
            assert requeued == 1

        async with factory() as session, session.begin():
            stats = await process_one_batch(session, batch_size=10)
            assert stats == {"claimed": 1, "done": 1, "failed": 0}

        async with factory() as session:
            total_events = await session.scalar(text("SELECT count(*) FROM market_events"))
            unprocessed_dlq = await session.scalar(
                text("SELECT count(*) FROM dlq_events WHERE reprocessed_at IS NULL")
            )
            assert total_events == 2
            assert unprocessed_dlq == 0
    finally:
        await listener_conn.remove_listener(MARKET_EVENTS_CHANNEL, _on_notify)
        await listener_conn.close()
        await engine.dispose()
