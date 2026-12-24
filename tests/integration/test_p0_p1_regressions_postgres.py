import asyncio
import json
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select, text

from core.api.main import create_app
from core.api.sse_hub import EventStreamHub
from core.batch.build_briefing import IncompleteBriefingInputsError, build_briefing_job
from core.batch.runner import run_tracked_job
from core.batch.sec_edgar import CORE_US_WATCHLIST, sec_edgar_job
from core.batch.source_status import SourceCollectionError
from core.batch.sync_master import sync_master_job
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.processor.dart_linker import resolve_correction_chain
from core.processor.worker import process_one_batch
from core.shared.db import _default_session_factory, create_engine, create_session_factory
from core.shared.models import (
    BatchJobRun,
    EntityAlias,
    EntityMaster,
    EventEntityLink,
    MarketEvent,
    RawIngestQueue,
    SourcePollStatus,
    UsKrGroupMap,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_PG_INTEGRATION") != "1",
    reason="Set RUN_PG_INTEGRATION=1 with a live PostgreSQL database.",
)


async def _clean_all(factory) -> None:
    async with factory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE TABLE insider_transactions, event_entity_links, dlq_events, "
                "market_events, raw_ingest_queue, premarket_briefing_snapshots, "
                "premarket_briefings, batch_job_runs, source_poll_status, "
                "entity_alias, us_kr_group_map, entity_master "
                "RESTART IDENTITY CASCADE"
            )
        )


async def test_p0_sec_four_distinct_filings_never_collapsed_and_us16_master(tmp_path: Path) -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    td = date(2026, 12, 24)
    try:
        await _clean_all(factory)

        # 1. Empty theme map still loads ALL 16 US watchlist tickers!
        empty_map = tmp_path / "empty_map.json"
        empty_map.write_text(json.dumps({"version": "1.0", "mappings": []}), encoding="utf-8")
        async with factory() as session, session.begin():
            await sync_master_job(
                session,
                td,
                us_kr_map_path=empty_map,
                fetch_remote_corp_codes=False,
            )
        async with factory() as session:
            us_count = await session.scalar(
                text("SELECT count(*) FROM entity_master WHERE market = 'US'")
            )
            assert us_count == len(CORE_US_WATCHLIST) == 16

        # 2. Normal sync_master run twice preserves all 16 US entities + 6 KR theme links
        for _ in range(2):
            async with factory() as session, session.begin():
                await sync_master_job(session, td, fetch_remote_corp_codes=False)
        async with factory() as session:
            us_count = await session.scalar(
                text("SELECT count(*) FROM entity_master WHERE market = 'US'")
            )
            map_count = await session.scalar(select(text("count(*)")).select_from(UsKrGroupMap))
            assert us_count == 16
            assert map_count == 6

        # 3. 4 distinct SEC filings (NVDA/AAPL × 8-K/Form 4, same date) + MSFT/AMD
        records = [
            RawQueueRecord(
                source="sec_edgar",
                source_event_id="0001045810-26-100001",
                payload_json={
                    "accession_number": "0001045810-26-100001",
                    "form": "8-K",
                    "cik": "0001045810",
                    "ticker": "NVDA",
                    "filing_date": "2026-12-23",
                    "items": ["2.02"],
                },
            ),
            RawQueueRecord(
                source="sec_edgar",
                source_event_id="0001045810-26-100002",
                payload_json={
                    "accession_number": "0001045810-26-100002",
                    "form": "4",
                    "cik": "0001045810",
                    "ticker": "NVDA",
                    "filing_date": "2026-12-23",
                },
            ),
            RawQueueRecord(
                source="sec_edgar",
                source_event_id="0000320193-26-200001",
                payload_json={
                    "accession_number": "0000320193-26-200001",
                    "form": "8-K",
                    "cik": "0000320193",
                    "ticker": "AAPL",
                    "filing_date": "2026-12-23",
                    "items": ["2.02"],
                },
            ),
            RawQueueRecord(
                source="sec_edgar",
                source_event_id="0000320193-26-200002",
                payload_json={
                    "accession_number": "0000320193-26-200002",
                    "form": "4",
                    "cik": "0000320193",
                    "ticker": "AAPL",
                    "filing_date": "2026-12-23",
                },
            ),
            RawQueueRecord(
                source="sec_edgar",
                source_event_id="0000789019-26-300001",
                payload_json={
                    "accession_number": "0000789019-26-300001",
                    "form": "8-K",
                    "cik": "0000789019",
                    "ticker": "MSFT",
                    "filing_date": "2026-12-23",
                    "items": ["2.02"],
                },
            ),
            RawQueueRecord(
                source="sec_edgar",
                source_event_id="0000002488-26-400001",
                payload_json={
                    "accession_number": "0000002488-26-400001",
                    "form": "4",
                    "cik": "0000002488",
                    "ticker": "AMD",
                    "filing_date": "2026-12-23",
                },
            ),
        ]
        async with factory() as session, session.begin():
            await enqueue_raw_events(session, records)
        async with factory() as session, session.begin():
            stats = await process_one_batch(session, batch_size=20)
            assert stats == {"claimed": 6, "done": 6, "failed": 0}

        # Simulate stale misclassified primary=False row, then replay -> must self-heal to True!
        async with factory() as session, session.begin():
            await session.execute(
                text(
                    "UPDATE market_events SET is_cluster_primary = FALSE "
                    "WHERE source_event_id = '0000320193-26-200001'"
                )
            )
            await session.execute(
                text(
                    "UPDATE raw_ingest_queue SET status = 'PENDING' "
                    "WHERE source_event_id = '0000320193-26-200001'"
                )
            )
        async with factory() as session, session.begin():
            await process_one_batch(session, batch_size=5)

        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            live = await client.get("/v1/events/live", params={"limit": 20})
            assert live.status_code == 200
            items = live.json()["items"]
            acc_ids = {item["source_event_id"] for item in items}
            assert len(items) == 6
            assert {
                "0001045810-26-100001",
                "0001045810-26-100002",
                "0000320193-26-200001",
                "0000320193-26-200002",
                "0000789019-26-300001",
                "0000002488-26-400001",
            } == acc_ids

            # MSFT & AMD have direct US entity link and ZERO KR group links
            for code in ("MSFT", "AMD"):
                tl = await client.get(f"/v1/stocks/{code}/timeline")
                assert tl.status_code == 200
                assert tl.json()["market"] == "US"
                assert len(tl.json()["items"]) == 1
                ent_types = {e["entity_type"] for e in tl.json()["items"][0]["entities"]}
                assert ent_types == {"STOCK"}
    finally:
        await engine.dispose()


async def test_p0_dart_orphan_corrections_never_cycle_and_relink_on_late_original() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    try:
        await _clean_all(factory)

        # Enqueue 2 same-day orphan corrections WITHOUT original
        async with factory() as session, session.begin():
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261223000201",
                        payload_json={
                            "rcept_no": "20261223000201",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "report_nm": "[기재정정] 단일판매ㆍ공급계약체결",
                            "rcept_dt": "20261223",
                        },
                    ),
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261223000202",
                        payload_json={
                            "rcept_no": "20261223000202",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "report_nm": "[기재정정] 단일판매ㆍ공급계약체결",
                            "rcept_dt": "20261223",
                        },
                    ),
                ],
            )
        async with factory() as session, session.begin():
            await process_one_batch(session, batch_size=10)

        # Replay BOTH orphan corrections again — MUST NOT form 1 <-> 2 cycle!
        async with factory() as session, session.begin():
            await session.execute(text("UPDATE raw_ingest_queue SET status = 'PENDING'"))
        async with factory() as session, session.begin():
            await process_one_batch(session, batch_size=10)

        async with factory() as session:
            by_id = {
                r.source_event_id: r
                for r in (await session.execute(select(MarketEvent))).scalars().all()
            }
            c1 = by_id["20261223000201"]
            c2 = by_id["20261223000202"]
            assert c1.parent_event_id is None
            assert c1.linkage_status == "UNLINKED"
            assert c2.parent_event_id == c1.id
            assert c2.linkage_status == "UNLINKED"
            chain = await resolve_correction_chain(session, c2.id)
            assert chain == [c1.id, c2.id]

        # Now original arrives LATE -> both orphan corrections promoted to CONFIRMED!
        async with factory() as session, session.begin():
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261223000100",
                        payload_json={
                            "rcept_no": "20261223000100",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "report_nm": "단일판매ㆍ공급계약체결",
                            "rcept_dt": "20261223",
                        },
                    )
                ],
            )
        async with factory() as session, session.begin():
            await process_one_batch(session, batch_size=10)

        async with factory() as session:
            by_id = {
                r.source_event_id: r
                for r in (await session.execute(select(MarketEvent))).scalars().all()
            }
            orig = by_id["20261223000100"]
            c1 = by_id["20261223000201"]
            c2 = by_id["20261223000202"]
            assert c1.root_event_id == orig.id and c1.parent_event_id == orig.id
            assert c2.root_event_id == orig.id and c2.parent_event_id == c1.id
            assert c1.linkage_status == "CONFIRMED" and c2.linkage_status == "CONFIRMED"
            assert await resolve_correction_chain(session, c2.id) == [orig.id, c1.id, c2.id]
    finally:
        await engine.dispose()


async def test_p0_briefing_excludes_future_ingested_dart_and_preserves_snapshots() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    td = date(2026, 12, 23)
    morning_cutoff = datetime(2026, 12, 22, 23, 30, tzinfo=UTC)  # 2026-12-23 08:30 KST
    afternoon_ingested = datetime(2026, 12, 23, 5, 0, tzinfo=UTC)  # 2026-12-23 14:00 KST
    try:
        await _clean_all(factory)

        # Insert morning SEC event and afternoon-ingested DART event
        async with factory() as session, session.begin():
            session.add_all(
                [
                    MarketEvent(
                        event_kind="SEC_8K",
                        source="sec_edgar",
                        source_event_id="morning_sec",
                        title="[NVDA] Morning 8-K",
                        published_at=datetime(2026, 12, 22, 22, 0, tzinfo=UTC),
                        ingested_at=datetime(2026, 12, 22, 22, 10, tzinfo=UTC),
                        importance_score=90,
                        is_cluster_primary=True,
                    ),
                    MarketEvent(
                        event_kind="DART_FILING",
                        source="dart",
                        source_event_id="afternoon_dart",
                        title="[삼성전자] 오후 2시 공시",
                        published_at=datetime(
                            2026, 12, 22, 15, 0, tzinfo=UTC
                        ),  # date-only KST 00:00
                        ingested_at=afternoon_ingested,
                        importance_score=90,
                        is_cluster_primary=True,
                    ),
                ]
            )

        # Build briefing as of 08:30 KST -> afternoon DART MUST be excluded!
        async with factory() as session, session.begin():
            await build_briefing_job(session, td, as_of_at=morning_cutoff)

        # Build v2 with later cutoff -> afternoon DART included, v1 snapshot still readable!
        async with factory() as session, session.begin():
            await build_briefing_job(session, td, as_of_at=datetime(2026, 12, 23, 6, 0, tzinfo=UTC))

        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            v1 = (await client.get(f"/v1/briefings/premarket/{td.isoformat()}?version=1")).json()
            v2 = (await client.get(f"/v1/briefings/premarket/{td.isoformat()}")).json()
            assert v1["version"] == 1
            assert len(v1["dart_overnight_json"]) == 0
            assert v2["version"] == 2
            assert len(v2["dart_overnight_json"]) == 1

        # Pending queue row before cutoff blocks when require_queue_drained=True
        async with factory() as session, session.begin():
            session.add(
                RawIngestQueue(
                    source="sec_edgar",
                    source_event_id="pending_before_cutoff",
                    payload_json={},
                    status="PENDING",
                    trace_id=uuid4(),
                    ingested_at=morning_cutoff - timedelta(minutes=10),
                )
            )
        with pytest.raises(IncompleteBriefingInputsError):
            async with factory() as session, session.begin():
                await build_briefing_job(
                    session, td, as_of_at=morning_cutoff, require_queue_drained=True
                )
    finally:
        await engine.dispose()


async def test_p0_sec_total_503_failure_vs_empty_ok_health_reporting() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    td = date(2026, 12, 24)
    try:
        await _clean_all(factory)

        # 1. All 16 requests return 503 -> FAILED batch + degraded health (liveness=ok)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _req: httpx.Response(503, text="unavailable"))
        ) as bad_client:

            async def _run_bad(session, d: date):
                return await sec_edgar_job(
                    session, d, client=bad_client, request_spacing_seconds=0.0
                )

            with pytest.raises(SourceCollectionError):
                await run_tracked_job(factory, job_name="sec_edgar", trade_date=td, fn=_run_bad)

        async with factory() as session:
            run_row = (await session.execute(select(BatchJobRun))).scalar_one()
            poll_row = await session.get(SourcePollStatus, "sec_edgar")
            assert run_row.status == "FAILED"
            assert run_row.metrics_json["requests_failed"] == 16
            assert poll_row is not None
            assert poll_row.last_status == "FAILED"
            assert poll_row.last_success_at is None

        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            health = (await client.get("/v1/health/pipeline")).json()
            assert health["liveness"] == "ok"
            assert health["data_quality_status"] == "degraded"
            assert health["status"] == "degraded"
            assert health["sources"]["sec_edgar"]["last_status"] == "FAILED"

        # 2. All 16 return 200 OK empty -> SUCCESS, last_success_at set, last_event_ingested_at None
        empty_json = {"name": "EMPTY", "filings": {"recent": {"form": []}}}
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _req: httpx.Response(200, json=empty_json))
        ) as ok_client:

            async def _run_ok(session, d: date):
                return await sec_edgar_job(
                    session, d, client=ok_client, request_spacing_seconds=0.0
                )

            rows = await run_tracked_job(factory, job_name="sec_edgar", trade_date=td, fn=_run_ok)
            assert rows == 0

        async with factory() as session:
            poll_row = await session.get(SourcePollStatus, "sec_edgar")
            assert poll_row is not None
            assert poll_row.last_status == "OK"
            assert poll_row.last_success_at is not None
            assert poll_row.last_event_ingested_at is None
    finally:
        await engine.dispose()


async def test_p0_sse_paginated_replay_201_overflow_and_commit_order() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    base_time = datetime(2026, 12, 23, 0, 0, tzinfo=UTC)
    try:
        await _clean_all(factory)

        # Insert 205 events with contiguous publish_seq 1..205
        async with factory() as session, session.begin():
            for i in range(1, 206):
                session.add(
                    MarketEvent(
                        event_kind="KR_NEWS",
                        source="kr_news",
                        source_event_id=f"sse_{i}",
                        title=f"Event {i}",
                        published_at=base_time + timedelta(seconds=i),
                        ingested_at=base_time + timedelta(seconds=i),
                        importance_score=50,
                        is_cluster_primary=True,
                        publish_seq=i,
                    )
                )

        # Simulate out-of-order ID vs publish_seq (id=207 committed before id=206)
        async with factory() as session, session.begin():
            await session.execute(
                text(
                    "INSERT INTO market_events "
                    "(event_kind, source, source_event_id, title, published_at, ingested_at, "
                    "importance_score, is_cluster_primary, publish_seq) "
                    "VALUES "
                    "('KR_NEWS','kr_news','ooo_first','OOO First', :t1, :t1, 50, TRUE, 207),"
                    "('KR_NEWS','kr_news','ooo_second','OOO Second', :t2, :t2, 50, TRUE, 206)"
                ),
                {
                    "t1": base_time + timedelta(seconds=207),
                    "t2": base_time + timedelta(seconds=206),
                },
            )

        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            # Request replay after seq 4 -> 203 events (5..207) ALL returned, NOT truncated at 200!
            resp = await client.get(
                "/v1/events/stream",
                headers={"Last-Event-ID": "4"},
                params={"max_replay": 500},
            )
            assert resp.status_code == 200
            ids = [
                int(line[3:].strip()) for line in resp.text.splitlines() if line.startswith("id:")
            ]
            assert len(ids) == 203
            assert ids[0] == 5 and ids[-1] == 207

        # Verify hub overflow sets flag and emits resync_required
        hub = EventStreamHub("postgresql://unused", max_queue_size=4)
        q = hub.subscribe()
        for i in range(6):
            hub.publish(i)
        assert hub.consume_overflow(q) is True
        assert hub.consume_overflow(q) is False
    finally:
        await engine.dispose()


async def test_p0_stale_entity_links_removed_on_replay_and_concurrent_publish_seq() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    try:
        await _clean_all(factory)

        async with factory() as session, session.begin():
            samsung = EntityMaster(
                entity_type="STOCK",
                market="KR",
                primary_code="005930",
                name_ko="삼성전자",
            )
            session.add(samsung)
            await session.flush()
            alias = EntityAlias(entity_id=samsung.id, alias_text="삼전", alias_type="NAME")
            session.add(alias)
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="kr_news",
                        source_event_id="stale_link_1",
                        payload_json={
                            "feed_name": "mk_stock",
                            "title": "삼전 신공장 투자 발표",
                            "link": "https://example.com/stale/1",
                            "published_iso": "2026-12-23T01:00:00+00:00",
                        },
                    ),
                    RawQueueRecord(
                        source="kr_news",
                        source_event_id="stale_link_2",
                        payload_json={
                            "feed_name": "mk_stock",
                            "title": "글로벌 환율 동향 분석",
                            "link": "https://example.com/stale/2",
                            "published_iso": "2026-12-23T01:05:00+00:00",
                        },
                    ),
                ],
            )

        async def _run_one():
            async with factory() as s, s.begin():
                return await process_one_batch(s, batch_size=1)

        await asyncio.gather(_run_one(), _run_one())

        async with factory() as session:
            seqs = sorted((await session.scalars(select(MarketEvent.publish_seq))).all())
            assert len(seqs) == 2 and all(s is not None for s in seqs)
            assert seqs[0] < seqs[1]
            ev1 = (
                await session.execute(
                    select(MarketEvent).where(
                        MarketEvent.canonical_url == "https://example.com/stale/1"
                    )
                )
            ).scalar_one()
            links_before = (
                (
                    await session.execute(
                        select(EventEntityLink).where(EventEntityLink.event_id == ev1.id)
                    )
                )
                .scalars()
                .all()
            )
            assert len(links_before) == 1

        # Remove alias and replay -> stale link MUST be removed!
        async with factory() as session, session.begin():
            await session.execute(text("DELETE FROM entity_alias WHERE alias_text = '삼전'"))
            await session.execute(
                text(
                    "UPDATE raw_ingest_queue SET status = 'PENDING' "
                    "WHERE source_event_id = 'stale_link_1'"
                )
            )
        async with factory() as session, session.begin():
            await process_one_batch(session, batch_size=5)

        async with factory() as session:
            links_after = (
                (
                    await session.execute(
                        select(EventEntityLink).where(EventEntityLink.event_id == ev1.id)
                    )
                )
                .scalars()
                .all()
            )
            assert len(links_after) == 0
    finally:
        await engine.dispose()


async def test_p1_form4_xml_end_to_end_via_api() -> None:
    from tests.unit.test_p0_p1_form4_and_experiments import (
        AAPL_FORM4_ORIGINAL_XML,
        AAPL_FORM4_PARTIAL_AMENDMENT_XML,
    )

    engine = create_engine()
    factory = create_session_factory(engine)
    t0 = datetime(2026, 12, 21, 1, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 22, 1, 0, tzinfo=UTC)
    try:
        await _clean_all(factory)

        async with factory() as session, session.begin():
            await sync_master_job(session, date(2026, 12, 24), fetch_remote_corp_codes=False)
            session.add(
                RawIngestQueue(
                    source="sec_edgar",
                    source_event_id="0000320193-26-000001",
                    payload_json={
                        "accession_number": "0000320193-26-000001",
                        "form": "4",
                        "cik": "0000320193",
                        "ticker": "AAPL",
                        "filing_date": "2026-12-21",
                        "primary_document": "xslF345X05/orig.xml",
                        "form4_xml": AAPL_FORM4_ORIGINAL_XML,
                    },
                    trace_id=uuid4(),
                    ingested_at=t0,
                )
            )
            session.add(
                RawIngestQueue(
                    source="sec_edgar",
                    source_event_id="0000320193-26-000002",
                    payload_json={
                        "accession_number": "0000320193-26-000002",
                        "form": "4/A",
                        "amended_accession_number": "0000320193-26-000001",
                        "cik": "0000320193",
                        "ticker": "AAPL",
                        "filing_date": "2026-12-22",
                        "primary_document": "xslF345X05/amend.xml",
                        "form4_xml": AAPL_FORM4_PARTIAL_AMENDMENT_XML,
                    },
                    trace_id=uuid4(),
                    ingested_at=t1,
                )
            )
        async with factory() as session, session.begin():
            stats = await process_one_batch(session, batch_size=10)
            assert stats == {"claimed": 2, "done": 2, "failed": 0}

        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            before = (
                await client.get(
                    "/v1/stocks/AAPL/insiders",
                    params={"days": 365, "as_of": t0.isoformat()},
                )
            ).json()
            assert before["total_amount_status"] == "CONFIRMED"
            assert before["total_amount_usd"] == "350.000000"
            assert len(before["items"]) == 2

            after = (
                await client.get(
                    "/v1/stocks/AAPL/insiders",
                    params={"days": 365, "as_of": t1.isoformat()},
                )
            ).json()
            assert after["total_amount_status"] == "CONFIRMED"
            assert after["total_amount_usd"] == "370.000000"
            assert len(after["items"]) == 2
            assert any("xslF345X05" not in item["xml_url"] for item in after["items"])
    finally:
        await engine.dispose()
