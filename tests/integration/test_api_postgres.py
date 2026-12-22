import json
import os
from datetime import UTC, date, datetime, timedelta

import httpx
import pytest
from sqlalchemy import text

from core.api.main import create_app
from core.batch.build_briefing import build_briefing_job
from core.batch.sync_master import sync_master_job
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.processor.worker import process_one_batch
from core.shared.db import _default_session_factory, create_engine, create_session_factory
from core.shared.models import BatchJobRun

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


async def test_all_six_api_endpoints_and_sse_replay() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    target_date = date.today()
    now = datetime.now(tz=UTC)

    try:
        await _clean_all(factory)

        # Seed master + events + briefing + batch run
        async with factory() as session, session.begin():
            await sync_master_job(
                session,
                target_date,
                corp_code_map={"005930": ("00126380", "삼성전자")},
                fetch_remote_corp_codes=False,
            )
            session.add(
                BatchJobRun(
                    job_name="sync_master",
                    trade_date=target_date,
                    status="SUCCESS",
                    rows_processed=10,
                )
            )
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261223001001",
                        payload_json={
                            "rcept_no": "20261223001001",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "stock_code": "005930",
                            "report_nm": "단일판매ㆍ공급계약체결",
                            "rcept_dt": target_date.strftime("%Y%m%d"),
                        },
                    ),
                    RawQueueRecord(
                        source="kr_news",
                        source_event_id="api_news_1",
                        payload_json={
                            "feed_name": "mk_stock",
                            "title": "[속보] 삼전 4분기 실적 서프라이즈 기대감 확대",
                            "link": "https://example.com/api/news1",
                            "published_iso": (now - timedelta(minutes=20)).isoformat(),
                        },
                    ),
                    RawQueueRecord(
                        source="kr_news",
                        source_event_id="api_news_2",
                        payload_json={
                            "feed_name": "hankyung_finance",
                            "title": "삼전 4분기 실적 서프라이즈 기대감 확대(종합)",
                            "link": "https://example.com/api/news2",
                            "published_iso": (now - timedelta(minutes=15)).isoformat(),
                        },
                    ),
                    RawQueueRecord(
                        source="sec_edgar",
                        source_event_id="0001045810-26-000888",
                        payload_json={
                            "accession_number": "0001045810-26-000888",
                            "form": "8-K",
                            "cik": "0001045810",
                            "ticker": "NVDA",
                            "company_name": "NVIDIA CORP",
                            "filing_date": target_date.isoformat(),
                            "primary_document": "nvda.htm",
                            "items": ["2.02"],
                        },
                    ),
                ],
            )
        async with factory() as session, session.begin():
            stats = await process_one_batch(session, batch_size=20)
            assert stats == {"claimed": 4, "done": 4, "failed": 0}
        async with factory() as session, session.begin():
            await build_briefing_job(session, target_date)

        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            # 1. GET /v1/health/pipeline
            health = await client.get("/v1/health/pipeline")
            assert health.status_code == 200
            assert "X-Trace-ID" in health.headers
            health_data = health.json()
            assert health_data["db"] == "ok"
            assert health_data["queue_pending"] == 0
            assert health_data["dlq_unprocessed"] == 0
            assert len(health_data["recent_batch_runs"]) == 1

            # 2. GET /v1/briefings/premarket/{trade_date}
            briefing = await client.get(f"/v1/briefings/premarket/{target_date.isoformat()}")
            assert briefing.status_code == 200
            assert briefing.json()["version"] == 1
            missing = await client.get("/v1/briefings/premarket/1999-01-01")
            assert missing.status_code == 404
            assert "trace_id" in missing.json()
            bad_date = await client.get("/v1/briefings/premarket/not-a-date")
            assert bad_date.status_code == 400

            # 3. GET /v1/events/live (Keyset pagination + include_duplicates)
            page1 = await client.get("/v1/events/live", params={"limit": 2})
            assert page1.status_code == 200
            p1 = page1.json()
            assert len(p1["items"]) == 2
            assert p1["has_more"] is True
            assert p1["next_cursor"] is not None

            page2 = await client.get(
                "/v1/events/live", params={"limit": 2, "cursor": p1["next_cursor"]}
            )
            p2 = page2.json()
            assert len(p2["items"]) == 1  # 3 primary events total (1 duplicate hidden)
            assert p2["has_more"] is False
            ids_p1 = {item["id"] for item in p1["items"]}
            ids_p2 = {item["id"] for item in p2["items"]}
            assert ids_p1.isdisjoint(ids_p2)

            with_dups = await client.get(
                "/v1/events/live", params={"limit": 10, "include_duplicates": "true"}
            )
            assert len(with_dups.json()["items"]) == 4

            # 4. GET /v1/stocks/005930/timeline (includes direct + group US/SEC)
            timeline = await client.get("/v1/stocks/005930/timeline")
            assert timeline.status_code == 200
            tl_kinds = {item["event_kind"] for item in timeline.json()["items"]}
            assert {"DART_FILING", "KR_NEWS", "SEC_8K"} <= tl_kinds

            # 5. GET /v1/entities/resolve (alias + stock code)
            by_alias = await client.get("/v1/entities/resolve", params={"q": "삼전"})
            assert by_alias.status_code == 200
            assert any(item["primary_code"] == "005930" for item in by_alias.json()["items"])

            by_code = await client.get("/v1/entities/resolve", params={"q": "005930"})
            assert by_code.status_code == 200
            assert by_code.json()["items"][0]["primary_code"] == "005930"

            # 6. GET /v1/events/stream (Last-Event-ID replay from DB)
            sse_resp = await client.get(
                "/v1/events/stream",
                headers={"Last-Event-ID": "0"},
                params={"max_events": 2},
            )
            assert sse_resp.status_code == 200
            assert "text/event-stream" in sse_resp.headers["content-type"]
            data_lines = [
                line[5:].strip() for line in sse_resp.text.splitlines() if line.startswith("data:")
            ]
            assert len(data_lines) == 2
            first_ev = json.loads(data_lines[0])
            assert "id" in first_ev and "title" in first_ev
    finally:
        await engine.dispose()
