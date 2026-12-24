import importlib.util
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select, text

from core.api.main import create_app
from core.batch.build_briefing import build_briefing_job
from core.batch.sync_master import sync_master_job
from core.processor.worker import process_one_batch
from core.shared.db import _default_session_factory, create_engine, create_session_factory
from core.shared.models import DlqEvent, MarketEvent, RawIngestQueue
from tests.unit.test_p2_p3_13f_mcp_itch_cache import (
    SAMPLE_13F_Q2_XML,
    SAMPLE_13F_Q3_NEW_HOLDINGS_XML,
    SAMPLE_13F_Q3_XML,
)

ROOT = Path(__file__).resolve().parents[2]

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_PG_INTEGRATION") != "1",
    reason="Set RUN_PG_INTEGRATION=1 with a live PostgreSQL database.",
)


async def _clean_all(factory) -> None:
    async with factory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE TABLE institutional_holdings, insider_transactions, "
                "event_entity_links, dlq_events, market_events, raw_ingest_queue, "
                "premarket_briefing_snapshots, premarket_briefings, batch_job_runs, "
                "source_poll_status, entity_alias, us_kr_group_map, entity_master "
                "RESTART IDENTITY CASCADE"
            )
        )


async def test_p2_13f_end_to_end_and_mcp_dispatcher() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    t_q2 = datetime(2026, 8, 14, 21, 0, tzinfo=UTC)
    t_q3 = datetime(2026, 11, 14, 21, 0, tzinfo=UTC)
    t_q3_add = datetime(2026, 11, 20, 21, 0, tzinfo=UTC)
    try:
        await _clean_all(factory)

        async with factory() as session, session.begin():
            await sync_master_job(
                session, datetime(2026, 12, 24).date(), fetch_remote_corp_codes=False
            )
            session.add_all(
                [
                    RawIngestQueue(
                        source="sec_13f",
                        source_event_id="13f-q2",
                        payload_json={
                            "accession_number": "13f-q2",
                            "form": "13F-HR",
                            "amendment_type": "ORIGINAL",
                            "institution_cik": "0001067983",
                            "institution_name": "Berkshire Hathaway Inc",
                            "period_of_report": "2026-06-30",
                            "filing_date": "2026-08-14",
                            "xml_url": "https://www.sec.gov/q2.xml",
                            "info_table_xml": SAMPLE_13F_Q2_XML,
                        },
                        trace_id=uuid4(),
                        ingested_at=t_q2,
                    ),
                    RawIngestQueue(
                        source="sec_13f",
                        source_event_id="13f-q3",
                        payload_json={
                            "accession_number": "13f-q3",
                            "form": "13F-HR",
                            "amendment_type": "ORIGINAL",
                            "institution_cik": "0001067983",
                            "institution_name": "Berkshire Hathaway Inc",
                            "period_of_report": "2026-09-30",
                            "filing_date": "2026-11-14",
                            "xml_url": "https://www.sec.gov/q3.xml",
                            "info_table_xml": SAMPLE_13F_Q3_XML,
                        },
                        trace_id=uuid4(),
                        ingested_at=t_q3,
                    ),
                    RawIngestQueue(
                        source="sec_13f",
                        source_event_id="13f-q3-add",
                        payload_json={
                            "accession_number": "13f-q3-add",
                            "form": "13F-HR/A",
                            "amendment_type": "NEW_HOLDINGS",
                            "institution_cik": "0001067983",
                            "institution_name": "Berkshire Hathaway Inc",
                            "period_of_report": "2026-09-30",
                            "filing_date": "2026-11-20",
                            "xml_url": "https://www.sec.gov/q3_add.xml",
                            "info_table_xml": SAMPLE_13F_Q3_NEW_HOLDINGS_XML,
                        },
                        trace_id=uuid4(),
                        ingested_at=t_q3_add,
                    ),
                ]
            )

        async with factory() as session, session.begin():
            stats = await process_one_batch(session, batch_size=10)
            assert stats == {"claimed": 3, "done": 3, "failed": 0}

        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            resp = await client.get(
                "/v1/stocks/AAPL/institutions", params={"as_of": t_q3_add.isoformat()}
            )
            assert resp.status_code == 200
            items = resp.json()["items"]
            assert len(items) == 2
            assert items[0]["qoq_shares_change"] == "20000.0000"
            assert items[0]["qoq_pct_change"] == "20.00"

            # Verify NEW_HOLDINGS added MSFT without deleting AAPL
            msft_resp = await client.get("/v1/stocks/MSFT/institutions")
            assert len(msft_resp.json()["items"]) == 1

            # Verify MCP dispatcher end-to-end against live FastAPI ASGI app
            spec = importlib.util.spec_from_file_location(
                "mcp_live", ROOT / "consumers" / "mcp-server" / "server.py"
            )
            assert spec is not None and spec.loader is not None
            mod = importlib.util.module_from_spec(spec)
            sys.modules["mcp_live"] = mod
            spec.loader.exec_module(mod)
            dispatcher = mod.McpToolDispatcher("http://testserver", client=client)
            env = await dispatcher.call_tool("get_institutional_holdings", {"ticker": "AAPL"})
            assert len(env["citations"]) == 2
            assert env["hold_reasons"]  # prior quarter missing on Q2 row
    finally:
        await engine.dispose()


async def test_p2_entitlements_ops_dlq_metrics_and_cache() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    td = datetime(2026, 12, 23, tzinfo=UTC).date()
    now = datetime(2026, 12, 22, 22, 0, tzinfo=UTC)
    try:
        await _clean_all(factory)

        async with factory() as session, session.begin():
            await sync_master_job(session, td, fetch_remote_corp_codes=False)
            session.add_all(
                [
                    RawIngestQueue(
                        source="kr_news",
                        source_event_id="ent_news_1",
                        payload_json={
                            "feed_name": "mk_stock",
                            "title": "삼성전자 뉴스 스니펫 테스트",
                            "summary": "제한 라이선스 스니펫 본문",
                            "link": "https://example.com/ent/1",
                            "published_iso": now.isoformat(),
                        },
                        trace_id=uuid4(),
                        ingested_at=now,
                    ),
                    RawIngestQueue(
                        source="dart",
                        source_event_id="bad_ops_dlq",
                        payload_json={"rcept_no": "bad_ops_dlq"},  # malformed
                        trace_id=uuid4(),
                        ingested_at=now,
                    ),
                ]
            )
        async with factory() as session, session.begin():
            stats = await process_one_batch(session, batch_size=10)
            assert stats == {"claimed": 2, "done": 1, "failed": 1}
        async with factory() as session, session.begin():
            await build_briefing_job(session, td)

        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            # Restricted tier redacts RSS snippet in /live and /stream and /briefings
            live_r = await client.get(
                "/v1/events/live", headers={"X-Entitlement-Tier": "restricted"}
            )
            assert live_r.status_code == 200
            ev = live_r.json()["items"][0]
            assert ev["summary_snippet"] is None
            assert ev["provenance_json"]["withheld_fields"] == ["summary_snippet"]

            sse_r = await client.get(
                "/v1/events/stream",
                headers={"Last-Event-ID": "0", "X-Entitlement-Tier": "restricted"},
                params={"max_events": 1},
            )
            assert '"summary_snippet": null' in sse_r.text

            # Cache HIT on immutable briefing snapshot ?version=1
            b1 = await client.get(f"/v1/briefings/premarket/{td.isoformat()}?version=1")
            b2 = await client.get(f"/v1/briefings/premarket/{td.isoformat()}?version=1")
            assert b1.headers.get("X-Cache") == "MISS"
            assert b2.headers.get("X-Cache") == "HIT"

            # Ops DLQ list + reprocess via API
            dlq_list = (await client.get("/v1/ops/dlq")).json()
            assert dlq_list["total_unprocessed"] == 1
            dlq_id = dlq_list["items"][0]["id"]
            reproc = await client.post(f"/v1/ops/dlq/{dlq_id}/reprocess")
            assert reproc.status_code == 200 and reproc.json()["requeued"] == 1

            # Prometheus /metrics endpoint
            metrics_resp = await client.get("/metrics")
            assert metrics_resp.status_code == 200
            assert "stock_intel_http_requests_total" in metrics_resp.text
            assert "stock_intel_queue_pending" in metrics_resp.text
            assert "stock_intel_dlq_unprocessed" in metrics_resp.text

        async with factory() as session:
            dlq_row = (await session.execute(select(DlqEvent))).scalar_one()
            assert dlq_row.reprocessed_at is not None
    finally:
        await engine.dispose()


async def test_p3_real_api_explain_uses_partial_index_and_index_only_scan() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    base_time = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    try:
        await _clean_all(factory)

        async with factory() as session, session.begin():
            await sync_master_job(
                session, datetime(2026, 12, 24).date(), fetch_remote_corp_codes=False
            )
            await session.execute(
                text(
                    """
                    INSERT INTO market_events (
                        event_kind, source, source_event_id, title,
                        published_at, ingested_at, importance_score, is_cluster_primary
                    )
                    SELECT
                        'KR_NEWS', 'kr_news', 'plan_' || g,
                        '뉴스 테스트 ' || g,
                        CAST(:base AS timestamptz) + (g || ' seconds')::interval,
                        CAST(:base AS timestamptz) + (g || ' seconds')::interval,
                        50, (g % 2 = 0)
                    FROM generate_series(1, 5000) AS g
                    """
                ),
                {"base": base_time},
            )
            await session.execute(
                text(
                    """
                    INSERT INTO event_entity_links (
                        event_id, entity_id, published_at, match_method, confidence
                    )
                    SELECT m.id, 1, m.published_at, 'EXACT_CODE', 1.0
                    FROM market_events m
                    WHERE m.id % 5 = 0
                    """
                )
            )
            await session.execute(text("ANALYZE market_events"))
            await session.execute(text("ANALYZE event_entity_links"))

        async with factory() as session:
            live_plan = "\n".join(
                str(r[0])
                for r in (
                    await session.execute(
                        text(
                            "EXPLAIN SELECT id, title, published_at FROM market_events "
                            "WHERE is_cluster_primary = true "
                            "ORDER BY published_at DESC, id DESC LIMIT 30"
                        )
                    )
                ).all()
            )
            assert "ix_market_events_primary_published_id_desc" in live_plan

            tl_plan = "\n".join(
                str(r[0])
                for r in (
                    await session.execute(
                        text(
                            "EXPLAIN SELECT event_id, published_at FROM event_entity_links "
                            "WHERE entity_id = 1 "
                            "ORDER BY published_at DESC, event_id DESC LIMIT 30"
                        )
                    )
                ).all()
            )
            assert "ix_event_entity_links_entity_published_event_desc" in tl_plan
            assert "Incremental Sort" not in tl_plan
            assert (await session.scalar(select(text("count(*)")).select_from(MarketEvent))) == 5000
    finally:
        await engine.dispose()
