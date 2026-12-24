import importlib.util
import os
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import text

from core.api.main import create_app
from core.batch.build_briefing import build_briefing_job
from core.batch.runner import run_tracked_job
from core.batch.source_status import SourceCollectionError
from core.batch.sync_master import sync_master_job
from core.batch.us_news import UsRssFeedSpec, us_news_job
from core.processor.worker import process_one_batch
from core.shared.config import get_settings
from core.shared.db import _default_session_factory, create_engine, create_session_factory
from core.shared.models import BatchJobRun, MarketEvent, RawIngestQueue, SourcePollStatus
from tests.unit.test_p0_p1_form4_and_experiments import AAPL_FORM4_ORIGINAL_XML
from tests.unit.test_p2_p3_13f_mcp_itch_cache import SAMPLE_13F_Q2_XML, SAMPLE_13F_Q3_XML

ROOT = Path(__file__).resolve().parents[2]

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_PG_INTEGRATION") != "1",
    reason="Set RUN_PG_INTEGRATION=1 with a live PostgreSQL database.",
)


async def _clean_all(factory) -> None:
    async with factory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE TABLE research_reports, watchlist_items, watchlists, "
                "institutional_holdings, insider_transactions, event_entity_links, "
                "dlq_events, market_events, raw_ingest_queue, "
                "premarket_briefing_snapshots, premarket_briefings, batch_job_runs, "
                "source_poll_status, entity_alias, us_kr_group_map, entity_master "
                "RESTART IDENTITY CASCADE"
            )
        )


async def test_hub_watchlists_dossier_reports_and_mcp_e2e() -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    t_now = datetime(2026, 12, 22, 1, 0, tzinfo=UTC)
    try:
        await _clean_all(factory)

        async with factory() as session, session.begin():
            await sync_master_job(session, date(2026, 12, 24), fetch_remote_corp_codes=False)
            session.add_all(
                [
                    RawIngestQueue(
                        source="sec_edgar",
                        source_event_id="0000320193-26-900001",
                        payload_json={
                            "accession_number": "0000320193-26-900001",
                            "form": "4",
                            "cik": "0000320193",
                            "ticker": "AAPL",
                            "filing_date": "2026-12-21",
                            "primary_document": "xslF345X05/aapl4.xml",
                            "form4_xml": AAPL_FORM4_ORIGINAL_XML,
                        },
                        trace_id=uuid4(),
                        ingested_at=t_now,
                    ),
                    RawIngestQueue(
                        source="sec_13f",
                        source_event_id="13f-hub-q2",
                        payload_json={
                            "accession_number": "13f-hub-q2",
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
                        ingested_at=datetime(2026, 8, 14, 21, 0, tzinfo=UTC),
                    ),
                    RawIngestQueue(
                        source="sec_13f",
                        source_event_id="13f-hub-q3",
                        payload_json={
                            "accession_number": "13f-hub-q3",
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
                        ingested_at=datetime(2026, 11, 14, 21, 0, tzinfo=UTC),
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
            # 1. Watchlist CRUD
            wl_resp = await client.post(
                "/v1/watchlists",
                json={"name": "Core", "description": "Daily focus", "is_default": True},
            )
            assert wl_resp.status_code == 201
            wl_id = wl_resp.json()["id"]

            add_aapl = await client.post(
                f"/v1/watchlists/{wl_id}/items",
                json={"code": "AAPL", "priority": 5, "alert_min_importance": 65},
            )
            assert add_aapl.status_code == 200
            add_kr = await client.post(
                f"/v1/watchlists/{wl_id}/items",
                json={"code": "005930", "priority": 4},
            )
            assert len(add_kr.json()["items"]) == 2

            dup_wl = await client.post("/v1/watchlists", json={"name": "Core"})
            assert dup_wl.status_code == 409

            rem = await client.delete(f"/v1/watchlists/{wl_id}/items/005930")
            assert len(rem.json()["items"]) == 1

            # 2. Single-call Stock Dossier (AAPL: US->KR group + Form 4 + 13F + citations)
            dossier_resp = await client.get(
                "/v1/reports/stocks/AAPL/dossier",
                params={"days": 365, "as_of": t_now.isoformat()},
            )
            assert dossier_resp.status_code == 200
            dossier = dossier_resp.json()
            assert dossier["market"] == "US"
            assert dossier["related_groups"][0]["kr_bt2_group_id"] == "kr_ai_cloud"
            assert dossier["insider_summary"]["total_amount_usd"] == "350.000000"
            assert len(dossier["institutional_holdings"]["items"]) == 2
            assert len(dossier["citations"]) >= 4
            assert "# [US:AAPL]" in dossier["markdown_summary"]

            # 3. Persist & retrieve Research Report
            rep_create = await client.post(
                "/v1/reports",
                json={
                    "report_kind": "STOCK_DOSSIER",
                    "subject_code": "AAPL",
                    "trade_date": "2026-12-22",
                    "title": "AAPL Daily Dossier",
                    "markdown_body": dossier["markdown_summary"],
                    "citations_json": dossier["citations"],
                    "author_app": "report-app",
                    "as_of_at": t_now.isoformat(),
                },
            )
            assert rep_create.status_code == 201
            rep_id = rep_create.json()["id"]
            rep_list = await client.get("/v1/reports", params={"subject_code": "AAPL"})
            assert rep_list.json()["items"][0]["id"] == rep_id
            rep_get = await client.get(f"/v1/reports/{rep_id}")
            assert rep_get.json()["author_app"] == "report-app"

            # 4. MCP new hub tools E2E against live ASGI app
            spec = importlib.util.spec_from_file_location(
                "mcp_hub_e2e", ROOT / "consumers" / "mcp-server" / "server.py"
            )
            assert spec is not None and spec.loader is not None
            mod = importlib.util.module_from_spec(spec)
            sys.modules["mcp_hub_e2e"] = mod
            spec.loader.exec_module(mod)
            dispatcher = mod.McpToolDispatcher("http://testserver", client=client)
            wl_env = await dispatcher.call_tool("list_watchlists")
            assert len(wl_env["data"]["items"]) == 1
            dos_env = await dispatcher.call_tool(
                "get_stock_dossier", {"code": "AAPL", "days": 365, "as_of": t_now.isoformat()}
            )
            assert dos_env["data"]["primary_code"] == "AAPL"
            assert dos_env["citations"]
    finally:
        await engine.dispose()


async def test_monday_briefing_includes_friday_dart_us_news_failure_and_ops_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_engine()
    factory = create_session_factory(engine)
    monday = date(2026, 12, 28)
    friday_after_hours = datetime(2026, 12, 25, 7, 30, tzinfo=UTC)  # Fri 16:30 KST
    try:
        await _clean_all(factory)

        # 1. Monday briefing picks up Friday after-hours DART disclosure!
        async with factory() as session, session.begin():
            session.add(
                MarketEvent(
                    event_kind="DART_FILING",
                    source="dart",
                    source_event_id="fri_dart_1",
                    title="[삼성전자] 금요일 장후 공시",
                    published_at=friday_after_hours,
                    ingested_at=friday_after_hours,
                    importance_score=90,
                    is_cluster_primary=True,
                )
            )
            await session.flush()
            await build_briefing_job(session, monday)

        # 2. us_news total failure marks batch FAILED & SourcePollStatus FAILED
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _req: httpx.Response(503))
        ) as bad_client:

            async def _run_us(session, td: date):
                return await us_news_job(
                    session,
                    td,
                    client=bad_client,
                    feeds=(UsRssFeedSpec("f1", "https://bad.example/rss"),),
                )

            with pytest.raises(SourceCollectionError):
                await run_tracked_job(factory, job_name="us_news", trade_date=monday, fn=_run_us)

        # 3. Malformed row for DLQ ops token auth check
        async with factory() as session, session.begin():
            session.add(
                RawIngestQueue(
                    source="dart",
                    source_event_id="ops_auth_bad",
                    payload_json={"rcept_no": "ops_auth_bad"},
                    trace_id=uuid4(),
                )
            )
        async with factory() as session, session.begin():
            await process_one_batch(session, batch_size=5)

        monkeypatch.setenv("OPS_ADMIN_TOKEN", "secret-ops-token")
        get_settings.cache_clear()

        app = create_app()
        app.state.session_factory = factory
        app.state.sse_hub = None
        _default_session_factory.cache_clear()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            b = (await client.get(f"/v1/briefings/premarket/{monday.isoformat()}")).json()
            assert len(b["dart_overnight_json"]) == 1
            assert b["input_status_json"]["prev_trading_day"] == "2026-12-25"

            dlq_id = (await client.get("/v1/ops/dlq")).json()["items"][0]["id"]
            denied = await client.post(f"/v1/ops/dlq/{dlq_id}/reprocess")
            assert denied.status_code == 403
            allowed = await client.post(
                f"/v1/ops/dlq/{dlq_id}/reprocess",
                headers={"X-Ops-Token": "secret-ops-token"},
            )
            assert allowed.status_code == 200 and allowed.json()["requeued"] == 1

        async with factory() as session:
            poll = await session.get(SourcePollStatus, "us_news")
            assert poll is not None and poll.last_status == "FAILED"
            run = (
                await session.execute(
                    text("SELECT status FROM batch_job_runs WHERE job_name = 'us_news'")
                )
            ).scalar_one()
            assert run == "FAILED"
            _ = BatchJobRun
    finally:
        get_settings.cache_clear()
        await engine.dispose()
