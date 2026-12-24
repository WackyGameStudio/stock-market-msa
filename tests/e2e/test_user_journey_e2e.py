"""Layer A — Multi-process real-user journey E2E test.

Spins up REAL local TCP subprocesses against PostgreSQL (no ASGITransport mocks):
  - Mock Telegram Bot API HTTP server (handles sendMessage + getUpdates)
  - Real uvicorn core-api WITH PostgreSQL LISTEN/NOTIFY SSE enabled
  - Real processor-enricher worker
  - Real consumer-mcp HTTP JSON-RPC server
  - Real consumer-bot (alert-bot) connected to core-api SSE & mock Telegram

Exercises the full daily user workflow end-to-end.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import func, select, text

from core.batch.build_briefing import build_briefing_job
from core.batch.sync_master import sync_master_job
from core.collectors.queue_writer import RawQueueRecord, enqueue_raw_events
from core.shared.db import create_engine, create_session_factory
from core.shared.models import DlqEvent, RawIngestQueue
from tests.unit.test_p0_p1_form4_and_experiments import AAPL_FORM4_ORIGINAL_XML
from tests.unit.test_p2_p3_13f_mcp_itch_cache import SAMPLE_13F_Q2_XML, SAMPLE_13F_Q3_XML

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.skipif(
    os.getenv("RUN_PG_INTEGRATION") != "1",
    reason="Set RUN_PG_INTEGRATION=1 with a live PostgreSQL database.",
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class _MockTelegramServer:
    """Minimal asyncio HTTP mock for Telegram sendMessage and getUpdates."""

    def __init__(self) -> None:
        self.sent_messages: list[dict] = []
        self.updates: list[dict] = []
        self._server: asyncio.Server | None = None
        self.port: int = 0

    def enqueue_update(self, update_id: int, chat_id: int, text_msg: str) -> None:
        self.updates.append(
            {
                "update_id": update_id,
                "message": {"chat": {"id": chat_id}, "text": text_msg},
            }
        )

    async def start(self) -> None:
        self.port = _free_port()
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", self.port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            raw_hdr = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5.0)
            lines = raw_hdr.decode("latin-1").split("\r\n")
            method, raw_path, *_ = lines[0].split(" ")
            content_len = 0
            for hdr in lines[1:]:
                if hdr.lower().startswith("content-length:"):
                    content_len = int(hdr.split(":", 1)[1].strip())
                    break
            body = (
                await asyncio.wait_for(reader.readexactly(content_len), timeout=5.0)
                if content_len > 0
                else b""
            )

            parsed = urlparse(raw_path)
            if method == "POST" and parsed.path.endswith("/sendMessage"):
                msg = json.loads(body.decode("utf-8"))
                self.sent_messages.append(msg)
                resp_obj = {"ok": True, "result": {"message_id": len(self.sent_messages)}}
            elif method == "GET" and parsed.path.endswith("/getUpdates"):
                qs = parse_qs(parsed.query)
                offset_vals = qs.get("offset")
                offset = int(offset_vals[0]) if offset_vals else 0
                pending = [u for u in self.updates if u["update_id"] >= offset]
                if not pending:
                    await asyncio.sleep(0.25)
                resp_obj = {"ok": True, "result": pending}
            else:
                resp_obj = {"ok": False, "description": "not found"}

            payload = json.dumps(resp_obj, ensure_ascii=False).encode("utf-8")
            response = (
                f"HTTP/1.1 200 OK\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(payload)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("latin-1") + payload
            writer.write(response)
            await writer.drain()
        except Exception:
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass


async def _wait_for_http(url: str, *, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    async with httpx.AsyncClient() as client:
        while time.monotonic() < deadline:
            try:
                resp = await client.get(url, timeout=2.0)
                if resp.status_code == 200:
                    return
            except Exception:
                pass
            await asyncio.sleep(0.2)
    raise AssertionError(f"Service did not become healthy in {timeout}s: {url}")


async def _wait_for_queue_drained(factory, *, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        async with factory() as session:
            pending = int(
                await session.scalar(
                    select(func.count(RawIngestQueue.id)).where(
                        RawIngestQueue.status.in_(("PENDING", "PROCESSING"))
                    )
                )
                or 0
            )
        if pending == 0:
            return
        await asyncio.sleep(0.2)
    raise AssertionError("Queue was not drained by processor-enricher within timeout")


async def _wait_for_message(
    tg: _MockTelegramServer,
    predicate,
    *,
    timeout: float = 20.0,
) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for msg in tg.sent_messages:
            if predicate(msg):
                return msg
        await asyncio.sleep(0.2)
    raise AssertionError(f"Expected Telegram message not received. Got: {tg.sent_messages}")


def _terminate_proc(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


async def test_full_real_user_journey_multiprocess(tmp_path: Path) -> None:
    db_url = os.environ["DATABASE_URL"]
    engine = create_engine(db_url)
    factory = create_session_factory(engine)
    today_kst = (datetime.now(tz=UTC) + timedelta(hours=9)).date()
    ops_secret = "e2e-ops-secret"

    api_port = _free_port()
    mcp_port = _free_port()
    api_url = f"http://127.0.0.1:{api_port}"
    mcp_url = f"http://127.0.0.1:{mcp_port}"
    tg = _MockTelegramServer()

    procs: list[subprocess.Popen] = []
    try:
        # Clean DB completely before journey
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

        # 1. Seed master + historical DART/Form4/13F filings
        async with factory() as session, session.begin():
            await sync_master_job(
                session,
                today_kst,
                corp_code_map={"005930": ("00126380", "삼성전자")},
                fetch_remote_corp_codes=False,
            )
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="sec_edgar",
                        source_event_id="0000320193-26-880001",
                        payload_json={
                            "accession_number": "0000320193-26-880001",
                            "form": "4",
                            "cik": "0000320193",
                            "ticker": "AAPL",
                            "company_name": "Apple Inc.",
                            "filing_date": "2026-12-20",
                            "primary_document": "xslF345X05/form4.xml",
                            "xml_url": "https://www.sec.gov/Archives/edgar/data/320193/form4.xml",
                            "form4_xml": AAPL_FORM4_ORIGINAL_XML,
                        },
                        trace_id=uuid4(),
                    ),
                    RawQueueRecord(
                        source="sec_13f",
                        source_event_id="0001067983-26-880002",
                        payload_json={
                            "accession_number": "0001067983-26-880002",
                            "form": "13F-HR",
                            "amendment_type": "ORIGINAL",
                            "institution_cik": "0001067983",
                            "institution_name": "BERKSHIRE HATHAWAY",
                            "period_of_report": "2026-06-30",
                            "filing_date": "2026-08-14",
                            "xml_url": "https://www.sec.gov/Archives/edgar/data/1067983/q2.xml",
                            "info_table_xml": SAMPLE_13F_Q2_XML,
                        },
                        trace_id=uuid4(),
                    ),
                    RawQueueRecord(
                        source="sec_13f",
                        source_event_id="0001067983-26-880003",
                        payload_json={
                            "accession_number": "0001067983-26-880003",
                            "form": "13F-HR",
                            "amendment_type": "ORIGINAL",
                            "institution_cik": "0001067983",
                            "institution_name": "BERKSHIRE HATHAWAY",
                            "period_of_report": "2026-09-30",
                            "filing_date": "2026-11-14",
                            "xml_url": "https://www.sec.gov/Archives/edgar/data/1067983/q3.xml",
                            "info_table_xml": SAMPLE_13F_Q3_XML,
                        },
                        trace_id=uuid4(),
                    ),
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261224000001",
                        payload_json={
                            "rcept_no": "20261224000001",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "stock_code": "005930",
                            "report_nm": "단일판매ㆍ공급계약체결",
                            "rcept_dt": today_kst.strftime("%Y%m%d"),
                        },
                        trace_id=uuid4(),
                    ),
                ],
            )
            # Pin initial items before morning briefing window cutoff
            await session.execute(
                text(
                    "UPDATE raw_ingest_queue SET ingested_at = "
                    "CAST(:ts AS timestamptz) - INTERVAL '2 hours'"
                ),
                {"ts": datetime.combine(today_kst, datetime.min.time(), tzinfo=UTC)},
            )

        # Start mock Telegram HTTP server
        await tg.start()

        base_env = {**os.environ, "DATABASE_URL": db_url, "LOG_LEVEL": "WARNING"}

        # Start real processor-enricher worker
        worker_env = {**base_env, "PROCESSOR_POLL_INTERVAL_SECONDS": "0.2"}
        procs.append(
            subprocess.Popen(
                [sys.executable, "-m", "core.processor.worker"],
                cwd=str(ROOT),
                env=worker_env,
            )
        )

        # Start real core-api WITH PostgreSQL LISTEN/NOTIFY SSE enabled
        api_env = {**base_env, "OPS_ADMIN_TOKEN": ops_secret}
        api_env.pop("DISABLE_SSE_LISTENER", None)
        procs.append(
            subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "core.api.main:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(api_port),
                ],
                cwd=str(ROOT),
                env=api_env,
            )
        )

        # Wait for processor to drain seeded rows and API to come up
        await _wait_for_queue_drained(factory, timeout=20.0)
        await _wait_for_http(f"{api_url}/v1/health/pipeline", timeout=20.0)

        # Build premarket briefing for today
        async with factory() as session, session.begin():
            await build_briefing_job(
                session,
                today_kst,
                macro_snapshot={"as_of": today_kst.isoformat(), "status": "ok", "symbols": {}},
                fetch_live_macro=False,
            )

        # Register watchlist via real core-api HTTP BEFORE starting alert-bot
        async with httpx.AsyncClient(base_url=api_url, timeout=10.0) as client:
            wl_resp = await client.post(
                "/v1/watchlists",
                json={"name": "Core", "description": "E2E Watchlist", "is_default": True},
            )
            assert wl_resp.status_code == 201
            wl_id = wl_resp.json()["id"]
            item_resp = await client.post(
                f"/v1/watchlists/{wl_id}/items",
                json={"code": "005930", "priority": 5, "alert_min_importance": 35},
            )
            assert item_resp.status_code == 200

        # Start real consumer-mcp HTTP server
        mcp_env = {**base_env, "CORE_API_URL": api_url}
        procs.append(
            subprocess.Popen(
                [
                    sys.executable,
                    str(ROOT / "consumers" / "mcp-server" / "server.py"),
                    "--http",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(mcp_port),
                ],
                cwd=str(ROOT),
                env=mcp_env,
            )
        )
        await _wait_for_http(f"{mcp_url}/health", timeout=15.0)

        # Start real alert-bot connected to live SSE & mock Telegram
        state_file = tmp_path / "alert_bot_cp.json"
        bot_env = {
            **base_env,
            "CORE_API_URL": api_url,
            "ALERT_CHANNEL": "telegram",
            "ALERT_STATE_PATH": str(state_file),
            "ALERT_EVENT_KINDS": "DART_FILING,SEC_8K,SEC_FORM4",
            "ALERT_MIN_IMPORTANCE": "70",
            "ALERT_COOLDOWN_SECONDS": "300",
            "TELEGRAM_API_BASE_URL": f"http://127.0.0.1:{tg.port}",
            "TELEGRAM_BOT_TOKEN": "e2e-token",
            "TELEGRAM_CHAT_ID": "777",
            "TELEGRAM_ALLOWED_CHAT_IDS": "777",
            "TELEGRAM_COMMANDS_ENABLED": "true",
        }
        procs.append(
            subprocess.Popen(
                [sys.executable, str(ROOT / "consumers" / "alert-bot" / "main.py")],
                cwd=str(ROOT),
                env=bot_env,
            )
        )
        # Allow SSE subscription + LISTEN/NOTIFY setup to settle
        await asyncio.sleep(1.5)

        # 2. Live push journey: score 40 (< global 70, >= watchlist 35) -> delivered via SSE!
        async with factory() as session, session.begin():
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261224000101",
                        payload_json={
                            "rcept_no": "20261224000101",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "stock_code": "005930",
                            "report_nm": "주주총회소집공고",
                            "rcept_dt": today_kst.strftime("%Y%m%d"),
                        },
                        trace_id=uuid4(),
                    ),
                ],
            )
        wl_alert = await _wait_for_message(
            tg,
            lambda m: "⭐ [관심: 005930]" in m.get("text", "") and "주주총회소집공고" in m["text"],
            timeout=20.0,
        )
        assert str(wl_alert["chat_id"]) == "777"

        # Second non-correction filing -> suppressed by 300s cooldown
        async with factory() as session, session.begin():
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261224000102",
                        payload_json={
                            "rcept_no": "20261224000102",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "stock_code": "005930",
                            "report_nm": "임시주주총회안내",
                            "rcept_dt": today_kst.strftime("%Y%m%d"),
                        },
                        trace_id=uuid4(),
                    ),
                ],
            )
        await _wait_for_queue_drained(factory, timeout=15.0)
        await asyncio.sleep(1.0)
        assert not any("임시주주총회안내" in m.get("text", "") for m in tg.sent_messages)

        # Correction filing -> bypasses cooldown and arrives at Telegram
        async with factory() as session, session.begin():
            await enqueue_raw_events(
                session,
                [
                    RawQueueRecord(
                        source="dart",
                        source_event_id="20261224000103",
                        payload_json={
                            "rcept_no": "20261224000103",
                            "corp_code": "00126380",
                            "corp_name": "삼성전자",
                            "stock_code": "005930",
                            "report_nm": "[기재정정] 주주총회소집공고",
                            "rcept_dt": today_kst.strftime("%Y%m%d"),
                        },
                        trace_id=uuid4(),
                    ),
                ],
            )
        await _wait_for_message(
            tg,
            lambda m: "[기재정정]" in m.get("text", "") and "005930" in m["text"],
            timeout=20.0,
        )

        # 3. Telegram on-demand commands (unauthorized chat ignored, 5 authorized replies received)
        tg.enqueue_update(1, 999, "/health")  # Unauthorized chat
        tg.enqueue_update(2, 777, "/brief")
        tg.enqueue_update(3, 777, "/stock 삼성전자")
        tg.enqueue_update(4, 777, "/insiders AAPL")
        tg.enqueue_update(5, 777, "/watchlist")
        tg.enqueue_update(6, 777, "/health")

        await _wait_for_message(tg, lambda m: "장전 브리핑" in m.get("text", ""), timeout=15.0)
        await _wait_for_message(
            tg,
            lambda m: "[KR:005930]" in m.get("text", "") and "삼성전자" in m["text"],
            timeout=15.0,
        )
        await _wait_for_message(
            tg, lambda m: "[AAPL]" in m.get("text", "") and "Form 4" in m["text"], timeout=15.0
        )
        await _wait_for_message(
            tg,
            lambda m: "관심종목 리스트" in m.get("text", "") and "Core" in m["text"],
            timeout=15.0,
        )
        await _wait_for_message(tg, lambda m: "파이프라인 상태" in m.get("text", ""), timeout=15.0)
        assert not any(str(m.get("chat_id")) == "999" for m in tg.sent_messages)

        # 4. Real consumer-mcp HTTP server + reports store
        async with httpx.AsyncClient(timeout=10.0) as client:
            health_r = await client.get(f"{mcp_url}/health")
            assert health_r.status_code == 200
            assert health_r.json()["tools"] == 8

            rpc_tools = await client.post(
                f"{mcp_url}/mcp",
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            )
            assert rpc_tools.status_code == 200
            assert len(rpc_tools.json()["result"]["tools"]) == 8

            for idx, (tool_name, tool_args) in enumerate(
                [
                    ("resolve_entity", {"query": "삼전"}),
                    ("get_stock_dossier", {"code": "AAPL", "days": 365}),
                    ("get_insider_trades", {"ticker": "AAPL", "days": 365}),
                    ("get_institutional_holdings", {"ticker": "AAPL"}),
                    ("list_watchlists", {}),
                ],
                start=2,
            ):
                resp = await client.post(
                    f"{mcp_url}/mcp",
                    json={
                        "jsonrpc": "2.0",
                        "id": idx,
                        "method": "tools/call",
                        "params": {"name": tool_name, "arguments": tool_args},
                    },
                )
                assert resp.status_code == 200
                env = json.loads(resp.json()["result"]["content"][0]["text"])
                assert "as_of" in env and "citations" in env and "data" in env
                if tool_name == "get_stock_dossier":
                    assert env["data"]["market"] == "US"
                    assert len(env["citations"]) >= 3

            rep_post = await client.post(
                f"{api_url}/v1/reports",
                json={
                    "report_kind": "STOCK_DOSSIER",
                    "subject_code": "AAPL",
                    "title": "E2E AAPL 리포트",
                    "markdown_body": "# E2E Summary",
                    "author_app": "e2e-test",
                },
            )
            assert rep_post.status_code == 201
            rep_id = rep_post.json()["id"]
            rep_get = await client.get(f"{api_url}/v1/reports/{rep_id}")
            assert rep_get.status_code == 200
            assert rep_get.json()["title"] == "E2E AAPL 리포트"

            # 5. Malformed payload -> DLQ -> 403 without token -> 200 with X-Ops-Token
            async with factory() as session, session.begin():
                await enqueue_raw_events(
                    session,
                    [
                        RawQueueRecord(
                            source="dart",
                            source_event_id="malformed-e2e-1",
                            payload_json={"rcept_no": "malformed-e2e-1"},  # missing report_nm/dt
                            trace_id=uuid4(),
                        ),
                    ],
                )
            await _wait_for_queue_drained(factory, timeout=15.0)
            async with factory() as session:
                dlq_count = int(await session.scalar(select(func.count(DlqEvent.id))) or 0)
            assert dlq_count >= 1

            dlq_list = await client.get(f"{api_url}/v1/ops/dlq")
            assert dlq_list.status_code == 200
            dlq_id = dlq_list.json()["items"][0]["id"]

            unauth = await client.post(f"{api_url}/v1/ops/dlq/{dlq_id}/reprocess")
            assert unauth.status_code == 403

            auth = await client.post(
                f"{api_url}/v1/ops/dlq/{dlq_id}/reprocess",
                headers={"X-Ops-Token": ops_secret},
            )
            assert auth.status_code == 200
            assert auth.json()["requeued"] == 1

        # Check checkpoint persisted telegram_update_offset
        saved_cp = json.loads(state_file.read_text(encoding="utf-8"))
        assert saved_cp["telegram_update_offset"] >= 7
    finally:
        for proc in procs:
            _terminate_proc(proc)
        await tg.stop()
        await engine.dispose()
