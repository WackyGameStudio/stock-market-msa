import importlib.util
import json
import sys
from datetime import date
from pathlib import Path

import httpx
import pytest

from core.batch.build_briefing import previous_trading_day
from core.batch.sec_13f import (
    fetch_13f_filing_xmls,
    parse_13f_amendment_type_from_primary_xml,
)
from core.batch.us_news import UsRssFeedSpec, fetch_us_news_with_metrics

ROOT = Path(__file__).resolve().parents[2]


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_previous_trading_day_handles_weekends_and_holidays() -> None:
    # Monday 2026-12-28 -> Friday 2026-12-25 (if holiday, Thursday 2026-12-24)
    assert previous_trading_day(date(2026, 12, 28), holidays=frozenset()) == date(2026, 12, 25)
    assert previous_trading_day(
        date(2026, 12, 28),
        holidays=frozenset({date(2026, 12, 25)}),
    ) == date(2026, 12, 24)
    # Regular Wednesday -> Tuesday
    assert previous_trading_day(date(2026, 12, 23), holidays=frozenset()) == date(2026, 12, 22)


def test_parse_13f_amendment_type_from_primary_xml() -> None:
    assert (
        parse_13f_amendment_type_from_primary_xml(
            "<edgarSubmission><amendmentType>RESTATEMENT</amendmentType></edgarSubmission>"
        )
        == "RESTATEMENT"
    )
    assert (
        parse_13f_amendment_type_from_primary_xml(
            "<edgarSubmission><amendmentType>NEW HOLDINGS</amendmentType></edgarSubmission>"
        )
        == "NEW_HOLDINGS"
    )
    assert parse_13f_amendment_type_from_primary_xml("<edgarSubmission/>") == "UNRESOLVED"


async def test_fetch_13f_filing_xmls_via_index_json() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.endswith("/index.json"):
            return httpx.Response(
                200,
                json={
                    "directory": {
                        "item": [
                            {"name": "primary_doc.xml"},
                            {"name": "form13fInfoTable.xml"},
                        ]
                    }
                },
            )
        if url.endswith("/primary_doc.xml"):
            return httpx.Response(
                200, text="<doc><amendmentType>NEW HOLDINGS</amendmentType></doc>"
            )
        if url.endswith("/form13fInfoTable.xml"):
            return httpx.Response(200, text="<informationTable/>")
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        bundle = await fetch_13f_filing_xmls(
            client,
            headers={"User-Agent": "test agent@example.com"},
            cik="0001067983",
            accession_number="0001067983-26-000010",
            request_spacing_seconds=0.0,
        )
    assert "primary_doc_xml" in bundle
    assert "info_table_xml" in bundle
    assert bundle["xml_url"].endswith("/form13fInfoTable.xml")


async def test_us_news_metrics_detects_total_failure() -> None:
    feeds = (
        UsRssFeedSpec(name="f1", url="https://broken1.example/rss"),
        UsRssFeedSpec(name="f2", url="https://broken2.example/rss"),
    )

    def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="down")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        records, metrics = await fetch_us_news_with_metrics(client, api_key="", feeds=feeds)
    assert records == []
    assert metrics.status == "FAILED"
    assert metrics.requests_total == 2
    assert metrics.requests_failed == 2


def test_alert_bot_persistent_checkpoint_and_multi_kind_filter(tmp_path: Path) -> None:
    bot = _load_module("alert_bot_hub", ROOT / "consumers" / "alert-bot" / "main.py")
    state_file = tmp_path / "bot_state.json"

    store1 = bot.BotCheckpointStore(str(state_file))
    store1.mark_briefing_sent("2026-12-24")
    store1.mark_event_sent("sec_edgar:acc-1", sse_id="12")

    # Reload simulates container restart with persistent volume
    store2 = bot.BotCheckpointStore(str(state_file))
    assert store2.last_briefing_date == "2026-12-24"
    assert store2.last_event_id == "12"
    assert store2.has_sent_event("sec_edgar:acc-1") is True

    allowed = bot.parse_alert_event_kinds("DART_FILING,SEC_8K,SEC_FORM4")
    assert bot.should_send_event_alert(
        {"event_kind": "SEC_8K", "importance_score": 85},
        allowed_kinds=allowed,
        min_importance=70,
    )
    assert not bot.should_send_event_alert(
        {"event_kind": "KR_NEWS", "importance_score": 90},
        allowed_kinds=allowed,
        min_importance=70,
    )


async def test_mcp_http_handler_and_new_tools() -> None:
    mod = _load_module("mcp_http_test", ROOT / "consumers" / "mcp-server" / "server.py")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/watchlists":
            return httpx.Response(200, json={"items": [{"id": 1, "name": "Core", "items": []}]})
        if request.url.path == "/v1/reports/stocks/AAPL/dossier":
            return httpx.Response(
                200,
                json={
                    "market": "US",
                    "primary_code": "AAPL",
                    "as_of": "2026-12-24T00:00:00Z",
                    "citations": [{"kind": "form4", "accession_number": "acc-1"}],
                    "correction_warnings": ["warn-1"],
                    "hold_reasons": [],
                    "markdown_summary": "# AAPL",
                },
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        dispatcher = mod.McpToolDispatcher("http://core-api:8000", client=client)
        status_h, health = await dispatcher.handle_http_request("GET", "/health", b"")
        assert status_h == 200 and health["tools"] == 8 and health["transport"] == "http"

        body = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {"name": "get_stock_dossier", "arguments": {"code": "AAPL"}},
            }
        ).encode("utf-8")
        status_m, resp = await dispatcher.handle_http_request("POST", "/mcp", body)
        assert status_m == 200
        env = json.loads(resp["result"]["content"][0]["text"])
        assert env["citations"] == [{"kind": "form4", "accession_number": "acc-1"}]
        assert env["correction_warnings"] == ["warn-1"]

        bad_status, bad_resp = await dispatcher.handle_http_request("POST", "/mcp", b"{bad")
        assert bad_status == 400 and bad_resp["error"]["code"] == -32700

        wl_env = await dispatcher.call_tool("list_watchlists")
        assert wl_env["data"]["items"][0]["name"] == "Core"
        with pytest.raises(ValueError, match="Unknown MCP tool"):
            await dispatcher.call_tool("nonexistent")
