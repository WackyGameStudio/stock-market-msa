"""Unit tests for scripts/live_smoke_check.py."""

import httpx

from scripts.live_smoke_check import run_smoke_checks


async def test_live_smoke_check_pass_and_warn() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.endswith("/v1/health/pipeline"):
            return httpx.Response(
                200,
                json={
                    "db": "ok",
                    "data_quality_status": "ok",
                    "queue_pending": 0,
                    "dlq_unprocessed": 0,
                },
            )
        if "/v1/briefings/premarket/today" in url:
            return httpx.Response(404)
        if "/v1/events/stream" in url:
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream; charset=utf-8"},
                text=": heartbeat\n\n",
            )
        if url.endswith("web.local/"):
            return httpx.Response(200, text="<html><section id='panel-briefing'></section></html>")
        if url.endswith("mcp.local/health"):
            return httpx.Response(200, json={"tools": 8})
        if url.endswith("mcp.local/mcp"):
            return httpx.Response(
                200, json={"result": {"tools": [{"name": f"t{i}"} for i in range(8)]}}
            )
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        results = await run_smoke_checks(
            client,
            api_url="http://api.local",
            web_url="http://web.local",
            mcp_url="http://mcp.local",
        )
    by_target = {r.target: r.status for r in results}
    assert by_target["core-api /v1/health/pipeline"] == "PASS"
    assert by_target["core-api /v1/briefings/premarket/today"] == "WARN"
    assert by_target["web-monitor /v1/events/stream"] == "PASS"
    assert by_target["mcp-server tools/list"] == "PASS"
    assert all(st != "FAIL" for st in by_target.values())


async def test_live_smoke_check_detects_failures() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url).endswith("/v1/health/pipeline"):
            return httpx.Response(503)
        return httpx.Response(500)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        results = await run_smoke_checks(client, api_url="http://api.local")
    assert any(r.status == "FAIL" for r in results)
