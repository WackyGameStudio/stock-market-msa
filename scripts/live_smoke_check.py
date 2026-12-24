"""Layer C — Read-only live environment smoke check for core-api, web-monitor, and mcp-server.

Usage:
    uv run python scripts/live_smoke_check.py \
        --api-url http://<host>:8000 \
        --web-url http://<host>:8080 \
        --mcp-url http://<host>:8090
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass

import httpx


@dataclass(frozen=True, slots=True)
class CheckResult:
    target: str
    status: str  # PASS | WARN | FAIL
    detail: str


async def run_smoke_checks(
    client: httpx.AsyncClient,
    *,
    api_url: str,
    web_url: str | None = None,
    mcp_url: str | None = None,
    check_stock: str = "005930",
) -> list[CheckResult]:
    results: list[CheckResult] = []
    api = api_url.rstrip("/")

    # 1. core-api checks
    try:
        r = await client.get(f"{api}/v1/health/pipeline", timeout=10.0)
        if r.status_code == 200:
            data = r.json()
            dq = data.get("data_quality_status") or data.get("status")
            pending = data.get("queue_pending", 0)
            dlq = data.get("dlq_unprocessed", 0)
            st = "PASS" if dq == "ok" else "WARN"
            results.append(
                CheckResult(
                    "core-api /v1/health/pipeline",
                    st,
                    f"db={data.get('db')} dq={dq} pending={pending} dlq={dlq}",
                )
            )
        else:
            results.append(
                CheckResult("core-api /v1/health/pipeline", "FAIL", f"HTTP {r.status_code}")
            )
    except Exception as exc:
        results.append(CheckResult("core-api /v1/health/pipeline", "FAIL", type(exc).__name__))

    for label, path, allow_404_warn in (
        ("core-api /v1/events/live", "/v1/events/live?limit=5", False),
        ("core-api /v1/briefings/premarket/today", "/v1/briefings/premarket/today", True),
        ("core-api /v1/entities/resolve", "/v1/entities/resolve?q=삼성전자", False),
        ("core-api /v1/reports/stocks/dossier", f"/v1/reports/stocks/{check_stock}/dossier", True),
        ("core-api /v1/watchlists", "/v1/watchlists", False),
        ("core-api /metrics", "/metrics", False),
    ):
        try:
            r = await client.get(f"{api}{path}", timeout=10.0)
            if r.status_code == 200:
                results.append(CheckResult(label, "PASS", "HTTP 200"))
            elif r.status_code == 404 and allow_404_warn:
                results.append(CheckResult(label, "WARN", "HTTP 404 (not generated/seeded yet)"))
            else:
                results.append(CheckResult(label, "FAIL", f"HTTP {r.status_code}"))
        except Exception as exc:
            results.append(CheckResult(label, "FAIL", type(exc).__name__))

    # 2. web-monitor (Nginx proxy + SSE) checks
    if web_url:
        web = web_url.rstrip("/")
        try:
            r = await client.get(f"{web}/", timeout=10.0)
            if r.status_code == 200 and "panel-briefing" in r.text:
                results.append(CheckResult("web-monitor /", "PASS", "HTML 200 OK"))
            else:
                results.append(CheckResult("web-monitor /", "FAIL", f"HTTP {r.status_code}"))
        except Exception as exc:
            results.append(CheckResult("web-monitor /", "FAIL", type(exc).__name__))

        try:
            r = await client.get(f"{web}/v1/health/pipeline", timeout=10.0)
            st = "PASS" if r.status_code == 200 else "FAIL"
            results.append(
                CheckResult("web-monitor /v1/health/pipeline", st, f"HTTP {r.status_code}")
            )
        except Exception as exc:
            results.append(
                CheckResult("web-monitor /v1/health/pipeline", "FAIL", type(exc).__name__)
            )

        try:
            async with client.stream(
                "GET",
                f"{web}/v1/events/stream",
                params={"max_events": "1"},
                timeout=httpx.Timeout(connect=5.0, read=18.0, write=5.0, pool=5.0),
            ) as resp:
                ctype = resp.headers.get("content-type", "")
                if resp.status_code == 200 and "text/event-stream" in ctype:
                    results.append(CheckResult("web-monitor /v1/events/stream", "PASS", ctype))
                else:
                    results.append(
                        CheckResult(
                            "web-monitor /v1/events/stream",
                            "FAIL",
                            f"HTTP {resp.status_code} ({ctype})",
                        )
                    )
        except httpx.ReadTimeout:
            results.append(
                CheckResult("web-monitor /v1/events/stream", "WARN", "read timeout awaiting event")
            )
        except Exception as exc:
            results.append(CheckResult("web-monitor /v1/events/stream", "FAIL", type(exc).__name__))

    # 3. mcp-server HTTP JSON-RPC checks
    if mcp_url:
        mcp = mcp_url.rstrip("/")
        try:
            r = await client.get(f"{mcp}/health", timeout=10.0)
            if r.status_code == 200 and int(r.json().get("tools") or 0) >= 8:
                results.append(
                    CheckResult("mcp-server /health", "PASS", f"tools={r.json().get('tools')}")
                )
            else:
                results.append(CheckResult("mcp-server /health", "FAIL", f"HTTP {r.status_code}"))
        except Exception as exc:
            results.append(CheckResult("mcp-server /health", "FAIL", type(exc).__name__))

        try:
            r = await client.post(
                f"{mcp}/mcp",
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
                timeout=10.0,
            )
            tools = (
                (r.json().get("result") or {}).get("tools") or [] if r.status_code == 200 else []
            )
            st = "PASS" if len(tools) >= 8 else "FAIL"
            results.append(CheckResult("mcp-server tools/list", st, f"count={len(tools)}"))
        except Exception as exc:
            results.append(CheckResult("mcp-server tools/list", "FAIL", type(exc).__name__))

    return results


def _print_report(results: list[CheckResult]) -> int:
    print(f"{'TARGET':<40} {'STATUS':<6} DETAIL")
    print("-" * 80)
    fails = 0
    for item in results:
        if item.status == "FAIL":
            fails += 1
        print(f"{item.target:<40} {item.status:<6} {item.detail}")
    print("-" * 80)
    warns = sum(1 for r in results if r.status == "WARN")
    print(f"Summary: {len(results) - fails - warns} PASS, {warns} WARN, {fails} FAIL")
    return 1 if fails > 0 else 0


async def _main_async(args: argparse.Namespace) -> int:
    async with httpx.AsyncClient() as client:
        results = await run_smoke_checks(
            client,
            api_url=args.api_url,
            web_url=args.web_url,
            mcp_url=args.mcp_url,
            check_stock=args.check_stock,
        )
    return _print_report(results)


def main() -> None:
    parser = argparse.ArgumentParser(description="Live read-only smoke check for stock-market-msa")
    parser.add_argument("--api-url", required=True)
    parser.add_argument("--web-url", default=None)
    parser.add_argument("--mcp-url", default=None)
    parser.add_argument("--check-stock", default="005930")
    raise SystemExit(asyncio.run(_main_async(parser.parse_args())))


if __name__ == "__main__":
    main()
