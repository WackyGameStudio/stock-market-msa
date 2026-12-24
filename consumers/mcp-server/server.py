"""AI-Ready MCP Server (JSON-RPC 2.0 over stdio or HTTP) consuming core-api HTTP only.

Zero database dependencies: runs isolated on edge-net alongside consumer-web/bot.
Every tool response is wrapped in a standardized AI-Ready Envelope containing:
  as_of, data_freshness_sec, entitlement_tier, citations, correction_warnings, hold_reasons, data
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from datetime import UTC, datetime
from typing import Any

import httpx

MCP_PROTOCOL_VERSION = "2024-11-05"

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "resolve_entity",
        "description": "Resolve KR/US stock code, ticker, CIK, corp_code, or alias.",
        "inputSchema": {
            "type": "object",
            "properties": {"query": {"type": "string"}},
            "required": ["query"],
        },
    },
    {
        "name": "get_stock_timeline",
        "description": "Get unified KR/US stock event timeline with citations and corrections.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "code": {"type": "string"},
                "market": {"type": "string"},
                "days": {"type": "integer", "default": 14},
                "limit": {"type": "integer", "default": 20},
            },
            "required": ["code"],
        },
    },
    {
        "name": "get_stock_dossier",
        "description": (
            "Get single-call stock research packet (timeline, Form 4/4A, 13F, "
            "related groups, citations, markdown summary)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "code": {"type": "string"},
                "market": {"type": "string"},
                "days": {"type": "integer", "default": 30},
                "as_of": {"type": "string"},
            },
            "required": ["code"],
        },
    },
    {
        "name": "list_watchlists",
        "description": "List centrally managed watchlists shared across apps and bots.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_insider_trades",
        "description": "Get SEC Form 4/4A insider transactions reconstructed as of a cutoff.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "ticker": {"type": "string"},
                "days": {"type": "integer", "default": 90},
                "as_of": {"type": "string"},
                "tx_code": {"type": "string"},
            },
            "required": ["ticker"],
        },
    },
    {
        "name": "get_institutional_holdings",
        "description": "Get SEC 13F-HR/A institutional holdings and QoQ changes as of a cutoff.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "ticker": {"type": "string"},
                "as_of": {"type": "string"},
                "include_options": {"type": "boolean", "default": False},
            },
            "required": ["ticker"],
        },
    },
    {
        "name": "get_premarket_briefing",
        "description": "Get reproducible premarket briefing snapshot by trade_date and version.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "trade_date": {"type": "string", "default": "today"},
                "version": {"type": "integer"},
            },
        },
    },
    {
        "name": "get_pipeline_health",
        "description": "Check pipeline liveness, source poll status, queue depth, and DLQ counts.",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


def _compute_freshness_sec(raw_ts: str | None) -> int | None:
    if not raw_ts:
        return None
    try:
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return max(0, int((datetime.now(tz=UTC) - dt.astimezone(UTC)).total_seconds()))
    except ValueError:
        return None


def _build_envelope(
    *,
    data: Any,
    as_of: str | None = None,
    freshness_sec: int | None = None,
    entitlement_tier: str = "standard",
    citations: list[dict[str, Any]] | None = None,
    correction_warnings: list[str] | None = None,
    hold_reasons: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "as_of": as_of or datetime.now(tz=UTC).isoformat(),
        "data_freshness_sec": freshness_sec,
        "entitlement_tier": entitlement_tier,
        "citations": citations or [],
        "correction_warnings": correction_warnings or [],
        "hold_reasons": hold_reasons or [],
        "data": data,
    }


class McpToolDispatcher:
    """Executes MCP tool calls exclusively against core-api HTTP endpoints."""

    def __init__(
        self,
        core_api_url: str,
        *,
        api_key: str | None = None,
        entitlement_tier: str | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = core_api_url.rstrip("/")
        self._headers: dict[str, str] = {}
        if api_key:
            self._headers["X-API-Key"] = api_key
        if entitlement_tier:
            self._headers["X-Entitlement-Tier"] = entitlement_tier
        self._entitlement_tier = entitlement_tier or "standard"
        self._client = client

    async def _get_json(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        clean_params = {k: v for k, v in (params or {}).items() if v is not None}
        url = f"{self._base_url}{path}"
        if self._client is not None:
            resp = await self._client.get(
                url, params=clean_params, headers=self._headers, timeout=15.0
            )
            resp.raise_for_status()
            return dict(resp.json())
        async with httpx.AsyncClient() as owned:
            resp = await owned.get(url, params=clean_params, headers=self._headers, timeout=15.0)
            resp.raise_for_status()
            return dict(resp.json())

    async def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        args = arguments or {}

        if name == "resolve_entity":
            data = await self._get_json("/v1/entities/resolve", {"q": args["query"]})
            return _build_envelope(data=data, entitlement_tier=self._entitlement_tier)

        if name == "list_watchlists":
            data = await self._get_json("/v1/watchlists")
            return _build_envelope(data=data, entitlement_tier=self._entitlement_tier)

        if name == "get_stock_dossier":
            code = str(args["code"]).strip()
            data = await self._get_json(
                f"/v1/reports/stocks/{code}/dossier",
                {
                    "market": args.get("market"),
                    "days": args.get("days", 30),
                    "as_of": args.get("as_of"),
                },
            )
            return _build_envelope(
                data=data,
                as_of=data.get("as_of"),
                entitlement_tier=self._entitlement_tier,
                citations=list(data.get("citations") or []),
                correction_warnings=list(data.get("correction_warnings") or []),
                hold_reasons=list(data.get("hold_reasons") or []),
            )

        if name == "get_stock_timeline":
            code = str(args["code"]).strip()
            data = await self._get_json(
                f"/v1/stocks/{code}/timeline",
                {
                    "market": args.get("market"),
                    "days": args.get("days", 14),
                    "limit": args.get("limit", 20),
                },
            )
            citations: list[dict[str, Any]] = []
            correction_warnings: list[str] = []
            latest_ts: str | None = None
            for ev in data.get("items", []):
                prov = ev.get("provenance_json") or {}
                citations.append(
                    {
                        "event_id": ev.get("id"),
                        "source": prov.get("source_name") or ev.get("source"),
                        "license_tier": prov.get("license_tier") or prov.get("license"),
                        "canonical_url": ev.get("canonical_url"),
                        "published_at": ev.get("published_at"),
                        "ingested_at": ev.get("ingested_at"),
                        "is_correction": ev.get("is_correction", False),
                        "linkage_status": ev.get("linkage_status"),
                    }
                )
                if ev.get("is_correction"):
                    status = ev.get("linkage_status") or "UNLINKED"
                    correction_warnings.append(
                        f"Event {ev.get('id')} is a correction ({status}): {ev.get('title')}"
                    )
                if latest_ts is None:
                    latest_ts = ev.get("ingested_at")
            return _build_envelope(
                data=data,
                freshness_sec=_compute_freshness_sec(latest_ts),
                entitlement_tier=self._entitlement_tier,
                citations=citations,
                correction_warnings=correction_warnings,
            )

        if name == "get_insider_trades":
            ticker = str(args["ticker"]).strip().upper()
            data = await self._get_json(
                f"/v1/stocks/{ticker}/insiders",
                {
                    "days": args.get("days", 90),
                    "as_of": args.get("as_of"),
                    "tx_code": args.get("tx_code"),
                },
            )
            citations = [
                {
                    "accession_number": row.get("accession_number"),
                    "form_type": row.get("form_type"),
                    "xml_url": row.get("xml_url"),
                    "xml_xpath": row.get("xml_xpath"),
                    "filing_date": row.get("filing_date"),
                    "available_at": row.get("available_at"),
                }
                for row in data.get("items", [])
            ]
            hold_reasons: list[str] = []
            if data.get("total_amount_status") == "UNDETERMINED":
                hold_reasons.append(
                    f"UNDETERMINED_TOTAL_AMOUNT (unknown_price_count="
                    f"{data.get('unknown_price_count', 0)})"
                )
            correction_warnings = [
                f"Form {row.get('form_type')} {row.get('accession_number')} "
                f"action={row.get('amendment_action')}"
                for row in data.get("items", [])
                if row.get("is_amendment")
            ]
            return _build_envelope(
                data=data,
                as_of=data.get("as_of"),
                entitlement_tier=self._entitlement_tier,
                citations=citations,
                correction_warnings=correction_warnings,
                hold_reasons=hold_reasons,
            )

        if name == "get_institutional_holdings":
            ticker = str(args["ticker"]).strip().upper()
            data = await self._get_json(
                f"/v1/stocks/{ticker}/institutions",
                {
                    "as_of": args.get("as_of"),
                    "include_options": args.get("include_options", False),
                },
            )
            citations = [
                {
                    "accession_number": row.get("accession_number"),
                    "institution_name": row.get("institution_name"),
                    "xml_url": row.get("xml_url"),
                    "xml_xpath": row.get("xml_xpath"),
                    "period_of_report": row.get("period_of_report"),
                    "filing_date": row.get("filing_date"),
                }
                for row in data.get("items", [])
            ]
            hold_reasons = [
                f"{row.get('institution_name')} {row.get('period_of_report')}: "
                f"{row.get('hold_reason')}"
                for row in data.get("items", [])
                if row.get("hold_reason")
            ]
            return _build_envelope(
                data=data,
                as_of=data.get("as_of"),
                entitlement_tier=self._entitlement_tier,
                citations=citations,
                hold_reasons=hold_reasons,
            )

        if name == "get_premarket_briefing":
            trade_date = str(args.get("trade_date") or "today").strip()
            data = await self._get_json(
                f"/v1/briefings/premarket/{trade_date}",
                {"version": args.get("version")},
            )
            input_status = data.get("input_status_json") or {}
            hold_reasons = []
            if input_status.get("queue_complete") is False:
                hold_reasons.append(f"INCOMPLETE_QUEUE:{input_status.get('pending_by_source')}")
            tier = str(input_status.get("entitlement_tier") or self._entitlement_tier)
            return _build_envelope(
                data=data,
                as_of=data.get("as_of_at"),
                freshness_sec=_compute_freshness_sec(data.get("generated_at")),
                entitlement_tier=tier,
                hold_reasons=hold_reasons,
            )

        if name == "get_pipeline_health":
            data = await self._get_json("/v1/health/pipeline")
            warnings = []
            if data.get("data_quality_status") != "ok":
                warnings.append(f"data_quality_status={data.get('data_quality_status')}")
            return _build_envelope(
                data=data,
                entitlement_tier=self._entitlement_tier,
                correction_warnings=warnings,
            )

        raise ValueError(f"Unknown MCP tool: {name!r}")

    async def handle_jsonrpc(self, message: dict[str, Any]) -> dict[str, Any] | None:
        method = str(message.get("method") or "")
        msg_id = message.get("id")
        if method == "notifications/initialized":
            return None

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "stock-market-msa-mcp", "version": "0.2.0"},
                },
            }

        if method == "tools/list":
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {"tools": TOOL_DEFINITIONS},
            }

        if method == "tools/call":
            params = message.get("params") or {}
            tool_name = str(params.get("name") or "")
            tool_args = dict(params.get("arguments") or {})
            try:
                envelope = await self.call_tool(tool_name, tool_args)
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(envelope, ensure_ascii=False),
                            }
                        ],
                        "isError": False,
                    },
                }
            except Exception as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "content": [{"type": "text", "text": f"{type(exc).__name__}: {exc}"}],
                        "isError": True,
                    },
                }

        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    async def handle_http_request(
        self,
        method: str,
        path: str,
        body: bytes,
    ) -> tuple[int, dict[str, Any]]:
        """Handle lightweight HTTP requests (GET /health, POST /mcp)."""
        upper_method = method.upper()
        clean_path = path.split("?", 1)[0]
        if upper_method == "GET" and clean_path == "/health":
            return 200, {"status": "ok", "tools": len(TOOL_DEFINITIONS), "transport": "http"}
        if upper_method == "POST" and clean_path == "/mcp":
            try:
                message = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                return 400, {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": "Parse error"},
                }
            resp = await self.handle_jsonrpc(message)
            if resp is None:
                return 202, {"accepted": True}
            return 200, resp
        return 404, {"detail": "Not found"}


async def _stdio_loop(dispatcher: McpToolDispatcher) -> None:
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        resp = await dispatcher.handle_jsonrpc(msg)
        if resp is not None:
            sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
            sys.stdout.flush()


async def _http_server_loop(dispatcher: McpToolDispatcher, *, host: str, port: int) -> None:
    async def _handle_client(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            header_bytes = await reader.readuntil(b"\r\n\r\n")
            lines = header_bytes.decode("latin-1").split("\r\n")
            request_line = lines[0].split(" ")
            if len(request_line) < 2:
                writer.close()
                await writer.wait_closed()
                return
            method, path = request_line[0], request_line[1]
            content_length = 0
            for hdr in lines[1:]:
                if hdr.lower().startswith("content-length:"):
                    content_length = int(hdr.split(":", 1)[1].strip())
                    break
            body = await reader.readexactly(content_length) if content_length > 0 else b""
            status, payload = await dispatcher.handle_http_request(method, path, body)
            raw_json = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            reason = {200: "OK", 202: "Accepted", 400: "Bad Request", 404: "Not Found"}.get(
                status, "OK"
            )
            response = (
                f"HTTP/1.1 {status} {reason}\r\n"
                f"Content-Type: application/json; charset=utf-8\r\n"
                f"Content-Length: {len(raw_json)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("latin-1") + raw_json
            writer.write(response)
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(_handle_client, host, port)
    async with server:
        await server.serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser(description="stock-market-msa MCP server (stdio/http)")
    parser.add_argument("--http", action="store_true", help="Run JSON-RPC over HTTP server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8090)
    args = parser.parse_args()

    core_api_url = os.getenv("CORE_API_URL", "http://core-api:8000")
    api_key = os.getenv("MCP_API_KEY") or None
    tier = os.getenv("MCP_ENTITLEMENT_TIER") or None
    transport = "http" if args.http else os.getenv("MCP_TRANSPORT", "stdio").strip().lower()
    dispatcher = McpToolDispatcher(core_api_url, api_key=api_key, entitlement_tier=tier)

    if transport == "http":
        asyncio.run(_http_server_loop(dispatcher, host=args.host, port=args.port))
    else:
        asyncio.run(_stdio_loop(dispatcher))


if __name__ == "__main__":
    main()
