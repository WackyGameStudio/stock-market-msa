"""Telegram on-demand command handler for stock-market-msa alert-bot.

Zero database dependencies: communicates strictly with core-api over HTTP.
"""

from __future__ import annotations

import logging
from typing import Any

import httpx
from channels import send_telegram

logger = logging.getLogger(__name__)

HELP_TEXT = "\n".join(
    [
        "📌 사용 가능한 명령어",
        "/brief [YYYY-MM-DD] — 장전 브리핑 조회",
        "/stock <종목코드|종목명> — 종목 리서치 패킷 조회",
        "/insiders <미국티커> — SEC Form 4 내부자 거래 요약",
        "/watchlist — 관심종목 목록 조회",
        "/health — 파이프라인 상태 조회",
        "/help — 명령어 안내",
    ]
)


def parse_allowed_chat_ids(
    raw: str | None,
    *,
    default_chat_id: str | None = None,
) -> frozenset[str]:
    ids = {part.strip() for part in (raw or "").split(",") if part.strip()}
    if not ids and default_chat_id and default_chat_id.strip():
        ids.add(default_chat_id.strip())
    return frozenset(ids)


def parse_bot_command(text: str) -> tuple[str, list[str]] | None:
    stripped = (text or "").strip()
    if not stripped.startswith("/"):
        return None
    parts = stripped.split()
    head = parts[0][1:]
    if "@" in head:
        head = head.split("@", 1)[0]
    cmd = head.lower().strip()
    if not cmd:
        return None
    return cmd, parts[1:]


async def _fetch_briefing(client: httpx.AsyncClient, base_url: str, target_date: str) -> str:
    resp = await client.get(f"{base_url}/v1/briefings/premarket/{target_date}", timeout=15.0)
    if resp.status_code == 404:
        return f"ℹ️ {target_date} 장전 브리핑이 아직 생성되지 않았습니다."
    resp.raise_for_status()
    data = resp.json()
    summary = str(data.get("markdown_summary") or "").strip()
    return summary or f"📊 {data.get('trade_date', target_date)} 장전 브리핑 내용이 비어 있습니다."


async def _fetch_stock_dossier(client: httpx.AsyncClient, base_url: str, query: str) -> str:
    code = query.strip().upper()
    resp = await client.get(f"{base_url}/v1/reports/stocks/{code}/dossier", timeout=15.0)
    if resp.status_code == 404:
        # Resolve name/alias fallback
        r_resp = await client.get(
            f"{base_url}/v1/entities/resolve",
            params={"q": query.strip(), "limit": 1},
            timeout=10.0,
        )
        if r_resp.status_code == 200:
            items = r_resp.json().get("items") or []
            if items:
                resolved_code = str(items[0].get("primary_code") or "").strip()
                resolved_market = str(items[0].get("market") or "").strip()
                params = {"market": resolved_market} if resolved_market else None
                resp = await client.get(
                    f"{base_url}/v1/reports/stocks/{resolved_code}/dossier",
                    params=params,
                    timeout=15.0,
                )
    if resp.status_code == 404:
        return f"ℹ️ 종목을 찾을 수 없습니다: {query}"
    resp.raise_for_status()
    data = resp.json()
    summary = str(data.get("markdown_summary") or "").strip()
    return summary or f"[{data.get('market')}:{data.get('primary_code')}] 리서치 패킷 없음"


async def _fetch_insiders(client: httpx.AsyncClient, base_url: str, code: str) -> str:
    ticker = code.strip().upper()
    resp = await client.get(f"{base_url}/v1/stocks/{ticker}/insiders", timeout=15.0)
    if resp.status_code == 404:
        return f"ℹ️ 내부자 거래 정보를 찾을 수 없습니다: {ticker}"
    resp.raise_for_status()
    data = resp.json()
    lines = [
        f"🇺🇸 [{ticker}] SEC Form 4 내부자 거래",
        f"- 집계 상태: {data.get('total_amount_status', 'UNKNOWN')}",
        f"- 총액(USD): {data.get('total_amount_usd') or '미확정'}",
        f"- 확인 부분합(USD): {data.get('confirmed_subtotal_usd') or '0'}",
    ]
    items = data.get("items") or []
    if not items:
        lines.append("- 최근 내역 없음")
    else:
        for row in items[:5]:
            lines.append(
                f"• [{row.get('form_type')}/{row.get('amendment_action')}] "
                f"{row.get('transaction_date') or row.get('filing_date')} "
                f"{row.get('transaction_code') or '-'} "
                f"{row.get('shares') or '-'} {row.get('shares_unit') or 'shares'}"
            )
            if row.get("xml_url"):
                lines.append(f"  {row['xml_url']}")
    return "\n".join(lines)


async def _fetch_watchlists(client: httpx.AsyncClient, base_url: str) -> str:
    resp = await client.get(f"{base_url}/v1/watchlists", timeout=10.0)
    resp.raise_for_status()
    lists = resp.json().get("items") or []
    if not lists:
        return "ℹ️ 등록된 관심종목 리스트가 없습니다."
    lines = ["⭐ 관심종목 리스트"]
    for wl in lists:
        default_mark = " (기본)" if wl.get("is_default") else ""
        items = wl.get("items") or []
        lines.append(f"\n[{wl.get('name')}]{default_mark} — {len(items)}종목")
        for it in items[:15]:
            name = it.get("name_ko") or it.get("name_en") or it.get("primary_code")
            lines.append(
                f"• {it.get('primary_code')} {name} "
                f"(P{it.get('priority', 3)}, 최소중요도 {it.get('alert_min_importance', 60)})"
            )
    return "\n".join(lines)


async def _fetch_health(client: httpx.AsyncClient, base_url: str) -> str:
    resp = await client.get(f"{base_url}/v1/health/pipeline", timeout=10.0)
    if resp.status_code not in (200, 503):
        resp.raise_for_status()
    data = resp.json()
    lines = [
        f"🩺 파이프라인 상태: {data.get('status')} "
        f"(liveness={data.get('liveness')}, dq={data.get('data_quality_status')})",
        f"- 큐 대기: {data.get('queue_pending', 0)} | 실패: {data.get('queue_failed', 0)} "
        f"| 미처리 DLQ: {data.get('dlq_unprocessed', 0)}",
    ]
    sources = data.get("sources") or {}
    if sources:
        lines.append("- 소스 상태:")
        for src, info in sorted(sources.items()):
            lines.append(
                f"  • {src}: {info.get('last_status')} (신규 {info.get('rows_inserted', 0)})"
            )
    return "\n".join(lines)


async def handle_bot_command(
    client: httpx.AsyncClient,
    *,
    core_api_url: str,
    text: str,
) -> str | None:
    parsed = parse_bot_command(text)
    if parsed is None:
        return None
    cmd, args = parsed
    base_url = core_api_url.rstrip("/")

    if cmd in ("help", "start"):
        return HELP_TEXT
    if cmd == "brief":
        target = args[0].strip() if args else "today"
        return await _fetch_briefing(client, base_url, target)
    if cmd == "stock":
        if not args:
            return "사용법: /stock <종목코드 또는 종목명>"
        return await _fetch_stock_dossier(client, base_url, " ".join(args))
    if cmd == "insiders":
        if not args:
            return "사용법: /insiders <미국티커>"
        return await _fetch_insiders(client, base_url, args[0])
    if cmd == "watchlist":
        return await _fetch_watchlists(client, base_url)
    if cmd == "health":
        return await _fetch_health(client, base_url)
    return f"알 수 없는 명령어입니다: /{cmd}\n\n{HELP_TEXT}"


async def process_telegram_update(
    client: httpx.AsyncClient,
    *,
    core_api_url: str,
    token: str,
    allowed_chat_ids: frozenset[str],
    update: dict[str, Any],
) -> bool:
    """Process one Telegram message update with strict chat_id allowlist enforcement."""
    message = update.get("message")
    if not isinstance(message, dict):
        return False
    chat = message.get("chat") or {}
    chat_id = str(chat.get("id") or "").strip()
    text = str(message.get("text") or "").strip()
    if not chat_id or not text.startswith("/"):
        return False

    if allowed_chat_ids and chat_id not in allowed_chat_ids:
        logger.warning("Ignored unauthorized Telegram command from chat_id=%s", chat_id)
        return False
    if not allowed_chat_ids:
        logger.warning("TELEGRAM_ALLOWED_CHAT_IDS is empty; ignoring command for safety")
        return False

    try:
        reply = await handle_bot_command(client, core_api_url=core_api_url, text=text)
    except Exception as exc:
        logger.warning("Failed handling command %r (%s)", text, type(exc).__name__)
        reply = f"⚠️ 요청 처리 중 오류가 발생했습니다 ({type(exc).__name__})."

    if not reply:
        return False
    await send_telegram(client, token=token, chat_id=chat_id, text=reply)
    return True
