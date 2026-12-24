import logging
import os
from typing import Any

import httpx

logger = logging.getLogger(__name__)

DISCORD_MAX_LEN = 1950


def chunk_message(text: str, max_length: int = DISCORD_MAX_LEN) -> list[str]:
    if len(text) <= max_length:
        return [text]
    chunks: list[str] = []
    remaining = text
    while remaining:
        if len(remaining) <= max_length:
            chunks.append(remaining)
            break
        split_at = remaining.rfind("\n", 0, max_length)
        if split_at <= 0:
            split_at = max_length
        chunks.append(remaining[:split_at].rstrip())
        remaining = remaining[split_at:].lstrip("\n")
    return chunks


def _telegram_api_base() -> str:
    return os.getenv("TELEGRAM_API_BASE_URL", "https://api.telegram.org").rstrip("/")


async def send_telegram(
    client: httpx.AsyncClient,
    *,
    token: str,
    chat_id: str,
    text: str,
) -> None:
    url = f"{_telegram_api_base()}/bot{token}/sendMessage"
    for part in chunk_message(text, max_length=3900):
        resp = await client.post(
            url,
            json={"chat_id": chat_id, "text": part, "disable_web_page_preview": True},
            timeout=10.0,
        )
        resp.raise_for_status()


async def send_discord(
    client: httpx.AsyncClient,
    *,
    webhook_url: str,
    text: str,
) -> None:
    for part in chunk_message(text, max_length=DISCORD_MAX_LEN):
        resp = await client.post(webhook_url, json={"content": part}, timeout=10.0)
        resp.raise_for_status()


async def poll_telegram_updates(
    client: httpx.AsyncClient,
    *,
    token: str,
    offset: int | None = None,
    timeout: int = 20,
) -> list[dict[str, Any]]:
    url = f"{_telegram_api_base()}/bot{token}/getUpdates"
    params: dict[str, Any] = {"timeout": timeout, "allowed_updates": '["message"]'}
    if offset is not None:
        params["offset"] = offset
    resp = await client.get(url, params=params, timeout=float(timeout + 10))
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, dict) or not payload.get("ok"):
        return []
    result = payload.get("result")
    return result if isinstance(result, list) else []


async def send_alert(
    title: str,
    body: str,
    *,
    client: httpx.AsyncClient | None = None,
    channel: str | None = None,
) -> None:
    mode = (channel or os.getenv("ALERT_CHANNEL", "console")).strip().lower()
    message = f"{title}\n{body}".strip() if title else body.strip()

    if mode == "console":
        logger.info("[ALERT:console] %s", message)
        return

    tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    discord_url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()

    owns_client = client is None
    http = client or httpx.AsyncClient()
    try:
        if mode in ("telegram", "both") and tg_token and tg_chat_id:
            await send_telegram(http, token=tg_token, chat_id=tg_chat_id, text=message)
        elif mode == "telegram":
            logger.warning("Telegram credentials missing; falling back to console log")
            logger.info("[ALERT:console] %s", message)

        if mode in ("discord", "both") and discord_url:
            await send_discord(http, webhook_url=discord_url, text=message)
        elif mode == "discord":
            logger.warning("Discord webhook missing; falling back to console log")
            logger.info("[ALERT:console] %s", message)
    finally:
        if owns_client:
            await http.aclose()
