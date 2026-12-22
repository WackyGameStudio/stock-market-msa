import argparse
import asyncio
import json
import logging
import os
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from channels import send_alert

logger = logging.getLogger(__name__)
KST = ZoneInfo("Asia/Seoul")


def parse_sse_frame(lines: list[str]) -> tuple[str | None, str | None, dict[str, Any] | None]:
    """Parse one SSE event block into (event_id, event_name, json_data)."""
    event_id: str | None = None
    event_name: str | None = None
    data_lines: list[str] = []

    for line in lines:
        if not line or line.startswith(":"):
            continue
        if line.startswith("id:"):
            event_id = line[3:].strip()
        elif line.startswith("event:"):
            event_name = line[6:].strip()
        elif line.startswith("data:"):
            data_lines.append(line[5:].strip())

    if not data_lines:
        return event_id, event_name, None
    try:
        return event_id, event_name, json.loads("\n".join(data_lines))
    except json.JSONDecodeError:
        return event_id, event_name, None


def format_important_event_alert(event: dict[str, Any]) -> tuple[str, str]:
    badge = f"[{event.get('correction_type')}] " if event.get("is_correction") else ""
    score = event.get("importance_score", 0)
    title = f"🚨 {badge}{event.get('title', '')} (중요도 {score})"
    lines = []
    if event.get("summary_snippet"):
        lines.append(str(event["summary_snippet"]))
    if event.get("canonical_url"):
        lines.append(str(event["canonical_url"]))
    return title, "\n".join(lines)


async def dispatch_premarket_briefing(
    client: httpx.AsyncClient,
    *,
    core_api_url: str,
) -> str | None:
    url = f"{core_api_url.rstrip('/')}/v1/briefings/premarket/today"
    resp = await client.get(url, timeout=15.0)
    if resp.status_code == 404:
        logger.info("No premarket briefing available yet for today")
        return None
    resp.raise_for_status()
    data = resp.json()
    await send_alert(
        f"📊 {data['trade_date']} 장전 브리핑",
        str(data.get("markdown_summary", "")),
        client=client,
    )
    return str(data["trade_date"])


async def _briefing_scheduler_loop(client: httpx.AsyncClient, *, core_api_url: str) -> None:
    sent_date: str | None = None
    while True:
        now_kst = datetime.now(tz=KST)
        today_str = now_kst.date().isoformat()
        if (
            now_kst.weekday() < 5
            and now_kst.hour == 7
            and now_kst.minute >= 30
            and sent_date != today_str
        ):
            try:
                result = await dispatch_premarket_briefing(client, core_api_url=core_api_url)
                if result is not None:
                    sent_date = result
            except Exception:
                logger.exception("Failed to dispatch premarket briefing")
        await asyncio.sleep(30)


async def _sse_alert_loop(client: httpx.AsyncClient, *, core_api_url: str) -> None:
    last_event_id: str | None = None
    stream_url = f"{core_api_url.rstrip('/')}/v1/events/stream"
    params = {"event_kind": "DART_FILING", "min_importance": "70"}

    while True:
        headers: dict[str, str] = {}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        try:
            async with client.stream(
                "GET",
                stream_url,
                params=params,
                headers=headers,
                timeout=httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=10.0),
            ) as resp:
                resp.raise_for_status()
                buffer: list[str] = []
                async for line in resp.aiter_lines():
                    if line == "":
                        ev_id, ev_name, payload = parse_sse_frame(buffer)
                        buffer.clear()
                        if ev_id:
                            last_event_id = ev_id
                        if ev_name == "market_event" and payload is not None:
                            title, body = format_important_event_alert(payload)
                            await send_alert(title, body, client=client)
                    else:
                        buffer.append(line)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("SSE stream disconnected (%s); reconnecting in 5s", type(exc).__name__)
            await asyncio.sleep(5)


async def run(*, once_briefing: bool = False) -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    core_api_url = os.getenv("CORE_API_URL", "http://core-api:8000")
    logger.info("alert-bot started (core_api_url=%s)", core_api_url)

    async with httpx.AsyncClient() as client:
        if once_briefing:
            await dispatch_premarket_briefing(client, core_api_url=core_api_url)
            return
        await asyncio.gather(
            _briefing_scheduler_loop(client, core_api_url=core_api_url),
            _sse_alert_loop(client, core_api_url=core_api_url),
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="stock-market-msa alert-bot consumer")
    parser.add_argument("--once-briefing", action="store_true")
    args = parser.parse_args()
    asyncio.run(run(once_briefing=args.once_briefing))


if __name__ == "__main__":
    main()
