import argparse
import asyncio
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx

_BOT_DIR = str(Path(__file__).resolve().parent)
if _BOT_DIR not in sys.path:
    sys.path.insert(0, _BOT_DIR)

from channels import poll_telegram_updates, send_alert  # noqa: E402
from commands import parse_allowed_chat_ids, process_telegram_update  # noqa: E402

logger = logging.getLogger(__name__)
KST = ZoneInfo("Asia/Seoul")
DEFAULT_MAX_SENT_IDS = 1000
DEFAULT_WATCHLIST_TTL_SECONDS = 60.0
DEFAULT_COOLDOWN_SECONDS = 300.0


@dataclass(frozen=True, slots=True)
class WatchlistRule:
    code: str
    market: str
    priority: int
    alert_min_importance: int
    note: str | None = None


class WatchlistRoutingCache:
    """Periodic HTTP cache of watchlist items from core-api (zero DB access)."""

    def __init__(
        self,
        core_api_url: str,
        *,
        watchlist_name: str | None = None,
        ttl_seconds: float = DEFAULT_WATCHLIST_TTL_SECONDS,
    ) -> None:
        self._core_api_url = core_api_url.rstrip("/")
        self._watchlist_name = (watchlist_name or "").strip() or None
        self._ttl_seconds = max(0.0, ttl_seconds)
        self._last_fetched: float = 0.0
        self._rules: dict[str, WatchlistRule] = {}

    @property
    def rules(self) -> dict[str, WatchlistRule]:
        return self._rules

    def min_rule_importance(self) -> int | None:
        if not self._rules:
            return None
        return min(rule.alert_min_importance for rule in self._rules.values())

    async def refresh(
        self,
        client: httpx.AsyncClient,
        *,
        force: bool = False,
        now_ts: float | None = None,
    ) -> dict[str, WatchlistRule]:
        now = time.monotonic() if now_ts is None else now_ts
        if not force and self._last_fetched > 0 and (now - self._last_fetched) < self._ttl_seconds:
            return self._rules
        try:
            resp = await client.get(f"{self._core_api_url}/v1/watchlists", timeout=10.0)
            resp.raise_for_status()
            payload = resp.json()
            lists = payload.get("items") or []
            selected = None
            if self._watchlist_name:
                selected = next(
                    (wl for wl in lists if str(wl.get("name") or "") == self._watchlist_name),
                    None,
                )
            if selected is None:
                selected = next((wl for wl in lists if wl.get("is_default")), None)
            if selected is None and lists and not self._watchlist_name:
                selected = lists[0]

            new_rules: dict[str, WatchlistRule] = {}
            if selected is not None:
                for it in selected.get("items") or []:
                    code = str(it.get("primary_code") or "").strip().upper()
                    if not code:
                        continue
                    new_rules[code] = WatchlistRule(
                        code=code,
                        market=str(it.get("market") or "").strip().upper(),
                        priority=int(it.get("priority") or 3),
                        alert_min_importance=int(it.get("alert_min_importance") or 60),
                        note=it.get("note"),
                    )
            self._rules = new_rules
            self._last_fetched = now
        except Exception as exc:
            logger.warning("Failed refreshing watchlist rules (%s)", type(exc).__name__)
        return self._rules


class AlertCooldownTracker:
    """In-memory per-(scope, event_kind) cooldown tracker; corrections always bypass."""

    def __init__(self, cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS) -> None:
        self._cooldown_seconds = max(0.0, float(cooldown_seconds))
        self._last_sent: dict[tuple[str, str], float] = {}

    def is_cooled_down(
        self,
        scope_key: str,
        event_kind: str,
        *,
        is_correction: bool = False,
        now_ts: float | None = None,
    ) -> bool:
        if is_correction or self._cooldown_seconds <= 0:
            return False
        now = time.monotonic() if now_ts is None else now_ts
        prev = self._last_sent.get((scope_key, event_kind))
        return prev is not None and (now - prev) < self._cooldown_seconds

    def record_sent(
        self,
        scope_key: str,
        event_kind: str,
        *,
        now_ts: float | None = None,
    ) -> None:
        now = time.monotonic() if now_ts is None else now_ts
        self._last_sent[(scope_key, event_kind)] = now


class BotCheckpointStore:
    """Lightweight persistent checkpoint for briefing dates, SSE IDs & Telegram offset."""

    def __init__(self, path: str | None = None, *, max_sent_ids: int = DEFAULT_MAX_SENT_IDS):
        self._path = Path(path) if path else None
        self._max_sent_ids = max_sent_ids
        self.last_briefing_date: str | None = None
        self.last_event_id: str | None = None
        self.telegram_update_offset: int | None = None
        self.sent_event_ids: list[str] = []
        self._sent_set: set[str] = set()
        self._load()

    def _load(self) -> None:
        if self._path is None or not self._path.is_file():
            return
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            self.last_briefing_date = data.get("last_briefing_date")
            self.last_event_id = data.get("last_event_id")
            raw_offset = data.get("telegram_update_offset")
            self.telegram_update_offset = int(raw_offset) if raw_offset is not None else None
            ids = [str(x) for x in data.get("sent_event_ids", [])][-self._max_sent_ids :]
            self.sent_event_ids = ids
            self._sent_set = set(ids)
        except Exception as exc:
            logger.warning("Failed to load alert-bot checkpoint (%s)", type(exc).__name__)

    def _save(self) -> None:
        if self._path is None:
            return
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "last_briefing_date": self.last_briefing_date,
                "last_event_id": self.last_event_id,
                "telegram_update_offset": self.telegram_update_offset,
                "sent_event_ids": self.sent_event_ids[-self._max_sent_ids :],
            }
            tmp = self._path.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            tmp.replace(self._path)
        except Exception as exc:
            logger.warning("Failed to save alert-bot checkpoint (%s)", type(exc).__name__)

    def has_sent_event(self, event_key: str) -> bool:
        return event_key in self._sent_set

    def mark_event_sent(self, event_key: str, *, sse_id: str | None = None) -> None:
        if event_key not in self._sent_set:
            self.sent_event_ids.append(event_key)
            self._sent_set.add(event_key)
            if len(self.sent_event_ids) > self._max_sent_ids:
                evicted = self.sent_event_ids.pop(0)
                self._sent_set.discard(evicted)
        if sse_id is not None:
            self.last_event_id = sse_id
        self._save()

    def mark_briefing_sent(self, trade_date: str) -> None:
        self.last_briefing_date = trade_date
        self._save()

    def mark_telegram_offset(self, offset: int) -> None:
        self.telegram_update_offset = int(offset)
        self._save()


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


def parse_alert_event_kinds(raw: str | None) -> frozenset[str]:
    if not raw or not raw.strip() or raw.strip().upper() == "ALL":
        return frozenset()
    return frozenset(part.strip().upper() for part in raw.split(",") if part.strip())


def should_send_event_alert(
    event: dict[str, Any],
    *,
    allowed_kinds: frozenset[str],
    min_importance: int,
) -> bool:
    if allowed_kinds and str(event.get("event_kind") or "").upper() not in allowed_kinds:
        return False
    return int(event.get("importance_score") or 0) >= min_importance


def evaluate_event_alert(
    event: dict[str, Any],
    *,
    allowed_kinds: frozenset[str],
    min_importance: int,
    watchlist_rules: dict[str, WatchlistRule] | None = None,
    watchlist_only: bool = False,
    cooldown_tracker: AlertCooldownTracker | None = None,
    now_ts: float | None = None,
) -> tuple[bool, list[str], str]:
    """Evaluate event kind, watchlist override, importance threshold, and cooldown.

    Returns ``(should_send, matched_codes, reason)``.
    """
    event_kind = str(event.get("event_kind") or "").upper()
    if allowed_kinds and event_kind not in allowed_kinds:
        return False, [], "filtered_kind"

    rules = watchlist_rules or {}
    matched_codes: list[str] = []
    matched_rules: list[WatchlistRule] = []
    for ent in event.get("entities") or []:
        code = str(ent.get("primary_code") or "").strip().upper()
        if code and code in rules and code not in matched_codes:
            matched_codes.append(code)
            matched_rules.append(rules[code])

    if watchlist_only and not matched_rules:
        return False, [], "not_in_watchlist"

    score = int(event.get("importance_score") or 0)
    if matched_rules:
        rule_min = min(r.alert_min_importance for r in matched_rules)
        effective_threshold = rule_min if watchlist_only else min(min_importance, rule_min)
    else:
        effective_threshold = min_importance

    if score < effective_threshold:
        return False, matched_codes, "below_importance"

    is_correction = bool(event.get("is_correction"))
    scope_key = (
        matched_codes[0]
        if matched_codes
        else str(event.get("source_event_id") or event.get("id") or "")
    )
    if cooldown_tracker is not None and cooldown_tracker.is_cooled_down(
        scope_key,
        event_kind,
        is_correction=is_correction,
        now_ts=now_ts,
    ):
        return False, matched_codes, "cooldown"

    if cooldown_tracker is not None:
        cooldown_tracker.record_sent(scope_key, event_kind, now_ts=now_ts)
    return True, matched_codes, "ok"


def format_important_event_alert(
    event: dict[str, Any],
    *,
    watchlist_matches: list[str] | None = None,
) -> tuple[str, str]:
    kind = str(event.get("event_kind") or "")
    prefix = "🇺🇸" if kind.startswith("SEC_") or kind == "US_NEWS" else "🚨"
    badge = f"[{event.get('correction_type')}] " if event.get("is_correction") else ""
    wl_prefix = f"⭐ [관심: {', '.join(watchlist_matches)}] " if watchlist_matches else ""
    score = event.get("importance_score", 0)
    title = f"{wl_prefix}{prefix} {badge}{event.get('title', '')} (중요도 {score})"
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
    checkpoint: BotCheckpointStore | None = None,
) -> str | None:
    url = f"{core_api_url.rstrip('/')}/v1/briefings/premarket/today"
    resp = await client.get(url, timeout=15.0)
    if resp.status_code == 404:
        logger.info("No premarket briefing available yet for today")
        return None
    resp.raise_for_status()
    data = resp.json()
    trade_date = str(data["trade_date"])
    if checkpoint is not None and checkpoint.last_briefing_date == trade_date:
        logger.info("Briefing already dispatched for %s; skipping duplicate", trade_date)
        return trade_date
    await send_alert(
        f"📊 {trade_date} 장전 브리핑",
        str(data.get("markdown_summary", "")),
        client=client,
    )
    if checkpoint is not None:
        checkpoint.mark_briefing_sent(trade_date)
    return trade_date


async def _briefing_scheduler_loop(
    client: httpx.AsyncClient,
    *,
    core_api_url: str,
    checkpoint: BotCheckpointStore,
) -> None:
    while True:
        now_kst = datetime.now(tz=KST)
        today_str = now_kst.date().isoformat()
        if (
            now_kst.weekday() < 5
            and now_kst.hour == 7
            and now_kst.minute >= 30
            and checkpoint.last_briefing_date != today_str
        ):
            try:
                await dispatch_premarket_briefing(
                    client,
                    core_api_url=core_api_url,
                    checkpoint=checkpoint,
                )
            except Exception:
                logger.exception("Failed to dispatch premarket briefing")
        await asyncio.sleep(30)


async def _sse_alert_loop(
    client: httpx.AsyncClient,
    *,
    core_api_url: str,
    checkpoint: BotCheckpointStore,
) -> None:
    stream_url = f"{core_api_url.rstrip('/')}/v1/events/stream"
    allowed_kinds = parse_alert_event_kinds(
        os.getenv("ALERT_EVENT_KINDS", "DART_FILING,SEC_8K,SEC_FORM4")
    )
    min_importance = int(os.getenv("ALERT_MIN_IMPORTANCE", "70"))
    watchlist_name = os.getenv("ALERT_WATCHLIST_NAME", "").strip() or None
    watchlist_only = os.getenv("ALERT_WATCHLIST_ONLY", "false").strip().lower() in (
        "1",
        "true",
        "yes",
    )
    cooldown_seconds = float(os.getenv("ALERT_COOLDOWN_SECONDS", str(DEFAULT_COOLDOWN_SECONDS)))
    wl_cache = WatchlistRoutingCache(core_api_url, watchlist_name=watchlist_name)
    cooldown_tracker = AlertCooldownTracker(cooldown_seconds=cooldown_seconds)

    while True:
        rules = await wl_cache.refresh(client)
        # If watchlist rules specify a lower threshold than the global default,
        # lower the SSE query filter so matching watchlist events are not dropped server-side.
        sse_min_importance = min_importance
        min_rule_imp = wl_cache.min_rule_importance()
        if min_rule_imp is not None:
            sse_min_importance = (
                min_rule_imp if watchlist_only else min(min_importance, min_rule_imp)
            )

        params: dict[str, str] = {"min_importance": str(sse_min_importance)}
        if len(allowed_kinds) == 1:
            params["event_kind"] = next(iter(allowed_kinds))

        headers: dict[str, str] = {}
        if checkpoint.last_event_id:
            headers["Last-Event-ID"] = checkpoint.last_event_id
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
                        if ev_name == "resync_required":
                            logger.warning("SSE resync_required received: %s", payload)
                            continue
                        if ev_name == "market_event" and payload is not None:
                            rules = await wl_cache.refresh(client)
                            src = payload.get("source", "")
                            sid = payload.get("source_event_id", payload.get("id", ev_id))
                            dedup_key = f"{src}:{sid}"
                            if checkpoint.has_sent_event(dedup_key):
                                if ev_id:
                                    checkpoint.last_event_id = ev_id
                                continue
                            should_send, matched_codes, _reason = evaluate_event_alert(
                                payload,
                                allowed_kinds=allowed_kinds,
                                min_importance=min_importance,
                                watchlist_rules=rules,
                                watchlist_only=watchlist_only,
                                cooldown_tracker=cooldown_tracker,
                            )
                            if not should_send:
                                if ev_id:
                                    checkpoint.last_event_id = ev_id
                                continue
                            title, body = format_important_event_alert(
                                payload,
                                watchlist_matches=matched_codes,
                            )
                            await send_alert(title, body, client=client)
                            # Advance checkpoint ONLY AFTER alert delivery succeeds.
                            checkpoint.mark_event_sent(dedup_key, sse_id=ev_id)
                        elif ev_id:
                            checkpoint.last_event_id = ev_id
                    else:
                        buffer.append(line)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("SSE stream disconnected (%s); reconnecting in 5s", type(exc).__name__)
            await asyncio.sleep(5)


async def _telegram_command_loop(
    client: httpx.AsyncClient,
    *,
    core_api_url: str,
    checkpoint: BotCheckpointStore,
) -> None:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    enabled = os.getenv("TELEGRAM_COMMANDS_ENABLED", "true").strip().lower() not in (
        "0",
        "false",
        "no",
    )
    if not token or not enabled:
        logger.info("Telegram command polling disabled (token missing or disabled)")
        return

    allowed_chat_ids = parse_allowed_chat_ids(
        os.getenv("TELEGRAM_ALLOWED_CHAT_IDS"),
        default_chat_id=os.getenv("TELEGRAM_CHAT_ID"),
    )
    logger.info("Telegram command polling started (allowed_chats=%d)", len(allowed_chat_ids))
    while True:
        try:
            updates = await poll_telegram_updates(
                client,
                token=token,
                offset=checkpoint.telegram_update_offset,
                timeout=20,
            )
            for upd in updates:
                update_id = upd.get("update_id")
                await process_telegram_update(
                    client,
                    core_api_url=core_api_url,
                    token=token,
                    allowed_chat_ids=allowed_chat_ids,
                    update=upd,
                )
                if update_id is not None:
                    checkpoint.mark_telegram_offset(int(update_id) + 1)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Telegram polling error (%s); retrying in 5s", type(exc).__name__)
            await asyncio.sleep(5)


async def run(*, once_briefing: bool = False) -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    core_api_url = os.getenv("CORE_API_URL", "http://core-api:8000")
    checkpoint = BotCheckpointStore(os.getenv("ALERT_STATE_PATH") or None)
    logger.info("alert-bot started (core_api_url=%s)", core_api_url)

    async with httpx.AsyncClient() as client:
        if once_briefing:
            await dispatch_premarket_briefing(
                client,
                core_api_url=core_api_url,
                checkpoint=checkpoint,
            )
            return
        await asyncio.gather(
            _briefing_scheduler_loop(client, core_api_url=core_api_url, checkpoint=checkpoint),
            _sse_alert_loop(client, core_api_url=core_api_url, checkpoint=checkpoint),
            _telegram_command_loop(client, core_api_url=core_api_url, checkpoint=checkpoint),
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="stock-market-msa alert-bot consumer")
    parser.add_argument("--once-briefing", action="store_true")
    args = parser.parse_args()
    asyncio.run(run(once_briefing=args.once_briefing))


if __name__ == "__main__":
    main()
