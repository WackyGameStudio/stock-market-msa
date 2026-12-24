"""Unit tests for alert-bot watchlist routing, cooldowns, and Telegram commands."""

import importlib.util
import sys
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
BOT_DIR = ROOT / "consumers" / "alert-bot"


def _load_bot_modules():
    if str(BOT_DIR) not in sys.path:
        sys.path.insert(0, str(BOT_DIR))
    spec_main = importlib.util.spec_from_file_location("alert_bot_main_p2", BOT_DIR / "main.py")
    spec_cmd = importlib.util.spec_from_file_location("alert_bot_cmd_p2", BOT_DIR / "commands.py")
    assert spec_main and spec_main.loader and spec_cmd and spec_cmd.loader
    bot_main = importlib.util.module_from_spec(spec_main)
    sys.modules["alert_bot_main_p2"] = bot_main
    spec_main.loader.exec_module(bot_main)

    bot_cmd = importlib.util.module_from_spec(spec_cmd)
    sys.modules["alert_bot_cmd_p2"] = bot_cmd
    spec_cmd.loader.exec_module(bot_cmd)
    return bot_main, bot_cmd


def test_watchlist_routing_threshold_override_and_cooldown() -> None:
    bot_main, _ = _load_bot_modules()
    rules = {
        "005930": bot_main.WatchlistRule(
            code="005930",
            market="KR",
            priority=5,
            alert_min_importance=50,
        )
    }
    tracker = bot_main.AlertCooldownTracker(cooldown_seconds=300.0)
    allowed = bot_main.parse_alert_event_kinds("DART_FILING,SEC_8K,SEC_FORM4")

    # Watchlist stock with score 55 passes because per-stock threshold is 50 (< global 70).
    ev_wl = {
        "event_kind": "DART_FILING",
        "source_event_id": "d1",
        "importance_score": 55,
        "title": "삼성전자 공시",
        "entities": [{"primary_code": "005930"}],
    }
    send, matches, reason = bot_main.evaluate_event_alert(
        ev_wl,
        allowed_kinds=allowed,
        min_importance=70,
        watchlist_rules=rules,
        watchlist_only=False,
        cooldown_tracker=tracker,
        now_ts=100.0,
    )
    assert send is True and matches == ["005930"] and reason == "ok"
    title, _body = bot_main.format_important_event_alert(ev_wl, watchlist_matches=matches)
    assert "⭐ [관심: 005930]" in title

    # Same stock & kind within 300s is suppressed by cooldown.
    send2, _, reason2 = bot_main.evaluate_event_alert(
        {**ev_wl, "source_event_id": "d2"},
        allowed_kinds=allowed,
        min_importance=70,
        watchlist_rules=rules,
        watchlist_only=False,
        cooldown_tracker=tracker,
        now_ts=150.0,
    )
    assert send2 is False and reason2 == "cooldown"

    # Corrections always bypass cooldown.
    send3, _, reason3 = bot_main.evaluate_event_alert(
        {**ev_wl, "source_event_id": "d3", "is_correction": True, "correction_type": "기재정정"},
        allowed_kinds=allowed,
        min_importance=70,
        watchlist_rules=rules,
        watchlist_only=False,
        cooldown_tracker=tracker,
        now_ts=160.0,
    )
    assert send3 is True and reason3 == "ok"

    # Non-watchlist stock blocked when watchlist_only=True.
    ev_other = {
        "event_kind": "DART_FILING",
        "source_event_id": "d4",
        "importance_score": 95,
        "entities": [{"primary_code": "000660"}],
    }
    send4, _, reason4 = bot_main.evaluate_event_alert(
        ev_other,
        allowed_kinds=allowed,
        min_importance=70,
        watchlist_rules=rules,
        watchlist_only=True,
        cooldown_tracker=tracker,
        now_ts=200.0,
    )
    assert send4 is False and reason4 == "not_in_watchlist"


def test_checkpoint_persists_telegram_offset(tmp_path: Path) -> None:
    bot_main, _ = _load_bot_modules()
    state_file = tmp_path / "cp.json"
    store1 = bot_main.BotCheckpointStore(str(state_file))
    store1.mark_telegram_offset(42)

    store2 = bot_main.BotCheckpointStore(str(state_file))
    assert store2.telegram_update_offset == 42


async def test_telegram_commands_and_allowlist() -> None:
    _, bot_cmd = _load_bot_modules()
    sent_messages: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if str(request.url).startswith("https://api.telegram.org/"):
            import json

            sent_messages.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True})
        if path == "/v1/briefings/premarket/today":
            return httpx.Response(
                200,
                json={"trade_date": "2026-12-24", "markdown_summary": "# 오늘의 장전 브리핑"},
            )
        if path == "/v1/reports/stocks/NVDA/dossier":
            return httpx.Response(200, json={"markdown_summary": "# NVDA 리서치"})
        if path == "/v1/reports/stocks/삼성전자/dossier":
            return httpx.Response(404)
        if path == "/v1/entities/resolve":
            return httpx.Response(
                200,
                json={"items": [{"primary_code": "005930", "market": "KR"}]},
            )
        if path == "/v1/reports/stocks/005930/dossier":
            return httpx.Response(200, json={"markdown_summary": "# 삼성전자 리서치"})
        if path == "/v1/stocks/AAPL/insiders":
            return httpx.Response(
                200,
                json={
                    "total_amount_status": "COMPLETE",
                    "total_amount_usd": "100000.00",
                    "confirmed_subtotal_usd": "100000.00",
                    "items": [
                        {
                            "form_type": "4",
                            "amendment_action": "ORIGINAL",
                            "transaction_date": "2026-12-20",
                            "transaction_code": "S",
                            "shares": "500",
                            "shares_unit": "shares",
                            "xml_url": "https://www.sec.gov/example.xml",
                        }
                    ],
                },
            )
        if path == "/v1/watchlists":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "name": "핵심",
                            "is_default": True,
                            "items": [
                                {
                                    "primary_code": "005930",
                                    "name_ko": "삼성전자",
                                    "priority": 5,
                                    "alert_min_importance": 50,
                                }
                            ],
                        }
                    ]
                },
            )
        if path == "/v1/health/pipeline":
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "liveness": "ok",
                    "data_quality_status": "ok",
                    "queue_pending": 0,
                    "queue_failed": 0,
                    "dlq_unprocessed": 0,
                    "sources": {"dart": {"last_status": "OK", "rows_inserted": 5}},
                },
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        base = "http://core-api:8000"
        assert "오늘의 장전 브리핑" in await bot_cmd.handle_bot_command(
            client, core_api_url=base, text="/brief"
        )
        assert "NVDA 리서치" in await bot_cmd.handle_bot_command(
            client, core_api_url=base, text="/stock NVDA"
        )
        # Name fallback via /v1/entities/resolve
        assert "삼성전자 리서치" in await bot_cmd.handle_bot_command(
            client, core_api_url=base, text="/stock 삼성전자"
        )
        assert "COMPLETE" in await bot_cmd.handle_bot_command(
            client, core_api_url=base, text="/insiders AAPL"
        )
        assert "핵심" in await bot_cmd.handle_bot_command(
            client, core_api_url=base, text="/watchlist"
        )
        assert "dart: OK" in await bot_cmd.handle_bot_command(
            client, core_api_url=base, text="/health"
        )
        assert "사용 가능한 명령어" in await bot_cmd.handle_bot_command(
            client, core_api_url=base, text="/help"
        )
        assert "알 수 없는 명령어" in await bot_cmd.handle_bot_command(
            client, core_api_url=base, text="/foobar"
        )

        # Strict chat allowlist enforcement
        allowed = bot_cmd.parse_allowed_chat_ids("111,222")
        ok_unauth = await bot_cmd.process_telegram_update(
            client,
            core_api_url=base,
            token="fake",
            allowed_chat_ids=allowed,
            update={"update_id": 1, "message": {"chat": {"id": 999}, "text": "/health"}},
        )
        assert ok_unauth is False
        assert len(sent_messages) == 0

        ok_auth = await bot_cmd.process_telegram_update(
            client,
            core_api_url=base,
            token="fake",
            allowed_chat_ids=allowed,
            update={"update_id": 2, "message": {"chat": {"id": 111}, "text": "/health@mybot"}},
        )
        assert ok_auth is True
        assert len(sent_messages) == 1
        assert sent_messages[0]["chat_id"] == "111"
        assert "파이프라인 상태" in sent_messages[0]["text"]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("/brief", ("brief", [])),
        ("/stock@MyBot 005930", ("stock", ["005930"])),
        ("hello world", None),
    ],
)
def test_parse_bot_command(raw: str, expected) -> None:
    _, bot_cmd = _load_bot_modules()
    assert bot_cmd.parse_bot_command(raw) == expected
