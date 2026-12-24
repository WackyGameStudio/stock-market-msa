import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import httpx
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
ALERT_BOT_DIR = ROOT / "consumers" / "alert-bot"
WEB_MONITOR_DIR = ROOT / "consumers" / "web-monitor"


def _load_module(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_consumers_have_zero_database_imports() -> None:
    forbidden = ("sqlalchemy", "asyncpg", "alembic", "psycopg", "core.shared.db")
    for py_file in (ROOT / "consumers").rglob("*.py"):
        content = py_file.read_text(encoding="utf-8")
        for token in forbidden:
            assert token not in content, f"{py_file} must not depend on {token}"


def test_web_monitor_nginx_and_static_assets() -> None:
    nginx_conf = (WEB_MONITOR_DIR / "nginx.conf").read_text(encoding="utf-8")
    assert "location /v1/" in nginx_conf
    assert "proxy_pass http://core-api:8000/v1/;" in nginx_conf
    assert "proxy_buffering off;" in nginx_conf

    html = (WEB_MONITOR_DIR / "static" / "index.html").read_text(encoding="utf-8")
    js = (WEB_MONITOR_DIR / "static" / "app.js").read_text(encoding="utf-8")
    assert "panel-briefing" in html
    assert "panel-live" in html
    assert "panel-stock" in html
    assert "panel-ops" in html
    assert "/v1/briefings/premarket/" in js
    assert "/v1/events/stream" in js
    assert "/v1/health/pipeline" in js
    assert "/v1/entities/resolve" in js
    assert "/insiders" in js
    assert "/institutions" in js
    assert "/v1/ops/dlq" in js
    assert "resync_required" in js


async def test_alert_bot_channels_and_sse_parser(monkeypatch: pytest.MonkeyPatch) -> None:
    channels = _load_module("channels", ALERT_BOT_DIR / "channels.py")
    bot_main = _load_module("alert_bot_main", ALERT_BOT_DIR / "main.py")

    # Chunking respects Discord limit
    long_text = "\n".join(f"Line {i} " + ("x" * 100) for i in range(30))
    chunks = channels.chunk_message(long_text, max_length=1950)
    assert len(chunks) >= 2
    assert all(len(c) <= 1950 for c in chunks)

    # Dispatch to both Telegram and Discord via mocked httpx transport
    called_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        called_urls.append(str(request.url))
        return httpx.Response(200, json={"ok": True})

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "fake-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "12345")
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.example/webhook")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        await channels.send_alert("테스트 제목", "테스트 본문", client=client, channel="both")

    assert any("api.telegram.org" in url for url in called_urls)
    assert any("discord.example" in url for url in called_urls)

    # SSE frame parser matches core-api output contract
    sample_data = (
        'data: {"id":77,"title":"[삼성전자] 공급계약",'
        '"importance_score":85,"is_correction":true,"correction_type":"기재정정"}'
    )
    ev_id, ev_name, payload = bot_main.parse_sse_frame(
        ["id: 77", "event: market_event", sample_data]
    )
    assert ev_id == "77"
    assert ev_name == "market_event"
    assert payload is not None
    title, _body = bot_main.format_important_event_alert(payload)
    assert "[기재정정]" in title and "85" in title


def test_deploy_workflow_security_and_rollback() -> None:
    raw_text = (ROOT / ".github" / "workflows" / "deploy.yml").read_text(encoding="utf-8")
    deploy = yaml.safe_load(raw_text)
    triggers = deploy.get("on") or deploy.get(True)
    assert "pull_request" not in triggers
    assert "push" in triggers
    assert "ghcr.io/wackygamestudio/stock-market-msa" in raw_text
    assert "PREV_TAG" in raw_text
    assert "/v1/health/pipeline" in raw_text
    assert "tailscale/github-action" in raw_text
