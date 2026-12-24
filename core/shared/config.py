from datetime import date
from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = (
        "postgresql+asyncpg://market_intel:change_me_local_password@localhost:55433/market_intel"
    )
    tz: str = "Asia/Seoul"
    log_level: str = "INFO"

    processor_sources: str = "ALL"
    processor_poll_interval_seconds: float = 1.0
    dart_poll_interval_seconds: int = 25
    kr_news_poll_interval_seconds: int = 45

    tailscale_bind_ip: str = "127.0.0.1"
    core_api_url: str = "http://core-api:8000"

    opendart_api_key: str = ""
    finnhub_api_key: str = ""
    sec_edgar_user_agent: str = "stock-market-msa contact@example.com"
    sec_fetch_form4_xml: bool = True
    sec_fetch_13f_xml: bool = True
    market_holidays_csv: str = ""
    taxonomy_groups_path: str = "/data/taxonomy/stock_groups.json"
    dq_queue_retention_days: int = 30
    dq_batch_runs_retention_days: int = 90
    dq_briefing_snapshots_retention_days: int = 365

    alert_channel: str = "console"
    alert_event_kinds: str = "DART_FILING,SEC_8K,SEC_FORM4"
    alert_min_importance: int = 70
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    discord_webhook_url: str = ""

    ops_admin_token: str = ""
    api_entitlement_keys_json: str = ""
    redis_url: str = ""
    kafka_bootstrap_servers: str = ""

    @property
    def parsed_market_holidays(self) -> frozenset[date]:
        raw = self.market_holidays_csv.strip()
        if not raw:
            return frozenset()
        out: set[date] = set()
        for part in raw.split(","):
            cleaned = part.strip()
            if not cleaned:
                continue
            try:
                out.add(date.fromisoformat(cleaned))
            except ValueError:
                continue
        return frozenset(out)

    @property
    def parsed_processor_sources(self) -> tuple[str, ...] | None:
        raw = self.processor_sources.strip()
        if not raw or raw.upper() == "ALL":
            return None
        items = [part.strip().lower() for part in raw.split(",") if part.strip()]
        if not items or "all" in items:
            return None
        return tuple(dict.fromkeys(items))


@lru_cache
def get_settings() -> Settings:
    return Settings()
