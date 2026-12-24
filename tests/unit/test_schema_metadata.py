import json
from pathlib import Path

import yaml

from core.shared import models  # noqa: F401
from core.shared.config import Settings
from core.shared.db import Base

ROOT = Path(__file__).resolve().parents[2]

EXPECTED_TABLES = {
    "entity_master",
    "entity_alias",
    "us_kr_group_map",
    "raw_ingest_queue",
    "market_events",
    "event_entity_links",
    "premarket_briefings",
    "premarket_briefing_snapshots",
    "batch_job_runs",
    "source_poll_status",
    "dlq_events",
    "insider_transactions",
    "institutional_holdings",
    "watchlists",
    "watchlist_items",
    "research_reports",
}


def test_core_tables_registered() -> None:
    assert set(Base.metadata.tables.keys()) == EXPECTED_TABLES


def test_critical_columns_present() -> None:
    tables = Base.metadata.tables
    assert {
        "is_cluster_primary",
        "is_correction",
        "correction_type",
        "root_event_id",
        "linkage_status",
        "publish_seq",
    } <= set(tables["market_events"].columns.keys())
    assert "lease_until" in tables["raw_ingest_queue"].columns
    assert "published_at" in tables["event_entity_links"].columns
    assert {"as_of_at", "input_status_json"} <= set(tables["premarket_briefings"].columns.keys())
    assert "metrics_json" in tables["batch_job_runs"].columns


def test_critical_indexes_present() -> None:
    tables = Base.metadata.tables
    assert "cusip" in tables["entity_master"].columns
    entity_indexes = {idx.name for idx in tables["entity_master"].indexes}
    assert "uq_entity_master_cusip" in entity_indexes

    event_indexes = {idx.name for idx in tables["market_events"].indexes}
    assert "ix_market_events_published_id_desc" in event_indexes
    assert "ix_market_events_primary_published_id_desc" in event_indexes
    assert "ix_market_events_title_trgm" in event_indexes
    assert "ix_market_events_importance_tags_gin" in event_indexes
    assert "ix_market_events_dart_corp_code" in event_indexes
    assert "uq_market_events_publish_seq" in event_indexes

    queue_indexes = {idx.name for idx in tables["raw_ingest_queue"].indexes}
    assert "ix_raw_ingest_queue_pending" in queue_indexes
    assert "ix_raw_ingest_queue_processing_lease" in queue_indexes

    link_indexes = {idx.name for idx in tables["event_entity_links"].indexes}
    assert "ix_event_entity_links_entity_published_event_desc" in link_indexes

    batch_indexes = {idx.name for idx in tables["batch_job_runs"].indexes}
    assert "uq_batch_job_runs_running" in batch_indexes

    dlq_indexes = {idx.name for idx in tables["dlq_events"].indexes}
    assert "ix_dlq_events_unprocessed_created_desc" in dlq_indexes


def test_settings_processor_sources_parsing() -> None:
    assert Settings(processor_sources="ALL").parsed_processor_sources is None
    assert Settings(processor_sources="").parsed_processor_sources is None
    assert Settings(processor_sources="dart, kr_news, dart").parsed_processor_sources == (
        "dart",
        "kr_news",
    )
    assert Settings(processor_sources="dart,ALL").parsed_processor_sources is None


def test_docker_compose_network_isolation() -> None:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    networks = compose["networks"]

    expected_services = {
        "postgres",
        "collector-dart",
        "collector-kr-news",
        "batch-worker",
        "processor-enricher",
        "core-api",
        "consumer-web",
        "consumer-bot",
        "consumer-mcp",
        "redis",
        "redpanda",
    }
    assert set(services.keys()) == expected_services
    assert set(networks.keys()) == {"db-net", "egress-net", "edge-net"}
    assert networks["db-net"].get("internal") is True

    # Consumers must never be attached to db-net
    for consumer in ("consumer-web", "consumer-bot", "consumer-mcp"):
        assert "db-net" not in services[consumer]["networks"]
        assert "egress-net" not in services[consumer]["networks"]
        assert "edge-net" in services[consumer]["networks"]

    # Postgres must bind strictly to loopback
    assert services["postgres"]["ports"] == ["127.0.0.1:55433:5432"]


def test_public_seed_files_valid_json() -> None:
    sample_groups = json.loads((ROOT / "seeds" / "sample_groups.json").read_text(encoding="utf-8"))
    us_kr_map = json.loads((ROOT / "seeds" / "us_kr_group_map.json").read_text(encoding="utf-8"))

    group_ids = {group["group_id"] for group in sample_groups["groups"]}
    assert len(group_ids) >= 3
    for mapping in us_kr_map["mappings"]:
        assert mapping["kr_bt2_group_id"] in group_ids
        assert 1 <= mapping["weight"] <= 5
