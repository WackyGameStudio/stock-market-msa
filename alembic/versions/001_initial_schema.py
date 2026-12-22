"""Initial schema with 9 core tables, pg_trgm, and optimized indexes.

Revision ID: 001_initial_schema
Revises:
Create Date: 2026-12-23
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "001_initial_schema"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")

    # 1. entity_master
    op.create_table(
        "entity_master",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("entity_type", sa.String(length=16), nullable=False),
        sa.Column("market", sa.String(length=8), nullable=False),
        sa.Column("primary_code", sa.String(length=32), nullable=False),
        sa.Column("corp_code", sa.CHAR(length=8), nullable=True),
        sa.Column("cik", sa.CHAR(length=10), nullable=True),
        sa.Column("name_ko", sa.String(length=128), nullable=True),
        sa.Column("name_en", sa.String(length=128), nullable=True),
        sa.Column("bt2_group_id", sa.String(length=80), nullable=True),
        sa.Column("bt2_group_name", sa.String(length=64), nullable=True),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("TRUE"), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "entity_type IN ('STOCK', 'INDEX', 'GROUP')",
            name="ck_entity_master_entity_type",
        ),
        sa.CheckConstraint("market IN ('KR', 'US', 'GLOBAL')", name="ck_entity_master_market"),
        sa.PrimaryKeyConstraint("id", name="pk_entity_master"),
        sa.UniqueConstraint("market", "primary_code", name="uq_entity_master_market_primary_code"),
    )
    op.create_index(
        "uq_entity_master_corp_code",
        "entity_master",
        ["corp_code"],
        unique=True,
        postgresql_where=sa.text("corp_code IS NOT NULL"),
    )
    op.create_index(
        "uq_entity_master_cik",
        "entity_master",
        ["cik"],
        unique=True,
        postgresql_where=sa.text("cik IS NOT NULL"),
    )
    op.create_index(
        "ix_entity_master_bt2_group_id",
        "entity_master",
        ["bt2_group_id"],
        unique=False,
        postgresql_where=sa.text("bt2_group_id IS NOT NULL"),
    )

    # 2. entity_alias
    op.create_table(
        "entity_alias",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("entity_id", sa.BigInteger(), nullable=False),
        sa.Column("alias_text", sa.String(length=128), nullable=False),
        sa.Column("alias_type", sa.String(length=24), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "alias_type IN ('NAME', 'FORMER_NAME', 'TICKER', 'KEYWORD')",
            name="ck_entity_alias_alias_type",
        ),
        sa.ForeignKeyConstraint(
            ["entity_id"],
            ["entity_master.id"],
            name="fk_entity_alias_entity_id_entity_master",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_entity_alias"),
        sa.UniqueConstraint("entity_id", "alias_text", name="uq_entity_alias_entity_alias_text"),
    )
    op.create_index(
        "ix_entity_alias_alias_text_trgm",
        "entity_alias",
        ["alias_text"],
        unique=False,
        postgresql_using="gin",
        postgresql_ops={"alias_text": "gin_trgm_ops"},
    )

    # 3. us_kr_group_map
    op.create_table(
        "us_kr_group_map",
        sa.Column("us_entity_id", sa.BigInteger(), nullable=False),
        sa.Column("kr_bt2_group_id", sa.String(length=80), nullable=False),
        sa.Column("relation_note", sa.String(length=255), nullable=True),
        sa.Column("weight", sa.SmallInteger(), server_default=sa.text("1"), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("weight BETWEEN 1 AND 5", name="ck_us_kr_group_map_weight_range"),
        sa.ForeignKeyConstraint(
            ["us_entity_id"],
            ["entity_master.id"],
            name="fk_us_kr_group_map_us_entity_id_entity_master",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("us_entity_id", "kr_bt2_group_id", name="pk_us_kr_group_map"),
    )

    # 4. raw_ingest_queue
    op.create_table(
        "raw_ingest_queue",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("source", sa.String(length=32), nullable=False),
        sa.Column("source_event_id", sa.String(length=128), nullable=False),
        sa.Column("payload_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "status", sa.String(length=16), server_default=sa.text("'PENDING'"), nullable=False
        ),
        sa.Column("attempts", sa.SmallInteger(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("lease_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("trace_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column(
            "ingested_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "status IN ('PENDING', 'PROCESSING', 'DONE', 'FAILED')",
            name="ck_raw_ingest_queue_status",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_raw_ingest_queue"),
        sa.UniqueConstraint("source", "source_event_id", name="uq_raw_ingest_queue_source_event"),
    )
    op.create_index(
        "ix_raw_ingest_queue_pending",
        "raw_ingest_queue",
        ["source", "available_at", "id"],
        unique=False,
        postgresql_where=sa.text("status = 'PENDING'"),
    )
    op.create_index(
        "ix_raw_ingest_queue_processing_lease",
        "raw_ingest_queue",
        ["lease_until"],
        unique=False,
        postgresql_where=sa.text("status = 'PROCESSING'"),
    )

    # 5. market_events
    op.create_table(
        "market_events",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("event_kind", sa.String(length=32), nullable=False),
        sa.Column("source", sa.String(length=32), nullable=False),
        sa.Column("source_event_id", sa.String(length=128), nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("summary_snippet", sa.Text(), nullable=True),
        sa.Column("canonical_url", sa.Text(), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ingested_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "processed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "importance_score", sa.SmallInteger(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column(
            "importance_tags",
            sa.ARRAY(sa.Text()),
            server_default=sa.text("'{}'::text[]"),
            nullable=False,
        ),
        sa.Column("dedup_cluster_id", sa.String(length=64), nullable=True),
        sa.Column(
            "is_cluster_primary", sa.Boolean(), server_default=sa.text("TRUE"), nullable=False
        ),
        sa.Column("parent_event_id", sa.BigInteger(), nullable=True),
        sa.Column("is_correction", sa.Boolean(), server_default=sa.text("FALSE"), nullable=False),
        sa.Column("correction_type", sa.String(length=32), nullable=True),
        sa.Column(
            "provenance_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "importance_score BETWEEN 0 AND 100",
            name="ck_market_events_importance_score_range",
        ),
        sa.ForeignKeyConstraint(
            ["parent_event_id"],
            ["market_events.id"],
            name="fk_market_events_parent_event_id_market_events",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_market_events"),
        sa.UniqueConstraint("source", "source_event_id", name="uq_market_events_source_event"),
    )
    op.create_index(
        "ix_market_events_published_id_desc",
        "market_events",
        [sa.text("published_at DESC"), sa.text("id DESC")],
        unique=False,
    )
    op.create_index(
        "ix_market_events_primary_published_id_desc",
        "market_events",
        [sa.text("published_at DESC"), sa.text("id DESC")],
        unique=False,
        postgresql_where=sa.text("is_cluster_primary = TRUE"),
    )
    op.create_index(
        "ix_market_events_kind_published_id_desc",
        "market_events",
        ["event_kind", sa.text("published_at DESC"), sa.text("id DESC")],
        unique=False,
    )
    op.create_index(
        "ix_market_events_importance_tags_gin",
        "market_events",
        ["importance_tags"],
        unique=False,
        postgresql_using="gin",
    )
    op.create_index(
        "ix_market_events_title_trgm",
        "market_events",
        ["title"],
        unique=False,
        postgresql_using="gin",
        postgresql_ops={"title": "gin_trgm_ops"},
    )
    op.create_index(
        "ix_market_events_dedup_cluster_id",
        "market_events",
        ["dedup_cluster_id"],
        unique=False,
        postgresql_where=sa.text("dedup_cluster_id IS NOT NULL"),
    )

    # 6. event_entity_links
    op.create_table(
        "event_entity_links",
        sa.Column("event_id", sa.BigInteger(), nullable=False),
        sa.Column("entity_id", sa.BigInteger(), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("match_method", sa.String(length=24), nullable=False),
        sa.Column("confidence", sa.REAL(), nullable=False),
        sa.CheckConstraint(
            "confidence BETWEEN 0 AND 1",
            name="ck_event_entity_links_confidence_range",
        ),
        sa.ForeignKeyConstraint(
            ["entity_id"],
            ["entity_master.id"],
            name="fk_event_entity_links_entity_id_entity_master",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["market_events.id"],
            name="fk_event_entity_links_event_id_market_events",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("event_id", "entity_id", name="pk_event_entity_links"),
    )
    op.create_index(
        "ix_event_entity_links_entity_published_event_desc",
        "event_entity_links",
        ["entity_id", sa.text("published_at DESC"), sa.text("event_id DESC")],
        unique=False,
    )

    # 7. premarket_briefings
    op.create_table(
        "premarket_briefings",
        sa.Column("trade_date", sa.Date(), nullable=False),
        sa.Column("us_macro_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("us_to_kr_themes_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("dart_overnight_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("news_clusters_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("markdown_summary", sa.Text(), nullable=False),
        sa.Column("version", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column(
            "generated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("trade_date", name="pk_premarket_briefings"),
    )

    # 8. batch_job_runs
    op.create_table(
        "batch_job_runs",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("job_name", sa.String(length=64), nullable=False),
        sa.Column("trade_date", sa.Date(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("rows_processed", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "status IN ('RUNNING', 'SUCCESS', 'FAILED')",
            name="ck_batch_job_runs_status",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_batch_job_runs"),
    )
    op.create_index(
        "ix_batch_job_runs_job_date_started_desc",
        "batch_job_runs",
        ["job_name", "trade_date", sa.text("started_at DESC")],
        unique=False,
    )
    op.create_index(
        "uq_batch_job_runs_running",
        "batch_job_runs",
        ["job_name", "trade_date"],
        unique=True,
        postgresql_where=sa.text("status = 'RUNNING'"),
    )

    # 9. dlq_events
    op.create_table(
        "dlq_events",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("raw_queue_id", sa.BigInteger(), nullable=True),
        sa.Column("source", sa.String(length=32), nullable=False),
        sa.Column("error_type", sa.String(length=64), nullable=False),
        sa.Column("error_detail", sa.Text(), nullable=False),
        sa.Column("payload_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("reprocessed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["raw_queue_id"],
            ["raw_ingest_queue.id"],
            name="fk_dlq_events_raw_queue_id_raw_ingest_queue",
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_dlq_events"),
    )
    op.create_index(
        "ix_dlq_events_unprocessed_created_desc",
        "dlq_events",
        [sa.text("created_at DESC")],
        unique=False,
        postgresql_where=sa.text("reprocessed_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_table("dlq_events")
    op.drop_table("batch_job_runs")
    op.drop_table("premarket_briefings")
    op.drop_table("event_entity_links")
    op.drop_table("market_events")
    op.drop_table("raw_ingest_queue")
    op.drop_table("us_kr_group_map")
    op.drop_table("entity_alias")
    op.drop_table("entity_master")
