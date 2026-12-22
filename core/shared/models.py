from datetime import date, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    ARRAY,
    CHAR,
    REAL,
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column

from core.shared.db import Base


class EntityMaster(Base):
    __tablename__ = "entity_master"
    __table_args__ = (
        UniqueConstraint("market", "primary_code", name="uq_entity_master_market_primary_code"),
        CheckConstraint("entity_type IN ('STOCK', 'INDEX', 'GROUP')", name="entity_type"),
        CheckConstraint("market IN ('KR', 'US', 'GLOBAL')", name="market"),
        Index(
            "uq_entity_master_corp_code",
            "corp_code",
            unique=True,
            postgresql_where=text("corp_code IS NOT NULL"),
        ),
        Index(
            "uq_entity_master_cik",
            "cik",
            unique=True,
            postgresql_where=text("cik IS NOT NULL"),
        ),
        Index(
            "ix_entity_master_bt2_group_id",
            "bt2_group_id",
            postgresql_where=text("bt2_group_id IS NOT NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    entity_type: Mapped[str] = mapped_column(String(16), nullable=False)
    market: Mapped[str] = mapped_column(String(8), nullable=False)
    primary_code: Mapped[str] = mapped_column(String(32), nullable=False)
    corp_code: Mapped[str | None] = mapped_column(CHAR(8), nullable=True)
    cik: Mapped[str | None] = mapped_column(CHAR(10), nullable=True)
    name_ko: Mapped[str | None] = mapped_column(String(128), nullable=True)
    name_en: Mapped[str | None] = mapped_column(String(128), nullable=True)
    bt2_group_id: Mapped[str | None] = mapped_column(String(80), nullable=True)
    bt2_group_name: Mapped[str | None] = mapped_column(String(64), nullable=True)
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("TRUE"), default=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class EntityAlias(Base):
    __tablename__ = "entity_alias"
    __table_args__ = (
        UniqueConstraint("entity_id", "alias_text", name="uq_entity_alias_entity_alias_text"),
        CheckConstraint(
            "alias_type IN ('NAME', 'FORMER_NAME', 'TICKER', 'KEYWORD')",
            name="alias_type",
        ),
        Index(
            "ix_entity_alias_alias_text_trgm",
            "alias_text",
            postgresql_using="gin",
            postgresql_ops={"alias_text": "gin_trgm_ops"},
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    entity_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("entity_master.id", ondelete="CASCADE"),
        nullable=False,
    )
    alias_text: Mapped[str] = mapped_column(String(128), nullable=False)
    alias_type: Mapped[str] = mapped_column(String(24), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class UsKrGroupMap(Base):
    __tablename__ = "us_kr_group_map"
    __table_args__ = (CheckConstraint("weight BETWEEN 1 AND 5", name="weight_range"),)

    us_entity_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("entity_master.id", ondelete="CASCADE"),
        primary_key=True,
    )
    kr_bt2_group_id: Mapped[str] = mapped_column(String(80), primary_key=True)
    relation_note: Mapped[str | None] = mapped_column(String(255), nullable=True)
    weight: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, server_default=text("1"), default=1
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RawIngestQueue(Base):
    __tablename__ = "raw_ingest_queue"
    __table_args__ = (
        UniqueConstraint("source", "source_event_id", name="uq_raw_ingest_queue_source_event"),
        CheckConstraint(
            "status IN ('PENDING', 'PROCESSING', 'DONE', 'FAILED')",
            name="status",
        ),
        Index(
            "ix_raw_ingest_queue_pending",
            "source",
            "available_at",
            "id",
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "ix_raw_ingest_queue_processing_lease",
            "lease_until",
            postgresql_where=text("status = 'PROCESSING'"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    source_event_id: Mapped[str] = mapped_column(String(128), nullable=False)
    payload_json: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'PENDING'"), default="PENDING"
    )
    attempts: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, server_default=text("0"), default=0
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    trace_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class MarketEvent(Base):
    __tablename__ = "market_events"
    __table_args__ = (
        UniqueConstraint("source", "source_event_id", name="uq_market_events_source_event"),
        CheckConstraint("importance_score BETWEEN 0 AND 100", name="importance_score_range"),
        Index(
            "ix_market_events_published_id_desc",
            text("published_at DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_market_events_primary_published_id_desc",
            text("published_at DESC"),
            text("id DESC"),
            postgresql_where=text("is_cluster_primary = TRUE"),
        ),
        Index(
            "ix_market_events_kind_published_id_desc",
            "event_kind",
            text("published_at DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_market_events_importance_tags_gin",
            "importance_tags",
            postgresql_using="gin",
        ),
        Index(
            "ix_market_events_title_trgm",
            "title",
            postgresql_using="gin",
            postgresql_ops={"title": "gin_trgm_ops"},
        ),
        Index(
            "ix_market_events_dedup_cluster_id",
            "dedup_cluster_id",
            postgresql_where=text("dedup_cluster_id IS NOT NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    event_kind: Mapped[str] = mapped_column(String(32), nullable=False)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    source_event_id: Mapped[str] = mapped_column(String(128), nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    summary_snippet: Mapped[str | None] = mapped_column(Text, nullable=True)
    canonical_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    published_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    importance_score: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, server_default=text("0"), default=0
    )
    importance_tags: Mapped[list[str]] = mapped_column(
        ARRAY(Text), nullable=False, server_default=text("'{}'::text[]"), default=list
    )
    dedup_cluster_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    is_cluster_primary: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("TRUE"), default=True
    )
    parent_event_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("market_events.id", ondelete="SET NULL"),
        nullable=True,
    )
    is_correction: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("FALSE"), default=False
    )
    correction_type: Mapped[str | None] = mapped_column(String(32), nullable=True)
    provenance_json: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb"), default=dict
    )


class EventEntityLink(Base):
    __tablename__ = "event_entity_links"
    __table_args__ = (
        CheckConstraint("confidence BETWEEN 0 AND 1", name="confidence_range"),
        Index(
            "ix_event_entity_links_entity_published_event_desc",
            "entity_id",
            text("published_at DESC"),
            text("event_id DESC"),
        ),
    )

    event_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("market_events.id", ondelete="CASCADE"),
        primary_key=True,
    )
    entity_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("entity_master.id", ondelete="CASCADE"),
        primary_key=True,
    )
    published_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    match_method: Mapped[str] = mapped_column(String(24), nullable=False)
    confidence: Mapped[float] = mapped_column(REAL, nullable=False)


class PremarketBriefing(Base):
    __tablename__ = "premarket_briefings"

    trade_date: Mapped[date] = mapped_column(Date, primary_key=True)
    us_macro_json: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    us_to_kr_themes_json: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    dart_overnight_json: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    news_clusters_json: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    markdown_summary: Mapped[str] = mapped_column(Text, nullable=False)
    version: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("1"), default=1
    )
    generated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class BatchJobRun(Base):
    __tablename__ = "batch_job_runs"
    __table_args__ = (
        CheckConstraint("status IN ('RUNNING', 'SUCCESS', 'FAILED')", name="status"),
        Index(
            "ix_batch_job_runs_job_date_started_desc",
            "job_name",
            "trade_date",
            text("started_at DESC"),
        ),
        Index(
            "uq_batch_job_runs_running",
            "job_name",
            "trade_date",
            unique=True,
            postgresql_where=text("status = 'RUNNING'"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    job_name: Mapped[str] = mapped_column(String(64), nullable=False)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    rows_processed: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0"), default=0
    )
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)


class DlqEvent(Base):
    __tablename__ = "dlq_events"
    __table_args__ = (
        Index(
            "ix_dlq_events_unprocessed_created_desc",
            text("created_at DESC"),
            postgresql_where=text("reprocessed_at IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    raw_queue_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("raw_ingest_queue.id", ondelete="SET NULL"),
        nullable=True,
    )
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    error_type: Mapped[str] = mapped_column(String(64), nullable=False)
    error_detail: Mapped[str] = mapped_column(Text, nullable=False)
    payload_json: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    reprocessed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
