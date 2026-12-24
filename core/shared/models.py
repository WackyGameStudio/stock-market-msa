from datetime import date, datetime
from decimal import Decimal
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
    Numeric,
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
            "uq_entity_master_cusip",
            "cusip",
            unique=True,
            postgresql_where=text("cusip IS NOT NULL"),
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
    cusip: Mapped[str | None] = mapped_column(CHAR(9), nullable=True)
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
        CheckConstraint(
            "parent_event_id IS NULL OR parent_event_id <> id",
            name="no_self_parent",
        ),
        CheckConstraint(
            "linkage_status IS NULL OR linkage_status IN ('CONFIRMED', 'AMBIGUOUS', 'UNLINKED')",
            name="linkage_status",
        ),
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
        Index(
            "ix_market_events_dart_corp_code",
            text("(provenance_json->>'corp_code')"),
            text("published_at DESC"),
            postgresql_where=text("event_kind = 'DART_FILING'"),
        ),
        Index(
            "uq_market_events_publish_seq",
            "publish_seq",
            unique=True,
            postgresql_where=text("publish_seq IS NOT NULL"),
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
    root_event_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("market_events.id", ondelete="SET NULL"),
        nullable=True,
    )
    linkage_status: Mapped[str | None] = mapped_column(String(24), nullable=True)
    publish_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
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
    as_of_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    input_status_json: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb"), default=dict
    )
    generated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class PremarketBriefingSnapshot(Base):
    __tablename__ = "premarket_briefing_snapshots"
    __table_args__ = (
        UniqueConstraint(
            "trade_date",
            "version",
            name="uq_premarket_briefing_snapshots_date_version",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    as_of_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    us_macro_json: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    us_to_kr_themes_json: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    dart_overnight_json: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    news_clusters_json: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    input_status_json: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb"), default=dict
    )
    markdown_summary: Mapped[str] = mapped_column(Text, nullable=False)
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
    metrics_json: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb"), default=dict
    )


class SourcePollStatus(Base):
    __tablename__ = "source_poll_status"
    __table_args__ = (
        CheckConstraint("last_status IN ('OK', 'PARTIAL', 'FAILED')", name="last_status"),
    )

    source: Mapped[str] = mapped_column(String(32), primary_key=True)
    last_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    last_success_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_event_ingested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_status: Mapped[str] = mapped_column(String(16), nullable=False)
    requests_total: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0"), default=0
    )
    requests_succeeded: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0"), default=0
    )
    requests_failed: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0"), default=0
    )
    source_items_returned: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0"), default=0
    )
    rows_inserted: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0"), default=0
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)


class InsiderTransaction(Base):
    __tablename__ = "insider_transactions"
    __table_args__ = (
        UniqueConstraint(
            "accession_number",
            "table_kind",
            "row_index",
            name="uq_insider_transactions_acc_table_row",
        ),
        CheckConstraint(
            "table_kind IN ('NON_DERIVATIVE', 'DERIVATIVE', 'DEBT', 'EXPLANATORY')",
            name="table_kind",
        ),
        CheckConstraint(
            "amendment_action IN ('ORIGINAL', 'MODIFY', 'ADD', 'EXPLANATORY_ONLY', 'UNRESOLVED')",
            name="amendment_action",
        ),
        Index(
            "ix_insider_transactions_ticker_filing_desc",
            "issuer_ticker",
            text("filing_date DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_insider_transactions_entity_avail_desc",
            "entity_id",
            text("available_at DESC"),
            text("id DESC"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    event_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("market_events.id", ondelete="CASCADE"),
        nullable=False,
    )
    entity_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("entity_master.id", ondelete="SET NULL"),
        nullable=True,
    )
    accession_number: Mapped[str] = mapped_column(String(32), nullable=False)
    form_type: Mapped[str] = mapped_column(String(8), nullable=False)
    amended_accession_number: Mapped[str | None] = mapped_column(String(32), nullable=True)
    is_amendment: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("FALSE"), default=False
    )
    amendment_action: Mapped[str] = mapped_column(
        String(24), nullable=False, server_default=text("'ORIGINAL'"), default="ORIGINAL"
    )
    target_row_key: Mapped[str | None] = mapped_column(String(160), nullable=True)
    xml_url: Mapped[str] = mapped_column(Text, nullable=False)
    table_kind: Mapped[str] = mapped_column(String(24), nullable=False)
    row_index: Mapped[int] = mapped_column(Integer, nullable=False)
    xml_xpath: Mapped[str] = mapped_column(String(160), nullable=False)
    issuer_cik: Mapped[str] = mapped_column(CHAR(10), nullable=False)
    issuer_ticker: Mapped[str | None] = mapped_column(String(16), nullable=True)
    reporting_owners_json: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, server_default=text("'[]'::jsonb"), default=list
    )
    security_title: Mapped[str] = mapped_column(String(160), nullable=False)
    transaction_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    filing_date: Mapped[date] = mapped_column(Date, nullable=False)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    transaction_code: Mapped[str | None] = mapped_column(String(8), nullable=True)
    acquired_disposed_code: Mapped[str | None] = mapped_column(CHAR(1), nullable=True)
    shares: Mapped[Decimal | None] = mapped_column(Numeric(20, 4), nullable=True)
    shares_unit: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'shares'"), default="shares"
    )
    price_per_share: Mapped[Decimal | None] = mapped_column(Numeric(20, 6), nullable=True)
    price_unit: Mapped[str] = mapped_column(
        String(24), nullable=False, server_default=text("'USD/share'"), default="USD/share"
    )
    currency: Mapped[str] = mapped_column(
        String(8), nullable=False, server_default=text("'USD'"), default="USD"
    )
    computed_amount: Mapped[Decimal | None] = mapped_column(Numeric(24, 6), nullable=True)
    amount_is_computed: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("TRUE"), default=True
    )
    price_missing_reason: Mapped[str | None] = mapped_column(String(64), nullable=True)
    footnotes_json: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, server_default=text("'[]'::jsonb"), default=list
    )
    is_10b5_1_plan: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    shares_owned_following: Mapped[Decimal | None] = mapped_column(Numeric(20, 4), nullable=True)


class InstitutionalHolding(Base):
    __tablename__ = "institutional_holdings"
    __table_args__ = (
        UniqueConstraint(
            "accession_number",
            "row_index",
            name="uq_institutional_holdings_acc_row",
        ),
        CheckConstraint(
            "form_type IN ('13F-HR', '13F-HR/A')",
            name="form_type",
        ),
        CheckConstraint(
            "amendment_type IN ('ORIGINAL', 'RESTATEMENT', 'NEW_HOLDINGS', 'UNRESOLVED')",
            name="amendment_type",
        ),
        CheckConstraint("amt_type IN ('SH', 'PRN')", name="amt_type"),
        CheckConstraint(
            "put_call IS NULL OR put_call IN ('PUT', 'CALL')",
            name="put_call",
        ),
        Index(
            "ix_institutional_holdings_ticker_period_desc",
            "issuer_ticker",
            text("period_of_report DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_institutional_holdings_cusip_avail_desc",
            "cusip",
            text("available_at DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_institutional_holdings_inst_period",
            "institution_cik",
            text("period_of_report DESC"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    event_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("market_events.id", ondelete="CASCADE"),
        nullable=False,
    )
    entity_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("entity_master.id", ondelete="SET NULL"),
        nullable=True,
    )
    accession_number: Mapped[str] = mapped_column(String(32), nullable=False)
    form_type: Mapped[str] = mapped_column(String(12), nullable=False)
    amendment_type: Mapped[str] = mapped_column(
        String(24), nullable=False, server_default=text("'ORIGINAL'"), default="ORIGINAL"
    )
    amended_accession_number: Mapped[str | None] = mapped_column(String(32), nullable=True)
    institution_cik: Mapped[str] = mapped_column(CHAR(10), nullable=False)
    institution_name: Mapped[str] = mapped_column(String(160), nullable=False)
    row_index: Mapped[int] = mapped_column(Integer, nullable=False)
    xml_url: Mapped[str] = mapped_column(Text, nullable=False)
    xml_xpath: Mapped[str] = mapped_column(String(160), nullable=False)
    issuer_name: Mapped[str] = mapped_column(String(160), nullable=False)
    title_of_class: Mapped[str] = mapped_column(String(64), nullable=False)
    cusip: Mapped[str] = mapped_column(CHAR(9), nullable=False)
    issuer_ticker: Mapped[str | None] = mapped_column(String(16), nullable=True)
    value_usd: Mapped[Decimal] = mapped_column(Numeric(24, 4), nullable=False)
    shares_or_prn_amt: Mapped[Decimal] = mapped_column(Numeric(20, 4), nullable=False)
    amt_type: Mapped[str] = mapped_column(String(8), nullable=False)
    put_call: Mapped[str | None] = mapped_column(String(8), nullable=True)
    period_of_report: Mapped[date] = mapped_column(Date, nullable=False)
    filing_date: Mapped[date] = mapped_column(Date, nullable=False)
    public_confirmed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class Watchlist(Base):
    __tablename__ = "watchlists"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    description: Mapped[str | None] = mapped_column(String(255), nullable=True)
    is_default: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("FALSE"), default=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class WatchlistItem(Base):
    __tablename__ = "watchlist_items"
    __table_args__ = (
        CheckConstraint("priority BETWEEN 1 AND 5", name="priority_range"),
        CheckConstraint(
            "alert_min_importance BETWEEN 0 AND 100",
            name="alert_min_importance_range",
        ),
    )

    watchlist_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("watchlists.id", ondelete="CASCADE"),
        primary_key=True,
    )
    entity_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("entity_master.id", ondelete="CASCADE"),
        primary_key=True,
    )
    priority: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, server_default=text("3"), default=3
    )
    alert_min_importance: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, server_default=text("60"), default=60
    )
    note: Mapped[str | None] = mapped_column(String(255), nullable=True)
    added_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ResearchReport(Base):
    __tablename__ = "research_reports"
    __table_args__ = (
        CheckConstraint(
            "report_kind IN ('STOCK_DOSSIER', 'DAILY_BRIEFING', 'THEME_NOTE', 'CUSTOM')",
            name="report_kind",
        ),
        Index(
            "ix_research_reports_kind_subject_created_desc",
            "report_kind",
            "subject_code",
            text("created_at DESC"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    report_kind: Mapped[str] = mapped_column(String(32), nullable=False)
    subject_code: Mapped[str | None] = mapped_column(String(32), nullable=True)
    trade_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    markdown_body: Mapped[str] = mapped_column(Text, nullable=False)
    citations_json: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, server_default=text("'[]'::jsonb"), default=list
    )
    metadata_json: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb"), default=dict
    )
    author_app: Mapped[str] = mapped_column(
        String(64), nullable=False, server_default=text("'manual'"), default="manual"
    )
    version: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("1"), default=1
    )
    as_of_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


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
