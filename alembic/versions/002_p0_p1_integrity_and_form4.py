"""P0/P1 integrity columns, publish_seq, briefing snapshots, source status, and Form 4 table.

Revision ID: 002_p0_p1_integrity_and_form4
Revises: 001_initial_schema
Create Date: 2026-12-24
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "002_p0_p1_integrity_and_form4"
down_revision: str | None = "001_initial_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE SEQUENCE IF NOT EXISTS market_events_publish_seq")

    # market_events extensions
    op.add_column("market_events", sa.Column("root_event_id", sa.BigInteger(), nullable=True))
    op.add_column("market_events", sa.Column("linkage_status", sa.String(length=24), nullable=True))
    op.add_column("market_events", sa.Column("publish_seq", sa.BigInteger(), nullable=True))
    op.create_foreign_key(
        "fk_market_events_root_event_id_market_events",
        "market_events",
        "market_events",
        ["root_event_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_check_constraint(
        "ck_market_events_no_self_parent",
        "market_events",
        "parent_event_id IS NULL OR parent_event_id <> id",
    )
    op.create_check_constraint(
        "ck_market_events_linkage_status",
        "market_events",
        "linkage_status IS NULL OR linkage_status IN ('CONFIRMED', 'AMBIGUOUS', 'UNLINKED')",
    )
    op.create_index(
        "ix_market_events_dart_corp_code",
        "market_events",
        [sa.text("(provenance_json->>'corp_code')"), sa.text("published_at DESC")],
        unique=False,
        postgresql_where=sa.text("event_kind = 'DART_FILING'"),
    )
    op.create_index(
        "uq_market_events_publish_seq",
        "market_events",
        ["publish_seq"],
        unique=True,
        postgresql_where=sa.text("publish_seq IS NOT NULL"),
    )

    # premarket_briefings extensions
    op.add_column(
        "premarket_briefings",
        sa.Column("as_of_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "premarket_briefings",
        sa.Column(
            "input_status_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
    )

    # premarket_briefing_snapshots (immutable version archive)
    op.create_table(
        "premarket_briefing_snapshots",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("trade_date", sa.Date(), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("as_of_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("us_macro_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("us_to_kr_themes_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("dart_overnight_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("news_clusters_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "input_status_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("markdown_summary", sa.Text(), nullable=False),
        sa.Column(
            "generated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_premarket_briefing_snapshots"),
        sa.UniqueConstraint(
            "trade_date",
            "version",
            name="uq_premarket_briefing_snapshots_date_version",
        ),
    )

    # batch_job_runs metrics
    op.add_column(
        "batch_job_runs",
        sa.Column(
            "metrics_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
    )

    # source_poll_status
    op.create_table(
        "source_poll_status",
        sa.Column("source", sa.String(length=32), nullable=False),
        sa.Column(
            "last_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("last_success_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_event_ingested_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_status", sa.String(length=16), nullable=False),
        sa.Column("requests_total", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("requests_succeeded", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("requests_failed", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "source_items_returned", sa.Integer(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column("rows_inserted", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "last_status IN ('OK', 'PARTIAL', 'FAILED')",
            name="ck_source_poll_status_last_status",
        ),
        sa.PrimaryKeyConstraint("source", name="pk_source_poll_status"),
    )

    # insider_transactions (Form 4 / 4/A structured rows)
    op.create_table(
        "insider_transactions",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("event_id", sa.BigInteger(), nullable=False),
        sa.Column("entity_id", sa.BigInteger(), nullable=True),
        sa.Column("accession_number", sa.String(length=32), nullable=False),
        sa.Column("form_type", sa.String(length=8), nullable=False),
        sa.Column("amended_accession_number", sa.String(length=32), nullable=True),
        sa.Column("is_amendment", sa.Boolean(), server_default=sa.text("FALSE"), nullable=False),
        sa.Column(
            "amendment_action",
            sa.String(length=24),
            server_default=sa.text("'ORIGINAL'"),
            nullable=False,
        ),
        sa.Column("target_row_key", sa.String(length=160), nullable=True),
        sa.Column("xml_url", sa.Text(), nullable=False),
        sa.Column("table_kind", sa.String(length=24), nullable=False),
        sa.Column("row_index", sa.Integer(), nullable=False),
        sa.Column("xml_xpath", sa.String(length=160), nullable=False),
        sa.Column("issuer_cik", sa.CHAR(length=10), nullable=False),
        sa.Column("issuer_ticker", sa.String(length=16), nullable=True),
        sa.Column(
            "reporting_owners_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("security_title", sa.String(length=160), nullable=False),
        sa.Column("transaction_date", sa.Date(), nullable=True),
        sa.Column("filing_date", sa.Date(), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("transaction_code", sa.String(length=8), nullable=True),
        sa.Column("acquired_disposed_code", sa.CHAR(length=1), nullable=True),
        sa.Column("shares", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.Column(
            "shares_unit",
            sa.String(length=16),
            server_default=sa.text("'shares'"),
            nullable=False,
        ),
        sa.Column("price_per_share", sa.Numeric(precision=20, scale=6), nullable=True),
        sa.Column(
            "price_unit",
            sa.String(length=24),
            server_default=sa.text("'USD/share'"),
            nullable=False,
        ),
        sa.Column("currency", sa.String(length=8), server_default=sa.text("'USD'"), nullable=False),
        sa.Column("computed_amount", sa.Numeric(precision=24, scale=6), nullable=True),
        sa.Column(
            "amount_is_computed", sa.Boolean(), server_default=sa.text("TRUE"), nullable=False
        ),
        sa.Column("price_missing_reason", sa.String(length=64), nullable=True),
        sa.Column(
            "footnotes_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("is_10b5_1_plan", sa.Boolean(), nullable=True),
        sa.Column("shares_owned_following", sa.Numeric(precision=20, scale=4), nullable=True),
        sa.CheckConstraint(
            "table_kind IN ('NON_DERIVATIVE', 'DERIVATIVE', 'DEBT', 'EXPLANATORY')",
            name="ck_insider_transactions_table_kind",
        ),
        sa.CheckConstraint(
            "amendment_action IN ('ORIGINAL', 'MODIFY', 'ADD', 'EXPLANATORY_ONLY', 'UNRESOLVED')",
            name="ck_insider_transactions_amendment_action",
        ),
        sa.ForeignKeyConstraint(
            ["entity_id"],
            ["entity_master.id"],
            name="fk_insider_transactions_entity_id_entity_master",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["market_events.id"],
            name="fk_insider_transactions_event_id_market_events",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_insider_transactions"),
        sa.UniqueConstraint(
            "accession_number",
            "table_kind",
            "row_index",
            name="uq_insider_transactions_acc_table_row",
        ),
    )
    op.create_index(
        "ix_insider_transactions_ticker_filing_desc",
        "insider_transactions",
        ["issuer_ticker", sa.text("filing_date DESC"), sa.text("id DESC")],
        unique=False,
    )
    op.create_index(
        "ix_insider_transactions_entity_avail_desc",
        "insider_transactions",
        ["entity_id", sa.text("available_at DESC"), sa.text("id DESC")],
        unique=False,
    )


def downgrade() -> None:
    op.drop_table("insider_transactions")
    op.drop_table("source_poll_status")
    op.drop_column("batch_job_runs", "metrics_json")
    op.drop_table("premarket_briefing_snapshots")
    op.drop_column("premarket_briefings", "input_status_json")
    op.drop_column("premarket_briefings", "as_of_at")
    op.drop_index("uq_market_events_publish_seq", table_name="market_events")
    op.drop_index("ix_market_events_dart_corp_code", table_name="market_events")
    op.drop_constraint("ck_market_events_linkage_status", "market_events", type_="check")
    op.drop_constraint("ck_market_events_no_self_parent", "market_events", type_="check")
    op.drop_constraint(
        "fk_market_events_root_event_id_market_events", "market_events", type_="foreignkey"
    )
    op.drop_column("market_events", "publish_seq")
    op.drop_column("market_events", "linkage_status")
    op.drop_column("market_events", "root_event_id")
    op.execute("DROP SEQUENCE IF EXISTS market_events_publish_seq")
