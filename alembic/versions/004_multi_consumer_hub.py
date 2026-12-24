"""Add multi-consumer hub tables: watchlists, watchlist_items, and research_reports.

Revision ID: 004_multi_consumer_hub
Revises: 003_p2_13f_holdings
Create Date: 2026-12-24
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "004_multi_consumer_hub"
down_revision: str | None = "003_p2_13f_holdings"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "watchlists",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("name", sa.String(length=64), nullable=False),
        sa.Column("description", sa.String(length=255), nullable=True),
        sa.Column("is_default", sa.Boolean(), server_default=sa.text("FALSE"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_watchlists"),
        sa.UniqueConstraint("name", name="uq_watchlists_name"),
    )

    op.create_table(
        "watchlist_items",
        sa.Column("watchlist_id", sa.BigInteger(), nullable=False),
        sa.Column("entity_id", sa.BigInteger(), nullable=False),
        sa.Column("priority", sa.SmallInteger(), server_default=sa.text("3"), nullable=False),
        sa.Column(
            "alert_min_importance",
            sa.SmallInteger(),
            server_default=sa.text("60"),
            nullable=False,
        ),
        sa.Column("note", sa.String(length=255), nullable=True),
        sa.Column(
            "added_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "priority BETWEEN 1 AND 5",
            name="ck_watchlist_items_priority_range",
        ),
        sa.CheckConstraint(
            "alert_min_importance BETWEEN 0 AND 100",
            name="ck_watchlist_items_alert_min_importance_range",
        ),
        sa.ForeignKeyConstraint(
            ["entity_id"],
            ["entity_master.id"],
            name="fk_watchlist_items_entity_id_entity_master",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["watchlist_id"],
            ["watchlists.id"],
            name="fk_watchlist_items_watchlist_id_watchlists",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("watchlist_id", "entity_id", name="pk_watchlist_items"),
    )

    op.create_table(
        "research_reports",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("report_kind", sa.String(length=32), nullable=False),
        sa.Column("subject_code", sa.String(length=32), nullable=True),
        sa.Column("trade_date", sa.Date(), nullable=True),
        sa.Column("title", sa.String(length=200), nullable=False),
        sa.Column("markdown_body", sa.Text(), nullable=False),
        sa.Column(
            "citations_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "metadata_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "author_app",
            sa.String(length=64),
            server_default=sa.text("'manual'"),
            nullable=False,
        ),
        sa.Column("version", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("as_of_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "report_kind IN ('STOCK_DOSSIER', 'DAILY_BRIEFING', 'THEME_NOTE', 'CUSTOM')",
            name="ck_research_reports_report_kind",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_research_reports"),
    )
    op.create_index(
        "ix_research_reports_kind_subject_created_desc",
        "research_reports",
        ["report_kind", "subject_code", sa.text("created_at DESC")],
        unique=False,
    )


def downgrade() -> None:
    op.drop_table("research_reports")
    op.drop_table("watchlist_items")
    op.drop_table("watchlists")
