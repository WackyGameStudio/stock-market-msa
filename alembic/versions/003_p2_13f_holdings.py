"""Add SEC 13F-HR institutional_holdings table with 4 distinct temporal columns.

Revision ID: 003_p2_13f_holdings
Revises: 002_p0_p1_integrity_and_form4
Create Date: 2026-12-24
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "003_p2_13f_holdings"
down_revision: str | None = "002_p0_p1_integrity_and_form4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "institutional_holdings",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("event_id", sa.BigInteger(), nullable=False),
        sa.Column("entity_id", sa.BigInteger(), nullable=True),
        sa.Column("accession_number", sa.String(length=32), nullable=False),
        sa.Column("form_type", sa.String(length=12), nullable=False),
        sa.Column(
            "amendment_type",
            sa.String(length=24),
            server_default=sa.text("'ORIGINAL'"),
            nullable=False,
        ),
        sa.Column("amended_accession_number", sa.String(length=32), nullable=True),
        sa.Column("institution_cik", sa.CHAR(length=10), nullable=False),
        sa.Column("institution_name", sa.String(length=160), nullable=False),
        sa.Column("row_index", sa.Integer(), nullable=False),
        sa.Column("xml_url", sa.Text(), nullable=False),
        sa.Column("xml_xpath", sa.String(length=160), nullable=False),
        sa.Column("issuer_name", sa.String(length=160), nullable=False),
        sa.Column("title_of_class", sa.String(length=64), nullable=False),
        sa.Column("cusip", sa.CHAR(length=9), nullable=False),
        sa.Column("issuer_ticker", sa.String(length=16), nullable=True),
        sa.Column("value_usd", sa.Numeric(precision=24, scale=4), nullable=False),
        sa.Column("shares_or_prn_amt", sa.Numeric(precision=20, scale=4), nullable=False),
        sa.Column("amt_type", sa.String(length=8), nullable=False),
        sa.Column("put_call", sa.String(length=8), nullable=True),
        sa.Column("period_of_report", sa.Date(), nullable=False),
        sa.Column("filing_date", sa.Date(), nullable=False),
        sa.Column("public_confirmed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "form_type IN ('13F-HR', '13F-HR/A')",
            name="ck_institutional_holdings_form_type",
        ),
        sa.CheckConstraint(
            "amendment_type IN ('ORIGINAL', 'RESTATEMENT', 'NEW_HOLDINGS', 'UNRESOLVED')",
            name="ck_institutional_holdings_amendment_type",
        ),
        sa.CheckConstraint(
            "amt_type IN ('SH', 'PRN')",
            name="ck_institutional_holdings_amt_type",
        ),
        sa.CheckConstraint(
            "put_call IS NULL OR put_call IN ('PUT', 'CALL')",
            name="ck_institutional_holdings_put_call",
        ),
        sa.ForeignKeyConstraint(
            ["entity_id"],
            ["entity_master.id"],
            name="fk_institutional_holdings_entity_id_entity_master",
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["market_events.id"],
            name="fk_institutional_holdings_event_id_market_events",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_institutional_holdings"),
        sa.UniqueConstraint(
            "accession_number",
            "row_index",
            name="uq_institutional_holdings_acc_row",
        ),
    )
    op.create_index(
        "ix_institutional_holdings_ticker_period_desc",
        "institutional_holdings",
        ["issuer_ticker", sa.text("period_of_report DESC"), sa.text("id DESC")],
        unique=False,
    )
    op.create_index(
        "ix_institutional_holdings_cusip_avail_desc",
        "institutional_holdings",
        ["cusip", sa.text("available_at DESC"), sa.text("id DESC")],
        unique=False,
    )
    op.create_index(
        "ix_institutional_holdings_inst_period",
        "institutional_holdings",
        ["institution_cik", sa.text("period_of_report DESC")],
        unique=False,
    )


def downgrade() -> None:
    op.drop_table("institutional_holdings")
