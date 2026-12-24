"""Add entity_master.cusip column and partial unique index for DB-driven 13F resolution.

Revision ID: 005_entity_cusip_and_quality
Revises: 004_multi_consumer_hub
Create Date: 2026-12-24
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "005_entity_cusip_and_quality"
down_revision: str | None = "004_multi_consumer_hub"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("entity_master", sa.Column("cusip", sa.CHAR(length=9), nullable=True))
    op.create_index(
        "uq_entity_master_cusip",
        "entity_master",
        ["cusip"],
        unique=True,
        postgresql_where=sa.text("cusip IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("uq_entity_master_cusip", table_name="entity_master")
    op.drop_column("entity_master", "cusip")
