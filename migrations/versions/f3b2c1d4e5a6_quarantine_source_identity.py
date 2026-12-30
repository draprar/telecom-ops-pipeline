"""add source row identity to quarantine records

Revision ID: f3b2c1d4e5a6
Revises: e91b4c7a2d08
"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "f3b2c1d4e5a6"
down_revision: str | Sequence[str] | None = "e91b4c7a2d08"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "quarantine_records",
        sa.Column("source_row_number", sa.Integer(), nullable=True),
    )
    op.create_check_constraint(
        "ck_quarantine_source_row_number_positive",
        "quarantine_records",
        "source_row_number IS NULL OR source_row_number > 0",
    )
    op.create_index(
        "uq_quarantine_run_source_position",
        "quarantine_records",
        ["pipeline_run_id", "source_system", "source_row_number"],
        unique=True,
        postgresql_where=sa.text("source_row_number IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index(
        "uq_quarantine_run_source_position",
        table_name="quarantine_records",
    )
    op.drop_constraint(
        "ck_quarantine_source_row_number_positive",
        "quarantine_records",
        type_="check",
    )
    op.drop_column("quarantine_records", "source_row_number")
