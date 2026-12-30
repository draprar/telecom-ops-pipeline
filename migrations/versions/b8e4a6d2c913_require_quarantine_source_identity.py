"""require source identity for new quarantine records

Revision ID: b8e4a6d2c913
Revises: a7d9e1c2f4b6
"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b8e4a6d2c913"
down_revision: str | Sequence[str] | None = "a7d9e1c2f4b6"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    has_prerequisites = bind.execute(
        sa.text(
            """
            SELECT
                to_regclass('quarantine_records') IS NOT NULL
                AND EXISTS (
                    SELECT 1
                    FROM information_schema.columns
                    WHERE table_schema = current_schema()
                      AND table_name = 'quarantine_records'
                      AND column_name = 'source_row_number'
                )
                AND EXISTS (
                    SELECT 1
                    FROM pg_indexes
                    WHERE schemaname = current_schema()
                      AND tablename = 'quarantine_records'
                      AND indexname = 'uq_quarantine_run_source_position'
                      AND indexdef ILIKE '%WHERE (source_row_number IS NOT NULL)%'
                )
            """
        )
    ).scalar()
    if not has_prerequisites:
        raise RuntimeError(
            "Cannot require quarantine source identity: expected "
            "quarantine_records.source_row_number and its partial unique index "
            "from revision f3b2c1d4e5a6. No data was changed."
        )
    op.execute(
        """
        CREATE FUNCTION enforce_quarantine_source_identity()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF NEW.source_row_number IS NULL OR NEW.source_row_number <= 0 THEN
                RAISE EXCEPTION
                    'new quarantine records require a positive source_row_number'
                    USING ERRCODE = '23514';
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER tr_quarantine_source_identity_insert
        BEFORE INSERT ON quarantine_records
        FOR EACH ROW
        EXECUTE FUNCTION enforce_quarantine_source_identity()
        """
    )


def downgrade() -> None:
    op.execute(
        "DROP TRIGGER tr_quarantine_source_identity_insert ON quarantine_records"
    )
    op.execute("DROP FUNCTION enforce_quarantine_source_identity()")
