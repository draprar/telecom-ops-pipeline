"""add warehouse integrity constraints with safe preconditions

Revision ID: a7d9e1c2f4b6
Revises: f3b2c1d4e5a6
"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "a7d9e1c2f4b6"
down_revision: str | Sequence[str] | None = "f3b2c1d4e5a6"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _require_no_rows(sql, diagnostic):
    bind = op.get_bind()
    result = bind.execute(sa.text(sql)).scalar()
    if result:
        raise RuntimeError(f"{diagnostic}: {result} incompatible row(s)")


def upgrade() -> None:
    _require_no_rows(
        "SELECT COUNT(*) FROM ("
        "SELECT task_id FROM fact_work_orders "
        "WHERE task_id IS NOT NULL GROUP BY task_id HAVING COUNT(*) > 1"
        ") duplicates",
        "Warehouse integrity precheck failed on duplicate fact_work_orders.task_id",
    )
    _require_no_rows(
        "SELECT COUNT(*) FROM fact_work_orders "
        "WHERE task_id IS NULL OR technician_id IS NULL OR date_id IS NULL "
        "OR task_type IS NULL OR duration_minutes IS NULL OR status IS NULL "
        "OR duration_minutes <= 0",
        "Warehouse integrity precheck failed on fact_work_orders",
    )
    _require_no_rows(
        "SELECT COUNT(*) FROM fact_work_order_materials "
        "WHERE task_id IS NULL OR material_id IS NULL "
        "OR quantity IS NULL OR quantity <= 0 "
        "OR line_cost IS NULL OR line_cost < 0",
        "Warehouse integrity precheck failed on fact_work_order_materials",
    )
    _require_no_rows(
        "SELECT COUNT(*) FROM dim_material "
        "WHERE material_name IS NULL OR unit_cost IS NULL OR unit_cost < 0",
        "Warehouse integrity precheck failed on dim_material",
    )

    op.alter_column("fact_work_orders", "task_id", existing_type=sa.Integer(), nullable=False)
    op.alter_column(
        "fact_work_orders", "technician_id", existing_type=sa.Integer(), nullable=False
    )
    op.alter_column("fact_work_orders", "date_id", existing_type=sa.Integer(), nullable=False)
    op.alter_column(
        "fact_work_orders", "task_type", existing_type=sa.String(length=50), nullable=False
    )
    op.alter_column(
        "fact_work_orders",
        "duration_minutes",
        existing_type=sa.Integer(),
        nullable=False,
    )
    op.alter_column(
        "fact_work_orders", "status", existing_type=sa.String(length=20), nullable=False
    )
    op.alter_column(
        "dim_material", "unit_cost", existing_type=sa.Numeric(10, 2), nullable=False
    )

    op.create_check_constraint(
        "ck_fact_work_orders_task_id_positive",
        "fact_work_orders",
        "task_id > 0",
    )
    op.create_check_constraint(
        "ck_fact_work_orders_duration_positive",
        "fact_work_orders",
        "duration_minutes > 0",
    )
    op.create_check_constraint(
        "ck_fact_work_order_materials_quantity_positive",
        "fact_work_order_materials",
        "quantity > 0",
    )
    op.create_check_constraint(
        "ck_fact_work_order_materials_line_cost_nonnegative",
        "fact_work_order_materials",
        "line_cost >= 0",
    )
    op.create_check_constraint(
        "ck_dim_material_unit_cost_nonnegative",
        "dim_material",
        "unit_cost >= 0",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_dim_material_unit_cost_nonnegative", "dim_material", type_="check"
    )
    op.drop_constraint(
        "ck_fact_work_order_materials_line_cost_nonnegative",
        "fact_work_order_materials",
        type_="check",
    )
    op.drop_constraint(
        "ck_fact_work_order_materials_quantity_positive",
        "fact_work_order_materials",
        type_="check",
    )
    op.drop_constraint(
        "ck_fact_work_orders_duration_positive", "fact_work_orders", type_="check"
    )
    op.drop_constraint(
        "ck_fact_work_orders_task_id_positive", "fact_work_orders", type_="check"
    )

    op.alter_column("dim_material", "unit_cost", nullable=True)
    op.alter_column("fact_work_orders", "status", nullable=True)
    op.alter_column("fact_work_orders", "duration_minutes", nullable=True)
    op.alter_column("fact_work_orders", "task_type", nullable=True)
    op.alter_column("fact_work_orders", "date_id", nullable=True)
    op.alter_column("fact_work_orders", "technician_id", nullable=True)
    op.alter_column("fact_work_orders", "task_id", nullable=True)
