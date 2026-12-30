from decimal import Decimal

import pytest
from alembic import command
from sqlalchemy.exc import DBAPIError

from load import load_dim_material, load_quarantine_records, replace_material_lines
from record_serialization import decode_record


def _insert_legacy_quarantine_row(connection):
    connection.exec_driver_sql(
        """
        INSERT INTO quarantine_records
            (pipeline_run_id, source_system, task_id, source_row, errors)
        VALUES ('legacy-run', 'crm_tasks', '7', '{"legacy": true}'::jsonb, ARRAY['old'])
        """
    )
    connection.commit()


def test_postgres16_quarantine_identity_and_jsonb_roundtrip(postgres16_schema):
    connection, config = postgres16_schema
    _insert_legacy_quarantine_row(connection)

    command.upgrade(config, "head")
    connection.commit()
    assert connection.exec_driver_sql(
        "SELECT source_row_number FROM quarantine_records WHERE pipeline_run_id='legacy-run'"
    ).scalar_one() is None

    with pytest.raises(DBAPIError), connection.begin_nested():
        connection.exec_driver_sql(
            """
            INSERT INTO quarantine_records
                (pipeline_run_id, source_system, task_id, source_row, source_row_number, errors)
            VALUES ('new-run', 'crm_tasks', '1', '{}'::jsonb, NULL, ARRAY['bad'])
            """
        )

    entry = {
        "record": {
            "numeric": Decimal("NaN"),
            "ordinary_string": "NaN",
            "source_marker_like_object": {"kind": "decimal", "value": "Infinity"},
        },
        "errors": ["non-finite numeric"],
        "source_row_number": 1,
    }
    cursor = connection.connection.driver_connection.cursor()
    load_quarantine_records(cursor, "new-run", [entry], [])
    load_quarantine_records(cursor, "new-run", [entry], [])
    load_quarantine_records(
        cursor,
        "new-run",
        [{
            "record": {"same_data": True},
            "errors": ["different source position"],
            "source_row_number": 2,
        }],
        [],
    )
    connection.commit()

    rows = connection.exec_driver_sql(
        """
        SELECT source_row_number, source_row
        FROM quarantine_records
        WHERE pipeline_run_id = 'new-run'
        ORDER BY source_row_number
        """
    ).all()
    assert [row[0] for row in rows] == [1, 2]
    restored = decode_record(rows[0][1])
    assert restored["numeric"].is_qnan()
    assert restored["ordinary_string"] == "NaN"
    assert restored["source_marker_like_object"] == {
        "kind": "decimal",
        "value": "Infinity",
    }

    command.downgrade(config, "a7d9e1c2f4b6")
    connection.commit()
    connection.exec_driver_sql(
        """
        INSERT INTO quarantine_records
            (pipeline_run_id, source_system, task_id, source_row, source_row_number, errors)
        VALUES ('after-downgrade', 'crm_tasks', '8', '{}'::jsonb, NULL, ARRAY['legacy allowed'])
        """
    )
    connection.commit()
    assert connection.exec_driver_sql(
        "SELECT COUNT(*) FROM quarantine_records WHERE source_row_number IS NULL"
    ).scalar_one() == 2


def test_postgres_numeric_values_are_rejected_before_insert(postgres16_schema):
    connection, config = postgres16_schema
    command.upgrade(config, "head")
    connection.commit()
    cursor = connection.connection.driver_connection.cursor()

    with pytest.raises(ValueError, match="two effective decimal places"):
        load_dim_material(
            cursor,
            [{"material_name": "bad-scale", "unit_cost": Decimal("1.234")}],
        )
    assert connection.exec_driver_sql(
        "SELECT COUNT(*) FROM dim_material WHERE material_name='bad-scale'"
    ).scalar_one() == 0

    with pytest.raises(ValueError, match="NUMERIC\\(10,2\\) range"):
        load_dim_material(
            cursor,
            [{"material_name": "overflow", "unit_cost": Decimal(100000000)}],
        )
    assert connection.exec_driver_sql(
        "SELECT COUNT(*) FROM dim_material WHERE material_name='overflow'"
    ).scalar_one() == 0

    load_dim_material(
        cursor,
        [{"material_name": "exact-boundary", "unit_cost": Decimal("99999999.99")}],
    )
    connection.commit()
    assert connection.exec_driver_sql(
        "SELECT unit_cost FROM dim_material WHERE material_name='exact-boundary'"
    ).scalar_one() == Decimal("99999999.99")

    connection.exec_driver_sql(
        "INSERT INTO dim_technician (full_name, region, hire_date) "
        "VALUES ('Tech', 'North', DATE '2020-01-01')"
    )
    connection.exec_driver_sql(
        "INSERT INTO dim_date (full_date, year, month, day, weekday) "
        "VALUES (DATE '2026-01-01', 2026, 1, 1, 'Thursday')"
    )
    connection.exec_driver_sql(
        """
        INSERT INTO fact_work_orders
            (task_id, technician_id, date_id, task_type, duration_minutes, status)
        SELECT 1, technician_id, date_id, 'repair', 60, 'completed'
        FROM dim_technician CROSS JOIN dim_date
        """
    )
    connection.exec_driver_sql(
        """
        INSERT INTO fact_work_order_materials (task_id, material_id, quantity, line_cost)
        SELECT 1, material_id, 2.00, 20.00
        FROM dim_material WHERE material_name='exact-boundary'
        """
    )
    connection.commit()

    with pytest.raises(ValueError, match="two effective decimal places"):
        replace_material_lines(
            cursor,
            [{
                "task_id": 1,
                "material_name": "exact-boundary",
                "quantity": Decimal("1.234"),
                "line_cost": Decimal("2.00"),
            }],
            {"exact-boundary": 1},
            {1},
        )
    with pytest.raises(ValueError, match="two effective decimal places"):
        replace_material_lines(
            cursor,
            [{
                "task_id": 1,
                "material_name": "exact-boundary",
                "quantity": Decimal("1.00"),
                "line_cost": Decimal("2.345"),
            }],
            {"exact-boundary": 1},
            {1},
        )
    assert connection.exec_driver_sql(
        "SELECT quantity, line_cost FROM fact_work_order_materials WHERE task_id=1"
    ).one() == (Decimal("2.00"), Decimal("20.00"))

    replace_material_lines(
        cursor,
        [{
            "task_id": 1,
            "material_name": "exact-boundary",
            "quantity": Decimal("99999999.99"),
            "line_cost": Decimal("99999999.99"),
        }],
        {"exact-boundary": 1},
        {1},
    )
    connection.commit()
    assert connection.exec_driver_sql(
        "SELECT quantity, line_cost FROM fact_work_order_materials WHERE task_id=1"
    ).one() == (Decimal("99999999.99"), Decimal("99999999.99"))


def test_quarantine_migration_precondition_failure_preserves_rows_and_revision(
    postgres16_schema,
):
    connection, config = postgres16_schema
    command.upgrade(config, "a7d9e1c2f4b6")
    connection.commit()
    connection.exec_driver_sql(
        """
        INSERT INTO quarantine_records
            (pipeline_run_id, source_system, task_id, source_row, source_row_number, errors)
        VALUES ('preserve-run', 'crm_tasks', '4', '{"keep": true}'::jsonb, NULL, ARRAY['legacy'])
        """
    )
    connection.exec_driver_sql("DROP INDEX uq_quarantine_run_source_position")
    connection.commit()

    with pytest.raises(RuntimeError, match="expected quarantine_records.source_row_number"):
        command.upgrade(config, "head")
    connection.rollback()

    assert connection.exec_driver_sql(
        "SELECT version_num FROM alembic_version"
    ).scalar_one() == "a7d9e1c2f4b6"
    assert connection.exec_driver_sql(
        "SELECT source_row_number, source_row FROM quarantine_records "
        "WHERE pipeline_run_id='preserve-run'"
    ).one() == (None, {"keep": True})
