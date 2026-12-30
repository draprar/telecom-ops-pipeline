from decimal import Decimal

import pytest

from transform import (
    build_dim_date,
    build_dim_material,
    build_dim_technician,
    build_fact_rows,
    build_material_lines,
)


def test_build_dim_technician_maps_fields():
    tech_logs = [{"technician_name": "Jan Kowalski", "region": "Gdansk", "hire_date": "2020-01-01"}]
    result = build_dim_technician(tech_logs)
    assert result == [{"full_name": "Jan Kowalski", "region": "Gdansk", "hire_date": "2020-01-01"}]


def test_build_dim_material_deduplicates():
    materials = [
        {"task_id": 1, "material_name": "cable", "quantity": 2, "unit_cost": 10},
        {"task_id": 2, "material_name": "cable", "quantity": 5, "unit_cost": 10},
    ]
    result = build_dim_material(materials)
    assert len(result) == 1
    assert result[0]["material_name"] == "cable"


def test_build_dim_date_parses_weekday():
    tasks = [{"task_date": "2026-08-17"}]  # Monday
    result = build_dim_date(tasks)
    assert result[0]["year"] == 2026
    assert result[0]["month"] == 8
    assert result[0]["weekday"] == "Monday"


def test_build_fact_rows_does_not_embed_materials():
    tasks = [
        {
            "task_id": "1",
            "technician_name": "Jan Kowalski",
            "task_type": "repair",
            "task_date": "2026-08-17",
            "duration_minutes": "60",
            "status": "completed",
        }
    ]
    result = build_fact_rows(tasks)
    assert result == [
        {
            "task_id": 1,
            "technician_name": "Jan Kowalski",
            "task_date": "2026-08-17",
            "task_type": "repair",
            "duration_minutes": 60,
            "status": "completed",
        }
    ]


def test_build_fact_rows_canonicalizes_leading_zero_and_whitespace():
    tasks = [
        {
            "task_id": " 00123 ",
            "technician_name": "Jan Kowalski",
            "task_type": "repair",
            "task_date": "2026-08-17",
            "duration_minutes": "60",
            "status": "completed",
        }
    ]

    assert build_fact_rows(tasks)[0]["task_id"] == 123


def test_build_material_lines_keeps_one_row_per_material():
    materials = [
        {"task_id": "1", "material_name": "cable", "quantity": 2, "unit_cost": 10},
        {"task_id": "1", "material_name": "connector", "quantity": 1, "unit_cost": 5},
    ]
    result = build_material_lines(materials)
    by_name = {row["material_name"]: row for row in result}
    assert by_name["cable"] == {
        "task_id": 1,
        "material_name": "cable",
        "quantity": 2.0,
        "line_cost": 20.0,
    }
    assert by_name["connector"]["line_cost"] == 5.0


def test_build_material_lines_sums_duplicate_source_rows():
    materials = [
        {"task_id": "1", "material_name": "cable", "quantity": 2, "unit_cost": 10},
        {"task_id": "1", "material_name": "cable", "quantity": 3, "unit_cost": 10},
    ]
    result = build_material_lines(materials)
    assert result == [
        {"task_id": 1, "material_name": "cable", "quantity": 5.0, "line_cost": 50.0}
    ]


def test_build_material_lines_uses_decimal_exact_values():
    materials = [
        {"task_id": "123", "material_name": "cable", "quantity": "0.1", "unit_cost": "0.1"},
        {"task_id": "123", "material_name": "cable", "quantity": "0.2", "unit_cost": "0.1"},
    ]

    result = build_material_lines(materials)

    assert result[0]["quantity"] == Decimal("0.3")
    assert result[0]["line_cost"] == Decimal("0.03")


def test_build_material_lines_empty():
    assert build_material_lines([]) == []


def test_build_material_lines_applies_half_up_only_to_final_line_cost():
    rows = [{"task_id": 1, "material_name": "cable", "quantity": "0.01", "unit_cost": "0.50"}]
    assert build_material_lines(rows)[0]["line_cost"] == Decimal("0.01")


@pytest.mark.parametrize(
    "field,value",
    [("quantity", "1.234"), ("unit_cost", "1.234")],
)
def test_build_material_lines_rejects_over_scale_without_rounding(field, value):
    row = {"task_id": 1, "material_name": "cable", "quantity": "1", "unit_cost": "1"}
    row[field] = value
    with pytest.raises(ValueError, match="two effective decimal places"):
        build_material_lines([row])


def test_build_material_lines_rejects_aggregate_quantity_over_numeric_limit():
    rows = [
        {"task_id": 1, "material_name": "cable", "quantity": "99999999.99", "unit_cost": "0"},
        {"task_id": 1, "material_name": "cable", "quantity": "0.01", "unit_cost": "0"},
    ]
    with pytest.raises(ValueError, match="NUMERIC\\(10,2\\) range"):
        build_material_lines(rows)


def test_build_material_lines_rejects_line_cost_over_numeric_limit_after_rounding():
    rows = [
        {"task_id": 1, "material_name": "cable", "quantity": "1", "unit_cost": "99999999.99"},
        {"task_id": 1, "material_name": "cable", "quantity": "0.01", "unit_cost": "0.50"},
    ]
    with pytest.raises(ValueError, match="line_cost"):
        build_material_lines(rows)


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity"])
def test_build_material_lines_rejects_nonfinite_decimal(value):
    with pytest.raises(ValueError, match="finite"):
        build_material_lines(
            [{"task_id": 1, "material_name": "cable", "quantity": value, "unit_cost": "1"}]
        )
