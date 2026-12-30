from decimal import Decimal
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from load import load_quarantine_records
from pipeline import split_extracted
from record_serialization import decode_record
from staging import (
    read_quarantine_entries,
    read_rows,
    write_quarantine_entries,
    write_rows,
)


def test_write_read_rows_roundtrip(tmp_path):
    rows = [
        {"task_id": "1", "duration_minutes": "60", "quantity": 2.5},
        {"task_id": "2", "duration_minutes": "30", "quantity": 1.0},
    ]
    path = tmp_path / "tasks.parquet"

    write_rows(path, rows)
    assert pq.read_table(path).num_rows == 2
    assert read_rows(str(path)) == rows


def test_write_read_rows_empty_list(tmp_path):
    path = tmp_path / "empty.parquet"
    write_rows(path, [])
    assert pq.read_table(path).schema.field("record_json").type == pa.string()
    assert read_rows(str(path)) == []


def test_read_rows_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError, match="Staging file not found"):
        read_rows(str(tmp_path / "missing.parquet"))


def test_read_quarantine_entries_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError, match="Staging file not found"):
        read_quarantine_entries(str(tmp_path / "missing.parquet"))


def test_quarantine_entries_roundtrip(tmp_path):
    entries = [
        {
            "record": {"task_id": "9", "status": "open"},
            "errors": ["Invalid duration for task 9: 0", "Duplicate task ID found: 9"],
        }
    ]
    path = tmp_path / "quarantine_tasks.parquet"

    write_quarantine_entries(path, entries)
    assert read_quarantine_entries(str(path)) == entries


def test_quarantine_entries_empty_writes_readable_schema(tmp_path):
    path = tmp_path / "quarantine_empty.parquet"
    write_quarantine_entries(path, [])

    table = pq.read_table(path)
    assert table.num_rows == 0
    assert "record_json" in table.column_names
    assert table.schema.field("source_row_number").type == pa.int64()
    assert read_quarantine_entries(str(path)) == []


def test_quarantine_record_json_roundtrips_decimal_special_values_and_strings(tmp_path):
    entries = [{
        "record": {
            "task_id": "1",
            "note": "ok",
            "numeric_nan": Decimal("NaN"),
            "positive_infinity": Decimal("Infinity"),
            "negative_infinity": Decimal("-Infinity"),
            "ordinary_string": "NaN",
            "marker_collision": {"kind": "decimal", "value": "NaN"},
        },
        "errors": ["bad"],
        "source_row_number": 4,
    }]
    path = tmp_path / "q.parquet"

    write_quarantine_entries(path, entries)
    result = read_quarantine_entries(str(path))
    record = result[0]["record"]
    assert record["numeric_nan"].is_qnan()
    assert record["positive_infinity"] == Decimal("Infinity")
    assert record["negative_infinity"] == Decimal("-Infinity")
    assert record["ordinary_string"] == "NaN"
    assert record["marker_collision"] == {"kind": "decimal", "value": "NaN"}
    assert result[0]["source_row_number"] == 4


def test_extracted_rows_roundtrip_nonfinite_decimal_before_validation(tmp_path):
    rows = [
        {"quantity": Decimal("NaN"), "note": "NaN"},
        {"quantity": Decimal("Infinity"), "note": "Infinity"},
        {"quantity": Decimal("-Infinity"), "note": "-Infinity"},
    ]
    path = tmp_path / "raw_materials.parquet"

    write_rows(path, rows)

    restored = read_rows(str(path))
    assert restored[0]["quantity"].is_qnan()
    assert restored[1]["quantity"] == Decimal("Infinity")
    assert restored[2]["quantity"] == Decimal("-Infinity")
    assert [row["note"] for row in restored] == ["NaN", "Infinity", "-Infinity"]


def test_quarantine_reader_accepts_legacy_parquet_record_json(tmp_path):
    path = tmp_path / "legacy_quarantine.parquet"
    table = pa.Table.from_pylist(
        [{
            "record_json": '{"task_id":"1","note":"NaN"}',
            "errors": ["legacy"],
        }]
    )
    pq.write_table(table, path)

    assert read_quarantine_entries(str(path)) == [{
        "record": {"task_id": "1", "note": "NaN"},
        "errors": ["legacy"],
    }]


def test_nonfinite_json_values_quarantine_individually_through_parquet_to_jsonb(
    tmp_path,
):
    tasks = [{
        "task_id": "1",
        "technician_name": "Jan Kowalski",
        "duration_minutes": "60",
        "task_date": "2026-08-17",
        "task_type": "repair",
        "status": "completed",
    }]
    tech_logs = [{
        "technician_name": "Jan Kowalski",
        "region": "Gdansk",
        "hire_date": "2020-01-01",
    }]
    materials = [
        {"task_id": 1, "material_name": "nan", "quantity": Decimal("NaN"), "unit_cost": 1},
        {"task_id": 1, "material_name": "inf", "quantity": Decimal("Infinity"), "unit_cost": 1},
        {"task_id": 1, "material_name": "negative-inf", "quantity": Decimal("-Infinity"), "unit_cost": 1},
        {"task_id": 1, "material_name": "valid", "quantity": Decimal("1.00"), "unit_cost": 1},
    ]

    clean_tasks, clean_materials, _q_tasks, _q_materials, _clean_hr, _q_hr = split_extracted(
        tasks, materials, tech_logs
    )
    assert clean_tasks == tasks
    assert [row["material_name"] for row in clean_materials] == ["valid"]

    invalid = [
        {
            "record": row,
            "errors": ["non-finite quantity"],
            "source_row_number": index + 1,
        }
        for index, row in enumerate(materials[:3])
    ]
    parquet_path = tmp_path / "nonfinite_quarantine.parquet"
    write_quarantine_entries(parquet_path, invalid)
    restored_entries = read_quarantine_entries(str(parquet_path))

    mock_cursor = MagicMock()
    load_quarantine_records(mock_cursor, "run-1", [], restored_entries)
    restored = [
        decode_record(call.args[1][3].adapted)
        for call in mock_cursor.execute.call_args_list
    ]
    assert [row["quantity"].is_finite() for row in restored] == [False, False, False]
    assert [
        row["material_name"] for row in restored
    ] == [row["material_name"] for row in materials[:3]]
