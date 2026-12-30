"""Parquet read/write helpers for Airflow DAG task handoffs.

The DAG passes paths through XCom, not row payloads — Parquet keeps types
and stays smaller than JSON at higher volumes.
"""

import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from record_serialization import decode_record, encode_record


def _empty_quarantine_table() -> pa.Table:
    return pa.table(
        {
            "record_json": pa.array([], type=pa.string()),
            "errors": pa.array([], type=pa.list_(pa.string())),
            "source_row_number": pa.array([], type=pa.int64()),
        }
    )


def write_rows(path: Path, rows: list[dict]) -> str:
    """Write reversible typed row payloads to Parquet."""
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "record_json": pa.array(
                [encode_record(row) for row in rows],
                type=pa.string(),
            )
        }
    )
    temp_path = path.with_name(f".{path.name}.tmp")
    pq.write_table(table, temp_path)
    pq.read_table(temp_path)
    os.replace(temp_path, path)
    return str(path)


def _require_staging_file(path_str: str) -> Path:
    """Return the staging path or raise if a DAG handoff file is missing."""
    path = Path(path_str)
    if not path.exists():
        raise FileNotFoundError(f"Staging file not found: {path}")
    return path


def read_rows(path_str: str) -> list[dict]:
    """Read rows written by write_rows(), including their Decimal types."""
    table = pq.read_table(_require_staging_file(path_str))
    if "record_json" not in table.column_names:
        return table.to_pylist()
    return [decode_record(value) for value in table.column("record_json").to_pylist()]


def write_quarantine_entries(path: Path, entries: list[dict]) -> str:
    """Persist {"record": ..., "errors": [...]} payloads for load_task."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if entries:
        rows = [
            {
                "record_json": encode_record(entry["record"]),
                "errors": list(entry.get("errors") or []),
                "source_row_number": entry.get("source_row_number"),
            }
            for entry in entries
        ]
        table = pa.Table.from_pylist(rows)
    else:
        table = _empty_quarantine_table()
    temp_path = path.with_name(f".{path.name}.tmp")
    pq.write_table(table, temp_path)
    pq.read_table(temp_path)
    os.replace(temp_path, path)
    return str(path)


def read_quarantine_entries(path_str: str) -> list[dict]:
    """Rebuild quarantine entry dicts from write_quarantine_entries()."""
    rows = pq.read_table(_require_staging_file(path_str)).to_pylist()
    entries = []
    for row in rows:
        entry = {
            "record": decode_record(row["record_json"]),
            "errors": list(row.get("errors") or []),
        }
        if row.get("source_row_number") is not None:
            entry["source_row_number"] = row["source_row_number"]
        entries.append(entry)
    return entries
