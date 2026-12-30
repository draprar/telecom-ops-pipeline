import csv
import importlib.util
import json
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")
_DAG_PATH = Path(__file__).resolve().parents[2] / "dags" / "etl_pipeline_dag.py"
_DAG_SPEC = importlib.util.spec_from_file_location(
    "telecom_ops_etl_pipeline_dag", _DAG_PATH
)
dag_module = importlib.util.module_from_spec(_DAG_SPEC)
_DAG_SPEC.loader.exec_module(dag_module)
import extract
from run_identity import run_path_component
from staging import read_rows


class _TaskInstance:
    run_id = "manual__2026-09-05T12:00:00+00:00"

    def __init__(self):
        self.values = {}

    def xcom_push(self, key, value):
        self.values[key] = value


def _write_sources(raw_dir, task_id):
    raw_dir.mkdir(parents=True, exist_ok=True)
    with (raw_dir / "crm_tasks.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["task_id"])
        writer.writeheader()
        writer.writerow({"task_id": task_id})
    (raw_dir / "erp_materials.json").write_text("[]", encoding="utf-8")
    (raw_dir / "technician_logs.csv").write_text(
        "technician_name,region,hire_date\n", encoding="utf-8"
    )


def test_airflow_manual_clear_reuses_snapshot_after_staging_cleanup(tmp_path, monkeypatch):
    raw_dir = tmp_path / "raw"
    snapshots = tmp_path / "snapshots"
    monkeypatch.setattr(dag_module, "STAGING_ROOT", tmp_path / "staging")
    monkeypatch.setattr(
        dag_module,
        "capture_source_snapshot",
        lambda run_id: extract.capture_source_snapshot(run_id, raw_dir, snapshots),
    )
    monkeypatch.setattr(
        dag_module,
        "require_source_snapshot",
        lambda run_id: extract.require_source_snapshot(run_id, snapshots),
    )
    _write_sources(raw_dir, "1")
    ti = _TaskInstance()

    dag_module.extract_task(ti)
    first_tasks_path = ti.values["tasks_path"]
    assert read_rows(first_tasks_path) == [{"task_id": "1"}]
    snapshot = snapshots / run_path_component(ti.run_id)
    assert snapshot.is_dir()

    dag_module.cleanup_task(ti)
    assert snapshot.is_dir()
    _write_sources(raw_dir, "2")

    dag_module.extract_task(ti)
    assert read_rows(ti.values["tasks_path"]) == [{"task_id": "1"}]
    assert json.loads((snapshot / "snapshot_manifest.json").read_text())["logical_run_id"] == ti.run_id
