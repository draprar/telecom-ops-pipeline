import json
import shutil
from decimal import Decimal
from types import SimpleNamespace

import pytest

import extract
from extract import (
    capture_source_snapshot,
    load_crm_tasks,
    load_crm_tasks_from_directory,
    load_erp_materials,
    load_erp_materials_from_directory,
    load_technician_logs,
    load_technician_logs_from_directory,
    require_source_snapshot,
)
from run_identity import run_path_component


def test_load_crm_tasks_reads_csv(tmp_path, monkeypatch):
    (tmp_path / "crm_tasks.csv").write_text(
        "task_id,technician_name\n1,Jan Kowalski\n",
        encoding="utf-8",
    )
    monkeypatch.setattr("extract.RAW_DIR", tmp_path)

    rows = load_crm_tasks()

    assert rows == [{"task_id": "1", "technician_name": "Jan Kowalski"}]


def test_load_erp_materials_reads_json(tmp_path, monkeypatch):
    (tmp_path / "erp_materials.json").write_text(
        json.dumps([{"task_id": 1, "material_name": "cable", "quantity": 2}]),
        encoding="utf-8",
    )
    monkeypatch.setattr("extract.RAW_DIR", tmp_path)

    rows = load_erp_materials()

    assert rows == [{"task_id": 1, "material_name": "cable", "quantity": 2}]


def test_load_technician_logs_reads_csv(tmp_path, monkeypatch):
    (tmp_path / "technician_logs.csv").write_text(
        "technician_name,region,hire_date\nJan Kowalski,Gdansk,2020-01-01\n",
        encoding="utf-8",
    )
    monkeypatch.setattr("extract.RAW_DIR", tmp_path)

    rows = load_technician_logs()

    assert rows == [
        {"technician_name": "Jan Kowalski", "region": "Gdansk", "hire_date": "2020-01-01"}
    ]


def test_load_erp_materials_preserves_decimal_and_nonfinite_markers(tmp_path, monkeypatch):
    (tmp_path / "erp_materials.json").write_text(
        '[{"quantity": 0.1, "unit_cost": 2.25}, {"quantity": NaN, "unit_cost": Infinity}]',
        encoding="utf-8",
    )
    monkeypatch.setattr("extract.RAW_DIR", tmp_path)

    rows = load_erp_materials()

    assert rows[0]["quantity"] == Decimal("0.1")
    assert rows[1]["quantity"].is_qnan()
    assert rows[1]["unit_cost"].is_infinite()


def test_source_snapshot_is_reused_without_reading_changed_source(tmp_path):
    raw_dir = tmp_path / "raw"
    snapshot_root = tmp_path / "snapshots"
    raw_dir.mkdir()
    (raw_dir / "crm_tasks.csv").write_text(
        "task_id,technician_name\n1,Jan Kowalski\n",
        encoding="utf-8",
    )
    (raw_dir / "erp_materials.json").write_text("[]", encoding="utf-8")
    (raw_dir / "technician_logs.csv").write_text(
        "technician_name,region,hire_date\nJan Kowalski,Gdansk,2020-01-01\n",
        encoding="utf-8",
    )

    snapshot_dir = capture_source_snapshot("run-1", raw_dir, snapshot_root)
    (raw_dir / "crm_tasks.csv").write_text(
        "task_id,technician_name\n2,Anna Nowak\n",
        encoding="utf-8",
    )

    assert require_source_snapshot("run-1", snapshot_root) == snapshot_dir
    assert "Jan Kowalski" in (snapshot_dir / "crm_tasks.csv").read_text(encoding="utf-8")


def _write_source_set(raw_dir):
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "crm_tasks.csv").write_bytes(b"task_id\n1\n")
    (raw_dir / "erp_materials.json").write_bytes(b"[]")
    (raw_dir / "technician_logs.csv").write_bytes(b"technician_name\nJan\n")


def test_snapshot_path_is_windows_safe_and_manifest_keeps_logical_run_id(tmp_path):
    run_id = "manual__2026-09-05T12:00:00+00:00"
    component = run_path_component(run_id)
    assert len(component) <= 120
    assert not any(char in component for char in '<>:"/\\|?*')

    raw_dir = tmp_path / "raw"
    _write_source_set(raw_dir)
    snapshot_root = tmp_path / "snapshots"
    snapshot = capture_source_snapshot(run_id, raw_dir, snapshot_root)
    manifest = json.loads((snapshot / "snapshot_manifest.json").read_text())

    assert snapshot.name == component
    assert manifest["logical_run_id"] == run_id
    assert manifest["sources"]["crm_tasks"]["sha256"] == extract._bytes_hash(
        (snapshot / "crm_tasks.csv").read_bytes()
    )


def test_snapshot_loaders_assign_stable_one_based_source_positions(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "crm_tasks.csv").write_text(
        "task_id,technician_name\n1,Same\n2,Same\n", encoding="utf-8"
    )
    (raw_dir / "erp_materials.json").write_text(
        '[{"material_name":"cable"},{"material_name":"cable"}]',
        encoding="utf-8",
    )
    (raw_dir / "technician_logs.csv").write_text(
        "technician_name,region,hire_date\nSame,North,2020-01-01\nSame,South,2020-01-02\n",
        encoding="utf-8",
    )
    snapshot = capture_source_snapshot("positions-run", raw_dir, tmp_path / "snapshots")

    assert [position for position, _row in load_crm_tasks_from_directory(snapshot)] == [1, 2]
    assert [position for position, _row in load_erp_materials_from_directory(snapshot)] == [1, 2]
    assert [position for position, _row in load_technician_logs_from_directory(snapshot)] == [1, 2]


def test_failed_capture_reservation_never_rereads_later_live_sources(tmp_path):
    raw_dir = tmp_path / "raw"
    _write_source_set(raw_dir)
    (raw_dir / "technician_logs.csv").unlink()
    snapshot_root = tmp_path / "snapshots"

    with pytest.raises(FileNotFoundError):
        capture_source_snapshot("failed-run", raw_dir, snapshot_root)

    (raw_dir / "technician_logs.csv").write_bytes(b"technician_name\nChanged\n")
    with pytest.raises(RuntimeError, match="live sources will not be reread"):
        capture_source_snapshot("failed-run", raw_dir, snapshot_root)
    assert not (snapshot_root / run_path_component("failed-run")).exists()


def test_source_change_during_capture_marks_run_failed(tmp_path, monkeypatch):
    raw_dir = tmp_path / "raw"
    _write_source_set(raw_dir)
    snapshot_root = tmp_path / "snapshots"
    actual_fstat = extract.os.fstat
    calls = 0

    def report_changed_file(file_descriptor):
        nonlocal calls
        calls += 1
        stat = actual_fstat(file_descriptor)
        if calls == 1:
            return SimpleNamespace(
                st_dev=stat.st_dev,
                st_size=stat.st_size,
                st_mtime_ns=stat.st_mtime_ns,
                st_ino=stat.st_ino,
            )
        return SimpleNamespace(
            st_dev=stat.st_dev,
            st_size=stat.st_size,
            st_mtime_ns=stat.st_mtime_ns + 1,
            st_ino=stat.st_ino,
        )

    monkeypatch.setattr(extract.os, "fstat", report_changed_file)
    with pytest.raises(RuntimeError, match="Source changed while snapshotting"):
        capture_source_snapshot("mutating-run", raw_dir, snapshot_root)

    with pytest.raises(RuntimeError, match="will not be reread"):
        capture_source_snapshot("mutating-run", raw_dir, snapshot_root)


def test_snapshot_publish_failure_leaves_no_visible_complete_snapshot(tmp_path, monkeypatch):
    raw_dir = tmp_path / "raw"
    _write_source_set(raw_dir)
    snapshot_root = tmp_path / "snapshots"

    def fail_rename(*_args):
        raise OSError("simulated publish failure")

    monkeypatch.setattr(extract.os, "rename", fail_rename)

    with pytest.raises(OSError, match="simulated publish failure"):
        capture_source_snapshot("publish-failure", raw_dir, snapshot_root)

    assert not (snapshot_root / run_path_component("publish-failure")).exists()
    with pytest.raises(RuntimeError, match="will not be reread"):
        capture_source_snapshot("publish-failure", raw_dir, snapshot_root)


def test_registry_failure_after_snapshot_publish_reuses_published_snapshot(
    tmp_path, monkeypatch
):
    raw_dir = tmp_path / "raw"
    _write_source_set(raw_dir)
    snapshot_root = tmp_path / "snapshots"
    original_publish = extract._publish_state

    def fail_complete(registry_path, run_id, state, **details):
        if state == "COMPLETE":
            raise OSError("registry unavailable")
        return original_publish(registry_path, run_id, state, **details)

    monkeypatch.setattr(extract, "_publish_state", fail_complete)
    with pytest.raises(OSError, match="registry unavailable"):
        capture_source_snapshot("registry-run", raw_dir, snapshot_root)

    first_snapshot = snapshot_root / run_path_component("registry-run")
    assert first_snapshot.is_dir()
    (raw_dir / "crm_tasks.csv").write_bytes(b"task_id\n999\n")

    monkeypatch.setattr(extract, "_publish_state", original_publish)
    assert capture_source_snapshot("registry-run", raw_dir, snapshot_root) == first_snapshot
    assert (first_snapshot / "crm_tasks.csv").read_bytes() == b"task_id\n1\n"


def test_require_snapshot_detects_corrupt_marker_or_snapshot(tmp_path):
    raw_dir = tmp_path / "raw"
    _write_source_set(raw_dir)
    snapshot_root = tmp_path / "snapshots"
    snapshot = capture_source_snapshot("corrupt-run", raw_dir, snapshot_root)

    (snapshot / "crm_tasks.csv").write_bytes(b"task_id\n2\n")
    with pytest.raises(RuntimeError, match="corrupt"):
        require_source_snapshot("corrupt-run", snapshot_root)


def test_missing_historical_snapshot_is_actionable_and_does_not_recapture(tmp_path):
    raw_dir = tmp_path / "raw"
    _write_source_set(raw_dir)
    snapshot_root = tmp_path / "snapshots"
    snapshot = capture_source_snapshot("missing-run", raw_dir, snapshot_root)
    shutil.rmtree(snapshot)

    with pytest.raises(RuntimeError, match="restore the immutable snapshot"):
        capture_source_snapshot("missing-run", raw_dir, snapshot_root)


def test_snapshot_without_reservation_never_triggers_live_source_capture(tmp_path):
    raw_dir = tmp_path / "raw"
    _write_source_set(raw_dir)
    snapshot_root = tmp_path / "snapshots"
    snapshot = capture_source_snapshot("orphaned-registry", raw_dir, snapshot_root)
    registry = extract._registry_path("orphaned-registry", snapshot_root)
    registry.unlink()
    (raw_dir / "crm_tasks.csv").write_bytes(b"task_id\n999\n")

    with pytest.raises(RuntimeError, match="artifacts exist without"):
        capture_source_snapshot("orphaned-registry", raw_dir, snapshot_root)
    assert (snapshot / "crm_tasks.csv").read_bytes() == b"task_id\n1\n"


def test_legacy_snapshot_for_same_run_id_blocks_new_live_capture(tmp_path):
    run_id = "airflow__run:old"
    raw_dir = tmp_path / "raw"
    _write_source_set(raw_dir)
    snapshot_root = tmp_path / "snapshots"
    legacy_snapshot = snapshot_root / "old-run-folder"
    legacy_snapshot.mkdir(parents=True)
    (legacy_snapshot / "snapshot_manifest.json").write_text(
        json.dumps({"source_snapshot_id": run_id}), encoding="utf-8"
    )

    with pytest.raises(RuntimeError, match="Legacy source snapshot artifacts"):
        capture_source_snapshot(run_id, raw_dir, snapshot_root)
    assert not (snapshot_root / run_path_component(run_id)).exists()
