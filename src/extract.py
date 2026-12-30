import csv
import hashlib
import json
import os
import shutil
import tempfile
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from run_identity import run_path_component

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
SNAPSHOT_ROOT = Path(__file__).resolve().parent.parent / "data" / "snapshots"
SNAPSHOT_REGISTRY_ROOT = Path(__file__).resolve().parent.parent / "data" / "snapshot_registry"


SOURCE_CRM = "crm_tasks"
SOURCE_ERP = "erp_materials"
SOURCE_HR = "technician_logs"


def new_pipeline_run_id():
    return str(uuid4())


def _source_file_hash(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _bytes_hash(source_bytes):
    return hashlib.sha256(source_bytes).hexdigest()


def _write_durable(path, contents):
    with path.open("wb") as handle:
        handle.write(contents)
        handle.flush()
        os.fsync(handle.fileno())


def _sync_directory(path):
    if os.name == "nt":
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _registry_path(logical_run_id, snapshot_root):
    registry_root = (
        SNAPSHOT_REGISTRY_ROOT
        if snapshot_root == SNAPSHOT_ROOT
        else snapshot_root.parent / "snapshot_registry"
    )
    return registry_root / f"{run_path_component(logical_run_id)}.json"


def _legacy_snapshot_artifacts_present(logical_run_id, snapshot_root, registry_root):
    for candidate in snapshot_root.iterdir():
        if not candidate.is_dir():
            continue
        if candidate.name == str(logical_run_id):
            return True
        manifest_path = candidate / "snapshot_manifest.json"
        if manifest_path.is_file():
            try:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if (
                isinstance(manifest, dict)
                and manifest.get("source_snapshot_id") == str(logical_run_id)
            ):
                return True
    if registry_root.exists():
        for candidate in registry_root.glob("*.json"):
            try:
                record = json.loads(candidate.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if (
                isinstance(record, dict)
                and record.get("logical_run_id") == str(logical_run_id)
            ):
                return True
    return False


def _write_registry(registry_path, record):
    registry_path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{registry_path.name}.", suffix=".tmp", dir=registry_path.parent
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(record, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, registry_path)
        _sync_directory(registry_path.parent)
    finally:
        if os.path.exists(temp_name):
            os.unlink(temp_name)


def _read_registry(registry_path):
    try:
        record = json.loads(registry_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Snapshot reservation is unreadable: {registry_path}") from exc
    if not isinstance(record, dict) or record.get("state") not in {
        "PREPARING",
        "COMPLETE",
        "FAILED",
    }:
        raise RuntimeError(f"Snapshot reservation has an invalid state: {registry_path}")
    return record


def _publish_state(registry_path, logical_run_id, state, **details):
    record = {
        "logical_run_id": str(logical_run_id),
        "state": state,
        **details,
    }
    _write_registry(registry_path, record)


def capture_source_snapshot(logical_run_id, raw_dir=RAW_DIR, snapshot_root=SNAPSHOT_ROOT):
    """Reserve, capture once, and atomically publish an immutable source snapshot."""
    snapshot_root.mkdir(parents=True, exist_ok=True)
    snapshot_dir = snapshot_root / run_path_component(logical_run_id)
    registry_path = _registry_path(logical_run_id, snapshot_root)
    registry_path.parent.mkdir(parents=True, exist_ok=True)

    if not registry_path.exists() and _legacy_snapshot_artifacts_present(
        logical_run_id, snapshot_root, registry_path.parent
    ):
        raise RuntimeError(
            f"Legacy source snapshot artifacts exist for logical run "
            f"{logical_run_id}; migrate or restore that snapshot before retrying"
        )

    if not registry_path.exists() and (
        snapshot_dir.exists()
        or next(snapshot_root.glob(f".{snapshot_dir.name}.*"), None) is not None
    ):
        raise RuntimeError(
            f"Snapshot artifacts exist without a readable run reservation for "
            f"logical run {logical_run_id}; restore the reservation or snapshot "
            "from the same backup before retrying"
        )

    if registry_path.exists():
        reservation = _read_registry(registry_path)
        if reservation["logical_run_id"] != str(logical_run_id):
            raise RuntimeError(f"Snapshot identity collision at {registry_path}")
        if snapshot_dir.exists():
            verified_dir = require_source_snapshot(logical_run_id, snapshot_root)
            if reservation["state"] != "COMPLETE":
                _publish_state(
                    registry_path,
                    logical_run_id,
                    "COMPLETE",
                    manifest_sha256=_bytes_hash(
                        (verified_dir / "snapshot_manifest.json").read_bytes()
                    ),
                )
            return verified_dir
        if reservation["state"] == "COMPLETE":
            raise RuntimeError(
                f"Completed source snapshot is missing for logical run "
                f"{logical_run_id}: {snapshot_dir}; restore the immutable snapshot "
                "before retrying this run"
            )
        raise RuntimeError(
            f"Source snapshot for logical run {logical_run_id} is "
            f"{reservation['state']}; live sources will not be reread. "
            "Restore the prepared snapshot or start a new logical run."
        )

    reservation = {
        "logical_run_id": str(logical_run_id),
        "state": "PREPARING",
    }
    try:
        fd = os.open(
            registry_path,
            os.O_CREAT | os.O_EXCL | os.O_WRONLY,
            0o600,
        )
    except FileExistsError as exc:
        raise RuntimeError(
            f"Source snapshot reservation already exists for logical run "
            f"{logical_run_id}; retry after the active capture finishes"
        ) from exc
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(reservation, handle, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    _sync_directory(registry_path.parent)

    source_names = {
        SOURCE_CRM: "crm_tasks.csv",
        SOURCE_ERP: "erp_materials.json",
        SOURCE_HR: "technician_logs.csv",
    }
    temporary_dir = Path(
        tempfile.mkdtemp(prefix=f".{snapshot_dir.name}.", dir=snapshot_root)
    )
    published = False
    try:
        manifest = {
            "format": "telecom-ops-source-snapshot-v1",
            "logical_run_id": str(logical_run_id),
            "sources": {},
        }
        for source_system, filename in source_names.items():
            source_path = raw_dir / filename
            if not source_path.exists():
                raise FileNotFoundError(f"Source file not found: {source_path}")
            with source_path.open("rb") as source_handle:
                before = os.fstat(source_handle.fileno())
                source_bytes = source_handle.read()
                after = os.fstat(source_handle.fileno())
            if (
                before.st_size != after.st_size
                or before.st_mtime_ns != after.st_mtime_ns
                or before.st_ino != after.st_ino
            ):
                raise RuntimeError(
                    f"Source changed while snapshotting {source_path}; "
                    "the run has been reserved and must not reread live sources"
                )
            _write_durable(temporary_dir / filename, source_bytes)
            manifest["sources"][source_system] = {
                "filename": filename,
                "sha256": _bytes_hash(source_bytes),
            }

        manifest_bytes = json.dumps(
            manifest, indent=2, sort_keys=True
        ).encode("utf-8")
        manifest_path = temporary_dir / "snapshot_manifest.json"
        _write_durable(manifest_path, manifest_bytes)
        for source in manifest["sources"].values():
            captured = (temporary_dir / source["filename"]).read_bytes()
            if _bytes_hash(captured) != source["sha256"]:
                raise RuntimeError(
                    f"Snapshot verification failed for {source['filename']}"
                )
        _write_durable(
            temporary_dir / "complete.marker",
            _bytes_hash(manifest_bytes).encode("ascii"),
        )

        if snapshot_dir.exists():
            raise RuntimeError(f"Snapshot destination unexpectedly exists: {snapshot_dir}")
        os.rename(temporary_dir, snapshot_dir)
        published = True
        _sync_directory(snapshot_root)
        _publish_state(
            registry_path,
            logical_run_id,
            "COMPLETE",
            manifest_sha256=_bytes_hash(manifest_bytes),
        )
        return snapshot_dir
    except Exception as exc:
        if not published:
            try:
                _publish_state(
                    registry_path,
                    logical_run_id,
                    "FAILED",
                    error_type=type(exc).__name__,
                )
            except OSError:
                pass
        raise
    finally:
        if temporary_dir.exists():
            shutil.rmtree(temporary_dir)


def require_source_snapshot(logical_run_id, snapshot_root=SNAPSHOT_ROOT):
    snapshot_dir = snapshot_root / run_path_component(logical_run_id)
    registry_path = _registry_path(logical_run_id, snapshot_root)
    if not snapshot_dir.exists():
        raise FileNotFoundError(
            f"Historical source snapshot missing for logical run {logical_run_id}: "
            f"{snapshot_dir}; restore the immutable snapshot or start a new run"
        )
    if not registry_path.exists():
        raise RuntimeError(
            f"Snapshot reservation missing for logical run {logical_run_id}: "
            f"{registry_path}"
        )
    reservation = _read_registry(registry_path)
    if reservation["logical_run_id"] != str(logical_run_id):
        raise RuntimeError(f"Snapshot identity collision at {registry_path}")
    if not (snapshot_dir / "complete.marker").is_file():
        raise RuntimeError(
            f"Historical source snapshot incomplete for logical run {logical_run_id}: {snapshot_dir}"
        )
    manifest_path = snapshot_dir / "snapshot_manifest.json"
    if not manifest_path.is_file():
        raise RuntimeError(
            f"Historical source snapshot manifest missing for logical run {logical_run_id}: {manifest_path}"
        )
    try:
        manifest_bytes = manifest_path.read_bytes()
        manifest = json.loads(manifest_bytes)
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"Historical source snapshot manifest is corrupt for logical run "
            f"{logical_run_id}: {manifest_path}"
        ) from exc
    manifest_hash = _bytes_hash(manifest_bytes)
    try:
        marker_hash = (snapshot_dir / "complete.marker").read_text(
            encoding="ascii"
        ).strip()
    except (OSError, UnicodeDecodeError) as exc:
        raise RuntimeError(
            f"Historical source snapshot completion marker is corrupt for "
            f"logical run {logical_run_id}: {snapshot_dir}"
        ) from exc
    if marker_hash != manifest_hash:
        raise RuntimeError(
            f"Historical source snapshot completion marker is invalid for "
            f"logical run {logical_run_id}: {snapshot_dir}"
        )
    if not isinstance(manifest, dict):
        raise TypeError(f"Snapshot manifest is not an object: {snapshot_dir}")
    if manifest.get("format") != "telecom-ops-source-snapshot-v1":
        raise RuntimeError(f"Unsupported source snapshot format: {snapshot_dir}")
    if manifest.get("logical_run_id") != str(logical_run_id):
        raise RuntimeError(f"Snapshot logical run ID mismatch: {snapshot_dir}")
    expected_sources = {
        SOURCE_CRM: "crm_tasks.csv",
        SOURCE_ERP: "erp_materials.json",
        SOURCE_HR: "technician_logs.csv",
    }
    sources = manifest.get("sources")
    if not isinstance(sources, dict) or set(sources) != set(expected_sources):
        raise RuntimeError(f"Snapshot source manifest is incomplete: {snapshot_dir}")
    for source_system, expected_filename in expected_sources.items():
        source = sources[source_system]
        if not isinstance(source, dict) or source.get("filename") != expected_filename:
            raise RuntimeError(
                f"Snapshot manifest has an unexpected source path: {snapshot_dir}"
            )
        snapshot_path = snapshot_dir / source["filename"]
        if not snapshot_path.is_file():
            raise RuntimeError(
                f"Historical source snapshot file missing for logical run {logical_run_id}: {snapshot_path}"
            )
        if _source_file_hash(snapshot_path) != source.get("sha256"):
            raise RuntimeError(
                f"Historical source snapshot is corrupt for logical run {logical_run_id}: {snapshot_path}"
            )
    if (
        reservation["state"] == "COMPLETE"
        and reservation.get("manifest_sha256") != manifest_hash
    ):
        raise RuntimeError(
            f"Snapshot registry does not match manifest for logical run "
            f"{logical_run_id}"
        )
    return snapshot_dir


def _number_rows(rows):
    return [
        (row_number, row)
        for row_number, row in enumerate(rows, start=1)
    ]


def load_crm_tasks_from_directory(snapshot_dir):
    with open(snapshot_dir / "crm_tasks.csv", encoding="utf-8") as handle:
        return _number_rows(list(csv.DictReader(handle)))


def load_erp_materials_from_directory(snapshot_dir):
    with open(snapshot_dir / "erp_materials.json", encoding="utf-8") as handle:
        return _number_rows(
            json.load(
                handle,
                parse_float=Decimal,
                parse_int=int,
                parse_constant=Decimal,
            )
        )


def load_technician_logs_from_directory(snapshot_dir):
    with open(snapshot_dir / "technician_logs.csv", encoding="utf-8") as handle:
        return _number_rows(list(csv.DictReader(handle)))

def load_crm_tasks():
    """Load CRM tasks from CSV file"""
    with open(RAW_DIR / "crm_tasks.csv", encoding="utf-8") as f:
        return list(csv.DictReader(f))

def load_erp_materials():
    """Load ERP materials from JSON file"""
    with open(RAW_DIR / "erp_materials.json", encoding="utf-8") as f:
        return json.load(
            f,
            parse_float=Decimal,
            parse_int=int,
            parse_constant=Decimal,
        )

def load_technician_logs():
    """Load technician logs from CSV file"""
    with open(RAW_DIR / "technician_logs.csv", encoding="utf-8") as f:
        return list(csv.DictReader(f))
