"""Shared in-memory steps used by the DAG and the standalone runner.

DAG tasks still own staging files and Airflow connections; this module
owns validate → split → transform so those rules cannot drift.
"""

import logging

from quarantine import split_materials, split_tasks
from run_identity import run_path_component
from task_ids import canonical_task_id
from transform import (
    build_dim_date,
    build_dim_material,
    build_dim_technician,
    build_fact_rows,
    build_material_lines,
)
from validate import validate_materials, validate_tasks, validate_technician_logs

logger = logging.getLogger(__name__)

def sanitize_run_id(run_id: str) -> str:
    """Turn a logical run ID into a collision-resistant, NTFS-safe path component."""
    return run_path_component(run_id)


def split_extracted(tasks, materials, tech_logs):
    """Validate sources and split them into clean vs quarantined rows."""
    clean_tech_logs, quarantined_tech_logs = validate_technician_logs(tech_logs)
    known_technicians = {row["technician_name"] for row in clean_tech_logs}
    valid_task_ids = set()
    for task in tasks:
        try:
            valid_task_ids.add(str(canonical_task_id(task.get("task_id"))))
        except (TypeError, ValueError):
            continue
    task_errors = validate_tasks(tasks, known_technicians)
    material_errors = validate_materials(materials, valid_task_ids)

    clean_tasks, quarantined_tasks = split_tasks(tasks, task_errors)
    clean_task_ids = {str(canonical_task_id(t["task_id"])) for t in clean_tasks}
    clean_materials, quarantined_materials = split_materials(
        materials, material_errors, clean_task_ids
    )
    return (
        clean_tasks,
        clean_materials,
        quarantined_tasks,
        quarantined_materials,
        clean_tech_logs,
        quarantined_tech_logs,
    )


def log_quarantine_summary(
    quarantined_tasks, quarantined_materials, quarantined_technicians=()
):
    """Log how many rows were set aside. Persistence is Postgres, at load time."""
    if not quarantined_tasks and not quarantined_materials and not quarantined_technicians:
        logger.info("No validation issues found.")
        return

    logger.warning(
        "Quarantined %d task(s), %d material row(s), and %d technician row(s); "
        "committing to Postgres before star load",
        len(quarantined_tasks),
        len(quarantined_materials),
        len(quarantined_technicians),
    )


def build_warehouse_rows(clean_tasks, clean_materials, clean_tech_logs):
    """Build dimension, fact, and material-line payloads from the clean subset."""
    return (
        build_dim_technician(clean_tech_logs),
        build_dim_material(clean_materials),
        build_dim_date(clean_tasks),
        build_fact_rows(clean_tasks),
        build_material_lines(clean_materials),
    )
