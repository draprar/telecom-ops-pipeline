import logging
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent / "src"))

from extract import (
    capture_source_snapshot,
    load_crm_tasks_from_directory,
    load_erp_materials_from_directory,
    load_technician_logs_from_directory,
    new_pipeline_run_id,
    require_source_snapshot,
)
from load import get_connection, load_pipeline
from logging_config import setup_logging
from pipeline import build_warehouse_rows, log_quarantine_summary, split_extracted

logger = logging.getLogger(__name__)


def run():
    logger.info("Running pipeline...")

    pipeline_run_id = new_pipeline_run_id()
    snapshot_dir = capture_source_snapshot(pipeline_run_id)
    snapshot_dir = require_source_snapshot(pipeline_run_id)

    logger.info("Loading CRM tasks...")
    tasks = [row for _row_number, row in load_crm_tasks_from_directory(snapshot_dir)]
    logger.info("Loading ERP materials...")
    materials = [row for _row_number, row in load_erp_materials_from_directory(snapshot_dir)]
    logger.info("Loading technician logs...")
    tech_logs = [
        row
        for _row_number, row
        in load_technician_logs_from_directory(snapshot_dir)
    ]

    logger.info("Validating tasks...")
    (
        clean_tasks,
        clean_materials,
        quarantined_tasks,
        quarantined_materials,
        clean_tech_logs,
        quarantined_technicians,
    ) = split_extracted(tasks, materials, tech_logs)
    log_quarantine_summary(
        quarantined_tasks, quarantined_materials, quarantined_technicians
    )

    logger.info("Transforming data...")
    dim_technician_rows, dim_material_rows, dim_date_rows, fact_rows, material_lines = (
        build_warehouse_rows(clean_tasks, clean_materials, clean_tech_logs)
    )

    logger.info("Loading data into database...")
    conn = get_connection()
    try:
        load_pipeline(
            conn,
            pipeline_run_id,
            quarantined_tasks,
            quarantined_materials,
            dim_technician_rows,
            dim_material_rows,
            dim_date_rows,
            fact_rows,
            material_lines,
            quarantined_technicians,
        )
        logger.info(
            "Data loaded successfully, %d fact rows and %d material lines inserted",
            len(fact_rows),
            len(material_lines),
        )
    except Exception:
        logger.exception("Pipeline run failed")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    setup_logging()
    run()
