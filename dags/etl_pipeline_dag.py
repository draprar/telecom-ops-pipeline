import logging
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent / "src"))

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from alerting import notify_on_failure
from extract import (
    capture_source_snapshot,
    load_crm_tasks_from_directory,
    load_erp_materials_from_directory,
    load_technician_logs_from_directory,
    require_source_snapshot,
)
from load import load_pipeline
from pipeline import (
    build_warehouse_rows,
    log_quarantine_summary,
    sanitize_run_id,
    split_extracted,
)
from staging import (
    read_quarantine_entries,
    read_rows,
    write_quarantine_entries,
    write_rows,
)

# Do NOT call setup_logging() here - Airflow configures root logging itself
# and captures per-task output into its own handlers/UI.
logger = logging.getLogger(__name__)

STAGING_ROOT = Path(__file__).resolve().parent.parent / "data" / "staging"

# The Connection with this ID is defined via the AIRFLOW_CONN_POSTGRES_DEFAULT
# env var in docker-compose.yml, not via os.getenv()/load.py like the
# standalone scripts/run_pipeline.py uses. See load_task() below and the
# README for why the DAG and the standalone script deliberately connect to
# Postgres two different ways.
POSTGRES_CONN_ID = "postgres_default"


def _run_slug(ti) -> str:
    return sanitize_run_id(ti.run_id)


def _staging_dir(run_id: str) -> Path:
    """Per-run staging folder so parallel DAG runs do not overwrite each other."""
    d = STAGING_ROOT / sanitize_run_id(run_id)
    d.mkdir(parents=True, exist_ok=True)
    return d


def extract_task(ti, **kwargs):
    staging_dir = _staging_dir(ti.run_id)
    snapshot_dir = capture_source_snapshot(ti.run_id)
    snapshot_dir = require_source_snapshot(ti.run_id)

    tasks_path = write_rows(
        staging_dir / "tasks.parquet",
        [row for _row_number, row in load_crm_tasks_from_directory(snapshot_dir)],
    )
    materials_path = write_rows(
        staging_dir / "materials.parquet",
        [row for _row_number, row in load_erp_materials_from_directory(snapshot_dir)],
    )
    tech_logs_path = write_rows(
        staging_dir / "tech_logs.parquet",
        [row for _row_number, row in load_technician_logs_from_directory(snapshot_dir)],
    )

    ti.xcom_push(key="tasks_path", value=tasks_path)
    ti.xcom_push(key="materials_path", value=materials_path)
    ti.xcom_push(key="tech_logs_path", value=tech_logs_path)


def validate_task(ti, **kwargs):
    """Validate extracted records and split them into clean vs quarantined.

    Only the clean subset is written back out for transform_task to
    consume - a bad row here no longer silently rides along to load_task.
    """
    tasks = read_rows(ti.xcom_pull(key="tasks_path", task_ids="extract"))
    materials = read_rows(ti.xcom_pull(key="materials_path", task_ids="extract"))
    tech_logs = read_rows(ti.xcom_pull(key="tech_logs_path", task_ids="extract"))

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

    staging_dir = _staging_dir(ti.run_id)
    ti.xcom_push(
        key="clean_tasks_path",
        value=write_rows(staging_dir / "clean_tasks.parquet", clean_tasks),
    )
    ti.xcom_push(
        key="clean_materials_path",
        value=write_rows(staging_dir / "clean_materials.parquet", clean_materials),
    )
    ti.xcom_push(
        key="clean_tech_logs_path",
        value=write_rows(staging_dir / "clean_tech_logs.parquet", clean_tech_logs),
    )
    # Staging only — Postgres quarantine_records is the review store, written at load.
    ti.xcom_push(
        key="quarantine_tasks_path",
        value=write_quarantine_entries(
            staging_dir / "quarantine_tasks.parquet", quarantined_tasks
        ),
    )
    ti.xcom_push(
        key="quarantine_materials_path",
        value=write_quarantine_entries(
            staging_dir / "quarantine_materials.parquet", quarantined_materials
        ),
    )
    ti.xcom_push(
        key="quarantine_technicians_path",
        value=write_quarantine_entries(
            staging_dir / "quarantine_technicians.parquet",
            quarantined_technicians,
        ),
    )


def transform_task(ti, **kwargs):
    clean_tasks = read_rows(ti.xcom_pull(key="clean_tasks_path", task_ids="validate"))
    clean_materials = read_rows(ti.xcom_pull(key="clean_materials_path", task_ids="validate"))
    clean_tech_logs = read_rows(
        ti.xcom_pull(key="clean_tech_logs_path", task_ids="validate")
    )

    staging_dir = _staging_dir(ti.run_id)
    dim_technician, dim_material, dim_date, fact_rows, material_lines = build_warehouse_rows(
        clean_tasks, clean_materials, clean_tech_logs
    )

    ti.xcom_push(
        key="dim_technician_path",
        value=write_rows(staging_dir / "dim_technician.parquet", dim_technician),
    )
    ti.xcom_push(
        key="dim_material_path",
        value=write_rows(staging_dir / "dim_material.parquet", dim_material),
    )
    ti.xcom_push(
        key="dim_date_path",
        value=write_rows(staging_dir / "dim_date.parquet", dim_date),
    )
    ti.xcom_push(
        key="fact_rows_path",
        value=write_rows(staging_dir / "fact_rows.parquet", fact_rows),
    )
    ti.xcom_push(
        key="material_lines_path",
        value=write_rows(staging_dir / "material_lines.parquet", material_lines),
    )


def load_task(ti, **kwargs):
    dim_technician_rows = read_rows(ti.xcom_pull(key="dim_technician_path", task_ids="transform"))
    dim_material_rows = read_rows(ti.xcom_pull(key="dim_material_path", task_ids="transform"))
    dim_date_rows = read_rows(ti.xcom_pull(key="dim_date_path", task_ids="transform"))
    fact_rows = read_rows(ti.xcom_pull(key="fact_rows_path", task_ids="transform"))
    material_lines = read_rows(ti.xcom_pull(key="material_lines_path", task_ids="transform"))
    quarantined_tasks = read_quarantine_entries(
        ti.xcom_pull(key="quarantine_tasks_path", task_ids="validate")
    )
    quarantined_materials = read_quarantine_entries(
        ti.xcom_pull(key="quarantine_materials_path", task_ids="validate")
    )
    quarantined_technicians = read_quarantine_entries(
        ti.xcom_pull(key="quarantine_technicians_path", task_ids="validate")
    )

    # Airflow-native connection lookup instead of os.getenv()/load_dotenv():
    # the credentials live in an Airflow Connection (here defined via the
    # AIRFLOW_CONN_POSTGRES_DEFAULT env var, see docker-compose.yml), which
    # is what Airflow itself considers the "correct" place for this instead
    # of an ad-hoc .env read inside task code.
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    try:
        load_pipeline(
            conn,
            ti.run_id,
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
            "Loaded %d fact rows and %d material lines.",
            len(fact_rows),
            len(material_lines),
        )
    finally:
        conn.close()


def cleanup_task(ti, **kwargs):
    """Remove the staging folder after a successful run.

    Quarantine review lives in Postgres (committed before star load), so
    deleting staging Parquet after a successful load does not lose DQ rows.
    """
    staging_dir = STAGING_ROOT / _run_slug(ti)
    if staging_dir.exists():
        shutil.rmtree(staging_dir)
        logger.info("Removed staging dir: %s", staging_dir)


with DAG(
    dag_id="telecom_ops_etl",
    description="Extract-validate-transform-load pipeline for telecom ops data",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    tags=["etl", "telecom"],
    # Applies to every task below: if ANY of them fails (at 3am, unattended),
    # notify_on_failure() posts to the webhook configured via ALERT_WEBHOOK_URL
    # instead of the failure only being visible next time someone opens the UI.
    default_args={
        "on_failure_callback": notify_on_failure,
        "retries": 0,
        "retry_exponential_backoff": True,
    },
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_task,
        retries=2,
        retry_delay=timedelta(seconds=30),
    )
    validate = PythonOperator(task_id="validate", python_callable=validate_task)
    transform = PythonOperator(task_id="transform", python_callable=transform_task)
    load = PythonOperator(
        task_id="load",
        python_callable=load_task,
        retries=2,
        retry_delay=timedelta(seconds=30),
    )
    cleanup = PythonOperator(task_id="cleanup", python_callable=cleanup_task)

    extract >> validate >> transform >> load >> cleanup
