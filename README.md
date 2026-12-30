# Telecom Ops Pipeline

![CI](https://github.com/draprar/telecom-ops-pipeline/actions/workflows/ci.yml/badge.svg)

A small, containerized ETL pipeline simulating data integration for a telecom field-operations
scenario: work orders from a CRM system, material usage from an ERP-style export, and technician
logs from three independent source systems — extracted, validated, transformed into a star schema,
and loaded into PostgreSQL. Orchestrated with Airflow, tested with pytest, linted with ruff, and
checked by GitHub Actions, including a containerized pipeline integration job.

Built as a hands-on portfolio project to practice the exact stack required for a Data Engineer role:
SQL, Python, PostgreSQL, Docker, Git, ETL/ELT, DWH modeling, schema migrations, Airflow
orchestration, and CI/CD.

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Simulated source systems"]
        A[CRM: crm_tasks.csv]
        B[ERP: erp_materials.json]
        C[HR: technician_logs.csv]
    end

    A --> E[Extract]
    B --> E
    C --> E
    E --> V[Validate]
    V --> T[Transform]
    T --> L[Load]
    L --> PG[(PostgreSQL<br/>star + quarantine)]
```

Orchestration layer (Airflow DAG, one task per pipeline stage, with a file-based staging area
between tasks instead of passing raw data through XCom):

```mermaid
flowchart LR
    Extract --> Validate --> Transform --> Load --> Cleanup
```

## Tech stack

| Layer | Tool |
|---|---|
| Language | Python 3.12 |
| Database | PostgreSQL 16 |
| Containerization | Docker, Docker Compose |
| Orchestration | Apache Airflow 2.10 (standalone mode) |
| Testing | pytest |
| Linting | ruff |
| Schema migrations | Alembic |
| Staging (DAG) | Parquet via pyarrow |
| CI/CD | GitHub Actions |

## Project structure

```
telecom-ops-pipeline/
├── .github/workflows/ci.yml      # lint, pytest, DAG import validation, containerized pipeline check
├── dags/
│   └── etl_pipeline_dag.py       # Airflow DAG (extract → validate → transform → load → cleanup)
├── data/
│   ├── raw/                      # generated synthetic source files (gitignored)
│   ├── snapshots/                # immutable, retry-stable raw source snapshots (gitignored)
│   ├── snapshot_registry/        # durable logical-run reservation state (gitignored)
│   └── staging/                  # per-run intermediate files used by the DAG (gitignored)
├── scripts/
│   ├── generate_fake_data.py     # synthetic data generator (Faker)
│   └── run_pipeline.py           # standalone pipeline runner (used by the Docker app image)
├── migrations/
│   ├── env.py                    # builds the DB URL from the same env vars load.py uses
│   └── versions/                 # one file per schema change, in order
├── alembic.ini
├── sql/
│   └── schema.sql                # historical reference only - not applied automatically
│                                  # anymore, see migrations/ instead
├── src/
│   ├── pipeline.py               # shared validate/split/transform used by DAG and standalone
│   ├── extract.py
│   ├── validate.py
│   ├── quarantine.py
│   ├── transform.py
│   ├── load.py
│   ├── staging.py                # Parquet handoffs between Airflow tasks
│   ├── run_identity.py           # collision-resistant platform-safe run paths
│   ├── numeric_contract.py       # exact NUMERIC(10,2) validation
│   ├── record_serialization.py   # reversible source-record/Decimal encoding
│   ├── task_ids.py               # shared canonical task ID parser
│   ├── logging_config.py
│   └── alerting.py               # posts to a chat webhook on task failure (on_failure_callback)
├── tests/
│   ├── integration/              # PostgreSQL tests need TEST_POSTGRES_DSN; Airflow test needs Airflow
│   └── test_*.py                 # unit and local PyArrow tests
├── docker-compose.yml            # postgres + migrate + app + airflow services
├── Dockerfile                    # app image
├── requirements.txt
└── .env.example
```

## Data model

Star schema: work-order facts, material-line facts, three dimensions.

- `fact_work_orders` — one row per work order (`task_id` unique, upserted on reload).
- `fact_work_order_materials` — one row per material used on a work order
  (`task_id` + `material_id` unique); quantity and line cost live here, not on the header.
- `dim_technician` and `dim_material` — SCD1 (`region` / `hire_date` / `unit_cost`).
  `dim_date` is insert-only.
- `quarantine_records` — append-only review queue for rows excluded from the star load
  (`pipeline_run_id`, source system, original row as JSONB, error messages and source position).

## Getting started

**Prerequisites:** Docker Desktop, Python 3.12+.

```bash
# 1. Set up Python environment
python -m venv venv
.\venv\Scripts\activate        # Windows
pip install -r requirements.txt -r requirements-dev.txt
```
`requirements-dev.txt` pulls in `requirements.txt` too, plus `Faker` (needed by
`scripts/generate_fake_data.py` in step 3), `pytest`, and `ruff`. The Docker image itself only
ever installs the runtime-only `requirements.txt` — see the Dockerfile.

```bash
# 2. Copy env template
cp .env.example .env

# 3. Generate synthetic source data
python scripts/generate_fake_data.py

# 4. Start the full stack (Postgres + migrate + app + Airflow)
docker compose up --build -d
```

The `migrate` service runs `alembic upgrade head` against Postgres and exits; `app` and `airflow`
both wait for it to finish successfully (`depends_on: migrate: condition: service_completed_successfully`)
before starting, so the schema always exists before anything tries to use it — on a fresh database
just as much as on one that already has data from a previous version of the schema.
The standalone `app` container runs with `APP_UID` / `APP_GID` (default `1000:1000`) so it can
write snapshots beside the bind-mounted source data. On Linux, set these to the host user's IDs
if they differ from the defaults.

## Managing schema changes

Schema changes go through Alembic, not hand-edited SQL. To make a change:

```bash
# 1. Write a new revision (autogenerate won't find anything - there are no
#    ORM models in this project, load.py uses raw SQL - so write upgrade()/
#    downgrade() by hand)
alembic revision -m "describe the change"

# 2. Edit the generated file in migrations/versions/, then apply it
alembic upgrade head

# 3. Sanity-check you can also undo it
alembic downgrade -1
alembic upgrade head
```

`migrations/env.py` builds the connection URL from the same `DB_HOST` / `POSTGRES_*` environment
variables `load.py` already uses, so there's nothing extra to configure locally beyond the usual
`.env`.

## Running the pipeline

**One-off run** (via the `app` container, runs once and exits):
```bash
docker compose up --build -d app
docker logs telecom_ops_app
```

**Orchestrated run** (via Airflow):
1. Open `http://localhost:8080`
2. Log in as `admin` (password: `docker exec telecom_ops_airflow cat /opt/airflow/standalone_admin_password.txt`)
3. Enable and trigger the `telecom_ops_etl` DAG

Both paths are idempotent — running either one multiple times on the same source data updates
existing rows (matched by `task_id`) instead of duplicating them. That upsert is a **last-good**
contract: a task quarantined in this run is excluded from the load but does not delete a fact
row loaded on a previous successful run, and a task absent from the source file is left in place
too. A full source snapshot with delete-on-absence would need an explicit completeness gate and
is intentionally out of scope here.

Task IDs `"00123"`, `" 123 "`, `"123"` and integer `123` identify the same work order.
Canonical CRM duplicates are all quarantined. Material lines follow snapshot semantics:
each successful work order snapshot replaces all previous material lines for that task.
An invalid material is excluded from the snapshot, while a fully quarantined work order keeps
its previous fact and material lines.

## Alerting

Failure notifications are off by default. To turn them on:

1. Create a webhook — for Discord: server settings → Integrations → Webhooks → New Webhook, copy
   the URL. For Slack: create an app at [api.slack.com/apps](https://api.slack.com/apps), enable
   Incoming Webhooks, install it to your workspace.
2. Add to `.env`:
   ```
   ALERT_WEBHOOK_URL=https://discord.com/api/webhooks/xxxxx/yyyyy
   ALERT_WEBHOOK_TYPE=discord   # or "slack"
   ```
3. Restart the `airflow` container. Any task failure in `telecom_ops_etl` now posts to that
   webhook. The payload contains only safe DAG/task/run identifiers and a sanitized exception
   type. It does not include raw exception text, source records, or a task log URL.

Without `ALERT_WEBHOOK_URL` set, the DAG behaves exactly as before — `notify_on_failure()` logs
that it's skipping and returns, nothing else changes.

## Testing

```bash
pytest -v
```

The regular tests cover `extract`, `validate`, `transform`, `load`, `quarantine`, `pipeline`
(validate/split orchestration), `staging` (PyArrow Parquet serialization), and `alerting`.
They do not all require a live database. Tests under `tests/integration/` that exercise PostgreSQL
and Alembic require an explicitly configured, disposable PostgreSQL 16 database through
`TEST_POSTGRES_DSN`; without it, pytest skips them. The Airflow snapshot contract test requires
Airflow to be installed and is also skipped otherwise. These tests are distinct from mocked or
in-process unit/PyArrow tests.

CI runs pytest and ruff, imports the DAG with Airflow to validate parsing and task configuration,
and has a separate containerized pipeline check that starts PostgreSQL and the standalone app,
checks loaded row counts, then reruns the app to check that fact counts do not grow. That
containerized check is not a run of the Airflow DAG and does not run the PostgreSQL/Alembic
integration tests with `TEST_POSTGRES_DSN`.

In the current development environment, PostgreSQL migration integration and actual Airflow
execution have **not been verified**. A passing DAG import check or local PyArrow tests should not
be interpreted as verification of database migrations or DAG task execution.

## CI/CD

Every push to `main` (and every pull request targeting `main`) runs, via GitHub Actions:
1. **`unit-tests`** — ruff lint + pytest; PostgreSQL tests needing `TEST_POSTGRES_DSN` are skipped
2. **`dag-validation`** — imports the DAG with Airflow 2.10 (constrained) and checks that
   `telecom_ops_etl` loads with the expected five tasks
3. **`integration-test`** — builds the Docker image, starts Postgres + the standalone app, fails if the
   app container exits non-zero, verifies row counts in the database (facts and material
   lines), then runs the pipeline a second time and asserts those counts did not double
   (upsert)

The `dag-validation` job verifies DAG import and task configuration, not task execution. The
containerized `integration-test` runs the standalone pipeline; PostgreSQL/Alembic integration
tests requiring `TEST_POSTGRES_DSN` are separate and are not run by that job.

## Design decisions & known simplifications

Documented honestly, since these are the kind of trade-offs worth being able to explain out loud:

- **Validation quarantines bad rows instead of blocking the whole run.** A row that fails
  validation (e.g. a task with a zero `duration_minutes`, or a material pointing at a
  non-existent task) is written to `quarantine_records` in Postgres along with the reason(s)
  it was flagged, and excluded from that run's star load — the rest of the batch still loads
  normally. DQ is committed in its own transaction *before* the star schema load, so a later
  fact failure does not lose the review queue. The DAG may park the same payload in staging
  Parquet between `validate` and `load`; those files are transfer only and are deleted with the
  rest of staging after a successful run — Postgres is the source of truth. This is a deliberate
  choice over failing the whole pipeline on any validation error: at this data volume, a
  handful of malformed rows from one source system shouldn't block the other 999 good ones.
  Quarantining is for row-level *data quality* problems only — systemic failures (unreachable
  database, missing source file) still raise and stop the pipeline immediately, since those
  aren't something a quarantine table can fix. If a material's task was itself quarantined,
  the material cascades into quarantine too, even if it individually passed validation, since
  it would otherwise have nothing valid to attach to. A CRM technician who is not in the HR
  logs is treated the same way as a missing name: the task is quarantined rather than loaded
  with a NULL `technician_id`. Invalid dates, non-numeric material quantities, and negative
  costs are also row-level (a bad material does not take sibling materials for the same task
  with it). Quarantine rows are idempotent per logical run, source system and one-based source
  row position; identical source records at different positions remain distinct. Newly inserted
  quarantine records require source identity, while historical NULL positions remain readable.
- **Dimensions follow SCD1 except `dim_date`.** Reloading source data overwrites `dim_technician.region` /
  `hire_date` and `dim_material.unit_cost`. Calendar dates are immutable, so `dim_date` stays
  insert-only (`ON CONFLICT DO NOTHING`).
- **Snapshots and staging are separated.** A logical run reserves its snapshot identity before
  reading sources. Captured bytes, manifest and completion marker are verified in a temporary
  sibling directory and atomically published; retries reuse that immutable snapshot and never
  fall back to changed live files. Snapshot and staging path components are derived from the
  logical run ID using a Windows-safe slug plus SHA-256; the raw run ID is metadata, not a
  filesystem path. Successful DAG cleanup removes staging only; raw snapshots are retained for
  task clearing and retry. Extract and load retry twice with exponential backoff; validate,
  transform, and cleanup do not.
- **Warehouse numeric values are checked before load.** Quantity and unit cost are preserved
  without rounding and must fit `NUMERIC(10,2)` exactly. Only the final aggregated line cost is
  rounded with `ROUND_HALF_UP`, then checked against the same target range.
- **HR quality findings stay separate.** Technician records are validated once, and HR
  quarantine counts and rows are stored separately from CRM work orders and ERP material lines.
  The current feed generator emits one row per technician with a name, region and hire date;
  without a stable employee ID, `full_name` remains the dimension key. Missing region/hire date
  and every row in a duplicate-name group are quarantined.
- **Schema changes go through Alembic, with explicit revisions.** The first schema revision
  creates `fact_work_orders.task_id` without a `UNIQUE` constraint; revision
  `d950881c7915` adds it for the `ON CONFLICT` upsert. This preserves the historical transition
  rather than representing only a final-state SQL schema. The current revision chain continues
  through material-line and quarantine tables, source-row identity, warehouse integrity
  constraints, and the new-quarantine identity guard. `sql/schema.sql` is a reference, not the
  migration mechanism. PostgreSQL migration integration has not been verified in the current
  development environment; the presence of revisions or a successful `alembic history` command
  does not prove that an upgrade succeeds against a database.
  A later revision adds `fact_work_order_materials` and drops the collapsed material columns
  from `fact_work_orders`; existing fact rows cannot be exploded back into lines, so an
  upgraded database needs a pipeline reload from source. Another revision adds
  `quarantine_records` for the DQ review queue.
- **Parquet staging files between Airflow tasks, not XCom payloads.** The DAG passes
  file paths through XCom and writes row batches to
  `data/staging/<safe-run-component>/*.parquet` via `src/staging.py` (pyarrow); the component is
  derived from the logical run ID and is safe for Windows paths. That avoids XCom size limits.
  Rows use a reversible typed record encoding inside Parquet, preserving Decimal and source value
  types rather than relying on native Parquet columns for each source field. An empty batch is a
  valid handoff (`write_rows([], …)` writes a zero-row Parquet file); a missing staging file on
  read is a systemic failure and raises `FileNotFoundError`, same as a missing raw source file
  in extract. The standalone `scripts/run_pipeline.py` path stays in-memory — it does not need
  staging files at this volume. `pyarrow` ships in `requirements.txt` and in the Airflow
  container via `_PIP_ADDITIONAL_REQUIREMENTS` in `docker-compose.yml`.
- **The DAG and the standalone script connect to Postgres two different ways, on purpose.**
  `dags/etl_pipeline_dag.py`'s `load_task` uses `PostgresHook(postgres_conn_id="postgres_default")`
  — Airflow's own mechanism for looking up database credentials by a Connection ID, rather than
  reading them from `.env` inside task code. `scripts/run_pipeline.py`, which runs standalone
  outside Airflow (e.g. via the `app` container), keeps using `load.py`'s `get_connection()` /
  `os.getenv()` — Airflow Connections simply don't exist outside of Airflow, so there's nothing
  "more correct" to switch it to. The Connection itself is defined via the
  `AIRFLOW_CONN_POSTGRES_DEFAULT` environment variable in `docker-compose.yml` rather than created
  by hand in the UI or via `airflow connections add` — the honest trade-off here is that an
  env-var Connection isn't a row in the metadata DB, so it isn't editable from the Connections
  page the way a UI-created one is; changing it means changing the env var (and restarting the
  container), not touching DAG code either way, which was the actual goal.
- **Airflow in standalone mode.** Uses SQLite metadata storage and a sequential executor —
  intentionally lightweight for local development, not representative of a production Airflow
  deployment (which would use PostgreSQL/MySQL for metadata and CeleryExecutor or KubernetesExecutor).
- **Failure alerts go to a chat webhook, via `on_failure_callback`.** Set via `default_args` on
  the DAG, so it applies to every task, not just one — if the DAG fails unattended (e.g. at 3am),
  `src/alerting.py` posts to whatever webhook `ALERT_WEBHOOK_URL` points at (Discord by default;
  `ALERT_WEBHOOK_TYPE=slack` switches the payload shape). The payload is limited to safe DAG, task
  and run identifiers plus a sanitized exception type; it excludes exception text, source records
  and task log URLs. Deliberately not email: Airflow
  standalone has no SMTP server configured, and adding one is a real chunk of extra infrastructure
  (a real mail relay or third-party SMTP credentials) for what a single webhook URL already
  covers. The alert path is defensive on purpose — failures while reading the Airflow context or
  sending the webhook (`KeyError` / `AttributeError` / `requests.RequestException`, plus JSON
  encoding errors) are caught and logged, never re-raised, so a broken webhook cannot compound
  the DAG's own failure handling. The exception text is not logged, because `requests` embeds
  the webhook URL in it. Programming errors inside the callback itself are left to surface.
  Unit tests check payload sanitization. Actual Airflow task execution has not been verified in
  the current development environment.

## Possible next steps

- Kafka producer/consumer to demonstrate event-driven ingestion alongside the batch pipeline
- Email alerting alongside (or instead of) the webhook, once a real SMTP relay is available
- dbt for the transformation layer instead of hand-written SQL