from datetime import date
from decimal import Decimal, InvalidOperation

from numeric_contract import numeric_10_2
from task_ids import canonical_task_id

TASK_REQUIRED_FIELDS = (
    "task_id",
    "technician_name",
    "duration_minutes",
    "task_date",
    "task_type",
    "status",
)
MATERIAL_REQUIRED_FIELDS = ("task_id", "material_name", "quantity", "unit_cost")


def task_id_label(row):
    """Stable key for grouping validation errors and quarantine splits."""
    if "task_id" not in row or row["task_id"] is None or str(row["task_id"]).strip() == "":
        return "<missing task_id>"
    try:
        return str(canonical_task_id(row["task_id"]))
    except (TypeError, ValueError):
        return f"<invalid task_id:{row['task_id']}>"


def _missing_fields(row, required):
    return [field for field in required if field not in row or row[field] is None]


def validate_technician_logs(tech_logs):
    """Validate HR rows and return (clean_logs, quarantine_entries)."""
    clean = []
    quarantined = []
    name_counts = {}
    for row in tech_logs:
        name = row.get("technician_name")
        if isinstance(name, str) and name.strip():
            normalized_name = name.strip()
            name_counts[normalized_name] = name_counts.get(normalized_name, 0) + 1

    for source_row_number, row in enumerate(tech_logs, start=1):
        errors = []
        name = row.get("technician_name")
        if not isinstance(name, str) or not name.strip():
            errors.append("Missing field technician_name")
        elif name_counts[name.strip()] > 1:
            errors.append(f"Duplicate technician name: {name.strip()}")

        region = row.get("region")
        if not isinstance(region, str) or not region.strip():
            errors.append("Missing or empty region")

        hire_date = row.get("hire_date")
        if hire_date is None or str(hire_date).strip() == "":
            errors.append("Missing field hire_date")
        else:
            try:
                date.fromisoformat(str(hire_date).strip())
            except ValueError:
                errors.append(f"Invalid hire_date: {hire_date}")

        if errors:
            quarantined.append({
                "record": row,
                "errors": errors,
                "source_row_number": source_row_number,
            })
        else:
            clean.append({
                **row,
                "technician_name": name.strip(),
                "region": region.strip(),
                "hire_date": str(hire_date).strip(),
            })
    return clean, quarantined


def validate_tasks(tasks, known_technician_names):
    """Validate CRM tasks against known technicians from HR logs.

    Returns a list of (task_id, message) tuples rather than plain strings,
    so callers (see quarantine.py) can group every error by the task it
    belongs to and decide what to quarantine.
    """
    errors = []
    canonical_ids = []

    for row in tasks:
        task_id = task_id_label(row)
        missing = _missing_fields(row, TASK_REQUIRED_FIELDS)
        for field in missing:
            errors.append((task_id, f"Missing field {field} for task {task_id}"))

        if "task_id" not in missing:
            try:
                canonical_id = canonical_task_id(row["task_id"])
                canonical_ids.append(canonical_id)
            except (TypeError, ValueError):
                errors.append(
                    (task_id, f"Invalid task_id format for task {task_id}: {row['task_id']}")
                )

        if "technician_name" not in missing:
            name = row["technician_name"]
            if not name:
                errors.append((task_id, f"Technician name is missing for task {task_id}"))
            elif name not in known_technician_names:
                errors.append(
                    (
                        task_id,
                        f"Technician {name} for task {task_id} is not in technician logs",
                    )
                )

        if "duration_minutes" not in missing:
            try:
                if int(row["duration_minutes"]) <= 0:
                    errors.append(
                        (
                            task_id,
                            f"Invalid duration for task {task_id}: {row['duration_minutes']}",
                        )
                    )
            except (TypeError, ValueError):
                errors.append(
                    (
                        task_id,
                        f"Invalid duration format for task {task_id}: {row['duration_minutes']}",
                    )
                )

        if "task_date" not in missing:
            raw_date = row["task_date"]
            try:
                date.fromisoformat(str(raw_date))
            except ValueError:
                errors.append(
                    (task_id, f"Invalid task_date for task {task_id}: {raw_date}")
                )

    counts = {}
    for canonical_id in canonical_ids:
        counts[canonical_id] = counts.get(canonical_id, 0) + 1
    duplicate_ids = {canonical_id for canonical_id, count in counts.items() if count > 1}
    for row in tasks:
        try:
            canonical_id = canonical_task_id(row.get("task_id"))
        except (TypeError, ValueError):
            continue
        if canonical_id in duplicate_ids:
            task_id = str(canonical_id)
            errors.append((task_id, f"Duplicate task ID found: {task_id}"))

    return errors


def validate_materials(materials, valid_task_ids):
    """Validate ERP materials.

    Returns a list of (row_index, message) tuples so a bad quantity on one
    material row does not quarantine sibling materials for the same task.
    """
    errors = []
    for index, row in enumerate(materials):
        missing = _missing_fields(row, MATERIAL_REQUIRED_FIELDS)
        task_id = task_id_label(row)
        for field in missing:
            errors.append((index, f"Missing field {field} for material on task {task_id}"))

        if "task_id" not in missing:
            try:
                normalized_id = str(canonical_task_id(row["task_id"]))
            except (TypeError, ValueError):
                normalized_id = None
            if normalized_id is None:
                errors.append(
                    (
                        index,
                        f"Invalid task_id format for material on task {task_id}: {row['task_id']}",
                    )
                )
            elif normalized_id not in valid_task_ids:
                errors.append(
                    (index, f"Task ID {row['task_id']} not found in CRM tasks")
                )

        if "quantity" not in missing:
            try:
                numeric_10_2(
                    row["quantity"], "quantity", minimum=Decimal("0.01")
                )
            except (TypeError, ValueError, InvalidOperation):
                errors.append(
                    (
                        index,
                        (
                            f"Invalid quantity for material on task {task_id}: "
                            f"{row['quantity']} (must be positive and exactly "
                            "representable as NUMERIC(10,2))"
                        ),
                    )
                )

        if "unit_cost" not in missing:
            try:
                numeric_10_2(row["unit_cost"], "unit_cost", minimum=Decimal(0))
            except (TypeError, ValueError, InvalidOperation):
                errors.append(
                    (
                        index,
                        (
                            f"Invalid unit_cost for material on task {task_id}: "
                            f"{row['unit_cost']} (must be nonnegative and exactly "
                            "representable as NUMERIC(10,2))"
                        ),
                    )
                )

    return errors
