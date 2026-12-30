from datetime import date
from decimal import ROUND_HALF_UP, Decimal, localcontext

from numeric_contract import NUMERIC_10_2_MAX, numeric_10_2
from task_ids import canonical_task_id


def build_dim_technician(tech_logs):
    """Build dimension table for technicians"""
    return [{
        "full_name": row["technician_name"],
        "region": row["region"],
        "hire_date": row["hire_date"],
    }
    for row in tech_logs
    ]


def build_dim_material(materials):
    unique = {}
    for row in materials:
        unique.setdefault(
            row["material_name"],
            {
                "material_name": row["material_name"],
                "unit_cost": numeric_10_2(
                    row["unit_cost"], "unit_cost", minimum=Decimal(0)
                ),
            }
        )
    return list(unique.values())


def build_dim_date(tasks):
    """Build dimension table for dates"""
    unique_dates = sorted({row["task_date"] for row in tasks})
    dims = []
    for d in unique_dates:
        dt = date.fromisoformat(d)
        dims.append({
            "full_date": d,
            "year": dt.year,
            "month": dt.month,
            "day": dt.day,
            "weekday": (
                "Monday",
                "Tuesday",
                "Wednesday",
                "Thursday",
                "Friday",
                "Saturday",
                "Sunday",
            )[dt.weekday()],
        })
    return dims


def build_fact_rows(tasks):
    """One fact row per work order — materials live on the bridge table."""
    return [
        {
            "task_id": canonical_task_id(task["task_id"]),
            "technician_name": task["technician_name"],
            "task_date": task["task_date"],
            "task_type": task["task_type"],
            "duration_minutes": int(task["duration_minutes"]),
            "status": task["status"],
        }
        for task in tasks
    ]


def build_material_lines(materials):
    """One row per (task, material), summing duplicate source lines."""
    aggregated = {}
    with localcontext() as context:
        context.prec = max(28, 22 + len(str(max(1, len(materials)))))
        for row in materials:
            task_id = canonical_task_id(row["task_id"])
            key = (task_id, row["material_name"])
            quantity = numeric_10_2(
                row["quantity"], "quantity", minimum=Decimal("0.01")
            )
            unit_cost = numeric_10_2(
                row["unit_cost"], "unit_cost", minimum=Decimal(0)
            )
            if key not in aggregated:
                aggregated[key] = {
                    "task_id": task_id,
                    "material_name": row["material_name"],
                    "quantity": Decimal(0),
                    "line_cost": Decimal(0),
                }
            aggregated[key]["quantity"] += quantity
            aggregated[key]["line_cost"] += quantity * unit_cost

        lines = []
        for row in aggregated.values():
            quantity = numeric_10_2(
                row["quantity"], "aggregated quantity", minimum=Decimal("0.01")
            )
            if row["line_cost"] > NUMERIC_10_2_MAX + Decimal("0.005"):
                raise ValueError("aggregated line_cost is outside NUMERIC(10,2) range")
            line_cost = row["line_cost"].quantize(
                Decimal("0.01"),
                rounding=ROUND_HALF_UP,
            )
            line_cost = numeric_10_2(
                line_cost, "line_cost", minimum=Decimal(0)
            )
            lines.append(
                {
                    "task_id": row["task_id"],
                    "material_name": row["material_name"],
                    "quantity": quantity,
                    "line_cost": line_cost,
                }
            )
    return lines
