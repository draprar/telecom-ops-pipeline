import re

POSTGRES_INT_MIN = 1
POSTGRES_INT_MAX = 2_147_483_647
_DIGITS_ONLY = re.compile(r"[0-9]+")


def canonical_task_id(value):
    """Return a PostgreSQL-integer task ID or raise ValueError."""
    if isinstance(value, bool):
        raise ValueError("task_id must be an integer identifier")  # noqa: TRY004

    if isinstance(value, int):
        canonical = value
    elif isinstance(value, str):
        text = value.strip()
        if not _DIGITS_ONLY.fullmatch(text):
            raise ValueError("task_id must contain digits only")
        canonical = int(text)
    else:
        raise ValueError("task_id must be an integer or digits-only string")  # noqa: TRY004

    if not POSTGRES_INT_MIN <= canonical <= POSTGRES_INT_MAX:
        raise ValueError("task_id is outside the PostgreSQL integer range")
    return canonical
