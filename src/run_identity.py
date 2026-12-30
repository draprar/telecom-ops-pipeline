import hashlib
import re

_UNSAFE_FS_CHARS = re.compile(r"[^A-Za-z0-9._-]+")


def run_path_component(logical_run_id: str) -> str:
    """Return a collision-resistant, Windows-safe path component."""
    value = str(logical_run_id)
    slug = _UNSAFE_FS_CHARS.sub("_", value).strip("._") or "run"
    return f"{slug[:48]}_{hashlib.sha256(value.encode('utf-8')).hexdigest()}"
