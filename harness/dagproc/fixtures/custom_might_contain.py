"""Custom `[core] might_contain_dag_callable` fixture.

Rejects `canary.py` and keeps the default marker heuristic for every other file; the wrapper
`mode_probe_child.py` puts this directory on `sys.path` in the child container.
"""

from __future__ import annotations

from pathlib import Path


def reject_canary(file_path: str, zip_file=None) -> bool:
    path = Path(str(file_path))
    if path.name == "canary.py":
        return False
    data = path.read_bytes().lower()
    return b"airflow" in data and (b"dag" in data or b"asset" in data)
