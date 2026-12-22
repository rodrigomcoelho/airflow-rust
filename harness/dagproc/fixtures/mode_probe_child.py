"""Harness child wrapper: run `dagproc_child.py` in pool mode and log request modes.

The wrapper lives at `/probe/mode_probe_child.py` with the fixtures mounted there, so `/probe` is
also on `sys.path` for the custom `might_contain_dag_callable` fixture.
"""

from __future__ import annotations

import json
import sys

sys.path.insert(0, "/scripts")
import dagproc_child  # noqa: E402

_loads = json.loads


def _logging_loads(text, *args, **kwargs):
    value = _loads(text, *args, **kwargs)
    if isinstance(value, dict) and isinstance(value.get("mode"), str):
        try:
            with open("/work/modes.log", "a", encoding="utf-8") as handle:
                handle.write(value["mode"] + "\n")
        except OSError:
            pass
    return value


json.loads = _logging_loads
sys.exit(dagproc_child.run_pool())
