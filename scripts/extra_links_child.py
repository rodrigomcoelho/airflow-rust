#!/usr/bin/env python3
"""Extra links child (ADR-095, F3): user plugin link method invocation.

The Rust route resolves the TaskInstance, task scope, Dag version, multi-team visibility, sorting
and JSON framing; the plugin link registry comes from the F2 metadata snapshot
(`scripts/metadata_child.py` `extra_link_plugins`). This short-lived script only handles
`{"mode": "links", ...}` when a visible plugin link exists (or when a custom `core.xcom_backend`
sends operator XCom links this way): it reconstructs the serialized task with operator links
loaded and calls `task.get_extra_links(ti, name)` for the Rust-selected names.
"""

from __future__ import annotations

import json
import sys
from uuid import UUID


class TaskInstanceView:
    """The two TaskInstance attributes `SerializedBaseOperator.get_extra_links` reads."""

    __slots__ = ("key", "region_id")

    def __init__(self, key, region_id: UUID) -> None:
        self.key = key
        self.region_id = region_id


def resolve_links(request: dict) -> dict:
    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.serialization.serialized_objects import DagSerialization

    # Mirrors DBDagBag(load_op_links=True) / SerializedDagModel.dag.
    DagSerialization._load_operator_extra_links = True
    dag = DagSerialization.from_dict(request["dag_data"])
    if request.get("dag_version_id"):
        dag.dag_version_id = UUID(request["dag_version_id"])
    task = dag.get_task(request["task_id"])
    ti = TaskInstanceView(
        TaskInstanceKey(**request["ti_key"]), UUID(request["region_id"])
    )
    return {
        "links": {
            name: task.get_extra_links(ti, name)
            for name in request["link_names"]
        }
    }


def main() -> dict:
    request = json.load(sys.stdin)
    if request.get("mode") == "links":
        return resolve_links(request)
    raise ValueError(f"unknown extra links child mode: {request.get('mode')!r}")


if __name__ == "__main__":
    try:
        result = main()
    except Exception as error:  # noqa: BLE001 - one JSON line for the Rust caller
        print(json.dumps({"status": 500, "detail": f"{type(error).__name__}: {error}"}))
    else:
        print(json.dumps(result))
