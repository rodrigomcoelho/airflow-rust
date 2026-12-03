#!/usr/bin/env python3
"""Extra links child (ADR-095): one `.../links` request on stdin, one JSON line on stdout.

The value lives in the operator's Python code (`task.extra_links` / `task.get_extra_links(ti, name)`),
so the native API asks this process instead of guessing. It mirrors
`api_fastapi/core_api/routes/public/extra_links.py:73-130` with the reference's own DagBag,
`resolve_task_scope` and `TaskCoordinateResolver`, so looped/regional TaskInstances resolve exactly
as the API server resolves them.
"""

from __future__ import annotations

import json
import sys
from uuid import UUID


def main() -> dict:
    request = json.load(sys.stdin)

    from fastapi import HTTPException
    from sqlalchemy import select

    from airflow.api_fastapi.common.dagbag import get_dag_for_run_or_latest_version
    from airflow.api_fastapi.core_api.services.public.task_coordinates import resolve_task_scope
    from airflow.configuration import conf
    from airflow.exceptions import TaskNotFound
    from airflow.models.dagbag import DBDagBag
    from airflow.models.task_coordinates import TaskCoordinateResolver
    from airflow.models.taskinstance import TaskInstance
    from airflow.utils.session import create_session

    dag_id = request["dag_id"]
    run_id = request["run_id"]
    task_id = request["task_id"]
    region_id = UUID(request["region_id"]) if request.get("region_id") else None
    region_index = request.get("region_index")
    map_index = request.get("map_index", -1)
    try_number = request.get("try_number")

    with create_session() as session:
        dag_bag = DBDagBag(load_op_links=True)
        resolver = TaskCoordinateResolver(dag_bag, session)
        try:
            scope = resolve_task_scope(
                dag_id=dag_id,
                run_id=run_id,
                task_id=task_id,
                resolver=resolver,
                map_index=map_index,
                region_id=region_id,
                region_index=region_index,
            )
        except HTTPException as error:
            return {"status": error.status_code, "detail": error.detail}

        query = select(TaskInstance).where(
            TaskInstance.dag_id == dag_id,
            TaskInstance.run_id == run_id,
            TaskInstance.task_id == task_id,
            TaskInstance.region_id == scope.region_id,
            TaskInstance.region_index == scope.region_index,
        )
        if try_number is not None:
            query = query.where(TaskInstance.try_number == try_number).execution_options(
                include_all_attempts=True
            )
        ti = session.scalar(query)
        if not ti:
            return {"status": 404, "detail": "TaskInstance not found"}

        try:
            if ti.dag_version_id is None:
                task = get_dag_for_run_or_latest_version(
                    dag_bag, ti.dag_run, dag_id, session
                ).get_task(task_id)
            else:
                task = TaskCoordinateResolver(dag_bag, session).get_task(
                    dag_id, run_id, task_id, dag_version_id=ti.dag_version_id
                )
        except (TaskNotFound, ValueError):
            return {"status": 404, "detail": f"Task with ID = {task_id} not found"}
        except HTTPException as error:
            return {"status": error.status_code, "detail": error.detail}

        link_names = task.extra_links
        if conf.getboolean("core", "multi_team"):
            from airflow import plugins_manager
            from airflow.api_fastapi.core_api.routes.public.extra_links import (
                _find_operator_link,
            )
            from airflow.models.dag import DagModel

            dag_team_name = DagModel.get_team_name(dag_id)
            link_names = [
                name
                for name in link_names
                if plugins_manager.is_extra_link_visible_to_team(
                    _find_operator_link(task, name), dag_team_name
                )
            ]

        pairs = ((name, task.get_extra_links(ti, name)) for name in link_names)
        links = {name: url or None for name, url in sorted(pairs)}
        return {"extra_links": links, "total_entries": len(links)}


if __name__ == "__main__":
    try:
        result = main()
    except Exception as error:  # noqa: BLE001 - one JSON line for the Rust caller
        print(json.dumps({"status": 500, "detail": f"{type(error).__name__}: {error}"}))
    else:
        print(json.dumps(result))
