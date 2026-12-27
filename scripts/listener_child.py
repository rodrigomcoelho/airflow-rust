"""Calls the plugin listeners for the writes the Rust API serves (`airflow_db::listeners`).

One request per line on stdin, one `{}` per line on stdout once the listeners have run. Listeners
run before Rust commits, so each object is loaded as committed and the changed columns are laid
over it, without marking it dirty. The session is always rolled back.
"""
import json
import logging
import os
import sys
from datetime import datetime

protocol = os.fdopen(os.dup(1), "w")
os.dup2(2, 1)  # whatever a listener prints goes to the server log, not into the protocol

from sqlalchemy import select  # noqa: E402
from sqlalchemy.orm import joinedload  # noqa: E402
from sqlalchemy.orm.attributes import set_committed_value  # noqa: E402

from airflow import settings  # noqa: E402
from airflow.listeners.listener import get_listener_manager  # noqa: E402
from airflow.listeners.types import AssetEvent as ListenerAssetEvent  # noqa: E402
from airflow.models.asset import AssetModel  # noqa: E402
from airflow.models.dagbag import DBDagBag  # noqa: E402
from airflow.models.dagrun import DagRun, DagRunNote  # noqa: E402
from airflow.models.taskinstance import TaskInstance, TaskInstanceNote  # noqa: E402


DATES = ("start_date", "end_date", "updated_at")


def overlay(obj, row):
    for key, value in row.items():
        if key == "id":
            continue
        if key in DATES and value:
            value = datetime.fromisoformat(value)
        set_committed_value(obj, "_state" if key == "state" and isinstance(obj, DagRun) else key, value)


def overlay_note(obj, attribute, model, content):
    set_committed_value(obj, attribute, model(content=content) if content else None)


def call(hook, **kwargs):
    try:
        getattr(get_listener_manager().hook, hook)(**kwargs)
    except Exception:
        log.exception("error calling listener")


def state_changes(request, session):
    run = None
    if "dag_run" in request:
        run = session.get(DagRun, request["dag_run"]["id"])
        overlay(run, request["dag_run"])
        if "run_note" in request:
            overlay_note(run, "dag_run_note", DagRunNote, request["run_note"])
        run.dag = DBDagBag().get_dag_for_run(run, session=session)
    state = request["state"]
    for row in request["task_instances"]:
        ti = session.scalar(
            select(TaskInstance)
            .where(TaskInstance.id == row["id"])
            .options(joinedload(TaskInstance.rendered_task_instance_fields))
            .execution_options(include_all_attempts=True)
        )
        overlay(ti, row)
        if "note" in request:
            overlay_note(ti, "task_instance_note", TaskInstanceNote, request["note"])
        if run is not None:
            set_committed_value(ti, "dag_run", run)
        if state == "success":
            call("on_task_instance_success", previous_state=None, task_instance=ti)
        elif state == "failed":
            call(
                "on_task_instance_failed",
                previous_state=None,
                task_instance=ti,
                error="TaskInstance's state was manually set to `failed`.",
            )
        elif state == "skipped":
            call("on_task_instance_skipped", previous_state=None, task_instance=ti)
    if run is not None:
        call(f"on_dag_run_{state}", dag_run=run, msg=f"Dag Run's state was manually set to `{state}`.")


def asset_event(request, session):
    asset = session.get(AssetModel, request["asset_id"]).to_serialized()
    event = ListenerAssetEvent(
        asset=asset,
        extra=request["extra"],
        source_dag_id=None,
        source_task_id=None,
        source_run_id=None,
        source_map_index=-1,
        source_aliases=[],
        partition_key=request["partition_key"],
        partition_date=None,
    )
    call("on_asset_changed", asset=asset)
    call("on_asset_event_emitted", asset_event=event)


log = logging.getLogger("airflow.listener_child")


def serve():
    for line in sys.stdin:
        session = settings.Session()
        try:
            request = json.loads(line)
            if "asset_event" in request:
                asset_event(request["asset_event"], session)
            else:
                state_changes(request, session)
        except Exception:
            log.exception("error calling listener")
        finally:
            session.rollback()
            settings.Session.remove()
        protocol.write("{}\n")
        protocol.flush()


serve()
