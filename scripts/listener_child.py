"""Calls the plugin listeners for the writes the Rust API serves and for the Dag runs the Rust
scheduler starts or finishes (`airflow_db::listeners`).

One request per line on stdin, one JSON line on stdout once the listeners have run (`{}`, or the
answer of the scheduler's probe). Rust has
committed already, so the objects are loaded as they are. Whatever a listener changes on them is
committed, as the reference commits it with the request.
"""
import json
import logging
import os
import sys

protocol = os.fdopen(os.dup(1), "w")
os.dup2(2, 1)  # whatever a listener prints goes to the server log, not into the protocol

from sqlalchemy import select  # noqa: E402
from sqlalchemy.orm import joinedload  # noqa: E402

from airflow import settings  # noqa: E402
from airflow.listeners.listener import get_listener_manager  # noqa: E402
from airflow.listeners.types import AssetEvent as ListenerAssetEvent  # noqa: E402
from airflow.models.asset import AssetModel  # noqa: E402
from airflow.models.dagbag import DBDagBag  # noqa: E402
from airflow.models.dagrun import DagRun  # noqa: E402
from airflow.models.taskinstance import TaskInstance  # noqa: E402


def call(hook, **kwargs):
    try:
        getattr(get_listener_manager().hook, hook)(**kwargs)
    except Exception:
        log.exception("error calling listener")


def state_changes(request, session):
    run = None
    if "dag_run" in request:
        run = session.get(DagRun, request["dag_run"])
        run.dag = DBDagBag().get_dag_for_run(run, session=session)
    state = request["state"]
    for ti_id in request["task_instances"]:
        ti = session.scalar(
            select(TaskInstance)
            .where(TaskInstance.id == ti_id)
            .options(joinedload(TaskInstance.rendered_task_instance_fields))
            .execution_options(include_all_attempts=True)
        )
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
        msg = request.get("msg") or f"Dag Run's state was manually set to `{state}`."
        call(f"on_dag_run_{state}", dag_run=run, msg=msg)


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


def probe():
    """Whether a plugin implements a Dag run hook, the only ones the scheduler calls."""
    hook = get_listener_manager().hook
    states = ("running", "success", "failed")
    return {"dag_run_listeners": any(getattr(hook, f"on_dag_run_{s}").get_hookimpls() for s in states)}


def serve():
    for line in sys.stdin:
        # Not the scoped `settings.Session`: a listener's own `create_session()` would share it.
        session = settings.NonScopedSession()
        answer = {}
        try:
            request = json.loads(line)
            if "probe" in request:
                answer = probe()
            elif "asset_event" in request:
                asset_event(request["asset_event"], session)
            else:
                state_changes(request, session)
            session.commit()
        except Exception:
            log.exception("error calling listener")
        finally:
            session.close()
        protocol.write(json.dumps(answer) + "\n")
        protocol.flush()

serve()
