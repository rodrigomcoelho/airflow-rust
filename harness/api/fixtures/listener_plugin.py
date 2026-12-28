"""Records every listener call of `harness/api/listeners.sh`, one JSON line each."""

import json

from sqlalchemy import text

from airflow import settings
from airflow.listeners import hookimpl
from airflow.plugins_manager import AirflowPlugin
from airflow.utils.session import create_session


def seen(query, **params):
    """What a second connection reads: the old value while the write is not committed."""
    with settings.engine.connect() as connection:
        return connection.execute(text(query), params).scalar()


def own_write(ti_id):
    """Writes the notified row on a second connection; the reference holds its lock."""
    try:
        with create_session() as session:
            session.execute(text("set local lock_timeout = '3s'"))
            session.execute(
                text("update task_instance set hostname = 'listener' where id = :id"),
                {"id": ti_id},
            )
    except Exception as error:
        return type(error).__name__
    return "written"


def record(hook, **fields):
    with open("/opt/airflow/logs/harness_listener.jsonl", "a") as out:
        out.write(json.dumps({"hook": hook, **fields}, default=str) + "\n")


def task(hook, previous_state, ti, **extra):
    record(
        hook,
        previous=previous_state,
        type=type(ti).__name__,
        task=ti.task_id,
        run=ti.run_id,
        state=str(ti.state),
        dates=[ti.start_date is not None, ti.end_date is not None],
        note=ti.note,
        operator=ti.operator,
        run_state=str(ti.dag_run.state),
        committed=seen("select state from task_instance where id = :id", id=ti.id),
        **extra,
    )


def run(hook, dag_run, msg):
    record(
        hook,
        msg=msg,
        run=dag_run.run_id,
        state=str(dag_run.state),
        ended=dag_run.end_date is not None,
        note=dag_run.note,
        dag=dag_run.dag.dag_id,
        committed=seen("select state from dag_run where id = :id", id=dag_run.id),
    )


class Listener:
    @hookimpl
    def on_task_instance_success(self, previous_state, task_instance):
        task("on_task_instance_success", previous_state, task_instance)
        record("own_write", result=own_write(task_instance.id))

    @hookimpl
    def on_task_instance_failed(self, previous_state, task_instance, error):
        task("on_task_instance_failed", previous_state, task_instance, error=str(error))
        task_instance.note = "note from the listener"

    @hookimpl
    def on_task_instance_skipped(self, previous_state, task_instance):
        task("on_task_instance_skipped", previous_state, task_instance)
        raise RuntimeError("a failing listener must not fail the request")

    @hookimpl
    def on_dag_run_success(self, dag_run, msg):
        run("on_dag_run_success", dag_run, msg)

    @hookimpl
    def on_dag_run_failed(self, dag_run, msg):
        run("on_dag_run_failed", dag_run, msg)
        dag_run.note = "run note from the listener"

    @hookimpl
    def on_asset_changed(self, asset):
        record("on_asset_changed", name=asset.name, uri=asset.uri, type=type(asset).__name__)

    @hookimpl
    def on_asset_event_emitted(self, asset_event):
        record(
            "on_asset_event_emitted",
            name=asset_event.asset.name,
            extra=asset_event.extra,
            partition_key=asset_event.partition_key,
            source=[asset_event.source_dag_id, asset_event.source_map_index],
            aliases=list(asset_event.source_aliases),
            committed=seen("select count(*) from asset_event"),
        )


class HarnessListenerPlugin(AirflowPlugin):
    name = "harness_listener"
    listeners = [Listener()]
