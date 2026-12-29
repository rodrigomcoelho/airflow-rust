"""Records the Dag run hooks of `harness/scheduler/run-listeners.sh`, one JSON line each."""

import json

from airflow.listeners import hookimpl
from airflow.plugins_manager import AirflowPlugin


def record(hook, dag_run, msg):
    if not dag_run.dag_id.startswith("harness_listener_"):
        return
    line = {
        "hook": hook,
        "msg": msg,
        "run": dag_run.run_id,
        "dag": dag_run.dag.dag_id,
        "state": str(dag_run.state),
        "started": dag_run.start_date is not None,
        "ended": dag_run.end_date is not None,
    }
    with open("/opt/airflow/logs/harness_run_listener.jsonl", "a") as out:
        out.write(json.dumps(line) + "\n")


class Listener:
    @hookimpl
    def on_dag_run_running(self, dag_run, msg):
        record("on_dag_run_running", dag_run, msg)

    @hookimpl
    def on_dag_run_success(self, dag_run, msg):
        record("on_dag_run_success", dag_run, msg)
        # What a listener changes on the run is committed.
        if dag_run.dag_id == "harness_listener_ok":
            dag_run.note = "note from the listener"

    @hookimpl
    def on_dag_run_failed(self, dag_run, msg):
        record("on_dag_run_failed", dag_run, msg)
        raise RuntimeError("a failing listener must not stop the scheduler")


class HarnessRunListenerPlugin(AirflowPlugin):
    name = "harness_run_listener"
    listeners = [Listener()]
