import os
import time
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def short() -> None:
    time.sleep(5)


def wait_long() -> None:
    # The harness waits for this marker: before it, the task runner may not have installed the
    # SIGTERM handler that calls on_kill yet.
    with open(os.environ["WARM_SHUTDOWN_STARTED"], "w", encoding="utf-8") as handle:
        handle.write("started\n")
    time.sleep(60)


class OnKillOperator(PythonOperator):
    def on_kill(self) -> None:
        path = os.environ.get("WARM_SHUTDOWN_ON_KILL", "/tmp/warm-shutdown-on-kill.txt")
        with open(path, "a", encoding="utf-8") as handle:
            handle.write("on_kill\n")


with DAG("warm_shutdown_finish", schedule=None, start_date=datetime(2026, 1, 1)) as finish:
    PythonOperator(task_id="work", python_callable=short)

with DAG("warm_shutdown_kill", schedule=None, start_date=datetime(2026, 1, 1)) as kill:
    OnKillOperator(task_id="work", python_callable=wait_long)
