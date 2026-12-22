import os
import time
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def wait_long() -> None:
    path = os.environ.get("HARDENING_ON_KILL_STARTED", "/tmp/hardening-on-kill-started.txt")
    with open(path, "w", encoding="utf-8") as handle:
        handle.write("started\n")
    time.sleep(60)


class OnKillOperator(PythonOperator):
    def on_kill(self) -> None:
        time.sleep(3)
        path = os.environ.get("HARDENING_ON_KILL_FILE", "/tmp/hardening-on-kill.txt")
        with open(path, "w", encoding="utf-8") as handle:
            handle.write("on_kill_complete\n")


with DAG("hardening_on_kill", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    OnKillOperator(task_id="sleeper", python_callable=wait_long)
