import os
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def probe() -> None:
    with open(os.environ["HARDENING_SIDE_EFFECT_FILE"], "a", encoding="utf-8") as handle:
        handle.write(f"probe {os.getpid()}\n")


with DAG("hardening_hold", schedule=None, start_date=datetime(2026, 1, 1)) as hold_dag:
    BashOperator(task_id="hold_0", bash_command="sleep 2; echo held0")
    BashOperator(task_id="hold_1", bash_command="sleep 20; echo held1")

with DAG("hardening_probe", schedule=None, start_date=datetime(2026, 1, 1)) as probe_dag:
    PythonOperator(task_id="probe", python_callable=probe)
