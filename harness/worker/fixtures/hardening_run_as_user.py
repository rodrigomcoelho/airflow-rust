import logging
import os
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def impersonated() -> None:
    logging.getLogger("airflow.task").info("run_as_user_log_marker uid=%s", os.getuid())
    print("run_as_user_stdout_marker")


with DAG("hardening_run_as_user", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    PythonOperator(task_id="impersonated", python_callable=impersonated, run_as_user="nobody")
