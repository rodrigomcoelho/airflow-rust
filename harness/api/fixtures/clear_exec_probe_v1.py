from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def noop():
    return None


with DAG(
    dag_id="clear_exec_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
):
    PythonOperator(
        task_id="exec_task",
        python_callable=noop,
        executor_config={"answer": "v1"},
    )
    PythonOperator(task_id="plain_task", python_callable=noop)
