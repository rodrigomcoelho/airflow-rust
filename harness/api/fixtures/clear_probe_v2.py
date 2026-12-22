from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="clear_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
):
    first = EmptyOperator(task_id="first")
    second = EmptyOperator(task_id="second")
    first >> second
