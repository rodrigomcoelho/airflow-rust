from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="compressed_schedule_probe",
    schedule="0 0 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
):
    EmptyOperator(task_id="noop")
