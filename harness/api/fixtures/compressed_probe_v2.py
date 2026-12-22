from datetime import datetime

from airflow.sdk import DAG, task

with DAG(
    dag_id="compressed_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
):
    @task
    def work(x):
        return x

    work.expand(x=[1, 2, 3])
