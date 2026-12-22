from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="backfill_executor_probe",
    schedule="0 0 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
) as dag:
    pod = EmptyOperator(
        task_id="pod",
        retries=2,
        queue="default",
        executor_config={"pod_override": {"image": "probe"}},
    )
