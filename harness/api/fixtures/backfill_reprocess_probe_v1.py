from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="backfill_reprocess_probe",
    schedule="0 0 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
) as dag:
    weighted = EmptyOperator(
        task_id="weighted",
        weight_rule="absolute",
        priority_weight=9,
        retries=3,
        pool="probe_pool",
        queue="probe_queue",
    )
    second = EmptyOperator(task_id="second")
    weighted >> second
