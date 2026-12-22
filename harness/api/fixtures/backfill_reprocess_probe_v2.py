from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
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
        priority_weight=2,
        retries=7,
        pool="default_pool",
        queue="default",
    )
    second = EmptyOperator(task_id="second")
    mapped = BashOperator.partial(
        task_id="mapped",
        weight_rule="absolute",
        priority_weight=5,
        retries=1,
    ).expand(bash_command=["echo mapped-a", "echo mapped-b"])
    weighted >> [second, mapped]
