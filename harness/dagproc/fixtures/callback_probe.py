from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG


def write_callback(context):
    # The dag-processor child shares the logs volume with the reference stack.
    with open("/opt/airflow/logs/callback_probe.txt", "w", encoding="utf-8") as handle:
        handle.write(f"{context['run_id']}|{context['reason']}|{sorted(context.keys())}\n")


with DAG(
    dag_id="callback_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    on_success_callback=write_callback,
):
    EmptyOperator(task_id="noop")
