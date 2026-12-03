from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


def write_callback(context):
    ti = context["ti"]
    with open("/opt/airflow/logs/task_callback_probe.txt", "w", encoding="utf-8") as handle:
        handle.write(
            f"{context['run_id']}|{ti.task_id}|{ti.try_number}|{ti.dag_id}|{ti.run_id}|"
            f"{sorted(context.keys())}\n"
        )


with DAG(
    dag_id="task_callback_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
):
    BashOperator(
        task_id="hang",
        bash_command="sleep 600",
        on_failure_callback=write_callback,
    )
