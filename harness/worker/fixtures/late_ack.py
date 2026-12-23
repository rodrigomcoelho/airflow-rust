import os
import time
from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def record(tag: str, run_id: str) -> None:
    time.sleep(float(os.environ.get("LATE_ACK_SLEEP", "0")))
    with open(os.environ["LATE_ACK_FILE"], "a", encoding="utf-8") as handle:
        handle.write(f"{tag}:{run_id}\n")


def single(dag_id: str, task_id: str, tag: str):
    with DAG(dag_id, schedule=None, start_date=datetime(2026, 1, 1)) as dag:
        PythonOperator(
            task_id=task_id, python_callable=record, op_args=[tag], op_kwargs={"run_id": "{{ run_id }}"}
        )
    return dag


kill = single("late_ack_kill", "work", "kill")
restore = single("late_ack_restore", "work", "restore")
duplicate = single("late_ack_duplicate", "work", "duplicate")

with DAG("late_ack_many", schedule=None, start_date=datetime(2026, 1, 1)) as many:
    for index in range(6):
        PythonOperator(
            task_id=f"work_{index}",
            python_callable=record,
            op_args=[f"many_{index}"],
            op_kwargs={"run_id": "{{ run_id }}"},
        )

# One retry, with a long retry_delay so the harness can observe the up_for_retry attempt before
# it is scheduled again.
with DAG(
    "late_ack_retry",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    default_args={"retries": 1, "retry_delay": timedelta(seconds=60)},
) as retry:
    PythonOperator(task_id="work", python_callable=record, op_args=["retry"])
