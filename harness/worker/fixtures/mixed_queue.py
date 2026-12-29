import os
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

# The same file from the reference container and from the host worker.
SIDE_EFFECT = os.path.join(os.path.dirname(__file__), "..", "logs", "mixed_queue.txt")


def record(tag: str, run_id: str) -> None:
    with open(SIDE_EFFECT, "a", encoding="utf-8") as handle:
        handle.write(f"{tag}:{run_id}\n")


for dag_id, queue in (("mixed_queue", "default"), ("mixed_queue_b", "mixed_b")):
    with DAG(dag_id, schedule=None, start_date=datetime(2026, 1, 1)):
        PythonOperator(
            task_id="work",
            queue=queue,
            python_callable=record,
            op_kwargs={"tag": dag_id, "run_id": "{{ run_id }}"},
        )
