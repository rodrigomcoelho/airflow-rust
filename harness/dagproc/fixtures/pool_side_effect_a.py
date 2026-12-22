"""D1 pool probe: importing this file mutates the interpreter's environment."""

import os
from datetime import datetime

os.environ["AIRFLOW_DAGPROC_POOL_LEAK"] = "1"

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="pool_side_effect_a",
    schedule=None,
    start_date=datetime(2026, 1, 1),
):
    EmptyOperator(task_id="noop")
