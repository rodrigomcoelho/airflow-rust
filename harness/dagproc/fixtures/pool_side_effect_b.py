"""D1 pool probe: fails if a previous parse's module side effect leaked into this interpreter."""

import os
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

if os.environ.get("AIRFLOW_DAGPROC_POOL_LEAK"):
    raise RuntimeError("module state leaked from the previous parse")

with DAG(
    dag_id="pool_side_effect_b",
    schedule=None,
    start_date=datetime(2026, 1, 1),
):
    EmptyOperator(task_id="noop")
