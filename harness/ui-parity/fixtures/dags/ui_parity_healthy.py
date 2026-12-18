"""UI parity fixture: a healthy DAG with a parallel branch.

Parsed by the 3.4.1 dag-processor in the parity stack; the seed around it is fixed so the list,
grid and detail routes render identically in both UIs.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset

with DAG(
    dag_id="ui_parity_healthy",
    dag_display_name="UI parity healthy",
    description="Fixture DAG: every task succeeds.",
    doc_md="Fixture DAG used by the UI parity harness. All tasks succeed.",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
    default_args={"owner": "ui-parity", "retries": 0},
    max_active_runs=1,
    tags=["ui-parity", "fixture"],
    params={"window": "daily"},
) as dag:
    extract = EmptyOperator(task_id="extract")
    transform_a = EmptyOperator(task_id="transform_a")
    transform_b = EmptyOperator(task_id="transform_b")
    load = EmptyOperator(
        task_id="load",
        outlets=[
            Asset(name="ui_parity_raw_orders", uri="s3://ui-parity/raw/orders"),
            Asset(name="ui_parity_curated_orders", uri="s3://ui-parity/curated/orders"),
        ],
    )
    report = EmptyOperator(task_id="report")

    extract >> [transform_a, transform_b] >> load >> report
