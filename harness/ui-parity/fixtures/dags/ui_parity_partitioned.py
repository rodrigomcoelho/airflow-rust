"""UI parity fixture: a healthy partitioned DAG producing the curated orders asset.

Parsed by the 3.4.1 dag-processor in the parity stack; the seed creates partitioned success,
running and failed runs plus the asset event and consumer run of the partitions tab.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset, PartitionedAssetTimetable

curated = Asset(name="ui_parity_curated_orders", uri="s3://ui-parity/curated/orders")

with DAG(
    dag_id="ui_parity_partitioned",
    dag_display_name="UI parity partitioned",
    description="Fixture DAG: partitioned runs for the asset partitions tab.",
    doc_md="Fixture DAG used by the UI parity harness. Its runs carry partition keys.",
    start_date=datetime(2026, 1, 1),
    schedule=PartitionedAssetTimetable(assets=curated),
    catchup=False,
    default_args={"owner": "ui-parity"},
    max_active_runs=1,
    tags=["ui-parity", "fixture"],
) as dag:
    load = EmptyOperator(task_id="load", outlets=[curated])
