from datetime import datetime, timezone

from harness_timetable import HarnessTimetable

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    "harness_plugin_timetable",
    schedule=HarnessTimetable(),
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    end_date=datetime(2024, 1, 3, tzinfo=timezone.utc),
    catchup=True,
    max_active_runs=1,
):
    EmptyOperator(task_id="only")
