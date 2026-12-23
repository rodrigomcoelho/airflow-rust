"""RSU auto-pause: a Dag that pauses itself after two failed runs in a row.

The A/B harness triggers one failing run at a time and compares the dag row, the
paused log rows and a third run that must stay queued on both schedulers.
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    "auto_pause",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_consecutive_failed_dag_runs=2,
) as auto_pause:
    BashOperator(task_id="fail", bash_command="exit 1")
