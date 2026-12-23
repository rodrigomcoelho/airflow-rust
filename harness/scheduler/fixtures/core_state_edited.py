"""sc1_edited, first version: the harness replaces this file between its two runs.

The scheduler must read the newest stored Dag version, never an arbitrary
serialized_dag row.
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    "sc1_edited", schedule=None, start_date=datetime(2026, 1, 1), catchup=False
) as dag:
    first = BashOperator(task_id="first", bash_command="true")
