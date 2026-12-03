"""Task-group fixture for `harness/api/task-group-patch.sh`.

A top-level group with a nested group and a task after the groups, so the group patch can select
the group's own tasks, its nested group, and its downstream relatives.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, TaskGroup

with DAG(
    dag_id="task_group_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:
    start = BashOperator(task_id="start", bash_command="echo start")
    with TaskGroup("outer"):
        a = BashOperator(task_id="a", bash_command="echo a")
        b = BashOperator(task_id="b", bash_command="echo b")
        with TaskGroup("inner"):
            c = BashOperator(task_id="c", bash_command="echo c")
            d = BashOperator(task_id="d", bash_command="echo d")
        e = BashOperator(task_id="e", bash_command="echo e")
    end = BashOperator(task_id="end", bash_command="echo end")

    start >> a >> c >> e >> end
    b >> d
