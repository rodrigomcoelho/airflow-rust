from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

START = datetime(2026, 1, 1)

# Every Dag below gets its run and instance states set by harness/scheduler/task-limits.sh;
# this file only has to exist so the serialized Dag carries the limits.

# 16 high-priority tasks in a pool with no open slot next to 4 in a free pool: the blocked
# ones must not take the batch.
with DAG("sc3_starve", schedule=None, start_date=START, max_active_tasks=32):
    for i in range(1, 21):
        BashOperator(task_id=f"t{i:02d}", bash_command="true")

# One task asks for two slots while one is open, one asks for one.
with DAG("sc3_slots", schedule=None, start_date=START):
    BashOperator(task_id="two", bash_command="true")
    BashOperator(task_id="one", bash_command="true")

# A request above the pool total.
with DAG("sc3_over", schedule=None, start_date=START):
    BashOperator(task_id="over", bash_command="true")

# include_deferred on and off.
with DAG("sc3_deferred", schedule=None, start_date=START):
    BashOperator(task_id="deferred", bash_command="true")
    BashOperator(task_id="plain", bash_command="true")

# max_active_tasks = 1: one run already active, the other run waits.
with DAG("sc3_dagrun", schedule=None, start_date=START, max_active_tasks=1):
    BashOperator(task_id="only", bash_command="true")

# max_active_tis_per_dag = 1 across runs.
with DAG("sc3_task_dag", schedule=None, start_date=START):
    BashOperator(task_id="limited", bash_command="true", max_active_tis_per_dag=1)

# max_active_tis_per_dagrun = 1 inside one run (mapped regions).
with DAG("sc3_task_run", schedule=None, start_date=START):
    BashOperator(task_id="limited", bash_command="true", max_active_tis_per_dagrun=1)

# A paused Dag with scheduled instances is never queued.
with DAG("sc3_paused", schedule=None, start_date=START):
    BashOperator(task_id="parked", bash_command="true")

# The starvation loop: max_tis (16) higher-priority instances of one task, blocked by its
# max_active_tis_per_dag = 1 (one already running), must not hide another Dag's work.
with DAG("sc3_loop", schedule=None, start_date=START, max_active_tasks=32):
    BashOperator(task_id="blocked", bash_command="true", max_active_tis_per_dag=1)

with DAG("sc3_loop_other", schedule=None, start_date=START):
    for i in range(1, 5):
        BashOperator(task_id=f"o{i}", bash_command="true")
