"""SC1 corpus: the DagRun core-state behaviours the native scheduler must match.

Every Dag is manual-only (``schedule=None``); the harness triggers all their runs at
once and compares the final dag_run/task_instance rows with the 3.4.1 scheduler.
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

START = datetime(2026, 1, 1)


def make(dag_id, **kwargs):
    return DAG(dag_id, schedule=None, start_date=START, catchup=False, **kwargs)


with make("sc1_chain", fail_fast=True) as sc1_chain:
    one = BashOperator(task_id="one", bash_command="true")
    two = BashOperator(task_id="two", bash_command="true")
    three = BashOperator(task_id="three", bash_command="true")
    one >> two >> three

with make("sc1_rules") as sc1_rules:
    ok = BashOperator(task_id="ok", bash_command="true")
    broken = BashOperator(task_id="broken", bash_command="exit 1")
    all_done = BashOperator(task_id="all_done", trigger_rule="all_done", bash_command="true")
    one_failed = BashOperator(task_id="one_failed", trigger_rule="one_failed", bash_command="true")
    all_success = BashOperator(task_id="all_success", trigger_rule="all_success", bash_command="true")
    never = EmptyOperator(task_id="never", trigger_rule="all_failed")
    after_skip = BashOperator(task_id="after_skip", trigger_rule="all_done", bash_command="true")
    ok >> [all_done, one_failed, all_success, never]
    broken >> [all_done, one_failed, all_success, never]
    never >> after_skip

with make("sc1_setup") as sc1_setup:
    setup = BashOperator(task_id="setup", bash_command="true")
    work = BashOperator(task_id="work", bash_command="true")
    teardown = BashOperator(task_id="teardown", bash_command="true", trigger_rule="all_done")
    setup >> work
    setup >> teardown.as_teardown(setups=setup)

with make("sc1_past") as sc1_past:
    first = BashOperator(task_id="first", bash_command="true", depends_on_past=True)
    second = BashOperator(
        task_id="second", bash_command="true", depends_on_past=True, wait_for_downstream=True
    )
    third = BashOperator(task_id="third", bash_command="true")
    first >> second >> third

with make("sc1_retry") as sc1_retry:
    flaky = BashOperator(
        task_id="flaky",
        bash_command="exit 1",
        retries=1,
        retry_delay=timedelta(seconds=1),
    )

with make("sc1_timeout", dagrun_timeout=timedelta(seconds=4)) as sc1_timeout:
    # Runs longer than the run timeout; the run must fail and the TI end skipped.
    stuck = BashOperator(task_id="stuck", bash_command="sleep 12")

with make("sc1_empty") as sc1_empty:
    nothing = EmptyOperator(task_id="nothing")

# Edited between its two runs by the harness (see core-state.sh): the scheduler must read the
# newest stored Dag version, never an arbitrary serialized_dag row.
with make("sc1_edited") as sc1_edited:
    first = BashOperator(task_id="first", bash_command="true")
