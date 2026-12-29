from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG("harness_listener_ok", schedule=None):
    EmptyOperator(task_id="only")

with DAG("harness_listener_fail", schedule=None):
    BashOperator(task_id="only", bash_command="exit 1")

# The pool has no slots, so the run can only time out.
with DAG("harness_listener_timeout", schedule=None, dagrun_timeout=timedelta(seconds=5)):
    BashOperator(task_id="only", bash_command="true", pool="harness_closed")
