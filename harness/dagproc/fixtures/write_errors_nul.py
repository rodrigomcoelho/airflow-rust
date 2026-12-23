from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("write_nul_good", schedule=None, start_date=datetime(2026, 1, 1)):
    BashOperator(task_id="noop", bash_command="true")

# PostgreSQL jsonb cannot store a NUL character. 3.4.1 aborts the whole file's transaction and
# keeps nothing; the native processor rolls back only this Dag and keeps the good one.
with DAG(
    "write_nul_bad", schedule=None, start_date=datetime(2026, 1, 1), doc_md="nul\x00byte"
):
    BashOperator(task_id="noop", bash_command="true")
