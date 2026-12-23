"""updated_at probe: one run with a retry, a skipped task and a clear target.

Every task exercises a different writer of task_instance: the initial insert,
prepare_db_for_next_try on the retry, the worker's skip state, the scheduler skipping a
downstream of it, and the API clear.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowSkipException


def skip_me() -> None:
    raise AirflowSkipException("updated_at probe skip")


with DAG(
    dag_id="updated_at_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:
    ok = BashOperator(task_id="ok", bash_command="true")
    flaky = BashOperator(
        task_id="flaky",
        bash_command="exit 1",
        retries=1,
        retry_delay=timedelta(seconds=1),
    )
    skipped = PythonOperator(task_id="skipped", python_callable=skip_me)
    downstream = EmptyOperator(task_id="downstream", trigger_rule="all_success")
    clear_me = BashOperator(task_id="clear_me", bash_command="true")

    skipped >> downstream
