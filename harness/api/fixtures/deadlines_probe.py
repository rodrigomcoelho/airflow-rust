from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import AsyncCallback, DAG, DeadlineAlert, DeadlineReference
from airflow.sdk.definitions.deadline import VariableInterval


async def notify_queued(context, **kwargs):
    pass


async def notify_logical(context, **kwargs):
    pass


async def notify_fixed(context, **kwargs):
    pass


async def notify_average(context, **kwargs):
    pass


with DAG(
    dag_id="deadlines_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    deadline=[
        DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(seconds=30),
            callback=AsyncCallback(notify_queued),
            name="queued",
        ),
        DeadlineAlert(
            reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
            interval=timedelta(minutes=5),
            callback=AsyncCallback(notify_logical),
            name="logical",
        ),
        DeadlineAlert(
            reference=DeadlineReference.FIXED_DATETIME(
                datetime(2026, 11, 1, tzinfo=timezone.utc)
            ),
            interval=timedelta(minutes=10),
            callback=AsyncCallback(notify_fixed),
            name="fixed",
        ),
        DeadlineAlert(
            reference=DeadlineReference.AVERAGE_RUNTIME(max_runs=2, min_runs=2),
            interval=timedelta(seconds=15),
            callback=AsyncCallback(notify_average),
            name="average",
        ),
    ],
) as dag:
    BashOperator(task_id="noop", bash_command="true")


async def notify_variable(context, **kwargs):
    pass


with DAG(
    dag_id="variable_deadline_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    deadline=[
        DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=VariableInterval("deadline_seconds"),
            callback=AsyncCallback(notify_variable),
            name="variable",
        ),
        DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=VariableInterval("bad_seconds"),
            callback=AsyncCallback(notify_variable),
            name="bad",
        ),
        DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=VariableInterval("missing_seconds"),
            callback=AsyncCallback(notify_variable),
            name="missing",
        ),
    ],
) as variable_dag:
    BashOperator(task_id="noop", bash_command="true")
