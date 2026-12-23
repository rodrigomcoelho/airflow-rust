from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.base import Timetable


class UnregisteredTimetable(Timetable):
    """A custom timetable that is not registered as a plugin: 3.4.1 refuses to serialize it."""

    def serialize(self):
        raise ValueError("write probe cannot serialize this timetable")

    def infer_manual_data_interval(self, *, run_after):
        return None

    def next_dagrun_info(self, *, last_automated_data_interval, restriction):
        return None


with DAG("write_probe_good", schedule=None, start_date=datetime(2026, 1, 1)):
    BashOperator(task_id="noop", bash_command="true")

with DAG(
    "write_probe_bad", schedule=UnregisteredTimetable(), start_date=datetime(2026, 1, 1)
):
    BashOperator(task_id="noop", bash_command="true")
