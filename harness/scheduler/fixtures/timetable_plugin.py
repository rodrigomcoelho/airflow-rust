"""Plugin timetable of `harness/scheduler/plugin-timetable.sh`: daily slots with its own run id."""

from datetime import timedelta

from airflow.plugins_manager import AirflowPlugin
from airflow.timetables.base import DagRunInfo, DataInterval, Timetable


class HarnessTimetable(Timetable):
    def __init__(self, hours=24):
        self.hours = hours

    def serialize(self):
        return {"hours": self.hours}

    @classmethod
    def deserialize(cls, data):
        return cls(data["hours"])

    def infer_manual_data_interval(self, *, run_after):
        return DataInterval(run_after - timedelta(hours=self.hours), run_after)

    def next_dagrun_info(self, *, last_automated_data_interval, restriction):
        start = last_automated_data_interval.end if last_automated_data_interval else restriction.earliest
        if start is None or (restriction.latest is not None and start > restriction.latest):
            return None
        return DagRunInfo.interval(start=start, end=start + timedelta(hours=self.hours))

    def next_run_info_from_dag_model(self, *, dag_model):
        info = super().next_run_info_from_dag_model(dag_model=dag_model)
        # The run is created from this answer, not from the Dag row.
        return info._replace(run_after=info.run_after + timedelta(seconds=1))

    def generate_run_id(self, *, run_type, run_after, data_interval, **extra):
        return f"{run_type.value}__harness_{run_after.isoformat()}"


class HarnessTimetablePlugin(AirflowPlugin):
    name = "harness_timetable"
    timetables = [HarnessTimetable]
