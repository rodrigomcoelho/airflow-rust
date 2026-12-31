from datetime import datetime, timedelta

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import DAG, Asset, BaseOperator

from common import MARK
from marks import gate, mark


def done(context):
    mark(context, f"cb:{context['ti'].task_id}", MARK)


def dag_done(context):
    mark(context, "dagcb", MARK)


class Step(BaseOperator):
    def __init__(self, *, wait=False, **kwargs):
        super().__init__(on_success_callback=done, **kwargs)
        self.wait = wait

    def execute(self, context):
        if self.wait:
            gate()
        mark(context, self.task_id, MARK)


class Deferred(BaseOperator):
    def __init__(self, **kwargs):
        super().__init__(on_success_callback=done, **kwargs)

    def execute(self, context):
        seconds = (context["dag_run"].conf or {}).get("defer", 5)
        self.defer(trigger=TimeDeltaTrigger(timedelta(seconds=seconds)), method_name="resume")

    def resume(self, context, event=None):
        mark(context, self.task_id, MARK)


def make(dag_id, **kwargs):
    kwargs.setdefault("schedule", None)
    return DAG(
        dag_id,
        on_success_callback=dag_done,
        default_args={"retries": 3, "retry_delay": timedelta(seconds=5)},
        **kwargs,
    )


with make("pinned") as pinned:
    Step(task_id="t1", wait=True) >> Step(task_id="t2") >> Deferred(task_id="t3")

with make("unversioned", disable_bundle_versioning=True) as unversioned:
    Step(task_id="t1", wait=True) >> Step(task_id="t2")

with make("sched", schedule="@daily", start_date=datetime(2026, 1, 1), catchup=False) as sched:
    Step(task_id="t1", wait=True) >> Step(task_id="t2")

with make("producer") as producer:
    Step(task_id="t1", outlets=[Asset("bt")])

with make("consumer", schedule=[Asset("bt")]) as consumer:
    Step(task_id="t1", wait=True) >> Step(task_id="t2")

with make("parent") as parent:
    TriggerDagRunOperator(task_id="t1", trigger_dag_id="child")

with make("child") as child:
    Step(task_id="t1", wait=True) >> Step(task_id="t2")
