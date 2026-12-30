"""Load for the soak test (harness/soak/run.sh). Every task is meant to succeed."""

import time
from datetime import datetime, timedelta

from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import DAG, Asset, BaseOperator, BaseSensorOperator, Variable, get_current_context, task

S = datetime(2026, 12, 28)
ONCE = {"retries": 1, "retry_delay": timedelta(seconds=15)}
FEED = Asset("soak_feed")


class Wait(BaseOperator):
    def __init__(self, seconds=60, **kw):
        super().__init__(**kw)
        self.seconds = seconds

    def execute(self, context):
        self.defer(trigger=TimeDeltaTrigger(timedelta(seconds=self.seconds)), method_name="done")

    def done(self, context, event=None):
        return self.seconds


class Third(BaseSensorOperator):
    """Reschedule-mode sensor that is true on the third poke."""

    def poke(self, context):
        return time.time() - context["dag_run"].run_after.timestamp() > 60


def dag(name, minutes):
    return DAG(name, schedule=timedelta(minutes=minutes), start_date=S, catchup=False, max_active_runs=4)


with dag("soak_etl", 1):

    @task
    def extract():
        return list(range(500))

    @task
    def transform(rows):
        time.sleep(3)
        return sum(rows) + int(Variable.get("soak_var"))

    @task(outlets=[FEED])
    def load(total):
        print(total)

    load(transform(extract()))

with DAG("soak_consumer", schedule=[FEED], start_date=S, catchup=False):

    @task
    def consume():
        time.sleep(1)

    consume()

with dag("soak_mapped", 3):

    @task
    def items():
        return list(range(12))

    @task
    def work(x):
        time.sleep(2)
        return x * x

    @task
    def total(xs):
        assert sum(xs) == 506

    total(work.expand(x=items()))

with dag("soak_defer", 2):
    Wait(task_id="one", seconds=45)
    Wait.partial(task_id="many").expand(seconds=[20, 50, 80])

with dag("soak_retry", 3):

    @task(retries=2, retry_delay=timedelta(seconds=10))
    def flaky():
        if get_current_context()["ti"].try_number == 1:
            raise RuntimeError("expected first-try failure")

    flaky()

with dag("soak_sensor", 5):
    Third(task_id="third", mode="reschedule", poke_interval=30, timeout=600)

with dag("soak_long", 10):

    @task(**ONCE)
    def long():
        for i in range(48):
            time.sleep(5)
            print("tick", i)

    long()
