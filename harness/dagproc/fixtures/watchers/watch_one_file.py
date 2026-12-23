# Two assets of ONE file share one watcher trigger: one trigger row, two asset_watcher rows.
from datetime import timedelta

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, AssetWatcher, dag
from watcher_fixtures import IdleTrigger

# The delay is a timedelta: a kwarg that is not a plain string.
shared = IdleTrigger(marker="one-file", delay=timedelta(seconds=30))
one_a = Asset(
    name="harness_watch_one_a",
    uri="s3://harness/watch/one-a",
    watchers=[AssetWatcher(name="one_a", trigger=shared)],
)
one_b = Asset(
    name="harness_watch_one_b",
    uri="s3://harness/watch/one-b",
    watchers=[AssetWatcher(name="one_b", trigger=shared)],
)


@dag(dag_id="harness_watch_one_file", schedule=[one_a, one_b], is_paused_upon_creation=False)
def harness_watch_one_file():
    EmptyOperator(task_id="run")


harness_watch_one_file()
