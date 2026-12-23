# See two_files_a.py: same trigger identity, different file.
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, AssetWatcher, dag
from watcher_fixtures import IdleTrigger

two_b = Asset(
    name="harness_watch_two_b",
    uri="s3://harness/watch/two-b",
    watchers=[AssetWatcher(name="two_b", trigger=IdleTrigger(marker="two-files"))],
)


@dag(dag_id="harness_watch_two_file_b", schedule=[two_b], is_paused_upon_creation=False)
def harness_watch_two_file_b():
    EmptyOperator(task_id="run")


harness_watch_two_file_b()
