# The same watcher trigger as two_files_b.py, in another file: the reference cannot find the
# first trigger by its encrypted kwargs, so each file creates its own trigger row.
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, AssetWatcher, dag
from watcher_fixtures import IdleTrigger

two_a = Asset(
    name="harness_watch_two_a",
    uri="s3://harness/watch/two-a",
    watchers=[AssetWatcher(name="two_a", trigger=IdleTrigger(marker="two-files"))],
)


@dag(dag_id="harness_watch_two_file_a", schedule=[two_a], is_paused_upon_creation=False)
def harness_watch_two_file_a():
    EmptyOperator(task_id="run")


harness_watch_two_file_a()
