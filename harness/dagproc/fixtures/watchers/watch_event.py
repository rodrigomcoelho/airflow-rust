# A watcher trigger that yields twice, and a consumer Dag queued by each event.
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, AssetWatcher, dag
from watcher_fixtures import TwoEventTrigger

watched = Asset(
    name="harness_watch_event",
    uri="s3://harness/watch/event",
    watchers=[AssetWatcher(name="event", trigger=TwoEventTrigger(marker="event"))],
)


@dag(dag_id="harness_watch_event_source", schedule=[watched], is_paused_upon_creation=False)
def harness_watch_event_source():
    EmptyOperator(task_id="run")


@dag(dag_id="harness_watch_event_consumer", schedule=[watched], is_paused_upon_creation=False)
def harness_watch_event_consumer():
    EmptyOperator(task_id="run")


harness_watch_event_source()
harness_watch_event_consumer()
