from airflow.sdk import Asset, dag

# Name and URI conflicts live in their own Dag and their own namespace so the activation
# outcome only depends on this Dag's document order, not on which file the processor writes
# first: `asset_active` has one unique index per column and the first row wins.
first = Asset(name="harness_conflict_name", uri="s3://harness/conflict-1")
same_name = Asset(name="harness_conflict_name", uri="s3://harness/conflict-2")
same_uri = Asset(name="harness_conflict_other", uri="s3://harness/conflict-1")


@dag(dag_id="harness_conflicts", schedule=[first, same_name, same_uri])
def harness_conflicts():
    pass


harness_conflicts()
