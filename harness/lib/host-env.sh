# Environment of the native services started on the host.
#
# The reference stack publishes Redis on localhost:16379 (compose.harness.yaml), while
# [celery] broker_url names the container hostname `redis`. A host worker or scheduler must use
# the published address; a script that tests another broker sets its own RUST_*_REDIS_URL.
export RUST_WORKER_REDIS_URL="${RUST_WORKER_REDIS_URL:-redis://localhost:16379/0}"
export RUST_SCHEDULER_REDIS_URL="${RUST_SCHEDULER_REDIS_URL:-redis://localhost:16379/0}"

# The reference stack publishes Postgres on localhost:15432; a script that uses another database
# sets AIRFLOW__DATABASE__SQL_ALCHEMY_CONN itself.
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
