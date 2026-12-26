# Environment of the native services started on the host.
#
# The reference stack publishes Redis on localhost:16379 (compose.harness.yaml), while
# [celery] broker_url names the container hostname `redis`. A host worker or scheduler must use
# the published address; a script that tests another broker sets its own RUST_*_REDIS_URL.
export RUST_WORKER_REDIS_URL="${RUST_WORKER_REDIS_URL:-redis://localhost:16379/0}"
export RUST_SCHEDULER_REDIS_URL="${RUST_SCHEDULER_REDIS_URL:-redis://localhost:16379/0}"
