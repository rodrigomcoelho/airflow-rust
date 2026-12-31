# Upgrading and rolling back

## 0.3.3 to 0.3.4

Behaviour that changes with 0.3.4:

- The Celery worker needs Redis 6.0 or newer as broker: it now waits for a message with a fractional
  timeout, which older servers reject. The compose file ships Redis 7.2.

## 0.3.2 to 0.3.3

The database schema and the compose file settings do not change. Follow the steps of
[0.3.0 to 0.3.1](#030-to-031) with the `v0.3.3` compose file. To roll back, pause your Dags, drain
them and restore your 0.3.2 compose file.

Behaviour that changes with 0.3.3:

- With a versioned bundle, such as git, a run executes the code it was created with, as in 3.4.1. A
  commit pushed while the run is going no longer changes its tasks. Rolling back to 0.3.2 with such
  runs in flight was not tested.
- A git connection stored in the database is read, so the bundle is fetched.
- Old bundle checkouts are removed (`[dag_processor] stale_bundle_cleanup_interval`). As in 3.4.1,
  the Celery worker cannot read a connection stored in the database for this cleanup, so old
  checkouts pile up there unless the connection comes from the environment or a secrets backend.
- The dag-processor parses under one shared parent process and pre-imports the Airflow modules of a
  file (`[dag_processor] parsing_pre_import_modules`). With many provider imports and few Dags it can
  use somewhat more memory.
- With `LocalExecutor`, a task that dies at startup is retried at once, not after about 5 minutes.

## 0.3.1 to 0.3.2

The database schema and the compose file settings do not change. Follow the steps of
[0.3.0 to 0.3.1](#030-to-031) with the `v0.3.2` compose file. To roll back, restore your 0.3.1
compose file and run `docker compose up -d`; pause your Dags and drain them first, as for the
upgrade.

Behaviour that changes with 0.3.2:

- `[celery] worker_concurrency` and `airflow celery worker -c` set the number of task slots. They
  were ignored, so check the value you have. `RUST_WORKER_CONCURRENCY` still wins, and the default
  stays 16.
- `[scheduler] dag_cache_size` is read, with the 3.4.1 default of 512 Dags (it was fixed at 128).
  With many active Dags the scheduler can use more memory.
- A connection or variable `extra` that the Fernet key cannot decrypt is an error, as in 3.4.1. It
  was shown as empty.
- The date filters of the Jobs page work; a date without a time zone is read as UTC.

## 0.3.0 to 0.3.1

The database schema does not change. Pause your Dags, wait until no task is queued or running, and
replace the compose file together with the image:

```bash
curl -Lfo docker-compose.yaml 'https://raw.githubusercontent.com/rodrigomcoelho/airflow-rust/v0.3.1/docker-compose.yaml'
# remove AIRFLOW_IMAGE_NAME from .env, if you set it
docker compose up airflow-init   # must exit with code 0
docker compose up -d
```

To roll back, restore your 0.3.0 compose file and run `docker compose up -d`.

If you keep your own compose file, add these to the `environment` of `airflow-scheduler`, with the
same values as in the shipped [`docker-compose.yaml`](../docker-compose.yaml):

- `RUST_API_BACKFILL_CHILD`: without it, a Dag with a timetable from a plugin gets no scheduled
  runs.
- `RUST_API_LISTENER_CHILD`: without it, the scheduler does not call the Dag run listener hooks.

Behaviour that changes with 0.3.1:

- A Dag with a timetable from a plugin gets scheduled runs. With `catchup` on, expect runs for the
  missed intervals.
- The scheduler calls the Dag run listener hooks.
- Creating a run with a `conf` that does not satisfy the Dag `params` is refused, as in Airflow
  3.4.1.
- A request proxied to the Python api-server is cut after 300 s of silence (PX-01 in
  [`FUNCTIONAL_GAPS.md`](FUNCTIONAL_GAPS.md)).

## 0.2.0 to 0.3.0

These steps are for the Docker Compose stack of the [quick start](../README.md#quick-start).

### Before you start

1. **Pause your Dags and wait until no task is queued or running.** Deferred tasks can stay: they
   continue after the upgrade. A 0.2.0 worker does not stop on SIGTERM, so Docker kills it after
   10 seconds. A task killed this way is marked failed only after the heartbeat timeout (5 minutes
   by default) and runs again only if it has retries.

2. **Back up** the database and your files, after the wait in step 1. The dump restores the state of
   this moment: a task that is running in it fails when you restore it.

   ```bash
   docker compose exec -T postgres pg_dump -U airflow -Fc airflow > airflow-0.2.0.dump
   cp docker-compose.yaml docker-compose.0.2.0.yaml
   cp .env .env.0.2.0
   cp -R config config.0.2.0
   ```

3. **Check your settings.** 0.2.0 starts with the settings below; in 0.3.0 the service that reads
   them exits at start and its log names the problem.

   | Setting | Message |
   | --- | --- |
   | `airflow.cfg` that Python's `ConfigParser` rejects, such as the same option twice in one section | `cannot parse .../airflow.cfg` |
   | A `_cmd` setting whose command fails, such as `[core] fernet_key_cmd` | `fernet_key_cmd exited with ...` |
   | `[database] sql_alchemy_engine_args` that cannot be used | `invalid database settings` |
   | An executor other than `CeleryExecutor` or `LocalExecutor` | `has no native implementation` |
   | A Celery broker that is not Redis | `unsupported Celery broker scheme` |

   0.3.0 also adds TLS for Postgres. If your database URL sets `sslmode`, read TLS-01 to TLS-05 in
   [`FUNCTIONAL_GAPS.md`](FUNCTIONAL_GAPS.md).

### Dynamic task mapping

No mapped task (`.expand()`) runs on 0.2.0, over a list or over an XCom result. It fails with
`can't resolve task-mapping argument without expanding`. It works on 0.3.0. A run that is still
waiting on the task before the mapped one continues after the upgrade. To run a failed one again,
clear its failed tasks on 0.3.0.

### If you set `LocalExecutor`

0.2.0 has no `LocalExecutor`: with that setting it still sends tasks to Celery, so they need the
worker. Without a worker they stay `queued`; after the upgrade, 0.3.0 ran them about 5 minutes
later.

On 0.3.0 the scheduler runs the tasks. The compose file gives it 5 minutes to finish them on
`docker compose stop` or `down`, and stops it before the API server. Raise `stop_grace_period` above
your longest task. If you keep your own compose file, add both: `stop_grace_period` on
`airflow-scheduler`, and a `depends_on` for a healthy `airflow-apiserver`.

### Upgrade

Replace the compose file together with the image. Apply your own changes to the new file again.

```bash
curl -Lfo docker-compose.yaml 'https://raw.githubusercontent.com/rodrigomcoelho/airflow-rust/v0.3.0/docker-compose.yaml'
# remove AIRFLOW_IMAGE_NAME from .env, if you set it
docker compose up airflow-init   # must exit with code 0
docker compose up -d
docker compose ps                # wait until the services are healthy
```

Then unpause your Dags.

On 0.3.0, a later `docker compose up -d` that recreates the services still fails the tasks that are
running, because the old API server is removed before they finish. Stop the services that run tasks
first: `docker compose stop airflow-scheduler airflow-worker`.

In the compose file of the releases after 0.3.0, `up -d` that replaces the API server first stops the
scheduler and the worker and waits for their tasks, because their `depends_on` for
`airflow-apiserver` sets `restart: true`. This needs a recent Compose: it worked on 2.32.0, 2.40.3,
5.1.3 and 5.8.1, and the running task still failed on 2.27.0. A task that runs longer than
`stop_grace_period` is still killed. If you keep your own compose file, add it too. With an older
Compose, keep stopping them yourself first.

Do not keep the 0.2.0 compose file with the 0.3.0 image. The services start and look healthy, but
the worker and the scheduler get 10 seconds instead of 5 minutes to finish their tasks on a stop, and the API server
has no `RUST_API_BACKFILL_CHILD`, so a manual run with a `logical_date` of a Dag with a plugin
timetable answers 501.

### Roll back to 0.2.0

The database schema revision is the same in both versions, so 0.2.0 can run on the database that
0.3.0 used.

1. Pause your Dags and **wait until no task is queued or running**. Do not wait for the runs to
   finish: a paused run gets no new tasks and stays `running` until you unpause its Dag. Two kinds
   of task stay `queued` on 0.2.0. If this happens, mark the Dag run as failed. To avoid it for a
   mapped task, let its run finish before you pause the Dag.
   - A mapped task instance that 0.3.0 created, also a deferred one. The worker logs
     `regional task instances are not ported`.
   - The retry of a task that was killed while running, after the heartbeat timeout. The API server
     logs `error occurred while decoding column "unixname"`. 0.2.0 does this also without an
     upgrade.
2. Restore the old files and restart. This replaces your current `docker-compose.yaml` and `.env`.
   With `LocalExecutor`, note that 0.2.0 needs the Celery worker.

   ```bash
   docker compose stop              # the 0.3.0 worker finishes its running tasks first
   cp docker-compose.0.2.0.yaml docker-compose.yaml
   cp .env.0.2.0 .env
   docker compose up -d
   ```

3. Unpause your Dags.

If the data is wrong after that, restore the dump. **This deletes everything written after the
backup**, including run history.

```bash
docker compose down              # no -v: the database volume must stay
docker compose up -d --wait postgres
docker compose exec -T postgres sh -c 'dropdb -U airflow airflow && createdb -U airflow airflow'
docker compose exec -T postgres pg_restore -U airflow -d airflow < airflow-0.2.0.dump
docker compose up -d
```

The dump was taken with your Dags paused, so unpause them.

Mapped tasks fail again after a rollback (see above).

### What was tested

On 2026-12-28, with the published 0.2.0 compose file and image and images built from `main`:

- arm64, `main` at 6432925d: upgrade with a running task and two deferred tasks, the old compose
  file with the new image, rollback without restoring the database, and restore of the dump.
  Connections, variables, pools, users, `airflow.cfg`, run history and task logs were kept.
- arm64, `main` at 98a8a1f0: upgrade with mapped tasks waiting on their upstream task; plugins
  (task listener, macro, operator link, operator with its own trigger) and the `common.sql` and
  `http` providers before the upgrade, after it and after a rollback; `LocalExecutor`.
- amd64, `main` at 98a8a1f0: upgrade with running and deferred tasks, rollback without restore, and
  restore of the dump.

On both versions, a Dag with a timetable from a plugin gets no scheduled runs, and Dag run listener
hooks (`on_dag_run_success` and the others) are not called by the scheduler.

Not tested: TLS, an external database, other custom providers, the FAB screens in the browser, a
long soak, and the published 0.3.0 image.
