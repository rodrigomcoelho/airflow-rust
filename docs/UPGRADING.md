# Upgrading and rolling back

## 0.2.0 to 0.3.0

These steps are for the Docker Compose stack of the [quick start](../README.md#quick-start).

### Before you start

1. **Back up** the database and your files. The dump restores the state of this moment.

   ```bash
   docker compose exec -T postgres pg_dump -U airflow -Fc airflow > airflow-0.2.0.dump
   cp docker-compose.yaml docker-compose.0.2.0.yaml
   cp .env .env.0.2.0
   cp -R config config.0.2.0
   ```

2. **Pause your Dags and wait until no task is queued or running.** Deferred tasks can stay: they
   continue after the upgrade. A 0.2.0 worker does not stop on SIGTERM, so Docker kills it after
   10 seconds. A task killed this way is marked failed only after the heartbeat timeout (5 minutes
   by default) and runs again only if it has retries.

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

Do not keep the 0.2.0 compose file with the 0.3.0 image. The services start and look healthy, but
the worker gets 10 seconds instead of 5 minutes to finish its tasks on a stop, and the API server
has no `RUST_API_BACKFILL_CHILD`, so a manual run with a `logical_date` of a Dag with a plugin
timetable answers 501.

### Roll back to 0.2.0

The database schema revision is the same in both versions, so 0.2.0 can run on the database that
0.3.0 used.

1. Pause your Dags and **wait until every Dag run has finished**, apart from runs that only wait on
   a deferred task. 0.2.0 cannot run mapped task instances that 0.3.0 created: they stay `queued`
   and the worker logs `regional task instances are not ported`. If this happens, mark the Dag run
   as failed.
2. Restore the old files and restart. This replaces your current `docker-compose.yaml` and `.env`.

   ```bash
   docker compose stop              # the 0.3.0 worker finishes its running tasks first
   cp docker-compose.0.2.0.yaml docker-compose.yaml
   cp .env.0.2.0 .env
   docker compose up -d
   ```

If the data is wrong after that, restore the dump. **This deletes everything written after the
backup**, including run history.

```bash
docker compose down              # no -v: the database volume must stay
docker compose up -d --wait postgres
docker compose exec -T postgres sh -c 'dropdb -U airflow airflow && createdb -U airflow airflow'
docker compose exec -T postgres pg_restore -U airflow -d airflow < airflow-0.2.0.dump
docker compose up -d
```

Mapped tasks over an XCom result (`task.expand(x=upstream())`) fail on 0.2.0 with
`can't resolve task-mapping argument without expanding`. They work on 0.3.0 and fail again after a
rollback.

### What was tested

On 2026-12-28, on arm64, with the published 0.2.0 compose file and image and an image built from
`main` at 6432925d: upgrade with a running task and two deferred tasks, the old compose file with
the new image, rollback without restoring the database, and restore of the dump. Connections,
variables, pools, users, `airflow.cfg`, run history and task logs were kept.

Not tested: amd64, the `LocalExecutor`, plugins, custom providers, TLS, an external database, the
FAB screens in the browser, and the published 0.3.0 image.
