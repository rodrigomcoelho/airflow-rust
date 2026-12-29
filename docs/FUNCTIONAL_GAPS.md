# Functional gaps: Airflow 3.4.1 vs the Rust stack

What is still missing, checked against the code of `origin/main` `7f03c1c4` (2026-12-26) by
reading and searching the source. No stack or harness run was made for this list. Closed rows are
not kept here (see the git history). Scheduler internals have their own inventory in
[FUNCTIONAL_GAPS_SCHEDULER.md](FUNCTIONAL_GAPS_SCHEDULER.md); where Python still runs is in
[PYTHON_FALLBACKS.md](PYTHON_FALLBACKS.md). Row ids are stable, so there are holes in the numbering.

Severity: `wrong` (different result), `ignored` (setting or behaviour silently without effect),
`missing` (feature refused or absent), `cosmetic`.

## Proxied routes (`crates/airflow-api-server`)

| ID | Missing compared with 3.4.1 | Severity |
|---|---|---|
| PX-01 | A proxied request on which the Python child stays silent for more than 300 s is cut (the reference has no limit): for example a long-polling plugin app, or `.../wait` with `interval` above 300 while its native unit is off | wrong |

## UI (`crates/airflow-ui`)

| ID | Missing compared with 3.4.1 | Severity |
|---|---|---|
| UI-01 | A React plugin is mounted in its own `MemoryRouter`: its `Link` and `useNavigate` do not move the real page, and `useParams` does not see the page's route parameters | wrong |
| UI-02 | The plugin host ships Chakra UI 3.37.0 and React Router 7.18.5; 3.4.1 declares `~3.38.0` and `^7.18.7` | cosmetic |
| UI-03 | No test mounts a plugin in the host: CI only imports the module in a browser | missing |

## Execution API (`crates/airflow-execution`)

| ID | Missing compared with 3.4.1 | Severity |
|---|---|---|
| EX-13 | Only HS512 `jwt_secret`: `jwt_private_key_path`, `trusted_jwks_url`, `jwt_algorithm` and `jwt_kid` are not supported (a warning names the first two at start) | missing |
| EX-15 | The API version header is negotiated, but only some version-dependent behaviour is applied; older Task SDKs mostly get head-shape answers | wrong |
| EX-20 | Execution API clear answers 501 for `run_on_latest_version` / `rerun_with_latest_version` and for mapped and loop selections (the REST API and UI send those to the Python api-server) | missing |
| EX-25 | `previous-successful-dagrun` ignores archived attempts, so an archived attempt gets all-null | cosmetic |
| EX-27 | A custom `PartitionMapper` class, or a `strftime`/`strptime` directive the port lacks, records the asset event but does not queue that consumer | missing |
| EX-28 | `deferred` without `classpath` answers 400, the reference 422 | cosmetic |
| EX-29 | Loop and nested regions in XCom reads, and regional restarting attempts, answer 501 | missing |
| EX-30 | A manual run with a `logical_date` for a Dag with a plugin timetable answers 501 when `RUST_API_BACKFILL_CHILD` is not set (the shipped compose sets it) | missing |

## Worker and executors (`crates/airflow-worker`, `airflow-executor`)

| ID | Missing compared with 3.4.1 | Severity |
|---|---|---|
| WK-04 | No Celery task or worker events: Flower and event monitors see no worker | missing |
| WK-05 | Remote control answers `ping` and applies `revoke` (without `terminate`); no `shutdown`, `active_queues` or add/cancel consumer | missing |
| WK-06 | Only `ExecuteTask` workloads are decoded (no `ExecuteCallback`) | missing |
| WK-08 | `airflow celery worker` accepts only `-q` and `-n`; any other flag exits 2 | missing |
| WK-09 | Concurrency comes only from `RUST_WORKER_CONCURRENCY` (default 16); `[celery] worker_concurrency`, `worker_autoscale`, pool and umask options are not read | ignored |
| WK-10 | Result backend: only `db+postgresql`; others are named at start and disabled. `flower_*`, `extra_celery_config`, `celery_app_name` and `[celery_result_backend_transport_options]` are not read | missing |
| WK-12 | One Celery or one `LocalExecutor` only: multiple or per-team executors are refused, `executor_config` is ignored, and an unknown task executor is not rejected at parse time | missing |
| WK-13 | No KubernetesExecutor (nor the hybrid Celery/Local Kubernetes ones) | missing |
| WK-14 | The worker starts no log server (`worker_log_server_port`) | missing |
| WK-16 | `[workers] state_store_backend`, `missing_dag_retries` and `missing_dag_retry_delay` are not read by Rust | ignored |
| WK-20 | Executor callbacks run on the scheduler host, not on workers | wrong |
| WK-21 | The warm worker process imports Airflow's Dag parsing modules before plugins load: a plugin that changes the environment or patches a module at load time does not affect what those imports already read | wrong |

## Plugins in the scheduler (`crates/airflow-scheduler`)

| ID | Missing compared with 3.4.1 | Severity |
|---|---|---|
| PL-03 | A plugin timetable gets no scheduled runs when `RUST_API_BACKFILL_CHILD` is not set on the scheduler (the shipped compose sets it) | missing |
| PL-04 | Dag run listener hooks are not called by the scheduler when `RUST_API_LISTENER_CHILD` is not set on it (the shipped compose sets it) | ignored |

## Triggerer (`crates/airflow-triggerer`)

| ID | Missing compared with 3.4.1 | Severity |
|---|---|---|
| TR-03 | No shared trigger streams; `shared_stream_*` options are not read | missing |
| TR-04 | `GetPreviousTI` and the HITL messages from a trigger are answered with an error | missing |
| TR-08 | No remote log upload for trigger logs | missing |
| TR-10 | No triggerer metrics | cosmetic |

## Dag processor (`crates/airflow-dagproc`)

| ID | Missing compared with 3.4.1 | Severity |
|---|---|---|
| DP-02 | Bundle versions are not recorded on Dag versions, and stale bundle versions are not cleaned | missing |
| DP-03 | The job row does not record bundle or team names | cosmetic |
| DP-04 | A file parse timeout creates an import error and stales its Dags; 3.4.1 keeps them | wrong |
| DP-05 | No `parsing_pre_import_modules` and no `file_parsing_sort_mode` | ignored |
| DP-06 | No parse statistics table, `dag_processing.*` metrics or per-file log files | missing |
| DP-07 | Import errors of deleted files stay until the bundle is deactivated; no import error listeners | wrong |
| DP-08 | The multi-team checks on plugin classes and timetables are not ported | missing |
| DP-13 | `--num-runs` counts loop passes, not parses per file | wrong |

## CLI and `db` (`crates/airflow-api-server/src/bin/airflow/`, `crates/airflow-cli`)

Commands and flag shapes that are not native start the Python CLI
([PYTHON_FALLBACKS.md](PYTHON_FALLBACKS.md#cli)). Without a Python installation they fail.

| ID | Missing compared with 3.4.1 | Severity |
|---|---|---|
| CL-02 | `db clean`, `downgrade`, `export-archived`, `drop-archived` and `db-manager` are not native | missing |
| CL-04 | `tasks`, most `dags` subcommands, `assets`, `backfill`, `providers`, `plugins`, `roles`, `teams`, `info`, `config lint/update` and others are not native | missing |
| CL-05 | Several native commands accept only some flags; the rest go to Python | cosmetic |

## Database connection (`crates/airflow-db`)

`sslmode` follows libpq, with the differences below (TLS through `sqlx` and `rustls`).

| ID | Missing compared with 3.4.1 | Severity |
|---|---|---|
| TLS-01 | With a root certificate file, `require`, `verify-ca` and `verify-full` also accept server certificates issued by the system CAs (libpq trusts only the file): `sqlx` adds the file to the system roots and has no option to replace them. With `verify-ca`, which ignores the host name, a certificate any public CA issued for another host passes | wrong |
| TLS-02 | X.509 v1 server certificates are rejected: `require` and the verify modes fail, `prefer` falls back to clear text | missing |
| TLS-03 | `verify-full` needs a subject alternative name; the common name is not used | missing |
| TLS-04 | `allow` uses TLS when the server offers it | wrong |
| TLS-05 | With `prefer` and an unverifiable certificate the connection stays encrypted | cosmetic |

The shared pool reads `[database] sql_alchemy_pool_enabled`, `sql_alchemy_pool_size`,
`sql_alchemy_max_overflow`, `sql_alchemy_pool_recycle` and `sql_alchemy_pool_pre_ping`. From
`sql_alchemy_engine_args` it applies `pool_timeout`.

| ID | Difference from 3.4.1 | Severity |
|---|---|---|
| POOL-01 | Connections above `sql_alchemy_pool_size` are closed after 10 idle minutes, not as soon as they are returned | cosmetic |
| POOL-02 | "No limit" (`sql_alchemy_pool_size = 0`, `sql_alchemy_max_overflow = -1`, pooling disabled) means 1000 connections per process | cosmetic |
| POOL-03 | `sql_alchemy_engine_args`: `pool_use_lifo`, `client_encoding`, `isolation_level: AUTOCOMMIT` and `execution_options` other than `isolation_level` are accepted, logged and not applied (the sqlx idle queue is FIFO; the Rust code needs UTF-8 and real transactions) | ignored |
| POOL-07 | `sql_alchemy_engine_args` keys that only act inside Python (`insertmanyvalues_page_size`, `use_insertmanyvalues`, `executemany_mode`, `executemany_batch_page_size`, `json_serializer`, `json_deserializer`, `paramstyle`, `plugins`, `query_cache_size`, `hide_parameters`, `echo_pool`, `logging_name` and the other dialect options) are logged and not applied, and their values are not checked; `pool_reset_on_return` changes nothing because every transaction is ended by the code that opened it | cosmetic |
| POOL-08 | `echo` prints the statements of the shared pool to stderr in the sqlx format, without parameters or BEGIN/COMMIT; Airflow prints to stdout | cosmetic |
| POOL-06 | `pool_timeout` also covers opening a connection and is at least 1 s; `sql_alchemy_engine_args` applies to the Execution API too (3.4.1 gives its async engine none) | cosmetic |
| POOL-04 | An invalid pool value stops the process at its first database access, not at import time | cosmetic |

## Configuration options Rust does not read

| ID | Options | Effect |
|---|---|---|
| CFG-01 | `[celery]` worker, Flower, extra-config options (WK-09, WK-10) and `sync_parallelism` | ignored |
| CFG-03 | `[kubernetes_executor]`, `kubernetes_queue` | no Kubernetes executor |
| CFG-08 | `[logging] celery_logging_level`, `json_logs`, `task_logs_to_stdout`, `task_log_prefix_template`, `log_formatter_class` | ignored |
| CFG-09 | `[triggerer] shared_stream_*` | ignored |
| CFG-11 | `[dag_processor] file_parsing_sort_mode`, `print_stats_interval`, `parsing_pre_import_modules`, `stale_bundle_cleanup_*`, `dag_version_inflation_check_level` | ignored |
| CFG-13 | `[logging] dag_processor_log_target`, `dag_processor_log_format`, `dag_processor_child_process_log_directory` | logs go to stdout/stderr only |
| CFG-15 | `[api] workers`, `worker_timeout`, `worker_refresh_*` (one Rust process) | ignored |
| CFG-16 | `airflow.cfg`: error texts differ from the reference's tracebacks | cosmetic |
| EX-C1 | `[execution_api] otel_trace_propagation` | ignored |
| EX-C3 | `[secrets] use_cache`, `cache_ttl_seconds` | ignored |
| EX-C4 | `[state_store] backend`, `state_cleanup_batch_size` | custom store not used |
