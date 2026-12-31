# Where Python still runs

Checked against the code of `origin/main` `7f03c1c4` (2026-12-26), process table and CLI list read
again at `efc8fc2a`; no process was observed at run time. The goal: Python runs only user code (the top-level import of a Dag file, operator
`execute()` and callbacks, trigger `run()`, plugins and providers). Everything else listed here is
still to be ported. Missing behaviour is in [FUNCTIONAL_GAPS.md](FUNCTIONAL_GAPS.md).

## Processes

| Python process | Started by | When | What is not user code |
|---|---|---|---|
| Original api-server (`python3.13 -m airflow api-server`) | Rust api-server (`original.rs`, `RUST_ORIGINAL_COMMAND`) | always, at start | every request proxied to it (below) |
| `dagproc_child.py` | dag processor (`RUST_DAGPROC_CHILD`) | parsing, callbacks, provider bundle refresh; next runs only for plugin timetables; discovery only with a custom `might_contain_dag_callable` | the Airflow runtime around the Dag import |
| `worker_zygote.py` + Airflow task runner | worker supervisor, also under `LocalExecutor` | one warm process per worker, one fork per task | Airflow's task runner |
| `worker_bridge.py` | worker | instead of the supervisor, see below | the whole task supervisor |
| `triggerer_runner.py` | triggerer | one runner hosting many triggers | decrypting and the event protocol around `run()` |
| `executor_callback_child.py` | scheduler | one per executor callback | loading and framing around the callback |
| `ti_mutation_child.py` | scheduler, api-server, execution server | a probe at start, even with no hook; it stays alive only if a `task_instance_mutation_hook` exists | the probe |
| `secrets_child.py` | execution routes | only with a `[secrets] backend` | the request protocol |
| `metadata_child.py` | api-server (`RUST_API_METADATA_CHILD`) | a snapshot at start; a child per connection test, and per bundle view URL whose template needs more of `str.format` than plain fields and `{name:.N}` | config values, FAB login settings read from the Flask app, and that URL formatting |
| `extra_links_child.py` | api-server (`RUST_API_CHILD`) | plugin links, or a custom `xcom_backend` | the framing around `get_links` |
| `listener_child.py` | api-server, scheduler (`RUST_API_LISTENER_CHILD`) | only when a plugin registers a listener; one warm process, started at the first hook. The scheduler first asks a child that exits whether a plugin implements a Dag run hook, at the first run it starts or finishes | the framing around the listeners |
| `backfill_timetable_child.py` | api-server, execution server, scheduler (`RUST_API_BACKFILL_CHILD`) | backfill, a manual run with a `logical_date`, or a scheduled run of a plugin timetable; one child per request, except in the scheduler: one warm process, started at the first such run | nothing beyond decoding the timetable |

`metadata_reference_child.py` is also copied into the image, only for A/B comparison. The optional
`flower` compose profile is a Python process. Compose healthchecks and `airflow-init` use the
native binaries.

A custom `PartitionMapper` class is user code; the native asset path does not run it (EX-27).

### Worker: when the Python bridge replaces the supervisor

`detect_legacy_reason` in `crates/airflow-worker/src/supervisor.rs`: `RUST_WORKER_SUPERVISOR=python`
(or `legacy`), `[logging] remote_logging`, `logging_config_class` or `secret_mask_adapter`,
`[sdk] coordinators` or `queue_to_coordinator`, `[core] execute_tasks_new_python_interpreter`,
`[traces] otel_on`. The worker prints the reason at start.

## Requests proxied to the original api-server

The router is `crates/airflow-api-server/src/units/mod.rs`. A request reaches Python when:

- the auth manager is one Rust cannot authorize for: every route;
- `[core] multi_team` is on: most data routes (all of them with a manager other than
  SimpleAuthManager);
- the route or method has no native handler (for example
  `connections/enqueue-test`), including the router catch-all;
- a list request carries a query parameter the native answer does not apply;
- a handler meets a shape it does not support and defers;
- a clear (REST API and Rust UI) selects mapped or loop task instances, `task_instance_ids` or a
  `task_group_id`, or resolves `run_on_latest_version` to true, dry run included;
- a task instance or task group state patch asks for `include_future`/`include_past`, names a region,
  or targets a Dag with a loop (bulk patch: `include_future`/`include_past` only). The Rust UI sends
  these clears and single patches through the REST route;
- a plugin registers a listener and `RUST_API_LISTENER_CHILD` is unset (bulk Dag Run and Task
  Instance writes, asset events), or an asset event names a `partition_key` while a custom
  partition mapper is registered;
- the FAB users/roles/permissions API meets a FAB configuration the native login does not support,
  `auth_role_public`, or a password hash method other than scrypt;
- `AIRFLOW__RUST_UI__MODE=react` (the React UI and its `/ui` data routes);
- a `RUST_ORIGINAL_UNIT_*=original` switch is set.

Plugin listeners of API writes run in `listener_child.py`, after the commit and before the
response. A listener's changes to the object it was given are committed and show in the response,
and its errors are only logged, as in 3.4.1. Unlike 3.4.1, which calls them before its commit:

- another connection already sees the new values, and an earlier entity of a bulk request is
  committed;
- a listener's changes are a second transaction: if it fails, the request still succeeds (3.4.1
  answers an error and writes nothing), and a server that dies in between loses the hook;
- a listener that writes the notified rows on its own session succeeds (3.4.1 waits on its own
  lock);
- one child runs the hooks of one request at a time, apart from the serving process, so a
  listener's in-memory state is not shared with other plugin code; a hook is abandoned after 120 s, so a listener
  that calls this API back to fire another hook waits that long.

The scheduler calls `on_dag_run_running`, `on_dag_run_success` and `on_dag_run_failed` through the
same script, with the same `msg` as 3.4.1 and the same differences: the calls come after the commit,
and what a listener changes on the run is a second transaction.

`RUST_FALLBACK_LOG` records each proxied request and each CLI fallback, not child processes.

## CLI

The native `airflow` handles `version`, `config list`/`get-value`, `dags list`, `pools`,
`variables`, `connections`, `jobs check`, `users create`/`list`/`delete`, `db migrate`/`check`/
`check-migrations`/`reset`/`shell`, `scheduler`, `triggerer`, `dag-processor` and `celery worker`,
not in every shape. Anything else runs `python3.13 -m airflow` in the image (`AIRFLOW_PYTHON`
overrides it), or `scripts/run-original-cli.sh` in a host checkout.

## Porting order (proposed, efforts not estimated)

1. Proxied routes without a native handler, then the rest of the proxy, then drop the Python
   api-server.
2. The CLI fallback.
3. Airflow's task runner in the worker, then the legacy bridge (remote logging, OpenTelemetry).
4. The dag processor and triggerer children, down to the user code.
5. FAB login settings in the metadata child; skip the mutation hook probe when no hook can exist.
