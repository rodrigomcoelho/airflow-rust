# Native scheduler: functional inventory (SC1, 2026-12-22)

Primary source: Apache Airflow 3.4.1 (`models/dagrun.py`, `jobs/scheduler_job_runner.py`,
`ti_deps/deps/`). The Rust scheduler lives in `crates/airflow-scheduler` (`port.rs` = loop and
critical section; `schedule.rs` = per-run decision; `state.rs` = Dag facts and the pure matrix;
`dag_cache.rs` = bounded cache of facts).

Legend: **ported** = 3.4.1 behaviour implemented with a gate; **partial** = common path
implemented, edge documented; **fallback** = Rust keeps the old behaviour and warns;
**out of v1** = not part of the native scheduler scope.

## Inventory

| item | reference | status | gate |
|---|---|---|---|
| `job` row, heartbeat, `complete_execution` | `jobs/job.py:283-302,411-424` | ported | canary, `harness/scheduler/run.sh` |
| scheduled-run creation + `calculate_dagrun_date_fields` | `SJR:3264-3452` | ported; a plugin timetable is answered by the timetable child (ADR-129). Without the child, or when it fails, the Dag gets no run (logged) and is left out of the due selection for 60 s | `harness/scheduler/scheduled-run.sh`; ignored DB test `due_dags` |
| `_start_queued_dagruns` (max_active_runs per Dag/backfill) | `SJR:3179-3273` | ported | `harness/scheduler/run.sh` |
| `dagrun_timeout` | `SJR:3330-3360` | ported (SC1) | `harness/scheduler/core-state.sh` |
| `get_running_dag_runs_to_examine` (config limit, `run_after`, paused/stale) | `DR:795-838` | ported (SC1) | `airflow-scheduler` unit |
| per-`dag_run` lock (`FOR UPDATE SKIP LOCKED`) + state-checked writes | `SJR:3300-3400` | ported (SC1) | unit, DB test (`AIRFLOW_SCHEDULER_DSN`: two mapped rows, only the one that was read changes) |
| `update_state`: effective leaves (teardown/`on_failure_fail_dagrun`/removed) | `DR:1231-1262,1310-1500` | ported (SC1) | `state.rs` unit |
| deadlock (`all_tasks_deadlocked`) | `DR:1425-1480` | ported (SC1) | `state.rs` unit |
| `task_instance_scheduling_decisions` / `_get_ready_tis` | `DR:1506-1544,1745-1865` | partial (SC1) | `core-state.sh` |
| identity by `(task_id, region_index)` (map index) | `TI` PK | ported (SC1) | DB test (`AIRFLOW_SCHEDULER_DSN`) |
| TIs marked `removed` when the task leaves the Dag | `DR:1506-1530` | ported (SC1) | no own gate |
| `PrevDagrunDep` (depends_on_past / wait_for_downstream) in <=1 query per run | `prev_dagrun_dep.py` | ported (SC1) | `core-state.sh` (3 runs), unit |
| setup constraint + teardown scope | `trigger_rule_dep.py:700-780` | ported (SC1) | `state.rs` unit (setup); teardown scope in `core-state.sh` |
| `NotPreviouslySkippedDep` (`skipmixin_key` XComs, <=1 query per run) | `not_previously_skipped_dep.py` | ported for unmapped parents (SC1); mapped parents are SC2 | `state.rs` unit |
| `ReadyToRescheduleDep` | `ready_to_reschedule.py` | ported | `harness/scheduler/reschedule.sh` |
| `retry_at` persisted | `DR:1782-1791` | ported | canary |
| `schedule_tis`: write by id with a state CAS (one query per TI, no chunk) | `DR:2687-2800` | ported (SC1) | DB test (`AIRFLOW_SCHEDULER_DSN`) |
| `EmptyOperator` fast path (success directly, no worker) | `DR:2796-2810` | ported (SC1) | unit + harness |
| `start_from_trigger` | `DR:2719-2760`, `TI:2687-2764` | ported: the scheduler creates the trigger row and defers the TI (own module `start_from_trigger.rs`, one call site in `schedule_tis`); a task whose args are present but unreadable gets a `dag_warning` and is not started | `harness/scheduler/start-from-trigger.sh`; ignored DB test `start_from_trigger_db` (`AIRFLOW_SCHEDULER_DSN`) |
| `fail_fast` / `max_consecutive_failed_dag_runs` | `DR:1440-1470` | `max_consecutive` ported: a task-failure run pauses the Dag after N failed runs (`auto_pause.rs`); `fail_fast` writes a warning until PR3 | DB test (`AIRFLOW_SCHEDULER_DSN`), `scheduler/auto-pause` |
| `_are_premature_tis` | `DR:1867-1884` | ported on the common path: retry, reschedule and live states count as runnable | `core-state.sh` |
| `expansion` of mapped tasks / regions / loops | `DR:1755-1850` | partial (SC2, ADR-127): a `-1` placeholder expands when ready (zero length → skipped, N → promoted + created above the current max, extras removed, archived attempts deleted, region-scoped); the length is `xcom_v2.mapped_length` (mapped producer = its XCom row count, map/zip/concat combined); unknown length → `upstream_failed` + log; loops keep their placeholder with a warning (SC5) | `harness/scheduler/mapped.sh` (success, failing instance, zero length, runtime expansions) |
| `_revise_map_indexes_if_mapped` | `DR:2575-2680` | ported (SC2): once per `(task_id, region_id)` in a pass, an already expanded length is re-read; indexes past it become `removed` (never restored here: that is the integrity check) and a removed instance is not scheduled in the same pass; missing indexes are created with `get_last_try_numbers` try numbers and `max_tries = task.retries + try_number` from the serialized task definition. Region-dependent length (a mapped producer that is itself in a mapped region) is NOT revised: the port resolves one length per task per pass (`MappedPass::ti_count(task_id)`), so a task whose producer runs in a mapped region keeps its previous length and is left untouched here; concrete effect: a stale mapped index can remain active/schedulable until a later reconcile. Known limit, out of scope for this PR. | DB test (`AIRFLOW_SCHEDULER_DSN`) |
| per-index dependencies inside a mapped task group (`b[1]` depends only on `a[1]`) | `TI` `_get_relevant_map_indexes`, `taskinstance.py:3558-3651` | missing: the upstream aggregation is per task, so one failed `a[0]` fails every `b`; a mapped producer that shares the group is left unresolved (`upstream_failed` + log) | ADR-127 |
| Dag and task callbacks | `DR:1607-1650`, `SJR:4120-4170` | ported | `harness/scheduler/callbacks.sh`, `task-callbacks.sh` |
| orphan adoption/reset, stuck queued, trigger timeout, HITL sweep, draining | `SJR:3465-3990` | ported | `drain.sh`, `heartbeat.sh`, `reschedule.sh` |
| pool + `core.parallelism` + `max_active_tasks` + advisory lock 2 | `SJR:690-1233` | ported (SC3: `sum(pool_slots)` occupancy, `include_deferred`, unlimited pools, starvation loop, `max_active_tasks` per run, `max_active_tis_per_dag`/`max_active_tis_per_dagrun` from the run Dag version, paused Dag and non-running run filters, `SKIP LOCKED`, one batch update; `core.parallelism` counts the slots of this scheduler job (`queued_by_job_id`): after a restart the instances of the old job count for it until the orphan adoption hands them over, like 3.4.1 whose new executor also starts empty) | `harness/scheduler/run.sh`, `harness/scheduler/task-limits.sh` |
| `_verify_integrity_if_dag_changed` (move unfinished TIs to the latest version, restore a `removed` TI whose task came back) | `SJR` after `DR:791` | ported for plain tasks: the run's unfinished instances move to the new version, new tasks get instances and a `removed` instance is restored; the mapped-instance revision waits for SC2 (#277) | DB test (`AIRFLOW_SCHEDULER_DSN`), `scheduler/dag-changed` |
| run pinned to its own Dag version (`bundle_version`/`created_dag_version_id`) | `SJR:3300-3420` | ported: `get_dag_for_run` resolves `created_dag_version_id` when the run has a bundle version, and a pinned run never verifies integrity | DB test (`AIRFLOW_SCHEDULER_DSN`) |
| `_set_exceeds_max_active_runs` on timeout/limit | `SJR:3345-3350` | out of v1 for timeouts; the run-creation call is ported (SC4) | named diff |
| asset-triggered runs: readiness of the queued events, `_create_dag_runs_asset_triggered`, consumed `dagrun_asset_event`, backlog requeue | `models/dag.py:720-863`, `SJR:3012-3158` | ported (SC4) | `harness/scheduler/asset-runs.sh` |
| partitioned asset runs: pending APDRs, stale rollup fingerprints, wait policy/rollup status, partition date, `created_dag_run_id` | `SJR:2284-2435,2437-2690` | ported (SC4b); an APDR whose mapper only the Python side can build stays pending (one `asset partition pending` `dag_warning`): after a switch from the Python scheduler, 500 such rows fill the FIFO cap and block newer ones, where 3.4.1 would run them | `harness/scheduler/asset-runs.sh`, `crates/airflow-scheduler/tests/asset_partitioning.rs`, `crates/airflow-scheduler/tests/asset_partitioning_edges.rs` |
| `AssetPartitionWaitMonitor` (`[scheduler] pending_partitioned_dag_run_timeout` advisory `asset partition pending` warnings) | `jobs/asset_partition_warnings.py`, `SJR:2043` | not ported: the config defaults to empty, so the reference monitor is a no-op by default | listed difference |
| asset-gated scheduled runs (`AssetAndTimeSchedule`): re-evaluation under the queued-row locks, consumed events | `SJR:2819-2871,2887-3010` | ported (SC4) | `harness/scheduler/asset-runs.sh` |
| `_update_asset_orphanage` (`asset_active`, name/URI conflicts, `dag_warning`, state-store cleanup) | `SJR:4284-4430` | ported (SC4) | `harness/scheduler/asset-runs.sh` |
| statsd metrics (`dagrun.*`, `scheduler.*`, `dag.auto_paused`) | `SJR:1955-2015`, `DR:1079` | out of v1 | named diff |
| backfill, partitions, deadlines, HITL, multi-team | various | partial / out of v1 | docs/MAP.md |

Asset run creation keeps 3.4.1's single transaction per scheduler pass (the `dag` rows stay
locked until it commits), but wraps each Dag in a savepoint: a Dag that fails is logged with its
`dag_id` and rolled back alone instead of aborting every run of the pass. That is a deliberate
difference from the reference, which has no savepoint.

## Dag cache (ADR-033)

`dag_cache.rs` keeps only the parsed facts (`DagFacts`: order, edges, per-task flags, leaves,
setup/teardown scopes) - never the `serialized_dag` document. `serialized_dag` keeps one row per
Dag version, so every read goes through `latest_dag_version`/`dag_version_document` (ordered by
`dag_version.version_number`, the document by the version id just found) and the cache reconcile
through `latest_dag_versions` (`distinct on (dag_id)`); a run is still not pinned to its own
version (listed difference above). Entries are bounded (LRU,
`[scheduler] dag_cache_size`, default 512 as in 3.4.1, 0 for no limit; `dag_cache_ttl` is not
applied) and reconciled by `(dag_version_id, dag_hash)`: an
in-place rewrite of the same `dag_version_id` (while no TI is pinned to it) or a vanished Dag
drops the entry and it is parsed again on the next use. `dag_facts` always reads the small
metadata row and transfers the document only on a miss, on the run transaction's connection.
With 1000 Dags and the default bound the process holds 512 fact sets; the test
`the_cache_stays_bounded_with_1000_dags` prints the measured process RSS (`ps`) as evidence
(it is not an asserted limit).

## Warnings

The Rust scheduler writes a durable warning when it runs a feature it does not support:

- `warning_type = 'scheduler unsupported feature'` in `dag_warning`;
- the message starts with `Rust scheduler:` and points at
  `docs/FUNCTIONAL_GAPS_SCHEDULER.md#<feature>`.

The dag-processor reconciles only the four types it produces itself
(`airflow-dagproc/src/store.rs::WARNING_TYPES`), so a Dag reparse does not delete the warning
(DB test in `airflow-dagproc`, `AIRFLOW_DAGPROC_DSN`). The reference (Python) dag-processor does
delete warning types it does not produce on a reparse, so the survival holds for the native
dag-processor, not for the reference stack (the harness therefore does not check it).

### Going back to the reference scheduler

Nothing in the scheduler's normal state depends on the warning, but to leave the database the way
the reference scheduler expects, delete the Rust warnings before starting the original daemon:

```sql
delete from dag_warning where warning_type = 'scheduler unsupported feature';
```

If a run is stuck half-way through `start_from_trigger`, its TIs stay `scheduled`/`queued`, as
the reference scheduler would also leave them; no extra table is used.
