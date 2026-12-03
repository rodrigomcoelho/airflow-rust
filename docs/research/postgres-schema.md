# PostgreSQL schema and migration chain — Airflow 3.4.0

Reference: `reference/airflow` @ `619a787ac81e8b7c8a9102fc78e3f0b00625d04e` (3.4.0). Live stack:
`docker compose -p airflow-original`, PostgreSQL 16.16, database `airflow`. Every "live" statement
below was observed with `psql`/`pg_dump` against that stack; commands are quoted inline.

Path convention: `models/…`, `utils/…`, `jobs/…`, `cli/…`, `api_fastapi/…`, `migrations/…`, `settings.py`
are under `airflow-core/src/airflow/`; `providers/…`, `scripts/…`, `.github/…` are from the reference
root; `compose.reference.yaml` is from this repo's root (the stack definition, not upstream).

Measured totals on the live DB (single query over `pg_tables` / `pg_indexes` / `pg_constraint` /
`information_schema.columns`): 75 tables, 540 columns, 193 index objects (75 back primary keys, 35
back unique constraints, 82 standalone, 4 partial), 75 PKs, 35 UQs, 77 FKs, **4 CHECK constraints**,
32 sequences.

## 1. Inventory by owner

| group | n | tables |
|---|---|---|
| core | 59 | asset, asset_active, asset_alias, asset_alias_asset, asset_alias_asset_event, asset_dag_run_queue, asset_event, asset_partition_dag_run, asset_state_store, asset_watcher, backfill, backfill_dag_run, callback, connection, connection_test_request, dag, dag_bundle, dag_bundle_team, dag_code, dag_favorite, dag_owner_attributes, dag_priority_parsing_request, dag_run, dag_run_note, dag_schedule_asset_alias_reference, dag_schedule_asset_name_reference, dag_schedule_asset_reference, dag_schedule_asset_uri_reference, dag_tag, dag_version, dag_warning, dagrun_asset_event, deadline, deadline_alert, dynamic_region, hitl_detail, import_error, job, job_team, legacy_task_data_owner, log, log_template, partitioned_asset_key_log, revoked_token, rtif_v1, rtif_v2, serialized_dag, slot_pool, task_inlet_asset_reference, task_instance, task_instance_note, task_outlet_asset_reference, task_reschedule, task_state_store, team, trigger, variable, xcom_v1, xcom_v2 |
| FAB (`ab_*`) | 11 | ab_group, ab_group_role, ab_permission, ab_permission_view, ab_permission_view_role, ab_register_user, ab_role, ab_user, ab_user_group, ab_user_role, ab_view_menu |
| FAB session | 1 | session |
| alembic | 2 | alembic_version (`b4f1a7d2c903`), alembic_version_fab (`02ca36b0235b`) |
| celery result backend | 2 | celery_taskmeta, celery_tasksetmeta |

Ownership is not encoded in the DB: every table has owner `airflow`, schema `public`
(`pg_dump` header). The split above is by creating code: `airflow-core/src/airflow/models/*`
(`models/base.py:48` metadata), `providers/fab/.../auth_manager/models/*` (imported by the FAB
auth manager), flask-session (`session`), celery (`celery_taskmeta*`).

### Tables the compose touches

Types are the literal `information_schema.columns` values; "Python default" means no SQL default.

| table | columns that matter | keys / FKs / indexes | model |
|---|---|---|---|
| `dag` | PK `dag_id varchar(250)`; `is_paused bool NOT NULL` (Python default from `[core] dags_are_paused_at_creation`); `is_draining bool NOT NULL DEFAULT false`; `is_stale bool NOT NULL` (Python default true); `exceeds_max_non_backfill bool NOT NULL DEFAULT false`; `last_parsed_time timestamptz`; `last_parse_duration double precision`; `fileloc`/`relative_fileloc varchar(2000)`; `bundle_name varchar(250) NOT NULL`; `bundle_version varchar(200)`; `owners varchar(2000)`; `dag_display_name varchar(2000)`; `description text`; `timetable_type varchar(255) NOT NULL`; `timetable_summary text`; `timetable_description varchar(1000)`; `timetable_partitioned`/`periodic`/`asset_gated bool NOT NULL DEFAULT false`; `partition_mapper_info json NOT NULL`; `asset_expression json`; `deadline json`; `allowed_run_types json`; `max_active_tasks int NOT NULL`; `max_active_runs int` (nullable); `max_consecutive_failed_dag_runs int NOT NULL`; `has_task_concurrency_limits bool NOT NULL`; `has_import_errors bool DEFAULT false` (**nullable**); `fail_fast bool NOT NULL DEFAULT false`; six `next_dagrun*` timestamptz/varchar | PK `dag_pkey`; FK `bundle_name`→`dag_bundle(name)`, no ON DELETE; `idx_next_dagrun_create_after`, `idx_dag_is_draining`; CHECK `ck_dag_dag_pause_state_valid = NOT (is_paused AND is_draining)` | `models/dag.py:319,327-332,353,356,362-382,398-399,400-421` |
| `dag_bundle` | PK `name varchar(250)`; `active bool` (**nullable**, Python default true, no server default); `version varchar(200)`; `last_refreshed timestamptz`; `signed_url_template text`; `template_params json` | PK `dag_bundle_pkey`; companion `dag_bundle_team` PK `(dag_bundle_name, team_name)`, both FKs CASCADE, plus **unique** index on `dag_bundle_name` (one team per bundle) | `models/dagbundle.py:66-72`; `models/team.py:52-63` |
| `dag_version` | PK `id uuid` (**client uuid7, no DB default**); `version_number int NOT NULL`; `dag_id varchar(250) NOT NULL`; `bundle_name`/`bundle_version varchar(250)`; `version_data json`; `created_at`/`last_updated timestamptz NOT NULL` | UNIQUE `dag_id_v_name_v_number_unique_constraint (dag_id, version_number)`; FK `dag_id`→`dag` CASCADE | `models/dag_version.py:58-67,89-95` |
| `serialized_dag` | PK `id uuid` (client uuid7); `dag_id varchar(250) NOT NULL`; `data jsonb`; `data_compressed bytea`; `created_at`/`last_updated timestamptz NOT NULL`; `dag_hash varchar(32) NOT NULL` | UNIQUE `serialized_dag_dag_version_id_uq` on `dag_version_id uuid NOT NULL` FK→`dag_version` CASCADE; `idx_serialized_dag_dag_id_created_at (dag_id, created_at)` | `models/serialized_dag.py:306-316,333-338` |
| `dag_run` | PK `id int` (`dag_run_id_seq`); `dag_id varchar(250) NOT NULL` **with no FK to `dag`**; `logical_date timestamptz`; `state varchar(50)` (nullable, Python default `queued`); `run_id varchar(250) NOT NULL`; `run_type varchar(50) NOT NULL`; `triggered_by varchar(50)` (SQLAlchemy `Enum(native_enum=False, length=50)` → plain VARCHAR, **no CHECK**); `triggering_user_name varchar(512)`; `conf jsonb`; `run_after timestamptz NOT NULL` (**Python default only**); `created_at`/`updated_at timestamptz`; `clear_number int NOT NULL DEFAULT 0`; `context_carrier jsonb`; `partition_key varchar(250)`; `partition_date timestamptz` | UNIQUE `(dag_id, run_id)` and `(dag_id, logical_date)` (the latter real although the column is nullable); FK `created_dag_version_id`→`dag_version` SET NULL, `backfill_id`→`backfill`, `log_template_id`→`log_template`; indexes `dag_id_state`, `idx_dag_run_dag_id`, `idx_dag_run_run_after`, `idx_dag_run_created_dag_version_id` + two **partial** `idx_dag_run_queued_dags`/`idx_dag_run_running_dags` on `(state, dag_id)` with predicate `state = 'queued'` or `state = 'running'` | `models/dagrun.py:271-344,352-370`; live `pg_indexes` |
| `task_instance` | PK `id uuid` (client uuid7); `task_id`/`dag_id`/`run_id varchar(250) NOT NULL`; `region_index int NOT NULL DEFAULT -1` (the old `map_index`, exposed as a synonym); `region_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000'`; `try_number int NOT NULL`; `max_tries int NOT NULL DEFAULT -1`; `working_set bool DEFAULT true` (**nullable** archive flag); `archived_reason varchar(50)`; `pool varchar(256) NOT NULL`; `pool_slots int NOT NULL` (Python default 1); `priority_weight int`; `state varchar(20)`; `is_stub bool` (nullable); `executor_config bytea` (dill); `context_carrier jsonb`; `next_kwargs jsonb`; `external_executor_id text`; `retry_delay_override double precision`; `retry_reason varchar(500)`; `retry_at timestamptz`; `updated_at timestamptz` (`onupdate`) | UNIQUE `task_instance_current_key (dag_id, task_id, run_id, region_id, region_index, working_set)` and `task_instance_try_key (…, try_number)`; FKs `trigger_id`→`trigger` CASCADE, `dag_version_id`→`dag_version` **RESTRICT**, `(dag_id, run_id)`→`dag_run(dag_id, run_id)` CASCADE; 13 index objects (2 unique keys, 10 standalone, 2 partial on `working_set IS TRUE`) | `models/taskinstance.py:1119-1254` |
| `task_reschedule` | PK `id int`; `ti_id uuid NOT NULL`; `start_date`/`end_date`/`reschedule_date timestamptz NOT NULL`; `duration int NOT NULL` | FK `ti_id`→`task_instance` CASCADE; `idx_task_reschedule_ti_id_id_desc (ti_id, id DESC)` | `models/taskreschedule.py:46-61` |
| `job` | PK `id int`; `dag_id varchar(250)`; `state varchar(20)`; `job_type varchar(30)`; `start_date`/`end_date`/`latest_heartbeat timestamptz`; `executor_class varchar(500)`; `hostname varchar(500)`; `unixname varchar(1000)`; `bundle_names jsonb` | **no FK, no unique**; `job_type_heart`, `idx_job_state_heartbeat`, `idx_job_dag_id`; companion `job_team` PK `(job_id, team_name)`, both FKs CASCADE | `jobs/job.py:91-110`; `models/team.py:76-83` |
| `log` | PK `id int`; `dttm timestamptz`; `dag_id`/`task_id`/`run_id varchar(250)`; `map_index int` (nullable); `event varchar(60) NOT NULL`; `logical_date timestamptz`; `owner`/`owner_display_name varchar(500)`; `extra text`; `try_number int`; `task_instance_id uuid`; `team_name varchar(50)` | no FKs; `idx_log_dttm`, `idx_log_event`, `idx_log_task_instance (dag_id, task_id, run_id, map_index, try_number)`, `idx_log_task_instance_id`, `idx_log_team_name` | `models/log.py:62-90,118-122` |
| `trigger` | PK `id int`; `classpath varchar(1000) NOT NULL`; `kwargs text NOT NULL` (Fernet-encrypted payload behind a private attr); `created_date timestamptz NOT NULL`; `triggerer_id int` (**no FK to `job`**); `queue varchar(256)`; `team_name varchar(50)` | FK `team_name`→`team` SET NULL; `idx_trigger_triggerer_queue_id (triggerer_id, queue, id)`, `idx_trigger_team_name` | `models/trigger.py:74,93-101,108` |
| `slot_pool` | PK `id int`; UNIQUE `pool varchar(256)`; `slots int NOT NULL` (Python default 0); `description text`; `include_deferred bool NOT NULL`; `team_name varchar(50)` | FK `team_name`→`team` SET NULL | `models/pool.py:75-88` |
| `variable` | PK `id int`; UNIQUE `key varchar(250)`; `val text NOT NULL`; `description text`; `is_encrypted bool NOT NULL` (Python default false); `team_name varchar(50)` | FK `team_name`→`team` SET NULL | `models/variable.py:61-73` |
| `connection` | PK `id int`; UNIQUE `conn_id varchar(250)`; `conn_type varchar(500) NOT NULL`; `description`/`host`/`schema varchar(500)`; `login text`; `port int`; `team_name varchar(50)`; `password text`; `extra text`; `is_encrypted`/`is_extra_encrypted bool NOT NULL` | FK `team_name`→`team` SET NULL; password/extra are ciphertext when the flag is set | `models/connection.py:138-152`; `models/crypto.py:99-105` |
| `xcom_v1` | composite PK `(dag_run_id int, task_id varchar(250), map_index int DEFAULT -1, key varchar(512))`; `dag_result bool`; `dag_id`/`run_id varchar(250) NOT NULL`; `value jsonb`; `timestamp timestamptz NOT NULL` (**Python default only**); `mapped_length int` | FK `(dag_id, task_id, run_id, map_index)`→`legacy_task_data_owner` CASCADE; `idx_xcom_key`, `idx_xcom_task_instance`. `dag_run_id` is **`integer`** (it holds `dag_run.id`), not `numeric(20,0)` — that is the MySQL `BigInteger` rendering, and no `Numeric`/`BigInteger` exists in `models/` | `models/xcom.py:78-115` |
| `xcom_v2` | PK `id uuid` (client uuid7); `task_instance_id uuid NOT NULL`; `key varchar(512)`; `value jsonb`; `timestamp timestamptz NOT NULL` (Python default); `dag_result bool`; `mapped_length int` | UNIQUE `xcom_v2_ti_key_uq (task_instance_id, key)`; FK `task_instance_id`→`task_instance` CASCADE; CHECK `ck_xcom_v2_xcom_v2_mapped_length_not_negative (mapped_length >= 0)` | `models/xcom.py:120-139` |
| `rtif_v1` | **no surrogate id**; `dag_id`/`task_id`/`run_id varchar(250)`; `map_index int DEFAULT -1`; `rendered_fields json NOT NULL`; `k8s_pod_yaml json` | PK `(dag_id, task_id, run_id, map_index)`; FK `(dag_id, task_id, run_id, map_index)`→`legacy_task_data_owner` CASCADE | `models/renderedtifields.py:109-130` |
| `rtif_v2` | PK `id uuid` (client uuid7); `task_instance_id uuid NOT NULL`; `rendered_fields json NOT NULL`; `k8s_pod_yaml json` | UNIQUE `rtif_v2_ti_uq (task_instance_id)`; FK→`task_instance` CASCADE | `models/renderedtifields.py:143-155` |
| `asset` family | `asset`: PK `id int`, `name`/`uri`/`"group" varchar(1500) NOT NULL`, `extra json NOT NULL`, `created_at`/`updated_at timestamptz NOT NULL`. `asset_event`: PK `id int`, `asset_id int NOT NULL`, `extra json NOT NULL`, `"timestamp" timestamptz NOT NULL`, denormalized `source_dag_id`/`source_task_id`/`source_run_id`, `source_task_instance_id uuid` (nullable), `source_map_index int DEFAULT -1`, `partition_key varchar(250)`. `asset_partition_dag_run`: PK `id int`, `partition_date timestamptz`, `rollup_fingerprint json` | `asset`: UNIQUE index `(name, uri)`, `idx_asset_uri`. `asset_active`: PK `(name, uri)` + unique per column, FK→`asset` CASCADE. `asset_event`: `idx_asset_event_asset_id_partition_key`, `idx_asset_event_source_ti`, `idx_asset_id_timestamp`. `asset_dag_run_queue`: PK `(target_dag_id, asset_event_id)`, FKs to `asset_event`, `asset`, `dag(dag_id)`, all CASCADE. `asset_partition_dag_run`: UNIQUE `(target_dag_id, pending_partition_key)` (nullable) | `models/asset.py:278-342` |
| `alembic_version`, `alembic_version_fab` | single column `version_num varchar(32) NOT NULL` | PK `alembic_version_pkc` / `alembic_version_fab_pkc`; exactly one row each (`b4f1a7d2c903`, `02ca36b0235b`) | live `select *` |
| `ab_user` | PK `id int`; `first_name`/`last_name varchar(256) NOT NULL`; `username varchar(512) NOT NULL`; `password varchar(256)`; `active bool`; `email varchar(512) NOT NULL`; `last_login`/`created_on`/`changed_on timestamp` (**without** time zone); `login_count`/`fail_login_count int` | UNIQUE `username`, `email`; FKs `created_by_fk`/`changed_by_fk`→`ab_user(id)` | live `pg_constraint` |
| other `ab_*` | `ab_role` UNIQUE `name varchar(64)`; `ab_permission` UNIQUE `name varchar(100)`; `ab_view_menu` UNIQUE `name varchar(100)`; `ab_register_user` UNIQUE `username`, `email`; junction tables carry an `id int` PK plus the pair | `ab_permission_view` UNIQUE `(permission_id, view_menu_id)`; `ab_permission_view_role`, `ab_user_role`, `ab_user_group`, `ab_group_role` UNIQUE on the pair, FKs CASCADE (except `ab_permission_view`'s, which are plain) | live `pg_constraint` |
| `session` | PK `id int`; UNIQUE `session_id varchar(255)`; `data bytea`; `expiry timestamp` (**without** time zone) | created by flask-session, not by any migration (§4) | live `\d session` |
| `celery_taskmeta`, `celery_tasksetmeta` | `celery_taskmeta`: PK `id int`, `task_id varchar(155)` UNIQUE, `status varchar(50)`, `result bytea`, `date_done timestamp` (**naive**), `traceback text`, `name varchar(155)`, `args`/`kwargs bytea` (pickled), `worker varchar(155)`, `retries int`, `queue varchar(155)`. `celery_tasksetmeta`: PK `id int`, `taskset_id varchar(155)` UNIQUE, `result bytea`, `date_done timestamp` | created by celery's `DatabaseBackend`, not by Airflow (§4) | celery 5.6.3 `backends/database/models.py:30,93` |

`task_instance.working_set`: archived attempts keep `working_set = NULL`, and since PostgreSQL
treats NULLs as distinct in UNIQUE indexes, `task_instance_current_key` constrains only the live row
(`models/taskinstance.py:1100-1125`).

## 2. Types that bite a non-ORM port

- **No PostgreSQL enum types.** `select typname from pg_type where typtype='e'` returns 0 rows. All
  state-like columns are VARCHAR: `dag_run.state varchar(50)`, `dag_run.run_type varchar(50)`,
  `task_instance.state varchar(20)`, `job.state varchar(20)`, `job.job_type varchar(30)`,
  `log.event varchar(60)`. The Python side is `class TaskInstanceState(str, Enum)`
  (`utils/state.py:65`) / `DagRunState` (`utils/state.py:97`), and `triggered_by` is declared as
  `Enum(..., native_enum=False)` which emits **no CHECK** (`models/dagrun.py:284-286`) — confirmed:
  the live DB has only 4 CHECK constraints total (dag pause-state, two on `dynamic_region`, one on
  `xcom_v2.mapped_length`). Do not invent enum types or CHECKs.
- **json vs jsonb is per-column, not per-table.** `jsonb`: `serialized_dag.data`, `dag_run.conf`,
  `dag_run.context_carrier`, `task_instance.context_carrier`, `task_instance.next_kwargs`,
  `job.bundle_names`, `xcom_v1.value`, `xcom_v2.value`, `callback.data`. `json`: `dag.deadline`,
  `dag.asset_expression`, `dag.allowed_run_types`, `dag.partition_mapper_info`,
  `dag_bundle.template_params`, `dag_version.version_data`, `asset.extra`, `asset_event.extra`,
  `backfill.dag_run_conf`, `hitl_detail.*`, `rtif_v1/v2.rendered_fields`, `rtif_v1/v2.k8s_pod_yaml`,
  `dag_schedule_asset_*_reference.allow_*_teams`, `task_outlet_asset_reference.allow_consumer_teams`,
  `asset_partition_dag_run.rollup_fingerprint`, `deadline_alert.*`. The JSON/JSONB split comes from
  `sa.JSON()` vs `JSON().with_variant(JSONB, "postgresql")` vs `ExtendedJSON`
  (`utils/sqlalchemy.py:353-382`, `impl = Text`, JSONB on PG). `ExtendedJSON` does **not** store
  plain JSON: it round-trips through `BaseSerialization.serialize/deserialize`
  (`utils/sqlalchemy.py:371-382`), i.e. the payload is Airflow's typed JSON encoding.
- **timestamptz vs timestamp.** All Airflow core time columns are `timestamptz` (`UtcDateTime`,
  `utils/sqlalchemy.py:246-297`; `impl = TIMESTAMP(timezone=True)`) — 89 of them. The only naive
  `timestamp` columns are the FAB/flask ones plus celery:
  `ab_user.last_login/created_on/changed_on`, `ab_register_user.registration_date`,
  `session.expiry`, `celery_taskmeta.date_done`, `celery_tasksetmeta.date_done`. `UtcDateTime`
  rejects naive datetimes on bind and always returns UTC-aware values
  (`utils/sqlalchemy.py:264-297`).
- **No numeric(20,0).** `xcom_v1.dag_run_id` is `integer`; `rtif_v1` has no id at all (§1). No
  `Numeric`/`BigInteger` appears in `airflow-core/src/airflow/models/`.
- **All UUIDs are client-generated.** 33 UUID columns, **none** with a DB default
  (`information_schema.columns where udt_name='uuid' and column_default is null`). The ORM uses
  `uuid6.uuid7` (`models/taskinstance.py:1120-1125`, `models/xcom.py:125`,
  `models/dag_version.py:59`, `models/dagcode.py:60`, `models/renderedtifields.py:147`); `region_id`
  is the only UUID with a server default (`'00000000-…'::uuid`,
  `models/taskinstance.py:1136-1141` via `compact_uuid_default`, `utils/sqlalchemy.py:332-350`).
  A Rust port must mint UUIDv7 itself to stay row-compatible.
- **Server defaults are scarce.** Only these exist on the compose tables (live
  `information_schema`): `dag.is_draining`, `dag.exceeds_max_non_backfill`, `dag.fail_fast`,
  `dag.has_import_errors`, `dag.timetable_partitioned/periodic/asset_gated` → `false`;
  `dag_run.clear_number` → `0`; `task_instance.max_tries` → `-1`; `task_instance.region_index` →
  `-1`; `task_instance.region_id` → zero UUID; `task_instance.working_set` → `true`;
  `rtif_v1.map_index`/`xcom_v1.map_index` → `-1`; `asset_event.source_map_index` → `-1`;
  `dag_code.language` → `'python'`; all `id`/`job.id`/`log.id`/… integer PKs → `nextval(...)`.
  Everything else (`dag_run.run_after`, `xcom_v1.timestamp`, `xcom_v2.timestamp`,
  `task_instance.updated_at`, `created_at` columns, `serialized_dag.last_updated`, …) is a
  **Python-side default** and a bare SQL `INSERT` must supply it.
- **`onupdate` is application-side.** `updated_at`/`last_updated` use
  `onupdate=timezone.utcnow` (`models/dagrun.py:313-314`, `models/taskinstance.py:1172-1174`,
  `models/serialized_dag.py:313-315`, `models/dag_version.py:90-91`, `models/asset.py:327-328`,
  `backfill.py:193-194`, `dagcode.py:65-66`, `deadline.py:128-129`, `connection_test.py:99-100`).
  SQLAlchemy emits the value in the UPDATE statement; there is no trigger and no `DEFAULT`. A port
  that updates rows without setting these leaves them stale.
- **String lengths are load-bearing**: most IDs are `StringID()` = `varchar(250)`
  (`models/base.py:86-96, ID_LEN=250`), `xcom.key` and `task_instance.external_executor_id` are
  `varchar(512)`/`text`, `trigger.kwargs` is `text`, `log.extra` is `text`.

## 3. The Alembic chain

- **150 core revisions**, `0000_2_6_2_squashed_migrations.py` … `0149_3_4_0_add_is_stub_to_task_instance.py`
  (151 files minus `__init__.py`). Single root `4bc4d934e2bc`, single head **`b4f1a7d2c903`** — computed
  from `revision`/`down_revision` in every file; every file defines a `downgrade()`.
- The head literal lives in `airflow-core/src/airflow/migrations/versions/0149_3_4_0_add_is_stub_to_task_instance.py:36`
  and in the version→revision map `airflow-core/src/airflow/utils/db.py:105-121` (`"3.4.0":
  "b4f1a7d2c903"`). `airflow_version = "3.4.0"` is set in that file (`:40`).
- **FAB has a separate chain and a separate version table**: 2 revisions,
  `providers/fab/src/airflow/providers/fab/migrations/versions/0000_1_4_0_create_ab_tables_if_missing.py:38-39`
  (`6709f7a774b9`, base) and `.../0001_3_5_0_fix_fab_db_inconsistencies.py:36-40`
  (`02ca36b0235b`, head, `fab_version = "3.5.0"`). `FABDBManager.version_table_name =
  "alembic_version_fab"` (`providers/fab/src/airflow/providers/fab/auth_manager/models/db.py:62`).
  So yes: **two rows exist, in two tables** (live check above).
- **`airflow db migrate` does not replay the 150 files on an empty database.** `upgradedb` checks
  `_get_current_revision()`; if there is none it calls `initdb` → `_create_db_from_orm`, which is
  `Base.metadata.create_all(engine)` + `command.stamp(config, "head")`
  (`utils/db.py:1327-1333`, `:748-760`, `:724-746`). Observed on an empty DB:

  ```
  Performing upgrade to the metadata database … loc=db_command.py:134
  Creating Airflow database tables from the ORM … loc=db.py:750
  Creating global lock context   … loc=db.py:731
  Pool status: Pool size: 5 …    … loc=db.py:734
  Creating metadata              … loc=db.py:736
  Getting alembic config         … loc=db.py:739
  Stamping migration head        … loc=db.py:742
  Running stamp_revision  -> b4f1a7d2c903        [alembic.runtime.migration]
  Airflow database tables created               loc=db.py:745
  Creating FABDBManager tables from the ORM     loc=db_manager.py:137
  Running stamp_revision  -> 02ca36b0235b
  Database migration done!                      loc=db_command.py:152
  EXIT=0            (real 2.0s)
  ```
  On an already-migrated DB it prints `Migrating the Airflow database … loc=db.py:1237`, no
  `Running upgrade` lines, `Database migration done!`, **exit 0**. Migration errors call `exit(1)`
  (`utils/db.py:1329-1330`). CLI wiring: `cli/commands/db_command.py:88-152` (`run_db_migrate_command`,
  the two `log.info` at `:134` and `:152`), `:218-227` (`migratedb`), `cli/cli_config.py:1748-1772`
  (`migrate` args incl. `--use-migration-files`).
- `--use-migration-files` forces the real chain (`initdb(use_migration_files=True)` →
  `upgradedb` → `_run_upgradedb` → `command.upgrade(config, "heads")` guarded by
  `create_global_lock(DBLocks.MIGRATIONS)` and a single-connection pool, `utils/db.py:1226-1250`).
  Observed on an empty DB: **152** `Running upgrade` lines (150 core + 2 FAB), including
  `Running upgrade 6709f7a774b9 -> 02ca36b0235b`, `EXIT=0`, real 2.7s. Its schema is **not** the same
  as the `db migrate` schema — see §4.
- **Downgrade is supported and practiced.** `airflow db downgrade` requires `-r/--to-revision` or
  `-n/--to-version` and confirmation (`ARG_YES`, `cli/cli_config.py:1773-1795`), prints
  `Performing downgrade …` and either `Downgrade complete` or `Cancelled`
  (`cli/commands/db_command.py:155-215`). CI runs a real downgrade round-trip in the 2.x→3.x
  migration job: `airflow db migrate --to-revision heads && airflow db downgrade -n 2.7.0 -y &&
  airflow db migrate` (`.github/actions/migration_tests/action.yml:44-48`).

## 4. Why 73 vs 75

Reproduced on scratch databases only (`create database research_migrate`, never `airflow`):

| database | created by | tables |
|---|---|---|
| `airflow` (live) | init container: `_AIRFLOW_DB_MIGRATE=true` → `airflow db migrate` (`compose.reference.yaml:295`, `scripts/docker/entrypoint_prod.sh:299-301`) | **75** |
| `research_migrate` | `airflow db migrate` on empty DB | **73** |
| `research_migrate2` | `airflow db migrate --use-migration-files` on empty DB | **73** |
| `research_migrate3` | same as 2 (for the 152-upgrade log) | **73** |

The live-vs-scratch set difference is exactly two tables:

```
$ diff live_tables.txt research_migrate_tables.txt
27,28d26
< celery_taskmeta
< celery_tasksetmeta
```

They are **not** created by Airflow's migrations or ORM. They are celery's `DatabaseBackend`
tables (`celery/backends/database/models.py:30,93`, celery 5.6.3), created lazily by
`ResultModelBase.metadata.create_all(engine)` the first time a process opens a result-backend
session (`celery/backends/database/session.py:82`). The compose enables it for every container —
`AIRFLOW__CELERY__RESULT_BACKEND: db+postgresql+psycopg://airflow:airflow@postgres/airflow`
(`compose.reference.yaml:61`) — and the worker runs `celery worker` (`:171`). Airflow's own code also
opens the backend (`providers/celery/.../celery_executor_utils.py:536`), so **any** process that
syncs the celery backend (worker, and the scheduler's CeleryExecutor) can create them; it is not
exclusively the worker. Both were empty (0 rows) on the live stack, which is consistent with
creation at backend session creation rather than on a result write; emptiness alone does not prove
it, since celery also deletes rows past `result_expires` (default 24 h).

The 73s are **not the same 73**. `--use-migration-files` produces a different set:

```
research_migrate  (ORM):    ... serialized_dag, session, slot_pool ...
research_migrate2 (alembic): ... serialized_dag, _xcom_archive, slot_pool ...   (no session)
```

- `_xcom_archive` is a leftover from the 2.x→3.x xcom migration (migration `0049`, kept on purpose
  as an archive; the ORM path never creates it).
- `session` is created only by the FAB **ORM** path: `FABDBManager.create_db_from_orm` calls
  `super().create_db_from_orm()` and then `_get_flask_db(...)` + `db.create_all()`
  (`providers/fab/.../auth_manager/models/db.py:68-73`), and flask-session's
  `AirflowDatabaseSessionInterface(..., table="session")` (`:54`) registers that model. The FAB
  Alembic chain does not create it — which is why `--use-migration-files` leaves FAB login without a
  session table.
- `--use-migration-files` also leaves `pgcrypto` installed (`CREATE EXTENSION pgcrypto` from
  `migrations/versions/0042_3_0_0_add_uuid_primary_key_to_task_instance_.py:55-70`); the live DB has
  only `plpgsql`.

## 5. CI parity check that a Rust implementation can run

Golden dump (measured: 3,920 lines / 100,883 bytes / 0.12 s):

```
pg_dump -U airflow -d "$DB" --schema-only --no-owner --no-privileges > dump.sql
```

`--no-owner --no-privileges` removes `ALTER … OWNER`/`GRANT`; `pg_dump` emits objects in a
deterministic order, so two dumps of the same DB differ **only** in two lines: the
`\restrict <token>` on line 5 and the matching `\unrestrict <token>` near the end (random per dump — observed: 8 diff lines total,
4 of them context). `--no-comments` is a no-op here (no `COMMENT ON` in the schema; byte count
identical).

Recipe:

```
pg_dump … --schema-only --no-owner --no-privileges \
  | sed -E '/^\\(un)?restrict /d' > golden.sql
diff -u golden.sql candidate.sql
```

What still differs between two nominal "same" instances, from the comparison of the three scratch
DBs:

1. `\restrict`/`\unrestrict` tokens (always; strip them).
2. Column **order**: 28 of the 73 tables differ between ORM-created and migration-created DBs
   (e.g. `task_instance` puts `is_stub` mid-table under the ORM and last under Alembic; `dag_run`,
   `dag`, `serialized_dag`, `log`, `xcom_v1`, `connection` likewise). `pg_dump` prints columns in
   `attnum` order, so this is visible in the diff and harmless to `INSERT (cols)`, fatal to
   `SELECT *`/`COPY`.
3. Sequence attributes: migration-created sequences print `AS integer` plus
   `ALTER SEQUENCE … OWNED BY <table>.<col>`; ORM-created ones do not.
4. Constraint **names** carried over from the pre-rename `dataset_*` era in the migration path:
   `dataset_pkey`, `dataset_event_pkey`, `dataset_alias_pkey`,
   `dataset_alias_dataset_event_pkey` instead of `asset_pkey`/`asset_event_pkey`/…; and
   `dagrun_asset_event_pkey` column order is `(event_id, dag_run_id)` vs `(dag_run_id, event_id)`.
5. Two indexes lose their predicate in the migration path: `idx_dag_run_queued_dags` and
   `idx_dag_run_running_dags` are plain `(state, dag_id)` instead of partial
   (`WHERE state = 'queued'` / `'running'`). Conversely the migration path adds one index the ORM
   never creates: `idx_asset_event_extra_gin` (`CREATE INDEX … USING GIN ((extra::jsonb) jsonb_ops)`,
   raw SQL in `migrations/versions/0124_3_4_0_add_gin_index_on_asset_event_extra.py:44-49`); the live
   DB has **no** GIN index at all (`pg_indexes where indexdef like '%gin%'` → 0 rows).
6. Two FKs are `NOT VALID` in the migration path: `rtif_ti_fkey` and `xcom_task_instance_fkey`
   (ORM path: validated).
7. Extra/missing objects: `pgcrypto` extension, `_xcom_archive` table, `session` table (§4).

Practical consequence: pick **one** provenance and freeze it. The live stack's schema is the
ORM/create_all variant, so the golden file must be produced from the live `airflow` DB, and a Rust
`db migrate` must emit that exact text (column order included) rather than replay the Alembic
ordering.

## 6. Semantic traps for a non-SQLAlchemy port

- **Session defaults**: `sessionmaker(autocommit=False, autoflush=False, expire_on_commit=False)`,
  wrapped in `scoped_session` (`settings.py:558-568`). No autoflush means SQLAlchemy flushes
  explicitly; object identity is kept across commits. A port that uses autocommit or flushes on
  every query changes visible behaviour (partial rows, duplicate-key timing).
- **Isolation level**: PostgreSQL default READ COMMITTED; Airflow only forces an isolation level for
  MySQL (`settings.py:675-681`). Nothing sets SERIALIZABLE/REPEATABLE READ.
- **Row locks the scheduler relies on**: `with_row_locks` (`utils/sqlalchemy.py:578-628`) is
  enabled by `[scheduler] use_row_level_locking` (default **true**, `:578`) and adds
  `FOR UPDATE`/`FOR KEY SHARE`. Concrete uses: `DagRun.get_running_dag_runs_to_examine`
  (`models/dagrun.py:805`) and `DagRun.get_queued_dag_runs_to_set_running` (`:891`) both use
  `skip_locked=True`; `TaskInstance` expansion uses `skip_locked=True` (`models/taskinstance.py:3459`);
  `DagVersion` lookup uses `nowait=True` (`models/dag_version.py:145`); `Pool.slots_stats(lock_rows=True)`
  locks pool rows (`models/pool.py:209`); the Execution API locks TI/DR/HITL rows with
  `with_for_update(of=TI)` (`api_fastapi/execution_api/routes/task_instances.py:206,478-524,704,906,987`,
  `core_api/services/public/task_instances.py:267,427,493`). If the port drops `SKIP LOCKED`, two
  schedulers serialise instead of splitting work; if it drops `FOR UPDATE`, they double-schedule.
- **Advisory locks**: `DBLocks` is an `IntEnum` with `MIGRATIONS = 1`,
  `SCHEDULER_CRITICAL_SECTION = 2` (`utils/db.py:1583-1596`). Postgres takes session-level
  `pg_advisory_lock(:id)` with `lock_timeout` (default 1800 s) and `pg_advisory_unlock`
  (`utils/db.py:1620-1665`). The scheduler additionally takes a **transaction-scoped**
  `pg_try_advisory_xact_lock(2)` before touching pools and raises a fake `55P03`
  `OperationalError` if it cannot (`jobs/scheduler_job_runner.py:710-724`). The numeric ids are
  part of the contract shared with any other Airflow process.
- **No LISTEN/NOTIFY anywhere.** `grep -rn "pg_notify|LISTEN |NOTIFY " airflow-core/src/airflow
  providers/ --include=*.py` finds nothing (only unrelated `socket.listen` in the ssh provider).
  XCom propagation is polling/HTTP (Execution API), not DB notifications — do not add triggers.
- **The DB is the healthcheck source of truth**: container healthchecks are
  `airflow jobs check --job-type SchedulerJob|DagProcessorJob|TriggererJob --hostname $HOSTNAME`
  (`compose.reference.yaml:143,158,196`) and `curl /api/v2/monitor/health` for the api-server (`:128`).
  `jobs check` prints `Found one alive job.` and exits 0, or `No alive jobs found.` and exits 1
  (observed; `cli/commands/jobs_command.py:56-66`); liveness is `state == RUNNING` plus
  `latest_heartbeat` within `health_check_threshold` (`jobs/job.py:174-186`, `:70-81`).
  `/api/v2/monitor/health` (`core_api/routes/public/monitor.py:27-30`) derives status from
  unfinished `job` rows and their heartbeats (`api/common/airflow_health.py:54-67,88-100`).
  A Rust scheduler/triggerer that does not write `job` rows every heartrate makes the original
  healthchecks fail even if it is working.
- **`session` is msgpack, not pickle**: `AirflowDatabaseSessionInterface` overrides the serializer
  with `msgspec.msgpack` (`providers/fab/src/airflow/providers/fab/www/session.py:24-45,58-62`), so
  `session.data` is msgpack bytes keyed by flask-session's own layout. Anything that reads that
  table must decode msgpack.

## 7. Open questions

1. Which column order is normative for the Rust port — the ORM order of the live stack (matches
   `pg_dump` golden) or the migration order (matches a real `--use-migration-files` upgrade)? They
   cannot both be satisfied (§5.2).
2. Does the port need `_xcom_archive` and the `dataset_*` legacy constraint names at all, or is a
   fresh 3.4.0 schema without the 2.x upgrade artifacts acceptable? The live stack says no to both.
3. Is `airflow db downgrade` in scope? It exists, is tested, and CI exercises one hop
   (2.7.0), but no CI job downgrades the full 150-revision chain.
4. Who owns the `session` table in the port — FAB auth (if the port keeps flask-compatible sessions)
   or not at all? `--use-migration-files` proves it is not part of the SQL schema contract.
5. Are `celery_taskmeta*` in scope? They appear only because the compose uses the celery
   `db+postgresql` result backend; a Rust worker with its own result transport would change the
   75-table count.
6. Exact `alembic_version` write semantics during upgrade: the ORM path `stamp`s after
   `create_all`, the Alembic path stamps per revision. Not verified: whether any Airflow client
   (CLI/API) reads the row other than `db migrate`/`db downgrade`/`db check-migrations`
   (`utils/db.py:954-1005`).

## 8. What would break first

1. **Missing `session` table** if the port replays Alembic instead of the ORM path → FAB
   login/session writes fail (`providers/fab/.../models/db.py:54,68-73`).
2. **Client-side UUIDs**: if the port lets PostgreSQL generate `task_instance.id`/`xcom_v2.id`/
   `serialized_dag.id`, inserts fail (NOT NULL, no default) or ordering diverges from uuid7.
3. **`dag_run.run_after` / `xcom_v1.timestamp`**: NOT NULL with Python-only defaults → every raw
   INSERT must set them.
4. **Enum assumptions**: creating PG enum types or CHECK constraints that the reference lacks makes
   `pg_dump` differ and rejects values Airflow accepts (e.g. `triggered_by` has no CHECK).
5. **JSON/JSONB mix-ups**: `dag.deadline`/`dag_version.version_data`/`rtif_v1.rendered_fields` are
   `json`; `dag_run.conf`/`xcom_v*.value` are `jsonb`. Swapping them changes dump output, and a GIN
   index can only be built on the jsonb cast (see `idx_asset_event_extra_gin`).
6. **Dropping `FOR UPDATE`/`SKIP LOCKED` or the advisory lock id 2** → double-scheduled or stalled
   TIs under more than one scheduler.
7. **`working_set` handling**: treating it as a normal boolean and setting it on archived rows makes
   `task_instance_current_key` collide; treating it as NOT NULL breaks archiving
   (`models/taskinstance.py:1100-1117,1149`).
8. **Column order/constraint names** if CI diffs against a dump taken from a migration-created
   database instead of the live one (§5).
