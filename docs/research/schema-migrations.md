# Schema migrations (`airflow db migrate` on an existing database)

Sources: `airflow/cli/commands/db_command.py:88-152,216-227`, `airflow/utils/db.py`
(`upgradedb`, `_run_upgradedb`, `_check_migration_errors`, `create_global_lock`),
`airflow/migrations/env.py` and `airflow/providers/fab/migrations/` of the 3.4.1 image.
Pinned reference: Airflow 3.4.1. Port: `crates/airflow-db/src/upgrade.rs` (walk, lock, errors),
`upgrade/fab.rs` (FAB provider chain), `upgrade/hand.rs` (hand ports),
`upgrade/pickle.rs` (the bounded `dag_run.conf` decoder).

## What the reference does

`airflow db migrate` on a stamped database calls `upgradedb` -> `_run_upgradedb`:

- acquires the session advisory lock `pg_advisory_lock(1)` (`DBLocks.MIGRATIONS`) on a dedicated
  connection, after setting `lock_timeout` (the reference passes the bare number `1800`, which
  the GUC reads as 1.8 s, so a second concurrent migrate usually fails with a lock timeout;
  the port waits 1800 s instead, same lock and order, and both concurrent migrates finish);
- runs the core Alembic chain from the stamped revision to `heads` with
  `transaction_per_migration=True`, so each revision (DDL + data + the `alembic_version`
  write) is one transaction;
- when core reached head, runs the FAB provider manager on its own chain
  (`alembic_version_fab`, base `6709f7a774b9`, head `20f2f9e27083` in FAB 3.12.0); on a
  pre-3.x database the version table is missing while the `ab_*` tables exist, so it stamps
  the base revision and upgrades from there; a database used only without FAB
  (SimpleAuthManager) has no `ab_*` tables at all, and the manager then creates them from the
  ORM and stamps head. The port replays that from `assets/fab_schema.sql` (generated from the
  golden dump by `scripts/gen-fab-schema.py`, one group per table);
- `add_default_pool_if_not_exists` (committed) and `synchronize_log_template` (never flushed
  before `_single_connection_pool` disposes the engine, so it does not persist in the upgrade
  path; the port matches that).

Before the upgrade, `_check_migration_errors` refuses team names that differ only in case
(the 3.4.0 migration lower-cases them). A stamp that is not in the chain makes Alembic fail
with `Can't locate revision identified by '<rev>'`.

## Counts and the approach

- Core chain: **150 revisions** (`4bc4d934e2bc`, the 2.6.2 squashed base, to `b4f1a7d2c903`,
  the 3.4.1 head); FAB: **3 revisions**.
- **45 core revisions run data steps** in `upgrade()` (`op.execute`, `op.bulk_insert`,
  `op.get_bind().execute`, row loops). From a 3.0.0 start 22 remain, from 3.2.0 9, from 3.3.0 7.
- Of those, **9 cannot be reproduced by the offline renderer** (it prints a warning, drops
  rows, or renders one iteration of a Python loop); they are hand-ported below.

Approach: (a) embed the reference's own per-revision SQL, hand-port where offline differs.
Option (c) (only 3.0+) was rejected: it would refuse 68 revisions and every Airflow 2.x
database, and 2.10.x is the last 2.x line. Option (b) (port all 150 revisions by hand) is the
same SQL with more room for transcription errors.

## The asset and the generator

`scripts/gen-db-upgrade-sql.py` runs the pinned image and calls the reference's Alembic
environment directly (`airflow.utils.db._get_alembic_config()` +
`alembic.command.upgrade(config, "4bc4d934e2bc:b4f1a7d2c903", sql=True)`, the call
`_offline_migration` makes), then:

- strips `BEGIN;`/`COMMIT;`, Alembic's `UPDATE alembic_version` lines (the Rust runtime is the
  only writer of the version row: one `update` per revision, in the same transaction), and
  structlog lines;
- keeps the `-- Running upgrade A -> B` marker before each revision.

`crates/airflow-db/src/upgrade.rs` parses the asset into the chain (base, head, one segment
per revision) and runs each segment in its own transaction, then advances the version row.
`upgrade/tests.rs` pins that every revision between base and head is present once and in
order, and that no segment writes the version row.

## Classification of every revision that touches the connection, the catalog or rows

"same" means the offline SQL is what the online run executes on PostgreSQL; "hand port" means
the offline text is not equivalent and the Rust side runs its own step.

| revision | file | why flagged | PostgreSQL verdict | action |
|---|---|---|---|---|
| `405de8318b3a` | `0003_2_7_0_add_include_deferred_column_to_pool.py` | data op, get_bind | same | - |
| `375a816bbbf4` | `0004_2_8_0_add_clear_number_to_dag_run.py` | get_bind | same (dialect branch, PostgreSQL static) | - |
| `10b52ebd31f7` | `0007_2_8_0_add_processor_subdir_import_error.py` | get_bind | same (dialect branch, PostgreSQL static) | - |
| `d75389605139` | `0010_2_9_0_add_run_id_to_audit_log_table_and_change_event_name_length.py` | get_bind | same: get_bind is in downgrade only | - |
| `b4078ac230a1` | `0013_2_9_0_make_xcom_value_to_longblob_for_mysql.py` | get_bind | same (dialect branch, no-op on PostgreSQL) | - |
| `1949afb29106` | `0015_2_9_0_update_trigger_kwargs_type.py` | get_bind, offline branch | same: offline branch is in downgrade only | - |
| `686269002441` | `0017_2_9_2_fix_inconsistency_between_ORM_and_migration_files.py` | data op, get_bind, offline branch | same (catalog guards are inside runtime SQL / IF EXISTS) | - |
| `0fd0c178cbe8` | `0018_2_10_0_add_indexes_on_dag_id_column_in_referencing_tables.py` | get_bind | same: get_bind is in downgrade only | - |
| `5f2621c13b39` | `0027_2_10_3_fix_dag_schedule_dataset_alias_reference_naming.py` | data op | same (catalog check is a runtime DO block) | - |
| `044f740568ec` | `0028_3_0_0_drop_ab_user_id_foreign_key.py` | get_bind | same (dialect branch) | - |
| `0bfc26bc256e` | `0030_3_0_0_rename_schedule_interval_to_timetable_.py` | data op | same (static column rename) | - |
| `1cdc775ca98f` | `0032_3_0_0_rename_execution_date_to_logical_date_and_nullable.py` | data op, get_bind, offline branch, row read | same: offline branch is in the downgrade helper only | - |
| `44eabb1904b4` | `0035_3_0_0_update_user_id_type.py` | data op, get_bind | same (static type change) | - |
| `0d9e73a75ee4` | `0036_3_0_0_add_name_field_to_dataset_model.py` | data op, get_bind | same (static UPDATE) | - |
| `5a5d66100783` | `0038_3_0_0_add_asset_active.py` | data op | same (static INSERT..SELECT) | - |
| `fb2d4922cd79` | `0039_3_0_0_tweak_assetaliasmodel_to_match_asset.py` | data op, get_bind | same (static UPDATE) | - |
| `05234396c6fc` | `0041_3_0_0_rename_dataset_as_asset.py` | data op, get_bind | same (static table renames) | - |
| `d59cbbef95eb` | `0042_3_0_0_add_uuid_primary_key_to_task_instance_.py` | data op, get_bind, row read | depends on data: row batches until none left | hand port |
| `2b47dc6bc8df` | `0047_3_0_0_add_dag_versioning.py` | data op, get_bind | same (static DELETEs + DDL) | - |
| `eed27faa34e3` | `0049_3_0_0_remove_pickled_data_from_xcom_table.py` | data op, get_bind, offline branch, row read | same (static SQL; offline skips only the statement_timeout read) | - |
| `e39a26ac59f6` | `0055_3_0_0_remove_pickled_data_from_dagrun_table.py` | data op, get_bind, offline branch, row read | depends on data: unpickles each conf | hand port |
| `6a9e7a527a88` | `0058_3_0_0_add_dagrun_run_after.py` | data op | same (static UPDATE) | - |
| `e00344393f31` | `0059_3_0_0_remove_external_trigger_field.py` | data op | same (static column drop) | - |
| `7645189f3479` | `0060_3_0_0_add_try_id_to_ti_and_tih.py` | data op, get_bind, row read | depends on data: one UUID7 per history row | hand port |
| `cf87489a35df` | `0061_3_0_0_use_ti_id_as_primary_key_to_TINote.py` | data op, get_bind | same (static UPDATE..FROM) | - |
| `d469d27e2a64` | `0063_3_0_0_use_ti_id_as_fk_to_taskreschedule.py` | data op | same (static UPDATE..FROM) | - |
| `be2cc2f742cf` | `0064_3_0_0_support_bundles_in_.py` | data op | same (static DELETE) | - |
| `0e9519b56710` | `0066_3_0_0_rename_dataset_triggered_to_asset_triggered.py` | data op | same (static UPDATE) | - |
| `959e216a3abb` | `0067_3_0_0_rename_is_active_to_is_stale_column_in_.py` | data op | same (static UPDATE) | - |
| `29ce7909c52b` | `0068_3_0_0_ti_table_id_unique_per_try.py` | get_bind | same (dialect type only) | - |
| `fe199e1abd77` | `0069_3_0_3_delete_import_errors.py` | data op, get_bind | same (static DELETE) | - |
| `808787349f22` | `0080_3_1_0_modify_deadline_callback_schema.py` | data op, get_bind, offline branch, row read | offline loses data: deletes every deadline row | hand port |
| `7582ea3f3dd5` | `0082_3_1_0_make_bundle_name_not_nullable.py` | data op, get_bind | same (static INSERT/UPDATE) | - |
| `eaf332f43c7c` | `0084_3_1_0_add_last_parse_duration_to_dag_model.py` | data op, get_bind | same (static column add) | - |
| `cc92b33c6709` | `0085_3_1_0_downgrade_serialized_dag_version_to_v2.py` | data op, get_bind, offline branch, row read | same: offline branch is in downgrade only | - |
| `82dbd68e6171` | `0086_3_1_8_add_index_to_task_reschedule_ti_id.py` | data op | same | - |
| `ab6dc0c82d0e` | `0089_3_2_0_change_serialized_dag_data_column_to_jsonb.py` | data op, get_bind, offline branch | same (offline branch only prints a warning) | - |
| `b87d2135fa50` | `0093_3_2_0_restructure_callback_table.py` | data op, get_bind, row read | same (static DELETE) | - |
| `e812941398f4` | `0094_3_2_0_replace_deadline_inline_callback_with_fkey.py` | data op, get_bind, offline branch, row read | offline loses data: deletes every deadline row; online builds callbacks | hand port |
| `b12d4f98a91e` | `0096_3_2_0_remove_team_id.py` | data op, get_bind, row read | same (static DDL; row read is in downgrade only) | - |
| `edc4f85a4619` | `0097_3_2_0_enforce_log_event_and_dag_is_stale_not_null.py` | data op | same (static UPDATEs) | - |
| `e79fc784f145` | `0100_3_2_0_add_timetable_type_to_dag_table_for_.py` | data op | same (static UPDATE) | - |
| `55297ae24532` | `0101_3_2_0_ui_improvements_for_deadlines.py` | catalog inspect, data op, get_bind, offline branch, row read | depends on data: extracts deadline_alert from serialized Dags | hand port |
| `a5a3e5eb9b8d` | `0102_3_2_0_make_external_executor_id_text.py` | data op, get_bind | same (static type change) | - |
| `f8c9d7e6b5a4` | `0104_3_2_0_fix_uuid_column_types.py` | data op, get_bind | same on PostgreSQL (returns early; catalog work is mysql/sqlite only) | - |
| `134de42d3cb0` | `0106_3_2_0_add_partition_key_to_backfill_dag_run.py` | data op | same (static column add) | - |
| `6222ce48e289` | `0107_3_2_0_add_partition_fields_to_dag.py` | data op | same (static column add) | - |
| `888b59e02a5b` | `0108_3_2_0_fix_migration_file_ORM_inconsistencies.py` | data op | same (static UPDATEs) | - |
| `1d6611b6ab7c` | `0109_3_2_0_add_bundle_name_to_callback_table.py` | data op, get_bind, offline branch | depends on data: backfills callback.bundle_name | hand port |
| `8812eb67b63c` | `0117_3_3_0_change_deadline_interval_to_json.py` | data op, get_bind, offline branch, row read | offline prints instructions and returns | hand port |
| `c20871fbf23a` | `0120_3_3_0_add_partition_mapper_info_to_dag.py` | data op | same (static UPDATE) | - |
| `9ff64e1c35d3` | `0122_3_3_0_add_indexes_on_dag_run_created_dag_.py` | get_bind | same: get_bind is in downgrade only | - |
| `5a5d3253e946` | `0124_3_4_0_add_gin_index_on_asset_event_extra.py` | data op, get_bind | same (dialect branch) | - |
| `b2f1a9c7d4e0` | `0128_3_4_0_add_asset_event_id_to_adrq.py` | data op, get_bind, offline branch | offline loses data: drops queued asset events | hand port |
| `c7f0a5d2e9b4` | `0131_3_4_0_lower_case_team_names.py` | data op, get_bind | same (static statements; duplicate names are refused before migrating) | - |
| `3b7a91c5df20` | `0136_3_4_0_fold_task_map_into_xcom_mapped_length.py` | data op | same (static SQL) | - |
| `a61f0c9d2b47` | `0138_3_4_0_allocate_pending_task_attempt_numbers.py` | data op, get_bind | same (static SQL) | - |
| `e7c2a91bd540` | `0142_3_4_0_unify_task_attempt_ownership.py` | catalog inspect, data op, get_bind, offline branch, row read | same (static SQL; catalog guard skips offline only) | - |
| `54a27b6f9d01` | `0143_3_4_0_add_dynamic_region_storage.py` | data op, get_bind | same (static DDL + SET LOCAL) | - |
| `ee86eed19e24` | `0148_3_4_0_add_pending_partition_key_to_apdr.py` | data op | same (static UPDATE) | - |
60 rows

FAB provider revisions (`airflow/providers/fab/migrations/versions/`):

| revision | file | why flagged | PostgreSQL verdict | action |
|---|---|---|---|---|
| `6709f7a774b9` | `0000_1_4_0_create_ab_tables_if_missing.py` | get_bind, catalog inspect | base: when no `ab_*` table exists the reference creates them from the ORM and stamps head instead of running this revision; the port replays that from the golden FAB schema | - |
| `02ca36b0235b` | `0001_3_5_0_fix_fab_db_inconsistencies.py` | get_bind, catalog inspect | depends on catalog: index and FK names are resolved from the catalog | hand port |
| `20f2f9e27083` | `0002_3_12_0_add_token_generation_to_ab_user.py` | batch alter | same | hand port |

## Hand ports

Each entry runs instead of its generated segment, in the same per-revision transaction, and
ends with the runtime's version-row write.

- `d59cbbef95eb` (0042): the `LIMIT batch_size` UUID7 CTE update loops until no row is left
  (offline renders one iteration and its `print()` output). Keeps the generated DDL around it.
- `e39a26ac59f6` (0055): decodes each `dag_run.conf` pickle with a bounded decoder
  (`upgrade/pickle.rs`) and writes `conf_json` in batches; values the decoder cannot represent
  stay NULL, like the reference's `except` branch for objects `json.dumps` rejects.
- `7645189f3479` (0060): fills `task_instance_history.try_id` with a set-based UUID7 expression
  before the generated `SET NOT NULL`.
- `808787349f22` (0080): folds the deadline callback path + kwargs into the serialized
  AsyncCallback envelope; offline deletes the rows.
- `e812941398f4` (0094): converts deadline rows into callback rows with the reference's batched
  writable CTE, then repairs leftover NULLs; offline deletes the rows.
- `55297ae24532` (0101): writes timestamps, extracts DeadlineAlert definitions from
  `serialized_dag` in batches, inserts `deadline_alert`, points the Dag runs' deadline rows at
  them and rewrites the document with `airflow_daghash`. Offline skips all of it.
- `8812eb67b63c` (0117): retypes `deadline_alert.interval` to JSON and wraps the numeric value.
- `1d6611b6ab7c` (0109): backfills `callback.bundle_name` from the ExtendedJSON request data.
- `b2f1a9c7d4e0` (0128): stages the per-event expansion, clears and repopulates
  `asset_dag_run_queue`; offline drops the queued events.
- `e7c2a91bd540` (0142): validates the legacy source foreign keys (name, target, columns,
  ON DELETE/UPDATE, `convalidated`) before the generated SQL runs; the migration trusts them to
  prove attempt ownership. Offline skips the guard.

## Known limits

- A compressed `serialized_dag` row with DeadlineAlert definitions is rewritten uncompressed
  (`data` set, `data_compressed` cleared) instead of recompressed: the reference recompresses a
  Python-formatted `json.dumps`, and the startup sweep would decompress the row anyway.
- `upgrade/pickle.rs` decodes `OrderedDict` and `defaultdict` of plain containers; other
  reduce-built objects (`datetime`, `Decimal`, sets, ...) stay NULL, like the reference's
  `json.dumps` rejects. NUL characters are stripped from every string and key (`_json_safe`),
  and unconvertible `dag_run.conf` rows are listed by id before the column is dropped.
- `db check-migrations` requires both heads, FAB included: measured on a core-at-head database
  without `ab_*` tables, the reference exits 1 after its timeout, so a database without FAB
  fails there too. After a `db migrate` the FAB tables always exist (the FAB manager creates
  them when they are missing), so this only affects databases migrated before.
- A database that has Airflow tables but no `alembic_version` row is refused with a clear
  message: the reference creates the missing tables from the ORM and stamps head, which cannot
  be reproduced from the golden schema dump. An empty database still takes the create path.
