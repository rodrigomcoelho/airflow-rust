-- Deterministic UI parity fixtures: entities, DAGs, runs and task instances.
--
-- `seed.sh` loads this file and then appends one `serialized_dag` row per fixture DAG parsed by the
-- stack's own dag-processor child. Every timestamp is relative to the harness clock
-- (2026-01-15T12:00:00Z, see `routes.json`), so relative times and durations render identically.
--
-- Keep this file in sync with `fixtures/dags/*.py`: task ids and states come from those DAGs.
--
-- Storage shapes follow 3.4.1: `dag_run.triggered_by` is the `DagRunTriggeredByType` name
-- (`apache/airflow@3.4.1:airflow-core/src/airflow/utils/types.py:55`), `log_template_id` must
-- point at a template row because the log reader resolves the filename from it
-- (`utils/log/file_task_handler.py:180`), `hitl_detail.options/params/assignees` follow
-- `api_fastapi/core_api/datamodels/hitl.py:83`, and `asset_active` is the producer/consumer
-- projection the assets API filters on (`models/asset.py:331`).

begin;

-- Fixture rows are deleted first so `seed.sh` is idempotent; nothing outside the fixture ids or the
-- `ui_parity_` prefixes is touched.
delete from xcom_v2 where task_instance_id in (
    select id from task_instance where dag_id like 'ui_parity_%'
);
delete from task_state_store where dag_id like 'ui_parity_%';
delete from rtif_v2 where task_instance_id in (
    select id from task_instance where dag_id like 'ui_parity_%'
);
delete from task_instance_note where ti_id in (
    select id from task_instance where dag_id like 'ui_parity_%'
);
delete from hitl_detail where ti_id in (
    select id from task_instance where dag_id like 'ui_parity_%'
);
delete from log where owner = 'ui-parity';
delete from deadline where id in (
    '00000000-0000-4000-8000-00000000e001', '00000000-0000-4000-8000-00000000e002'
);
delete from callback where id in (
    '00000000-0000-4000-8000-0000000000d1', '00000000-0000-4000-8000-0000000000d2'
);
delete from task_instance where dag_id like 'ui_parity_%';
delete from dagrun_asset_event where dag_run_id in (
    select id from dag_run where dag_id like 'ui_parity_%'
);
delete from asset_event where source_dag_id like 'ui_parity_%';
delete from asset_event where id in (970010, 970011);
delete from dag_run_note where dag_run_id in (
    select id from dag_run where dag_id like 'ui_parity_%'
);
delete from backfill_dag_run where id in (985001, 985002, 985003);
delete from backfill where id in (980001, 980002);
delete from dag_run where dag_id like 'ui_parity_%';
delete from serialized_dag where dag_id like 'ui_parity_%';
delete from dag_version where dag_id like 'ui_parity_%';
delete from dag_tag where dag_id like 'ui_parity_%';
delete from dag_owner_attributes where dag_id like 'ui_parity_%';
delete from dag_favorite where dag_id like 'ui_parity_%';
delete from dag where dag_id like 'ui_parity_%';
delete from task_outlet_asset_reference where dag_id like 'ui_parity_%';
delete from dag_schedule_asset_reference where dag_id like 'ui_parity_%';
delete from asset_active where name like 'ui_parity_%';
delete from asset where id in (920001, 920002);
delete from variable where key like 'ui_parity_%';
delete from connection where conn_id like 'ui_parity_%';
delete from slot_pool where pool = 'ui_parity_pool';
delete from dag_bundle where name = 'ui_parity';

insert into dag_bundle (name, active, version, last_refreshed, signed_url_template, template_params)
values ('ui_parity', true, 'fixture-1', '2026-01-15 11:59:00+00', null, null);

-- The Python api-server syncs these on startup; the fixture runs are inserted before it starts, so
-- seed both the legacy and the 3.4.1 template here. `dag_run.log_template_id` points at id 2 and the
-- log files under `fixtures/logs` follow it (`utils/db.py:1008`).
insert into log_template (id, filename, elasticsearch_id, created_at) values
    (1, '{{ ti.dag_id }}/{{ ti.task_id }}/{{ ts }}/{{ try_number }}.log',
     '{dag_id}-{task_id}-{logical_date}-{try_number}', '2026-01-15 11:59:00+00'),
    (2, 'dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/'
        '{% if ti.map_index >= 0 %}map_index={{ ti.map_index }}/{% endif %}'
        'attempt={{ try_number|default(ti.try_number) }}.log',
     '{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}', '2026-01-15 11:59:00+00')
on conflict (id) do nothing;

insert into slot_pool (id, pool, slots, description, include_deferred, team_name) values
    (950001, 'ui_parity_pool', 8, 'UI parity fixture pool', false, null);

insert into variable (id, key, val, description, is_encrypted, team_name) values
    (940001, 'ui_parity_greeting', 'hello from the parity fixture', 'Fixture variable', false, null),
    (940002, 'ui_parity_thresholds', '{"warning": 10, "critical": 20}', 'Fixture JSON variable', false, null);

insert into connection (id, conn_id, conn_type, description, host, schema, login, port, team_name,
                        password, extra, is_encrypted, is_extra_encrypted) values
    (930001, 'ui_parity_http', 'http', 'Fixture HTTP connection', 'example.invalid', null, null, 8080,
     null, null, null, false, false),
    (930002, 'ui_parity_postgres', 'postgres', 'Fixture Postgres connection', 'postgres.invalid',
     'analytics', 'reader', 5432, null, null, null, false, false);

insert into asset (id, name, uri, "group", extra, created_at, updated_at) values
    (920001, 'ui_parity_raw_orders', 's3://ui-parity/raw/orders', 'ui-parity', '{}',
     '2026-01-10 09:00:00+00', '2026-01-15 06:00:30+00'),
    (920002, 'ui_parity_curated_orders', 's3://ui-parity/curated/orders', 'ui-parity', '{}',
     '2026-01-10 09:00:00+00', '2026-01-15 06:00:40+00');

insert into dag (
    dag_id, is_paused, is_draining, is_stale, exceeds_max_non_backfill, last_parsed_time,
    last_parse_duration, last_expired, fileloc, relative_fileloc, bundle_name, bundle_version,
    owners, dag_display_name, description, timetable_type, timetable_summary, timetable_description,
    timetable_partitioned, timetable_periodic, timetable_asset_gated, partition_mapper_info,
    asset_expression, deadline, max_active_tasks, max_active_runs, max_consecutive_failed_dag_runs,
    has_task_concurrency_limits, has_import_errors, fail_fast, allowed_run_types, next_dagrun,
    next_dagrun_data_interval_start, next_dagrun_data_interval_end, next_dagrun_partition_key,
    next_dagrun_partition_date, next_dagrun_create_after
) values
    ('ui_parity_healthy', false, false, false, false, '2026-01-15 11:59:00+00', 0.02, null,
     '/opt/airflow/dags/ui_parity_healthy.py', 'ui_parity_healthy.py', 'ui_parity', 'fixture-1',
     'ui-parity', 'UI parity healthy', 'Fixture DAG: every task succeeds.',
     'CronTriggerTimetable', 'At 06:00', 'At 06:00', false, true, false, '{}', null, null,
     16, 1, 0, false, false, false, null,
     '2026-01-16 06:00:00+00', '2026-01-16 06:00:00+00', '2026-01-16 06:00:00+00', null, null,
     '2026-01-16 06:00:00+00'),
    ('ui_parity_failed', false, false, false, false, '2026-01-15 11:59:00+00', 0.02, null,
     '/opt/airflow/dags/ui_parity_failed.py', 'ui_parity_failed.py', 'ui_parity', 'fixture-1',
     'ui-parity', 'UI parity failed', 'Fixture DAG: a failed run with retries and an upstream failure.',
     'CronTriggerTimetable', 'At 05:00', 'At 05:00', false, true, false, '{}', null, null,
     16, 1, 0, false, false, false, null,
     '2026-01-16 05:00:00+00', '2026-01-16 05:00:00+00', '2026-01-16 05:00:00+00', null, null,
     '2026-01-16 05:00:00+00'),
    ('ui_parity_states', true, false, false, false, '2026-01-15 11:59:00+00', 0.02, null,
     '/opt/airflow/dags/ui_parity_states.py', 'ui_parity_states.py', 'ui_parity', 'fixture-1',
     'ui-parity', 'UI parity states', 'Fixture DAG: a running run with tasks in every display state.',
     'CronTriggerTimetable', 'Every hour', 'Every hour', false, true, false, '{}', null, null,
     16, 1, 0, false, false, false, null,
     '2026-01-15 12:00:00+00', '2026-01-15 12:00:00+00', '2026-01-15 12:00:00+00', null, null,
     '2026-01-15 12:00:00+00'),
    ('ui_parity_mapped', false, false, false, false, '2026-01-15 11:59:00+00', 0.02, null,
     '/opt/airflow/dags/ui_parity_mapped.py', 'ui_parity_mapped.py', 'ui_parity', 'fixture-1',
     'ui-parity', 'UI parity mapped', 'Fixture DAG: a mapped task with three instances.',
     'CronTriggerTimetable', 'At 07:00', 'At 07:00', false, true, false, '{}', null, null,
     16, 1, 0, false, false, false, null,
     '2026-01-16 07:00:00+00', '2026-01-16 07:00:00+00', '2026-01-16 07:00:00+00', null, null,
     '2026-01-16 07:00:00+00'),
    ('ui_parity_partitioned', false, false, false, false, '2026-01-15 11:59:00+00', 0.02, null,
     '/opt/airflow/dags/ui_parity_partitioned.py', 'ui_parity_partitioned.py', 'ui_parity',
     'fixture-1', 'ui-parity', 'UI parity partitioned',
     'Fixture DAG: partitioned runs for the asset partitions tab.',
     'PartitionedAssetTimetable', 'Partitioned Asset', 'Partitioned Asset', true, false, true,
     '[]', null, null, 16, 1, 0, false, false, false, null,
     null, null, null, null, null, null);

-- The assets list filters on `asset_active`, which is derived from these producer/consumer rows.
insert into task_outlet_asset_reference (asset_id, dag_id, task_id, allow_consumer_teams,
                                         allow_global_consumers, created_at, updated_at) values
    (920001, 'ui_parity_healthy', 'load', null, true, '2026-01-10 09:00:00+00',
     '2026-01-15 06:00:30+00'),
    (920002, 'ui_parity_healthy', 'load', null, true, '2026-01-10 09:00:00+00',
     '2026-01-15 06:00:40+00'),
    (920002, 'ui_parity_partitioned', 'load', null, true, '2026-01-10 09:00:00+00',
     '2026-01-15 06:00:40+00');

insert into asset_active (name, uri) values
    ('ui_parity_raw_orders', 's3://ui-parity/raw/orders'),
    ('ui_parity_curated_orders', 's3://ui-parity/curated/orders');

insert into dag_owner_attributes (dag_id, owner, link) values
    ('ui_parity_healthy', 'ui-parity', 'https://airflow.apache.org/'),
    ('ui_parity_failed', 'ui-parity', 'https://airflow.apache.org/'),
    ('ui_parity_states', 'ui-parity', 'https://airflow.apache.org/'),
    ('ui_parity_mapped', 'ui-parity', 'https://airflow.apache.org/'),
    ('ui_parity_partitioned', 'ui-parity', 'https://airflow.apache.org/');

insert into dag_tag (name, dag_id)
select tag.name, dag.dag_id
from (values ('ui-parity'), ('fixture')) as tag(name)
cross join (values ('ui_parity_healthy'), ('ui_parity_failed'), ('ui_parity_states'),
            ('ui_parity_mapped'), ('ui_parity_partitioned')) as dag(dag_id);

insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, version_data,
                         created_at, last_updated) values
    ('00000000-0000-4000-8000-000000000001', 1, 'ui_parity_healthy', 'ui_parity', 'fixture-1',
     null, '2026-01-15 11:59:00+00', '2026-01-15 11:59:00+00'),
    ('00000000-0000-4000-8000-000000000002', 1, 'ui_parity_failed', 'ui_parity', 'fixture-1',
     null, '2026-01-15 11:59:00+00', '2026-01-15 11:59:00+00'),
    ('00000000-0000-4000-8000-000000000003', 1, 'ui_parity_states', 'ui_parity', 'fixture-1',
     null, '2026-01-15 11:59:00+00', '2026-01-15 11:59:00+00'),
    ('00000000-0000-4000-8000-000000000004', 1, 'ui_parity_mapped', 'ui_parity', 'fixture-1',
     null, '2026-01-15 11:59:00+00', '2026-01-15 11:59:00+00'),
    ('00000000-0000-4000-8000-000000000005', 1, 'ui_parity_partitioned', 'ui_parity',
     'fixture-1', null, '2026-01-15 11:59:00+00', '2026-01-15 11:59:00+00');

insert into dag_run (
    id, dag_id, queued_at, logical_date, start_date, end_date, state, run_id, creating_job_id,
    run_type, triggered_by, triggering_user_name, conf, data_interval_start, data_interval_end,
    run_after, last_scheduling_decision, log_template_id, created_at, updated_at, clear_number,
    backfill_id, bundle_version, scheduled_by_job_id, context_carrier, created_dag_version_id,
    partition_key, partition_date
) values
    (910001, 'ui_parity_healthy', '2026-01-15 06:00:00+00', '2026-01-15 06:00:00+00',
     '2026-01-15 06:00:03+00', '2026-01-15 06:00:51+00', 'success',
     'scheduled__2026-01-15T06:00:00+00:00', null, 'scheduled', 'TIMETABLE', null, null,
     '2026-01-15 06:00:00+00', '2026-01-15 06:00:00+00', '2026-01-15 06:00:00+00',
     '2026-01-15 06:00:02+00', 2, '2026-01-15 06:00:00+00', '2026-01-15 06:00:51+00', 0,
     null, 'fixture-1', null, null, '00000000-0000-4000-8000-000000000001', null, null),
    (910002, 'ui_parity_failed', '2026-01-15 05:00:00+00', '2026-01-15 05:00:00+00',
     '2026-01-15 05:00:04+00', '2026-01-15 05:02:10+00', 'failed',
     'scheduled__2026-01-15T05:00:00+00:00', null, 'scheduled', 'TIMETABLE', null, null,
     '2026-01-15 05:00:00+00', '2026-01-15 05:00:00+00', '2026-01-15 05:00:00+00',
     '2026-01-15 05:00:02+00', 2, '2026-01-15 05:00:00+00', '2026-01-15 05:02:10+00', 0,
     null, 'fixture-1', null, null, '00000000-0000-4000-8000-000000000002', null, null),
    (910003, 'ui_parity_states', '2026-01-15 10:59:58+00', '2026-01-15 11:00:00+00',
     '2026-01-15 11:00:05+00', null, 'running',
     'scheduled__2026-01-15T11:00:00+00:00', null, 'scheduled', 'TIMETABLE', null, null,
     '2026-01-15 11:00:00+00', '2026-01-15 11:00:00+00', '2026-01-15 11:00:00+00',
     '2026-01-15 11:00:02+00', 2, '2026-01-15 11:00:00+00', '2026-01-15 11:00:05+00', 0,
     null, 'fixture-1', null, null, '00000000-0000-4000-8000-000000000003', null, null),
    (910004, 'ui_parity_states', null, '2026-01-15 11:50:00+00', null, null, 'queued',
     'manual__2026-01-15T11:50:00+00:00', null, 'manual', 'UI', 'airflow', null,
     '2026-01-15 11:50:00+00', '2026-01-15 11:50:00+00', '2026-01-15 11:50:00+00', null, 2,
     '2026-01-15 11:50:00+00', '2026-01-15 11:50:00+00', 0, null, 'fixture-1', null, null,
     '00000000-0000-4000-8000-000000000003', null, null),
    (910005, 'ui_parity_mapped', '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00',
     '2026-01-15 07:00:03+00', '2026-01-15 07:00:30+00', 'success',
     'scheduled__2026-01-15T07:00:00+00:00', null, 'scheduled', 'TIMETABLE', null, null,
     '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00',
     '2026-01-15 07:00:02+00', 2, '2026-01-15 07:00:00+00', '2026-01-15 07:00:30+00', 0,
     null, 'fixture-1', null, null, '00000000-0000-4000-8000-000000000004', null, null),
    (910011, 'ui_parity_partitioned', '2026-01-14 06:00:00+00', '2026-01-14 06:00:00+00',
     '2026-01-14 06:00:03+00', '2026-01-14 06:10:00+00', 'success',
     'partitioned__2026-01-14', null, 'scheduled', 'TIMETABLE', null, null,
     '2026-01-14 06:00:00+00', '2026-01-14 06:00:00+00', '2026-01-14 06:00:00+00',
     '2026-01-14 06:00:02+00', 2, '2026-01-14 06:00:00+00', '2026-01-14 06:10:00+00', 0,
     null, 'fixture-1', null, null, '00000000-0000-4000-8000-000000000005',
     '2026-01-14', null),
    (910012, 'ui_parity_partitioned', '2026-01-15 10:15:00+00', '2026-01-15 10:15:00+00',
     '2026-01-15 10:15:05+00', null, 'running', 'partitioned__2026-01-15', null,
     'scheduled', 'TIMETABLE', null, null, '2026-01-15 10:15:00+00',
     '2026-01-15 10:15:00+00', '2026-01-15 10:15:00+00', '2026-01-15 10:15:02+00', 2,
     '2026-01-15 10:15:00+00', '2026-01-15 10:15:05+00', 0, null, 'fixture-1', null, null,
     '00000000-0000-4000-8000-000000000005', '2026-01-15', null),
    (910013, 'ui_parity_partitioned', '2026-01-13 08:00:00+00', '2026-01-13 08:00:00+00',
     '2026-01-13 08:00:03+00', '2026-01-13 08:05:00+00', 'failed',
     'partitioned__2026-01-13', null, 'scheduled', 'TIMETABLE', null, null,
     '2026-01-13 08:00:00+00', '2026-01-13 08:00:00+00', '2026-01-13 08:00:00+00',
     '2026-01-13 08:00:02+00', 2, '2026-01-13 08:00:00+00', '2026-01-13 08:05:00+00', 0,
     null, 'fixture-1', null, null, '00000000-0000-4000-8000-000000000005',
     '2026-01-13', null),
    (910014, 'ui_parity_partitioned', '2026-01-15 07:30:00+00', '2026-01-15 07:30:00+00',
     '2026-01-15 07:30:03+00', '2026-01-15 07:35:00+00', 'success',
     'partitioned_consumer__2026-01-14', null, 'scheduled', 'TIMETABLE', null, null,
     '2026-01-15 07:30:00+00', '2026-01-15 07:30:00+00', '2026-01-15 07:30:00+00',
     '2026-01-15 07:30:02+00', 2, '2026-01-15 07:30:00+00', '2026-01-15 07:35:00+00', 0,
     null, 'fixture-1', null, null, '00000000-0000-4000-8000-000000000005', null, null);

insert into dag_run_note (dag_run_id, user_id, content, created_at, updated_at) values
    (910002, '1', 'Fixture note: the failure is intentional.', '2026-01-15 05:03:00+00',
     '2026-01-15 05:03:00+00');

-- One row per fixture DAG. `working_set` is always true so the partial unique keys hold.
insert into task_instance (
    id, task_id, dag_id, run_id, region_index, region_id, start_date, end_date, duration, state,
    try_number, max_tries, working_set, archived_reason, hostname, unixname, pool, pool_slots,
    queue, priority_weight, operator, custom_operator_name, is_stub, queued_dttm, scheduled_dttm,
    queued_by_job_id, last_heartbeat_at, pid, executor, executor_config, updated_at,
    rendered_map_index, context_carrier, external_executor_id, trigger_id, trigger_timeout,
    next_method, next_kwargs, task_display_name, dag_version_id, retry_delay_override, retry_reason,
    retry_at
) values
    -- Healthy run: all success.
    ('20000000-0000-4000-8000-000000000001', 'extract', 'ui_parity_healthy',
     'scheduled__2026-01-15T06:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 06:00:03+00', '2026-01-15 06:00:08+00', 5, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 06:00:00+00', '2026-01-15 06:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 06:00:08+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000001', null, null, null),
    ('20000000-0000-4000-8000-000000000002', 'transform_a', 'ui_parity_healthy',
     'scheduled__2026-01-15T06:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 06:00:09+00', '2026-01-15 06:00:19+00', 10, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 06:00:00+00', '2026-01-15 06:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 06:00:19+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000001', null, null, null),
    ('20000000-0000-4000-8000-000000000003', 'transform_b', 'ui_parity_healthy',
     'scheduled__2026-01-15T06:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 06:00:09+00', '2026-01-15 06:00:21+00', 12, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 06:00:00+00', '2026-01-15 06:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 06:00:21+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000001', null, null, null),
    ('20000000-0000-4000-8000-000000000004', 'load', 'ui_parity_healthy',
     'scheduled__2026-01-15T06:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 06:00:22+00', '2026-01-15 06:00:40+00', 18, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 06:00:00+00', '2026-01-15 06:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 06:00:40+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000001', null, null, null),
    ('20000000-0000-4000-8000-000000000005', 'report', 'ui_parity_healthy',
     'scheduled__2026-01-15T06:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 06:00:41+00', '2026-01-15 06:00:51+00', 10, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 06:00:00+00', '2026-01-15 06:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 06:00:51+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000001', null, null, null),
    -- Failed run: failed after retries, with an upstream failure and a cleanup task.
    ('20000000-0000-4000-8000-000000000006', 'prepare', 'ui_parity_failed',
     'scheduled__2026-01-15T05:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 05:00:04+00', '2026-01-15 05:00:09+00', 5, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 05:00:00+00', '2026-01-15 05:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 05:00:09+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000002', null, null, null),
    ('20000000-0000-4000-8000-000000000007', 'failing_task', 'ui_parity_failed',
     'scheduled__2026-01-15T05:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 05:01:50+00', '2026-01-15 05:02:00+00', 10, 'failed', 3, 2, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 05:00:10+00', '2026-01-15 05:00:10+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 05:02:00+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000002', null, null, null),
    ('20000000-0000-4000-8000-000000000008', 'after_failure', 'ui_parity_failed',
     'scheduled__2026-01-15T05:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     null, null, null, 'upstream_failed', 0, 0, true, null, null, null, 'default_pool', 1,
     'default', 1, 'EmptyOperator', null, false, null, '2026-01-15 05:00:10+00', null, null, null,
     'CeleryExecutor', null, '2026-01-15 05:00:10+00', null, null, null, null, null, null, null,
     null, '00000000-0000-4000-8000-000000000002', null, null, null),
    ('20000000-0000-4000-8000-000000000009', 'cleanup', 'ui_parity_failed',
     'scheduled__2026-01-15T05:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 05:00:10+00', '2026-01-15 05:00:15+00', 5, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 05:00:00+00', '2026-01-15 05:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 05:00:15+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000002', null, null, null),
    -- Running states run: every display state, two of them on the fixture pool.
    ('20000000-0000-4000-8000-000000000010', 'state_success', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 11:55:05+00', '2026-01-15 11:55:15+00', 10, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 11:55:00+00', '2026-01-15 11:55:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 11:55:15+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000011', 'state_failed', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 11:55:05+00', '2026-01-15 11:55:35+00', 30, 'failed', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 11:55:00+00', '2026-01-15 11:55:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 11:55:35+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000012', 'state_upstream_failed', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     null, null, null, 'upstream_failed', 0, 0, true, null, null, null, 'default_pool', 1,
     'default', 1, 'EmptyOperator', null, false, null, '2026-01-15 11:55:00+00', null, null, null,
     'CeleryExecutor', null, '2026-01-15 11:55:05+00', null, null, null, null, null, null, null,
     null, '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000013', 'state_running', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 11:56:00+00', null, null, 'running', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'ui_parity_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 11:55:00+00', '2026-01-15 11:55:00+00', null, '2026-01-15 11:59:55+00', 4242,
     'CeleryExecutor', null, '2026-01-15 11:59:55+00', null, null, null, null, null, null, null,
     null, '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000014', 'state_queued', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     null, null, null, 'queued', 0, 0, true, null, null, null, 'ui_parity_pool', 1, 'default', 1,
     'EmptyOperator', null, false, '2026-01-15 11:55:00+00', '2026-01-15 11:55:00+00', null, null,
     null, 'CeleryExecutor', null, '2026-01-15 11:55:00+00', null, null, null, null, null, null,
     null, null, '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000015', 'state_scheduled', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     null, null, null, 'scheduled', 0, 0, true, null, null, null, 'default_pool', 1, 'default', 1,
     'EmptyOperator', null, false, null, '2026-01-15 11:55:00+00', null, null, null,
     'CeleryExecutor', null, '2026-01-15 11:55:00+00', null, null, null, null, null, null, null,
     null, '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000016', 'state_skipped', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 11:55:20+00', '2026-01-15 11:55:20+00', 0, 'skipped', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 11:55:00+00', '2026-01-15 11:55:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 11:55:20+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000017', 'state_up_for_retry', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 11:55:20+00', '2026-01-15 11:55:25+00', 5, 'up_for_retry', 1, 3, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 11:55:00+00', '2026-01-15 11:55:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 11:55:25+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000003', null, null, '2026-01-15 12:00:30+00'),
    ('20000000-0000-4000-8000-000000000018', 'state_deferred', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 11:56:10+00', null, null, 'deferred', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 11:55:00+00', '2026-01-15 11:55:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 11:56:10+00', null, null, null, null, '2026-01-15 12:30:00+00',
     'execute_complete', null, null, '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000019', 'state_awaiting_input', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 11:56:20+00', null, null, 'awaiting_input', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 11:55:00+00', '2026-01-15 11:55:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 11:56:20+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000020', 'group_a.group_first', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 11:56:30+00', '2026-01-15 11:56:40+00', 10, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 11:55:00+00', '2026-01-15 11:55:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 11:56:40+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000003', null, null, null),
    ('20000000-0000-4000-8000-000000000021', 'group_a.group_second', 'ui_parity_states',
     'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     null, null, null, 'scheduled', 0, 0, true, null, null, null, 'default_pool', 1, 'default', 1,
     'EmptyOperator', null, false, null, '2026-01-15 11:55:00+00', null, null, null,
     'CeleryExecutor', null, '2026-01-15 11:55:00+00', null, null, null, null, null, null, null,
     null, '00000000-0000-4000-8000-000000000003', null, null, null),
    -- Mapped DAG: the start task and three expansion rows of `mapped` (rendered a/b/c).
    ('20000000-0000-4000-8000-000000000030', 'start', 'ui_parity_mapped',
     'scheduled__2026-01-15T07:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 07:00:03+00', '2026-01-15 07:00:06+00', 3, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'EmptyOperator', null, false,
     '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 07:00:06+00', null, null, null, null, null, null, null, null,
     '00000000-0000-4000-8000-000000000004', null, null, null),
    ('20000000-0000-4000-8000-000000000031', 'mapped_task', 'ui_parity_mapped',
     'scheduled__2026-01-15T07:00:00+00:00', 0, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 07:00:07+00', '2026-01-15 07:00:10+00', 3, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'BashOperator', null, false,
     '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 07:00:10+00', 'a', null, null, null, null, null, null, 'mapped_task',
     '00000000-0000-4000-8000-000000000004', null, null, null),
    ('20000000-0000-4000-8000-000000000032', 'mapped_task', 'ui_parity_mapped',
     'scheduled__2026-01-15T07:00:00+00:00', 1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 07:00:08+00', '2026-01-15 07:00:12+00', 4, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'BashOperator', null, false,
     '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 07:00:12+00', 'b', null, null, null, null, null, null, 'mapped_task',
     '00000000-0000-4000-8000-000000000004', null, null, null),
    ('20000000-0000-4000-8000-000000000033', 'mapped_task', 'ui_parity_mapped',
     'scheduled__2026-01-15T07:00:00+00:00', 2, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 07:00:09+00', '2026-01-15 07:00:15+00', 6, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'BashOperator', null, false,
     '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 07:00:15+00', 'c', null, null, null, null, null, null, 'mapped_task',
     '00000000-0000-4000-8000-000000000004', null, null, null),
    -- Mapped HITL task: three expansion rows, with map index 1 waiting for a response.
    ('20000000-0000-4000-8000-000000000034', 'mapped_hitl', 'ui_parity_mapped',
     'scheduled__2026-01-15T07:00:00+00:00', 0, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 07:00:07+00', '2026-01-15 07:00:09+00', 2, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'HITLOperator', null, false,
     '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 07:00:09+00', 'a', null, null, null, null, null, null, 'mapped_hitl',
     '00000000-0000-4000-8000-000000000004', null, null, null),
    ('20000000-0000-4000-8000-000000000035', 'mapped_hitl', 'ui_parity_mapped',
     'scheduled__2026-01-15T07:00:00+00:00', 1, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 07:00:10+00', null, null, 'awaiting_input', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'HITLOperator', null, false,
     '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 07:00:10+00', 'b', null, null, null, null, null, null, 'mapped_hitl',
     '00000000-0000-4000-8000-000000000004', null, null, null),
    ('20000000-0000-4000-8000-000000000036', 'mapped_hitl', 'ui_parity_mapped',
     'scheduled__2026-01-15T07:00:00+00:00', 2, '00000000-0000-0000-0000-000000000000',
     '2026-01-15 07:00:08+00', '2026-01-15 07:00:11+00', 3, 'success', 1, 0, true, null,
     'worker-ui-parity', 'airflow', 'default_pool', 1, 'default', 1, 'HITLOperator', null, false,
     '2026-01-15 07:00:00+00', '2026-01-15 07:00:00+00', null, null, null, 'CeleryExecutor', null,
     '2026-01-15 07:00:11+00', 'c', null, null, null, null, null, null, 'mapped_hitl',
     '00000000-0000-4000-8000-000000000004', null, null, null);

insert into task_instance_note (ti_id, user_id, content, created_at, updated_at) values
    ('20000000-0000-4000-8000-000000000007', '1', 'Fixture note: retried three times.',
     '2026-01-15 05:03:00+00', '2026-01-15 05:03:00+00');

insert into hitl_detail (ti_id, options, subject, body, defaults, multiple, params, assignees,
                         created_at, responded_at, responded_by, chosen_options, params_input) values
    ('20000000-0000-4000-8000-000000000019', '["Approve", "Reject"]',
     'Approve the fixture change?', 'The parity fixture waits for a human answer.', null, false,
     '{}', '[{"id": "1", "name": "airflow"}]', '2026-01-15 11:56:20+00', null, null, null, '{}'),
    ('20000000-0000-4000-8000-000000000035', '["Approve", "Reject"]',
     'Approve the mapped fixture b?', 'The parity fixture waits for a human answer.', null, false,
     '{}', '[{"id": "1", "name": "airflow"}]', '2026-01-15 07:00:10+00', null, null, null, '{}');

insert into xcom_v2 (id, task_instance_id, key, value, timestamp, dag_result, mapped_length) values
    ('30000000-0000-4000-8000-000000000001', '20000000-0000-4000-8000-000000000001',
     'return_value', '42', '2026-01-15 06:00:08+00', false, null),
    ('30000000-0000-4000-8000-000000000002', '20000000-0000-4000-8000-000000000002',
     'records', '["a", "b", "c"]', '2026-01-15 06:00:19+00', false, null),
    ('30000000-0000-4000-8000-000000000003', '20000000-0000-4000-8000-000000000010',
     'return_value', '{"ok": true}', '2026-01-15 11:55:15+00', false, null);

-- RT-17 fixture: two entries on transform_a, one expiring and one kept forever.
insert into task_state_store (id, dag_run_id, task_id, region_index, region_id, key, dag_id, run_id,
                              value, updated_at, expires_at) values
    (990001, 910001, 'transform_a', -1, '00000000-0000-0000-0000-000000000000',
     'analysis_cache', 'ui_parity_healthy', 'scheduled__2026-01-15T06:00:00+00:00',
     '"cached: 3"', '2026-01-15 06:00:15+00', '2026-01-22 06:00:15+00'),
    (990002, 910001, 'transform_a', -1, '00000000-0000-0000-0000-000000000000',
     'last_offset', 'ui_parity_healthy', 'scheduled__2026-01-15T06:00:00+00:00',
     '"42"', '2026-01-15 06:00:18+00', null);

-- RT-18 fixture: the rendered templates of extract.
insert into rtif_v2 (id, task_instance_id, rendered_fields, k8s_pod_yaml) values
    ('30000000-0000-4000-8000-000000000010', '20000000-0000-4000-8000-000000000001',
     '{"params": "{\"start_date\": \"2026-01-15\"}", "sql": "SELECT id FROM orders", "note": "plain text"}',
     null);

insert into asset_event (id, asset_id, extra, source_task_id, source_dag_id, source_run_id,
                         source_task_instance_id, source_map_index, "timestamp", partition_key) values
    (970001, 920001, '{}', 'load', 'ui_parity_healthy', 'scheduled__2026-01-15T06:00:00+00:00',
     '20000000-0000-4000-8000-000000000004', -1, '2026-01-15 06:00:30+00', null),
    (970002, 920002, '{}', 'load', 'ui_parity_healthy', 'scheduled__2026-01-15T06:00:00+00:00',
     '20000000-0000-4000-8000-000000000004', -1, '2026-01-15 06:00:40+00', null),
    (970010, 920002, '{}', 'load', 'ui_parity_partitioned', 'partitioned__2026-01-14',
     null, -1, '2026-01-14 06:10:30+00', '2026-01-14'),
    (970011, 920002, '{}', null, null, null, null, -1, '2026-01-12 12:00:00+00', '2026-01-12');

insert into dagrun_asset_event (dag_run_id, event_id) values
    (910001, 970001),
    (910001, 970002),
    (910014, 970010);

insert into log (id, dttm, dag_id, task_id, map_index, event, logical_date, run_id, owner,
                 owner_display_name, extra, try_number, task_instance_id, team_name) values
    (960001, '2026-01-15 06:00:00+00', 'ui_parity_healthy', null, null, 'dagrun_created',
     '2026-01-15 06:00:00+00', 'scheduled__2026-01-15T06:00:00+00:00', 'ui-parity', 'UI Parity', '{}',
     null, null, null),
    (960002, '2026-01-15 06:00:08+00', 'ui_parity_healthy', 'extract', -1,
     'task_instance_state_change', '2026-01-15 06:00:00+00',
     'scheduled__2026-01-15T06:00:00+00:00', 'ui-parity', 'UI Parity',
     '{"state": "success"}', 1, '20000000-0000-4000-8000-000000000001', null),
    (960003, '2026-01-15 05:00:00+00', 'ui_parity_failed', null, null, 'dagrun_created',
     '2026-01-15 05:00:00+00', 'scheduled__2026-01-15T05:00:00+00:00', 'ui-parity', 'UI Parity', '{}',
     null, null, null),
    (960004, '2026-01-15 05:02:00+00', 'ui_parity_failed', 'failing_task', -1,
     'task_instance_state_change', '2026-01-15 05:00:00+00',
     'scheduled__2026-01-15T05:00:00+00:00', 'ui-parity', 'UI Parity',
     '{"state": "failed"}', 3, '20000000-0000-4000-8000-000000000007', null),
    (960005, '2026-01-15 11:55:00+00', null, null, null, 'variable_updated', null, null, 'ui-parity',
     'UI Parity', '{"key": "ui_parity_thresholds"}', null, null, null);

-- Two run deadlines: one missed (failed run) and one pending (healthy run). `callback.data` uses
-- the `ExtendedJSON` serde shape, which is what the deadline route decodes to read `data.path`.
insert into callback (id, type, fetch_method, data, bundle_name, state, output, priority_weight,
                      created_at, trigger_id) values
    ('00000000-0000-4000-8000-0000000000d1', 'triggerer', 'import_path',
     '{"__var": {"path": "ui_parity.notify_missed", "queue": null, "dag_id": "ui_parity_failed"},
       "__type": "dict"}',
     'ui_parity', 'success', null, 1, '2026-01-15 05:00:04+00', null),
    ('00000000-0000-4000-8000-0000000000d2', 'executor', 'import_path',
     '{"__var": {"path": "ui_parity.notify_pending", "executor": null, "dag_id": "ui_parity_healthy"},
       "__type": "dict"}',
     'ui_parity', 'scheduled', null, 1, '2026-01-15 06:00:03+00', null);

insert into deadline (id, created_at, last_updated_at, dagrun_id, deadline_time, missed,
                       callback_id, deadline_alert_id) values
    ('00000000-0000-4000-8000-00000000e001', '2026-01-15 05:00:05+00',
     '2026-01-15 05:00:05+00', 910002, '2026-01-15 05:30:00+00', true,
     '00000000-0000-4000-8000-0000000000d1', null),
    ('00000000-0000-4000-8000-00000000e002', '2026-01-15 06:00:04+00',
     '2026-01-15 06:00:04+00', 910001, '2026-01-15 11:30:00+00', false,
     '00000000-0000-4000-8000-0000000000d2', null);

-- One in-progress and one completed backfill on the healthy Dag: the tab's rows, the header badge
-- and the slot modal all read them. Explicit ids keep them clear of the seeded entities.
insert into backfill (id, dag_id, from_date, to_date, dag_run_conf, is_paused, reprocess_behavior,
                      max_active_runs, created_at, completed_at, updated_at, triggering_user_name) values
    (980001, 'ui_parity_failed', '2026-01-14 00:00:00+00', '2026-01-14 12:00:00+00', '{}', false,
     'none', 1, '2026-01-15 11:00:00+00', '2026-01-15 11:30:00+00', '2026-01-15 11:30:00+00',
     'airflow'),
    (980002, 'ui_parity_failed', '2026-01-13 00:00:00+00', '2026-01-13 06:00:00+00', '{}', false,
     'failed', 2, '2026-01-15 09:58:00+00', '2026-01-15 10:00:00+00', '2026-01-15 10:00:00+00',
     'airflow');

insert into backfill_dag_run (id, backfill_id, dag_run_id, sort_ordinal, exception_reason,
                              logical_date, partition_key) values
    (985001, 980001, null, 1, 'in flight', '2026-01-14 00:00:00+00', null),
    (985002, 980001, null, 2, 'already exists', '2026-01-14 12:00:00+00', null),
    (985003, 980002, 910002, 1, null, '2026-01-13 00:00:00+00', null);

-- Explicit ids were used above; keep the sequences ahead of them so later writes cannot collide.
select setval('dag_run_id_seq', (select greatest(coalesce(max(id), 1), 910014) from dag_run));
select setval('slot_pool_id_seq', (select greatest(coalesce(max(id), 1), 950001) from slot_pool));
select setval('variable_id_seq', (select greatest(coalesce(max(id), 1), 940002) from variable));
select setval('connection_id_seq', (select greatest(coalesce(max(id), 1), 930002) from connection));
select setval('asset_id_seq', (select greatest(coalesce(max(id), 1), 920002) from asset));
select setval('asset_event_id_seq', (select greatest(coalesce(max(id), 1), 970011) from asset_event));
select setval('log_id_seq', (select greatest(coalesce(max(id), 1), 960005) from log));
select setval('backfill_id_seq', (select greatest(coalesce(max(id), 1), 980002) from backfill));
select setval('backfill_dag_run_id_seq', (select greatest(coalesce(max(id), 1), 985003) from backfill_dag_run));

commit;
