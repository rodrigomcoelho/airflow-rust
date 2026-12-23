-- Realistic rows on the 2.6.2 base schema, before any upgrade. Every later starting
-- revision inherits them through the reference chain, so each migration sees rows in the
-- shapes it was written for (runs, mapped tasks, XComs, notes, connections, pools,
-- datasets, serialized Dags, FAB users).
--
-- Ids are explicit and the sequences are advanced at the end; timestamps are far from the
-- upgrade's clock so the comparator can tell preserved values from generated ones.

-- FAB users and roles --------------------------------------------------------
insert into ab_role (id, name) values (1, 'Admin'), (5, 'Op'), (2, 'Viewer'), (3, 'User'), (4, 'Public');
insert into ab_user (id, first_name, last_name, username, email, password, active, login_count,
                     created_on, changed_on)
values
  (1, 'Admin', 'User', 'admin', 'admin@example.com', 'pbkdf2:sha256:admin', true, 12,
   '2024-01-02 03:04:05', '2024-01-02 03:04:05'),
  (2, 'Vera', 'Viewer', 'viewer', 'viewer@example.com', 'pbkdf2:sha256:viewer', true, 1,
   '2024-01-03 03:04:05', '2024-01-03 03:04:05'),
  (3, 'Otto', 'Operator', 'operator', 'operator@example.com', 'pbkdf2:sha256:operator', false, 0,
   '2024-01-04 03:04:05', '2024-01-04 03:04:05');
insert into ab_user_role (id, user_id, role_id) values (1, 1, 1), (2, 2, 2), (3, 3, 5);
insert into ab_register_user (id, first_name, last_name, username, email, password,
                              registration_date, registration_hash)
values (1, 'Reg', 'User', 'registered', 'registered@example.com', 'pbkdf2:sha256:reg',
        '2024-01-05 03:04:05', 'hash-1');
insert into ab_permission (id, name) values (1, 'can_edit'), (2, 'can_read'), (3, 'can_delete');
insert into ab_view_menu (id, name) values (1, 'DAGs'), (2, 'Connections'), (3, 'Admin');
insert into ab_permission_view (id, permission_id, view_menu_id) values (1, 2, 1), (2, 1, 2), (3, 2, 3);
insert into ab_permission_view_role (id, permission_view_id, role_id) values (1, 1, 1), (2, 2, 1), (3, 3, 2);

-- Connections, variables and pools -------------------------------------------
insert into connection (id, conn_id, conn_type, description, host, schema, login, password, port,
                        is_encrypted, is_extra_encrypted, extra)
values
  (1, 'postgres_default', 'postgres', 'the metadata database', 'postgres', 'airflow', 'airflow',
   'airflow', 5432, false, false, '{"sslmode": "disable"}'),
  (2, 'http_default', 'http', null, 'example.com', null, null, null, 443, false, false,
   '{"timeout": 30}'),
  (3, 'aws_default', 'aws', null, null, null, 'AKIAEXAMPLE', 'c2VjcmV0', null, true, true, null);
insert into variable (id, key, val, description, is_encrypted)
values (1, 'plain_var', 'plain value', 'a plain variable', false),
       (2, 'secret_var', 'Z0FBQUFBQm5zZWNyZXQ=', 'an encrypted variable', true),
       (3, 'empty_var', '', null, false);
insert into slot_pool (id, pool, slots, description)
values (2, 'team_pool', 7, 'A team pool'), (3, 'deferred_pool', 3, 'Pool with deferred slots');

-- Dag metadata ---------------------------------------------------------------
insert into dag (dag_id, max_active_tasks, has_task_concurrency_limits, root_dag_id, is_paused,
                 is_subdag, is_active, last_parsed_time, fileloc, processor_subdir, owners,
                 description, schedule_interval, timetable_description, max_active_runs,
                 has_import_errors, next_dagrun)
values
  ('example_a', 16, false, null, false, false, true, '2024-02-01 10:00:00+00',
   '/opt/airflow/dags/example_a.py', '/opt/airflow/dags', 'airflow', 'First example', '@daily',
   'At 00:00', 3, false, '2024-02-02 00:00:00+00'),
  ('example_b', 4, true, null, true, false, true, '2024-02-01 10:00:00+00',
   '/opt/airflow/dags/example_b.py', '/opt/airflow/dags', 'team', 'Second example',
   '0 12 * * *', 'At 12:00', 1, true, '2024-02-02 12:00:00+00'),
  ('sub_dag', 2, false, 'example_a', false, true, false, '2024-02-01 10:00:00+00',
   '/opt/airflow/dags/sub.py', '/opt/airflow/dags', 'airflow', null, null, null, null, false, null);
insert into dag_tag (name, dag_id) values ('tag-a', 'example_a'), ('tag-b', 'example_a'), ('tag-c', 'example_b');
insert into dag_owner_attributes (dag_id, owner, link) values ('example_a', 'airflow', 'https://example.com/airflow');

-- Dag runs: pickled conf, plain conf marker and null conf --------------------
insert into dag_run (id, dag_id, execution_date, run_id, run_type, queued_at, start_date, end_date,
                     state, creating_job_id, external_trigger, conf, data_interval_start,
                     data_interval_end, last_scheduling_decision, dag_hash, log_template_id, updated_at)
values
  (1, 'example_a', '2024-02-01 00:00:00+00', 'scheduled__2024-02-01', 'scheduled',
   '2024-02-01 00:00:01+00', '2024-02-01 00:00:02+00', '2024-02-01 00:05:00+00', 'success', null,
   false, decode('80049517000000000000007d948c086b65795f6e616d65948c0576616c756594732e', 'hex'),
   '2024-01-31 00:00:00+00', '2024-02-01 00:00:00+00', null, 'hash-a', 1, '2024-02-01 00:05:00+00'),
  (2, 'example_a', '2024-02-02 00:00:00+00', 'manual__2024-02-02', 'manual',
   '2024-02-02 00:00:01+00', '2024-02-02 00:00:02+00', null, 'running', null, true,
   decode('80049532000000000000007d94288c0b6e65737465645f6c697374945d94284b014b024b03658c096e756d5f666c6f6174944740091eb851eb851f752e', 'hex'),
   '2024-02-01 00:00:00+00', '2024-02-02 00:00:00+00', null, 'hash-a', 1, '2024-02-02 00:00:02+00'),
  (3, 'example_b', '2024-02-01 12:00:00+00', 'scheduled__2024-02-01T12', 'scheduled',
   null, null, null, 'queued', null, false, decode('80057d942e', 'hex'),
   '2024-01-31 12:00:00+00', '2024-02-01 12:00:00+00', null, 'hash-b', 1, null),
  (4, 'example_b', '2024-02-02 12:00:00+00', 'manual__2024-02-02T12', 'manual',
   null, null, null, 'failed', null, true, null, null, null, null, 'hash-b', 1, null),
  -- conf shapes the 3.0 migration must convert, keep or drop exactly like the reference:
  -- NUL characters in strings and keys, an OrderedDict, a datetime (json.dumps rejects it)
  -- and an unreadable pickle.
  (5, 'example_a', '2024-02-03 00:00:00+00', 'conf_nul', 'manual',
   null, null, null, 'success', null, true,
   decode('8004953b000000000000007d94288c066e6573746564947d948c046c697374945d94288c03610062944b0147400400000000000065738c046b006579948c047600616c94752e', 'hex'),
   null, null, null, 'hash-a', 1, null),
  (6, 'example_a', '2024-02-04 00:00:00+00', 'conf_ordered', 'manual',
   null, null, null, 'success', null, true,
   decode('8004953a000000000000008c0b636f6c6c656374696f6e73948c0b4f72646572656444696374949394295294288c0161944b018c0162947d948c0163945d944b026173752e', 'hex'),
   null, null, null, 'hash-a', 1, null),
  (7, 'example_a', '2024-02-05 00:00:00+00', 'conf_datetime', 'manual',
   null, null, null, 'success', null, true,
   decode('80049534000000000000007d948c047768656e948c086461746574696d65948c086461746574696d65949394430a07e801010000000000009485945294732e', 'hex'),
   null, null, null, 'hash-a', 1, null),
  (8, 'example_a', '2024-02-06 00:00:00+00', 'conf_garbage', 'manual',
   null, null, null, 'success', null, true, decode('8005ff', 'hex'),
   null, null, null, 'hash-a', 1, null);
insert into dag_run_note (dag_run_id, created_at, updated_at, user_id, content)
values (1, '2024-02-01 00:06:00+00', '2024-02-01 00:06:00+00', 1, 'run one looked fine'),
       (2, '2024-02-02 00:06:00+00', '2024-02-02 00:06:00+00', 2, 'still running');

insert into trigger (id, classpath, kwargs, created_date, triggerer_id)
values (1, 'airflow.triggers.temporal.DateTimeTrigger', '{"moment": "2024-02-02T00:00:00+00:00"}',
        '2024-02-02 12:00:00+00', null);

-- Task instances: a mapped family plus a bulk block past the migration batch size.
insert into task_instance (task_id, dag_id, run_id, map_index, pool, pool_slots, start_date,
                           end_date, duration, state, try_number, max_tries, hostname, unixname,
                           job_id, queue, priority_weight, operator, queued_dttm, queued_by_job_id,
                           pid, executor_config, updated_at, external_executor_id, trigger_id,
                           trigger_timeout, next_method, next_kwargs)
values
  ('t1', 'example_a', 'scheduled__2024-02-01', -1, 'default_pool', 1, '2024-02-01 00:00:03+00',
   '2024-02-01 00:04:00+00', 237, 'success', 1, 2, 'host-1', 'unix-1', null, 'default', 1,
   'BashOperator', '2024-02-01 00:00:02+00', null, 111, null, '2024-02-01 00:04:00+00', null, null,
   null, null, null),
  ('t1', 'example_a', 'scheduled__2024-02-01', 0, 'team_pool', 2, '2024-02-01 00:00:03+00',
   '2024-02-01 00:04:00+00', 237, 'success', 1, 2, 'host-1', 'unix-1', null, 'default', 1,
   'BashOperator', '2024-02-01 00:00:02+00', null, 112, null, '2024-02-01 00:04:00+00', null, null,
   null, null, null),
  ('t1', 'example_a', 'scheduled__2024-02-01', 1, 'team_pool', 2, '2024-02-01 00:00:03+00',
   null, null, 'failed', 2, 2, 'host-1', 'unix-1', null, 'default', 1,
   'BashOperator', '2024-02-01 00:00:02+00', null, 113, null, '2024-02-01 00:03:00+00', null, null,
   null, null, null),
  ('t2', 'example_b', 'manual__2024-02-02T12', -1, 'deferred_pool', 1, '2024-02-02 12:00:03+00',
   null, null, 'deferred', 1, 0, 'host-2', 'unix-2', null, 'high', 3,
   'PythonOperator', '2024-02-02 12:00:02+00', null, 114, null, '2024-02-02 12:00:03+00', null, 1,
   '2024-02-02 13:00:00+00', 'reschedule', '{"try": 2}'),
  ('t2', 'example_b', 'manual__2024-02-02T12', 0, 'deferred_pool', 1, '2024-02-02 12:00:03+00',
   null, null, 'up_for_retry', 3, 5, 'host-2', 'unix-2', null, 'high', 3,
   'PythonOperator', '2024-02-02 12:00:02+00', null, 115, null, '2024-02-02 12:00:03+00', null, null,
   null, null, null);
-- 12000 rows so the 3.0 UUID backfill needs more than one batch (default batch 10000).
insert into task_instance (task_id, dag_id, run_id, map_index, pool, pool_slots, start_date,
                           end_date, duration, state, try_number, max_tries, hostname, queue,
                           priority_weight, operator, queued_dttm, updated_at)
select 'bulk_' || n, 'example_a', 'scheduled__2024-02-01', -1, 'default_pool', 1,
       '2024-02-01 00:00:00+00'::timestamptz + n * interval '1 second',
       '2024-02-01 00:01:00+00'::timestamptz + n * interval '1 second', 60, 'success', 1, 1,
       'host-bulk', 'default', 1, 'PythonOperator',
       '2024-02-01 00:00:00+00'::timestamptz + n * interval '1 second',
       '2024-02-01 00:01:00+00'::timestamptz + n * interval '1 second'
from generate_series(1, 12000) as n;

insert into rendered_task_instance_fields (dag_id, task_id, run_id, map_index, rendered_fields, k8s_pod_yaml)
values ('example_a', 't1', 'scheduled__2024-02-01', -1, '{"params": {"x": 1}}', null),
       ('example_a', 't1', 'scheduled__2024-02-01', 0, '{"params": {"x": 2}}', '{"kind": "Pod"}');
insert into task_fail (id, task_id, dag_id, run_id, map_index, start_date, end_date, duration)
values (1, 't1', 'example_a', 'scheduled__2024-02-01', 1, '2024-02-01 00:00:03+00',
        '2024-02-01 00:03:00+00', 177);
insert into task_map (dag_id, task_id, run_id, map_index, length, keys)
values ('example_a', 't1', 'scheduled__2024-02-01', -1, 2, '["0", "1"]');
insert into task_reschedule (id, task_id, dag_id, run_id, map_index, try_number, start_date,
                             end_date, duration, reschedule_date)
values (1, 't2', 'example_b', 'manual__2024-02-02T12', -1, 1, '2024-02-02 12:00:03+00',
        '2024-02-02 12:01:00+00', 57, '2024-02-02 12:05:00+00');
insert into task_instance_note (task_id, dag_id, run_id, map_index, created_at, updated_at, user_id, content)
values ('t1', 'example_a', 'scheduled__2024-02-01', -1, '2024-02-01 00:05:00+00',
        '2024-02-01 00:05:00+00', 1, 'looked at this one'),
       ('t2', 'example_b', 'manual__2024-02-02T12', 0, '2024-02-02 12:05:00+00',
        '2024-02-02 12:05:00+00', 2, 'retrying');

-- XComs: JSON text, a pickled blob and an empty value.
insert into xcom (dag_run_id, task_id, map_index, key, dag_id, run_id, timestamp, value)
values
  (1, 't1', -1, 'return_value', 'example_a', 'scheduled__2024-02-01', '2024-02-01 00:04:00+00',
   convert_to('{"count": 3}', 'UTF8')),
  (1, 't1', 0, 'return_value', 'example_a', 'scheduled__2024-02-01', '2024-02-01 00:04:00+00',
   convert_to('"a string"', 'UTF8')),
  (1, 't1', 1, 'return_value', 'example_a', 'scheduled__2024-02-01', '2024-02-01 00:04:00+00',
   decode('80055d710128', 'hex')),
  (2, 't2', -1, 'pushed', 'example_b', 'manual__2024-02-02T12', '2024-02-02 12:04:00+00',
   convert_to('[1, 2, 3]', 'UTF8')),
  (2, 't2', 0, 'null_value', 'example_b', 'manual__2024-02-02T12', '2024-02-02 12:04:00+00', null);

-- Datasets (assets), events and references.
insert into dataset (id, uri, extra, created_at, updated_at, is_orphaned)
values (1, 's3://bucket/one', '{}', '2024-02-01 00:00:00+00', '2024-02-01 00:00:00+00', false),
       (2, 's3://bucket/two', '{"k": "v"}', '2024-02-01 00:00:00+00', '2024-02-01 00:00:00+00', true);
insert into dataset_event (id, dataset_id, extra, timestamp, source_task_id, source_dag_id,
                           source_run_id, source_map_index)
values (1, 1, '{"e": 1}', '2024-02-01 01:00:00+00', 't1', 'example_a', 'scheduled__2024-02-01', -1),
       (2, 2, '{}', '2024-02-01 02:00:00+00', null, null, null, null);
insert into dag_schedule_dataset_reference (dataset_id, dag_id, created_at, updated_at)
values (1, 'example_a', '2024-02-01 00:00:00+00', '2024-02-01 00:00:00+00');
insert into task_outlet_dataset_reference (dataset_id, dag_id, task_id, created_at, updated_at)
values (1, 'example_a', 't1', '2024-02-01 00:00:00+00', '2024-02-01 00:00:00+00');
insert into dataset_dag_run_queue (dataset_id, target_dag_id, created_at)
values (1, 'example_a', '2024-02-01 01:00:00+00');
insert into dagrun_dataset_event (dag_run_id, event_id) values (1, 1);

-- Serialized Dags and code.
insert into serialized_dag (dag_id, fileloc, fileloc_hash, last_updated, dag_hash, data,
                           data_compressed, processor_subdir)
values
  ('example_a', '/opt/airflow/dags/example_a.py', 111, '2024-02-01 10:00:00+00', 'hash-a',
   '{"__version": 1, "dag": {"dag_id": "example_a", "tasks": []}}'::json, null, '/opt/airflow/dags'),
  ('example_b', '/opt/airflow/dags/example_b.py', 222, '2024-02-01 10:00:00+00', 'hash-b',
   null, decode('789cab568a8f2f4b2d2acecccf53b25230d451504a494c07b2aa41747c660a90a9945a91985b90931a9fa404942e492cce2e068a46c7d6d6020052561349', 'hex'),
   '/opt/airflow/dags');
insert into dag_code (fileloc_hash, fileloc, last_updated, source_code)
values (111, '/opt/airflow/dags/example_a.py', '2024-02-01 10:00:00+00', 'print("a")'),
       (222, '/opt/airflow/dags/example_b.py', '2024-02-01 10:00:00+00', 'print("b")');
insert into dag_pickle (id, pickle, created_dttm, pickle_hash) values (1, decode('8005', 'hex'), '2024-02-01 10:00:00+00', 1);

-- Jobs, logs, triggers, import errors, callback requests.
insert into job (id, dag_id, state, job_type, start_date, end_date, latest_heartbeat,
                 executor_class, hostname, unixname)
values (1, null, 'running', 'SchedulerJob', '2024-02-01 00:00:00+00', null, '2024-02-01 00:10:00+00',
        'CeleryExecutor', 'scheduler-host', 'unix'),
       (2, 'example_a', 'success', 'LocalTaskJob', '2024-02-01 00:00:00+00',
        '2024-02-01 00:05:00+00', '2024-02-01 00:05:00+00', 'CeleryExecutor', 'worker-host', 'unix');
insert into log (id, dttm, dag_id, task_id, map_index, event, execution_date, owner, extra)
values (1, '2024-02-01 00:05:00+00', 'example_a', 't1', -1, 'task_instance_state', '2024-02-01 00:00:00+00',
        'airflow', '{"state": "success"}'),
       (2, '2024-02-01 00:06:00+00', null, null, null, null, null, null, null);
insert into import_error (id, timestamp, filename, stacktrace)
values (1, '2024-02-01 10:00:00+00', '/opt/airflow/dags/broken.py', 'Traceback (most recent call last): ...');
insert into callback_request (id, created_at, priority_weight, callback_data, callback_type, processor_subdir)
values (1, '2024-02-01 00:00:00+00', 1, '{"msg": "callback"}', 'dag_processor', '/opt/airflow/dags');

-- Explicit ids above: move every serial sequence past them.
select setval('ab_role_id_seq', (select max(id) from ab_role));
select setval('ab_user_id_seq', (select max(id) from ab_user));
select setval('ab_user_role_id_seq', (select max(id) from ab_user_role));
select setval('ab_register_user_id_seq', (select max(id) from ab_register_user));
select setval('ab_permission_id_seq', (select max(id) from ab_permission));
select setval('ab_view_menu_id_seq', (select max(id) from ab_view_menu));
select setval('ab_permission_view_id_seq', (select max(id) from ab_permission_view));
select setval('ab_permission_view_role_id_seq', (select max(id) from ab_permission_view_role));
select setval('connection_id_seq', (select max(id) from connection));
select setval('variable_id_seq', (select max(id) from variable));
select setval('slot_pool_id_seq', (select max(id) from slot_pool));
select setval('dag_run_id_seq', (select max(id) from dag_run));
select setval('dataset_id_seq', (select max(id) from dataset));
select setval('dataset_event_id_seq', (select max(id) from dataset_event));
select setval('task_fail_id_seq', (select max(id) from task_fail));
select setval('task_reschedule_id_seq', (select max(id) from task_reschedule));
select setval('job_id_seq', (select max(id) from job));
select setval('log_id_seq', (select max(id) from log));
select setval('trigger_id_seq', (select max(id) from trigger));
select setval('import_error_id_seq', (select max(id) from import_error));
select setval('callback_request_id_seq', (select max(id) from callback_request));
select setval('dag_pickle_id_seq', (select max(id) from dag_pickle));
