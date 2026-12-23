-- Rows that only exist at the 3.1.8 starting revision, to exercise the 3.1/3.2 data
-- migrations: 0094 (deadline -> callback) and 0101 (deadline_alert extraction from serialized
-- Dags).

-- Deadline rows: one finished with a real callback, one pending with empty parameters.
insert into deadline (id, dagrun_id, deadline_time, trigger_id, callback_state, callback)
values
  ('11111111-1111-4111-8111-111111111111', 1, '2024-02-01 01:00:00+00', null, 'success',
   '{"__data__": {"path": "airflow.callbacks.my_callback", "kwargs": {"a": 1}}, "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback", "__version__": 0}'::json),
  ('22222222-2222-4222-8222-222222222222', 2, '2024-02-02 01:00:00+00', null, null,
   '{"__data__": {"path": "", "kwargs": {}}, "__classname__": "airflow.sdk.definitions.deadline.AsyncCallback", "__version__": 0}'::json);

-- Serialized Dags whose deadline definitions must become deadline_alert rows.
insert into dag_version (id, version_number, dag_id, created_at, last_updated)
values
  ('aaaaaaaa-0000-4000-8000-000000000001', 1, 'example_a', '2024-02-01 10:00:00+00', '2024-02-01 10:00:00+00'),
  ('aaaaaaaa-0000-4000-8000-000000000003', 1, 'example_b', '2024-02-01 10:00:00+00', '2024-02-01 10:00:00+00');
insert into serialized_dag (dag_id, last_updated, dag_hash, data, data_compressed, id, dag_version_id, created_at)
values
  ('example_a', '2024-02-01 10:00:00+00', 'hash-a',
   '{"__version": 1, "dag": {"dag_id": "example_a", "fileloc": "/opt/airflow/dags/example_a.py", "deadline": [{"__type": "deadline_alert", "__var": {"reference": {"__type": "dagrun", "id": "x"}, "interval": 3600.0, "callback": {"__type": "callback", "path": "airflow.callbacks.f"}}}], "tasks": []}}'::json,
   null, 'aaaaaaaa-0000-4000-8000-000000000002', 'aaaaaaaa-0000-4000-8000-000000000001',
   '2024-02-01 10:00:00+00'),
  -- A compressed document with deadline data: 0101 must rewrite the document and the hash.
  ('example_b', '2024-02-01 10:00:00+00', 'hash-b', null,
   decode('789c5d8ed10e82300c457f85ecd900bef8e0af18b2145670a18e659b2821fb775b54627cdadde9697a57a5f58c21dac9a973713c14cac0c06995575bc351e1136e9e50b78ac7bd25a4a9135e4d3e5560434fd3a3623d56bb59fa45648360c83a64fbb2f2a5b478c93bd740189298dc02c27637608f015d87dbef6707867077e2be5b2d2a4b7609c30cc4e4549735930e885ae8c6bff51db3e2215d857dba97df592c0795736e584910c728b59b9c5fce1d5e02', 'hex'),
   'aaaaaaaa-0000-4000-8000-000000000004', 'aaaaaaaa-0000-4000-8000-000000000003',
   '2024-02-01 10:00:00+00');
