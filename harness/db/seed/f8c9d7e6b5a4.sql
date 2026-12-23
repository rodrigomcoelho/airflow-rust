-- Rows for the 0109 (bundle_name backfill) hand port. This revision is between 0093
-- (callback_request -> callback, all rows deleted) and 0109, so the row has to be seeded here:
-- a dag-processor callback whose bundle name only lives inside the serialized request.
-- `data` is ExtendedJSON: every nested object is an {"__type": ..., "__var": ...} envelope,
-- which is what the reference deserialises when it reads the column.
insert into callback (id, type, fetch_method, data, state, output, priority_weight, created_at, trigger_id)
values
  ('33333333-3333-4333-8333-333333333333', 'dag_processor', 'import_path',
   '{"__type": "dict", "__var": {"filepath": "/opt/airflow/dags/example_a.py", "req_data": {"__type": "dict", "__var": {"bundle_name": "dags-folder", "bundle_version": "v1"}}}}'::jsonb,
   'pending', null, 1, '2024-02-01 00:00:00+00', null),
  -- req_data stored as a JSON string and a non-dag-processor row that must stay untouched.
  ('44444444-4444-4444-8444-444444444444', 'dag_processor', 'import_path',
   '{"__type": "dict", "__var": {"req_data": "{\"bundle_name\": \"example_dags\"}"}}'::jsonb,
   'pending', null, 1, '2024-02-01 00:00:00+00', null),
  ('55555555-5555-4555-8555-555555555555', 'triggerer', 'import_path',
   '{"__type": "dict", "__var": {"req_data": {"__type": "dict", "__var": {"bundle_name": "ignored"}}}}'::jsonb,
   'pending', null, 1, '2024-02-01 00:00:00+00', null);
