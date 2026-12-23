-- Rows for the 0080 hand port (deadline callback path + kwargs -> one JSON callback).
-- Started at 0078's revision, before 0080 runs: `callback` is still a varchar and the kwargs
-- live in their own JSON column.
insert into deadline (id, dag_id, dagrun_id, deadline_time, callback, callback_kwargs, trigger_id, callback_state)
values
  ('11111111-1111-4111-8111-111111111111', 'example_a', 1, '2024-02-01 01:00:00+00',
   'airflow.callbacks.my_callback', '{"a": 1}'::json, null, 'success'),
  ('22222222-2222-4222-8222-222222222222', 'example_a', 2, '2024-02-02 01:00:00+00',
   '', null, null, null),
  ('33333333-3333-4333-8333-333333333333', 'example_b', 3, '2024-02-01 13:00:00+00',
   'module.callback', '"{\"nested\": 2}"'::json, null, null),
  ('44444444-4444-4444-8444-444444444444', 'example_b', 4, '2024-02-02 13:00:00+00',
   'module.other', '[1, 2]'::json, null, null);
