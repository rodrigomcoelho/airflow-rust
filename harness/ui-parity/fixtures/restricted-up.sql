-- Two restricted users and the rows their checks need. `tests/access/grants.spec.ts` loads this file
-- and then removes it with `restricted-down.sql`, so the captured pages never show these rows.
--
--   ui_parity_one_dag  reads `ui_parity_healthy` only, with the sub-resources the checks ask for
--   ui_parity_bare     has the global `DAGs` read and no sub-resource
--
-- Both reuse the password hash of the harness `airflow` user.
begin;

insert into ab_role (id, name) values
    (990001, 'ui_parity_one_dag'), (990002, 'ui_parity_bare');

-- A new id on every load: the 3.4.0 auth manager caches a user and its grants by id for 30 seconds
-- (`[fab] cache_ttl`), so a reused id would answer with the grants of the previous spec.
insert into ab_user (id, first_name, last_name, username, password, active, email)
select nextval('ab_user_id_seq'), 'UI', 'Parity', r.name, u.password, true, r.name || '@example.com'
from ab_user u, ab_role r
where u.username = 'airflow' and r.id in (990001, 990002);

insert into ab_user_role (id, user_id, role_id)
select r.id, u.id, r.id from ab_user u join ab_role r on r.name = u.username
where r.id in (990001, 990002);

-- The Dag resource only exists once a Dag has `access_control`; the rest is created by `db migrate`.
insert into ab_view_menu (id, name) values (990001, 'DAG:ui_parity_healthy')
on conflict (name) do nothing;
insert into ab_permission_view (id, permission_id, view_menu_id)
select 990000 + row_number() over (order by vm.id), p.id, vm.id
from ab_permission p, ab_view_menu vm
where p.name = 'can_read'
  and vm.name in ('DAG:ui_parity_healthy', 'DAGs', 'Audit Logs', 'ImportError', 'DAG Code', 'Website')
on conflict (permission_id, view_menu_id) do nothing;

insert into ab_permission_view_role (id, permission_view_id, role_id)
select 990000 + row_number() over (order by r.role_id, pv.id), pv.id, r.role_id
from ab_permission_view pv
join ab_permission p on p.id = pv.permission_id and p.name = 'can_read'
join ab_view_menu vm on vm.id = pv.view_menu_id
join (values
    (990001, 'DAG:ui_parity_healthy'), (990001, 'Audit Logs'), (990001, 'ImportError'),
    (990001, 'DAG Code'), (990001, 'Website'),
    (990002, 'DAGs'), (990002, 'Website')
) r (role_id, resource) on r.resource = vm.name;

-- A second Dag in the readable Dag's file: its presence must redact the source and the stacktrace.
insert into dag
select (jsonb_populate_record(d, '{"dag_id": "ui_parity_hidden", "dag_display_name": "UI parity hidden"}')).*
from dag d where d.dag_id = 'ui_parity_healthy';

-- One error per rule: a partly readable file, an unreadable file, a file without a Dag.
insert into import_error (id, "timestamp", filename, source_reference, bundle_name, stacktrace) values
    (990001, '2026-01-15 11:00:00+00', 'ui_parity_healthy.py', null, 'ui_parity', 'trace ui_parity_hidden'),
    (990002, '2026-01-15 11:01:00+00', 'ui_parity_failed.py', null, 'ui_parity', 'trace ui_parity_failed'),
    (990003, '2026-01-15 11:02:00+00', 'ui_parity_no_dag.py', null, 'ui_parity', 'trace ui_parity_no_dag');

insert into log (id, dttm, dag_id, event, owner, extra) values
    (990001, '2026-01-15 11:03:00+00', 'ui_parity_hidden', 'trigger', 'ui-parity-access', '{}');

commit;
