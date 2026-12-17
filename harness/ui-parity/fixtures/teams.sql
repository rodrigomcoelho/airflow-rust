-- Teams for the `run.sh teams` stack, applied after `seed.sql`: `ui_parity_healthy` and
-- `ui_parity_states` stay in team_a's bundle, `ui_parity_failed` and `ui_parity_mapped` move to
-- team_b's. `default_pool` has no team, so everyone sees it.

begin;

insert into team (name) values ('team_a'), ('team_b') on conflict do nothing;

insert into dag_bundle (name, active, version, last_refreshed, signed_url_template, template_params)
values ('ui_parity_team_b', true, 'fixture-1', '2026-01-15 11:59:00+00', null, null)
on conflict do nothing;

insert into dag_bundle_team (dag_bundle_name, team_name) values
    ('ui_parity', 'team_a'), ('ui_parity_team_b', 'team_b')
on conflict do nothing;

update dag set bundle_name = 'ui_parity_team_b'
where dag_id in ('ui_parity_failed', 'ui_parity_mapped');
update dag_version set bundle_name = 'ui_parity_team_b'
where dag_id in ('ui_parity_failed', 'ui_parity_mapped');

update slot_pool set team_name = 'team_a' where pool = 'ui_parity_pool';
delete from slot_pool where pool = 'ui_parity_team_b_pool';
insert into slot_pool (id, pool, slots, description, include_deferred, team_name) values
    (950002, 'ui_parity_team_b_pool', 4, 'UI parity second pool', false, 'team_b');
select setval('slot_pool_id_seq', 950002);

update variable set team_name = 'team_a' where key = 'ui_parity_greeting';
update variable set team_name = 'team_b' where key = 'ui_parity_thresholds';
update connection set team_name = 'team_a' where conn_id = 'ui_parity_http';
update connection set team_name = 'team_b' where conn_id = 'ui_parity_postgres';

update log set team_name = case
    when dag_id in ('ui_parity_failed', 'ui_parity_mapped') then 'team_b' else 'team_a' end
where owner = 'ui-parity' and dag_id is not null;

delete from job where id in (970001, 970002);
insert into job (id, state, job_type, start_date, end_date, latest_heartbeat, hostname, unixname) values
    (970001, 'success', 'TriggererJob', '2026-01-15 06:00:00+00', '2026-01-15 11:00:00+00',
     '2026-01-15 11:00:00+00', 'triggerer-a', 'airflow'),
    (970002, 'success', 'TriggererJob', '2026-01-15 06:00:00+00', '2026-01-15 11:00:00+00',
     '2026-01-15 11:00:00+00', 'triggerer-b', 'airflow');
insert into job_team (job_id, team_name) values (970001, 'team_a'), (970002, 'team_b');

commit;
