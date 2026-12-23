-- `FabAuthManager.init_flask_resources` → `sync_roles` for the new `Dag Bundles` view: an
-- existing database that predates it gets the view, its two permission views and the built-in
-- `Op`/`Admin` grants. Idempotent; `nextval` because the FAB tables have no column defaults and
-- the unique constraints cover repeated/concurrent runs.
--
-- The Rust port runs this at the end of `db migrate` and `users create` too (MAP, FAB row), while
-- the reference only does it when the API server starts; harness/db/upgrade.sh applies it to the
-- reference database before comparing data so both sides are post-startup.
-- Explicit-id seed rows and manual test writes can leave the sequences behind max(id).
select setval('ab_permission_id_seq', greatest((select last_value from ab_permission_id_seq), coalesce((select max(id) from ab_permission), 0) + 1), false);
select setval('ab_view_menu_id_seq', greatest((select last_value from ab_view_menu_id_seq), coalesce((select max(id) from ab_view_menu), 0) + 1), false);
select setval('ab_permission_view_id_seq', greatest((select last_value from ab_permission_view_id_seq), coalesce((select max(id) from ab_permission_view), 0) + 1), false);
select setval('ab_permission_view_role_id_seq', greatest((select last_value from ab_permission_view_role_id_seq), coalesce((select max(id) from ab_permission_view_role), 0) + 1), false);

insert into ab_permission (id, name)
select nextval('ab_permission_id_seq'), v.name
from (values ('can_read'), ('menu_access')) v(name)
where not exists (select 1 from ab_permission p where p.name = v.name)
on conflict (name) do nothing;

insert into ab_view_menu (id, name)
select nextval('ab_view_menu_id_seq'), v.name
from (values ('Dag Bundles')) v(name)
where not exists (select 1 from ab_view_menu vm where vm.name = v.name)
on conflict (name) do nothing;

insert into ab_permission_view (id, permission_id, view_menu_id)
select nextval('ab_permission_view_id_seq'), p.id, vm.id
from ab_permission p
join ab_view_menu vm on vm.name = 'Dag Bundles'
where p.name in ('can_read', 'menu_access')
on conflict (permission_id, view_menu_id) do nothing;

insert into ab_permission_view_role (id, permission_view_id, role_id)
select nextval('ab_permission_view_role_id_seq'), pv.id, r.id
from ab_permission_view pv
join ab_permission p on p.id = pv.permission_id and p.name in ('can_read', 'menu_access')
join ab_view_menu vm on vm.id = pv.view_menu_id and vm.name = 'Dag Bundles'
join ab_role r on r.name in ('Admin', 'Op')
on conflict (permission_view_id, role_id) do nothing;
