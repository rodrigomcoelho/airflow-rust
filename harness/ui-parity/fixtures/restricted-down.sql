-- Removes everything `restricted-up.sql` adds.
begin;
delete from import_error where id between 990001 and 990009;
delete from log where id between 990001 and 990009;
delete from dag_code where dag_id = 'ui_parity_hidden';
delete from dag where dag_id = 'ui_parity_hidden';
delete from ab_user_role where role_id in (990001, 990002);
delete from ab_permission_view_role where role_id in (990001, 990002);
-- The resources `withRestrictedUsers` creates for a spec; the next spec reuses the ids.
delete from ab_permission_view where id between 991000 and 991999;
delete from ab_view_menu where id between 991000 and 991999;
delete from ab_user where username in ('ui_parity_one_dag', 'ui_parity_bare');
delete from ab_role where id in (990001, 990002);
commit;
