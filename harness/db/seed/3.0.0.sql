-- A 3.0 database that only ever ran SimpleAuthManager: no FAB tables, no FAB version
-- table. The reference's FAB manager runs create_db_from_orm() in this state, so the
-- upgrade must create them and continue (never destroy the metadata database).
drop table if exists
  ab_user_role,
  ab_permission_view_role,
  ab_permission_view,
  ab_register_user,
  ab_view_menu,
  ab_user,
  ab_role,
  ab_permission
  cascade;
drop table if exists alembic_version_fab;
