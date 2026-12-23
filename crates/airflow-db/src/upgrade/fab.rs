//! FAB provider migrations (`airflow/providers/fab/migrations/`), applied after the core
//! chain reached head, exactly when the reference runs its external DB manager
//! (`utils/db.py::_run_upgradedb`).
//!
//! The FAB manager has its own version table (`alembic_version_fab`) and three revisions:
//! `6709f7a774b9` (1.4.0, create missing ab_* tables), `02ca36b0235b` (3.5.0, fix FAB db
//! inconsistencies) and `20f2f9e27083` (3.12.0, add ab_user.token_generation). On a pre-3.x
//! database the version table does not exist while the ab_* tables do, so the reference stamps
//! the base revision and upgrades from there (`FABDBManager.upgradedb`).

use sqlx::{Connection, Postgres, Transaction};

use super::{MigrateError, current_revision, set_revision, table_exists};

const BASE: &str = "6709f7a774b9";
const MIDDLE: &str = "02ca36b0235b";
const HEAD: &str = super::FAB_MIGRATION_HEAD;
const CHAIN: &[&str] = &[BASE, MIDDLE, HEAD];

type Tx<'a> = Transaction<'a, Postgres>;

async fn raw(tx: &mut Tx<'_>, sql: impl Into<String>) -> Result<(), MigrateError> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into()))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Any table the FAB metadata owns; the reference checks the intersection with its whole
/// metadata, the FAB core tables stand for it here.
async fn fab_tables_exist(conn: &mut sqlx::PgConnection) -> Result<bool, MigrateError> {
    for table in ["ab_user", "ab_role", "ab_permission", "ab_view_menu"] {
        if table_exists(conn, &format!("public.{table}")).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn create_version_table(conn: &mut sqlx::PgConnection) -> Result<(), MigrateError> {
    sqlx::raw_sql(
        "CREATE TABLE IF NOT EXISTS alembic_version_fab (\
             version_num VARCHAR(32) NOT NULL, \
             CONSTRAINT alembic_version_fab_pkc PRIMARY KEY (version_num)\
         )",
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn fab_upgrade(conn: &mut sqlx::PgConnection) -> Result<(), MigrateError> {
    let current = current_revision(conn, "alembic_version_fab").await?;
    let current = match current {
        Some(revision) => revision,
        None => {
            if !fab_tables_exist(conn).await? {
                return Err(MigrateError::FabUnsupported(
                    "the FAB tables are missing from the metadata database; run `airflow db reset` \
                     to recreate it"
                        .to_string(),
                ));
            }
            // `_stamp_base_revision`: existing ab_* tables without a version table start at base.
            create_version_table(conn).await?;
            sqlx::query("insert into alembic_version_fab (version_num) values ($1)")
                .bind(BASE)
                .execute(&mut *conn)
                .await?;
            BASE.to_string()
        }
    };
    let position = CHAIN
        .iter()
        .position(|entry| *entry == current)
        .ok_or_else(|| MigrateError::FabCanNotLocateRevision(current.clone()))?;
    for index in position + 1..CHAIN.len() {
        let revision = CHAIN[index];
        let previous = CHAIN[index - 1];
        let mut tx = conn.begin().await?;
        match revision {
            MIDDLE => fab_0001(&mut tx).await?,
            HEAD => fab_0002(&mut tx).await?,
            _ => unreachable!("the base revision has no upgrade"),
        }
        set_revision(&mut tx, "alembic_version_fab", previous, revision).await?;
        tx.commit().await?;
    }
    Ok(())
}

/// Name of the FK that covers `column` (first in catalog order), like the reference's
/// `_resolve_fk_name` over `inspector.get_foreign_keys`.
async fn resolve_fk(
    tx: &mut Tx<'_>,
    table: &str,
    column: &str,
    default: &str,
) -> Result<String, MigrateError> {
    let name: Option<String> = sqlx::query_scalar(
        "select con.conname::text \
         from pg_constraint con \
         join pg_attribute att on att.attrelid = con.conrelid and att.attnum = any(con.conkey) \
         where con.conrelid = $1::regclass and con.contype = 'f' and att.attname = $2 \
         order by con.conname \
         limit 1",
    )
    .bind(format!("public.{table}"))
    .bind(column)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(name.unwrap_or_else(|| default.to_string()))
}

async fn index_exists(tx: &mut Tx<'_>, table: &str, index: &str) -> Result<bool, MigrateError> {
    let exists: bool = sqlx::query_scalar(
        "select exists(select 1 from pg_indexes where schemaname = 'public' and tablename = $1 and indexname = $2)",
    )
    .bind(table)
    .bind(index)
    .fetch_one(&mut **tx)
    .await?;
    Ok(exists)
}

async fn drop_fk(tx: &mut Tx<'_>, table: &str, name: &str) -> Result<(), MigrateError> {
    raw(
        tx,
        format!("ALTER TABLE \"{table}\" DROP CONSTRAINT \"{name}\""),
    )
    .await
}

/// 02ca36b0235b (`0001_3_5_0_fix_fab_db_inconsistencies`) on PostgreSQL: unique username
/// indexes, missing indexes on ab_permission_view_role, CASCADE on its FKs and ab_user_role's,
/// one unique constraint on ab_register_user.email, NOT NULL on ab_permission_view's FKs.
async fn fab_0001(tx: &mut Tx<'_>) -> Result<(), MigrateError> {
    raw(
        tx,
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_ab_user_username ON ab_user (lower(username::text));\
         CREATE UNIQUE INDEX IF NOT EXISTS idx_ab_register_user_username ON ab_register_user (lower(username::text));",
    )
    .await?;
    for (index, column) in [
        ("idx_permission_view_id", "permission_view_id"),
        ("idx_role_id", "role_id"),
    ] {
        if !index_exists(tx, "ab_permission_view_role", index).await? {
            raw(
                tx,
                format!("CREATE INDEX {index} ON ab_permission_view_role ({column})"),
            )
            .await?;
        }
    }

    let view_fk = resolve_fk(
        tx,
        "ab_permission_view_role",
        "permission_view_id",
        "ab_permission_view_role_permission_view_id_fkey",
    )
    .await?;
    let role_fk = resolve_fk(
        tx,
        "ab_permission_view_role",
        "role_id",
        "ab_permission_view_role_role_id_fkey",
    )
    .await?;
    drop_fk(tx, "ab_permission_view_role", &view_fk).await?;
    drop_fk(tx, "ab_permission_view_role", &role_fk).await?;
    raw(
        tx,
        "ALTER TABLE ab_permission_view_role ADD CONSTRAINT ab_permission_view_role_permission_view_id_fkey \
             FOREIGN KEY(permission_view_id) REFERENCES ab_permission_view (id) ON DELETE CASCADE;\
         ALTER TABLE ab_permission_view_role ADD CONSTRAINT ab_permission_view_role_role_id_fkey \
             FOREIGN KEY(role_id) REFERENCES ab_role (id) ON DELETE CASCADE;",
    )
    .await?;

    // Drop any existing unique constraint on email, regardless of its name.
    raw(
        tx,
        r#"
        DO $$
        DECLARE r record;
        BEGIN
            FOR r IN
                SELECT DISTINCT tc.constraint_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                    ON tc.constraint_name = kcu.constraint_name
                    AND tc.table_schema = kcu.table_schema
                WHERE tc.table_name = 'ab_register_user'
                    AND tc.constraint_type = 'UNIQUE'
                    AND kcu.column_name = 'email'
            LOOP
                EXECUTE 'ALTER TABLE ' || quote_ident('ab_register_user')
                    || ' DROP CONSTRAINT IF EXISTS ' || quote_ident(r.constraint_name);
            END LOOP;
        END $$
        "#,
    )
    .await?;
    raw(
        tx,
        "ALTER TABLE ab_register_user ADD CONSTRAINT ab_register_user_email_uq UNIQUE (email);",
    )
    .await?;

    let user_fk = resolve_fk(tx, "ab_user_role", "user_id", "ab_user_role_user_id_fkey").await?;
    let user_role_fk =
        resolve_fk(tx, "ab_user_role", "role_id", "ab_user_role_role_id_fkey").await?;
    drop_fk(tx, "ab_user_role", &user_role_fk).await?;
    drop_fk(tx, "ab_user_role", &user_fk).await?;
    raw(
        tx,
        "ALTER TABLE ab_user_role ADD CONSTRAINT ab_user_role_role_id_fkey \
             FOREIGN KEY(role_id) REFERENCES ab_role (id) ON DELETE CASCADE;\
         ALTER TABLE ab_user_role ADD CONSTRAINT ab_user_role_user_id_fkey \
             FOREIGN KEY(user_id) REFERENCES ab_user (id) ON DELETE CASCADE;",
    )
    .await?;

    raw(
        tx,
        "ALTER TABLE ab_permission_view ALTER COLUMN permission_id SET NOT NULL;\
         ALTER TABLE ab_permission_view ALTER COLUMN view_menu_id SET NOT NULL;",
    )
    .await
}

/// 20f2f9e27083 (`0002_3_12_0_add_token_generation_to_ab_user`).
async fn fab_0002(tx: &mut Tx<'_>) -> Result<(), MigrateError> {
    raw(
        tx,
        "ALTER TABLE ab_user ADD COLUMN token_generation INTEGER DEFAULT 0 NOT NULL;",
    )
    .await
}
