//! In-place upgrade of an existing metadata database (`airflow db migrate`).
//!
//! Sources: `airflow/utils/db.py` (`upgradedb`, `_run_upgradedb`, `_check_migration_errors`,
//! `create_global_lock`), `airflow/migrations/env.py` (`transaction_per_migration=True`) and
//! `airflow/providers/fab/migrations/`.
//!
//! The revision SQL is the reference's own Alembic output, generated per revision by
//! `scripts/gen-db-upgrade-sql.py` (`assets/upgrade.sql`). Revisions whose offline SQL differs
//! from the online run are overridden by hand ports ([`hand_port`]), each one documented in
//! `docs/research/schema-migrations.md`. Every revision runs in its own transaction together
//! with its `alembic_version` write, so a failure leaves the database at a known revision and
//! the command can run again.

use std::collections::HashMap;
use std::fmt;
use std::sync::OnceLock;

use sqlx::{Connection, PgConnection};

use crate::compressed::decompress_serialized_dags;

/// `DBLocks.MIGRATIONS.value` (`utils/db.py:1589-1592`).
pub const MIGRATIONS_LOCK_ID: i64 = 1;
/// `create_global_lock` default `lock_timeout` (`utils/db.py:1685`). The reference passes the
/// bare number `1800`, which the GUC reads as **milliseconds** (1.8 s): a second concurrent
/// `db migrate` then fails with "canceling statement due to lock timeout" once the first takes
/// longer than that. The port waits 1800 seconds instead - same lock, same order, no spurious
/// failure - because the migration itself routinely takes minutes.
const LOCK_TIMEOUT: &str = "1800s";

/// The 3.4.1 core migration head (`_REVISION_HEADS_MAP["3.4.0"]`, `utils/db.py:105-121`).
pub const CORE_MIGRATION_HEAD: &str = "b4f1a7d2c903";
/// The FAB provider migration head shipped by the 3.4.1 image (FAB 3.12.0).
pub const FAB_MIGRATION_HEAD: &str = "20f2f9e27083";

const UPGRADE_SQL: &str = include_str!("../assets/upgrade.sql");

#[derive(Debug)]
pub enum MigrateError {
    Database(sqlx::Error),
    /// A DSN this port does not implement (only PostgreSQL is ported).
    UnsupportedDriver(String),
    /// The stamped revision is not part of the 3.4.1 chain (older, newer or foreign).
    CanNotLocateRevision(String),
    /// `alembic_version` holds more than one row.
    MultipleHeads(Vec<String>),
    /// The FAB version table holds a revision the bundled FAB migrations do not know.
    FabCanNotLocateRevision(String),
    /// Two team names differ only in case; the 3.4.0 migration would merge them.
    TeamNameCollision(String),
    /// Airflow tables exist but no revision is stamped.
    UnstampedDatabase,
    /// After applying every revision the version row still is not the head.
    NotAtHead {
        found: String,
        head: &'static str,
    },
    /// A revision's segment could not advance the version row.
    VersionRowMissing {
        revision: String,
    },
    /// FAB tables exist with a shape none of the FAB migrations can fix.
    FabUnsupported(String),
}

impl fmt::Display for MigrateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MigrateError::Database(err) => write!(f, "{err}"),
            MigrateError::UnsupportedDriver(scheme) => write!(
                f,
                "unsupported database driver '{scheme}': this build migrates PostgreSQL only \
                 (set [database] sql_alchemy_conn to a postgresql:// URL)"
            ),
            MigrateError::CanNotLocateRevision(revision) => write!(
                f,
                "Can't locate revision identified by '{revision}'. This build upgrades the \
                 Airflow 3.4.1 migration chain ({}..{CORE_MIGRATION_HEAD}); if the database was \
                 migrated by a newer Airflow, upgrade this installation instead of downgrading it",
                chain().base
            ),
            MigrateError::MultipleHeads(heads) => write!(
                f,
                "Version table \"alembic_version\" has more than one head present ({}); \
                 resolve the branches before migrating",
                heads.join(", ")
            ),
            MigrateError::FabCanNotLocateRevision(revision) => write!(
                f,
                "Can't locate revision identified by '{revision}' in the FAB migration chain \
                 (head {FAB_MIGRATION_HEAD})"
            ),
            MigrateError::TeamNameCollision(message) => {
                write!(f, "Automatic migration is not available\n{message}")
            }
            MigrateError::UnstampedDatabase => write!(
                f,
                "the metadata database has Airflow tables but no alembic_version row; stamp a \
                 supported revision ({}..{CORE_MIGRATION_HEAD}) or reset the database",
                chain().base
            ),
            MigrateError::NotAtHead { found, head } => write!(
                f,
                "the metadata database is at revision '{found}' after the upgrade, expected '{head}'"
            ),
            MigrateError::VersionRowMissing { revision } => write!(
                f,
                "alembic_version did not hold revision '{revision}' when its upgrade finished"
            ),
            MigrateError::FabUnsupported(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for MigrateError {}

impl From<sqlx::Error> for MigrateError {
    fn from(err: sqlx::Error) -> Self {
        MigrateError::Database(err)
    }
}

/// The reference chain parsed from `assets/upgrade.sql`: one segment per revision, in order.
struct Chain {
    /// The squashed 2.6.2 base, the oldest revision 3.4.1 can upgrade from.
    base: &'static str,
    head: &'static str,
    revisions: Vec<&'static str>,
    segments: HashMap<&'static str, &'static str>,
}

fn chain() -> &'static Chain {
    static CHAIN: OnceLock<Chain> = OnceLock::new();
    CHAIN.get_or_init(|| parse_chain(UPGRADE_SQL))
}

fn parse_chain(asset: &'static str) -> Chain {
    const MARKER: &str = "-- Running upgrade ";
    let mut revisions = Vec::new();
    let mut segments = HashMap::new();
    let mut base = None;
    let mut head = None;
    let mut current: Option<(&'static str, usize)> = None;
    for line in asset.lines() {
        if let Some(rest) = line.strip_prefix(MARKER) {
            let (previous, revision) = rest.split_once(" -> ").unwrap_or((rest, ""));
            base.get_or_insert(previous);
            head = Some(revision);
            if let Some((revision, start)) = current {
                let end = line.as_ptr() as usize - asset.as_ptr() as usize;
                segments.insert(revision, &asset[start..end]);
            }
            current = Some((revision, line_end(asset, line)));
            revisions.push(revision);
        }
    }
    if let Some((revision, start)) = current {
        segments.insert(revision, &asset[start..]);
    }
    let base = base.unwrap_or("");
    let head = head.unwrap_or("");
    // The base takes position 0: it has no segment, but it is a valid starting point.
    let mut full = Vec::with_capacity(revisions.len() + 1);
    full.push(base);
    full.extend(revisions);
    Chain {
        base,
        head,
        revisions: full,
        segments,
    }
}

fn line_end(asset: &str, line: &str) -> usize {
    let start = line.as_ptr() as usize - asset.as_ptr() as usize;
    let rest = &asset[start..];
    start + rest.find('\n').map(|end| end + 1).unwrap_or(rest.len())
}

impl Chain {
    fn position(&self, revision: &str) -> Option<usize> {
        self.revisions.iter().position(|entry| *entry == revision)
    }

    fn segment(&self, revision: &str) -> Option<&'static str> {
        self.segments.get(revision).copied()
    }
}

/// Acquire the migrations session advisory lock on a dedicated connection, exactly like
/// `_create_global_lock_postgresql`: `lock_timeout` 1800 s, then `pg_advisory_lock(1)`.
pub struct MigrationLock {
    connection: PgConnection,
}

pub async fn lock(
    options: &sqlx::postgres::PgConnectOptions,
) -> Result<MigrationLock, MigrateError> {
    let mut connection = PgConnection::connect_with(options).await?;
    sqlx::query("select set_config('lock_timeout', $1, false)")
        .bind(LOCK_TIMEOUT)
        .execute(&mut connection)
        .await?;
    sqlx::query("select pg_advisory_lock($1)")
        .bind(MIGRATIONS_LOCK_ID)
        .execute(&mut connection)
        .await?;
    Ok(MigrationLock { connection })
}

impl MigrationLock {
    pub async fn release(mut self) -> Result<(), MigrateError> {
        sqlx::query("select set_config('lock_timeout', '0', false)")
            .execute(&mut self.connection)
            .await?;
        let unlocked: bool = sqlx::query_scalar("select pg_advisory_unlock($1)")
            .bind(MIGRATIONS_LOCK_ID)
            .fetch_one(&mut self.connection)
            .await?;
        if !unlocked {
            return Err(MigrateError::Database(sqlx::Error::Protocol(
                "Error releasing DB lock!".to_string(),
            )));
        }
        let _ = self.connection.close().await;
        Ok(())
    }
}

async fn table_exists(conn: &mut PgConnection, name: &str) -> Result<bool, MigrateError> {
    let exists: Option<String> = sqlx::query_scalar("select to_regclass($1)::text")
        .bind(name)
        .fetch_one(&mut *conn)
        .await?;
    Ok(exists.is_some())
}

async fn version_rows(
    conn: &mut PgConnection,
    table: &str,
) -> Result<Option<Vec<String>>, MigrateError> {
    if !table_exists(conn, &format!("public.{table}")).await? {
        return Ok(None);
    }
    let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select version_num from {table}"
    )))
    .fetch_all(&mut *conn)
    .await?;
    Ok(Some(rows))
}

/// The single stamped revision, `None` when the table has no row, and an error when the
/// version table holds multiple heads (Alembic refuses the same state).
async fn current_revision(
    conn: &mut PgConnection,
    table: &str,
) -> Result<Option<String>, MigrateError> {
    match version_rows(conn, table).await? {
        None => Ok(None),
        Some(rows) if rows.is_empty() => Ok(None),
        Some(rows) if rows.len() == 1 => Ok(rows.into_iter().next()),
        Some(rows) => Err(MigrateError::MultipleHeads(rows)),
    }
}

/// Advance the version row, as the reference's `UPDATE alembic_version` does, inside the
/// caller's transaction.
async fn set_revision(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table: &str,
    from: &str,
    to: &str,
) -> Result<(), MigrateError> {
    let result = sqlx::query(sqlx::AssertSqlSafe(format!(
        "update {table} set version_num = $1 where version_num = $2"
    )))
    .bind(to)
    .bind(from)
    .execute(&mut **tx)
    .await?;
    if result.rows_affected() != 1 {
        return Err(MigrateError::VersionRowMissing {
            revision: from.to_string(),
        });
    }
    Ok(())
}

/// `airflow db migrate` on a database that already has a revision stamped: walk the chain one
/// revision per transaction, then run the FAB provider migrations and the post-upgrade steps.
pub async fn upgrade_existing(conn: &mut PgConnection, dsn: &str) -> Result<(), MigrateError> {
    let Some(current) = current_revision(conn, "alembic_version").await? else {
        return Err(MigrateError::UnstampedDatabase);
    };
    let chain = chain();
    let position = chain
        .position(&current)
        .ok_or_else(|| MigrateError::CanNotLocateRevision(current.clone()))?;

    // The reference runs this pre-check for every stamped database, also when it is at head.
    check_team_names(conn).await?;
    if position + 1 < chain.revisions.len() {
        for index in position + 1..chain.revisions.len() {
            let revision = chain.revisions[index];
            let previous = chain.revisions[index - 1];
            apply_revision(conn, revision, previous).await?;
            print!("{}", revision_line(previous, revision));
        }
    }
    let final_revision = current_revision(conn, "alembic_version").await?;
    if final_revision.as_deref() != Some(chain.head) {
        return Err(MigrateError::NotAtHead {
            found: final_revision.unwrap_or_default(),
            head: chain.head,
        });
    }

    fab_upgrade(conn).await?;
    post_upgrade(conn).await?;
    rewrite_compressed(dsn).await;
    Ok(())
}

/// One revision: its SQL (or hand port) and the version write, atomically.
async fn apply_revision(
    conn: &mut PgConnection,
    revision: &'static str,
    previous: &'static str,
) -> Result<(), MigrateError> {
    let mut tx = conn.begin().await?;
    match hand_port(revision) {
        Some(port) => {
            let generated = chain().segment(revision).unwrap_or_default();
            port.run(&mut tx, generated).await?
        }
        None => {
            let segment = chain().segment(revision).ok_or_else(|| {
                MigrateError::Database(sqlx::Error::Protocol(format!(
                    "missing embedded SQL for revision {revision}"
                )))
            })?;
            if !segment.trim().is_empty() {
                sqlx::raw_sql(segment).execute(&mut *tx).await?;
            }
        }
    }
    set_revision(&mut tx, "alembic_version", previous, revision).await?;
    tx.commit().await?;
    Ok(())
}

/// The Alembic-style line the reference logs for each applied revision.
fn revision_line(previous: &str, revision: &str) -> String {
    format!(
        "{} [info     ] Running upgrade {previous} -> {revision} [alembic.runtime.migration] loc=migration.py:611\n",
        chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ")
    )
}

/// `_check_migration_errors` → `check_team_names_can_be_lower_cased`: the 3.4.0 migration
/// lower-cases team names, so names that only differ in case must be resolved first. The
/// reference queries the `team` table unconditionally; a pre-3.0 database has no such table,
/// so the check is skipped there instead of failing the migration.
async fn check_team_names(conn: &mut PgConnection) -> Result<(), MigrateError> {
    if !table_exists(conn, "public.team").await? {
        return Ok(());
    }
    let names: Vec<String> = sqlx::query_scalar("select name from team")
        .fetch_all(&mut *conn)
        .await?;
    let mut by_lower: HashMap<String, Vec<String>> = HashMap::new();
    for name in names {
        by_lower.entry(name.to_lowercase()).or_default().push(name);
    }
    let mut collisions: Vec<(String, Vec<String>)> = by_lower
        .into_iter()
        .filter(|(_, names)| names.len() > 1)
        .collect();
    collisions.sort();
    let Some((lowered, mut names)) = collisions.into_iter().next() else {
        return Ok(());
    };
    names.sort();
    let quoted: Vec<String> = names.iter().map(|name| format!("'{name}'")).collect();
    Err(MigrateError::TeamNameCollision(format!(
        "Teams {} differ only in case and would both become '{lowered}'. Rename all but one with \
         `airflow teams create` / `airflow teams delete`, moving its Dag bundles, Connections, \
         Variables and Pools across, before migrating.",
        quoted.join(", ")
    )))
}

pub(crate) async fn rewrite_compressed(dsn: &str) {
    if let Ok(pool) = sqlx::PgPool::connect(dsn).await {
        if let Err(err) = decompress_serialized_dags(&pool).await {
            eprintln!("airflow: rewriting compressed serialized DAGs: {err}");
        }
        let _ = pool.close().await;
    }
}

/// `add_default_pool_if_not_exists`, run by the reference after every upgrade (also when the
/// database already is at head). Its explicit `session.commit()` is why the pool survives while
/// the log-template sync in the same block does not: that one is never flushed before
/// `_single_connection_pool` disposes the engine, so the reference upgrade leaves
/// `log_template` untouched. The port matches that and does not sync log templates here.
async fn post_upgrade(conn: &mut PgConnection) -> Result<(), MigrateError> {
    let slots: i64 = airflow_config::get("core", "default_pool_task_slot_count")
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(128);
    sqlx::query(
        "insert into slot_pool (id, pool, slots, description, include_deferred, team_name) \
         select nextval('slot_pool_id_seq'), 'default_pool', $1, 'Default pool', false, null \
         where not exists (select 1 from slot_pool where pool = 'default_pool')",
    )
    .bind(slots)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// FAB provider migrations; implemented in `upgrade_fab.rs`.
mod fab;
pub use fab::fab_upgrade;

/// Hand-ported revisions; filled in by `upgrade_hand.rs`.
mod hand;
mod pickle;
use hand::hand_port;

#[cfg(test)]
mod tests;
