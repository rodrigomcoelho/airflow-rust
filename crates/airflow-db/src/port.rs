//! Health snapshot of the metadata database.
//!
//! Sources: `airflow-core/src/airflow/api/common/airflow_health.py:51-268`,
//! `airflow-core/src/airflow/jobs/job.py:70-83,174-186,320-329` and
//! `airflow-core/src/airflow/api_fastapi/core_api/routes/public/monitor.py:27-30`.
//!
//! Numbers observed in the reference stack: `job` holds one row per daemon with `end_date IS NULL`;
//! `latest_heartbeat` moves every ~5 s; the thresholds are all 30 s by default.

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool, Row};

use crate::compressed::{decompress_serialized_dags, is_missing_table};
use crate::upgrade::{self, MigrateError};

const SCHEMA: &str = include_str!("../assets/schema.sql");
pub const CELERY_SCHEMA: &str = include_str!("../assets/celery_schema.sql");
const STAMP: &str = include_str!("../assets/stamp.sql");
/// The FAB auth-manager rows and the default pool the reference's `db migrate` leaves behind.
const FAB_SEED: &str = include_str!("../assets/fab_seed.sql");
/// `AIRFLOW_MOVED_TABLE_PREFIX` (`utils/db.py:124`).
const AIRFLOW_MOVED_TABLE_PREFIX: &str = "_airflow_moved";
/// `DBLocks.MIGRATIONS.value` (`utils/db.py:1589-1592`).
const MIGRATIONS_LOCK_ID: i64 = 1;

/// `FabAuthManager.init_flask_resources` → `sync_roles` for the new `Dag Bundles` view:
/// `assets/fab_sync_permissions.sql` documents why the port runs it and the reference only does
/// at API server startup.
const FAB_SYNC_PERMISSIONS: &str = include_str!("../assets/fab_sync_permissions.sql");

const GRACE_MULTIPLIER: f64 = 2.1;

/// The DSN as configured, `+driver` included: what log lines show.
pub fn configured_dsn() -> String {
    airflow_config::get("database", "sql_alchemy_conn").unwrap_or_default()
}

fn stamp() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

/// Password masked, as `airflow db migrate` prints it. SQLAlchemy also accepts `?password=`, so
/// that spelling is masked too.
pub fn mask_dsn(dsn: &str) -> String {
    let Some((scheme, rest)) = dsn.split_once("://") else {
        return dsn.to_string();
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let authority = match authority.rsplit_once('@') {
        Some((credentials, host)) => {
            let user = credentials.split(':').next().unwrap_or(credentials);
            format!("{user}:***@{host}")
        }
        None => authority.to_string(),
    };
    format!("{scheme}://{authority}{}", mask_query_secrets(tail))
}

fn mask_query_secrets(tail: &str) -> String {
    let Some((path, query)) = tail.split_once('?') else {
        return tail.to_string();
    };
    let (query, fragment) = match query.split_once('#') {
        Some((query, fragment)) => (query, Some(fragment)),
        None => (query, None),
    };
    let masked: Vec<String> = query
        .split('&')
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let sensitive = {
                let name = name.to_ascii_lowercase();
                ["password", "passwd", "pwd", "secret", "token", "credential"]
                    .iter()
                    .any(|field| name.contains(field))
            };
            match (sensitive, value.is_empty()) {
                (false, _) => pair.to_string(),
                (true, true) => name.to_string(),
                (true, false) => format!("{name}=***"),
            }
        })
        .collect();
    let mut out = format!("{path}?{}", masked.join("&"));
    if let Some(fragment) = fragment {
        out.push('#');
        out.push_str(fragment);
    }
    out
}

/// The log lines `airflow db migrate` writes before doing the work. The reference run also
/// printed a Python `py.warnings` line (starlette WSGI deprecation) that has no Rust counterpart;
/// see ADR-026.
pub fn migrate_banner(dsn: &str) -> String {
    let url = mask_dsn(dsn);
    let at = |loc: &str, event: &str, logger: &str| {
        format!("{} [info     ] {event} [{logger}] loc={loc}\n", stamp())
    };
    let mut out = String::new();
    out.push_str(&format!(
        "{} [info     ] Performing upgrade to the metadata database [airflow.cli.commands.db_command] loc=db_command.py:134 url={url}\n",
        stamp()
    ));
    out.push_str(&at(
        "migration.py:205",
        "Context impl PostgresqlImpl.",
        "alembic.runtime.migration",
    ));
    out.push_str(&at(
        "migration.py:208",
        "Will assume transactional DDL.",
        "alembic.runtime.migration",
    ));
    out.push_str(&at(
        "db.py:1237",
        "Migrating the Airflow database",
        "airflow.utils.db",
    ));
    for _ in 0..2 {
        out.push_str(&at(
            "migration.py:205",
            "Context impl PostgresqlImpl.",
            "alembic.runtime.migration",
        ));
        out.push_str(&at(
            "migration.py:208",
            "Will assume transactional DDL.",
            "alembic.runtime.migration",
        ));
    }
    out
}

pub fn migrate_done_line() -> String {
    format!(
        "{} [info     ] Database migration done!       [airflow.cli.commands.db_command] loc=db_command.py:152\n",
        stamp()
    )
}

pub fn database_url() -> String {
    normalize_dsn(&configured_dsn())
}

/// SQLAlchemy drivers carry a `+driver` suffix that libpq does not understand. Also applies
/// libpq's `sslmode` rules, which under `prefer` opens one connection to the server.
pub fn normalize_dsn(dsn: &str) -> String {
    match dsn.split_once("://") {
        Some((scheme, rest))
            if scheme.starts_with("postgresql") || scheme.starts_with("postgres") =>
        {
            let env = |name: &str| std::env::var(name).ok();
            clear_after_failed_handshake(libpq_sslmode(format!("postgres://{rest}"), env))
        }
        _ => dsn.to_string(),
    }
}

/// Spell out in the DSN what libpq does with `sslmode` and sqlx does not.
fn libpq_sslmode(mut dsn: String, env: impl Fn(&str) -> Option<String>) -> String {
    const ROOT_KEYS: [&str; 3] = ["sslrootcert", "ssl-root-cert", "ssl-ca"];
    let Ok(url) = url::Url::parse(&dsn) else {
        return dsn;
    };
    let param = |keys: &[&str]| {
        url.query_pairs()
            .filter(|(key, _)| keys.contains(&key.as_ref()))
            .last()
            .map(|(_, value)| value.into_owned())
    };
    let mode = param(&["sslmode", "ssl-mode"])
        .or_else(|| env("PGSSLMODE"))
        .map_or_else(|| "prefer".to_string(), |mode| mode.to_ascii_lowercase());
    let root = param(&ROOT_KEYS).or_else(|| env("PGSSLROOTCERT"));
    let default_root = env("HOME").map(|home| format!("{home}/.postgresql/root.crt"));
    let exists = |path: &String| std::path::Path::new(path).exists();
    let socket = url
        .host_str()
        .is_some_and(|host| host.to_ascii_lowercase().starts_with("%2f"))
        || param(&["host"]).is_some_and(|host| host.starts_with('/'));
    let (new_mode, new_root) = if socket {
        // libpq ignores `sslmode` on a Unix socket.
        (Some("disable"), None)
    } else if root.as_deref() == Some("system") {
        // libpq: the system roots, always with full verification.
        if let Some((base, query)) = dsn.split_once('?') {
            let kept: Vec<&str> = query
                .split('&')
                .filter(|pair| !ROOT_KEYS.contains(&pair.split('=').next().unwrap_or(pair)))
                .collect();
            dsn = format!("{base}?{}", kept.join("&"));
        }
        (Some("verify-full"), None)
    } else {
        match mode.as_str() {
            // sqlx never tries TLS for `allow`, so a server that demands it refuses the client.
            "allow" => (Some("prefer"), None),
            // With a root certificate file, libpq's `require` verifies the chain.
            "require" => match root.or(default_root).filter(exists) {
                Some(path) => (Some("verify-ca"), Some(path)),
                None => (None, None),
            },
            // Without a named file libpq reads the default one. `verify-ca` must not fall back
            // to the system roots: any public certificate, for any host, would pass.
            "verify-ca" if root.is_none() => (None, default_root),
            "verify-full" if root.is_none() => (None, default_root.filter(exists)),
            _ => (None, None),
        }
    };
    let added = [("sslmode", new_mode), ("sslrootcert", new_root.as_deref())];
    for (key, value) in added {
        if let Some(value) = value {
            let separator = if dsn.contains('?') { '&' } else { '?' };
            let value: String = url::form_urlencoded::byte_serialize(value.as_bytes()).collect();
            dsn = format!("{dsn}{separator}{key}={value}");
        }
    }
    dsn
}

/// libpq's `prefer` retries in clear text when the TLS handshake fails (rustls rejects X.509 v1
/// certificates, for one); sqlx stops with an error. Try one connection and follow libpq.
fn clear_after_failed_handshake(dsn: String) -> String {
    use sqlx::postgres::{PgConnectOptions, PgSslMode};
    let Ok(options) = dsn.parse::<PgConnectOptions>() else {
        return dsn;
    };
    if !matches!(options.get_ssl_mode(), PgSslMode::Prefer) {
        return dsn;
    }
    // A thread of its own: the caller may or may not be inside a runtime.
    let failed = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        runtime.is_ok_and(|runtime| {
            runtime.block_on(async {
                let connect = PgConnection::connect_with(&options);
                match tokio::time::timeout(std::time::Duration::from_secs(10), connect).await {
                    Ok(Err(sqlx::Error::Tls(_))) => true,
                    Ok(Err(sqlx::Error::Io(e))) => e.kind() == std::io::ErrorKind::InvalidData,
                    _ => false,
                }
            })
        })
    })
    .join()
    .unwrap_or(false);
    if !failed {
        return dsn;
    }
    eprintln!("database: TLS handshake failed with sslmode=prefer, connecting in clear text");
    let separator = if dsn.contains('?') { '&' } else { '?' };
    format!("{dsn}{separator}sslmode=disable")
}

#[derive(Debug, PartialEq, Eq)]
pub enum Migrate {
    Created,
    Upgraded,
    AlreadyDone,
}

/// `airflow db migrate`: create the golden schema on a fresh database, or upgrade an existing
/// one to the 3.4.1 head under the migrations advisory lock (see [`crate::upgrade`]).
pub async fn migrate(dsn: &str) -> Result<Migrate, MigrateError> {
    let scheme = dsn.split("://").next().unwrap_or(dsn);
    let backend = scheme.split('+').next().unwrap_or(scheme);
    if !matches!(backend, "postgres" | "postgresql") {
        return Err(MigrateError::UnsupportedDriver(scheme.to_string()));
    }
    let options = dsn
        .parse::<sqlx::postgres::PgConnectOptions>()
        .map_err(|_| MigrateError::UnsupportedDriver(scheme.to_string()))?
        .statement_cache_capacity(0);
    let mut conn = PgConnection::connect_with(&options).await?;
    let lock = upgrade::lock(&options).await?;
    let result = migrate_locked(&mut conn, dsn).await;
    let released = lock.release().await;
    let _ = conn.close().await;
    let outcome = result?;
    released?;
    Ok(outcome)
}

async fn migrate_locked(conn: &mut PgConnection, dsn: &str) -> Result<Migrate, MigrateError> {
    let existing: Option<String> =
        sqlx::query_scalar("select to_regclass('public.alembic_version')::text")
            .fetch_one(&mut *conn)
            .await?;
    if existing.is_some() {
        let version: Option<String> =
            sqlx::query_scalar("select version_num from alembic_version limit 1")
                .fetch_optional(&mut *conn)
                .await?;
        if let Some(version) = version {
            let at_head_before = version == upgrade::CORE_MIGRATION_HEAD;
            upgrade::upgrade_existing(conn, dsn).await?;
            // Refresh the new FAB permission best-effort: a read-only or Simple-only database
            // still migrates (the reference syncs it at API server startup).
            if let Err(err) = sqlx::raw_sql(FAB_SYNC_PERMISSIONS)
                .execute(&mut *conn)
                .await
            {
                eprintln!("airflow: syncing FAB permissions: {err}");
            }
            return Ok(if at_head_before {
                Migrate::AlreadyDone
            } else {
                Migrate::Upgraded
            });
        }
        // Tables but no stamp: the reference would create the missing tables from the ORM and
        // stamp head, which cannot be reproduced from the golden schema dump.
        let has_tables: Option<String> =
            sqlx::query_scalar("select to_regclass('public.dag')::text")
                .fetch_one(&mut *conn)
                .await?;
        if has_tables.is_some() {
            return Err(MigrateError::UnstampedDatabase);
        }
    }

    // The reference runs the whole upgrade in one transaction ("Will assume transactional DDL");
    // a half-written database would otherwise look stamped on the next attempt.
    let mut tx = conn.begin().await?;
    sqlx::raw_sql(SCHEMA).execute(&mut *tx).await?;
    // Celery's result-backend tables live outside Airflow metadata; `db migrate` creates them
    // (the old schema dump bundled them) while `db reset` leaves existing ones untouched.
    sqlx::raw_sql(CELERY_SCHEMA).execute(&mut *tx).await?;
    // The dump ends with `set_config('search_path', '', false)`; the stamp and the seed use
    // unqualified names in places.
    sqlx::query("set local search_path = public")
        .execute(&mut *tx)
        .await?;
    seed_fab(&mut tx).await?;
    sqlx::raw_sql(STAMP).execute(&mut *tx).await?;
    tx.commit().await?;
    upgrade::rewrite_compressed(dsn).await;
    Ok(Migrate::Created)
}

/// Parsed object lists from the bundled fresh schema (`schema.sql`, no Celery result tables).
#[derive(Debug, Clone, PartialEq, Eq)]
struct ResetSchema {
    /// Airflow core + FAB tables in a safe children-before-parents drop order.
    tables: Vec<String>,
    /// Sequences created by the bundled schema (owned core sequences disappear with their table).
    sequences: Vec<String>,
}

fn schema_identifier(rest: &str) -> Option<&str> {
    let rest = rest.trim_start().strip_prefix('"').unwrap_or(rest);
    let end = rest
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(rest.len());
    (end > 0).then_some(&rest[..end])
}

fn parse_reset_schema(schema: &str) -> ResetSchema {
    let mut tables = Vec::new();
    let mut sequences = Vec::new();
    for line in schema.lines() {
        if let Some(rest) = line.strip_prefix("CREATE TABLE public.")
            && let Some(name) = schema_identifier(rest)
        {
            tables.push(name.to_string());
        } else if let Some(rest) = line.strip_prefix("CREATE SEQUENCE public.")
            && let Some(name) = schema_identifier(rest)
        {
            sequences.push(name.to_string());
        }
    }
    let known: HashSet<String> = tables.iter().cloned().collect();
    let mut children: HashMap<String, Vec<String>> = HashMap::new();
    let mut statement = String::new();
    for line in schema.lines() {
        if statement.is_empty() && !line.starts_with("ALTER TABLE ONLY public.") {
            continue;
        }
        statement.push_str(line);
        statement.push(' ');
        if !line.trim_end().ends_with(';') {
            continue;
        }
        let child = schema_identifier(&statement["ALTER TABLE ONLY public.".len()..])
            .map(str::to_string)
            .filter(|name| known.contains(name));
        if let Some(child) = child
            && let Some(pos) = statement.find("REFERENCES public.")
            && let Some(parent) = schema_identifier(&statement[pos + "REFERENCES public.".len()..])
            && parent != child
            && known.contains(parent)
        {
            children.entry(parent.to_string()).or_default().push(child);
        }
        statement.clear();
    }
    for list in children.values_mut() {
        list.sort();
        list.dedup();
    }
    let mut names = tables.clone();
    names.sort();
    let mut state = HashMap::new();
    let mut order = Vec::with_capacity(names.len());
    for name in &names {
        visit_reset_table(name, &children, &mut state, &mut order);
    }
    sequences.sort();
    sequences.dedup();
    ResetSchema {
        tables: order,
        sequences,
    }
}

fn visit_reset_table(
    name: &str,
    children: &HashMap<String, Vec<String>>,
    state: &mut HashMap<String, u8>,
    order: &mut Vec<String>,
) {
    if state.get(name).is_some_and(|state| *state > 0) {
        return;
    }
    state.insert(name.to_string(), 1);
    if let Some(list) = children.get(name) {
        for child in list {
            visit_reset_table(child, children, state, order);
        }
    }
    state.insert(name.to_string(), 2);
    order.push(name.to_string());
}

fn reset_schema() -> &'static ResetSchema {
    static PARSED: OnceLock<ResetSchema> = OnceLock::new();
    PARSED.get_or_init(|| parse_reset_schema(SCHEMA))
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn reset_error(err: sqlx::Error) -> String {
    err.to_string()
}

#[derive(Debug, PartialEq, Eq)]
pub enum ResetOutcome {
    Done,
    NonPublicSchema,
}

/// `airflow db reset --yes`: drop the Airflow core + FAB objects in one transaction under the
/// migrations advisory lock (`DBLocks.MIGRATIONS`), preserving user objects and existing Celery
/// result tables, then recreate the fresh 3.4.1 schema and seed unless `skip_init`.
pub async fn reset(
    dsn: &str,
    skip_init: bool,
    on_public_schema: impl FnOnce(),
) -> Result<ResetOutcome, String> {
    let options = dsn
        .parse::<sqlx::postgres::PgConnectOptions>()
        .map_err(reset_error)?
        .statement_cache_capacity(0);
    let mut conn = PgConnection::connect_with(&options)
        .await
        .map_err(reset_error)?;
    let current_schema: Option<String> = sqlx::query_scalar("select current_schema()")
        .fetch_one(&mut conn)
        .await
        .map_err(reset_error)?;
    if current_schema.as_deref() != Some("public") {
        let _ = conn.close().await;
        return Ok(ResetOutcome::NonPublicSchema);
    }
    on_public_schema();
    let result = async {
        sqlx::query("select pg_advisory_lock($1)")
            .bind(MIGRATIONS_LOCK_ID)
            .execute(&mut conn)
            .await
            .map_err(reset_error)?;
        let result = apply_reset(&mut conn, skip_init).await;
        let _ = sqlx::query("select pg_advisory_unlock($1)")
            .bind(MIGRATIONS_LOCK_ID)
            .execute(&mut conn)
            .await;
        result
    }
    .await;
    let _ = conn.close().await;
    result.map(|()| ResetOutcome::Done)
}

async fn apply_reset(conn: &mut PgConnection, skip_init: bool) -> Result<(), String> {
    let mut tx = conn.begin().await.map_err(reset_error)?;
    match reset_transaction(&mut tx, skip_init).await {
        Ok(()) => tx.commit().await.map_err(reset_error),
        Err(err) => {
            let _ = tx.rollback().await;
            Err(err)
        }
    }
}

async fn reset_transaction(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    skip_init: bool,
) -> Result<(), String> {
    let schema = reset_schema();
    // No CASCADE: a user table with an FK to an Airflow table must make the drop fail and roll
    // back exactly as the reference's metadata drop does, leaving every table intact.
    for table in &schema.tables {
        let ident = quote_ident(table);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "drop table if exists public.{ident}"
        )))
        .execute(&mut **tx)
        .await
        .map_err(reset_error)?;
    }
    let existing: Vec<String> =
        sqlx::query_scalar("select tablename from pg_tables where schemaname = 'public'")
            .fetch_all(&mut **tx)
            .await
            .map_err(reset_error)?;
    let mut moved: Vec<String> = existing
        .into_iter()
        .filter(|name| name.starts_with(AIRFLOW_MOVED_TABLE_PREFIX))
        .collect();
    moved.sort();
    for table in moved {
        let ident = quote_ident(&table);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "drop table if exists public.{ident}"
        )))
        .execute(&mut **tx)
        .await
        .map_err(reset_error)?;
    }
    for sequence in &schema.sequences {
        let ident = quote_ident(sequence);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "drop sequence if exists public.{ident}"
        )))
        .execute(&mut **tx)
        .await
        .map_err(reset_error)?;
    }
    if skip_init {
        return Ok(());
    }
    sqlx::raw_sql(SCHEMA)
        .execute(&mut **tx)
        .await
        .map_err(reset_error)?;
    sqlx::query("set local search_path = public")
        .execute(&mut **tx)
        .await
        .map_err(reset_error)?;
    let slots: i64 = airflow_config::get("core", "default_pool_task_slot_count")
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(128);
    sqlx::query(
        "insert into slot_pool (id, pool, slots, description, include_deferred, team_name) \
         values (nextval('slot_pool_id_seq'), 'default_pool', $1, 'Default pool', false, null)",
    )
    .bind(slots)
    .execute(&mut **tx)
    .await
    .map_err(reset_error)?;
    // `synchronize_log_template`: the legacy row first when the current templates are defaults,
    // then the current row (`conf.get` interpolates `%%` to `%`).
    let filename = airflow_config::get("logging", "log_filename_template")
        .unwrap_or_default()
        .replace("%%", "%");
    let log_id = airflow_config::get("elasticsearch", "log_id_template").unwrap_or_default();
    const DEFAULT_FILENAME: &str = "dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/{% if ti.map_index >= 0 %}map_index={{ ti.map_index }}/{% endif %}attempt={{ try_number|default(ti.try_number) }}.log";
    const DEFAULT_LOG_ID: &str = "{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}";
    if filename == DEFAULT_FILENAME && log_id == DEFAULT_LOG_ID {
        sqlx::query(
            "insert into log_template (id, filename, elasticsearch_id, created_at) \
             values (nextval('log_template_id_seq'), $1, $2, now())",
        )
        .bind("{{ ti.dag_id }}/{{ ti.task_id }}/{{ ts }}/{{ try_number }}.log")
        .bind("{dag_id}-{task_id}-{logical_date}-{try_number}")
        .execute(&mut **tx)
        .await
        .map_err(reset_error)?;
    }
    sqlx::query(
        "insert into log_template (id, filename, elasticsearch_id, created_at) \
         values (nextval('log_template_id_seq'), $1, $2, now())",
    )
    .bind(&filename)
    .bind(&log_id)
    .execute(&mut **tx)
    .await
    .map_err(reset_error)?;
    sqlx::raw_sql(STAMP)
        .execute(&mut **tx)
        .await
        .map_err(reset_error)?;
    Ok(())
}

/// `COPY … FROM stdin` blocks are a client-side protocol, not SQL: each block goes through
/// `copy_in_raw` and the sequences are moved past the explicit ids afterwards.
async fn seed_fab(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>) -> Result<(), sqlx::Error> {
    for block in FAB_SEED.split("\nCOPY public.").skip(1) {
        let (header, data) = block.split_once('\n').unwrap_or((block, ""));
        let data = match data.split_once("\n\\.") {
            Some((data, _)) => format!("{data}\n"),
            None => data.to_string(),
        };
        let mut copy = tx.copy_in_raw(&format!("COPY public.{header}")).await?;
        copy.send(data.as_bytes()).await?;
        copy.finish().await?;
    }
    for table in [
        "ab_permission",
        "ab_view_menu",
        "ab_permission_view",
        "ab_role",
        "ab_permission_view_role",
        "slot_pool",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "select setval('public.{table}_id_seq', (select max(id) from public.{table}))"
        )))
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Refresh the FAB permissions a new Airflow release ships on an existing database
/// (`FabAuthManager._sync_appbuilder_roles` → `sync_roles`; reference API server startup and
/// `airflow users create`).
pub async fn sync_fab_permissions(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(FAB_SYNC_PERMISSIONS).execute(pool).await?;
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct MetaDatabase {
    pub status: &'static str,
}

#[derive(Debug, Serialize)]
pub struct SchedulerHealth {
    pub status: &'static str,
    pub latest_scheduler_heartbeat: Option<String>,
    pub detailed_status: &'static str,
    pub instances: Option<Vec<SchedulerInstance>>,
}

#[derive(Debug, Serialize)]
pub struct SchedulerInstance {
    pub hostname: Option<String>,
    pub latest_scheduler_heartbeat: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TriggererHealth {
    pub status: &'static str,
    pub latest_triggerer_heartbeat: Option<String>,
    pub detailed_status: &'static str,
    pub instances: Option<Vec<TriggererInstance>>,
}

#[derive(Debug, Serialize)]
pub struct TriggererInstance {
    pub hostname: Option<String>,
    pub latest_triggerer_heartbeat: Option<String>,
    pub team_names: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct DagProcessorHealth {
    pub status: &'static str,
    pub latest_dag_processor_heartbeat: Option<String>,
    pub detailed_status: &'static str,
    pub instances: Option<Vec<DagProcessorInstance>>,
}

#[derive(Debug, Serialize)]
pub struct DagProcessorInstance {
    pub hostname: Option<String>,
    pub latest_dag_processor_heartbeat: Option<String>,
    pub bundle_names: Option<serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub metadatabase: MetaDatabase,
    pub scheduler: SchedulerHealth,
    pub triggerer: TriggererHealth,
    pub dag_processor: DagProcessorHealth,
}

/// sqlx preallocates a slot per connection, so SQLAlchemy's "no limit" needs a number.
/// shortcut: 1000 connections, raise it if a deployment ever needs more in one process.
const UNLIMITED_CONNECTIONS: i64 = 1000;

/// The `[database]` pool options, read as `prepare_engine_args` does in `airflow/settings.py`.
/// An unreadable value is an error, as in the reference.
pub fn pool_options() -> Result<PgPoolOptions, String> {
    pool_options_from(|key| airflow_config::get("database", key))
}

/// Keys of `create_engine` that only change what Python does with the connection.
const PYTHON_ONLY: &[&str] = &[
    "_coerce_config",
    "_initialize",
    "_is_async",
    "compiler_linting",
    "dbapi",
    "echo_pool",
    "empty_in_strategy",
    "enable_from_linting",
    "hide_parameters",
    "implicit_returning",
    "insertmanyvalues_page_size",
    "json_deserializer",
    "json_serializer",
    "label_length",
    "logging_name",
    "max_identifier_length",
    "native_inet_types",
    "paramstyle",
    "plugins",
    "pool_logging_name",
    "query_cache_size",
    "server_side_cursors",
    "skip_autocommit_rollback",
    "supports_native_boolean",
    "use_insertmanyvalues",
    "use_native_hstore",
];

/// What the Rust pool takes from `sql_alchemy_engine_args`.
#[derive(Debug, Default, PartialEq)]
struct EngineArgs {
    timeout: Option<Duration>,
    isolation: Option<&'static str>,
    echo: bool,
    /// One line per key that is accepted and not applied.
    ignored: Vec<String>,
}

/// Sorts every key as `create_engine` of SQLAlchemy 2.0 does for PostgreSQL: a key it rejects is
/// an error. The value is sensitive, so messages name keys only.
fn engine_args(raw: &str, pooled: bool, psycopg2: bool) -> Result<EngineArgs, String> {
    const NAME: &str = "[database] sql_alchemy_engine_args";
    let mut out = EngineArgs::default();
    if raw.is_empty() {
        return Ok(out);
    }
    let args: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(raw).map_err(|_| format!("{NAME}: not a JSON object"))?;
    let (mut level, mut execution_level) = (None, None);
    for (key, value) in &args {
        let invalid = || format!("{NAME}: invalid value for {key:?}");
        let rejected = || format!("{NAME}: {key:?} is not accepted by create_engine");
        let reason = match key.as_str() {
            // `NullPool` rejects the options of a queue.
            "pool_timeout" | "pool_size" | "max_overflow" | "pool_use_lifo" if !pooled => {
                return Err(format!("{NAME}: {key} needs sql_alchemy_pool_enabled"));
            }
            "pool_timeout" => {
                // `null` waits for ever. sqlx counts opening a connection in this time, so keep
                // at least one second.
                let seconds = match value {
                    serde_json::Value::Null => 1e9,
                    value => value.as_f64().ok_or_else(invalid)?,
                };
                out.timeout = Some(Duration::from_secs_f64(seconds.clamp(1.0, 1e9)));
                continue;
            }
            "isolation_level" => {
                level = Some(value);
                continue;
            }
            "execution_options" => match value {
                serde_json::Value::Null => continue,
                serde_json::Value::Object(options) => {
                    execution_level = options.get("isolation_level");
                    if options.keys().all(|name| name == "isolation_level") {
                        continue;
                    }
                    "only its isolation_level is applied"
                }
                _ => return Err(invalid()),
            },
            "echo" => {
                out.echo = match value {
                    serde_json::Value::Null | serde_json::Value::Bool(false) => false,
                    serde_json::Value::Bool(true) => true,
                    serde_json::Value::String(text) if text == "debug" => true,
                    _ => return Err(invalid()),
                };
                continue;
            }
            "pool_reset_on_return" => match value {
                serde_json::Value::Null | serde_json::Value::Bool(_) => {
                    "no effect: every transaction is ended by the code that opened it"
                }
                serde_json::Value::String(text)
                    if ["rollback", "commit", "none"].contains(&text.as_str()) =>
                {
                    "no effect: every transaction is ended by the code that opened it"
                }
                _ => return Err(invalid()),
            },
            "pool_size" => "sql_alchemy_pool_size wins, as in Airflow",
            "max_overflow" => "sql_alchemy_max_overflow wins, as in Airflow",
            "pool_recycle" if pooled => "sql_alchemy_pool_recycle wins, as in Airflow",
            "pool_pre_ping" if pooled => "sql_alchemy_pool_pre_ping wins, as in Airflow",
            "pool_recycle" | "pool_pre_ping" => "no effect without pooling",
            "pool_use_lifo" | "client_encoding" => "not supported by the Rust pool",
            // Airflow sets `poolclass` itself when pooling is disabled.
            "poolclass" if !pooled || value.is_null() => "no effect",
            "module" | "pool" | "dialect" | "_dispatch" if value.is_null() => "no effect",
            "pool_events" if value.is_null() || value.as_array().is_some_and(Vec::is_empty) => {
                "no effect"
            }
            "executemany_mode" | "executemany_batch_page_size" if psycopg2 => "Python only",
            name if PYTHON_ONLY.contains(&name) => "Python only",
            // Everything else: unknown names, the arguments Airflow passes itself
            // (`connect_args`, `future`, `url`) and values no JSON can express.
            _ => return Err(rejected()),
        };
        out.ignored.push(format!("{key:?} ({reason})"));
    }
    // `execution_options` wins over the engine argument, as in SQLAlchemy.
    if let Some(value) = execution_level.or(level).filter(|value| !value.is_null()) {
        let name = value.as_str().map(|v| v.replace('_', " ").to_uppercase());
        out.isolation = match name.as_deref() {
            Some("SERIALIZABLE") => Some("serializable"),
            Some("REPEATABLE READ") => Some("repeatable read"),
            Some("READ COMMITTED") => Some("read committed"),
            Some("READ UNCOMMITTED") => Some("read uncommitted"),
            // It would turn every transaction into single statements.
            Some("AUTOCOMMIT") => {
                out.ignored.push(
                    "\"isolation_level\" (AUTOCOMMIT is not supported by the Rust pool)".into(),
                );
                None
            }
            _ => return Err(format!("{NAME}: invalid isolation_level")),
        };
    }
    Ok(out)
}

/// `echo`: sqlx reports each statement through `log`, and nothing else installs a logger.
struct Echo;

impl log::Log for Echo {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.target() == "sqlx::query"
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            eprintln!("sqlalchemy.engine: {}", record.args());
        }
    }

    fn flush(&self) {}
}

fn pool_options_from(get: impl Fn(&str) -> Option<String>) -> Result<PgPoolOptions, String> {
    let boolean = |key: &str| match get(key) {
        None => Ok(true),
        Some(value) => airflow_config::parse_bool(&value)
            .ok_or_else(|| format!("[database] {key}: not a boolean: {value:?}")),
    };
    let integer = |key: &str, default: i64| match get(key) {
        None => Ok(default),
        Some(value) => value
            .trim()
            .parse::<i64>()
            .map_err(|_| format!("[database] {key}: not an integer: {value:?}")),
    };
    let pooled = boolean("sql_alchemy_pool_enabled")?;
    // SQLAlchemy 2.0 loads psycopg2 for a URL without a driver.
    let psycopg2 = get("sql_alchemy_conn").is_some_and(|dsn| {
        dsn.starts_with("postgresql://") || dsn.starts_with("postgresql+psycopg2:")
    });
    let args = engine_args(
        &get("sql_alchemy_engine_args").unwrap_or_default(),
        pooled,
        psycopg2,
    )?;
    if !args.ignored.is_empty() {
        eprintln!(
            "airflow: [database] sql_alchemy_engine_args, not applied: {}",
            args.ignored.join(", ")
        );
    }
    if args.echo && log::set_logger(&Echo).is_ok() {
        log::set_max_level(log::LevelFilter::Debug);
    }
    let mut options = PgPoolOptions::new();
    if let Some(level) = args.isolation {
        options = options.after_connect(move |conn, _| {
            Box::pin(async move {
                sqlx::query("select set_config('default_transaction_isolation', $1, false)")
                    .bind(level)
                    .execute(conn)
                    .await?;
                Ok(())
            })
        });
    }
    if !pooled {
        // `NullPool`: no limit, and every connection is closed when it is returned.
        return Ok(options
            .max_connections(UNLIMITED_CONNECTIONS as u32)
            .after_release(|_, _| Box::pin(async { Ok(false) })));
    }
    let size = integer("sql_alchemy_pool_size", 5)?;
    let overflow = integer("sql_alchemy_max_overflow", 10)?;
    let recycle = integer("sql_alchemy_pool_recycle", 1800)?;
    // 0 size and -1 overflow both mean no limit.
    let max = if size == 0 || overflow < 0 {
        UNLIMITED_CONNECTIONS
    } else {
        size.saturating_add(overflow)
            .clamp(1, UNLIMITED_CONNECTIONS)
    };
    // -1 never recycles. 0 becomes 1 s: a zero lifetime makes the sqlx reaper spin.
    let lifetime = u64::try_from(recycle)
        .ok()
        .map(|s| Duration::from_secs(s.max(1)));
    if let Some(timeout) = args.timeout {
        options = options.acquire_timeout(timeout);
    }
    Ok(options
        .max_connections(max as u32)
        .max_lifetime(lifetime)
        .test_before_acquire(boolean("sql_alchemy_pool_pre_ping")?))
}

static POOL: tokio::sync::OnceCell<&PgPool> = tokio::sync::OnceCell::const_new();

static LAZY: OnceLock<PgPool> = OnceLock::new();

/// The one pool of the process, connected when it is first used: for a caller that must have a
/// pool while the database is down. [`pool`] returns this same pool once it can connect.
pub fn lazy_pool() -> Result<&'static PgPool, String> {
    if let Some(pool) = LAZY.get() {
        return Ok(pool);
    }
    let options = pool_options().unwrap_or_else(|err| {
        eprintln!("airflow: invalid database settings: {err}");
        std::process::exit(1)
    });
    let pool = options
        .connect_lazy(&database_url())
        .map_err(|err| err.to_string())?;
    Ok(LAZY.get_or_init(|| pool))
}

/// The shared pool, created on first use. `None` when the database cannot be reached.
///
/// Before the pool is published, rewrite any `serialized_dag` rows Airflow stored compressed so
/// every caller reads the uncompressed `data` column. With no compressed rows this is one cheap
/// existence query. An unmigrated database (no `serialized_dag` table) stays silent; a connection
/// error is logged and leaves the pool uncached so the next call tries again. A configuration
/// error ends the process: the reference cannot start with it.
pub async fn pool() -> Option<&'static PgPool> {
    POOL.get_or_try_init(|| async {
        let failed = |err: String| {
            let dsn = mask_dsn(&configured_dsn());
            eprintln!("airflow: cannot connect to the metadata database {dsn}: {err}");
        };
        let pool = lazy_pool().map_err(failed)?;
        // The connection goes back to the pool: this only checks that the database answers.
        pool.acquire()
            .await
            .map_err(|err| failed(err.to_string()))?;
        match decompress_serialized_dags(pool).await {
            Ok(_) => Ok(pool),
            Err(err) if is_missing_table(&err) => Ok(pool),
            Err(err) => {
                eprintln!("airflow: rewriting compressed serialized DAGs: {err}");
                Err(())
            }
        }
    })
    .await
    .ok()
    .copied()
}

/// Whether a token's `jti` was revoked by a logout (`RevokedToken.is_revoked`).
pub async fn revoked(jti: &str) -> Result<bool, String> {
    let pool = pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query_scalar("select exists(select 1 from revoked_token where jti = $1)")
        .bind(jti)
        .fetch_one(pool)
        .await
        .map_err(|err| err.to_string())
}

/// `[api_auth] jwt_leeway`, parsed like token verification (`auth/port.rs`).
fn jwt_leeway() -> u64 {
    airflow_config::get("api_auth", "jwt_leeway")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(10)
}

/// A token is still accepted up to `jwt_leeway` past its expiry, so its revocation must outlive
/// that window too (`revoked_token.py:64-79`); cleanup deletes rows with `exp < cutoff`.
fn cleanup_cutoff(now: DateTime<Utc>, leeway: u64) -> DateTime<Utc> {
    let Some(delta) = chrono::Duration::try_seconds(i64::try_from(leeway).unwrap_or(i64::MAX))
    else {
        return DateTime::<Utc>::MIN_UTC;
    };
    now.checked_sub_signed(delta)
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

/// Records a logout (`RevokedToken.revoke`); an `exp` outside chrono's range is left unreachable,
/// which is equivalent: such a token cannot be minted through the normal path.
pub async fn revoke(jti: &str, exp: i64) -> Result<(), String> {
    let Some(exp) = DateTime::from_timestamp(exp, 0) else {
        return Ok(());
    };
    let pool = pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query("delete from revoked_token where exp < $1")
        .bind(cleanup_cutoff(Utc::now(), jwt_leeway()))
        .execute(pool)
        .await
        .map_err(|err| err.to_string())?;
    sqlx::query(
        "insert into revoked_token (jti, exp) values ($1, $2) on conflict (jti) do nothing",
    )
    .bind(jti)
    .bind(exp)
    .execute(pool)
    .await
    .map_err(|err| err.to_string())?;
    Ok(())
}

impl HealthResponse {
    /// Body of `GET /api/v2/monitor/health`, fields in declaration order.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("HealthResponse always serialises")
    }
}

#[derive(Debug, Clone)]
pub struct JobRow {
    pub id: i32,
    pub hostname: Option<String>,
    pub state: Option<String>,
    pub latest_heartbeat: Option<DateTime<Utc>>,
    pub bundle_names: Option<serde_json::Value>,
    pub team_names: Vec<String>,
}

impl JobRow {
    fn is_alive(&self, threshold: f64) -> bool {
        match (&self.state, self.latest_heartbeat) {
            (Some(state), Some(heartbeat)) => {
                state == "running"
                    && (Utc::now() - heartbeat).num_milliseconds() as f64 / 1000.0 < threshold
            }
            _ => false,
        }
    }
}

/// `health_check_threshold` (`jobs/job.py`): read from the whole configuration, not only the
/// environment.
fn threshold(job_type: &str) -> f64 {
    let (section, key) = match job_type {
        "SchedulerJob" => ("scheduler", "scheduler_health_check_threshold"),
        "TriggererJob" => ("triggerer", "triggerer_health_check_threshold"),
        "DagProcessorJob" => ("dag_processor", "health_check_threshold"),
        _ => {
            return 10.0 * GRACE_MULTIPLIER;
        }
    };
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(30.0)
}

/// Python's `datetime.isoformat()` on a UTC value: `+00:00`, microseconds when present.
fn isoformat(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(|dt| {
        let format = if dt.timestamp_subsec_micros() == 0 {
            SecondsFormat::Secs
        } else {
            SecondsFormat::Micros
        };
        dt.to_rfc3339_opts(format, false)
    })
}

/// `get_jobs_health`: alive unfinished jobs plus the latest unfinished job, deduped by id and
/// ordered by heartbeat descending with a missing heartbeat last.
async fn jobs(pool: &PgPool, job_type: &str) -> Result<Vec<JobRow>, sqlx::Error> {
    let cutoff =
        Utc::now() - chrono::Duration::microseconds((threshold(job_type) * 1_000_000.0) as i64);
    let live = sqlx::query(
        r#"
        select id, hostname, state, latest_heartbeat, bundle_names,
               coalesce((select array_agg(team_name order by team_name) from job_team jt where jt.job_id = job.id), '{}') as team_names
        from job
        where job_type = $1 and end_date is null
          and state = 'running' and latest_heartbeat is not null and latest_heartbeat > $2
        "#,
    )
    .bind(job_type)
    .bind(cutoff)
    .fetch_all(pool)
    .await?;
    let latest = sqlx::query(
        r#"
        select id, hostname, state, latest_heartbeat, bundle_names,
               coalesce((select array_agg(team_name order by team_name) from job_team jt where jt.job_id = job.id), '{}') as team_names
        from job
        where job_type = $1 and end_date is null
        order by latest_heartbeat desc nulls last, id desc
        limit 1
        "#,
    )
    .bind(job_type)
    .fetch_optional(pool)
    .await?;

    let rows = |rows: &[sqlx::postgres::PgRow]| -> Result<Vec<JobRow>, sqlx::Error> {
        rows.iter()
            .map(|row| {
                Ok(JobRow {
                    id: row.try_get("id")?,
                    hostname: row.try_get("hostname")?,
                    state: row.try_get("state")?,
                    latest_heartbeat: row.try_get("latest_heartbeat")?,
                    bundle_names: row.try_get("bundle_names")?,
                    team_names: row
                        .try_get::<Vec<String>, _>("team_names")
                        .unwrap_or_default(),
                })
            })
            .collect()
    };
    let live = rows(&live)?;
    let latest = match latest {
        Some(row) => rows(std::slice::from_ref(&row))?.into_iter().next(),
        None => None,
    };
    Ok(merge_jobs(live, latest))
}

/// Dedupe live rows and the latest row by id, then sort by heartbeat descending (missing last),
/// matching `get_jobs_health`'s `sorted(..., reverse=True)` with `None` mapped to `datetime.min`.
fn merge_jobs(live: Vec<JobRow>, latest: Option<JobRow>) -> Vec<JobRow> {
    let mut seen = HashSet::new();
    let mut jobs: Vec<JobRow> = live
        .into_iter()
        .chain(latest)
        .filter(|job| seen.insert(job.id))
        .collect();
    jobs.sort_by_key(|job| std::cmp::Reverse(job.latest_heartbeat));
    jobs
}

fn liveness(jobs: &[JobRow], threshold: f64) -> &'static str {
    if jobs.iter().any(|job| job.is_alive(threshold)) {
        "healthy"
    } else {
        "down"
    }
}

fn legacy_status(jobs: &[JobRow], threshold: f64) -> &'static str {
    if jobs.iter().any(|job| job.is_alive(threshold)) {
        "healthy"
    } else {
        "unhealthy"
    }
}

/// `[dag_processor] dag_bundle_config_list` as `(name, team_name)`, empty when unreadable
/// (`_get_configured_bundle_team_names`: liveness fallback).
fn configured_bundles() -> Vec<(String, Option<String>)> {
    let Some(raw) = airflow_config::get("dag_processor", "dag_bundle_config_list") else {
        return Vec::new();
    };
    let parsed = serde_json::from_str::<serde_json::Value>(&raw).or_else(|_| {
        serde_json::from_str::<serde_json::Value>(&raw.replace("{{", "{").replace("}}", "}"))
    });
    let Ok(serde_json::Value::Array(items)) = parsed else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let name = item.get("name")?.as_str()?.to_string();
            let team_name = item
                .get("team_name")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string);
            Some((name, team_name))
        })
        .collect()
}

fn coverage(expected: &[String], covered: &[String]) -> &'static str {
    let missing = expected.iter().any(|b| !covered.contains(b));
    if !missing {
        return "healthy";
    }
    if expected.iter().any(|b| covered.contains(b)) {
        "degraded"
    } else {
        "down"
    }
}

fn coverage_scopes(expected: &[Option<String>], covered: &[Option<String>]) -> &'static str {
    let missing = expected.iter().any(|scope| !covered.contains(scope));
    if !missing {
        return "healthy";
    }
    if expected.iter().any(|scope| covered.contains(scope)) {
        "degraded"
    } else {
        "down"
    }
}

fn dag_processor_detailed(jobs: &[JobRow], threshold: f64) -> &'static str {
    let expected: Vec<String> = configured_bundles()
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    if expected.is_empty() {
        return liveness(jobs, threshold);
    }
    let mut covered: Vec<String> = Vec::new();
    for job in jobs.iter().filter(|job| job.is_alive(threshold)) {
        match &job.bundle_names {
            Some(serde_json::Value::Array(names)) => {
                for name in names.iter().filter_map(|n| n.as_str()) {
                    if expected.iter().any(|b| b == name) && !covered.iter().any(|c| c == name) {
                        covered.push(name.to_owned());
                    }
                }
            }
            // A processor started without --bundle-name parses every configured bundle.
            _ => return coverage(&expected, &expected),
        }
    }
    coverage(&expected, &covered)
}

fn triggerer_detailed(jobs: &[JobRow], threshold: f64) -> &'static str {
    if !airflow_config::multi_team() {
        return liveness(jobs, threshold);
    }
    let expected: Vec<Option<String>> = configured_bundles()
        .into_iter()
        .map(|(_, team_name)| team_name)
        .collect();
    if expected.is_empty() {
        return liveness(jobs, threshold);
    }
    let mut covered: Vec<Option<String>> = Vec::new();
    for job in jobs.iter().filter(|job| job.is_alive(threshold)) {
        if job.team_names.is_empty() {
            covered.push(None);
        } else {
            covered.extend(job.team_names.iter().cloned().map(Some));
        }
    }
    coverage_scopes(&expected, &covered)
}

fn scheduler_section(jobs: Result<Vec<JobRow>, sqlx::Error>) -> SchedulerHealth {
    let threshold = threshold("SchedulerJob");
    match jobs {
        Err(_) => SchedulerHealth {
            status: "unhealthy",
            latest_scheduler_heartbeat: None,
            detailed_status: "down",
            instances: None,
        },
        Ok(jobs) => {
            let live: Vec<SchedulerInstance> = jobs
                .iter()
                .filter(|job| job.is_alive(threshold))
                .map(|job| SchedulerInstance {
                    hostname: job.hostname.clone(),
                    latest_scheduler_heartbeat: isoformat(job.latest_heartbeat),
                })
                .collect();
            SchedulerHealth {
                status: legacy_status(&jobs, threshold),
                latest_scheduler_heartbeat: jobs
                    .first()
                    .and_then(|job| isoformat(job.latest_heartbeat)),
                detailed_status: liveness(&jobs, threshold),
                instances: if live.is_empty() { None } else { Some(live) },
            }
        }
    }
}

fn triggerer_section(jobs: Result<Vec<JobRow>, sqlx::Error>) -> TriggererHealth {
    let threshold = threshold("TriggererJob");
    match jobs {
        Err(_) => TriggererHealth {
            status: "unhealthy",
            latest_triggerer_heartbeat: None,
            detailed_status: "down",
            instances: None,
        },
        Ok(jobs) => {
            let live: Vec<TriggererInstance> = jobs
                .iter()
                .filter(|job| job.is_alive(threshold))
                .map(|job| TriggererInstance {
                    hostname: job.hostname.clone(),
                    latest_triggerer_heartbeat: isoformat(job.latest_heartbeat),
                    team_names: job.team_names.clone(),
                })
                .collect();
            TriggererHealth {
                status: legacy_status(&jobs, threshold),
                latest_triggerer_heartbeat: jobs
                    .first()
                    .and_then(|job| isoformat(job.latest_heartbeat)),
                detailed_status: triggerer_detailed(&jobs, threshold),
                instances: if live.is_empty() { None } else { Some(live) },
            }
        }
    }
}

fn dag_processor_section(jobs: Result<Vec<JobRow>, sqlx::Error>) -> DagProcessorHealth {
    let threshold = threshold("DagProcessorJob");
    match jobs {
        Err(_) => DagProcessorHealth {
            status: "unhealthy",
            latest_dag_processor_heartbeat: None,
            detailed_status: "down",
            instances: None,
        },
        Ok(jobs) => {
            let live: Vec<DagProcessorInstance> = jobs
                .iter()
                .filter(|job| job.is_alive(threshold))
                .map(|job| DagProcessorInstance {
                    hostname: job.hostname.clone(),
                    latest_dag_processor_heartbeat: isoformat(job.latest_heartbeat),
                    bundle_names: job.bundle_names.clone(),
                })
                .collect();
            DagProcessorHealth {
                status: legacy_status(&jobs, threshold),
                latest_dag_processor_heartbeat: jobs
                    .first()
                    .and_then(|job| isoformat(job.latest_heartbeat)),
                detailed_status: dag_processor_detailed(&jobs, threshold),
                instances: if live.is_empty() { None } else { Some(live) },
            }
        }
    }
}

/// `None` means the database could not be reached: every component reports its error state.
pub async fn health(pool: Option<&PgPool>) -> HealthResponse {
    match pool {
        None => HealthResponse {
            metadatabase: MetaDatabase {
                status: "unhealthy",
            },
            scheduler: scheduler_section(Err(sqlx::Error::PoolClosed)),
            triggerer: triggerer_section(Err(sqlx::Error::PoolClosed)),
            dag_processor: dag_processor_section(Err(sqlx::Error::PoolClosed)),
        },
        Some(pool) => {
            let scheduler = jobs(pool, "SchedulerJob").await;
            let triggerer = jobs(pool, "TriggererJob").await;
            let dag_processor = jobs(pool, "DagProcessorJob").await;
            let metadatabase = if scheduler.is_err() && triggerer.is_err() && dag_processor.is_err()
            {
                "unhealthy"
            } else {
                "healthy"
            };
            HealthResponse {
                metadatabase: MetaDatabase {
                    status: metadatabase,
                },
                scheduler: scheduler_section(scheduler),
                triggerer: triggerer_section(triggerer),
                dag_processor: dag_processor_section(dag_processor),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sslmode_follows_libpq() {
        let home = std::env::temp_dir().join(format!("airflow-db-ssl-{}", std::process::id()));
        std::fs::create_dir_all(home.join(".postgresql")).unwrap();
        let home_str = home.to_str().unwrap().to_string();
        let run = |query: &str| {
            let env = |name: &str| (name == "HOME").then(|| home_str.clone());
            libpq_sslmode(format!("postgres://u@h/db{query}"), env).replace("postgres://u@h/db", "")
        };
        assert_eq!(run(""), "");
        assert_eq!(run("?sslmode=allow"), "?sslmode=allow&sslmode=prefer");
        assert_eq!(run("?sslmode=require"), "?sslmode=require");
        assert_eq!(run("?sslmode=verify-full"), "?sslmode=verify-full");
        assert!(run("?sslmode=verify-ca").ends_with("root.crt"));
        assert_eq!(
            run("?sslrootcert=system&sslmode=require"),
            "?sslmode=require&sslmode=verify-full"
        );
        assert_eq!(
            run("?host=/run/pg&sslmode=require"),
            "?host=/run/pg&sslmode=require&sslmode=disable"
        );
        std::fs::write(home.join(".postgresql/root.crt"), "x").unwrap();
        for query in [
            "?sslmode=require",
            "?sslmode=require&sslrootcert=/etc/hosts",
        ] {
            assert!(run(query).contains("&sslmode=verify-ca&sslrootcert=%2F"));
        }
        assert!(run("?sslmode=verify-full").ends_with("root.crt"));
        assert_eq!(run("?sslmode=disable"), "?sslmode=disable");
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[test]
    fn prefer_goes_clear_after_a_failed_handshake() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.read_exact(&mut [0u8; 8]).unwrap();
            socket.write_all(b"S").unwrap();
            let _ = socket.read(&mut [0u8; 512]);
            socket.write_all(b"not a TLS record").unwrap();
            let _ = socket.read(&mut [0u8; 512]);
        });
        let dsn = format!("postgres://u@127.0.0.1:{port}/db?sslmode=prefer");
        assert_eq!(
            clear_after_failed_handshake(dsn.clone()),
            format!("{dsn}&sslmode=disable")
        );
    }

    #[test]
    fn dsn_masks_the_password_and_query_secrets() {
        assert_eq!(
            mask_dsn("postgresql+psycopg://airflow:airflow@postgres/airflow"),
            "postgresql+psycopg://airflow:***@postgres/airflow"
        );
        assert_eq!(
            mask_dsn("postgres://host/db?password=hunter2&user=airflow"),
            "postgres://host/db?password=***&user=airflow"
        );
        assert_eq!(
            mask_dsn("postgres://user@host/db?sslkey=/run/key"),
            "postgres://user:***@host/db?sslkey=/run/key"
        );
    }

    #[test]
    fn dsn_drops_the_sqlalchemy_driver() {
        assert_eq!(
            normalize_dsn("postgresql+psycopg://airflow:airflow@postgres/airflow"),
            "postgres://airflow:airflow@postgres/airflow"
        );
        assert_eq!(normalize_dsn("postgres://a/b"), "postgres://a/b");
        assert_eq!(normalize_dsn("sqlite:///x.db"), "sqlite:///x.db");
    }

    #[test]
    fn isoformat_uses_python_shape() {
        let dt: DateTime<Utc> = "2026-11-19T17:18:59.861139Z".parse().expect("parses");
        assert_eq!(
            isoformat(Some(dt)).as_deref(),
            Some("2026-11-19T17:18:59.861139+00:00")
        );
        let whole: DateTime<Utc> = "2026-11-19T17:18:59Z".parse().expect("parses");
        assert_eq!(
            isoformat(Some(whole)).as_deref(),
            Some("2026-11-19T17:18:59+00:00")
        );
        assert_eq!(isoformat(None), None);
    }

    fn job(id: i32, heartbeat: Option<&str>) -> JobRow {
        JobRow {
            id,
            hostname: Some(format!("host-{id}")),
            state: Some("running".to_string()),
            latest_heartbeat: heartbeat.map(|value| value.parse().expect("heartbeat")),
            bundle_names: None,
            team_names: Vec::new(),
        }
    }

    #[test]
    fn jobs_merge_dedupes_sorts_descending_and_keeps_missing_heartbeats_last() {
        let live = vec![
            job(1, Some("2026-01-01T00:00:05Z")),
            job(2, Some("2026-01-01T00:00:10Z")),
        ];
        let merged = merge_jobs(live.clone(), Some(job(3, Some("2026-01-01T00:00:20Z"))));
        assert_eq!(
            merged.iter().map(|job| job.id).collect::<Vec<_>>(),
            [3, 2, 1]
        );

        // The latest row is usually already in the live set: dedupe keeps it once.
        let merged = merge_jobs(live.clone(), Some(job(2, Some("2026-01-01T00:00:10Z"))));
        assert_eq!(merged.iter().map(|job| job.id).collect::<Vec<_>>(), [2, 1]);

        // A stale latest job remains visible, and a missing heartbeat sorts last.
        let merged = merge_jobs(
            vec![job(1, Some("2026-01-01T00:00:05Z"))],
            Some(job(4, None)),
        );
        assert_eq!(merged.iter().map(|job| job.id).collect::<Vec<_>>(), [1, 4]);
        assert_eq!(
            merged[0].latest_heartbeat,
            job(1, Some("2026-01-01T00:00:05Z")).latest_heartbeat
        );
    }

    #[test]
    fn revoked_cleanup_keeps_tokens_inside_the_jwt_leeway() {
        let now: DateTime<Utc> = "2026-12-18T19:00:00Z".parse().expect("now");
        let cutoff = cleanup_cutoff(now, 10);
        assert_eq!(cutoff, now - chrono::Duration::seconds(10));
        // The boundary row itself is kept (`exp < cutoff`); only older rows are deleted.
        let inside = now - chrono::Duration::seconds(5);
        let boundary = cutoff;
        let outside = now - chrono::Duration::seconds(11);
        assert!(inside >= cutoff);
        assert!(!(boundary < cutoff));
        assert!(outside < cutoff);
        assert_eq!(cleanup_cutoff(now, 0), now);
        assert_eq!(cleanup_cutoff(now, u64::MAX), DateTime::<Utc>::MIN_UTC);
    }

    #[test]
    fn reset_schema_drop_list_is_derived_and_complete() {
        let schema = reset_schema();
        let table_lines: Vec<&str> = SCHEMA
            .lines()
            .filter(|line| line.starts_with("CREATE TABLE public."))
            .collect();
        assert_eq!(table_lines.len(), 73);
        assert_eq!(schema.tables.len(), table_lines.len());
        assert_eq!(
            schema.tables.iter().collect::<HashSet<_>>().len(),
            schema.tables.len()
        );
        for line in &table_lines {
            let name = schema_identifier(&line["CREATE TABLE public.".len()..]).unwrap();
            assert!(schema.tables.iter().any(|table| table == name), "{name}");
        }
        for required in [
            "connection",
            "ab_user",
            "ab_role",
            "session",
            "alembic_version",
            "alembic_version_fab",
        ] {
            assert!(schema.tables.iter().any(|table| table == required));
        }
        assert!(
            !schema
                .tables
                .iter()
                .any(|table| table.starts_with("celery_"))
        );

        let sequence_lines: Vec<&str> = SCHEMA
            .lines()
            .filter(|line| line.starts_with("CREATE SEQUENCE public."))
            .collect();
        assert_eq!(sequence_lines.len(), 30);
        assert_eq!(schema.sequences.len(), sequence_lines.len());
        for line in &sequence_lines {
            let name = schema_identifier(&line["CREATE SEQUENCE public.".len()..]).unwrap();
            assert!(schema.sequences.iter().any(|sequence| sequence == name));
        }
        assert!(schema.sequences.iter().any(|name| name == "ab_user_id_seq"));
        assert!(
            schema
                .sequences
                .iter()
                .any(|name| name == "slot_pool_id_seq")
        );
        assert!(
            !schema
                .sequences
                .iter()
                .any(|name| name == "task_id_sequence")
        );
        assert!(
            !schema
                .sequences
                .iter()
                .any(|name| name == "taskset_id_sequence")
        );

        // Every foreign key between bundled tables points from an earlier drop to a later one.
        let mut statement = String::new();
        let mut edges = 0;
        for line in SCHEMA.lines() {
            if statement.is_empty() && !line.starts_with("ALTER TABLE ONLY public.") {
                continue;
            }
            statement.push_str(line);
            statement.push(' ');
            if !line.trim_end().ends_with(';') {
                continue;
            }
            let child =
                schema_identifier(&statement["ALTER TABLE ONLY public.".len()..]).expect("child");
            if let Some(pos) = statement.find("REFERENCES public.") {
                let parent = schema_identifier(&statement[pos + "REFERENCES public.".len()..])
                    .expect("parent");
                edges += 1;
                if child != parent {
                    let child_at = schema
                        .tables
                        .iter()
                        .position(|name| name == child)
                        .expect("child listed");
                    let parent_at = schema
                        .tables
                        .iter()
                        .position(|name| name == parent)
                        .expect("parent listed");
                    assert!(child_at < parent_at, "{child} must drop before {parent}");
                }
            }
            statement.clear();
        }
        assert_eq!(edges, 77);
    }

    #[test]
    fn celery_result_tables_are_a_separate_schema_piece() {
        assert!(!SCHEMA.contains("celery_taskmeta"));
        assert!(!SCHEMA.contains("celery_tasksetmeta"));
        assert!(!SCHEMA.contains("task_id_sequence"));
        assert!(!SCHEMA.contains("taskset_id_sequence"));
        assert!(CELERY_SCHEMA.contains("CREATE TABLE public.celery_taskmeta"));
        assert!(CELERY_SCHEMA.contains("CREATE TABLE public.celery_tasksetmeta"));
        assert!(CELERY_SCHEMA.contains("CREATE SEQUENCE public.task_id_sequence"));
        assert!(CELERY_SCHEMA.contains("CREATE SEQUENCE public.taskset_id_sequence"));
        assert!(!CELERY_SCHEMA.contains("CREATE TABLE public.connection"));
        assert_eq!(AIRFLOW_MOVED_TABLE_PREFIX, "_airflow_moved");
    }

    #[test]
    fn coverage_reports_healthy_degraded_and_down() {
        let expected = vec!["a".to_string(), "b".to_string()];
        assert_eq!(coverage(&expected, &expected), "healthy");
        assert_eq!(coverage(&expected, &["a".to_string()]), "degraded");
        assert_eq!(coverage(&expected, &[]), "down");
        let scoped = vec![Some("team_a".to_string()), None];
        assert_eq!(coverage_scopes(&scoped, &scoped), "healthy");
        assert_eq!(coverage_scopes(&scoped, &[None]), "degraded");
        assert_eq!(
            coverage_scopes(&scoped, &[Some("team_b".to_string())]),
            "down"
        );
    }

    #[test]
    fn the_fab_seed_and_sync_give_dag_bundles_to_op_and_admin() {
        fn rows<'a>(table: &str, seed: &'a str) -> Vec<Vec<&'a str>> {
            let marker = format!("COPY public.{table} ");
            seed.split('\n')
                .skip_while(|line| !line.starts_with(&marker))
                .skip(1)
                .take_while(|line| *line != "\\.")
                .map(|line| line.split('\t').collect::<Vec<_>>())
                .collect()
        }
        fn find<'a>(rows: &[Vec<&'a str>], name: &str) -> Option<&'a str> {
            rows.iter()
                .find(|row| row.get(1) == Some(&name))
                .and_then(|row| row.first().copied())
        }
        let permissions = rows("ab_permission", FAB_SEED);
        let views = rows("ab_view_menu", FAB_SEED);
        assert_eq!(find(&permissions, "can_read"), Some("2"));
        assert_eq!(find(&permissions, "menu_access"), Some("4"));
        let dag_bundles = find(&views, "Dag Bundles").expect("Dag Bundles view seeded");
        let permission_views = rows("ab_permission_view", FAB_SEED);
        let dag_bundle_views: Vec<&str> = permission_views
            .iter()
            .filter(|row| {
                row.get(2) == Some(&dag_bundles) && matches!(row.get(1), Some(&"2") | Some(&"4"))
            })
            .filter_map(|row| row.first().copied())
            .collect();
        assert_eq!(dag_bundle_views.len(), 2);
        let role_grants = rows("ab_permission_view_role", FAB_SEED);
        for role in ["1", "5"] {
            for view in &dag_bundle_views {
                assert!(
                    role_grants
                        .iter()
                        .any(|row| row.get(1).copied() == Some(*view)
                            && row.get(2).copied() == Some(role)),
                    "role {role} must have Dag Bundles permission view {view}"
                );
            }
        }
        for role in ["3", "4"] {
            assert!(!role_grants.iter().any(|row| {
                dag_bundle_views.contains(&row.get(1).copied().unwrap_or(""))
                    && row.get(2).copied() == Some(role)
            }));
        }
        assert!(FAB_SYNC_PERMISSIONS.contains("Dag Bundles"));
        assert!(FAB_SYNC_PERMISSIONS.contains("on conflict"));
    }

    #[test]
    fn pool_options_follow_the_database_section() {
        let options = |set: &[(&str, &str)]| {
            pool_options_from(|key| {
                set.iter()
                    .find(|(name, _)| *name == key)
                    .map(|(_, value)| value.to_string())
            })
        };
        let secs = |s| Some(Duration::from_secs(s));

        let defaults = options(&[]).unwrap();
        assert_eq!(defaults.get_max_connections(), 15);
        assert_eq!(defaults.get_max_lifetime(), secs(1800));
        assert!(defaults.get_test_before_acquire());

        let set = options(&[
            ("sql_alchemy_pool_size", "20"),
            ("sql_alchemy_max_overflow", "0"),
            ("sql_alchemy_pool_recycle", "-1"),
            ("sql_alchemy_pool_pre_ping", "False"),
        ])
        .unwrap();
        assert_eq!(set.get_max_connections(), 20);
        assert_eq!(set.get_max_lifetime(), None);
        assert!(!set.get_test_before_acquire());

        for unlimited in [
            ("sql_alchemy_pool_size", "0"),
            ("sql_alchemy_max_overflow", "-1"),
            ("sql_alchemy_pool_enabled", "False"),
        ] {
            assert_eq!(options(&[unlimited]).unwrap().get_max_connections(), 1000);
        }
        let zero = options(&[("sql_alchemy_pool_recycle", "0")]).unwrap();
        assert_eq!(zero.get_max_lifetime(), secs(1));

        let args = ("sql_alchemy_engine_args", r#"{"pool_timeout": 7}"#);
        assert_eq!(
            options(&[args]).unwrap().get_acquire_timeout(),
            Duration::from_secs(7)
        );

        assert!(options(&[("sql_alchemy_pool_size", "many")]).is_err());
        assert!(options(&[("sql_alchemy_pool_enabled", "maybe")]).is_err());
    }

    #[test]
    fn engine_args_sorts_every_key_like_create_engine() {
        let one = |key: &str, value: &str, pooled: bool| {
            engine_args(&format!("{{\"{key}\": {value}}}"), pooled, false)
        };
        let applied = |key: &str, value: &str| one(key, value, true).unwrap();

        assert_eq!(engine_args("", true, false).unwrap(), EngineArgs::default());
        assert!(engine_args("[1]", true, false).is_err());
        assert!(engine_args("not json", true, false).is_err());

        let secs = Some(Duration::from_secs(7));
        assert_eq!(applied("pool_timeout", "7").timeout, secs);
        assert!(applied("pool_timeout", "null").timeout.is_some());
        assert!(one("pool_timeout", "\"7\"", true).is_err());

        for (value, level) in [
            ("\"SERIALIZABLE\"", Some("serializable")),
            ("\"repeatable_read\"", Some("repeatable read")),
            ("\"READ COMMITTED\"", Some("read committed")),
            ("\"read uncommitted\"", Some("read uncommitted")),
            ("\"AUTOCOMMIT\"", None),
            ("null", None),
        ] {
            assert_eq!(applied("isolation_level", value).isolation, level);
        }
        assert!(one("isolation_level", "\"SNAPSHOT\"", true).is_err());
        assert!(one("isolation_level", "1", true).is_err());

        let both = r#"{"execution_options": {"isolation_level": "SERIALIZABLE"},
            "isolation_level": "REPEATABLE READ"}"#;
        let both = engine_args(both, true, false).unwrap();
        assert_eq!(both.isolation, Some("serializable"));
        assert!(one("execution_options", "1", true).is_err());

        assert!(applied("echo", "true").echo);
        assert!(applied("echo", "\"debug\"").echo);
        assert!(!applied("echo", "false").echo);
        assert!(one("echo", "\"yes\"", true).is_err());

        for value in ["\"rollback\"", "\"commit\"", "\"none\"", "null", "true"] {
            assert_eq!(applied("pool_reset_on_return", value).ignored.len(), 1);
        }
        assert!(one("pool_reset_on_return", "\"never\"", true).is_err());

        let accepted = [
            "pool_size",
            "max_overflow",
            "pool_recycle",
            "pool_pre_ping",
            "pool_use_lifo",
            "client_encoding",
        ];
        for key in accepted.iter().chain(PYTHON_ONLY) {
            assert_eq!(applied(key, "1").ignored.len(), 1, "{key}");
        }

        for key in ["pool_timeout", "pool_size", "max_overflow", "pool_use_lifo"] {
            assert!(one(key, "1", false).is_err(), "{key}");
        }
        for key in ["pool_recycle", "pool_pre_ping", "poolclass"] {
            assert!(one(key, "1", false).is_ok(), "{key}");
        }

        for key in [
            "poolclass",
            "module",
            "pool",
            "dialect",
            "_dispatch",
            "pool_events",
        ] {
            assert!(one(key, "null", true).is_ok(), "{key}");
            assert!(one(key, "\"x\"", true).is_err(), "{key}");
        }
        for key in [
            "connect_args",
            "future",
            "url",
            "creator",
            "strategy",
            "timeout",
            "use_lifo",
            "nope",
        ] {
            assert!(one(key, "null", true).is_err(), "{key}");
        }

        for key in ["executemany_mode", "executemany_batch_page_size"] {
            let args = format!("{{\"{key}\": 1}}");
            assert!(engine_args(&args, true, true).is_ok());
            assert!(engine_args(&args, true, false).is_err());
        }
    }
}
