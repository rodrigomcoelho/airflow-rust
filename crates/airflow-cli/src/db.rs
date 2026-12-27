//! The native `airflow db` admin command bodies beyond `migrate`.

use std::process::Command;
use std::time::Duration;

use sqlx::Connection;
use sqlx::types::chrono::Utc;

use crate::{exit_message, write_stdout};

/// The only external DB manager this port implements for `db reset`.
const FAB_DB_MANAGER: &str = "airflow.providers.fab.auth_manager.models.db.FABDBManager";

/// `[database] sql_alchemy_schema`: non-empty puts Airflow outside `public`, which stays on the
/// reference CLI.
fn sql_alchemy_schema_empty() -> bool {
    sql_alchemy_schema_is_empty(airflow_config::get("database", "sql_alchemy_schema").as_deref())
}

fn sql_alchemy_schema_is_empty(value: Option<&str>) -> bool {
    value.is_none_or(|value| value.trim().is_empty())
}

/// `[database] external_db_managers`: anything besides FAB needs the Python provider manager.
fn only_fab_external_managers() -> bool {
    external_managers_supported(airflow_config::get("database", "external_db_managers").as_deref())
}

fn external_managers_supported(value: Option<&str>) -> bool {
    value.is_none_or(|value| {
        value
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .all(|name| name == FAB_DB_MANAGER)
    })
}

pub async fn dispatch(args: &[String]) -> Option<i32> {
    match args.first().map(String::as_str) {
        Some("check") => check(&args[1..]).await,
        Some("check-migrations") => check_migrations(&args[1..]).await,
        Some("reset") => reset(&args[1..]).await,
        Some("shell") => shell(&args[1..]).await,
        _ => None,
    }
}

fn split_flag(arg: &str) -> (&str, bool) {
    match arg.split_once('=') {
        Some((flag, _)) => (flag, true),
        None => (arg, false),
    }
}

fn take_value(args: &[String], index: &mut usize) -> Option<String> {
    let arg = &args[*index];
    if let Some((_, value)) = arg.split_once('=') {
        *index += 1;
        return Some(value.to_string());
    }
    let value = args.get(*index + 1)?.clone();
    *index += 2;
    Some(value)
}

fn is_flag(arg: &str) -> bool {
    arg != "-" && arg.starts_with('-') && !arg[1..].starts_with(|c: char| c.is_ascii_digit())
}

fn is_verbose(arg: &str) -> bool {
    matches!(split_flag(arg).0, "-v" | "--verbose")
}

fn valid_verbose(args: &[String], index: &mut usize) -> bool {
    let arg = &args[*index];
    if arg.contains('=') {
        return false;
    }
    *index += 1;
    true
}

fn positive_int(value: &str, allow_zero: bool) -> Option<i64> {
    let trimmed = value.trim();
    let digits = trimmed.strip_prefix('+').unwrap_or(trimmed);
    if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let parsed: i64 = digits.parse().ok()?;
    if parsed == 0 && !allow_zero {
        return None;
    }
    Some(parsed)
}

fn stamp() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

/// `structlog`-style log line the reference emits for `db check`.
fn connection_successful_line() -> String {
    format!(
        "{} [info     ] {:<30} [airflow.utils.db] loc=db.py:1579\n",
        stamp(),
        "Connection successful."
    )
}

async fn check(args: &[String]) -> Option<i32> {
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "--retry" => {
                    let value = take_value(args, &mut index)?;
                    positive_int(&value, true)?;
                }
                "--retry-delay" => {
                    let value = take_value(args, &mut index)?;
                    positive_int(&value, false)?;
                }
                flag if is_verbose(flag) => {
                    if !valid_verbose(args, &mut index) {
                        return None;
                    }
                }
                _ => return None,
            }
        } else {
            return None;
        }
    }
    let pool = match airflow_db::pool().await {
        Some(pool) => pool,
        None => return None,
    };
    sqlx::query_scalar::<_, i32>("select 1 as is_alive;")
        .fetch_one(pool)
        .await
        .ok()?;
    write_stdout(&connection_successful_line());
    Some(0)
}

async fn check_migrations(args: &[String]) -> Option<i32> {
    let mut timeout: i64 = 0;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "-t" | "--migration-wait-timeout" => {
                    let value = take_value(args, &mut index)?;
                    timeout = value.trim().parse::<i64>().ok()?;
                }
                flag if is_verbose(flag) => {
                    if !valid_verbose(args, &mut index) {
                        return None;
                    }
                }
                _ => return None,
            }
        } else {
            return None;
        }
    }
    let mut conn = sqlx::PgConnection::connect(&airflow_db::database_url())
        .await
        .ok()?;
    let timeout = timeout.max(1);
    let mut ticker = 0;
    loop {
        let db_heads = heads(&mut conn, "alembic_version").await;
        let fab_heads = heads(&mut conn, "alembic_version_fab").await;
        let core_ok =
            db_heads.len() == 1 && db_heads[0] == airflow_db::upgrade::CORE_MIGRATION_HEAD;
        // The FAB manager is always configured, so the reference requires its head too:
        // measured on a core-at-head database without ab_* tables, `db check-migrations -t 2`
        // exits 1 on the reference. A database migrated by this port always has FAB tables.
        let fab_ok =
            fab_heads.len() == 1 && fab_heads[0] == airflow_db::upgrade::FAB_MIGRATION_HEAD;
        if core_ok && fab_ok {
            let _ = conn.close().await;
            return Some(0);
        }
        if ticker + 1 >= timeout {
            let db_set = db_heads
                .iter()
                .map(|head| format!("'{head}'"))
                .collect::<Vec<_>>()
                .join(", ");
            eprintln!(
                "There are still unapplied migrations after {timeout} seconds. Migration Head(s) in DB: {{{db_set}}} | Migration Head(s) in Source Code: {{'{}'}}",
                airflow_db::upgrade::CORE_MIGRATION_HEAD
            );
            let _ = conn.close().await;
            return Some(1);
        }
        write_stdout(&format!(
            "{} [info     ] Waiting for migrations... {ticker} second(s) [airflow.utils.db] loc=db.py:924\n",
            stamp()
        ));
        ticker += 1;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn heads(conn: &mut sqlx::PgConnection, table: &str) -> Vec<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select version_num from {table}"
    )))
    .fetch_all(conn)
    .await
    .unwrap_or_default()
}

#[derive(Debug, PartialEq, Eq)]
struct Dsn {
    scheme: String,
    username: Option<String>,
    password: Option<String>,
    host: Option<String>,
    port: Option<u16>,
    database: Option<String>,
    query: Option<String>,
}

fn unquote(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut raw = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let Ok(byte) = u8::from_str_radix(&value[index + 1..index + 3], 16)
        {
            raw.push(byte);
            index += 3;
            continue;
        }
        raw.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&raw).into_owned()
}

fn parse_dsn(raw: &str) -> Option<Dsn> {
    let (scheme, rest) = raw.split_once("://")?;
    let (before_fragment, _) = rest.split_once('#').unwrap_or((rest, ""));
    let (body, query) = match before_fragment.split_once('?') {
        Some((body, query)) => (body, Some(query.to_string())),
        None => (before_fragment, None),
    };
    let (authority, path) = match body.split_once('/') {
        Some((authority, path)) => (authority, Some(path)),
        None => (body, None),
    };
    let (userinfo, host_port) = match authority.rsplit_once('@') {
        Some((userinfo, host_port)) => (Some(userinfo), host_port),
        None => (None, authority),
    };
    let (username, password) = match userinfo {
        Some(info) => match info.split_once(':') {
            Some((user, password)) => (
                Some(unquote(user)),
                if password.is_empty() {
                    None
                } else {
                    Some(unquote(password))
                },
            ),
            None => (Some(unquote(info)), None),
        },
        None => (None, None),
    };
    let (host, port) = if host_port.starts_with('[') {
        let end = host_port.find(']')?;
        let host = &host_port[..=end];
        let port = host_port[end + 1..].strip_prefix(':');
        (
            Some(unquote(host)),
            match port {
                Some(port) if !port.is_empty() => Some(port.parse().ok()?),
                _ => None,
            },
        )
    } else {
        match host_port.rsplit_once(':') {
            Some((host, port)) if !host.contains(':') && !port.is_empty() => {
                (Some(unquote(host)), Some(port.parse().ok()?))
            }
            _ if host_port.is_empty() => (None, None),
            _ => (Some(unquote(host_port)), None),
        }
    };
    let database = path.filter(|path| !path.is_empty()).map(unquote);
    Some(Dsn {
        scheme: scheme.to_string(),
        username,
        password,
        host,
        port,
        database,
        query,
    })
}

/// `repr(sqlalchemy.engine.url.URL)`: `render_as_string(hide_password=True)`.
fn url_repr(dsn: &Dsn) -> String {
    let mut out = format!("{}://", dsn.scheme);
    if let Some(username) = &dsn.username {
        out.push_str(&crate::json::quote(username));
        if dsn.password.is_some() {
            out.push_str(":***");
        }
        out.push('@');
    }
    if let Some(host) = &dsn.host {
        out.push_str(host);
    }
    if let Some(port) = dsn.port {
        out.push_str(&format!(":{port}"));
    }
    if let Some(database) = &dsn.database {
        out.push('/');
        out.push_str(
            &database
                .split('/')
                .map(crate::json::quote)
                .collect::<Vec<_>>()
                .join("/"),
        );
    }
    if let Some(query) = &dsn.query {
        out.push('?');
        out.push_str(query);
    }
    out
}

fn backend_name(scheme: &str) -> &str {
    scheme.split('+').next().unwrap_or(scheme)
}

async fn reset(args: &[String]) -> Option<i32> {
    let mut yes = false;
    let mut skip_init = false;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "-y" | "--yes" => {
                    if arg.contains('=') {
                        return None;
                    }
                    yes = true;
                    index += 1;
                }
                "-s" | "--skip-init" => {
                    if arg.contains('=') {
                        return None;
                    }
                    skip_init = true;
                    index += 1;
                }
                "-m" | "--use-migration-files" => {
                    if arg.contains('=') {
                        return None;
                    }
                    index += 1;
                }
                flag if is_verbose(flag) => {
                    if !valid_verbose(args, &mut index) {
                        return None;
                    }
                }
                _ => return None,
            }
        } else {
            return None;
        }
    }
    if !yes || !sql_alchemy_schema_empty() || !only_fab_external_managers() {
        return None;
    }
    let raw = airflow_db::configured_dsn();
    let dsn = parse_dsn(&raw)?;
    let rendered = format!("DB: {}\n", url_repr(&dsn));
    match airflow_db::reset(&airflow_db::database_url(), skip_init, || {
        write_stdout(&rendered)
    })
    .await
    {
        Ok(airflow_db::ResetOutcome::Done) => Some(0),
        Ok(airflow_db::ResetOutcome::NonPublicSchema) => None,
        Err(err) => {
            eprintln!("airflow: cannot reset the metadata database: {err}");
            Some(1)
        }
    }
}

async fn shell(args: &[String]) -> Option<i32> {
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                flag if is_verbose(flag) => {
                    if !valid_verbose(args, &mut index) {
                        return None;
                    }
                }
                _ => return None,
            }
        } else {
            return None;
        }
    }
    let raw = airflow_db::configured_dsn();
    let dsn = parse_dsn(&raw)?;
    let database = dsn.database.clone().filter(|value| !value.is_empty());
    if !matches!(backend_name(&dsn.scheme), "postgresql" | "postgres") {
        return None;
    }
    let database = database?;
    write_stdout(&format!("DB: {}\n", url_repr(&dsn)));
    let mut command = Command::new("psql");
    command
        .env("PGHOST", dsn.host.unwrap_or_default())
        .env(
            "PGPORT",
            dsn.port
                .map(|port| port.to_string())
                .unwrap_or_else(|| "5432".to_string()),
        )
        .env("PGUSER", dsn.username.unwrap_or_default())
        .env("PGPASSWORD", dsn.password.unwrap_or_default())
        .env("PGDATABASE", database);
    if command.status().is_err() {
        return exit_message("airflow: cannot run psql");
    }
    Some(0)
}

#[cfg(test)]
mod tests {
    #[test]
    fn percent_before_a_multibyte_character_stays_literal() {
        assert_eq!(super::unquote("%aé"), "%aé");
        assert_eq!(super::unquote("%é1"), "%é1");
        assert_eq!(super::unquote("%+f"), "%+f");
        assert_eq!(super::unquote("%C3%A9%4"), "é%4");
    }

    use super::*;

    #[test]
    fn url_repr_masks_password_like_sqlalchemy() {
        let dsn = parse_dsn("postgresql+psycopg://airflow:secret@postgres/airflow").unwrap();
        assert_eq!(
            url_repr(&dsn),
            "postgresql+psycopg://airflow:***@postgres/airflow"
        );
        let dsn = parse_dsn("postgresql://airflow@localhost:15432/airflow").unwrap();
        assert_eq!(
            url_repr(&dsn),
            "postgresql://airflow@localhost:15432/airflow"
        );
        let dsn = parse_dsn("sqlite:////tmp/airflow.db").unwrap();
        assert_eq!(url_repr(&dsn), "sqlite:////tmp/airflow.db");
    }

    #[test]
    fn sql_alchemy_schema_must_be_empty_for_native_reset() {
        assert!(sql_alchemy_schema_is_empty(None));
        assert!(sql_alchemy_schema_is_empty(Some("")));
        assert!(sql_alchemy_schema_is_empty(Some("  ")));
        assert!(!sql_alchemy_schema_is_empty(Some("alt")));
        assert!(!sql_alchemy_schema_is_empty(Some(" public ")));
    }

    #[test]
    fn only_fab_external_managers_are_supported() {
        assert!(external_managers_supported(None));
        assert!(external_managers_supported(Some("")));
        assert!(external_managers_supported(Some(" , ")));
        assert!(external_managers_supported(Some(FAB_DB_MANAGER)));
        assert!(external_managers_supported(Some(&format!(
            " {FAB_DB_MANAGER} , "
        ))));
        assert!(!external_managers_supported(Some("no.such.Manager")));
        assert!(!external_managers_supported(Some(&format!(
            "{FAB_DB_MANAGER},no.such.Manager"
        ))));
    }

    #[test]
    fn positive_int_matches_click_types() {
        assert_eq!(positive_int("0", true), Some(0));
        assert_eq!(positive_int("0", false), None);
        assert_eq!(positive_int("12", false), Some(12));
        assert_eq!(positive_int("-1", true), None);
        assert_eq!(positive_int("x", true), None);
    }
}
