//! `airflow dag-processor` at the manager level: the `DagProcessorJob` row, the bundle/file loop,
//! the Python parse child and the per-document persistence.
//!
//! Sources: `dag_processing/manager.py:566-619` (loop order), `:645-651,691-704` (priority
//! requests), `:880-1004` (bundle refresh),
//! `:1054-1108` (staleness and orphaned errors), `:1408-1419,1844-1899` (results to the database),
//! `dag_processing/collection.py:602-719` (`update_dag_parsing_results_in_db`), and
//! `jobs/dag_processor_job_runner.py:47-52` (heartbeat).
//!
//! The child is `scripts/dagproc_child.py` (ADR-036): Rust decides which files and when; Python
//! imports the DAG and serialises it. The command prefix comes from `RUST_DAGPROC_CHILD`; the
//! work directory must be the same path on both sides (`RUST_DAGPROC_WORKDIR`,
//! `RUST_DAGPROC_CHILD_WORK`).
//!
//! One long-lived warm Python parent (`dagproc_child.py --pool`) imports Airflow once; every
//! request is a line-delimited JSON message answered by its own `fork()`, so all children share
//! the parent's modules. Up to `[dag_processor] parsing_processes` requests are in flight and
//! replies carry the request `id`: a slow file only occupies its own place in that window and the
//! manager can write a file while the rest parse.
//! `RUST_DAGPROC_POOL_RECYCLE` sets how many requests per `parsing_processes` the parent serves
//! before it is replaced (default 1000, 0 disables).
//!
//! Discovery and change detection are native: every pass walks the bundle trees in Rust with a
//! cached marker sniff, and only files whose stat (mtime/ctime/size/inode), content hash in the
//! racy mtime window, or `min_file_process_interval` changed are parsed. `RUST_DAGPROC_INCREMENTAL=0`
//! restores the reference fallback path (Python `--discover` plus interval-only rescan) for A/B.
//! `PUT /parseDagFile` notifies `airflow_dagproc_priority`; the loop also polls every second, so a
//! missed connection or NOTIFY still drains the priority table.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use airflow_bundle::{
    BundleSpec, DiscoveredFile, Discovery, DiscoveryOptions, FileStamp, IgnoreSyntax,
};
use md5::{Digest, Md5};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::postgres::PgListener;
use sqlx::{Acquire, PgPool, Postgres, Transaction};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::store;

const PRIORITY_CHANNEL: &str = "airflow_dagproc_priority";
/// Reference loop poll cadence (`manager.py:607-619`: at most 1 s between loops).
const POLL_INTERVAL: f64 = 1.0;
/// Files per slot parsed in one pass, so a large load or a full-world reparse does not keep
/// callbacks, changed files and bundle refresh waiting.
const CHUNK_PER_SLOT: usize = 4;
/// Retry/bundle-list failure logs are throttled while the same error repeats every pass.
const SCAN_ERROR_LOG_INTERVAL: f64 = 60.0;
/// The configured default heuristic does not need the Python discovery child.
const DEFAULT_MIGHT_CONTAIN_DAG_CALLABLES: [&str; 2] = [
    "airflow.utils.file.might_contain_dag_via_default_heuristic",
    "airflow.sdk._shared.module_loading.dag_file.might_contain_dag_via_default_heuristic",
];

fn custom_might_contain_dag(value: Option<&str>) -> bool {
    value.is_some_and(|value| {
        let value = value.trim();
        !value.is_empty() && !DEFAULT_MIGHT_CONTAIN_DAG_CALLABLES.contains(&value)
    })
}

#[derive(Debug, Clone)]
pub struct Config {
    pub child: Vec<String>,
    pub workdir: String,
    pub child_work: String,
    pub child_timeout: f64,
    pub min_file_process_interval: f64,
    pub refresh_interval: f64,
    pub min_serialized_update_interval: Option<f64>,
    pub max_callbacks_per_loop: i64,
    pub dags_are_paused_at_creation: bool,
    pub parsing_processes: usize,
    pub pool_recycle_requests: u64,
    pub max_runs: Option<u32>,
    pub incremental: bool,
    pub dag_discovery_safe_mode: bool,
    pub ignore_syntax: IgnoreSyntax,
    /// `[core] might_contain_dag_callable` is not the default heuristic: candidate discovery
    /// stays in the Python `--discover` child (user code), while Rust keeps stat/hash reparse.
    pub custom_might_contain_dag: bool,
    pub stale_dag_threshold: f64,
    pub parsing_cleanup_interval: f64,
    /// Limits of one bundle child call (ours, not the reference's): a first clone may take
    /// minutes, a refresh is bounded tighter.
    pub bundle_initialize_timeout: f64,
    pub bundle_refresh_timeout: f64,
    /// `[dag_processor] bundle_refresh_check_interval`: how often due bundles are checked.
    pub bundle_refresh_check_interval: f64,
    /// Host-harness adapter (`RUST_DAGPROC_BUNDLE_ROOT_MAP`, JSON `{container: host}`): maps
    /// bundle roots for native discovery while the child stays inside the reference container.
    pub bundle_root_map: Vec<(String, String)>,
    /// `--bundle-name`: parse only these bundles and do not deactivate the others.
    pub bundle_names: Vec<String>,
}

impl Config {
    pub fn from_env() -> Result<Self, Error> {
        let child = std::env::var("RUST_DAGPROC_CHILD")
            .map(|command| command.split_whitespace().map(str::to_string).collect())
            .unwrap_or_else(|_| {
                vec![
                    "python".to_string(),
                    format!("{}/scripts/dagproc_child.py", env!("CARGO_MANIFEST_DIR")),
                ]
            });
        let workdir = std::env::var("RUST_DAGPROC_WORKDIR").unwrap_or_else(|_| {
            std::env::temp_dir()
                .join("airflow-dagproc")
                .to_string_lossy()
                .to_string()
        });
        let child_work =
            std::env::var("RUST_DAGPROC_CHILD_WORK").unwrap_or_else(|_| workdir.clone());
        Ok(Config {
            child,
            workdir,
            child_work,
            child_timeout: config_int("dag_processor", "dag_file_processor_timeout", 50)? as f64,
            min_file_process_interval: config_int("dag_processor", "min_file_process_interval", 30)?
                as f64,
            refresh_interval: config_int("dag_processor", "refresh_interval", 5)? as f64,
            min_serialized_update_interval: Some(config_int(
                "core",
                "min_serialized_dag_update_interval",
                30,
            )? as f64),
            max_callbacks_per_loop: config_int("dag_processor", "max_callbacks_per_loop", 20)?,
            dags_are_paused_at_creation: config_bool("core", "dags_are_paused_at_creation", true)?,
            parsing_processes: config_int("dag_processor", "parsing_processes", 2)?.max(1) as usize,
            pool_recycle_requests: std::env::var("RUST_DAGPROC_POOL_RECYCLE")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(1000),
            max_runs: None,
            incremental: std::env::var("RUST_DAGPROC_INCREMENTAL")
                .map(|value| {
                    !matches!(
                        value.trim().to_ascii_lowercase().as_str(),
                        "0" | "false" | "off" | "no"
                    )
                })
                .unwrap_or(true),
            dag_discovery_safe_mode: config_bool("core", "dag_discovery_safe_mode", true)?,
            ignore_syntax: {
                let raw = airflow_config::get("core", "dag_ignore_file_syntax")
                    .unwrap_or_else(|| "glob".to_string());
                IgnoreSyntax::parse(&raw).map_err(|_| {
                    Error::Config(format!(
                        "[core] dag_ignore_file_syntax value {raw:?} is not valid"
                    ))
                })?
            },
            custom_might_contain_dag: custom_might_contain_dag(
                airflow_config::get("core", "might_contain_dag_callable").as_deref(),
            ),
            stale_dag_threshold: config_int("dag_processor", "stale_dag_threshold", 50)? as f64,
            parsing_cleanup_interval: config_int("scheduler", "parsing_cleanup_interval", 60)?
                as f64,
            bundle_initialize_timeout: std::env::var("RUST_DAGPROC_BUNDLE_INIT_TIMEOUT")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(600.0),
            bundle_refresh_timeout: std::env::var("RUST_DAGPROC_BUNDLE_REFRESH_TIMEOUT")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(120.0),
            bundle_refresh_check_interval: config_int(
                "dag_processor",
                "bundle_refresh_check_interval",
                5,
            )? as f64,
            bundle_names: Vec::new(),
            bundle_root_map: {
                let mut map: Vec<(String, String)> = std::env::var("RUST_DAGPROC_BUNDLE_ROOT_MAP")
                    .ok()
                    .and_then(|text| serde_json::from_str::<HashMap<String, String>>(&text).ok())
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(from, to)| {
                        (
                            from.trim_end_matches('/').to_string(),
                            to.trim_end_matches('/').to_string(),
                        )
                    })
                    .collect();
                map.sort_by_key(|left| std::cmp::Reverse(left.0.len()));
                map
            },
        })
    }

    fn local_root(&self, path: &str) -> PathBuf {
        let normalized = path.trim_end_matches('/');
        for (from, to) in &self.bundle_root_map {
            if normalized == from {
                return PathBuf::from(to);
            }
            if let Some(rest) = normalized.strip_prefix(from.as_str())
                && let Some(rest) = rest.strip_prefix('/')
            {
                return Path::new(to).join(rest);
            }
        }
        PathBuf::from(path)
    }
}

fn number(section: &str, key: &str, default: f64) -> f64 {
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

/// `manifest_round` leaves `<workdir>/<round>/<job id>` behind: remove those of processors on this
/// host that ended. A recent heartbeat keeps the files even when the job was marked failed.
async fn remove_dead_job_dirs(
    pool: &PgPool,
    workdir: &Path,
    hostname: &str,
    stale_after: f64,
) -> Result<(), sqlx::Error> {
    // `DirEntry::file_type` does not follow links.
    let subdirs = |path: &Path| {
        std::fs::read_dir(path)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
    };
    let dirs: Vec<(i32, PathBuf)> = subdirs(workdir)
        .flat_map(|round| subdirs(&round.path()))
        .filter_map(|job| Some((job.file_name().to_str()?.parse().ok()?, job.path())))
        .collect();
    if dirs.is_empty() {
        return Ok(());
    }
    let ids: Vec<i32> = dirs.iter().map(|(id, _)| *id).collect();
    let dead: Vec<i32> = sqlx::query_scalar(
        "select id from job where id = any($1) and job_type = 'DagProcessorJob' and hostname = $2 and state <> 'running' and latest_heartbeat < now() - make_interval(secs => $3)",
    )
    .bind(ids)
    .bind(hostname)
    .bind(stale_after)
    .fetch_all(pool)
    .await?;
    for (_, path) in dirs.iter().filter(|(id, _)| dead.contains(id)) {
        let _ = std::fs::remove_dir_all(path);
    }
    Ok(())
}

fn config_int(section: &str, key: &str, default: i64) -> Result<i64, Error> {
    match airflow_config::get(section, key) {
        Some(value) => {
            let value = value.trim();
            value.parse().map_err(|_| {
                Error::Config(format!(
                    "[{section}] {key} value {value:?} is not a valid integer"
                ))
            })
        }
        None => Ok(default),
    }
}

fn config_bool(section: &str, key: &str, default: bool) -> Result<bool, Error> {
    match airflow_config::get(section, key) {
        Some(value) => airflow_config::parse_bool(&value).ok_or_else(|| {
            Error::Config(format!(
                "[{section}] {key} value {value:?} is not a valid boolean"
            ))
        }),
        None => Ok(default),
    }
}

/// `validate_dag_bundle_arg` (`utils/cli.py:816-822`): every `--bundle-name` must be a configured
/// bundle; 3.4.1 exits with `Bundles not found: <names>`. A missing config falls back to the
/// default bundle list, like the manager; an unparsable present list is a config error.
fn validate_bundle_names(names: &[String]) -> Result<(), Error> {
    if names.is_empty() {
        return Ok(());
    }
    let raw = airflow_config::get("dag_processor", "dag_bundle_config_list").unwrap_or_else(|| {
        r#"[{"name":"dags-folder","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{}}]"#
            .to_string()
    });
    let known = parse_bundle_names(&raw).ok_or_else(|| {
        Error::Config("dag_processor.dag_bundle_config_list is not a valid bundle list".to_string())
    })?;
    let mut unknown: Vec<String> = names
        .iter()
        .filter(|name| !known.iter().any(|known| known == name.as_str()))
        .cloned()
        .collect();
    unknown.sort();
    unknown.dedup();
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(Error::Config(format!(
            "Bundles not found: {}",
            unknown.join(", ")
        )))
    }
}

fn parse_bundle_names(raw: &str) -> Option<Vec<String>> {
    let parsed = serde_json::from_str::<Value>(raw)
        .or_else(|_| serde_json::from_str::<Value>(&raw.replace("{{", "{").replace("}}", "}")));
    let Value::Array(items) = parsed.ok()? else {
        return None;
    };
    Some(
        items
            .iter()
            .filter_map(|item| item.get("name")?.as_str().map(str::to_string))
            .collect(),
    )
}

/// Make `path` a directory this process owns and only it can write. The work directory lives
/// under a shared temp root by default (`/tmp/airflow-dagproc`), so a directory (or symlink)
/// planted by another local user must be refused: the manifests and result files read back from it
/// are trusted child output (temp-file race).
fn ensure_private_dir(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let created = match std::fs::create_dir(path) {
        Ok(()) => true,
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(err) => return Err(err),
    };
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.file_type().is_dir() {
        return Err(std::io::Error::other(format!(
            "{} is not a directory",
            path.display()
        )));
    }
    // Ownership proof without libc: a file created here belongs to this process.
    let probe = path.join(".airflow-dagproc-owner");
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
    {
        Ok(_) => {
            let owner = std::fs::symlink_metadata(&probe)?.uid();
            let _ = std::fs::remove_file(&probe);
            if owner != metadata.uid() {
                return Err(std::io::Error::other(format!(
                    "{} belongs to another user",
                    path.display()
                )));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err),
    }
    if created || metadata.mode() & 0o022 != 0 {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[derive(Debug)]
pub enum Error {
    Child(String),
    Json(String),
    Database(sqlx::Error),
    Bundle(airflow_bundle::BundleError),
    Write(airflow_serialized::WriteError),
    DagWrite(airflow_dagrow::WriteError),
    DagRow(airflow_dagrow::ProjectError),
    /// A configuration value or CLI bundle name the service cannot start with, such as a
    /// broken hostname callable.
    Config(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Child(message) => write!(formatter, "parse child: {message}"),
            Error::Json(message) => write!(formatter, "child output: {message}"),
            Error::Database(err) => write!(formatter, "database error: {err}"),
            Error::Bundle(err) => write!(formatter, "{err}"),
            Error::Write(err) => write!(formatter, "{err}"),
            Error::DagWrite(err) => write!(formatter, "{err}"),
            Error::DagRow(err) => write!(formatter, "projection failed: {err:?}"),
            Error::Config(message) => write!(formatter, "config: {message}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Database(err) => Some(err),
            Error::Bundle(err) => Some(err),
            Error::Write(err) => Some(err),
            Error::DagWrite(err) => Some(err),
            Error::DagRow(err) => Some(err),
            Error::Child(_) | Error::Json(_) | Error::Config(_) => None,
        }
    }
}

impl Error {
    /// A new attempt can fix this error: connection loss, serialization failure, deadlock,
    /// lock/statement timeout, too many connections, server restart or a version lock
    /// (`utils/retries.py:38-53` retries every `DBAPIError`; a constraint violation is one
    /// Dag's error instead, `collection.py:300-310`).
    fn is_retryable(&self) -> bool {
        match self {
            Error::Database(err) => retryable_sqlx(err),
            Error::Write(airflow_serialized::WriteError::Database(err)) => retryable_sqlx(err),
            Error::Write(airflow_serialized::WriteError::VersionLocked) => true,
            Error::DagWrite(err) => dag_write_retryable(err),
            _ => false,
        }
    }
}

/// `airflow_dagrow::WriteError` is classified in one place: every variant an attempt cannot fix
/// is a Dag error, and a database error only retries when it is transient.
fn dag_write_retryable(err: &airflow_dagrow::WriteError) -> bool {
    match err {
        airflow_dagrow::WriteError::Database(err) => retryable_sqlx(err),
        _ => false,
    }
}

fn retryable_sqlx(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Database(database) => match database.code().as_deref() {
            Some(code) if code.starts_with("08") => true, // connection exception
            Some("40001") => true,                        // serialization failure
            Some("40P01") => true,                        // deadlock detected
            Some("55P03") => true,                        // lock not available
            Some("53300") => true,                        // too many connections
            Some("57P01" | "57P02" | "57P03") => true,    // server shutdown or restart
            Some("57014") => database.message().contains("timeout"),
            _ => false,
        },
        sqlx::Error::Io(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => true,
        _ => false,
    }
}

impl From<sqlx::Error> for Error {
    fn from(err: sqlx::Error) -> Self {
        Error::Database(err)
    }
}

impl From<airflow_bundle::BundleError> for Error {
    fn from(err: airflow_bundle::BundleError) -> Self {
        Error::Bundle(err)
    }
}

impl From<airflow_serialized::WriteError> for Error {
    fn from(err: airflow_serialized::WriteError) -> Self {
        Error::Write(err)
    }
}

impl From<airflow_dagrow::WriteError> for Error {
    fn from(err: airflow_dagrow::WriteError) -> Self {
        Error::DagWrite(err)
    }
}

#[derive(Debug, Deserialize)]
struct ParsedWarning {
    dag_id: String,
    warning_type: String,
    message: String,
}

#[derive(Debug, Deserialize)]
struct ParsedFile {
    fileloc: String,
    relative: String,
    bundle_name: String,
    /// Set by the manager before the write, never by the child.
    #[serde(skip)]
    bundle_version: Option<String>,
    #[serde(skip)]
    version_data: Option<Value>,
    #[serde(default)]
    source_code: Option<String>,
    #[serde(default)]
    parsed_definitions: Vec<String>,
    #[serde(default)]
    dags: Vec<ParsedDag>,
    #[serde(default)]
    import_errors: HashMap<String, String>,
    #[serde(default)]
    duration: Option<f64>,
    #[serde(default)]
    warnings: Vec<ParsedWarning>,
}

#[derive(Debug, Deserialize, Clone)]
struct ParsedDag {
    dag_id: String,
    #[serde(default)]
    data: Value,
    #[serde(default)]
    ir: Option<Value>,
    #[serde(default)]
    source_code: Option<String>,
    #[serde(default)]
    language: Option<String>,
}

fn dag_relative(dag: &ParsedDag, result: &ParsedFile) -> String {
    dag.data["dag"]["relative_fileloc"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| result.relative.clone())
}

/// Active (queued/running, non-backfill) runs per Dag, in one grouped statement for the file.
async fn active_run_counts(
    tx: &mut Transaction<'_, Postgres>,
    dags: &[ParsedDag],
) -> Result<HashMap<String, i64>, sqlx::Error> {
    let dag_ids: Vec<&str> = dags.iter().map(|dag| dag.dag_id.as_str()).collect();
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "select dag_id, count(*) from dag_run \
         where dag_id = any($1) and state in ('running', 'queued') and run_type <> 'backfill' \
         group by dag_id",
    )
    .bind(&dag_ids)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows.into_iter().collect())
}

fn owner_links(dag: &ParsedDag) -> Vec<(String, String)> {
    dag.data["dag"]
        .get("owner_links")
        .and_then(Value::as_object)
        .map(|links| {
            links
                .iter()
                .filter_map(|(owner, link)| Some((owner.clone(), link.as_str()?.to_string())))
                .collect()
        })
        .unwrap_or_default()
}

/// `[database] max_db_retries` (`utils/retries.py:35`): total attempts of one write, not retries
/// after the first.
fn max_db_retries() -> u32 {
    number("database", "max_db_retries", 3.0).max(1.0) as u32
}

/// `tenacity.wait_random_exponential(multiplier=0.5, max=5)`: uniform(0, min(cap, 0.5 * 2^(n-1))).
fn retry_wait(attempt: u32, cap: f64) -> Duration {
    let cap = (0.5 * 2f64.powi(attempt.saturating_sub(1) as i32)).min(cap);
    let mut bytes = [0u8; 8];
    let fraction = match getrandom::fill(&mut bytes) {
        Ok(()) => u64::from_le_bytes(bytes) as f64 / u64::MAX as f64,
        Err(_) => 0.5,
    };
    Duration::from_secs_f64(fraction * cap)
}

/// Saved round trips the second pass adds: zero for a healthy file.
#[derive(Debug, Default, Clone, Copy)]
struct WriteCounts {
    savepoints: usize,
    dag_writes: usize,
    captured: usize,
}

/// A failed write and whether the user can already see it: an import error row was written.
#[derive(Debug)]
struct WriteFailure {
    error: Error,
    visible: bool,
}

impl From<Error> for WriteFailure {
    fn from(error: Error) -> Self {
        Self {
            error,
            visible: false,
        }
    }
}

impl From<sqlx::Error> for WriteFailure {
    fn from(err: sqlx::Error) -> Self {
        Error::from(err).into()
    }
}

impl WriteFailure {
    fn recorded(error: Error) -> Self {
        Self {
            error,
            visible: true,
        }
    }
}

struct WriteRetry {
    attempts: u32,
    due: Instant,
}

/// Files whose write hit a retryable error, with the time of their next attempt. The writer never
/// sleeps: the round keeps going and the file is parsed again when it is due.
#[derive(Default)]
struct WriteRetries {
    entries: HashMap<(String, String), WriteRetry>,
}

impl WriteRetries {
    /// `wait_cap` is used after the last allowed attempt, so a database that stays down does not
    /// re-parse every file every couple of seconds.
    fn failed(
        &mut self,
        key: (String, String),
        attempts_allowed: u32,
        wait_cap: f64,
    ) -> (u32, Duration) {
        let entry = self.entries.entry(key).or_insert(WriteRetry {
            attempts: 0,
            due: Instant::now(),
        });
        entry.attempts += 1;
        let cap = if entry.attempts > attempts_allowed {
            wait_cap
        } else {
            5.0
        };
        let wait = retry_wait(entry.attempts, cap);
        entry.due = Instant::now() + wait;
        (entry.attempts, wait)
    }

    fn succeeded(&mut self, key: &(String, String)) {
        self.entries.remove(key);
    }

    fn pending(&self, key: &(String, String)) -> bool {
        self.entries
            .get(key)
            .is_some_and(|entry| entry.due > Instant::now())
    }

    fn retain(&mut self, live: &HashSet<(String, String)>) {
        self.entries.retain(|key, _| live.contains(key));
    }
}

/// `[core] dagbag_import_error_traceback_depth`: the reference keeps the innermost frames of the
/// traceback; the error chain here keeps the innermost causes.
fn traceback_depth() -> usize {
    number("core", "dagbag_import_error_traceback_depth", 2.0).max(1.0) as usize
}

fn error_chain(err: &Error) -> Vec<String> {
    let mut chain: Vec<String> = Vec::new();
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(item) = current {
        let text = password_free(&item.to_string());
        // The outermost Display often repeats its cause ("database error: <cause>").
        if !text.is_empty() && !chain.last().is_some_and(|last| last.contains(&text)) {
            chain.push(text);
        }
        current = item.source();
    }
    let depth = traceback_depth();
    chain.split_off(chain.len().saturating_sub(depth))
}

fn write_error_message(dag_id: &str, err: &Error) -> String {
    format!(
        "Dag {dag_id} could not be written: {}",
        error_chain(err).join(": ")
    )
}

fn file_error_message(err: &Error) -> String {
    format!(
        "Dag file could not be written: {}",
        error_chain(err).join(": ")
    )
}

/// A user-facing error never carries a password or a DSN: credentials inside a URL authority
/// and `password=` values are removed.
pub(crate) fn password_free(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(index) = rest.find("://") {
        let (head, tail) = rest.split_at(index + 3);
        out.push_str(head);
        match tail.find(|c: char| c == '@' || c == '/' || c.is_whitespace()) {
            Some(at) if tail[at..].starts_with('@') => {
                match tail[..at].split_once(':') {
                    Some((user, _)) => {
                        out.push_str(user);
                        out.push('@');
                    }
                    // A bare token in the authority is a credential, not a user name.
                    None => out.push_str("<redacted>@"),
                }
                rest = &tail[at + 1..];
            }
            _ => rest = tail,
        }
    }
    out.push_str(rest);
    let mut scrubbed = String::with_capacity(out.len());
    let mut rest = out.as_str();
    while let Some(index) = rest.find("password=") {
        let (head, tail) = rest.split_at(index + "password=".len());
        scrubbed.push_str(head);
        scrubbed.push_str("<redacted>");
        let end = tail
            .find(|c: char| c == '&' || c.is_whitespace() || matches!(c, ')' | '"' | '\''))
            .unwrap_or(tail.len());
        rest = &tail[end..];
    }
    scrubbed.push_str(rest);
    scrubbed
}

/// One parse unit returned by a Python bundle listing (`list_bundle_definitions`).
#[derive(Debug, Deserialize, Clone)]
struct ListedUnit {
    #[serde(rename = "file")]
    relative: String,
    #[serde(default)]
    definitions: Vec<String>,
}

#[derive(Debug)]
struct PythonListing {
    units: Vec<ListedUnit>,
    fetched_at: Instant,
}

fn reply_error(reply: &Value) -> &str {
    reply
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or("unknown error")
}

pub(crate) struct Worker {
    child: tokio::process::Child,
    stdin: tokio::process::ChildStdin,
    /// Reply lines, read as they arrive so the child never blocks on a full pipe.
    replies: tokio::sync::mpsc::UnboundedReceiver<std::io::Result<String>>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
    served: u64,
    /// The child leads its own process group, so a killed call also kills the git it started.
    process_group: bool,
}

impl Worker {
    pub(crate) async fn send(&mut self, request: &Value) -> Result<(), String> {
        let mut line = serde_json::to_vec(request).map_err(|err| err.to_string())?;
        line.push(b'\n');
        self.stdin
            .write_all(&line)
            .await
            .map_err(|err| format!("write failed: {err}"))?;
        self.stdin
            .flush()
            .await
            .map_err(|err| format!("flush failed: {err}"))
    }

    /// One reply line as the child sent it, `ok: false` included: `Err` means the child itself
    /// could not answer.
    pub(crate) async fn receive_reply(&mut self) -> Result<Value, String> {
        match self.replies.recv().await {
            None => Err(format!("worker exited{}", self.stderr_suffix())),
            Some(Ok(line)) => serde_json::from_str(line.trim())
                .map_err(|err| format!("invalid worker reply ({err}): {}", line.trim())),
            Some(Err(err)) => Err(format!("read failed: {err}{}", self.stderr_suffix())),
        }
    }

    fn stderr_suffix(&self) -> String {
        stderr_suffix_of(&self.stderr_tail)
    }
}

fn stderr_suffix_of(tail: &Arc<Mutex<VecDeque<String>>>) -> String {
    let lines = tail
        .lock()
        .map(|tail| tail.iter().cloned().collect::<Vec<_>>().join(" | "))
        .unwrap_or_default();
    if lines.is_empty() {
        String::new()
    } else {
        format!(": {lines}")
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if self.process_group {
            // The direct child may already be gone while a git subprocess it started lives on:
            // signal the whole group, not only the leader.
            if let Some(pid) = self.child.id() {
                let _ = nix::sys::signal::killpg(
                    nix::unistd::Pid::from_raw(pid as i32),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
        } else {
            let _ = self.child.start_kill();
        }
    }
}

pub(crate) async fn spawn_worker(
    child: &[String],
    ready_timeout: Duration,
) -> Result<Worker, Error> {
    spawn_worker_in(child, ready_timeout, false).await
}

/// A child that leads its own process group; killing it kills everything it started.
pub(crate) async fn spawn_worker_grouped(
    child: &[String],
    ready_timeout: Duration,
) -> Result<Worker, Error> {
    spawn_worker_in(child, ready_timeout, true).await
}

async fn spawn_worker_in(
    child: &[String],
    ready_timeout: Duration,
    process_group: bool,
) -> Result<Worker, Error> {
    let (program, rest) = child
        .split_first()
        .ok_or_else(|| Error::Child("empty RUST_DAGPROC_CHILD".into()))?;
    let mut command = tokio::process::Command::new(program);
    command
        .args(rest)
        .arg("--pool")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if process_group {
        command.process_group(0);
    }
    let mut process = command
        .spawn()
        .map_err(|err| Error::Child(format!("{program}: {err}")))?;
    let stdin = process
        .stdin
        .take()
        .ok_or_else(|| Error::Child(format!("{program}: no stdin pipe")))?;
    let stdout = process
        .stdout
        .take()
        .ok_or_else(|| Error::Child(format!("{program}: no stdout pipe")))?;
    let stderr = process
        .stderr
        .take()
        .ok_or_else(|| Error::Child(format!("{program}: no stderr pipe")))?;
    let stderr_tail = Arc::new(Mutex::new(VecDeque::new()));
    let tail = Arc::clone(&stderr_tail);
    tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if let Ok(mut tail) = tail.lock() {
                if tail.len() == 8 {
                    tail.pop_front();
                }
                tail.push_back(line);
            }
        }
    });
    let mut stdout = BufReader::new(stdout);
    // The pool child announces itself after importing Airflow. A worker that ends before that
    // could not start at all (broken environment, no memory), which is not a file failure and
    // must not be reported as one for every healthy file.
    let mut line = String::new();
    match tokio::time::timeout(ready_timeout, stdout.read_line(&mut line)).await {
        Ok(Ok(0)) => {
            let status = tokio::time::timeout(Duration::from_secs(5), process.wait())
                .await
                .ok()
                .and_then(|status| status.ok())
                .and_then(|status| status.code());
            tokio::time::sleep(Duration::from_millis(100)).await;
            let suffix = stderr_suffix_of(&stderr_tail);
            let status = status
                .map(|code| format!(" with status {code}"))
                .unwrap_or_default();
            Err(Error::Child(format!(
                "{program}: worker exited before it was ready{status}{suffix}"
            )))
        }
        Ok(Ok(_)) => {
            let ready = serde_json::from_str::<Value>(line.trim())
                .ok()
                .and_then(|reply| reply.get("ready").and_then(Value::as_bool))
                .unwrap_or(false);
            if !ready {
                return Err(Error::Child(format!(
                    "{program}: worker did not announce itself: {}",
                    line.trim()
                )));
            }
            let (sender, replies) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(async move {
                let mut lines = stdout.lines();
                while let Some(line) = lines.next_line().await.transpose() {
                    let failed = line.is_err();
                    if sender.send(line).is_err() || failed {
                        break;
                    }
                }
            });
            Ok(Worker {
                child: process,
                stdin,
                replies,
                stderr_tail,
                served: 0,
                process_group,
            })
        }
        Ok(Err(err)) => Err(Error::Child(format!("{program}: {err}"))),
        Err(_) => Err(Error::Child(format!(
            "{program}: worker did not start within {:.0}s",
            ready_timeout.as_secs_f64()
        ))),
    }
}

struct WarmPool {
    /// Requests in flight at once: `[dag_processor] parsing_processes`.
    size: usize,
    child: Vec<String>,
    timeout: std::time::Duration,
    timeout_secs: f64,
    recycle_requests: u64,
    round: u64,
    worker: Option<Worker>,
}

impl WarmPool {
    fn new(config: &Config) -> Self {
        WarmPool {
            size: config.parsing_processes.max(1),
            child: config.child.clone(),
            timeout: std::time::Duration::from_secs_f64(config.child_timeout.max(1.0)),
            timeout_secs: config.child_timeout,
            recycle_requests: config.pool_recycle_requests,
            round: 0,
            worker: None,
        }
    }

    fn size(&self) -> usize {
        self.size
    }

    fn next_round(&mut self) -> u64 {
        self.round += 1;
        self.round
    }

    /// The warm worker, started if there is none.
    async fn ensure(&mut self) -> Result<&mut Worker, Error> {
        let worker = match self.worker.take() {
            Some(worker) => worker,
            None => {
                let ready_timeout = self.timeout.max(Duration::from_secs(60));
                let worker = spawn_worker(&self.child, ready_timeout).await?;
                println!("airflow-dagproc: warm worker started");
                worker
            }
        };
        Ok(self.worker.insert(worker))
    }

    async fn reset(&mut self) {
        if let Some(worker) = self.worker.take() {
            kill_worker(worker).await;
        }
    }

    async fn after_requests(&mut self, served: u64) {
        let Some(worker) = self.worker.as_mut() else {
            return;
        };
        worker.served += served;
        // The limit is per request in flight: one parent does the work of `size` of them.
        if self.recycle_requests > 0
            && worker.served >= self.recycle_requests * self.size as u64
            && let Some(worker) = self.worker.take()
        {
            stop_worker(worker).await;
        }
    }

    async fn receive_until(
        &mut self,
        label: &str,
        started: std::time::Instant,
        timeout: std::time::Duration,
    ) -> Result<Value, Error> {
        let remaining = timeout.saturating_sub(started.elapsed());
        let timeout_error = || {
            Error::Child(format!(
                "{label} killed after {:.0}s",
                timeout.as_secs_f64()
            ))
        };
        if remaining.is_zero() {
            return Err(timeout_error());
        }
        let worker = self
            .worker
            .as_mut()
            .ok_or_else(|| Error::Child(format!("{label}: warm worker missing")))?;
        match tokio::time::timeout(remaining, worker.receive_reply()).await {
            Err(_) => Err(timeout_error()),
            Ok(Err(message)) => Err(Error::Child(format!("{label}: {message}"))),
            Ok(Ok(reply)) => Ok(reply),
        }
    }

    async fn call(&mut self, label: &str, mut request: Value) -> Result<Value, Error> {
        if let Some(fields) = request.as_object_mut() {
            fields
                .entry("timeout")
                .or_insert_with(|| json!(self.timeout_secs));
        }
        let worker = self.ensure().await?;
        let started = std::time::Instant::now();
        if let Err(message) = worker.send(&request).await {
            self.reset().await;
            return Err(Error::Child(format!("{label}: {message}")));
        }
        match self
            .receive_until(label, started, self.timeout)
            .await
            .and_then(|reply| match reply.get("ok").and_then(Value::as_bool) {
                Some(false) => Err(Error::Child(format!("{label}: {}", reply_error(&reply)))),
                _ => Ok(reply),
            }) {
            Ok(reply) => {
                self.after_requests(1).await;
                Ok(reply)
            }
            Err(err) => {
                self.reset().await;
                Err(err)
            }
        }
    }

    async fn shutdown(&mut self) {
        if let Some(worker) = self.worker.take() {
            stop_worker(worker).await;
        }
    }

    /// Lend the warm worker to a round that keeps `size` files of one shared queue in flight,
    /// so a slow file never idles the others and a reply is written as soon as it is parsed.
    async fn start_round(
        &mut self,
        label: &str,
        jobs: Vec<(usize, Value)>,
        guard: Duration,
    ) -> Result<ParseRound, Error> {
        self.ensure().await?;
        let mut round = ParseRound {
            child: self.child.clone(),
            label: label.to_string(),
            guard,
            size: self.size,
            worker: self.worker.take(),
            pending: jobs.into(),
            inflight: HashMap::new(),
            retried: HashSet::new(),
            fatal: None,
            sent: 0,
        };
        round.dispatch().await;
        Ok(round)
    }
}

/// One parse round in flight: it owns the warm worker, and the manager reads replies, writes
/// them, and keeps the shared queue fed.
struct ParseRound {
    child: Vec<String>,
    label: String,
    guard: Duration,
    size: usize,
    worker: Option<Worker>,
    pending: VecDeque<(usize, Value)>,
    /// Sent and not yet answered, by manifest index (the request `id`).
    inflight: HashMap<usize, (Value, Instant)>,
    /// Files already retried once after a worker failure.
    retried: HashSet<usize>,
    /// A worker could not be started: stop handing out files and report the error.
    fatal: Option<Error>,
    sent: u64,
}

fn job_file(request: &Value) -> String {
    request
        .get("file")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

impl ParseRound {
    /// Send queued files until the window is full.
    async fn dispatch(&mut self) {
        while self.fatal.is_none() && self.inflight.len() < self.size {
            let Some(worker) = self.worker.as_mut() else {
                return;
            };
            let Some((index, _)) = self.pending.front() else {
                return;
            };
            // A file that was in flight when the worker failed runs alone, so a second failure
            // is its own and no other file is blamed for it.
            if !self.inflight.is_empty()
                && (self.retried.contains(index)
                    || self.inflight.keys().any(|i| self.retried.contains(i)))
            {
                return;
            }
            let Some((index, mut request)) = self.pending.pop_front() else {
                return;
            };
            request["id"] = json!(index);
            // A failed write means the worker is gone: `next` sees it and retries the file.
            let _ = worker.send(&request).await;
            self.sent += 1;
            self.inflight.insert(index, (request, Instant::now()));
        }
    }

    /// Queue a file at the front (a priority request must not wait for the batch).
    fn push_front(&mut self, job: (usize, Value)) {
        self.pending.push_front(job);
    }

    /// Whether the file is being parsed right now.
    #[cfg(test)]
    fn in_flight(&self, file: &str) -> bool {
        self.inflight
            .values()
            .any(|(request, _)| job_file(request) == file)
    }

    /// Move a queued file to the front; false when it is not queued.
    fn promote(&mut self, file: &str) -> bool {
        let Some(position) = self
            .pending
            .iter()
            .position(|(_, request)| job_file(request) == file)
        else {
            return false;
        };
        if let Some(job) = self.pending.remove(position) {
            self.pending.push_front(job);
        }
        true
    }

    /// The next parsed file: its manifest index and the worker reply. Its place is left free for
    /// the caller, which may put a priority file in front before dispatching the next one.
    async fn next(&mut self) -> Option<(usize, Result<Value, String>)> {
        loop {
            let oldest = self.inflight.values().map(|(_, sent)| *sent).min()?;
            let worker = self.worker.as_mut()?;
            let remaining = self.guard.saturating_sub(oldest.elapsed());
            let reply = match tokio::time::timeout(remaining, worker.receive_reply()).await {
                Ok(reply) => reply,
                Err(_) => Err(format!(
                    "{} killed after {:.0}s",
                    self.label,
                    self.guard.as_secs_f64()
                )),
            };
            let failure = match reply {
                Ok(value) => {
                    let index = value
                        .get("id")
                        .and_then(Value::as_u64)
                        .map(|id| id as usize);
                    match index.and_then(|index| Some((index, self.inflight.remove(&index)?))) {
                        Some((index, (request, _))) => {
                            if value.get("ok").and_then(Value::as_bool) != Some(false) {
                                return Some((index, Ok(value)));
                            }
                            // This request failed, the worker did not.
                            if self.retried.insert(index) {
                                self.pending.push_front((index, request));
                                self.dispatch().await;
                                continue;
                            }
                            return Some((index, Err(reply_error(&value).to_string())));
                        }
                        None => format!("worker reply for no request: {value}"),
                    }
                }
                Err(message) => message,
            };
            // The failure of our worker is not the failure of the user's files: each one that
            // was in flight is retried once on a fresh worker.
            println!("airflow-dagproc: warm worker failed: {failure}");
            self.restart().await;
            let mut lost = None;
            let indexes: Vec<usize> = self.inflight.keys().copied().collect();
            for index in indexes {
                if self.retried.contains(&index) && lost.is_none() {
                    self.inflight.remove(&index);
                    lost = Some(index);
                } else if let Some((request, _)) = self.inflight.remove(&index) {
                    self.retried.insert(index);
                    self.pending.push_front((index, request));
                }
            }
            self.dispatch().await;
            if let Some(index) = lost {
                return Some((index, Err(failure)));
            }
        }
    }

    /// Replace a worker that failed.
    async fn restart(&mut self) {
        if let Some(worker) = self.worker.take() {
            kill_worker(worker).await;
        }
        let ready_timeout = self.guard.max(Duration::from_secs(60));
        match spawn_worker(&self.child, ready_timeout).await {
            Ok(worker) => self.worker = Some(worker),
            Err(err) => {
                println!("airflow-dagproc: cannot start a new warm worker: {err}");
                self.fatal = Some(err);
            }
        }
    }

    /// Give the worker back to the pool and return the files it did not take plus a fatal
    /// worker-start error, if any.
    async fn finish(self, pool: &mut WarmPool) -> (Vec<(usize, Value)>, Option<Error>) {
        pool.worker = self.worker;
        pool.after_requests(self.sent).await;
        (self.pending.into_iter().collect(), self.fatal)
    }
}

/// One file request for the warm pool.
fn parse_job(
    entries: &[(String, String, String)],
    index: usize,
    mode: &str,
    serializer: &str,
    timeout: f64,
) -> (usize, Value) {
    let (bundle_name, bundle_path, relative) = &entries[index];
    (
        index,
        json!({
            "mode": mode,
            "file": format!("{bundle_path}/{relative}"),
            "bundle_path": bundle_path,
            "bundle_name": bundle_name,
            "serializer": serializer,
            "timeout": timeout,
            // The child's own watchdog must sit past the per-file timeout so a file that
            // times out is reported, not a worker killed at the same instant.
            "guard": timeout + 30.0,
        }),
    )
}

/// One parse reply: the child's per-file payload. A failed child reports `error`, which is the
/// real cause (traceback, exit status) the user must see instead of a JSON shape error.
fn child_file(reply: Value) -> Result<ParsedFile, Error> {
    let result = reply.get("result").cloned().unwrap_or(Value::Null);
    if let Some(error) = result.get("error").and_then(Value::as_str) {
        return Err(Error::Child(error.to_string()));
    }
    serde_json::from_value(result).map_err(|err| Error::Json(err.to_string()))
}

/// The Rust serializer owns the 3.4.1 document schema. Returns the Dags that need the Python
/// serializer and why, so only those files wait for the fallback round.
fn rust_serialize_dags(result: &mut ParsedFile) -> (Vec<String>, String) {
    let mut failed = Vec::new();
    let mut reasons = Vec::new();
    for dag in &mut result.dags {
        let Some(ir) = dag.ir.take() else {
            continue;
        };
        match airflow_serialized::serialize_dag(&ir) {
            Ok(data) => dag.data = data,
            Err(err) => {
                failed.push(dag.dag_id.clone());
                reasons.push(err.to_string());
            }
        }
    }
    (failed, reasons.join("; "))
}

/// Merge one Python-serializer result back into its file. A Dag it cannot produce keeps an
/// import error instead of only disappearing.
fn apply_fallback(
    result: &mut ParsedFile,
    fallback: &ParsedFile,
    failed_ids: &[String],
    reason: &str,
) {
    for (name, trace) in &fallback.import_errors {
        result
            .import_errors
            .entry(name.clone())
            .or_insert_with(|| trace.clone());
    }
    for dag_id in failed_ids {
        if let Some(fallback_dag) = fallback
            .dags
            .iter()
            .find(|dag| &dag.dag_id == dag_id && !dag.data.is_null())
        {
            if let Some(dag) = result.dags.iter_mut().find(|dag| &dag.dag_id == dag_id) {
                dag.data = fallback_dag.data.clone();
            }
        } else {
            drop_failed_dag(result, dag_id, reason);
        }
    }
}

fn drop_failed_dag(result: &mut ParsedFile, dag_id: &str, reason: &str) {
    let relative = result.relative.clone();
    result.dags.retain(|dag| dag.dag_id != dag_id);
    result.import_errors.entry(relative).or_insert_with(|| {
        format!("Dag {dag_id} could not be serialized by the Python fallback: {reason}")
    });
}

/// A file whose worker failed: keep an import error so it stays visible instead of vanishing.
fn failed_file(
    bundle_name: &str,
    bundle_path: &str,
    relative: &str,
    message: String,
) -> ParsedFile {
    ParsedFile {
        fileloc: format!("{bundle_path}/{relative}"),
        relative: relative.to_string(),
        bundle_name: bundle_name.to_string(),
        bundle_version: None,
        version_data: None,
        source_code: None,
        parsed_definitions: Vec::new(),
        dags: Vec::new(),
        import_errors: HashMap::from([(
            relative.to_string(),
            format!("DagBag import failed: {message}"),
        )]),
        duration: None,
        warnings: Vec::new(),
    }
}

pub(crate) async fn kill_worker(mut worker: Worker) {
    if worker.process_group
        && let Some(pid) = worker.child.id()
    {
        let _ = nix::sys::signal::killpg(
            nix::unistd::Pid::from_raw(pid as i32),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
    let _ = worker.child.start_kill();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), worker.child.wait()).await;
    // The leader is reaped: never signal its old group id again from Drop.
    worker.process_group = false;
}

async fn stop_worker(mut worker: Worker) {
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        worker.stdin.write_all(b"{\"mode\":\"shutdown\"}\n").await?;
        worker.stdin.flush().await
    })
    .await;
    match tokio::time::timeout(std::time::Duration::from_secs(3), worker.child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            let _ = worker.child.start_kill();
            let _ = worker.child.wait().await;
        }
    }
}

struct ShardPlan {
    offset: usize,
    host_out: PathBuf,
    guard: std::time::Duration,
    request: Value,
}

#[derive(Debug, Clone, Copy)]
struct FileSnapshot {
    stamp: FileStamp,
    hash: Option<[u8; 16]>,
}

#[derive(Debug)]
struct ParsedState {
    snapshot: Option<FileSnapshot>,
    parsed_at: Instant,
    finished_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug)]
struct ScanFailure {
    message: String,
    last_logged: Instant,
}

struct PassOutcome {
    actions: usize,
    periodic_pending: bool,
}

fn md5_bytes(bytes: &[u8]) -> [u8; 16] {
    Md5::digest(bytes).into()
}

fn stat_listed(local_root: &Path, units: &[ListedUnit]) -> Result<Vec<DiscoveredFile>, String> {
    let mut files = Vec::with_capacity(units.len());
    for unit in units {
        let path = local_root.join(&unit.relative);
        let metadata = match std::fs::metadata(&path) {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(format!("{}: {err}", path.display())),
        };
        if !metadata.is_file() {
            continue;
        }
        files.push(DiscoveredFile {
            path,
            relative: unit.relative.clone(),
            stamp: FileStamp::from_metadata(&metadata),
            definitions: unit.definitions.clone(),
        });
    }
    files.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(files)
}

/// Locations a bundle must keep live: the parse unit itself plus definitions inside it (ZIP
/// members).
fn observed_names(files: &[DiscoveredFile]) -> Vec<String> {
    let mut names = Vec::new();
    let mut seen = HashSet::new();
    for file in files {
        for name in std::iter::once(&file.relative).chain(file.definitions.iter()) {
            if seen.insert(name.clone()) {
                names.push(name.clone());
            }
        }
    }
    names
}

/// Reference `find_enclosing_file`: a priority/callback relative member path resolves to the file
/// that actually holds it (an archive for a member path, or itself).
fn parse_unit_for(local_root: &Path, relative: &str) -> String {
    let path = Path::new(relative);
    let mut current = path.to_path_buf();
    loop {
        if current.as_os_str().is_empty() {
            return relative.to_string();
        }
        if local_root.join(&current).is_file() {
            return current.to_string_lossy().to_string();
        }
        if !current.pop() {
            return relative.to_string();
        }
    }
}

/// Snapshot the file before parsing. Read errors affect only this file: its hash is left absent
/// and the child still parses it (recording the import error), instead of aborting the pass.
fn snapshot_file(path: &Path) -> Option<FileSnapshot> {
    let metadata = std::fs::metadata(path).ok()?;
    if !metadata.is_file() {
        return None;
    }
    let stamp = FileStamp::from_metadata(&metadata);
    let hash = std::fs::read(path).ok().map(|bytes| md5_bytes(&bytes));
    Some(FileSnapshot { stamp, hash })
}

fn current_hash(path: &Path) -> Option<[u8; 16]> {
    std::fs::read(path).ok().map(|bytes| md5_bytes(&bytes))
}

/// Whether a listed file needs a parse: never seen, stat moved, or content changed inside the
/// coarse-mtime window. Unchanged files of a new bundle version keep their parsed state.
fn file_changed(
    parsed: Option<&ParsedState>,
    file: &DiscoveredFile,
    now: SystemTime,
    local_root: &Path,
) -> bool {
    let Some(state) = parsed else {
        return true;
    };
    let Some(snapshot) = &state.snapshot else {
        return true;
    };
    if snapshot.stamp != file.stamp {
        return true;
    }
    if snapshot.hash.is_some() && file.stamp.is_ambiguous(now) {
        let path = local_root.join(&file.relative);
        return match (snapshot.hash, current_hash(&path)) {
            (Some(recorded), Some(current)) => recorded != current,
            _ => false,
        };
    }
    false
}

pub struct DagProcessor {
    pool: &'static PgPool,
    job_id: i32,
    config: Config,
    parsed: HashMap<(String, String), ParsedState>,
    heartbeat_task: Option<tokio::task::JoinHandle<()>>,
    workers: WarmPool,
    inventories: HashMap<String, Discovery>,
    inventory_roots: HashMap<String, String>,
    python_listings: HashMap<String, PythonListing>,
    listing_failures: HashMap<String, (String, Instant)>,
    live_files: HashMap<String, Vec<String>>,
    /// Bundle walks kept while a load is parsed in slices: when taken and what was listed.
    walks: HashMap<String, (Instant, Vec<DiscoveredFile>)>,
    scan_errors: HashMap<String, ScanFailure>,
    specs_failure: Option<ScanFailure>,
    specs: Option<Vec<BundleSpec>>,
    specs_checked: Option<Instant>,
    last_cleanup: Option<Instant>,
    listener: Option<PgListener>,
    write_retries: WriteRetries,
    /// Non-local bundle refresh state; a local-only config never starts its child.
    bundles: crate::bundles::BundleRefreshes,
}

impl DagProcessor {
    pub async fn start(config: Config) -> Result<Self, Error> {
        // A wrong `[core]` integer or an unknown `--bundle-name` stops the service before any job
        // row is written, like the 3.4.1 CLI and `conf.getint`.
        airflow_dagrow::validate_config().map_err(|err| Error::Config(err.to_string()))?;
        validate_bundle_names(&config.bundle_names)?;
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| Error::Database(sqlx::Error::PoolClosed))?;
        let stale_after = config_int("dag_processor", "health_check_threshold", 30)? as f64;
        sqlx::query(
            "update job set state = 'failed', end_date = now() where job_type = 'DagProcessorJob' and state = 'running' and latest_heartbeat < now() - make_interval(secs => $1)",
        )
        .bind(stale_after)
        .execute(pool)
        .await?;
        sqlx::query(
            "select setval('job_id_seq', greatest((select coalesce(max(id), 1) from job), (select last_value from job_id_seq)), true)",
        )
        .execute(pool)
        .await?;
        let hostname = airflow_config::hostname::get_hostname().map_err(Error::Config)?;
        let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());
        let job_id: i32 = sqlx::query_scalar(
            r#"
            insert into job (state, job_type, start_date, latest_heartbeat, executor_class, hostname, unixname)
            values ('running', 'DagProcessorJob', now(), now(), null, $1, $2)
            returning id
            "#,
        )
        .bind(&hostname)
        .bind(unixname)
        .fetch_one(pool)
        .await?;
        println!("airflow-dagproc: job {job_id} started");
        // Not ours (or not yet usable): the first pass reports it.
        if ensure_private_dir(Path::new(&config.workdir)).is_ok() {
            remove_dead_job_dirs(pool, Path::new(&config.workdir), &hostname, stale_after).await?;
        }
        // `Job` heartbeats on its own thread every 5 s (`jobs/job.py:411`): a long parse batch must
        // not look dead to `airflow jobs check` (30 s threshold).
        let heartbeat = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                ticker.tick().await;
                let _ = sqlx::query("update job set latest_heartbeat = now() where id = $1")
                    .bind(job_id)
                    .execute(pool)
                    .await;
            }
        });
        let workers = WarmPool::new(&config);
        let listener = if config.incremental {
            match PgListener::connect(&airflow_db::database_url()).await {
                Ok(mut listener) => match listener.listen(PRIORITY_CHANNEL).await {
                    Ok(()) => Some(listener),
                    Err(err) => {
                        println!("airflow-dagproc: priority listener unavailable: {err}");
                        None
                    }
                },
                Err(err) => {
                    println!("airflow-dagproc: priority listener unavailable: {err}");
                    None
                }
            }
        } else {
            None
        };
        let mut bundles = crate::bundles::BundleRefreshes::new(
            config.child.clone(),
            Duration::from_secs_f64(config.bundle_initialize_timeout.max(1.0)),
            Duration::from_secs_f64(config.bundle_refresh_timeout.max(1.0)),
            config.refresh_interval.max(0.1),
            config.bundle_refresh_check_interval.max(0.0),
        );
        let cleanup = config_int("dag_processor", "stale_bundle_cleanup_interval", 1800)?;
        bundles.cleanup_interval = u64::try_from(cleanup)
            .ok()
            .filter(|seconds| *seconds > 0)
            .map(Duration::from_secs);
        Ok(DagProcessor {
            pool,
            job_id,
            config,
            parsed: HashMap::new(),
            heartbeat_task: Some(heartbeat),
            workers,
            inventories: HashMap::new(),
            inventory_roots: HashMap::new(),
            python_listings: HashMap::new(),
            listing_failures: HashMap::new(),
            live_files: HashMap::new(),
            walks: HashMap::new(),
            scan_errors: HashMap::new(),
            specs_failure: None,
            specs: None,
            specs_checked: None,
            last_cleanup: None,
            listener,
            write_retries: WriteRetries::default(),
            bundles,
        })
    }

    pub async fn heartbeat(&self) -> Result<(), Error> {
        sqlx::query("update job set latest_heartbeat = now() where id = $1")
            .bind(self.job_id)
            .execute(self.pool)
            .await?;
        Ok(())
    }

    pub async fn complete(&mut self) -> Result<(), Error> {
        self.workers.shutdown().await;
        self.bundles.shutdown();
        self.listener = None;
        if let Some(task) = &self.heartbeat_task {
            task.abort();
        }
        sqlx::query("update job set state = 'success', end_date = now() where id = $1")
            .bind(self.job_id)
            .execute(self.pool)
            .await?;
        Ok(())
    }

    /// One pass: bundles, discovery, due files, parse, persistence, next slots, staleness.
    pub async fn run_once(&mut self) -> Result<usize, Error> {
        Ok(self.pass().await?.actions)
    }

    async fn pass(&mut self) -> Result<PassOutcome, Error> {
        // `Job.heartbeat` logs a database error and lets the loop go on (`jobs/job.py`).
        if let Err(err) = self.heartbeat().await {
            if !err.is_retryable() {
                return Err(err);
            }
            println!("airflow-dagproc: heartbeat failed: {err}");
        }
        ensure_private_dir(Path::new(&self.config.workdir))
            .map_err(|err| Error::Child(format!("{}: {err}", self.config.workdir)))?;

        let (specs, specs_refreshed) = self.current_specs().await?;
        if !self.config.incremental || specs_refreshed {
            // `sync_bundles_to_db(deactivate_missing=not bundle_names_to_parse)`
            // (`manager.py:334`).
            airflow_bundle::sync(self.pool, &specs, self.config.bundle_names.is_empty()).await?;
        }
        let mut actions = 0;

        // Refresh of non-local bundles runs beside this pass: collect finished calls first (a
        // new version drops the cached walk and parsed state), then queue what is due. The
        // child is never awaited here, so a hanging git server costs nothing to the parse loop.
        for name in self.bundles.collect() {
            self.invalidate_bundle(&name);
            // `update_bundle_state`: a bundle without a version leaves the column alone.
            if let (Some(version), _) = self.bundles.version(&name) {
                sqlx::query("update dag_bundle set version = $2 where name = $1")
                    .bind(&name)
                    .bind(version)
                    .execute(self.pool)
                    .await?;
            }
        }
        self.bundles.tick(&specs);

        // Priority reparse requests (`PUT /parseDagFile`) run before the scan, and their files are
        // not parsed again by it because the pass below records them in `parsed`. A bundle whose
        // working copy is not fetched yet keeps its request for the next pass.
        let bundle_names: Vec<String> = specs
            .iter()
            .filter(|spec| {
                self.bundles.path_for(spec).is_some() && !self.bundles.in_flight(&spec.name)
            })
            .map(|spec| spec.name.clone())
            .collect();
        let mut priority_due: Vec<(String, String, String)> = Vec::new();
        for (bundle_name, relative) in store::claim_priority_files(self.pool, &bundle_names).await?
        {
            if let Some(spec) = specs.iter().find(|spec| spec.name == bundle_name)
                && let Some(bundle_path) = self.bundles.path_for(spec)
            {
                let local_root = self.config.local_root(&bundle_path);
                priority_due.push((
                    bundle_name,
                    bundle_path,
                    parse_unit_for(&local_root, &relative),
                ));
            }
        }
        if !priority_due.is_empty() {
            println!(
                "airflow-dagproc: parsing {} priority file(s)",
                priority_due.len()
            );
            let parsed = self.parse_batch(&priority_due, "priority").await?;
            actions += parsed.len();
        }

        // A claimed request is parsed once even with `min_file_process_interval = 0`
        // (`_add_files_to_queue(..., "frontprio")` moves the file to the front, it does not add it
        // twice).
        let priority_keys: HashSet<(String, String)> = priority_due
            .iter()
            .map(|(bundle_name, _, relative)| (bundle_name.clone(), relative.clone()))
            .collect();
        // `fetch_callbacks` (`manager.py:708-761`): the requests the scheduler/worker left in the
        // `callback` table run before the file scan, grouped by the file the reference queues.
        // `@retry_db_transaction` on `_fetch_callbacks_from_db`.
        let mut attempt = 1;
        let callbacks = loop {
            let limit = self.config.max_callbacks_per_loop;
            match store::claim_callbacks(self.pool, &bundle_names, limit).await {
                Ok(rows) => break rows,
                Err(err) if attempt < max_db_retries() && retryable_sqlx(&err) => {
                    println!("airflow-dagproc: callback fetch failed, retrying: {err}");
                    tokio::time::sleep(retry_wait(attempt, 5.0)).await;
                    attempt += 1;
                }
                Err(err) => return Err(err.into()),
            }
        };
        if !callbacks.is_empty() {
            // One group per file and pinned version: each runs from its own checkout.
            let mut groups: HashMap<(String, String, String), (Value, Vec<Value>)> = HashMap::new();
            for row in callbacks {
                let Ok(data) = serde_json::from_str::<Value>(&row.req_data) else {
                    println!("airflow-dagproc: dropping an unreadable callback request");
                    continue;
                };
                let filepath = data
                    .get("filepath")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let version = data["bundle_version"].as_str().unwrap_or_default();
                groups
                    .entry((row.bundle_name, filepath, version.to_string()))
                    .or_insert_with(|| (data["version_data"].clone(), Vec::new()))
                    .1
                    .push(json!({"req_class": row.req_class, "req_data": row.req_data}));
            }
            let mut manifest = Vec::new();
            for ((bundle_name, filepath, version), (version_data, requests)) in groups {
                let Some(spec) = specs.iter().find(|spec| spec.name == bundle_name) else {
                    continue;
                };
                let Some(bundle_path) = self.bundles.path_for(spec) else {
                    println!(
                        "airflow-dagproc: bundle {bundle_name} has no working copy yet; callback left for the next pass"
                    );
                    continue;
                };
                manifest.push(json!({
                    "file": format!("{bundle_path}/{filepath}"),
                    "bundle_path": bundle_path,
                    "bundle_name": bundle_name,
                    "bundle_version": (!version.is_empty()).then_some(version),
                    "version_data": version_data,
                    "filepath": filepath,
                    "requests": requests,
                }));
            }
            if !manifest.is_empty() {
                println!(
                    "airflow-dagproc: executing {} callback group(s)",
                    manifest.len()
                );
                let results = self
                    .manifest_round("callbacks", "callbacks", &manifest)
                    .await?;
                for (_, path) in results {
                    let result = match child_output(&path) {
                        Ok(result) => result,
                        Err(err) => {
                            println!("airflow-dagproc: callback group failed: {err}");
                            continue;
                        }
                    };
                    if let Some(error) = result.get("error").and_then(Value::as_str) {
                        println!("airflow-dagproc: callback group failed: {error}");
                    }
                    actions += 1;
                }
            }
        }

        if !self.config.incremental {
            return self.pass_legacy(&specs, &priority_keys, actions).await;
        }

        let mut scanned: HashMap<String, Result<Vec<DiscoveredFile>, String>> = HashMap::new();
        // Like 3.4.1, which does not list the bundle again for every file it takes from its
        // queue; `min_file_process_interval` also bounds how late a changed file is seen.
        let reuse = self
            .config
            .refresh_interval
            .min(self.config.min_file_process_interval)
            .max(POLL_INTERVAL);
        for spec in &specs {
            if self.bundles.in_flight(&spec.name) {
                // The working copy is being rewritten: keep the previous list (known files
                // still parse) and never mark Dags stale from a half-updated tree.
                continue;
            }
            let outcome = match self.bundles.path_for(spec) {
                Some(bundle_path) => match self.walks.get(&spec.name) {
                    Some((at, files)) if at.elapsed().as_secs_f64() < reuse => Ok(files.clone()),
                    _ => {
                        let walked = Instant::now();
                        let outcome = self.scan_bundle(spec, &bundle_path).await;
                        if let Ok(files) = &outcome {
                            self.walks
                                .insert(spec.name.clone(), (walked, files.clone()));
                        }
                        outcome
                    }
                },
                // A non-local bundle whose first fetch has not succeeded: keep the previous
                // live list and parsed state, never stale its Dags.
                None => Err(format!("bundle {} has no working copy yet", spec.name)),
            };
            match &outcome {
                Ok(_) => {
                    if self.scan_errors.remove(&spec.name).is_some() {
                        println!("airflow-dagproc: bundle {} scan recovered", spec.name);
                    }
                }
                Err(message) => self.note_scan_error(&spec.name, message),
            }
            scanned.insert(spec.name.clone(), outcome);
        }

        let mut urgent: Vec<(String, String, String)> = Vec::new();
        let mut periodic: Vec<(String, String, String)> = Vec::new();
        let mut live: HashMap<String, Vec<String>> = HashMap::new();
        let now = SystemTime::now();
        for spec in &specs {
            let files = match scanned.get(&spec.name) {
                Some(Ok(files)) => files.as_slice(),
                Some(Err(_)) | None => {
                    // Keep the previous live list and parsed state while this bundle cannot be
                    // listed; write_next_runs also sees that previous list. Retry next pass.
                    if let Some(previous) = self.live_files.get(&spec.name) {
                        live.insert(spec.name.clone(), previous.clone());
                    }
                    continue;
                }
            };
            let Some(bundle_path) = self.bundles.path_for(spec) else {
                continue;
            };
            let local_root = self.config.local_root(&bundle_path);
            let names = observed_names(files);
            let inventory_changed = self
                .live_files
                .get(&spec.name)
                .is_none_or(|previous| previous != &names);
            if inventory_changed {
                store::clear_orphaned_import_errors(self.pool, &spec.name, &names).await?;
                for dag_id in store::mark_stale(self.pool, &spec.name, &names).await? {
                    println!("airflow-dagproc: {dag_id} is stale");
                    actions += 1;
                }
                self.live_files.insert(spec.name.clone(), names.clone());
            }
            live.insert(spec.name.clone(), names);
            for file in files {
                let key = (spec.name.clone(), file.relative.clone());
                if priority_keys.contains(&key) {
                    continue;
                }
                // A file whose write is waiting for a retry is not parsed again before it is due.
                if self.write_retries.pending(&key) {
                    continue;
                }
                let changed = file_changed(self.parsed.get(&key), file, now, &local_root);
                if changed {
                    urgent.push((
                        spec.name.clone(),
                        bundle_path.clone(),
                        file.relative.clone(),
                    ));
                } else if self.parsed.get(&key).is_some_and(|state| {
                    state.parsed_at.elapsed().as_secs_f64() >= self.config.min_file_process_interval
                }) {
                    periodic.push((
                        spec.name.clone(),
                        bundle_path.clone(),
                        file.relative.clone(),
                    ));
                }
            }
        }
        let live_keys: HashSet<(String, String)> = live
            .iter()
            .flat_map(|(bundle, files)| {
                files
                    .iter()
                    .map(move |file| (bundle.clone(), file.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        self.parsed.retain(|key, _| live_keys.contains(key));
        self.write_retries.retain(&live_keys);

        let chunk = (self.workers.size() * CHUNK_PER_SLOT).max(1);
        let (batch, pending) = if !urgent.is_empty() {
            let mut pending = !periodic.is_empty();
            // Callbacks, the file scan and bundle refresh run between slices, as in the reference
            // loop. `--num-runs` counts passes, so it takes everything at once.
            // shortcut: a slice waits for its slowest file; keep the round open across passes if
            // that idle time shows up in throughput.
            if self.config.max_runs.is_none() && urgent.len() > chunk {
                // Never parsed, then oldest parse first, so files that keep changing cannot
                // hold back the others; a file whose write failed goes last.
                urgent.sort_by_cached_key(|(bundle, _, file)| {
                    let key = (bundle.clone(), file.clone());
                    let parsed_at = self.parsed.get(&key).map(|state| state.parsed_at);
                    (self.write_retries.entries.contains_key(&key), parsed_at)
                });
                urgent.truncate(chunk);
                pending = true;
            }
            (urgent, pending)
        } else if !periodic.is_empty() {
            let pending = periodic.len() > chunk;
            periodic.truncate(chunk);
            (periodic, pending)
        } else {
            (Vec::new(), false)
        };
        // A kept walk may be behind the disk: give the files about to be parsed their current
        // stamp, and walk again when one is gone.
        let mut batch = batch;
        batch.retain(|(bundle, bundle_path, relative)| {
            let Some((_, files)) = self.walks.get_mut(bundle) else {
                return true;
            };
            let path = self.config.local_root(bundle_path).join(relative);
            match std::fs::metadata(path) {
                Ok(metadata) => {
                    if let Some(file) = files.iter_mut().find(|file| &file.relative == relative) {
                        file.stamp = FileStamp::from_metadata(&metadata);
                    }
                    true
                }
                Err(_) => {
                    self.walks.remove(bundle);
                    false
                }
            }
        });
        // The load is done: the next pass walks again.
        if !pending {
            self.walks.clear();
        }
        if !batch.is_empty() {
            println!("airflow-dagproc: parsing {} file(s)", batch.len());
            let started = std::time::Instant::now();
            let parsed = self.parse_batch(&batch, "parse").await?;
            actions += parsed.len();
            println!(
                "airflow-dagproc: {} file(s) parsed in {:.1}s",
                parsed.len(),
                started.elapsed().as_secs_f64()
            );
        }
        actions += self.cleanup_stale(&specs).await?;
        Ok(PassOutcome {
            actions,
            periodic_pending: pending,
        })
    }

    async fn pass_legacy(
        &mut self,
        specs: &[BundleSpec],
        priority_keys: &HashSet<(String, String)>,
        mut actions: usize,
    ) -> Result<PassOutcome, Error> {
        let mut due: Vec<(String, String, String)> = Vec::new();
        let mut live: HashMap<String, Vec<String>> = HashMap::new();
        for spec in specs {
            let Some(bundle_path) = self.bundles.path_for(spec) else {
                if let Some(previous) = self.live_files.get(&spec.name) {
                    live.insert(spec.name.clone(), previous.clone());
                }
                continue;
            };
            let files = match self.discover(&bundle_path).await {
                Ok(files) => {
                    if self.scan_errors.remove(&spec.name).is_some() {
                        println!("airflow-dagproc: bundle {} scan recovered", spec.name);
                    }
                    self.live_files.insert(spec.name.clone(), files.clone());
                    files
                }
                Err(err) => {
                    self.note_scan_error(&spec.name, &err.to_string());
                    if let Some(previous) = self.live_files.get(&spec.name) {
                        live.insert(spec.name.clone(), previous.clone());
                    }
                    continue;
                }
            };
            live.insert(spec.name.clone(), files.clone());
            for relative in files {
                let key = (spec.name.clone(), relative.clone());
                let fresh = self.parsed.get(&key).is_none_or(|state| {
                    state.parsed_at.elapsed().as_secs_f64() >= self.config.min_file_process_interval
                });
                if fresh && !priority_keys.contains(&key) && !self.write_retries.pending(&key) {
                    due.push((spec.name.clone(), bundle_path.clone(), relative));
                }
            }
        }
        for (bundle_name, files) in &live {
            for dag_id in store::mark_stale(self.pool, bundle_name, files).await? {
                println!("airflow-dagproc: {dag_id} is stale");
                actions += 1;
            }
        }
        if !due.is_empty() {
            println!("airflow-dagproc: parsing {} file(s)", due.len());
            let started = std::time::Instant::now();
            let parsed = self.parse_batch(&due, "parse").await?;
            actions += parsed.len();
            println!(
                "airflow-dagproc: {} file(s) parsed in {:.1}s",
                parsed.len(),
                started.elapsed().as_secs_f64()
            );
        }
        // The stale-Dag scan runs in legacy mode too (`cleanup_stale`).
        actions += self.cleanup_stale(specs).await?;
        Ok(PassOutcome {
            actions,
            periodic_pending: false,
        })
    }

    /// Discovery for a bundle that needs Python: custom importers, or a non-default
    /// `might_contain_dag_callable`. Python lists definitions in a fork child; Rust stats the
    /// listed files every pass and keeps change detection. Listing is cached for
    /// `refresh_interval`; errors/timeouts keep the previous inventory and never stale Dags.
    async fn scan_python_bundle(
        &mut self,
        spec: &BundleSpec,
        bundle_path: &str,
        local_root: &Path,
    ) -> Result<Vec<DiscoveredFile>, String> {
        let refresh_secs = self.config.refresh_interval.max(0.1);
        if let Some((message, at)) = self.listing_failures.get(&spec.name)
            && at.elapsed().as_secs_f64() < refresh_secs
        {
            return Err(message.clone());
        }
        let cached_due = self
            .python_listings
            .get(&spec.name)
            .is_none_or(|listing| listing.fetched_at.elapsed().as_secs_f64() >= refresh_secs);
        if cached_due {
            // The child may see the bundle under a different path than this process (for example
            // a bind-mounted or mapped root), so it receives the child-side root (bundle_path)
            // rather than the host-mapped one (local_root) that stat_listed uses here.
            let root = bundle_path.to_string();
            let (mode, request) = if spec.custom_importers {
                (
                    "list_definitions",
                    json!({
                        "mode": "list_definitions",
                        "bundle_name": spec.name,
                        "root": root,
                        "safe_mode": self.config.dag_discovery_safe_mode,
                    }),
                )
            } else {
                (
                    "discover",
                    json!({
                        "mode": "discover",
                        "bundle_name": spec.name,
                        "root": root,
                        "safe_mode": self.config.dag_discovery_safe_mode,
                    }),
                )
            };
            let listed = self.workers.call(mode, request).await;
            let units = listed.and_then(|reply| {
                let value = reply.get("result").cloned().unwrap_or(Value::Null);
                serde_json::from_value::<Vec<ListedUnit>>(value)
                    .map_err(|err| Error::Json(err.to_string()))
            });
            match units {
                Ok(units) => {
                    self.python_listings.insert(
                        spec.name.clone(),
                        PythonListing {
                            units,
                            fetched_at: Instant::now(),
                        },
                    );
                    self.listing_failures.remove(&spec.name);
                }
                Err(err) => {
                    let message = err.to_string();
                    self.listing_failures
                        .insert(spec.name.clone(), (message.clone(), Instant::now()));
                    return Err(message);
                }
            }
        }
        let units = self
            .python_listings
            .get(&spec.name)
            .map(|listing| listing.units.as_slice())
            .unwrap_or(&[]);
        stat_listed(local_root, units)
    }

    /// Drop what belonged to a bundle whose files may have changed: the cached walk. The
    /// parsed state stays, so only the files whose stat or hash really changed are parsed again
    /// instead of the whole bundle.
    fn invalidate_bundle(&mut self, name: &str) {
        self.walks.remove(name);
        self.inventories.remove(name);
        self.inventory_roots.remove(name);
        self.python_listings.remove(name);
        self.listing_failures.remove(name);
    }

    async fn scan_bundle(
        &mut self,
        spec: &BundleSpec,
        bundle_path: &str,
    ) -> Result<Vec<DiscoveredFile>, String> {
        let local_root = self.config.local_root(bundle_path);
        if spec.custom_importers || self.config.custom_might_contain_dag {
            return self
                .scan_python_bundle(spec, bundle_path, &local_root)
                .await;
        }
        let root_text = local_root.to_string_lossy().to_string();
        if self.inventory_roots.get(&spec.name).map(String::as_str) != Some(root_text.as_str()) {
            self.inventories.insert(spec.name.clone(), Discovery::new());
            self.inventory_roots.insert(spec.name.clone(), root_text);
        }
        let options = DiscoveryOptions {
            safe_mode: self.config.dag_discovery_safe_mode,
            ignore_syntax: self.config.ignore_syntax,
        };
        let discovery = self
            .inventories
            .get_mut(&spec.name)
            .expect("discovery initialized");
        discovery
            .scan(&local_root, options)
            .map_err(|err| err.to_string())
    }

    fn note_scan_error(&mut self, bundle: &str, message: &str) {
        let now = Instant::now();
        if let Some(previous) = self.scan_errors.get_mut(bundle) {
            if previous.message == message {
                if now.duration_since(previous.last_logged).as_secs_f64() >= SCAN_ERROR_LOG_INTERVAL
                {
                    println!("airflow-dagproc: bundle {bundle} scan failed: {message}");
                    previous.last_logged = now;
                }
                return;
            }
            previous.message = message.to_string();
            previous.last_logged = now;
        } else {
            self.scan_errors.insert(
                bundle.to_string(),
                ScanFailure {
                    message: message.to_string(),
                    last_logged: now,
                },
            );
        }
        println!("airflow-dagproc: bundle {bundle} scan failed: {message}");
    }

    async fn current_specs(&mut self) -> Result<(Vec<BundleSpec>, bool), Error> {
        let refresh = !self.config.incremental
            || self.specs.is_none()
            || self.specs_checked.is_none_or(|checked| {
                self.config.refresh_interval <= 0.0
                    || checked.elapsed().as_secs_f64() >= self.config.refresh_interval
            });
        if !refresh {
            return Ok((self.specs.clone().unwrap_or_default(), false));
        }
        let specs = match self.bundles().await {
            Ok(specs) => {
                self.specs_failure = None;
                specs
            }
            Err(err) => {
                let message = err.to_string();
                let now = Instant::now();
                let log = match &mut self.specs_failure {
                    Some(previous) => {
                        if previous.message == message {
                            if now.duration_since(previous.last_logged).as_secs_f64()
                                >= SCAN_ERROR_LOG_INTERVAL
                            {
                                previous.last_logged = now;
                                true
                            } else {
                                false
                            }
                        } else {
                            previous.message = message.clone();
                            previous.last_logged = now;
                            true
                        }
                    }
                    None => {
                        self.specs_failure = Some(ScanFailure {
                            message: message.clone(),
                            last_logged: now,
                        });
                        true
                    }
                };
                if log {
                    println!("airflow-dagproc: bundle list failed: {message}");
                }
                // Keep the previous specs while the child/pool is unavailable; the scan path
                // reports per-bundle errors and never stales their Dags.
                let Some(previous) = self.specs.clone() else {
                    return Err(err);
                };
                self.specs_checked = Some(now);
                return Ok((previous, false));
            }
        };
        self.specs_checked = Some(std::time::Instant::now());
        // `get_all_bundles` filtered by `bundle_names_to_parse` (`manager.py:418-421`).
        let specs: Vec<BundleSpec> = if self.config.bundle_names.is_empty() {
            specs
        } else {
            specs
                .into_iter()
                .filter(|spec| {
                    self.config
                        .bundle_names
                        .iter()
                        .any(|name| name == &spec.name)
                })
                .collect()
        };
        self.specs = Some(specs.clone());
        Ok((specs, true))
    }

    async fn cleanup_stale(&mut self, specs: &[BundleSpec]) -> Result<usize, Error> {
        let due = self
            .last_cleanup
            .is_none_or(|at| at.elapsed().as_secs_f64() >= self.config.parsing_cleanup_interval);
        if !due {
            return Ok(0);
        }
        self.last_cleanup = Some(std::time::Instant::now());
        // A bundle-scoped processor must not stale the Dags of the bundles it does not parse:
        // their bundles stay active in the DB (`deactivate_missing=False`).
        let active: Vec<String> = if self.config.bundle_names.is_empty() {
            specs.iter().map(|spec| spec.name.clone()).collect()
        } else {
            sqlx::query_scalar("select name from dag_bundle where active")
                .fetch_all(self.pool)
                .await?
        };
        let finished: HashMap<(String, String), chrono::DateTime<chrono::Utc>> = self
            .parsed
            .iter()
            .map(|(key, state)| (key.clone(), state.finished_at))
            .collect();
        let mut actions = 0;
        for dag_id in store::stale_after_threshold(
            self.pool,
            &active,
            &finished,
            self.config.stale_dag_threshold,
        )
        .await?
        {
            println!("airflow-dagproc: {dag_id} is stale");
            actions += 1;
        }
        Ok(actions)
    }

    /// Parse a batch through the warm pool. Every file is written as soon as it is parsed, while
    /// the other slots keep parsing; only a file whose Dag needs the Python serializer waits for
    /// the fallback round. A priority request that arrives mid-batch goes in front of the queue.
    async fn parse_batch(
        &mut self,
        files: &[(String, String, String)],
        mode: &str,
    ) -> Result<Vec<ParsedFile>, Error> {
        if files.is_empty() {
            return Ok(Vec::new());
        }
        // A file that vanished while its bundle is being refreshed is being rewritten, not
        // failing: skip it instead of writing an import error for it.
        let files: Vec<(String, String, String)> = if self.config.incremental {
            files
                .iter()
                .filter(|(bundle_name, bundle_path, relative)| {
                    self.bundles.file_ready(
                        bundle_name,
                        &self.config.local_root(bundle_path).join(relative),
                    )
                })
                .cloned()
                .collect()
        } else {
            files.to_vec()
        };
        let mut snapshots = HashMap::new();
        if self.config.incremental {
            for (bundle_name, bundle_path, relative) in &files {
                let path = self.config.local_root(bundle_path).join(relative);
                snapshots.insert(
                    (bundle_name.clone(), relative.clone()),
                    snapshot_file(&path),
                );
            }
        }
        let serializer = match std::env::var("RUST_DAGPROC_SERIALIZER").as_deref() {
            Ok("python") => "python",
            _ => "rust",
        };
        let timeout = self.config.child_timeout;
        // The child enforces the per-file timeout itself; this is only the batch safety net.
        let guard = Duration::from_secs_f64(timeout.max(1.0) + 30.0);
        // Priority files claimed mid-batch join the round as extra entries at the end.
        let mut entries: Vec<(String, String, String)> = files;
        let mut results: Vec<Option<ParsedFile>> = entries.iter().map(|_| None).collect();
        let jobs: Vec<(usize, Value)> = (0..entries.len())
            .map(|index| parse_job(&entries, index, mode, serializer, timeout))
            .collect();
        let mut fallback: Vec<(usize, Vec<String>, String)> = Vec::new();
        let mut plugin_manifest: Vec<Value> = Vec::new();
        // Files written in this batch. If their plugin next runs cannot be written they are
        // unmarked again, so the next round re-parses them instead of keeping an old next run.
        let mut settled: Vec<(String, String)> = Vec::new();
        let mut round = self.workers.start_round(mode, jobs, guard).await?;
        while let Some((index, reply)) = round.next().await {
            let (bundle_name, bundle_path, relative) = entries[index].clone();
            let mut result = match reply {
                Ok(value) => match child_file(value) {
                    Ok(result) => result,
                    Err(err) => failed_file(&bundle_name, &bundle_path, &relative, err.to_string()),
                },
                Err(message) => failed_file(&bundle_name, &bundle_path, &relative, message),
            };
            let (failed, reasons) = rust_serialize_dags(&mut result);
            if failed.is_empty() {
                match self
                    .settle(&mut snapshots, mode, &mut result, &mut plugin_manifest)
                    .await
                {
                    Ok(()) => {
                        settled.push((result.bundle_name.clone(), result.relative.clone()));
                        results[index] = Some(result);
                    }
                    // A failed write is not a parsed file: it stays out of the results.
                    Err(err) => self.note_write_failure(&mut snapshots, &result, err),
                }
            } else {
                fallback.push((index, failed, reasons));
                results[index] = Some(result);
            }
            // A priority request goes before the next queued file.
            if self.priority_waiting().await {
                self.claim_priority_into(
                    &mut round,
                    &mut entries,
                    &mut results,
                    &mut snapshots,
                    serializer,
                )
                .await;
            }
            round.dispatch().await;
        }
        let (leftovers, mut fatal) = round.finish(&mut self.workers).await;
        for (index, _) in leftovers {
            // Nothing was parsed for this file: leave it unmarked instead of writing an import
            // error the user never caused.
            println!(
                "airflow-dagproc: {} was not parsed: no warm worker took it",
                entries[index].2
            );
        }
        if fatal.is_none() && !fallback.is_empty() {
            // The Rust serializer owns the 3.4.1 document schema. An IR construct it does not
            // know falls back to the Python serializer for that Dag only, never failing the
            // whole file.
            let count: usize = fallback.iter().map(|(_, dags, _)| dags.len()).sum();
            println!("airflow-dagproc: rust serializer fell back to Python for {count} dag(s)");
            let jobs: Vec<(usize, Value)> = fallback
                .iter()
                .map(|(index, _, _)| parse_job(&entries, *index, "parse", "python", timeout))
                .collect();
            let mut round = self.workers.start_round("fallback", jobs, guard).await?;
            let mut completed: HashSet<usize> = HashSet::new();
            while let Some((index, reply)) = round.next().await {
                if let Some(position) = fallback.iter().position(|(file, _, _)| *file == index) {
                    let (_, failed_ids, reason) = fallback[position].clone();
                    println!(
                        "airflow-dagproc: Python fallback for {}: {reason}",
                        failed_ids.join(", ")
                    );
                    completed.insert(index);
                    if let Some(result) = results[index].as_mut() {
                        match reply {
                            Ok(value) => match child_file(value) {
                                Ok(fallback_result) => {
                                    apply_fallback(result, &fallback_result, &failed_ids, &reason)
                                }
                                Err(err) => {
                                    for dag_id in &failed_ids {
                                        drop_failed_dag(result, dag_id, &err.to_string());
                                    }
                                }
                            },
                            Err(message) => {
                                for dag_id in &failed_ids {
                                    drop_failed_dag(result, dag_id, &message);
                                }
                            }
                        }
                    }
                }
                round.dispatch().await;
            }
            let (leftovers, fallback_fatal) = round.finish(&mut self.workers).await;
            fatal = fallback_fatal;
            for (index, _) in leftovers {
                println!(
                    "airflow-dagproc: fallback for {} was not parsed: no warm worker took it",
                    entries[index].2
                );
            }
            // Persist only the fallback files whose Dags are complete; the others stay
            // unmarked and are parsed again.
            for (index, _, _) in fallback {
                if !completed.contains(&index) {
                    results[index] = None;
                    continue;
                }
                let Some(mut result) = results[index].take() else {
                    continue;
                };
                match self
                    .settle(&mut snapshots, mode, &mut result, &mut plugin_manifest)
                    .await
                {
                    Ok(()) => {
                        settled.push((result.bundle_name.clone(), result.relative.clone()));
                        results[index] = Some(result);
                    }
                    Err(err) => {
                        self.note_write_failure(&mut snapshots, &result, err);
                    }
                }
            }
        }
        // Files already written keep their old next runs until these land: write them even when
        // the pool failed, and unmark the files when that write fails too.
        if let Err(err) = self.write_plugin_next_runs(&plugin_manifest).await {
            println!("airflow-dagproc: plugin next runs failed: {err}");
            for key in &settled {
                self.parsed.remove(key);
            }
            if fatal.is_none() {
                return Err(err);
            }
        }
        if let Some(err) = fatal {
            return Err(err);
        }
        Ok(results.into_iter().flatten().collect())
    }

    /// Poll the priority channel without waiting: a queued NOTIFY is taken, otherwise false.
    async fn priority_waiting(&mut self) -> bool {
        let Some(listener) = self.listener.as_mut() else {
            return false;
        };
        tokio::select! {
            biased;
            result = listener.recv() => result.is_ok(),
            _ = std::future::ready(()) => false,
        }
    }

    /// Claim priority rows that arrived while the batch runs and put them in front of its
    /// queue. They join the round as extra entries after the batch's own files.
    async fn claim_priority_into(
        &mut self,
        round: &mut ParseRound,
        entries: &mut Vec<(String, String, String)>,
        results: &mut Vec<Option<ParsedFile>>,
        snapshots: &mut HashMap<(String, String), Option<FileSnapshot>>,
        serializer: &str,
    ) {
        let Some(specs) = self.specs.as_ref() else {
            return;
        };
        let paths: HashMap<String, String> = specs
            .iter()
            .filter(|spec| !self.bundles.in_flight(&spec.name))
            .filter_map(|spec| {
                self.bundles
                    .path_for(spec)
                    .map(|path| (spec.name.clone(), path))
            })
            .collect();
        let names: Vec<String> = paths.keys().cloned().collect();
        let claimed = match store::claim_priority_files(self.pool, &names).await {
            Ok(claimed) => claimed,
            Err(err) => {
                println!("airflow-dagproc: priority claim failed: {err}");
                return;
            }
        };
        for (bundle_name, relative) in claimed {
            let Some(bundle_path) = paths.get(&bundle_name) else {
                continue;
            };
            let local_root = self.config.local_root(bundle_path);
            let unit = parse_unit_for(&local_root, &relative);
            let file = format!("{bundle_path}/{unit}");
            if round.promote(&file) {
                // Already queued: the request only changes its order.
                continue;
            }
            // A file being parsed right now may have changed after it was read, so it is
            // queued once more; a file that is neither queued nor in flight is simply added.
            let index = entries.len();
            entries.push((bundle_name.clone(), bundle_path.clone(), unit.clone()));
            results.push(None);
            if self.config.incremental {
                snapshots.insert(
                    (bundle_name.clone(), unit.clone()),
                    snapshot_file(&local_root.join(&unit)),
                );
            }
            round.push_front(parse_job(
                entries.as_slice(),
                index,
                "priority",
                serializer,
                self.config.child_timeout,
            ));
        }
    }

    /// Persist one file, write its next runs, and drop the document so a long batch stays
    /// bounded. A file whose write fails is logged and left unmarked, never stopping the batch.
    async fn settle(
        &mut self,
        snapshots: &mut HashMap<(String, String), Option<FileSnapshot>>,
        mode: &str,
        result: &mut ParsedFile,
        plugin_manifest: &mut Vec<Value>,
    ) -> Result<(), WriteFailure> {
        (result.bundle_version, result.version_data) = self.bundles.version(&result.bundle_name);
        self.persist(result).await?;
        self.write_retries
            .succeeded(&(result.bundle_name.clone(), result.relative.clone()));
        // `update_dags` computes the next run of every Dag it writes, whatever asked for the parse.
        // Read the reference now, not before the batch: a run the scheduler created while
        // this batch parsed must not be missed, or next_dagrun would go back.
        let dag_ids: Vec<String> = result.dags.iter().map(|dag| dag.dag_id.clone()).collect();
        let references: HashMap<String, Option<Value>> = store::next_run_rows(self.pool, &dag_ids)
            .await?
            .into_iter()
            .collect();
        let now = chrono::Utc::now();
        let mut next_rows: Vec<(String, airflow_dagrow::NextRun)> = Vec::new();
        for dag in &result.dags {
            let reference = references.get(&dag.dag_id).and_then(Option::as_ref);
            match crate::next_run::compute_next_run(&dag.data, reference, now) {
                Ok(next) => next_rows.push((dag.dag_id.clone(), next.unwrap_or_default())),
                Err(crate::next_run::NextRunError::Plugin(_)) => {
                    match crate::next_run::restriction_fields(&dag.data) {
                        Ok(restriction) => plugin_manifest.push(json!({
                            "dag_id": dag.dag_id,
                            "data": dag.data,
                            "reference_run": reference,
                            "restriction": restriction,
                        })),
                        Err(err) => {
                            println!("airflow-dagproc: next run for {} failed: {err}", dag.dag_id)
                        }
                    }
                }
                Err(err) => {
                    println!("airflow-dagproc: next run for {} failed: {err}", dag.dag_id)
                }
            }
        }
        store::upsert_next_runs(self.pool, &next_rows).await?;
        result.source_code = None;
        for dag in &mut result.dags {
            dag.source_code = None;
            dag.data = Value::Null;
        }
        let legacy_skip = !self.config.incremental && mode != "priority" && result.dags.is_empty();
        if legacy_skip {
            return Ok(());
        }
        let key = (result.bundle_name.clone(), result.relative.clone());
        let snapshot = snapshots.remove(&key).flatten();
        self.parsed.insert(
            key,
            ParsedState {
                snapshot,
                parsed_at: std::time::Instant::now(),
                finished_at: chrono::Utc::now(),
            },
        );
        Ok(())
    }

    /// The plugin timetables of a batch, computed by the Python child in one manifest round.
    async fn write_plugin_next_runs(&mut self, plugin_manifest: &[Value]) -> Result<(), Error> {
        if plugin_manifest.is_empty() {
            return Ok(());
        }
        println!(
            "airflow-dagproc: computing next runs for {} plugin timetable dag(s)",
            plugin_manifest.len()
        );
        let out = self
            .manifest_round("next", "next-runs", plugin_manifest)
            .await?;
        let mut rows: Vec<(String, airflow_dagrow::NextRun)> = Vec::new();
        for (_, path) in out {
            let payload = match child_output(&path) {
                Ok(payload) => payload,
                Err(err) => {
                    println!("airflow-dagproc: next run failed: {err}");
                    continue;
                }
            };
            let dag_id = payload
                .get("dag_id")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::Json("next-run child result has no dag_id".into()))?;
            if let Some(error) = payload.get("error").and_then(Value::as_str) {
                println!("airflow-dagproc: next run for {dag_id} failed: {error}");
                continue;
            }
            match next_run_from_child(payload.get("next")) {
                Ok(next) => rows.push((dag_id.to_string(), next.unwrap_or_default())),
                Err(err) => println!("airflow-dagproc: next run for {dag_id} failed: {err}"),
            }
        }
        store::upsert_next_runs(self.pool, &rows).await?;
        Ok(())
    }

    async fn wait_for_priority(&mut self, wait: Duration) {
        let deadline = tokio::time::Instant::now() + wait;
        let failed = match self.listener.as_mut() {
            Some(listener) => {
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => false,
                    result = listener.recv() => result.is_err(),
                }
            }
            None => {
                tokio::time::sleep_until(deadline).await;
                false
            }
        };
        if failed {
            // `PgListener` reconnects on the next `recv()`; sleep out this tick so a broken
            // connection cannot busy-loop, and the regular poll still claims priority rows.
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if !remaining.is_zero() {
                tokio::time::sleep(remaining).await;
            }
        }
    }

    async fn bundles(&mut self) -> Result<Vec<airflow_bundle::BundleSpec>, Error> {
        let reply = self
            .workers
            .call("bundles", json!({"mode": "bundles"}))
            .await?;
        let result = reply.get("result").cloned().unwrap_or(Value::Null);
        let text = serde_json::to_string(&result).map_err(|err| Error::Json(err.to_string()))?;
        airflow_bundle::parse_specs(&text).map_err(|err| Error::Json(err.to_string()))
    }

    async fn discover(&mut self, root: &str) -> Result<Vec<String>, Error> {
        let reply = self
            .workers
            .call("discover", json!({"mode": "discover", "root": root}))
            .await?;
        serde_json::from_value(reply.get("result").cloned().unwrap_or(Value::Null))
            .map_err(|err| Error::Json(err.to_string()))
    }

    async fn persist(&mut self, result: &ParsedFile) -> Result<(), WriteFailure> {
        // Duplicate dag_id warnings compare against the rows as they were before this file's
        // write (`collection.py:660-668`).
        let parsed: Vec<(String, String)> = result
            .dags
            .iter()
            .map(|dag| (dag.dag_id.clone(), dag_relative(dag, result)))
            .collect();
        let duplicates = store::duplicate_warnings(self.pool, &result.bundle_name, &parsed).await?;
        let mut counts = WriteCounts::default();
        // First pass: exactly the statements of a healthy write, no savepoints.
        match Self::write_file(
            self.pool,
            &self.config,
            result,
            &duplicates,
            false,
            &mut counts,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(err) if err.is_retryable() => return Err(err.into()),
            Err(_) => {}
        }
        // Second pass, only after a failure: one savepoint per Dag, so one Dag's error becomes
        // an import error of its file while the others are written.
        match Self::write_file(
            self.pool,
            &self.config,
            result,
            &duplicates,
            true,
            &mut counts,
        )
        .await
        {
            Ok(()) => {
                if counts.captured > 0 {
                    println!(
                        "airflow-dagproc: writing {} failed for {} Dag(s), recorded as import errors",
                        result.relative, counts.captured
                    );
                }
                Ok(())
            }
            Err(err) if err.is_retryable() => Err(err.into()),
            Err(err) => {
                // 3.4.1 loses the whole file here. Keep the last good versions and make the
                // failure visible instead: an import error of the file in its own transaction
                // (documented difference).
                let message = file_error_message(&err);
                match Self::write_file_import_error(self.pool, result, &message).await {
                    Ok(()) => Err(WriteFailure::recorded(err)),
                    Err(write) => {
                        println!(
                            "airflow-dagproc: import error for {} could not be written: {write}",
                            result.relative
                        );
                        Err(err.into())
                    }
                }
            }
        }
    }

    /// Bookkeeping of a failed write. A visible failure counts the file as parsed, so it is
    /// parsed again on a change or after `min_file_process_interval` (like 3.4.1's failed file)
    /// instead of every pass, which would also starve the periodic parses of the other files.
    /// Anything else is queued with a backoff.
    fn note_write_failure(
        &mut self,
        snapshots: &mut HashMap<(String, String), Option<FileSnapshot>>,
        result: &ParsedFile,
        failure: WriteFailure,
    ) {
        let key = (result.bundle_name.clone(), result.relative.clone());
        if failure.visible {
            self.write_retries.succeeded(&key);
            let snapshot = snapshots.remove(&key).flatten();
            self.parsed.insert(
                key,
                ParsedState {
                    snapshot,
                    parsed_at: Instant::now(),
                    finished_at: chrono::Utc::now(),
                },
            );
            println!(
                "airflow-dagproc: writing {} failed: {} (recorded as an import error)",
                result.relative, failure.error
            );
            return;
        }
        let max = max_db_retries();
        let wait_cap = self.config.min_file_process_interval.max(5.0);
        let (attempts, wait) = self.write_retries.failed(key, max, wait_cap);
        if attempts <= max {
            println!(
                "airflow-dagproc: writing {} failed (attempt {attempts}/{max}), parsing it again in {:.1}s: {}",
                result.relative,
                wait.as_secs_f64(),
                failure.error
            );
        } else {
            println!(
                "airflow-dagproc: writing {} failed again ({attempts} attempts), parsing it again in {:.1}s: {}",
                result.relative,
                wait.as_secs_f64(),
                failure.error
            );
        }
    }

    /// One attempt at writing a parsed file. `capture` is the second pass: each Dag runs in a
    /// savepoint, so a failing one is rolled back on its own.
    async fn write_file(
        pool: &PgPool,
        config: &Config,
        result: &ParsedFile,
        duplicates: &[(String, String)],
        capture: bool,
        counts: &mut WriteCounts,
    ) -> Result<(), Error> {
        let relative = result.relative.clone();
        let has_import_errors = !result.import_errors.is_empty();
        let mut tx = pool.begin().await?;
        // One grouped count for the whole file instead of one statement per Dag: 3.4.1 reads the
        // counts through `DagRun.active_runs_of_dags`, grouped by dag_id (`_RunInfo.calculate`,
        // `collection.py:171-206`).
        let active_runs = active_run_counts(&mut tx, &result.dags).await?;
        let mut tag_rows: Vec<(String, Vec<String>)> = Vec::with_capacity(result.dags.len());
        let mut written: Vec<&ParsedDag> = Vec::with_capacity(result.dags.len());
        let mut errors: Vec<(String, String)> = result
            .import_errors
            .iter()
            .map(|(name, trace)| (name.clone(), trace.clone()))
            .collect();
        for dag in &result.dags {
            counts.dag_writes += 1;
            let outcome = if capture {
                counts.savepoints += 1;
                let mut savepoint = tx.begin().await?;
                match Self::write_one_dag(
                    &mut savepoint,
                    dag,
                    result,
                    config,
                    has_import_errors,
                    &active_runs,
                )
                .await
                {
                    Ok(tags) => {
                        savepoint.commit().await?;
                        Ok(tags)
                    }
                    Err(err) => {
                        if err.is_retryable() {
                            return Err(err);
                        }
                        savepoint.rollback().await?;
                        Err(err)
                    }
                }
            } else {
                Self::write_one_dag(
                    &mut tx,
                    dag,
                    result,
                    config,
                    has_import_errors,
                    &active_runs,
                )
                .await
            };
            match outcome {
                Ok(tags) => {
                    tag_rows.push((dag.dag_id.clone(), tags));
                    written.push(dag);
                }
                Err(err) if capture => {
                    counts.captured += 1;
                    errors.push((
                        dag_relative(dag, result),
                        write_error_message(&dag.dag_id, &err),
                    ))
                }
                Err(err) => return Err(err),
            }
        }
        // Two statements for every tag of the file instead of two per Dag.
        airflow_dagrow::sync_tags_many(&mut tx, &tag_rows).await?;
        // One statement for the owner links of the whole file, touching only rows that differ.
        let owner_rows: Vec<(String, Vec<(String, String)>)> = written
            .iter()
            .map(|dag| (dag.dag_id.clone(), owner_links(dag)))
            .collect();
        airflow_dagrow::sync_owner_links_many(&mut tx, &owner_rows).await?;
        // `AssetModelOperation` and `update_dag_asset_expression` run after every Dag row of the
        // file, in the same transaction (`serialization/definitions/dag.py:257-276`). Only the
        // Dags that were written: a rolled-back Dag must not leave asset, reference or watcher
        // rows behind.
        let documents: Vec<(&str, &Value)> = written
            .iter()
            .map(|dag| (dag.dag_id.as_str(), &dag.data))
            .collect();
        let collected = airflow_dagrow::assets::collect(&documents).map_err(Error::DagRow)?;
        let ids = airflow_dagrow::assets::sync(&mut tx, &collected, &result.bundle_name)
            .await
            .map_err(Error::DagWrite)?;
        airflow_dagrow::assets::update_expressions(&mut tx, &documents, &ids)
            .await
            .map_err(Error::DagWrite)?;
        let mut files_parsed = vec![relative.clone()];
        files_parsed.extend(result.parsed_definitions.iter().cloned());
        files_parsed.extend(errors.iter().map(|(name, _)| name.clone()));
        if capture {
            // Each of the two writes below keeps its own error handling: the Dags stay when
            // only they fail (`collection.py:701-715`).
            counts.savepoints += 1;
            let mut savepoint = tx.begin().await?;
            match store::import_errors(&mut savepoint, &result.bundle_name, &files_parsed, &errors)
                .await
            {
                Ok(()) => savepoint.commit().await?,
                Err(err) => {
                    savepoint.rollback().await?;
                    println!(
                        "airflow-dagproc: import errors for {} failed: {err}",
                        result.relative
                    );
                }
            }
        } else {
            store::import_errors(&mut tx, &result.bundle_name, &files_parsed, &errors).await?;
        }
        let written_ids: HashSet<&str> = written.iter().map(|dag| dag.dag_id.as_str()).collect();
        let mut warning_rows: Vec<(String, Vec<(String, String)>)> =
            Vec::with_capacity(result.dags.len());
        for dag in &result.dags {
            if capture && !written_ids.contains(dag.dag_id.as_str()) {
                continue;
            }
            let mut warnings: Vec<(String, String)> = result
                .warnings
                .iter()
                .filter(|warning| warning.dag_id == dag.dag_id)
                .map(|warning| (warning.warning_type.clone(), warning.message.clone()))
                .collect();
            warnings.extend(
                duplicates
                    .iter()
                    .filter(|(dag_id, _)| dag_id == &dag.dag_id)
                    .map(|(_, message)| ("duplicate dag id".to_string(), message.clone())),
            );
            warning_rows.push((dag.dag_id.clone(), warnings));
        }
        if capture {
            counts.savepoints += 1;
            let mut savepoint = tx.begin().await?;
            match store::replace_warnings(&mut savepoint, &warning_rows).await {
                Ok(()) => savepoint.commit().await?,
                Err(err) => {
                    savepoint.rollback().await?;
                    println!(
                        "airflow-dagproc: dag warnings for {} failed: {err}",
                        result.relative
                    );
                }
            }
        } else {
            // Errors and warnings join the file's transaction: one commit per file, no implicit
            // transactions on the pool after it.
            store::replace_warnings(&mut tx, &warning_rows).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Write one Dag: its `dag` row, then its serialized document. Returns its tags.
    async fn write_one_dag(
        tx: &mut Transaction<'_, Postgres>,
        dag: &ParsedDag,
        result: &ParsedFile,
        config: &Config,
        has_import_errors: bool,
        active_runs: &HashMap<String, i64>,
    ) -> Result<Vec<String>, Error> {
        let row = airflow_dagrow::project(&dag.data).map_err(Error::DagRow)?;
        let dag_fileloc = dag.data["dag"]["fileloc"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| result.fileloc.clone());
        let dag_relative_loc = dag_relative(dag, result);
        // `dm.exceeds_max_non_backfill = num_active_runs >= dm.max_active_runs`
        // (`collection.py:834`); 3.4.1 counts only dags whose timetable `can_be_scheduled`
        // (`_RunInfo.calculate` returns 0 otherwise), which is false only for NullTimetable and
        // PartitionedAtRuntime (base default is true, including Once/Continuous/AssetTriggered).
        let active_runs = if row.timetable_can_be_scheduled {
            active_runs.get(&dag.dag_id).copied().unwrap_or(0)
        } else {
            0
        };
        let facts = airflow_dagrow::Facts {
            bundle_name: result.bundle_name.clone(),
            bundle_version: result.bundle_version.clone(),
            fileloc: dag_fileloc.clone(),
            relative_fileloc: Some(dag_relative_loc),
            last_parse_duration: result.duration,
            has_import_errors,
            exceeds_max_non_backfill: active_runs >= row.max_active_runs,
            is_paused_at_creation: config.dags_are_paused_at_creation,
            is_paused_upon_creation: dag.data["dag"]
                .get("is_paused_upon_creation")
                .and_then(Value::as_bool),
            next: None,
        };
        airflow_dagrow::upsert_dag(tx, &dag.dag_id, &row, &facts).await?;
        let tags: Vec<String> = dag.data["dag"]["tags"]
            .as_array()
            .map(|tags| {
                tags.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let write = airflow_serialized::DagWrite {
            dag_id: &dag.dag_id,
            bundle_name: &result.bundle_name,
            bundle_version: result.bundle_version.as_deref(),
            version_data: result.version_data.as_ref(),
            data: &dag.data,
            fileloc: &dag_fileloc,
            source_code: dag
                .source_code
                .as_deref()
                .or(result.source_code.as_deref())
                .unwrap_or(""),
            language: dag.language.as_deref().unwrap_or("python"),
            min_update_interval: config.min_serialized_update_interval,
        };
        match airflow_serialized::write_dag(tx, &write).await {
            Ok(_) => {}
            Err(err) => return Err(Error::Write(err)),
        }
        Ok(tags)
    }

    /// Record a file-level write failure (a bulk step, not one Dag) in its own transaction,
    /// after the failed one rolled back: the Dags keep their last good version and the failure
    /// is visible in the UI instead of only in the log.
    async fn write_file_import_error(
        pool: &PgPool,
        result: &ParsedFile,
        message: &str,
    ) -> Result<(), Error> {
        let mut tx = pool.begin().await?;
        let filename = result.relative.clone();
        store::import_errors(
            &mut tx,
            &result.bundle_name,
            std::slice::from_ref(&filename),
            &[(filename.clone(), message.to_string())],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Write one manifest per pool slot into the workdir, run the shards concurrently, and
    /// return each output file with the manifest index it belongs to, sorted by that index.
    async fn manifest_round(
        &mut self,
        name: &str,
        mode: &str,
        manifest: &[Value],
    ) -> Result<Vec<(usize, PathBuf)>, Error> {
        if manifest.is_empty() {
            return Ok(Vec::new());
        }
        let shard_count = self.workers.size().min(manifest.len()).max(1);
        // Processors can share a workdir (one per bundle on a host): each one has its own.
        let name = format!("{name}/{}", self.job_id);
        let name_dir = Path::new(&self.config.workdir).join(&name);
        // Keep the parent directory stable across rounds: Docker Desktop bind mounts can cache
        // a removed/recreated directory, so only rotate the per-round children inside it.
        ensure_private_dir(&name_dir)
            .map_err(|err| Error::Child(format!("{}: {err}", name_dir.display())))?;
        if let Ok(entries) = std::fs::read_dir(&name_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if entry.file_type().is_ok_and(|file_type| file_type.is_dir()) {
                    let _ = std::fs::remove_dir_all(&path);
                } else {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
        let round = self.workers.next_round();
        let round_dir = name_dir.join(round.to_string());
        ensure_private_dir(&round_dir)
            .map_err(|err| Error::Child(format!("{}: {err}", round_dir.display())))?;
        let per = manifest.len() / shard_count;
        let extra = manifest.len() % shard_count;
        let mut plans = Vec::with_capacity(shard_count);
        let mut offset = 0;
        for slot in 0..shard_count {
            let end = offset + per + usize::from(slot < extra);
            let host_out = round_dir.join(slot.to_string());
            ensure_private_dir(&host_out)
                .map_err(|err| Error::Child(format!("{}: {err}", host_out.display())))?;
            let host_manifest = round_dir.join(format!("{slot}-manifest.json"));
            if std::fs::symlink_metadata(&host_manifest)
                .is_ok_and(|meta| meta.file_type().is_symlink())
            {
                return Err(Error::Child(format!(
                    "{} is a symlink",
                    host_manifest.display()
                )));
            }
            std::fs::write(
                &host_manifest,
                serde_json::to_vec(&manifest[offset..end])
                    .map_err(|err| Error::Json(err.to_string()))?,
            )
            .map_err(|err| Error::Child(format!("{}: {err}", host_manifest.display())))?;
            let child_manifest = format!(
                "{}/{name}/{round}/{slot}-manifest.json",
                self.config.child_work
            );
            let child_out = format!("{}/{name}/{round}/{slot}", self.config.child_work);
            // Per-file timeout runs in the worker; this is only the batch safety net.
            let guard_secs = self.config.child_timeout.max(1.0) * (end - offset) as f64 + 30.0;
            plans.push(ShardPlan {
                offset,
                host_out,
                guard: std::time::Duration::from_secs_f64(guard_secs),
                request: json!({
                    "mode": mode,
                    "id": slot,
                    "manifest": child_manifest,
                    "out_dir": child_out,
                    "timeout": self.config.child_timeout,
                    "guard": guard_secs,
                }),
            });
            offset = end;
        }
        let worker = self.workers.ensure().await?;
        let started = std::time::Instant::now();
        // A child that user code killed or hung fails its own files only: the callbacks are
        // already claimed, so the round goes on and keeps what the other children wrote.
        for plan in &plans {
            if let Err(message) = worker.send(&plan.request).await {
                println!("airflow-dagproc: {mode}: {message}");
            }
        }
        // The shards run side by side. The worker ends a shard past its own guard, so this one
        // only fires when the worker itself is stuck.
        let guard = plans
            .iter()
            .map(|plan| plan.guard)
            .max()
            .unwrap_or_default()
            + Duration::from_secs(5);
        let mut answered = 0;
        while answered < plans.len() {
            match self.workers.receive_until(mode, started, guard).await {
                Ok(reply) => {
                    answered += 1;
                    if reply.get("ok").and_then(Value::as_bool) == Some(false) {
                        println!("airflow-dagproc: {mode}: {}", reply_error(&reply));
                    }
                    // Its callbacks are claimed already, so this line is all that is left of them.
                    let failures = reply.get("failures").and_then(Value::as_u64).unwrap_or(0);
                    if failures > 0 {
                        let worker = self.workers.worker.as_ref();
                        let tail = worker.map(Worker::stderr_suffix).unwrap_or_default();
                        println!(
                            "airflow-dagproc: {mode}: {failures} child(ren) exited non-zero{tail}"
                        );
                    }
                }
                Err(err) => {
                    println!("airflow-dagproc: {err}");
                    // A dead or stuck worker is replaced; the outputs already written are kept.
                    self.workers.reset().await;
                    break;
                }
            }
        }
        if answered > 0 {
            self.workers.after_requests(answered as u64).await;
        }
        let mut outputs: Vec<(usize, PathBuf)> = Vec::new();
        for plan in &plans {
            let entries = std::fs::read_dir(&plan.host_out)
                .map_err(|err| Error::Child(format!("{}: {err}", plan.host_out.display())))?;
            for entry in entries {
                let entry = entry
                    .map_err(|err| Error::Child(format!("{}: {err}", plan.host_out.display())))?;
                if !entry.file_type().is_ok_and(|file_type| file_type.is_file()) {
                    continue;
                }
                let path = entry.path();
                if path.extension().is_none_or(|extension| extension != "json") {
                    continue;
                }
                let local: usize = path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .and_then(|stem| stem.parse().ok())
                    .ok_or_else(|| Error::Child(format!("unexpected output {}", path.display())))?;
                outputs.push((plan.offset + local, path));
            }
        }
        outputs.sort_by_key(|(index, _)| *index);
        Ok(outputs)
    }

    /// One pass per loop; incremental passes chunk periodic work and wake on priority NOTIFY.
    pub async fn run(&mut self, max_runs: Option<u32>) -> Result<(), Error> {
        let mut runs = 0;
        if !self.config.incremental {
            loop {
                let _ = self.pass().await?;
                runs += 1;
                if max_runs.is_some_and(|max| runs >= max) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_secs_f64(
                    self.config.refresh_interval.max(0.1),
                ))
                .await;
            }
            return self.complete().await;
        }
        loop {
            let started = std::time::Instant::now();
            let outcome = self.pass().await?;
            runs += 1;
            if max_runs.is_some_and(|max| runs >= max) {
                break;
            }
            if outcome.periodic_pending {
                continue;
            }
            let elapsed = started.elapsed().as_secs_f64();
            let wait = POLL_INTERVAL - elapsed;
            if wait > 0.0 {
                self.wait_for_priority(Duration::from_secs_f64(wait)).await;
            }
        }
        self.complete().await
    }
}

fn child_output(path: &Path) -> Result<Value, String> {
    let text = std::fs::read_to_string(path).map_err(|err| err.to_string())?;
    serde_json::from_str(&text).map_err(|err| format!("{}: {err}", path.display()))
}

fn next_run_from_child(next: Option<&Value>) -> Result<Option<airflow_dagrow::NextRun>, Error> {
    let Some(next) = next.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let field = |name: &str| next.get(name).and_then(Value::as_str);
    let date = |name: &str| -> Result<Option<chrono::DateTime<chrono::Utc>>, Error> {
        match field(name) {
            None => Ok(None),
            Some(text) => parse_child_date(text)
                .map(Some)
                .ok_or_else(|| Error::Json(format!("invalid {name} timestamp {text:?}"))),
        }
    };
    Ok(Some(airflow_dagrow::NextRun {
        logical_date: date("next_dagrun")?,
        data_interval_start: date("next_dagrun_data_interval_start")?,
        data_interval_end: date("next_dagrun_data_interval_end")?,
        create_after: date("next_dagrun_create_after")?,
        partition_key: field("next_dagrun_partition_key").map(str::to_owned),
        partition_date: date("next_dagrun_partition_date")?,
    }))
}

fn parse_child_date(text: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(text)
        .map(|value| value.with_timezone(&chrono::Utc))
        .ok()
        .or_else(|| text.parse().ok())
}

pub async fn run(max_runs: Option<u32>, bundle_names: Vec<String>) -> Result<(), Error> {
    let mut config = Config::from_env()?;
    config.max_runs = max_runs;
    config.bundle_names = bundle_names;
    // As `DagFileProcessorManager.register_exit_signals`. Without a handler a container's PID 1
    // ignores SIGTERM until it is killed.
    let signals = |kind| {
        tokio::signal::unix::signal(kind)
            .map_err(|err| Error::Config(format!("cannot handle signals: {err}")))
    };
    let mut terminate = signals(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = signals(tokio::signal::unix::SignalKind::interrupt())?;
    let mut processor = DagProcessor::start(config).await?;
    let finished = tokio::select! {
        result = processor.run(max_runs) => Some(result),
        _ = terminate.recv() => None,
        _ = interrupt.recv() => None,
    };
    match finished {
        Some(result) => result,
        // Dropping the pass kills its parsing process groups; the job still ends as `success`.
        None => processor.complete().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FAKE_WORKER: &str = r#"#!/bin/sh
counter="$1"
echo spawn >> "$counter"
printf '{"ok":true,"ready":true}\n' 
while IFS= read -r line; do
  case "$line" in
    *'"mode":"shutdown"'*) exit 0 ;;
    *'"mode":"crash"'*) exit 7 ;;
    *'"mode":"hang"'*) exec sleep 30 ;;
    *'"mode":"fail"'*) printf '{"ok":false,"error":"boom"}\n' ;;
    *) printf '{"ok":true,"failures":0,"pid":%s}\n' "$$" ;;
  esac
done
"#;

    fn scratch(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "airflow-dagproc-test-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("scratch root");
        root
    }

    fn config(child: Vec<String>, child_timeout: f64) -> Config {
        Config {
            child,
            workdir: String::new(),
            child_work: String::new(),
            child_timeout,
            min_file_process_interval: 0.0,
            refresh_interval: 0.0,
            min_serialized_update_interval: None,
            max_callbacks_per_loop: 20,
            dags_are_paused_at_creation: true,
            parsing_processes: 1,
            pool_recycle_requests: 0,
            max_runs: None,
            incremental: true,
            dag_discovery_safe_mode: true,
            ignore_syntax: IgnoreSyntax::Glob,
            custom_might_contain_dag: false,
            stale_dag_threshold: 50.0,
            parsing_cleanup_interval: 60.0,
            bundle_initialize_timeout: 5.0,
            bundle_refresh_timeout: 5.0,
            bundle_refresh_check_interval: 0.0,
            bundle_root_map: Vec::new(),
            bundle_names: Vec::new(),
        }
    }

    fn pool_config(root: &Path, child_timeout: f64) -> Config {
        let script = root.join("worker.sh");
        std::fs::write(&script, FAKE_WORKER).expect("fake worker");
        config(
            vec![
                "sh".to_string(),
                script.to_string_lossy().to_string(),
                root.join("spawns").to_string_lossy().to_string(),
            ],
            child_timeout,
        )
    }

    fn spawns(root: &Path) -> usize {
        std::fs::read_to_string(root.join("spawns"))
            .map(|text| text.lines().count())
            .unwrap_or(0)
    }

    /// One reply per request: the file path echoed back. `slow` sleeps, `crash` exits the worker
    /// once (the retry succeeds), `always-crash` exits on every try.
    const STREAM_WORKER: &str = r#"#!/bin/sh
dir=$(dirname "$0")
printf '{"ok":true,"ready":true}\n' 
while IFS= read -r line; do
  case "$line" in
    *'"mode":"shutdown"'*) exit 0 ;;
  esac
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  file=$(printf '%s\n' "$line" | sed -n 's/.*"file":"\([^"]*\)".*/\1/p')
  relative=${file##*/}
  # One subshell per request, like the fork children: `kill $$` is the parent dying.
  (
    case "$relative" in
      slow.py) sleep 0.5 ;;
      always-crash.py) kill -9 $$; exit ;;
      crash.py)
        marker="$dir/crashed.$relative"
        if [ ! -e "$marker" ]; then : > "$marker"; kill -9 $$; exit; fi ;;
    esac
    printf '{"id":%s,"ok":true,"result":{"fileloc":"%s","relative":"%s","bundle_name":"b"}}\n' "$id" "$file" "$relative"
  ) &
done
"#;

    const CAPTURE_WORKER: &str = r#"#!/bin/sh
capture="$1"
printf '{"ok":true,"ready":true}\n'
while IFS= read -r line; do
  root=$(printf '%s\n' "$line" | sed -n 's/.*"root":"\([^"]*\)".*/\1/p')
  printf '%s\n' "$root" >> "$capture"
  printf '{"ok":true,"result":[{"file":"a.py","definitions":["a.py"]}]}\n'
done
"#;

    fn stream_config(root: &Path, slots: usize) -> Config {
        let script = root.join("stream-worker.sh");
        std::fs::write(&script, STREAM_WORKER).expect("fake stream worker");
        let mut config = config(
            vec!["sh".to_string(), script.to_string_lossy().to_string()],
            5.0,
        );
        config.parsing_processes = slots;
        config
    }

    fn parse_processor_with(config: Config) -> DagProcessor {
        parse_processor_with_pool(
            config,
            PgPool::connect_lazy("postgres://localhost:1/airflow").expect("lazy pool"),
        )
    }

    /// `dag-processor -B a` and `-B b` on one host share the default workdir: the round of one
    /// must not remove the files of the other, whose callbacks are already claimed.
    #[tokio::test]
    async fn processors_sharing_a_workdir_keep_each_others_files() {
        let root = scratch("shared-workdir");
        let worker = root.join("worker.sh");
        std::fs::write(
            &worker,
            r#"printf '{"ok":true,"ready":true}\n'
while IFS= read -r line; do
  case "$line" in *'"mode":"shutdown"'*) exit 0 ;; esac
  out=$(printf '%s' "$line" | sed 's/.*"out_dir":"\([^"]*\)".*/\1/')
  manifest=$(printf '%s' "$line" | sed 's/.*"manifest":"\([^"]*\)".*/\1/')
  sleep 1
  cp "$manifest" "$out/0.json"
  printf '{"ok":true}\n'
done
"#,
        )
        .expect("worker");
        let processor = |job_id| {
            let mut settings = config(
                vec!["sh".to_string(), worker.to_string_lossy().to_string()],
                5.0,
            );
            settings.workdir = root.to_string_lossy().to_string();
            settings.child_work = settings.workdir.clone();
            let pool = PgPool::connect_lazy("postgres://unused@localhost/unused").expect("pool");
            let mut processor = parse_processor_with_pool(settings, pool);
            processor.job_id = job_id;
            processor
        };
        let (mut first, mut second) = (processor(1), processor(2));
        let (mine, theirs) = ([json!("first")], [json!("second")]);
        let late = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            second
                .manifest_round("callbacks", "callbacks", &theirs)
                .await
        };
        let (first_out, second_out) =
            tokio::join!(first.manifest_round("callbacks", "callbacks", &mine), late);
        for (outputs, expected) in [(first_out, &mine), (second_out, &theirs)] {
            let outputs = outputs.expect("round");
            let read = std::fs::read_to_string(&outputs[0].1).expect("output");
            assert_eq!(read, serde_json::to_string(expected).expect("json"));
        }
        first.workers.shutdown().await;
        second.workers.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    fn parse_processor_with_pool(config: Config, pool: PgPool) -> DagProcessor {
        let workers = WarmPool::new(&config);
        let bundles = crate::bundles::BundleRefreshes::new(
            config.child.clone(),
            Duration::from_secs(5),
            Duration::from_secs(5),
            300.0,
            0.0,
        );
        let pool: &'static PgPool = Box::leak(Box::new(pool));
        DagProcessor {
            pool,
            job_id: 0,
            config,
            parsed: HashMap::new(),
            heartbeat_task: None,
            workers,
            inventories: HashMap::new(),
            inventory_roots: HashMap::new(),
            python_listings: HashMap::new(),
            listing_failures: HashMap::new(),
            live_files: HashMap::new(),
            walks: HashMap::new(),
            scan_errors: HashMap::new(),
            specs_failure: None,
            specs: None,
            specs_checked: None,
            last_cleanup: None,
            listener: None,
            write_retries: WriteRetries::default(),
            bundles,
        }
    }

    #[tokio::test]
    async fn scan_python_bundle_sends_the_container_root_to_the_child() {
        let root = scratch("scan-python-root");
        let capture = root.join("capture.txt");
        let host_root = root.join("host");
        std::fs::create_dir_all(&host_root).unwrap();
        std::fs::write(host_root.join("a.py"), "from airflow import DAG\n").unwrap();
        let script = root.join("capture-worker.sh");
        std::fs::write(&script, CAPTURE_WORKER).unwrap();
        let mut cfg = config(
            vec![
                "sh".to_string(),
                script.to_string_lossy().to_string(),
                capture.to_string_lossy().to_string(),
            ],
            5.0,
        );
        cfg.custom_might_contain_dag = true;
        cfg.bundle_root_map = vec![(
            "/container/root".to_string(),
            host_root.to_string_lossy().to_string(),
        )];
        let mut processor = parse_processor_with(cfg);
        // One call with custom importers (list_definitions mode) ...
        let mut spec = airflow_bundle::BundleSpec {
            name: "b1".to_string(),
            classpath: "x".to_string(),
            kwargs: json!({}),
            path: "/container/root".to_string(),
            custom_importers: true,
            refresh_interval: None,
            supports_versioning: false,
        };
        let files = processor
            .scan_python_bundle(&spec, "/container/root", &host_root)
            .await
            .expect("listing");
        assert_eq!(files.len(), 1);
        // ... and one without (discover / might_contain_dag mode).
        spec.name = "b2".to_string();
        spec.custom_importers = false;
        let files = processor
            .scan_python_bundle(&spec, "/container/root", &host_root)
            .await
            .expect("listing");
        assert_eq!(files.len(), 1);
        let captured = std::fs::read_to_string(&capture).expect("capture");
        let lines: Vec<&str> = captured.lines().collect();
        assert_eq!(lines.len(), 2, "both modes must ask the child: {captured}");
        for line in lines {
            assert_eq!(
                line, "/container/root",
                "the child must receive the container-side root, not the host-mapped one"
            );
        }
    }

    fn test_job(index: usize, relative: &str) -> (usize, Value) {
        (
            index,
            json!({
                "mode": "parse",
                "file": format!("/b/{relative}"),
                "bundle_path": "/b",
                "bundle_name": "b",
                "serializer": "rust",
            }),
        )
    }

    #[tokio::test]
    async fn a_parse_round_keeps_the_manifest_index_on_one_shared_queue() {
        let root = scratch("parse-round");
        let config = stream_config(&root, 2);
        let mut pool = WarmPool::new(&config);
        let jobs: Vec<(usize, Value)> = (0..12)
            .map(|index| test_job(index, if index == 3 { "slow.py" } else { "fast.py" }))
            .collect();
        let mut round = pool
            .start_round("parse", jobs, Duration::from_secs(30))
            .await
            .expect("round");
        let mut replies = Vec::new();
        while let Some((index, reply)) = round.next().await {
            round.dispatch().await;
            replies.push((index, reply));
        }
        let (leftovers, fatal) = round.finish(&mut pool).await;
        assert!(leftovers.is_empty());
        assert!(fatal.is_none());
        let mut indexes: Vec<usize> = replies.iter().map(|(index, _)| *index).collect();
        assert_eq!(replies.len(), 12);
        indexes.sort_unstable();
        assert_eq!(indexes, (0..12).collect::<Vec<_>>());
        // The slow file only occupies its own slot: the other one finishes everything else.
        assert_eq!(replies.last().map(|(index, _)| *index), Some(3));
        assert!(replies.iter().all(|(_, reply)| reply.is_ok()));
        pool.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_crashed_worker_is_replaced_and_the_rest_is_still_parsed() {
        let root = scratch("parse-crash");
        let config = stream_config(&root, 2);
        let mut pool = WarmPool::new(&config);
        let names = ["fast.py", "crash.py", "fast.py", "fast.py", "fast.py"];
        let jobs: Vec<(usize, Value)> = names
            .iter()
            .enumerate()
            .map(|(index, name)| test_job(index, name))
            .collect();
        let mut round = pool
            .start_round("parse", jobs, Duration::from_secs(30))
            .await
            .expect("round");
        let mut replies = Vec::new();
        while let Some((index, reply)) = round.next().await {
            round.dispatch().await;
            replies.push((index, reply));
        }
        let (leftovers, fatal) = round.finish(&mut pool).await;
        assert!(leftovers.is_empty());
        assert!(fatal.is_none());
        assert_eq!(replies.len(), 5);
        // The worker died once and the files then in flight were parsed by its replacement.
        assert!(
            replies.iter().all(|(_, reply)| reply.is_ok()),
            "{replies:?}"
        );
        assert!(pool.worker.is_some());
        pool.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_file_that_kills_a_second_worker_gets_the_error() {
        let root = scratch("parse-double-crash");
        let config = stream_config(&root, 2);
        let mut pool = WarmPool::new(&config);
        let jobs: Vec<(usize, Value)> = (0..4)
            .map(|index| {
                test_job(
                    index,
                    if index == 1 {
                        "always-crash.py"
                    } else {
                        "fast.py"
                    },
                )
            })
            .collect();
        let mut round = pool
            .start_round("parse", jobs, Duration::from_secs(30))
            .await
            .expect("round");
        let mut replies = Vec::new();
        while let Some((index, reply)) = round.next().await {
            round.dispatch().await;
            replies.push((index, reply));
        }
        let (leftovers, fatal) = round.finish(&mut pool).await;
        assert!(leftovers.is_empty());
        assert!(fatal.is_none());
        assert_eq!(replies.len(), 4);
        // The file that kills the worker is blamed, not a neighbour that was in flight with it.
        let failed: Vec<usize> = replies
            .iter()
            .filter(|(_, reply)| reply.is_err())
            .map(|(index, _)| *index)
            .collect();
        assert_eq!(failed, [1]);
        pool.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_worker_that_never_starts_writes_nothing() {
        let root = scratch("parse-no-worker");
        let mut config = config(vec!["/nonexistent/dagproc-child".to_string()], 5.0);
        config.workdir = root.to_string_lossy().to_string();
        config.child_work = root.to_string_lossy().to_string();
        let mut processor = parse_processor_with(config);
        // The lazy pool would fail every write: a Child error proves nothing was persisted.
        let err = processor
            .parse_batch(&[(String::new(), String::new(), String::new())], "parse")
            .await
            .expect_err("no worker can start");
        assert!(matches!(err, Error::Child(_)), "{err:?}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_worker_that_dies_at_start_is_fatal() {
        let root = scratch("parse-dying-worker");
        let script = root.join("dying-worker.sh");
        std::fs::write(&script, "#!/bin/sh\nexit 1\n").expect("dying worker");
        let config = config(
            vec!["sh".to_string(), script.to_string_lossy().to_string()],
            5.0,
        );
        let mut pool = WarmPool::new(&config);
        let err = pool
            .ensure()
            .await
            .err()
            .expect("a worker that exits at once cannot start");
        assert!(err.to_string().contains("before it was ready"), "{err}");
        let err = pool
            .start_round(
                "parse",
                vec![test_job(0, "fast.py")],
                Duration::from_secs(30),
            )
            .await
            .err()
            .expect("the round cannot start");
        assert!(matches!(err, Error::Child(_)), "{err:?}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_priority_file_is_promoted_or_parsed_again() {
        let root = scratch("priority-placement");
        let config = stream_config(&root, 1);
        let mut pool = WarmPool::new(&config);
        let jobs = vec![
            test_job(0, "a.py"),
            test_job(1, "b.py"),
            test_job(2, "c.py"),
        ];
        let mut round = pool
            .start_round("parse", jobs, Duration::from_secs(30))
            .await
            .expect("round");
        // The only slot is parsing a.py; b.py and c.py are queued.
        assert!(round.in_flight("/b/a.py"));
        assert!(round.promote("/b/c.py"));
        assert_eq!(
            job_file(&round.pending.front().expect("queued").1),
            "/b/c.py"
        );
        // A file being parsed right now is not promoted: it is queued once more instead,
        // because it may have changed after it was read.
        assert!(!round.promote("/b/a.py"));
        assert!(round.in_flight("/b/a.py"));
        while round.next().await.is_some() {
            round.dispatch().await;
        }
        round.finish(&mut pool).await;
        pool.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_child_error_keeps_the_real_cause() {
        let reply = json!({
            "ok": true,
            "result": {"fileloc": "/b/f.py", "error": "Traceback (most recent call last):\n  boom"},
        });
        let err = child_file(reply).expect_err("the child failed");
        assert!(err.to_string().contains("Traceback"), "{err}");
        let failed = failed_file("b", "/b", "f.py", err.to_string());
        assert!(failed.import_errors["f.py"].contains("Traceback"));
    }

    fn parsed_file(relative: &str, dags: Vec<ParsedDag>) -> ParsedFile {
        ParsedFile {
            fileloc: format!("/b/{relative}"),
            relative: relative.to_string(),
            bundle_name: "b".to_string(),
            bundle_version: None,
            version_data: None,
            source_code: None,
            parsed_definitions: Vec::new(),
            dags,
            import_errors: HashMap::new(),
            duration: None,
            warnings: Vec::new(),
        }
    }

    fn parsed_dag(dag_id: &str, data: Value, ir: Option<Value>) -> ParsedDag {
        ParsedDag {
            dag_id: dag_id.to_string(),
            data,
            ir,
            source_code: None,
            language: None,
        }
    }

    #[test]
    fn the_fallback_writes_the_dag_it_can_produce() {
        let mut result = parsed_file(
            "f10.py",
            vec![parsed_dag(
                "dag10",
                Value::Null,
                Some(json!({"k": "bogus"})),
            )],
        );
        let (failed, _) = rust_serialize_dags(&mut result);
        assert_eq!(failed, ["dag10"]);
        let fallback = parsed_file(
            "f10.py",
            vec![parsed_dag("dag10", json!({"fallback": true}), None)],
        );
        apply_fallback(&mut result, &fallback, &failed, "expected dag IR");
        assert_eq!(result.dags[0].data, json!({"fallback": true}));
        assert!(result.import_errors.is_empty());
    }

    #[test]
    fn a_dag_the_fallback_cannot_produce_leaves_an_import_error() {
        let mut result = parsed_file(
            "f10.py",
            vec![parsed_dag(
                "dag10",
                Value::Null,
                Some(json!({"k": "bogus"})),
            )],
        );
        let (failed, _) = rust_serialize_dags(&mut result);
        apply_fallback(
            &mut result,
            &parsed_file("f10.py", Vec::new()),
            &failed,
            "expected dag IR",
        );
        assert!(result.dags.is_empty());
        let message = result.import_errors.get("f10.py").expect("import error");
        assert!(message.contains("dag10"), "{message}");
    }

    /// `/tmp/airflow-dagproc` is shared: a planted symlink or a world-writable directory would let
    /// another local user swap the manifests and result files the manager trusts.
    #[test]
    fn bundle_root_map_uses_the_longest_prefix_on_a_path_boundary() {
        let mut config = config(Vec::new(), 5.0);
        config.bundle_root_map = vec![
            ("/opt/airflow/dags".to_string(), "/host/dags".to_string()),
            ("/opt".to_string(), "/host/opt".to_string()),
        ];
        assert_eq!(
            config.local_root("/opt/airflow/dags/sub/a.py"),
            PathBuf::from("/host/dags/sub/a.py")
        );
        assert_eq!(
            config.local_root("/opt/airflow/dags-other/a.py"),
            PathBuf::from("/host/opt/airflow/dags-other/a.py")
        );
        assert_eq!(config.local_root("/tmp/x.py"), PathBuf::from("/tmp/x.py"));
    }

    #[test]
    fn only_non_default_might_contain_dag_callables_use_python_discovery() {
        assert!(!custom_might_contain_dag(None));
        assert!(!custom_might_contain_dag(Some("")));
        assert!(!custom_might_contain_dag(Some(
            "airflow.utils.file.might_contain_dag_via_default_heuristic"
        )));
        assert!(!custom_might_contain_dag(Some(
            "airflow.sdk._shared.module_loading.dag_file.might_contain_dag_via_default_heuristic"
        )));
        assert!(custom_might_contain_dag(Some(
            "my_plugins.discovery.only_wrapper_dags"
        )));
    }

    #[test]
    fn custom_discovery_candidates_get_rust_stat_metadata() {
        let root = scratch("custom-candidates");
        std::fs::write(root.join("one.py"), "print('x')\n").expect("write");
        std::fs::write(root.join("two.py"), "print('y')\n").expect("write");
        let files = stat_listed(
            &root,
            &[
                ListedUnit {
                    relative: "one.py".to_string(),
                    definitions: vec![],
                },
                ListedUnit {
                    relative: "missing.py".to_string(),
                    definitions: vec![],
                },
                ListedUnit {
                    relative: "two.py".to_string(),
                    definitions: vec![],
                },
            ],
        )
        .expect("stat candidates");
        assert_eq!(
            files
                .iter()
                .map(|file| file.relative.as_str())
                .collect::<Vec<_>>(),
            vec!["one.py", "two.py"]
        );
        assert!(files.iter().all(|file| file.stamp.size > 0));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn an_unreadable_file_snapshot_keeps_the_stamp_without_a_hash() {
        if current_uid() == 0 {
            return;
        }
        use std::os::unix::fs::PermissionsExt;

        let root = scratch("snapshot-unreadable");
        let path = root.join("locked.py");
        std::fs::write(&path, "from airflow import DAG\n").expect("write");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).expect("chmod");
        let snapshot = snapshot_file(&path).expect("snapshot still has the stat");
        assert!(snapshot.hash.is_none());
        assert_eq!(snapshot.stamp.size, 24);
        assert!(current_hash(&path).is_none());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("restore");
        let readable = snapshot_file(&path).expect("snapshot after restore");
        assert!(readable.hash.is_some());
        let _ = std::fs::remove_dir_all(&root);
    }

    fn current_uid() -> u32 {
        let output = std::process::Command::new("id")
            .arg("-u")
            .output()
            .expect("id -u");
        String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse()
            .unwrap_or(0)
    }

    #[test]
    fn parse_units_resolve_zip_members_to_the_archive() {
        let root = scratch("parse-unit");
        std::fs::write(root.join("archive.zip"), b"zip").expect("archive");
        std::fs::write(root.join("plain.py"), b"x").expect("plain");
        assert_eq!(
            parse_unit_for(&root, "archive.zip/sub/dag.py"),
            "archive.zip"
        );
        assert_eq!(parse_unit_for(&root, "plain.py"), "plain.py");
        assert_eq!(parse_unit_for(&root, "missing.py"), "missing.py");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn observed_names_keep_zip_member_definition_locations() {
        let files = vec![
            DiscoveredFile {
                path: PathBuf::from("/b/archive.zip"),
                relative: "archive.zip".to_string(),
                stamp: FileStamp {
                    size: 1,
                    mtime_secs: 0,
                    mtime_nanos: 0,
                    ctime_secs: 0,
                    ctime_nanos: 0,
                    inode: 1,
                },
                definitions: vec![
                    "archive.zip/good.py".to_string(),
                    "archive.zip/good.py".to_string(),
                ],
            },
            DiscoveredFile {
                path: PathBuf::from("/b/plain.py"),
                relative: "plain.py".to_string(),
                stamp: FileStamp {
                    size: 1,
                    mtime_secs: 0,
                    mtime_nanos: 0,
                    ctime_secs: 0,
                    ctime_nanos: 0,
                    inode: 2,
                },
                definitions: vec!["plain.py".to_string()],
            },
        ];
        assert_eq!(
            observed_names(&files),
            vec!["archive.zip", "archive.zip/good.py", "plain.py"]
        );
    }

    #[test]
    fn the_work_directory_is_private_and_never_a_symlink() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let root = scratch("workdir");
        let work = root.join("work");
        ensure_private_dir(&work).expect("a fresh directory is accepted");
        assert_eq!(
            std::fs::metadata(&work)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        let open = root.join("open");
        std::fs::create_dir_all(&open).expect("dir");
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).expect("mode");
        ensure_private_dir(&open).expect("a writable directory is tightened");
        assert_eq!(
            std::fs::metadata(&open)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        let link = root.join("link");
        symlink(&work, &link).expect("symlink");
        assert!(ensure_private_dir(&link).is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn warm_pool_reuses_one_worker_across_requests() {
        let root = scratch("pool-reuse");
        let config = pool_config(&root, 5.0);
        let mut pool = WarmPool::new(&config);
        let first = pool
            .call("ping", json!({"mode": "ping"}))
            .await
            .expect("first request");
        let second = pool
            .call("ping", json!({"mode": "ping"}))
            .await
            .expect("second request");
        assert_eq!(first["pid"], second["pid"]);
        assert_eq!(spawns(&root), 1);
        pool.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A hung DAG must not stop the manager, and a crashed/timed-out worker must be replaced for
    /// the next manifest instead of staying wedged in its slot.
    #[tokio::test]
    async fn warm_pool_restarts_after_crash_and_timeout() {
        let root = scratch("pool-restart");
        let config = pool_config(&root, 0.2);
        let mut pool = WarmPool::new(&config);
        let crashed = pool.call("crash", json!({"mode": "crash"})).await;
        assert!(matches!(crashed, Err(Error::Child(_))), "{crashed:?}");
        let ok = pool
            .call("ping", json!({"mode": "ping"}))
            .await
            .expect("restarted after crash");
        assert!(ok["pid"].is_number());
        assert_eq!(spawns(&root), 2);

        let started = std::time::Instant::now();
        let timed_out = pool.call("hang", json!({"mode": "hang"})).await;
        assert!(
            matches!(&timed_out, Err(Error::Child(message)) if message.contains("killed after")),
            "{timed_out:?}"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        let ok = pool
            .call("ping", json!({"mode": "ping"}))
            .await
            .expect("restarted after timeout");
        assert!(ok["pid"].is_number());
        assert_eq!(spawns(&root), 3);
        pool.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn warm_pool_recycles_a_slot_after_the_request_limit() {
        let root = scratch("pool-recycle");
        let mut config = pool_config(&root, 5.0);
        config.pool_recycle_requests = 2;
        let mut pool = WarmPool::new(&config);
        let first = pool
            .call("ping", json!({"mode": "ping"}))
            .await
            .expect("first request");
        let second = pool
            .call("ping", json!({"mode": "ping"}))
            .await
            .expect("second request");
        assert_eq!(first["pid"], second["pid"]);
        assert_eq!(spawns(&root), 1);
        let third = pool
            .call("ping", json!({"mode": "ping"}))
            .await
            .expect("third request");
        assert_ne!(second["pid"], third["pid"]);
        assert_eq!(spawns(&root), 2);
        pool.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    // ---- Database tests, ignored by default: AIRFLOW_DAGPROC_DSN is a PostgreSQL server (never
    // the Airflow installation DSN). Run them with `--ignored --test-threads=1`: every test
    // creates and drops its own database through `ScratchDatabase`. ----

    use airflow_db::scratch::ScratchDatabase;

    async fn scratch_database() -> ScratchDatabase {
        let dsn = std::env::var("AIRFLOW_DAGPROC_DSN").expect(
            "AIRFLOW_DAGPROC_DSN (a PostgreSQL server, never the Airflow installation DSN)",
        );
        ScratchDatabase::migrated(&dsn).await
    }

    fn fixture_dags(count: usize) -> Vec<(String, Value)> {
        let entries: Vec<Value> = serde_json::from_str(include_str!(
            "../../airflow-dagrow/tests/fixtures/serialized.json"
        ))
        .expect("serialized fixture");
        entries
            .into_iter()
            .take(count)
            .map(|entry| {
                let dag_id = entry["dag_id"].as_str().expect("dag id").to_string();
                let mut data = entry["data"].clone();
                data["dag"]["fileloc"] = json!("/dags/fixture.py");
                data["dag"]["relative_fileloc"] = json!("fixture.py");
                (dag_id, data)
            })
            .collect()
    }

    fn fixture_file(count: usize) -> ParsedFile {
        file_from(fixture_dags(count))
    }

    fn file_from(dags: Vec<(String, Value)>) -> ParsedFile {
        ParsedFile {
            fileloc: "/dags/fixture.py".to_string(),
            relative: "fixture.py".to_string(),
            bundle_name: "dags-folder".to_string(),
            bundle_version: None,
            version_data: None,
            source_code: Some("print('fixture')\n".to_string()),
            parsed_definitions: Vec::new(),
            dags: dags
                .into_iter()
                .map(|(dag_id, data)| ParsedDag {
                    dag_id,
                    data,
                    ir: None,
                    source_code: None,
                    language: None,
                })
                .collect(),
            import_errors: HashMap::new(),
            duration: Some(0.1),
            warnings: Vec::new(),
        }
    }

    /// Whole fixture documents chosen by dag id, with the file coordinates of this file.
    fn fixture_named(ids: &[&str]) -> Vec<(String, Value)> {
        let entries: Vec<Value> = serde_json::from_str(include_str!(
            "../../airflow-dagrow/tests/fixtures/serialized.json"
        ))
        .expect("serialized fixture");
        ids.iter()
            .map(|id| {
                let entry = entries
                    .iter()
                    .find(|entry| entry["dag_id"].as_str() == Some(*id))
                    .unwrap_or_else(|| panic!("fixture dag {id}"));
                let mut data = entry["data"].clone();
                data["dag"]["fileloc"] = json!("/dags/fixture.py");
                data["dag"]["relative_fileloc"] = json!("fixture.py");
                ((*id).to_string(), data)
            })
            .collect()
    }

    async fn seed_bundles(pool: &PgPool) {
        sqlx::query(
            "insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') \
             on conflict do nothing",
        )
        .execute(pool)
        .await
        .expect("bundle");
    }

    async fn install_trigger(pool: &PgPool, sql: &str) {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_string()))
            .execute(pool)
            .await
            .expect("trigger");
    }

    /// The `dag` write of one Dag fails with `code` (a constraint violation by default).
    async fn fail_dag_writes(pool: &PgPool, dag_id: &str, code: &str) {
        install_trigger(
            pool,
            &format!(
                r#"
                create or replace function dpe_fail_dag() returns trigger language plpgsql as $$
                begin
                    if new.dag_id = '{dag_id}' then
                        raise exception 'fixture: cannot write dag %', new.dag_id
                            using errcode = '{code}';
                    end if;
                    return new;
                end $$;
                create trigger dpe_fail_dag before insert or update on dag
                    for each row execute function dpe_fail_dag();
                "#
            ),
        )
        .await;
    }

    async fn drop_dag_trigger(pool: &PgPool) {
        sqlx::query("drop trigger dpe_fail_dag on dag")
            .execute(pool)
            .await
            .expect("drop trigger");
    }

    /// The serialized write of one Dag fails after its `dag` row was written.
    async fn fail_serialized_writes(pool: &PgPool, dag_id: &str) {
        install_trigger(
            pool,
            &format!(
                r#"
                create or replace function dpe_fail_serialized() returns trigger language plpgsql as $$
                begin
                    if new.dag_id = '{dag_id}' then
                        raise exception 'fixture: cannot write serialized dag %', new.dag_id
                            using errcode = '23514';
                    end if;
                    return new;
                end $$;
                create trigger dpe_fail_serialized before insert or update on serialized_dag
                    for each row execute function dpe_fail_serialized();
                "#
            ),
        )
        .await;
    }

    /// The first `dag` write raises a deadlock; the sequence survives the rollback, so the second
    /// attempt passes. `always` keeps raising instead.
    async fn deadlock_writes(pool: &PgPool, always: bool) {
        let condition = if always {
            "true".to_string()
        } else {
            "nextval('dpe_attempt') = 1".to_string()
        };
        install_trigger(
            pool,
            &format!(
                r#"
                create sequence if not exists dpe_attempt;
                create or replace function dpe_deadlock() returns trigger language plpgsql as $$
                begin
                    if {condition} then
                        raise exception 'deadlock detected' using errcode = '40P01';
                    end if;
                    return new;
                end $$;
                create trigger dpe_deadlock before insert or update on dag
                    for each row execute function dpe_deadlock();
                "#
            ),
        )
        .await;
    }

    fn db_config() -> Config {
        config(Vec::new(), 5.0)
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn only_the_dirs_of_ended_processors_of_this_host_are_removed() {
        let database = scratch_database().await;
        let pool = database.pool().clone();
        // (id, state, host, seconds since the last heartbeat, removed)
        let jobs = [
            (1, "failed", "here", 3600, true),
            (2, "success", "here", 3600, true),
            (3, "running", "here", 3600, false),
            (4, "failed", "here", 0, false),
            (5, "failed", "elsewhere", 3600, false),
        ];
        let root = scratch("dead-job-dirs");
        for (id, state, host, age, _) in jobs {
            sqlx::query(
                "insert into job (id, job_type, state, hostname, latest_heartbeat) values ($1, 'DagProcessorJob', $2, $3, now() - make_interval(secs => $4))",
            )
            .bind(id)
            .bind(state)
            .bind(host)
            .bind(f64::from(age))
            .execute(&pool)
            .await
            .expect("job");
            std::fs::create_dir_all(root.join(format!("callbacks/{id}/0"))).expect("dir");
        }
        // No job row: maybe a processor of another database.
        std::fs::create_dir_all(root.join("next-runs/99")).expect("dir");
        remove_dead_job_dirs(&pool, &root, "here", 30.0)
            .await
            .expect("sweep");
        for (id, state, host, age, removed) in jobs {
            let exists = root.join(format!("callbacks/{id}")).exists();
            assert_eq!(!exists, removed, "{id} {state} {host} {age}");
        }
        assert!(root.join("next-runs/99").exists());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_healthy_file_uses_no_savepoint_and_writes_each_dag_once() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let file = fixture_file(3);
        let parsed: Vec<(String, String)> = file
            .dags
            .iter()
            .map(|dag| (dag.dag_id.clone(), dag_relative(dag, &file)))
            .collect();
        let duplicates = store::duplicate_warnings(&pool, &file.bundle_name, &parsed)
            .await
            .expect("duplicates");
        let mut counts = WriteCounts::default();
        DagProcessor::write_file(&pool, &db_config(), &file, &duplicates, false, &mut counts)
            .await
            .expect("healthy write");
        assert_eq!(counts.savepoints, 0, "a healthy file adds no savepoint");
        assert_eq!(counts.dag_writes, 3, "every Dag is written exactly once");
        // The same file again is no duplicate; the same Dag ids from another file all are, in order.
        let again = store::duplicate_warnings(&pool, &file.bundle_name, &parsed)
            .await
            .expect("same file");
        assert_eq!(again, Vec::new());
        let moved: Vec<(String, String)> = parsed
            .iter()
            .map(|(dag_id, _)| (dag_id.clone(), "other.py".to_string()))
            .collect();
        let warned = store::duplicate_warnings(&pool, &file.bundle_name, &moved)
            .await
            .expect("another file");
        let ids = |rows: &[(String, String)]| rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>();
        assert_eq!(ids(&warned), ids(&moved));
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn one_bad_dag_of_three_is_an_import_error_and_the_file_heals() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let file = fixture_file(3);
        let bad = file.dags[1].dag_id.clone();
        let good: Vec<String> = file
            .dags
            .iter()
            .filter(|dag| dag.dag_id != bad)
            .map(|dag| dag.dag_id.clone())
            .collect();
        fail_dag_writes(&pool, &bad, "23514").await;
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        processor
            .persist(&file)
            .await
            .expect("the other Dags are written");

        let dag_ids: Vec<String> = sqlx::query_scalar("select dag_id from dag order by 1")
            .fetch_all(&pool)
            .await
            .expect("dag rows");
        assert_eq!(dag_ids, good);
        let errors: Vec<(String, String)> =
            sqlx::query_as("select filename, stacktrace from import_error")
                .fetch_all(&pool)
                .await
                .expect("import errors");
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(errors[0].0, "fixture.py");
        assert!(errors[0].1.contains(&bad), "{}", errors[0].1);
        assert!(
            errors[0].1.contains("could not be written"),
            "{}",
            errors[0].1
        );
        assert!(!errors[0].1.contains("postgres"), "{}", errors[0].1);
        let versions: Vec<(String, i64)> =
            sqlx::query_as("select dag_id, count(*) from dag_version group by dag_id order by 1")
                .fetch_all(&pool)
                .await
                .expect("versions");
        assert_eq!(versions.len(), 2, "{versions:?}");
        assert!(
            versions
                .iter()
                .all(|(dag_id, count)| good.contains(dag_id) && *count == 1)
        );

        // Still bad: the row is updated, not added again.
        processor.persist(&file).await.expect("captured again");
        let errors: i64 = sqlx::query_scalar("select count(*) from import_error")
            .fetch_one(&pool)
            .await
            .expect("error count");
        assert_eq!(errors, 1, "one row per file, updated on every parse");

        // The same file healthy again: the error goes away and the flags are reset.
        drop_dag_trigger(&pool).await;
        processor.persist(&file).await.expect("healthy again");
        let count: i64 = sqlx::query_scalar("select count(*) from dag")
            .fetch_one(&pool)
            .await
            .expect("dag count");
        assert_eq!(count, 3);
        let errors: i64 = sqlx::query_scalar("select count(*) from import_error")
            .fetch_one(&pool)
            .await
            .expect("error count");
        assert_eq!(errors, 0);
        let flagged: i64 =
            sqlx::query_scalar("select count(*) from dag where has_import_errors or is_stale")
                .fetch_one(&pool)
                .await
                .expect("flags");
        assert_eq!(flagged, 0);
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn the_bundle_version_and_manifest_are_recorded_and_follow_the_bundle() {
        type Versions = (
            Option<String>,
            Option<String>,
            Option<sqlx::types::Json<Value>>,
        );
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let mut file = fixture_file(1);
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        // The first write inserts the version; the second only moves its bundle metadata.
        for (version, manifest) in [("abc", Some(json!({"key": 1}))), ("def", None)] {
            file.bundle_version = Some(version.to_string());
            file.version_data = manifest.clone();
            processor.persist(&file).await.expect("write");
            let rows: Vec<Versions> = sqlx::query_as(
                "select d.bundle_version, v.bundle_version, v.version_data \
                       from dag d join dag_version v on v.dag_id = d.dag_id",
            )
            .fetch_all(&pool)
            .await
            .expect("versions");
            assert_eq!(
                rows.len(),
                1,
                "no new Dag version: the document did not change"
            );
            let (dag, dag_version, data) = &rows[0];
            assert_eq!(dag.as_deref(), Some(version));
            assert_eq!(dag_version.as_deref(), Some(version));
            assert_eq!(data.as_ref().map(|data| data.0.clone()), manifest);
        }
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn the_import_error_of_a_deleted_file_goes_away() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        sqlx::query(
            "insert into import_error (timestamp, filename, stacktrace, bundle_name) \
             values (now(), 'kept.py', 'x', 'b1'), (now(), 'gone.py', 'x', 'b1'), \
                    (now(), 'gone.py', 'x', 'b2')",
        )
        .execute(&pool)
        .await
        .expect("import errors");
        store::clear_orphaned_import_errors(&pool, "b1", &["kept.py".to_string()])
            .await
            .expect("clear");
        let left: Vec<(String, String)> =
            sqlx::query_as("select bundle_name, filename from import_error order by 1, 2")
                .fetch_all(&pool)
                .await
                .expect("left");
        assert_eq!(
            left,
            [
                ("b1".to_string(), "kept.py".to_string()),
                ("b2".to_string(), "gone.py".to_string())
            ]
        );
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_failed_dag_keeps_its_last_good_version() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let mut file = fixture_file(2);
        let bad = file.dags[1].dag_id.clone();
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        processor.persist(&file).await.expect("healthy write");
        // A changed document so the write reaches serialized_dag instead of the unchanged branch.
        file.dags[1].data["dag"]["doc_md"] = json!("changed");
        let before: (String, i64) = (
            sqlx::query_scalar(
                "select dag_hash from serialized_dag where dag_id = $1 order by created_at desc limit 1",
            )
            .bind(&bad)
            .fetch_one(&pool)
            .await
            .expect("hash"),
            sqlx::query_scalar("select count(*) from dag_version where dag_id = $1")
                .bind(&bad)
                .fetch_one(&pool)
                .await
                .expect("versions"),
        );
        fail_serialized_writes(&pool, &bad).await;
        processor.persist(&file).await.expect("captured");
        let after: (String, i64) = (
            sqlx::query_scalar(
                "select dag_hash from serialized_dag where dag_id = $1 order by created_at desc limit 1",
            )
            .bind(&bad)
            .fetch_one(&pool)
            .await
            .expect("hash"),
            sqlx::query_scalar("select count(*) from dag_version where dag_id = $1")
                .bind(&bad)
                .fetch_one(&pool)
                .await
                .expect("versions"),
        );
        assert_eq!(before, after, "the failed Dag keeps its last good version");
        let errors: i64 = sqlx::query_scalar("select count(*) from import_error")
            .fetch_one(&pool)
            .await
            .expect("errors");
        assert_eq!(errors, 1);
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_deadlock_is_retried_and_the_second_attempt_writes() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let file = fixture_file(2);
        deadlock_writes(&pool, false).await;
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        let err = processor
            .persist(&file)
            .await
            .expect_err("the first attempt deadlocks");
        assert!(err.error.is_retryable(), "{err:?}");
        let errors: i64 = sqlx::query_scalar("select count(*) from import_error")
            .fetch_one(&pool)
            .await
            .expect("errors");
        assert_eq!(errors, 0, "a retryable error is not recorded");
        processor.note_write_failure(&mut HashMap::new(), &file, err);
        let key = (file.bundle_name.clone(), file.relative.clone());
        assert!(processor.write_retries.pending(&key));
        processor
            .persist(&file)
            .await
            .expect("the second attempt succeeds");
        let dags: i64 = sqlx::query_scalar("select count(*) from dag")
            .fetch_one(&pool)
            .await
            .expect("dags");
        assert_eq!(dags, 2);
        let versions: Vec<i64> =
            sqlx::query_scalar("select count(*) from dag_version group by dag_id")
                .fetch_all(&pool)
                .await
                .expect("versions");
        assert_eq!(versions, [1, 1], "a repeated write never adds a version");
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn retries_are_used_up_without_an_import_error() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let file = fixture_file(2);
        deadlock_writes(&pool, true).await;
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        let key = (file.bundle_name.clone(), file.relative.clone());
        for attempt in 1..=max_db_retries() {
            let err = processor
                .persist(&file)
                .await
                .expect_err("every attempt deadlocks");
            assert!(err.error.is_retryable(), "{err:?}");
            processor.note_write_failure(&mut HashMap::new(), &file, err);
            assert_eq!(
                processor.write_retries.entries[&key].attempts, attempt,
                "one attempt is recorded per failure"
            );
        }
        assert!(
            processor.write_retries.pending(&key),
            "the file stays queued"
        );
        let errors: i64 = sqlx::query_scalar("select count(*) from import_error")
            .fetch_one(&pool)
            .await
            .expect("errors");
        assert_eq!(errors, 0);
        let dags: i64 = sqlx::query_scalar("select count(*) from dag")
            .fetch_one(&pool)
            .await
            .expect("dags");
        assert_eq!(dags, 0);
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_dag_without_an_asset_condition_is_written_once() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        // Fires for a statement that sets the column; a first write of a Dag only inserts.
        install_trigger(
            &pool,
            r#"
            create function dpe_fail_update() returns trigger language plpgsql as $$
            begin raise exception 'fixture: second write of the dag row'; end $$;
            create trigger dpe_fail_update before update of asset_expression on dag
                for each row execute function dpe_fail_update();
            "#,
        )
        .await;
        let file = file_from(fixture_named(&["asset1_producer", "canary"]));
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        processor.persist(&file).await.expect("one write per Dag");
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_failing_warning_write_keeps_the_dags() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let file = fixture_file(2);
        install_trigger(
            &pool,
            r#"
            create function dpe_fail_warning() returns trigger language plpgsql as $$
            begin raise exception 'fixture: no warning write' using errcode = '23514'; end $$;
            create trigger dpe_fail_warning before insert or update on dag_warning
                for each row execute function dpe_fail_warning();
            "#,
        )
        .await;
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        processor
            .persist(&file)
            .await
            .expect("the Dags stay when only the warnings fail");
        let dags: i64 = sqlx::query_scalar("select count(*) from dag")
            .fetch_one(&pool)
            .await
            .expect("dags");
        assert_eq!(dags, 2);
        let warnings: i64 = sqlx::query_scalar("select count(*) from dag_warning")
            .fetch_one(&pool)
            .await
            .expect("warnings");
        assert_eq!(warnings, 0);
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_bulk_error_keeps_the_last_versions_and_writes_an_import_error() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let file = fixture_file(2);
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        processor.persist(&file).await.expect("healthy write");
        let before: Vec<String> =
            sqlx::query_scalar("select dag_hash from serialized_dag order by dag_id")
                .fetch_all(&pool)
                .await
                .expect("hashes");
        // A bulk step after the Dag writes fails (the tag sync, like an asset sync error).
        install_trigger(
            &pool,
            r#"
            create function dpe_fail_tag() returns trigger language plpgsql as $$
            begin raise exception 'fixture: no tag write' using errcode = '23514'; end $$;
            create trigger dpe_fail_tag before insert or update on dag_tag
                for each row execute function dpe_fail_tag();
            "#,
        )
        .await;
        let err = processor
            .persist(&file)
            .await
            .expect_err("the bulk write fails");
        assert!(!err.error.is_retryable(), "{err:?}");
        let errors: Vec<(String, String)> =
            sqlx::query_as("select filename, stacktrace from import_error")
                .fetch_all(&pool)
                .await
                .expect("import errors");
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(errors[0].0, "fixture.py");
        assert!(
            errors[0].1.contains("Dag file could not be written"),
            "{}",
            errors[0].1
        );
        let after: Vec<String> =
            sqlx::query_scalar("select dag_hash from serialized_dag order by dag_id")
                .fetch_all(&pool)
                .await
                .expect("hashes");
        assert_eq!(before, after, "the last good versions are kept");
        let versions: Vec<i64> =
            sqlx::query_scalar("select count(*) from dag_version group by dag_id")
                .fetch_all(&pool)
                .await
                .expect("versions");
        assert_eq!(versions, [1, 1]);
    }

    /// A file whose failure is already visible (`import_error`) counts as parsed: the next pass
    /// does not take it as urgent, so the periodic parses of the other files still run.
    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_visible_failure_does_not_starve_the_other_files() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        let root = self::scratch("visible-failure");
        let log = root.join("parses.log");
        let worker = root.join("worker.sh");
        std::fs::write(
            &worker,
            r#"#!/bin/sh
root="$1"
log="$2"
printf '{"ok":true,"ready":true}\n'
while IFS= read -r line; do
  case "$line" in
    *'"mode":"shutdown"'*) exit 0 ;;
    *'"mode":"bundles"'*)
      printf '{"ok":true,"result":[{"name":"b","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{},"path":"%s"}]}\n' "$root"
      continue ;;
  esac
  file=$(printf '%s\n' "$line" | sed -n 's/.*"file":"\([^"]*\)".*/\1/p')
  echo "$file" >> "$log"
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  printf '{"id":%s,"ok":true,"result":' "$id"
  cat "$file.json"
  printf '}\n'
done
"#,
        )
        .expect("worker");
        let dags = fixture_dags(2);
        for (index, relative) in ["a.py", "b.py"].iter().enumerate() {
            let (dag_id, mut data) = dags[index].clone();
            data["dag"]["relative_fileloc"] = json!(relative);
            std::fs::write(root.join(relative), "from airflow.sdk import DAG\n").expect("dag file");
            let payload = json!({
                "fileloc": root.join(relative).to_string_lossy(),
                "relative": relative,
                "bundle_name": "b",
                "source_code": "x\n",
                "parsed_definitions": [],
                "dags": [{"dag_id": dag_id, "data": data}],
                "import_errors": {},
                "warnings": [],
            });
            std::fs::write(
                root.join(format!("{relative}.json")),
                serde_json::to_vec(&payload).expect("payload"),
            )
            .expect("payload file");
        }
        // The tag write of the first file's Dag fails: a permanent bulk error, after its Dag rows.
        let bad = dags[0].0.clone();
        install_trigger(
            &pool,
            &format!(
                r#"
                create function dpe_fail_bad_tag() returns trigger language plpgsql as $$
                begin
                    if new.dag_id = '{bad}' then
                        raise exception 'fixture: no tag write' using errcode = '23514';
                    end if;
                    return new;
                end $$;
                create trigger dpe_fail_bad_tag before insert or update on dag_tag
                    for each row execute function dpe_fail_bad_tag();
                "#
            ),
        )
        .await;
        let mut settings = config(
            vec![
                "sh".to_string(),
                worker.to_string_lossy().to_string(),
                root.to_string_lossy().to_string(),
                log.to_string_lossy().to_string(),
            ],
            5.0,
        );
        settings.parsing_processes = 1;
        settings.min_file_process_interval = 60.0;
        settings.workdir = root.to_string_lossy().to_string();
        settings.child_work = settings.workdir.clone();
        let mut processor = parse_processor_with_pool(settings, pool.clone());
        let parses = |relative: &str| {
            std::fs::read_to_string(&log)
                .unwrap_or_default()
                .lines()
                .filter(|line| line.ends_with(relative))
                .count()
        };

        processor.pass().await.expect("first pass");
        assert_eq!(parses("a.py"), 1);
        assert_eq!(parses("b.py"), 1);
        assert!(
            processor
                .parsed
                .contains_key(&("b".to_string(), "a.py".to_string())),
            "the visible failure is recorded as parsed"
        );
        let errors: i64 = sqlx::query_scalar("select count(*) from import_error")
            .fetch_one(&pool)
            .await
            .expect("errors");
        assert_eq!(errors, 1);

        // Not urgent again, and nothing is old enough to be periodic.
        processor.pass().await.expect("second pass");
        assert_eq!(parses("a.py"), 1);
        assert_eq!(parses("b.py"), 1);

        // With the interval gone the periodic files run again: the failed file must not sit in
        // the urgent list and drop the whole periodic batch.
        processor.config.min_file_process_interval = 0.0;
        processor.pass().await.expect("third pass");
        assert_eq!(parses("b.py"), 2, "the other file is parsed again");
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn writing_the_same_file_twice_is_harmless() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let file = fixture_file(2);
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        processor.persist(&file).await.expect("first write");
        processor
            .persist(&file)
            .await
            .expect("a repeat after a lost commit is harmless");
        let versions: Vec<i64> =
            sqlx::query_scalar("select count(*) from dag_version group by dag_id")
                .fetch_all(&pool)
                .await
                .expect("versions");
        assert_eq!(versions, [1, 1]);
        let serialized: Vec<i64> =
            sqlx::query_scalar("select count(*) from serialized_dag group by dag_id")
                .fetch_all(&pool)
                .await
                .expect("serialized");
        assert_eq!(serialized, [1, 1]);
    }

    #[test]
    fn an_import_error_text_never_carries_credentials() {
        assert_eq!(
            password_free("postgresql://airflow:secret@db:5432/airflow"),
            "postgresql://airflow@db:5432/airflow"
        );
        assert_eq!(
            password_free("connect failed: password=secret host=db"),
            "connect failed: password=<redacted> host=db"
        );
        assert_eq!(
            password_free("https://user:token@git.example.com/repo.git"),
            "https://user@git.example.com/repo.git"
        );
        assert_eq!(
            password_free("https://token@git.example.com/repo.git"),
            "https://<redacted>@git.example.com/repo.git"
        );
        let message = write_error_message("a_dag", &Error::Child("boom".to_string()));
        assert_eq!(message, "Dag a_dag could not be written: parse child: boom");
    }

    #[test]
    fn one_changed_file_of_a_hundred_is_the_only_reparse() {
        let root = scratch("hundred");
        for index in 0..100 {
            std::fs::write(
                root.join(format!("dag_{index:03}.py")),
                format!("from airflow import DAG  # {index}\n"),
            )
            .expect("file");
        }
        let mut discovery = Discovery::new();
        let first = discovery
            .scan(&root, DiscoveryOptions::default())
            .expect("first scan");
        assert_eq!(first.len(), 100);
        let parsed: HashMap<(String, String), ParsedState> = first
            .iter()
            .map(|file| {
                (
                    ("b".to_string(), file.relative.clone()),
                    ParsedState {
                        snapshot: Some(FileSnapshot {
                            stamp: file.stamp,
                            hash: current_hash(&root.join(&file.relative)),
                        }),
                        parsed_at: std::time::Instant::now(),
                        finished_at: chrono::Utc::now(),
                    },
                )
            })
            .collect();
        std::fs::write(
            root.join("dag_050.py"),
            "from airflow import DAG  # changed content\n",
        )
        .expect("change");
        let second = discovery
            .scan(&root, DiscoveryOptions::default())
            .expect("second scan");
        let now = SystemTime::now();
        let changed: Vec<&str> = second
            .iter()
            .filter(|file| {
                file_changed(
                    parsed.get(&("b".to_string(), file.relative.clone())),
                    file,
                    now,
                    &root,
                )
            })
            .map(|file| file.relative.as_str())
            .collect();
        assert_eq!(changed, ["dag_050.py"]);
    }

    #[tokio::test]
    async fn a_new_bundle_version_keeps_the_parsed_state() {
        let mut processor = parse_processor_with(config(vec!["sh".to_string()], 5.0));
        processor.parsed.insert(
            ("b".to_string(), "a.py".to_string()),
            ParsedState {
                snapshot: None,
                parsed_at: std::time::Instant::now(),
                finished_at: chrono::Utc::now(),
            },
        );
        processor
            .inventories
            .insert("b".to_string(), Discovery::new());
        processor
            .inventory_roots
            .insert("b".to_string(), "/b".to_string());
        processor.invalidate_bundle("b");
        assert!(
            processor
                .parsed
                .contains_key(&("b".to_string(), "a.py".to_string())),
            "the parsed state survives a version change"
        );
        assert!(!processor.inventories.contains_key("b"));
        assert!(!processor.inventory_roots.contains_key("b"));
    }

    #[test]
    fn the_retry_wait_grows_and_is_capped() {
        for attempt in 1..=12 {
            let wait = retry_wait(attempt, 5.0).as_secs_f64();
            let cap = (0.5 * 2f64.powi(attempt as i32 - 1)).min(5.0);
            assert!(wait <= cap + 1e-9, "attempt {attempt}: {wait} > {cap}");
        }
        let mut retries = WriteRetries::default();
        let key = ("b".to_string(), "f.py".to_string());
        retries.failed(key.clone(), 3, 5.0);
        assert!(retries.pending(&key));
        retries.succeeded(&key);
        assert!(!retries.pending(&key));
    }

    #[test]
    fn an_unknown_bundle_name_is_reported_like_the_cli() {
        let raw = r#"[{"name": "a", "classpath": "x"}]"#;
        let known = parse_bundle_names(raw).expect("parsed");
        assert!(known.iter().any(|name| name == "a"));
        assert!(!known.iter().any(|name| name == "b"));
        // The double-brace form of the shipped default is parsed too.
        let known = parse_bundle_names(r#"[{{"name": "a"}}]"#).expect("parsed");
        assert!(known.iter().any(|name| name == "a"));
        // A present but unparsable list is a config error, not an unknown-name pass-through.
        assert!(parse_bundle_names("not-json").is_none());
        assert!(parse_bundle_names(r#"{"name":"a"}"#).is_none());
    }

    /// One active Dag run, of any type.
    async fn insert_run(pool: &PgPool, dag_id: &str, run_id: &str, state: &str, run_type: &str) {
        sqlx::query(
            "insert into dag_run (dag_id, run_id, state, run_type, logical_date, run_after) \
             values ($1, $2, $3, $4, now(), now())",
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(state)
        .bind(run_type)
        .execute(pool)
        .await
        .expect("dag run");
    }

    /// `(owner, link, ctid)`: the ctid proves whether a row was touched.
    async fn owner_rows(pool: &PgPool) -> Vec<(String, String, String)> {
        sqlx::query_as("select owner, link, ctid::text from dag_owner_attributes order by owner")
            .fetch_all(pool)
            .await
            .expect("owner rows")
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn exceeds_max_non_backfill_counts_active_non_backfill_runs() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let mut file = file_from(fixture_named(&[
            "example_bash_operator",
            "example_branch_datetime_operator",
            "canary",
        ]));
        // Schedulable timetables that are not periodic and not asset-gated (Once/Continuous/
        // AssetTriggered) must still count active runs (3.4.1 gates on can_be_scheduled).
        let mut once = file.dags[0].clone();
        once.dag_id = "once_at_limit".to_string();
        once.data["dag"]["dag_id"] = json!("once_at_limit");
        once.data["dag"]["max_active_runs"] = json!(1);
        once.data["dag"]["timetable"] =
            json!({"__type":"airflow.timetables.simple.OnceTimetable","__var":{}});
        let mut continuous = file.dags[0].clone();
        continuous.dag_id = "continuous_at_limit".to_string();
        continuous.data["dag"]["dag_id"] = json!("continuous_at_limit");
        continuous.data["dag"]["max_active_runs"] = json!(1);
        continuous.data["dag"]["timetable"] =
            json!({"__type":"airflow.timetables.simple.ContinuousTimetable","__var":{}});
        let mut asset_triggered = file.dags[0].clone();
        asset_triggered.dag_id = "asset_triggered_at_limit".to_string();
        asset_triggered.data["dag"]["dag_id"] = json!("asset_triggered_at_limit");
        asset_triggered.data["dag"]["max_active_runs"] = json!(1);
        asset_triggered.data["dag"]["timetable"] = json!({
            "__type":"airflow.timetables.assets.AssetTriggeredTimetable",
            "__var":{"asset_condition":{"__type":"asset","name":"a","uri":"s3://a","group":"asset"}}
        });
        file.dags.extend([once, continuous, asset_triggered]);
        for index in 0..2 {
            file.dags[index].data["dag"]["max_active_runs"] = json!(2);
        }
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        processor.persist(&file).await.expect("first parse");

        // below the limit
        insert_run(
            &pool,
            "example_bash_operator",
            "below",
            "running",
            "scheduled",
        )
        .await;
        // at the limit: one running and one queued
        insert_run(
            &pool,
            "example_branch_datetime_operator",
            "at-1",
            "running",
            "scheduled",
        )
        .await;
        insert_run(
            &pool,
            "example_branch_datetime_operator",
            "at-2",
            "queued",
            "scheduled",
        )
        .await;
        // a timetable that cannot be scheduled counts nothing, whatever runs exist
        insert_run(&pool, "canary", "cannot-1", "running", "scheduled").await;
        insert_run(&pool, "canary", "cannot-2", "running", "scheduled").await;
        // can_be_scheduled timetables at the limit (not periodic, not asset_gated)
        insert_run(&pool, "once_at_limit", "once-1", "queued", "scheduled").await;
        insert_run(
            &pool,
            "continuous_at_limit",
            "cont-1",
            "running",
            "scheduled",
        )
        .await;
        insert_run(
            &pool,
            "asset_triggered_at_limit",
            "asset-1",
            "running",
            "asset_triggered",
        )
        .await;
        processor.persist(&file).await.expect("second parse");

        let flags: HashMap<String, bool> =
            sqlx::query_as::<_, (String, bool)>("select dag_id, exceeds_max_non_backfill from dag")
                .fetch_all(&pool)
                .await
                .expect("flags")
                .into_iter()
                .collect();
        assert!(!flags["example_bash_operator"], "one run is below two");
        assert!(
            flags["example_branch_datetime_operator"],
            "two runs reach two"
        );
        assert!(
            !flags["canary"],
            "a non-schedulable timetable counts no runs"
        );
        assert!(
            flags["once_at_limit"],
            "@once is can_be_scheduled and must count active runs"
        );
        assert!(
            flags["continuous_at_limit"],
            "@continuous is can_be_scheduled and must count active runs"
        );
        assert!(
            flags["asset_triggered_at_limit"],
            "asset-triggered is can_be_scheduled and must count active runs"
        );

        // only backfill runs: excluded from the count, so below the limit again
        sqlx::query("delete from dag_run where dag_id = 'example_branch_datetime_operator'")
            .execute(&pool)
            .await
            .expect("clear runs");
        insert_run(
            &pool,
            "example_branch_datetime_operator",
            "backfill-1",
            "running",
            "backfill",
        )
        .await;
        insert_run(
            &pool,
            "example_branch_datetime_operator",
            "backfill-2",
            "running",
            "backfill",
        )
        .await;
        processor.persist(&file).await.expect("third parse");
        let exceeds: bool = sqlx::query_scalar(
            "select exceeds_max_non_backfill from dag where dag_id = 'example_branch_datetime_operator'",
        )
        .fetch_one(&pool)
        .await
        .expect("flag");
        assert!(!exceeds, "backfill runs are not counted");
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn legacy_mode_marks_a_removed_dag_stale() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let mut config = db_config();
        config.incremental = false;
        let mut processor = parse_processor_with_pool(config, pool.clone());
        let file = file_from(fixture_named(&["canary"]));
        processor.persist(&file).await.expect("persist");
        // The file was parsed before but is now gone; the finished time is recent, the last
        // parsed time is old, so the stale scan must mark the Dag stale in legacy mode too.
        sqlx::query(
            "update dag set last_parsed_time = now() - interval '120 seconds' where dag_id = 'canary'",
        )
        .execute(&pool)
        .await
        .expect("age dag");
        processor.parsed.insert(
            ("dags-folder".to_string(), "fixture.py".to_string()),
            ParsedState {
                snapshot: None,
                parsed_at: std::time::Instant::now(),
                finished_at: chrono::Utc::now(),
            },
        );
        processor.last_cleanup = None;
        let stale = processor
            .cleanup_stale(&[airflow_bundle::BundleSpec {
                name: "dags-folder".to_string(),
                classpath: "airflow.dag_processing.bundles.local.LocalDagBundle".to_string(),
                kwargs: serde_json::json!({}),
                path: "/opt/airflow/dags".to_string(),
                custom_importers: false,
                refresh_interval: Some(0.0),
                supports_versioning: false,
            }])
            .await
            .expect("cleanup");
        assert!(
            stale >= 1,
            "removed dag should be marked stale in legacy mode"
        );
        let is_stale: bool = sqlx::query_scalar("select is_stale from dag where dag_id = 'canary'")
            .fetch_one(&pool)
            .await
            .expect("stale");
        assert!(is_stale, "legacy mode must mark the removed dag stale");
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn owner_links_are_added_changed_removed_and_untouched_rows_are_kept() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let mut file = file_from(fixture_named(&["canary"]));
        file.dags[0].data["dag"]["owner_links"] = json!({"alice": "https://a", "bob": "https://b"});
        let mut processor = parse_processor_with_pool(db_config(), pool.clone());
        processor.persist(&file).await.expect("first parse");
        let added = owner_rows(&pool).await;
        assert_eq!(
            added
                .iter()
                .map(|(owner, link, _)| (owner.as_str(), link.as_str()))
                .collect::<Vec<_>>(),
            [("alice", "https://a"), ("bob", "https://b")]
        );

        // changed link + new owner: only the changed and the new row are touched
        file.dags[0].data["dag"]["owner_links"] =
            json!({"alice": "https://a", "bob": "https://b2", "carol": "https://c"});
        processor.persist(&file).await.expect("second parse");
        let changed = owner_rows(&pool).await;
        assert_eq!(
            changed
                .iter()
                .map(|(owner, link, _)| (owner.as_str(), link.as_str()))
                .collect::<Vec<_>>(),
            [
                ("alice", "https://a"),
                ("bob", "https://b2"),
                ("carol", "https://c")
            ]
        );
        assert_eq!(changed[0].2, added[0].2, "an unchanged link is not touched");

        // removed owner: its row is deleted, the others stay untouched
        file.dags[0].data["dag"]["owner_links"] =
            json!({"alice": "https://a", "carol": "https://c"});
        processor.persist(&file).await.expect("third parse");
        let removed = owner_rows(&pool).await;
        assert_eq!(
            removed
                .iter()
                .map(|(owner, link, _)| (owner.as_str(), link.as_str()))
                .collect::<Vec<_>>(),
            [("alice", "https://a"), ("carol", "https://c")]
        );
        assert_eq!(removed[0].2, changed[0].2, "alice is still untouched");
        assert_eq!(removed[1].2, changed[2].2, "carol is still untouched");

        // unchanged links: no row is touched at all
        processor.persist(&file).await.expect("fourth parse");
        assert_eq!(owner_rows(&pool).await, removed);
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_bundle_scoped_processor_leaves_the_other_bundles_alone() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        for name in ["b1", "b2"] {
            sqlx::query(
                "insert into dag_bundle (name, active, template_params) values ($1, true, '{}')",
            )
            .bind(name)
            .execute(&pool)
            .await
            .expect("bundle");
        }
        // A Dag of the bundle the processor does not parse, old enough to be staled, plus its
        // import error.
        sqlx::query(
            "insert into dag (dag_id, is_paused, is_stale, timetable_type, partition_mapper_info, \
                              max_active_tasks, max_consecutive_failed_dag_runs, \
                              has_task_concurrency_limits, bundle_name, relative_fileloc, \
                              last_parsed_time) \
             values ('other', false, false, 't', '{}'::json, 16, 0, false, 'b2', 'f.py', \
                     now() - interval '1 hour')",
        )
        .execute(&pool)
        .await
        .expect("other dag");
        sqlx::query(
            "insert into import_error (timestamp, filename, stacktrace, bundle_name) \
             values (now(), 'f.py', 'boom', 'b2')",
        )
        .execute(&pool)
        .await
        .expect("import error");

        let root = self::scratch("bundle-name");
        std::fs::create_dir_all(root.join("b1")).expect("b1 root");
        std::fs::create_dir_all(root.join("b2")).expect("b2 root");
        let worker = root.join("worker.sh");
        std::fs::write(
            &worker,
            format!(
                r#"#!/bin/sh
printf '{{"ok":true,"ready":true}}\n'
while IFS= read -r line; do
  case "$line" in
    *'"mode":"shutdown"'*) exit 0 ;;
    *'"mode":"bundles"'*)
      printf '{{"ok":true,"result":[{{"name":"b1","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{{}},"path":"{root}/b1"}},{{"name":"b2","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{{}},"path":"{root}/b2"}}]}}\n'
      ;;
  esac
done
"#,
                root = root.display()
            ),
        )
        .expect("worker");
        let mut settings = config(
            vec!["sh".to_string(), worker.to_string_lossy().to_string()],
            5.0,
        );
        settings.bundle_names = vec!["b1".to_string()];
        settings.workdir = root.to_string_lossy().to_string();
        settings.child_work = settings.workdir.clone();
        let mut processor = parse_processor_with_pool(settings, pool.clone());
        processor.pass().await.expect("pass");
        processor.workers.shutdown().await;

        let active: Vec<(String, bool)> =
            sqlx::query_as("select name, active from dag_bundle order by name")
                .fetch_all(&pool)
                .await
                .expect("bundles");
        assert_eq!(
            active,
            [("b1".to_string(), true), ("b2".to_string(), true)],
            "the other bundle stays active"
        );
        let errors: i64 =
            sqlx::query_scalar("select count(*) from import_error where bundle_name = 'b2'")
                .fetch_one(&pool)
                .await
                .expect("errors");
        assert_eq!(errors, 1, "the other bundle keeps its import errors");
        let stale: bool = sqlx::query_scalar("select is_stale from dag where dag_id = 'other'")
            .fetch_one(&pool)
            .await
            .expect("other dag");
        assert!(!stale, "the other bundle's Dag is not staled");
        let dags: i64 = sqlx::query_scalar("select count(*) from dag")
            .fetch_one(&pool)
            .await
            .expect("dags");
        assert_eq!(dags, 1, "the other bundle's Dag stays");
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_priority_reparse_keeps_the_next_run() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_bundles(&pool).await;
        let root = self::scratch("priority-next-run");
        std::fs::write(root.join("fixture.py"), "from airflow.sdk import DAG\n").expect("dag file");
        let dags = fixture_named(&["asset_produces_1"]);
        let payload = json!({"id": 0, "ok": true, "result": {
            "fileloc": root.join("fixture.py"),
            "relative": "fixture.py",
            "bundle_name": "dags-folder",
            "dags": [{"dag_id": dags[0].0, "data": dags[0].1}],
        }});
        std::fs::write(root.join("reply.json"), format!("{payload}\n")).expect("reply");
        let worker = root.join("worker.sh");
        std::fs::write(
            &worker,
            r#"printf '{"ok":true,"ready":true}\n'
while IFS= read -r line; do
  case "$line" in *'"mode":"shutdown"'*) exit 0 ;; esac
  cat "$(dirname "$0")/reply.json"
done
"#,
        )
        .expect("worker");
        let settings = config(
            vec!["sh".to_string(), worker.to_string_lossy().to_string()],
            5.0,
        );
        let mut processor = parse_processor_with_pool(settings, pool.clone());
        let due = [(
            "dags-folder".to_string(),
            root.to_string_lossy().to_string(),
            "fixture.py".to_string(),
        )];
        processor
            .parse_batch(&due, "priority")
            .await
            .expect("parse");
        processor.workers.shutdown().await;
        let scheduled: bool =
            sqlx::query_scalar("select next_dagrun_create_after is not null from dag")
                .fetch_one(&pool)
                .await
                .expect("dag");
        assert!(scheduled, "the reparse computes the next run");
    }

    /// A processor over one local bundle whose child answers `callbacks` with `reply`.
    fn callback_processor(name: &str, pool: PgPool, reply: &str) -> DagProcessor {
        let root = scratch(name);
        std::fs::create_dir_all(root.join("b1")).expect("bundle root");
        let worker = root.join("worker.sh");
        std::fs::write(
            &worker,
            format!(
                r#"#!/bin/sh
printf '{{"ok":true,"ready":true}}\n'
while IFS= read -r line; do
  case "$line" in
    *'"mode":"shutdown"'*) exit 0 ;;
    *'"mode":"bundles"'*)
      printf '{{"ok":true,"result":[{{"name":"b1","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{{}},"path":"{root}/b1"}}]}}\n' ;;
    *'"mode":"callbacks"'*) {reply} ;;
  esac
done
"#,
                root = root.display()
            ),
        )
        .expect("worker");
        let mut settings = config(
            vec!["sh".to_string(), worker.to_string_lossy().to_string()],
            5.0,
        );
        settings.workdir = root.to_string_lossy().to_string();
        settings.child_work = settings.workdir.clone();
        parse_processor_with_pool(settings, pool)
    }

    async fn seed_callback(pool: &PgPool) {
        sqlx::query(
            "insert into callback (id, type, fetch_method, data, bundle_name, priority_weight, created_at) \
             values (gen_random_uuid(), 'dag_processor', 'import_path', \
             '{\"__var\": {\"req_class\": \"DagCallbackRequest\", \"req_data\": \"{\\\"filepath\\\": \\\"a.py\\\"}\"}, \"__type\": \"dict\"}', \
             'b1', 1, now())",
        )
        .execute(pool)
        .await
        .expect("callback");
    }

    async fn callbacks_left(pool: &PgPool) -> i64 {
        sqlx::query_scalar("select count(*) from callback")
            .fetch_one(pool)
            .await
            .expect("callbacks")
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_callback_that_kills_its_child_does_not_end_the_pass() {
        // A fork that exits non-zero, a dead worker and a half-written result.
        for (name, reply) in [
            ("fork", r#"printf '{"ok":true,"failures":1}\n'"#),
            ("worker", "exit 7"),
            (
                "output",
                r#"out=$(printf '%s' "$line" | sed -n 's/.*"out_dir":"\([^"]*\)".*/\1/p'); printf '{' > "$out/0.json"; printf '{"ok":true,"failures":1}\n'"#,
            ),
        ] {
            let scratch = scratch_database().await;
            let pool = scratch.pool().clone();
            seed_callback(&pool).await;
            let mut processor =
                callback_processor(&format!("callback-{name}"), pool.clone(), reply);
            processor.pass().await.expect(name);
            assert_eq!(callbacks_left(&pool).await, 0);
            processor.workers.shutdown().await;
        }
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_transient_database_error_does_not_end_the_pass() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        seed_callback(&pool).await;
        // Every heartbeat fails; the first callback claim fails (a sequence survives rollback).
        install_trigger(
            &pool,
            r#"
            create sequence claims;
            create function dpe_fail_job() returns trigger language plpgsql as $$
            begin raise exception 'fixture' using errcode = '40001'; end $$;
            create trigger dpe_fail_job before update on job
                for each statement execute function dpe_fail_job();
            create function dpe_fail_claim() returns trigger language plpgsql as $$
            begin
                if nextval('claims') = 1 then raise exception 'fixture' using errcode = '40P01'; end if;
                return null;
            end $$;
            create trigger dpe_fail_claim before delete on callback
                for each statement execute function dpe_fail_claim();
            "#,
        )
        .await;
        let mut processor = callback_processor(
            "transient",
            pool.clone(),
            r#"printf '{"ok":true,"failures":0}\n'"#,
        );
        processor.pass().await.expect("pass");
        assert_eq!(callbacks_left(&pool).await, 0);
        processor.workers.shutdown().await;
    }

    #[tokio::test]
    #[ignore = "needs a PostgreSQL server in AIRFLOW_DAGPROC_DSN"]
    async fn a_large_load_is_parsed_in_slices_between_passes() {
        let scratch = scratch_database().await;
        let pool = scratch.pool().clone();
        let root = self::scratch("slices");
        let worker = root.join("worker.sh");
        std::fs::write(
            &worker,
            r#"root="$1"
printf '{"ok":true,"ready":true}\n'
while IFS= read -r line; do
  case "$line" in
    *'"mode":"shutdown"'*) exit 0 ;;
    *'"mode":"bundles"'*)
      printf '{"ok":true,"result":[{"name":"b","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{},"path":"%s"}]}\n' "$root"
      continue ;;
  esac
  file=$(printf '%s\n' "$line" | sed -n 's/.*"file":"\([^"]*\)".*/\1/p')
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  printf '{"id":%s,"ok":true,"result":{"fileloc":"%s","relative":"%s","bundle_name":"b"}}\n' "$id" "$file" "${file##*/}"
done
"#,
        )
        .expect("worker");
        let chunk = CHUNK_PER_SLOT;
        for index in 0..chunk + 1 {
            std::fs::write(
                root.join(format!("{index}.py")),
                "from airflow.sdk import DAG\n",
            )
            .expect("dag file");
        }
        let mut settings = config(
            vec![
                "sh".to_string(),
                worker.to_string_lossy().to_string(),
                root.to_string_lossy().to_string(),
            ],
            5.0,
        );
        settings.workdir = root.to_string_lossy().to_string();
        settings.child_work = settings.workdir.clone();
        settings.min_file_process_interval = 60.0;
        let mut processor = parse_processor_with_pool(settings, pool);

        let first = processor.pass().await.expect("first pass");
        assert_eq!(
            processor.parsed.len(),
            chunk,
            "one slice, then back to the loop"
        );
        assert!(first.periodic_pending, "no wait before the next slice");
        // A file that keeps changing does not push the one still waiting out of the next slice.
        for index in 0..chunk {
            std::fs::write(
                root.join(format!("{index}.py")),
                "from airflow.sdk import DAG  #\n",
            )
            .expect("change");
        }
        processor.pass().await.expect("second pass");
        assert_eq!(
            processor.parsed.len(),
            chunk + 1,
            "the waiting file goes first"
        );

        // The walk is kept between slices. A file added meanwhile is seen at the next walk, and
        // a listed file that is gone forces that walk at once.
        processor.config.refresh_interval = 60.0;
        for index in 0..chunk + 1 {
            std::fs::write(
                root.join(format!("{index}.py")),
                "from airflow.sdk import DAG  ##\n",
            )
            .expect("change");
        }
        processor.walks.clear();
        let third = processor.pass().await.expect("third pass");
        assert!(third.periodic_pending, "one changed file is left");
        std::fs::write(root.join("new.py"), "from airflow.sdk import DAG\n").expect("new file");
        let left: Vec<String> = (0..chunk + 1)
            .map(|index| format!("{index}.py"))
            .filter(|name| {
                let key = ("b".to_string(), name.clone());
                let state = &processor.parsed[&key];
                state.snapshot.as_ref().map(|snapshot| snapshot.stamp)
                    != Some(FileStamp::from_metadata(
                        &std::fs::metadata(root.join(name)).expect("stat"),
                    ))
            })
            .collect();
        assert_eq!(left.len(), 1);
        std::fs::remove_file(root.join(&left[0])).expect("delete");
        processor.pass().await.expect("fourth pass");
        assert!(
            !processor.live_files["b"].contains(&"new.py".to_string()),
            "the walk was kept"
        );
        processor.pass().await.expect("fifth pass");
        assert!(processor.live_files["b"].contains(&"new.py".to_string()));
        assert!(!processor.live_files["b"].contains(&left[0]));
        processor.workers.shutdown().await;
    }
}
