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
//! Each `[dag_processor] parsing_processes` slot owns one long-lived warm Python worker
//! (`dagproc_child.py --pool`): Airflow is imported once per slot, every manifest/request is a
//! line-delimited JSON message, and user DAGs still `fork()` per file. `RUST_DAGPROC_POOL_RECYCLE`
//! sets how many requests a slot serves before it is replaced (default 1000, 0 disables).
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
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::store;

const PRIORITY_CHANNEL: &str = "airflow_dagproc_priority";
/// Reference loop poll cadence (`manager.py:607-619`: at most 1 s between loops).
const POLL_INTERVAL: f64 = 1.0;
/// Periodic unchanged-file reparse chunk per slot; keeps a full-world pass from blocking changed or
/// priority files while still honouring `min_file_process_interval`.
const PERIODIC_CHUNK_PER_SLOT: usize = 4;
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
    /// Host-harness adapter (`RUST_DAGPROC_BUNDLE_ROOT_MAP`, JSON `{container: host}`): maps
    /// bundle roots for native discovery while the child stays inside the reference container.
    pub bundle_root_map: Vec<(String, String)>,
}

impl Config {
    pub fn from_env() -> Self {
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
        Config {
            child,
            workdir,
            child_work,
            child_timeout: number("dag_processor", "dag_file_processor_timeout", 50.0),
            min_file_process_interval: number("dag_processor", "min_file_process_interval", 30.0),
            refresh_interval: number("dag_processor", "refresh_interval", 5.0),
            min_serialized_update_interval: Some(number(
                "core",
                "min_serialized_dag_update_interval",
                30.0,
            )),
            max_callbacks_per_loop: number("dag_processor", "max_callbacks_per_loop", 20.0) as i64,
            dags_are_paused_at_creation: airflow_config::get("core", "dags_are_paused_at_creation")
                .map(|value| value.trim().eq_ignore_ascii_case("true"))
                .unwrap_or(true),
            parsing_processes: number("dag_processor", "parsing_processes", 2.0).max(1.0) as usize,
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
            dag_discovery_safe_mode: airflow_config::get("core", "dag_discovery_safe_mode")
                .and_then(|value| airflow_config::parse_bool(&value))
                .unwrap_or(true),
            ignore_syntax: IgnoreSyntax::parse(
                &airflow_config::get("core", "dag_ignore_file_syntax").unwrap_or_default(),
            )
            .unwrap_or(IgnoreSyntax::Glob),
            custom_might_contain_dag: custom_might_contain_dag(
                airflow_config::get("core", "might_contain_dag_callable").as_deref(),
            ),
            stale_dag_threshold: number("dag_processor", "stale_dag_threshold", 50.0),
            parsing_cleanup_interval: number("scheduler", "parsing_cleanup_interval", 60.0),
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
        }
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
        }
    }
}

impl std::error::Error for Error {}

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

struct Worker {
    child: tokio::process::Child,
    stdin: tokio::process::ChildStdin,
    stdout: BufReader<tokio::process::ChildStdout>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
    served: u64,
}

impl Worker {
    async fn send(&mut self, request: &Value) -> Result<(), String> {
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

    async fn receive(&mut self) -> Result<Value, String> {
        let mut line = String::new();
        match self.stdout.read_line(&mut line).await {
            Ok(0) => Err(format!("worker exited{}", self.stderr_suffix())),
            Ok(_) => {
                let reply: Value = serde_json::from_str(line.trim())
                    .map_err(|err| format!("invalid worker reply ({err}): {}", line.trim()))?;
                if reply.get("ok").and_then(Value::as_bool) == Some(false) {
                    let error = reply
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown error");
                    return Err(error.to_string());
                }
                if let Some(failures) = reply
                    .get("failures")
                    .and_then(Value::as_u64)
                    .filter(|failures| *failures > 0)
                {
                    return Err(format!(
                        "{failures} child(ren) exited non-zero{}",
                        self.stderr_suffix()
                    ));
                }
                Ok(reply)
            }
            Err(err) => Err(format!("read failed: {err}{}", self.stderr_suffix())),
        }
    }

    fn stderr_suffix(&self) -> String {
        let lines = self
            .stderr_tail
            .lock()
            .map(|tail| tail.iter().cloned().collect::<Vec<_>>().join(" | "))
            .unwrap_or_default();
        if lines.is_empty() {
            String::new()
        } else {
            format!(": {lines}")
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

fn spawn_worker(child: &[String]) -> Result<Worker, Error> {
    let (program, rest) = child
        .split_first()
        .ok_or_else(|| Error::Child("empty RUST_DAGPROC_CHILD".into()))?;
    let mut process = tokio::process::Command::new(program)
        .args(rest)
        .arg("--pool")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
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
    Ok(Worker {
        child: process,
        stdin,
        stdout: BufReader::new(stdout),
        stderr_tail,
        served: 0,
    })
}

struct WarmPool {
    size: usize,
    child: Vec<String>,
    timeout: std::time::Duration,
    timeout_secs: f64,
    recycle_requests: u64,
    round: u64,
    slots: Vec<Option<Worker>>,
}

impl WarmPool {
    fn new(config: &Config) -> Self {
        let size = config.parsing_processes.max(1);
        WarmPool {
            size,
            child: config.child.clone(),
            timeout: std::time::Duration::from_secs_f64(config.child_timeout.max(1.0)),
            timeout_secs: config.child_timeout,
            recycle_requests: config.pool_recycle_requests,
            round: 0,
            slots: (0..size).map(|_| None).collect(),
        }
    }

    fn size(&self) -> usize {
        self.size
    }

    fn next_round(&mut self) -> u64 {
        self.round += 1;
        self.round
    }

    fn ensure(&mut self, slot: usize) -> Result<(), Error> {
        if self.slots[slot].is_none() {
            self.slots[slot] = Some(spawn_worker(&self.child)?);
            println!("airflow-dagproc: warm worker slot {slot} started");
        }
        Ok(())
    }

    async fn reset(&mut self, slot: usize) {
        if let Some(worker) = self.slots[slot].take() {
            kill_worker(worker).await;
        }
    }

    async fn recycle(&mut self, slot: usize) {
        if let Some(worker) = self.slots[slot].take() {
            stop_worker(worker).await;
        }
    }

    async fn after_request(&mut self, slot: usize) {
        let due = match self.slots[slot].as_mut() {
            Some(worker) => {
                worker.served += 1;
                self.recycle_requests > 0 && worker.served >= self.recycle_requests
            }
            None => false,
        };
        if due {
            self.recycle(slot).await;
        }
    }

    async fn receive_until(
        &mut self,
        slot: usize,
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
        let reply = {
            let worker = self.slots[slot]
                .as_mut()
                .ok_or_else(|| Error::Child(format!("{label}: warm worker missing")))?;
            tokio::time::timeout(remaining, worker.receive()).await
        };
        match reply {
            Err(_) => Err(timeout_error()),
            Ok(Err(message)) => Err(Error::Child(format!("{label}: {message}"))),
            Ok(Ok(reply)) => Ok(reply),
        }
    }

    async fn call(&mut self, slot: usize, label: &str, mut request: Value) -> Result<Value, Error> {
        if let Some(fields) = request.as_object_mut() {
            fields
                .entry("timeout")
                .or_insert_with(|| json!(self.timeout_secs));
        }
        self.ensure(slot)?;
        let started = std::time::Instant::now();
        let sent = {
            let worker = self.slots[slot].as_mut().expect("ensured worker");
            worker.send(&request).await
        };
        if let Err(message) = sent {
            self.reset(slot).await;
            return Err(Error::Child(format!("{label}: {message}")));
        }
        match self.receive_until(slot, label, started, self.timeout).await {
            Ok(reply) => {
                self.after_request(slot).await;
                Ok(reply)
            }
            Err(err) => {
                self.reset(slot).await;
                Err(err)
            }
        }
    }

    async fn shutdown(&mut self) {
        for slot in 0..self.slots.len() {
            if let Some(worker) = self.slots[slot].take() {
                stop_worker(worker).await;
            }
        }
    }
}

async fn kill_worker(mut worker: Worker) {
    let _ = worker.child.start_kill();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), worker.child.wait()).await;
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
    slot: usize,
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
    scan_errors: HashMap<String, ScanFailure>,
    specs_failure: Option<ScanFailure>,
    specs: Option<Vec<BundleSpec>>,
    specs_checked: Option<Instant>,
    last_cleanup: Option<Instant>,
    listener: Option<PgListener>,
}

impl DagProcessor {
    pub async fn start(config: Config) -> Result<Self, Error> {
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| Error::Database(sqlx::Error::PoolClosed))?;
        let stale_after = number("scheduler", "scheduler_health_check_threshold", 30.0);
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
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());
        let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());
        let job_id: i32 = sqlx::query_scalar(
            r#"
            insert into job (state, job_type, start_date, latest_heartbeat, executor_class, hostname, unixname)
            values ('running', 'DagProcessorJob', now(), now(), null, $1, $2)
            returning id
            "#,
        )
        .bind(hostname)
        .bind(unixname)
        .fetch_one(pool)
        .await?;
        println!("airflow-dagproc: job {job_id} started");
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
            scan_errors: HashMap::new(),
            specs_failure: None,
            specs: None,
            specs_checked: None,
            last_cleanup: None,
            listener,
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
        self.heartbeat().await?;
        ensure_private_dir(Path::new(&self.config.workdir))
            .map_err(|err| Error::Child(format!("{}: {err}", self.config.workdir)))?;

        let (specs, specs_refreshed) = self.current_specs().await?;
        if !self.config.incremental || specs_refreshed {
            airflow_bundle::sync(self.pool, &specs).await?;
        }
        let mut actions = 0;

        // Priority reparse requests (`PUT /parseDagFile`) run before the scan, and their files are
        // not parsed again by it because the pass below records them in `parsed`.
        let bundle_names: Vec<String> = specs.iter().map(|spec| spec.name.clone()).collect();
        let mut priority_due: Vec<(String, String, String)> = Vec::new();
        for (bundle_name, relative) in store::claim_priority_files(self.pool, &bundle_names).await?
        {
            if let Some(spec) = specs.iter().find(|spec| spec.name == bundle_name) {
                let local_root = self.config.local_root(&spec.path);
                priority_due.push((
                    bundle_name,
                    spec.path.clone(),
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
        let callbacks =
            store::claim_callbacks(self.pool, &bundle_names, self.config.max_callbacks_per_loop)
                .await?;
        if !callbacks.is_empty() {
            let mut groups: HashMap<(String, String), Vec<Value>> = HashMap::new();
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
                groups
                    .entry((row.bundle_name, filepath))
                    .or_default()
                    .push(json!({"req_class": row.req_class, "req_data": row.req_data}));
            }
            let mut manifest = Vec::new();
            for ((bundle_name, filepath), requests) in groups {
                if let Some(spec) = specs.iter().find(|spec| spec.name == bundle_name) {
                    manifest.push(json!({
                        "file": format!("{}/{}", spec.path, filepath),
                        "bundle_path": spec.path,
                        "bundle_name": bundle_name,
                        "requests": requests,
                    }));
                }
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
                    let text = std::fs::read_to_string(&path)
                        .map_err(|err| Error::Child(format!("{}: {err}", path.display())))?;
                    let result: Value =
                        serde_json::from_str(&text).map_err(|err| Error::Json(err.to_string()))?;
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
        for spec in &specs {
            let outcome = self.scan_bundle(spec).await;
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
            let local_root = self.config.local_root(&spec.path);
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
            let names = observed_names(files);
            let inventory_changed = self
                .live_files
                .get(&spec.name)
                .is_none_or(|previous| previous != &names);
            if inventory_changed {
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
                let changed = match self.parsed.get(&key) {
                    None => true,
                    Some(state) => match &state.snapshot {
                        None => true,
                        Some(snapshot) => {
                            if snapshot.stamp != file.stamp {
                                true
                            } else if snapshot.hash.is_some() && file.stamp.is_ambiguous(now) {
                                let path = local_root.join(&file.relative);
                                match (snapshot.hash, current_hash(&path)) {
                                    (Some(recorded), Some(current)) => recorded != current,
                                    _ => false,
                                }
                            } else {
                                false
                            }
                        }
                    },
                };
                if changed {
                    urgent.push((spec.name.clone(), spec.path.clone(), file.relative.clone()));
                } else if self.parsed.get(&key).is_some_and(|state| {
                    state.parsed_at.elapsed().as_secs_f64() >= self.config.min_file_process_interval
                }) {
                    periodic.push((spec.name.clone(), spec.path.clone(), file.relative.clone()));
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

        let (batch, pending) = if !urgent.is_empty() {
            let pending = !periodic.is_empty();
            (urgent, pending)
        } else if !periodic.is_empty() {
            let chunk = (self.workers.size() * PERIODIC_CHUNK_PER_SLOT).max(1);
            let pending = periodic.len() > chunk;
            periodic.truncate(chunk);
            (periodic, pending)
        } else {
            (Vec::new(), false)
        };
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
            actions += self.write_next_runs(&parsed, &live).await?;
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
            let files = match self.discover(&spec.path).await {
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
                if fresh && !priority_keys.contains(&key) {
                    due.push((spec.name.clone(), spec.path.clone(), relative));
                }
            }
        }
        for (bundle_name, files) in &live {
            for dag_id in store::mark_stale(self.pool, bundle_name, files).await? {
                println!("airflow-dagproc: {dag_id} is stale");
                actions += 1;
            }
        }
        if due.is_empty() {
            return Ok(PassOutcome {
                actions,
                periodic_pending: false,
            });
        }
        println!("airflow-dagproc: parsing {} file(s)", due.len());
        let started = std::time::Instant::now();
        let parsed = self.parse_batch(&due, "parse").await?;
        actions += parsed.len();
        println!(
            "airflow-dagproc: {} file(s) parsed in {:.1}s",
            parsed.len(),
            started.elapsed().as_secs_f64()
        );
        actions += self.write_next_runs(&parsed, &live).await?;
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
            let (mode, request) = if spec.custom_importers {
                (
                    "list_definitions",
                    json!({
                        "mode": "list_definitions",
                        "bundle_name": spec.name,
                        "root": spec.path,
                        "safe_mode": self.config.dag_discovery_safe_mode,
                    }),
                )
            } else {
                (
                    "discover",
                    json!({
                        "mode": "discover",
                        "bundle_name": spec.name,
                        "root": spec.path,
                        "safe_mode": self.config.dag_discovery_safe_mode,
                    }),
                )
            };
            let listed = self.workers.call(0, mode, request).await;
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

    async fn scan_bundle(&mut self, spec: &BundleSpec) -> Result<Vec<DiscoveredFile>, String> {
        let local_root = self.config.local_root(&spec.path);
        if spec.custom_importers || self.config.custom_might_contain_dag {
            return self.scan_python_bundle(spec, &local_root).await;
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
        self.specs = Some(specs.clone());
        Ok((specs, true))
    }

    async fn cleanup_stale(&mut self, specs: &[BundleSpec]) -> Result<usize, Error> {
        if !self.config.incremental {
            return Ok(0);
        }
        let due = self
            .last_cleanup
            .is_none_or(|at| at.elapsed().as_secs_f64() >= self.config.parsing_cleanup_interval);
        if !due {
            return Ok(0);
        }
        self.last_cleanup = Some(std::time::Instant::now());
        let active: Vec<String> = specs.iter().map(|spec| spec.name.clone()).collect();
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

    async fn parse_batch(
        &mut self,
        files: &[(String, String, String)],
        mode: &str,
    ) -> Result<Vec<ParsedFile>, Error> {
        if files.is_empty() {
            return Ok(Vec::new());
        }
        let mut snapshots = HashMap::new();
        if self.config.incremental {
            for (bundle_name, bundle_path, relative) in files {
                let path = self.config.local_root(bundle_path).join(relative);
                snapshots.insert(
                    (bundle_name.clone(), relative.clone()),
                    snapshot_file(&path),
                );
            }
        }
        let parsed = self.parse_files(files, mode).await?;
        for result in &parsed {
            self.persist(result).await?;
            let legacy_skip =
                !self.config.incremental && mode != "priority" && result.dags.is_empty();
            if legacy_skip {
                continue;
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
        }
        Ok(parsed)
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
            .call(0, "bundles", json!({"mode": "bundles"}))
            .await?;
        let result = reply.get("result").cloned().unwrap_or(Value::Null);
        let text = serde_json::to_string(&result).map_err(|err| Error::Json(err.to_string()))?;
        airflow_bundle::parse_specs(&text).map_err(|err| Error::Json(err.to_string()))
    }

    async fn discover(&mut self, root: &str) -> Result<Vec<String>, Error> {
        let reply = self
            .workers
            .call(0, "discover", json!({"mode": "discover", "root": root}))
            .await?;
        serde_json::from_value(reply.get("result").cloned().unwrap_or(Value::Null))
            .map_err(|err| Error::Json(err.to_string()))
    }

    async fn parse_files(
        &mut self,
        due: &[(String, String, String)],
        mode: &str,
    ) -> Result<Vec<ParsedFile>, Error> {
        let serializer = match std::env::var("RUST_DAGPROC_SERIALIZER").as_deref() {
            Ok("python") => "python",
            _ => "rust",
        };
        let manifest: Vec<Value> = due
            .iter()
            .map(|(bundle_name, bundle_path, relative)| {
                json!({
                    "file": format!("{bundle_path}/{relative}"),
                    "bundle_path": bundle_path,
                    "bundle_name": bundle_name,
                    "serializer": serializer,
                })
            })
            .collect();
        let out = self.manifest_round(mode, mode, &manifest).await?;
        // Each output carries the index of its manifest entry: the per-shard file names are
        // numeric, so their directory order is not the manifest order ("10.json" < "2.json").
        let mut results: Vec<Option<ParsedFile>> = due.iter().map(|_| None).collect();
        for (index, path) in out {
            let text = std::fs::read_to_string(&path)
                .map_err(|err| Error::Child(format!("{}: {err}", path.display())))?;
            let result: ParsedFile =
                serde_json::from_str(&text).map_err(|err| Error::Json(err.to_string()))?;
            if let Some(slot) = results.get_mut(index) {
                *slot = Some(result);
            }
        }
        // The Rust serializer owns the 3.4.1 document schema. An IR construct it does not know
        // falls back to the Python serializer for that Dag only, never failing the whole file.
        let mut fallback: Vec<(usize, Vec<String>, String)> = Vec::new();
        for (index, result) in results.iter_mut().enumerate() {
            let Some(result) = result else {
                continue;
            };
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
            if !failed.is_empty() {
                fallback.push((index, failed, reasons.join("; ")));
            }
        }
        if !fallback.is_empty() {
            let count: usize = fallback.iter().map(|(_, dags, _)| dags.len()).sum();
            println!("airflow-dagproc: rust serializer fell back to Python for {count} dag(s)");
            let fallback_manifest: Vec<Value> = fallback
                .iter()
                .filter_map(|(index, _, _)| due.get(*index))
                .map(|(bundle_name, bundle_path, relative)| {
                    json!({
                        "file": format!("{bundle_path}/{relative}"),
                        "bundle_path": bundle_path,
                        "bundle_name": bundle_name,
                        "serializer": "python",
                    })
                })
                .collect();
            let fallback_out = self
                .manifest_round("fallback", "parse", &fallback_manifest)
                .await?;
            for (position, path) in fallback_out {
                let Some((index, failed_ids, reason)) = fallback.get(position) else {
                    continue;
                };
                println!(
                    "airflow-dagproc: Python fallback for {}: {reason}",
                    failed_ids.join(", ")
                );
                let text = std::fs::read_to_string(&path)
                    .map_err(|err| Error::Child(format!("{}: {err}", path.display())))?;
                let fallback_result: ParsedFile =
                    serde_json::from_str(&text).map_err(|err| Error::Json(err.to_string()))?;
                let Some(result) = results.get_mut(*index).and_then(Option::as_mut) else {
                    continue;
                };
                let relative = result.relative.clone();
                for (name, trace) in &fallback_result.import_errors {
                    result
                        .import_errors
                        .entry(name.clone())
                        .or_insert_with(|| trace.clone());
                }
                for dag_id in failed_ids {
                    if let Some(fallback_dag) = fallback_result
                        .dags
                        .iter()
                        .find(|dag| &dag.dag_id == dag_id && !dag.data.is_null())
                    {
                        if let Some(dag) = result.dags.iter_mut().find(|dag| &dag.dag_id == dag_id)
                        {
                            dag.data = fallback_dag.data.clone();
                        }
                    } else {
                        // A Dag that disappears would leave no trace in the UI: keep an import
                        // error for the file when the fallback cannot produce it either.
                        result.dags.retain(|dag| &dag.dag_id != dag_id);
                        result.import_errors.entry(relative.clone()).or_insert_with(|| {
                            format!(
                                "Dag {dag_id} could not be serialized by the Python fallback: {reason}"
                            )
                        });
                    }
                }
            }
        }
        Ok(results.into_iter().flatten().collect())
    }

    async fn persist(&mut self, result: &ParsedFile) -> Result<(), Error> {
        let relative = result.relative.clone();
        let has_import_errors = !result.import_errors.is_empty();
        // Duplicate dag_id warnings compare against the rows as they were before this file's
        // write (`collection.py:660-668`).
        let parsed: Vec<(String, String)> = result
            .dags
            .iter()
            .map(|dag| (dag.dag_id.clone(), dag_relative(dag, result)))
            .collect();
        let duplicates = store::duplicate_warnings(self.pool, &result.bundle_name, &parsed).await?;
        let mut tx = self.pool.begin().await?;
        for dag in &result.dags {
            let row = airflow_dagrow::project(&dag.data).map_err(Error::DagRow)?;
            let dag_fileloc = dag.data["dag"]["fileloc"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| result.fileloc.clone());
            let dag_relative_loc = dag_relative(dag, result);
            let facts = airflow_dagrow::Facts {
                bundle_name: result.bundle_name.clone(),
                bundle_version: None,
                fileloc: dag_fileloc.clone(),
                relative_fileloc: Some(dag_relative_loc),
                last_parse_duration: result.duration,
                has_import_errors,
                exceeds_max_non_backfill: false,
                is_paused_at_creation: self.config.dags_are_paused_at_creation,
                is_paused_upon_creation: dag.data["dag"]
                    .get("is_paused_upon_creation")
                    .and_then(Value::as_bool),
                next: None,
            };
            airflow_dagrow::upsert_dag(&mut tx, &dag.dag_id, &row, &facts).await?;
            let tags: Vec<String> = dag.data["dag"]["tags"]
                .as_array()
                .map(|tags| {
                    tags.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            airflow_dagrow::sync_tags(&mut tx, &dag.dag_id, &tags).await?;
            let write = airflow_serialized::DagWrite {
                dag_id: &dag.dag_id,
                bundle_name: &result.bundle_name,
                bundle_version: None,
                data: &dag.data,
                fileloc: &dag_fileloc,
                source_code: dag
                    .source_code
                    .as_deref()
                    .or(result.source_code.as_deref())
                    .unwrap_or(""),
                language: dag.language.as_deref().unwrap_or("python"),
                min_update_interval: self.config.min_serialized_update_interval,
            };
            match airflow_serialized::write_dag(&mut tx, &write).await {
                Ok(_) => {}
                Err(airflow_serialized::WriteError::VersionLocked) => {
                    println!(
                        "airflow-dagproc: version of {} is locked; retrying next loop",
                        dag.dag_id
                    );
                }
                Err(err) => return Err(Error::Write(err)),
            }
        }
        // `AssetModelOperation` and `update_dag_asset_expression` run after every Dag row of the
        // file, in the same transaction (`serialization/definitions/dag.py:257-276`).
        let documents: Vec<(&str, &Value)> = result
            .dags
            .iter()
            .map(|dag| (dag.dag_id.as_str(), &dag.data))
            .collect();
        let collected = airflow_dagrow::assets::collect(&documents).map_err(Error::DagRow)?;
        let ids = airflow_dagrow::assets::sync(&mut tx, &collected)
            .await
            .map_err(Error::DagWrite)?;
        airflow_dagrow::assets::update_expressions(&mut tx, &documents, &ids)
            .await
            .map_err(Error::DagWrite)?;
        tx.commit().await?;
        let errors: Vec<(String, String)> = result
            .import_errors
            .iter()
            .map(|(name, trace)| (name.clone(), trace.clone()))
            .collect();
        let mut files_parsed = vec![relative];
        files_parsed.extend(result.parsed_definitions.iter().cloned());
        files_parsed.extend(result.import_errors.keys().cloned());
        store::import_errors(self.pool, &result.bundle_name, &files_parsed, &errors).await?;
        for dag in &result.dags {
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
            store::replace_warnings(self.pool, &dag.dag_id, &warnings).await?;
        }
        Ok(())
    }

    /// Second round: the timetable turns each dag's reference run into its next slot. Built-in
    /// timetables are computed natively; only custom/plugin timetables go to the Python child.
    async fn write_next_runs(
        &mut self,
        parsed: &[ParsedFile],
        live: &HashMap<String, Vec<String>>,
    ) -> Result<usize, Error> {
        let references: HashMap<String, Option<Value>> =
            store::next_run_rows(self.pool).await?.into_iter().collect();
        let mut live_dags: Vec<&ParsedDag> = Vec::new();
        for result in parsed {
            if live
                .get(&result.bundle_name)
                .is_some_and(|files| files.iter().any(|file| file == &result.relative))
            {
                live_dags.extend(result.dags.iter());
            }
        }
        if live_dags.is_empty() {
            return Ok(0);
        }
        let now = chrono::Utc::now();
        let mut plugin_manifest = Vec::new();
        let mut actions = 0;
        for dag in &live_dags {
            let reference = references.get(&dag.dag_id).and_then(Option::as_ref);
            match crate::next_run::compute_next_run(&dag.data, reference, now) {
                Ok(next) => {
                    let next = next.unwrap_or_default();
                    store::upsert_next_run(self.pool, &dag.dag_id, &next).await?;
                    actions += 1;
                }
                Err(crate::next_run::NextRunError::Plugin(_)) => {
                    plugin_manifest.push(json!({
                        "dag_id": dag.dag_id,
                        "data": dag.data,
                        "reference_run": reference,
                        "restriction": crate::next_run::restriction_fields(&dag.data)
                            .map_err(|err| Error::Child(format!("next run for {}: {err}", dag.dag_id)))?,
                    }));
                }
                Err(err) => {
                    return Err(Error::Child(format!("next run for {}: {err}", dag.dag_id)));
                }
            }
        }
        if plugin_manifest.is_empty() {
            return Ok(actions);
        }
        println!(
            "airflow-dagproc: computing next runs for {} plugin timetable dag(s)",
            plugin_manifest.len()
        );
        let out = self
            .manifest_round("next", "next-runs", &plugin_manifest)
            .await?;
        for (_, path) in out {
            let text = std::fs::read_to_string(&path)
                .map_err(|err| Error::Child(format!("{}: {err}", path.display())))?;
            let payload: Value =
                serde_json::from_str(&text).map_err(|err| Error::Json(err.to_string()))?;
            let dag_id = payload
                .get("dag_id")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::Json("next-run child result has no dag_id".into()))?;
            if let Some(error) = payload.get("error").and_then(Value::as_str) {
                return Err(Error::Child(format!("next run for {dag_id}: {error}")));
            }
            let next = next_run_from_child(payload.get("next"))?;
            store::upsert_next_run(self.pool, dag_id, &next.unwrap_or_default()).await?;
            actions += 1;
        }
        Ok(actions)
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
        let name_dir = Path::new(&self.config.workdir).join(name);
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
                slot,
                offset,
                host_out,
                guard: std::time::Duration::from_secs_f64(guard_secs),
                request: json!({
                    "mode": mode,
                    "manifest": child_manifest,
                    "out_dir": child_out,
                    "timeout": self.config.child_timeout,
                    "guard": guard_secs,
                }),
            });
            offset = end;
        }
        for plan in &plans {
            self.workers.ensure(plan.slot)?;
        }
        let started = std::time::Instant::now();
        for plan in &plans {
            let sent = {
                let worker = self.workers.slots[plan.slot]
                    .as_mut()
                    .expect("worker ensured");
                worker.send(&plan.request).await
            };
            if let Err(message) = sent {
                for other in &plans {
                    self.workers.reset(other.slot).await;
                }
                return Err(Error::Child(format!("{mode}: {message}")));
            }
        }
        let mut first_error: Option<Error> = None;
        for plan in &plans {
            if let Err(err) = self
                .workers
                .receive_until(plan.slot, mode, started, plan.guard)
                .await
            {
                self.workers.reset(plan.slot).await;
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }
        for plan in &plans {
            self.workers.after_request(plan.slot).await;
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

pub async fn run(max_runs: Option<u32>) -> Result<(), Error> {
    let mut config = Config::from_env();
    config.max_runs = max_runs;
    let mut processor = DagProcessor::start(config).await?;
    processor.run(max_runs).await
}

#[cfg(test)]
mod tests {
    use super::*;

    const FAKE_WORKER: &str = r#"#!/bin/sh
counter="$1"
echo spawn >> "$counter"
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
            bundle_root_map: Vec::new(),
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

    /// Writes one result per manifest entry: entry 10 needs the Python fallback. The fallback
    /// round writes a Dag for index 0 unless a `fallback-empty` marker sits next to the script.
    const FAKE_PARSE_WORKER: &str = r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"mode":"shutdown"'*) exit 0 ;;
  esac
  out=$(printf '%s\n' "$line" | sed -n 's/.*"out_dir":"\([^"]*\)".*/\1/p')
  manifest=$(printf '%s\n' "$line" | sed -n 's/.*"manifest":"\([^"]*\)".*/\1/p')
  mkdir -p "$out"
  case "$manifest" in
    */fallback/*)
      if [ -e "$(dirname "$0")/fallback-empty" ]; then
        printf '%s' '{"fileloc":"/b/f10.py","relative":"f10.py","bundle_name":"b","dags":[]}' > "$out/0.json"
      else
        printf '%s' '{"fileloc":"/b/f10.py","relative":"f10.py","bundle_name":"b","dags":[{"dag_id":"dag10","data":{"fallback":true}}]}' > "$out/0.json"
      fi
      ;;
    *)
      i=0
      while [ "$i" -lt 12 ]; do
        if [ "$i" -eq 10 ]; then
          printf '%s' '{"fileloc":"/b/f10.py","relative":"f10.py","bundle_name":"b","dags":[{"dag_id":"dag10","ir":{"k":"bogus"}}]}' > "$out/$i.json"
        else
          printf '{"fileloc":"/b/f%s.py","relative":"f%s.py","bundle_name":"b","dags":[{"dag_id":"dag%s","data":{"n":%s}}]}' "$i" "$i" "$i" "$i" > "$out/$i.json"
        fi
        i=$((i + 1))
      done
      ;;
  esac
  printf '{"ok":true,"failures":0}\n'
done
"#;

    fn parse_processor(root: &Path) -> DagProcessor {
        let script = root.join("parse-worker.sh");
        std::fs::write(&script, FAKE_PARSE_WORKER).expect("fake parse worker");
        let mut config = config(
            vec!["sh".to_string(), script.to_string_lossy().to_string()],
            5.0,
        );
        config.workdir = root.to_string_lossy().to_string();
        config.child_work = root.to_string_lossy().to_string();
        let workers = WarmPool::new(&config);
        let pool: &'static PgPool = Box::leak(Box::new(
            PgPool::connect_lazy("postgres://localhost/airflow").expect("lazy pool"),
        ));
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
            scan_errors: HashMap::new(),
            specs_failure: None,
            specs: None,
            specs_checked: None,
            last_cleanup: None,
            listener: None,
        }
    }

    fn twelve_files() -> Vec<(String, String, String)> {
        (0..12)
            .map(|index| ("b".to_string(), "/b".to_string(), format!("f{index}.py")))
            .collect()
    }

    #[tokio::test]
    async fn fallback_uses_the_numeric_manifest_index() {
        let root = scratch("fallback-order");
        let mut processor = parse_processor(&root);
        let parsed = processor
            .parse_files(&twelve_files(), "parse")
            .await
            .expect("parse files");
        assert_eq!(
            parsed.len(),
            12,
            "{:?}",
            parsed.iter().map(|r| &r.relative).collect::<Vec<_>>()
        );
        for (index, result) in parsed.iter().enumerate() {
            assert_eq!(result.relative, format!("f{index}.py"));
            if index == 10 {
                assert_eq!(result.dags[0].data["fallback"], Value::Bool(true));
            } else {
                assert_eq!(result.dags[0].data["n"], json!(index));
            }
        }
        processor.workers.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_dag_the_fallback_cannot_produce_leaves_an_import_error() {
        let root = scratch("fallback-error");
        std::fs::write(root.join("fallback-empty"), "").expect("marker");
        let mut processor = parse_processor(&root);
        let parsed = processor
            .parse_files(&twelve_files(), "parse")
            .await
            .expect("parse files");
        let result = parsed
            .iter()
            .find(|result| result.relative == "f10.py")
            .expect("the file is still reported");
        assert!(result.dags.is_empty());
        assert!(result.import_errors.contains_key("f10.py"));
        processor.workers.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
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
            .call(0, "ping", json!({"mode": "ping"}))
            .await
            .expect("first request");
        let second = pool
            .call(0, "ping", json!({"mode": "ping"}))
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
        let crashed = pool.call(0, "crash", json!({"mode": "crash"})).await;
        assert!(matches!(crashed, Err(Error::Child(_))), "{crashed:?}");
        let ok = pool
            .call(0, "ping", json!({"mode": "ping"}))
            .await
            .expect("restarted after crash");
        assert!(ok["pid"].is_number());
        assert_eq!(spawns(&root), 2);

        let started = std::time::Instant::now();
        let timed_out = pool.call(0, "hang", json!({"mode": "hang"})).await;
        assert!(
            matches!(&timed_out, Err(Error::Child(message)) if message.contains("killed after")),
            "{timed_out:?}"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        let ok = pool
            .call(0, "ping", json!({"mode": "ping"}))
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
            .call(0, "ping", json!({"mode": "ping"}))
            .await
            .expect("first request");
        let second = pool
            .call(0, "ping", json!({"mode": "ping"}))
            .await
            .expect("second request");
        assert_eq!(first["pid"], second["pid"]);
        assert_eq!(spawns(&root), 1);
        let third = pool
            .call(0, "ping", json!({"mode": "ping"}))
            .await
            .expect("third request");
        assert_ne!(second["pid"], third["pid"]);
        assert_eq!(spawns(&root), 2);
        pool.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
    }
}
