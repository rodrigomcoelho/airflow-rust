//! `task_instance_mutation_hook` through the Python boundary (F10b-mutation-hook).
//!
//! 3.4.1 runs `airflow.settings.task_instance_mutation_hook`, user code from
//! `airflow_local_settings` or an `airflow.policy` entry point, while task instances are created
//! and refreshed (`models/dagrun.py`, `models/taskinstance.py`). The Rust side never imports user
//! code: one probe child at process start answers whether a hook is registered (it imports
//! airflow only when a candidate exists), and the same child then holds the user code and runs
//! the hook over batches of task instances.
//!
//! With no hook the probe is the whole cost: every write keeps today's SQL and no Python runs per
//! run or per task.

use std::collections::VecDeque;
use std::process::Stdio;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::task_settings::TaskInstanceSettings;

/// The child source, run with `python -c` when no command is configured.
const CHILD: &str = include_str!("../../../scripts/ti_mutation_child.py");
/// Hard limit of one [`mutate`] call, every batch and the waiting for the child included.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// The child is killed after this long without a request.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// The child is recycled after this many batches, so a long scheduler never keeps one process.
const MAX_BATCHES: u32 = 200;
/// Task instances per child request; `RUST_TI_MUTATION_BATCH` tunes it.
const BATCH: usize = 200;
/// Dag documents the child keeps; the parent mirrors the same LRU.
const DAG_CACHE_LIMIT: usize = 4;

const UNKNOWN: u8 = 0;
const ENABLED: u8 = 1;
const DISABLED: u8 = 2;

static HOOK: AtomicU8 = AtomicU8::new(UNKNOWN);
static CLIENT: OnceLock<HookClient> = OnceLock::new();

/// One task instance handed to the hook.
pub struct TiPayload {
    pub id: String,
    pub task_id: String,
    pub run_id: String,
    pub region_id: String,
    pub region_index: i32,
    pub dag_version_id: Option<String>,
    /// Every `task_instance` column of the row, in the form the columns accept.
    pub row: Value,
}

impl TiPayload {
    fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "task_id": self.task_id,
            "run_id": self.run_id,
            "region_id": self.region_id,
            "region_index": self.region_index,
            "dag_version_id": self.dag_version_id,
            "row": self.row,
        })
    }
}

/// The Dag version a batch runs against.
pub struct DagDocument<'a> {
    pub version_id: &'a str,
    pub data: &'a Value,
}

/// Where in 3.4.1 the hook runs.
#[derive(Clone, Copy)]
pub enum Mode {
    /// `_get_task_creator.create_ti`: constructor (first call) then `hook(ti, dag_run=run)`.
    Create,
    /// `refresh_from_task` after clear or for an `up_for_retry` instance: one call.
    Refresh,
    /// `_add_and_prime_mapped_ti`: `hook(ti, dag_run=run)` then `refresh_from_task`.
    Mapped,
}

impl Mode {
    fn as_str(self) -> &'static str {
        match self {
            Mode::Create => "create",
            Mode::Refresh => "refresh",
            Mode::Mapped => "mapped",
        }
    }
}

/// What the hook changed on one task instance.
#[derive(Debug)]
pub struct MutationResult {
    pub id: String,
    pub changes: Map<String, Value>,
}

#[derive(Debug)]
pub enum MutationError {
    /// The child did not answer before the deadline; it was killed.
    Timeout,
    /// The hook raised, changed an identity column or the child died.
    Failed(String),
}

impl std::fmt::Display for MutationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MutationError::Timeout => write!(formatter, "task_instance_mutation_hook timed out"),
            MutationError::Failed(message) => {
                write!(formatter, "task_instance_mutation_hook: {message}")
            }
        }
    }
}

impl std::error::Error for MutationError {}

/// Whether a hook is registered. False until [`initialize`] answered.
pub fn enabled() -> bool {
    HOOK.load(Ordering::Acquire) == ENABLED
}

/// Runs the one probe of this process. Called at startup by the scheduler, the api-server and the
/// execution server; a failed probe is fatal, as the 3.4.1 settings import is.
pub async fn initialize() -> Result<(), String> {
    if HOOK.load(Ordering::Acquire) != UNKNOWN {
        return Ok(());
    }
    match HookClient::connect(ChildCommand::configured(), Limits::default()).await {
        Ok(Some(client)) => {
            // The client first: a reader that sees ENABLED must find it.
            let _ = CLIENT.set(client);
            HOOK.store(ENABLED, Ordering::Release);
            spawn_reaper();
            Ok(())
        }
        Ok(None) => {
            HOOK.store(DISABLED, Ordering::Release);
            Ok(())
        }
        Err(ConnectError::NoInterpreter(message)) => {
            if let Some(path) = local_settings_path() {
                // A hook is configured but cannot run: fail at start, never skip it silently.
                return Err(format!(
                    "airflow_local_settings is at {path} but no Python interpreter could be started: {message}"
                ));
            }
            eprintln!(
                "airflow: task_instance_mutation_hook will not run: no Python interpreter ({message})"
            );
            HOOK.store(DISABLED, Ordering::Release);
            Ok(())
        }
        Err(ConnectError::Failed(message)) => Err(message),
    }
}

/// Runs the hook over `tis` in batches against one long-lived child. Returns no rows when no hook
/// is registered, so the caller keeps its own SQL untouched.
pub async fn mutate(
    mode: Mode,
    dag: &DagDocument<'_>,
    run: &Value,
    tis: &[TiPayload],
) -> Result<Vec<MutationResult>, MutationError> {
    match CLIENT.get() {
        Some(client) if enabled() && !tis.is_empty() => client.mutate(mode, dag, run, tis).await,
        _ => Ok(Vec::new()),
    }
}

/// Merges the hook changes into the base rows and writes them back with one statement for the
/// whole batch. `rows` is keyed by task instance id and holds every column the insert wrote.
pub async fn apply_changes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: &std::collections::HashMap<String, Value>,
    results: &[MutationResult],
) -> Result<(), sqlx::Error> {
    let merged = merged_rows(rows, results)?;
    if merged.is_empty() {
        return Ok(());
    }
    sqlx::query(UPDATE_ROW)
        .bind(Value::Array(merged))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Same as `apply_changes`, but only touches rows still in `expected_state`. Used for retry
/// refresh so a hook result never overwrites a concurrent state transition.
pub async fn apply_changes_when_state(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: &std::collections::HashMap<String, Value>,
    results: &[MutationResult],
    expected_state: &str,
) -> Result<(), sqlx::Error> {
    let merged = merged_rows(rows, results)?;
    if merged.is_empty() {
        return Ok(());
    }
    sqlx::query(UPDATE_ROW_WHEN_STATE)
        .bind(Value::Array(merged))
        .bind(expected_state)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// The full rows `UPDATE_ROW` writes: the inserted row with the hook changes on top. Unchanged
/// columns keep the inserted value, so the update never clobbers a column with NULL.
fn merged_rows(
    rows: &std::collections::HashMap<String, Value>,
    results: &[MutationResult],
) -> Result<Vec<Value>, sqlx::Error> {
    let mut merged = Vec::new();
    for result in results {
        if result.changes.is_empty() {
            continue;
        }
        let Some(Value::Object(base)) = rows.get(&result.id) else {
            return Err(sqlx::Error::Protocol(format!(
                "the hook answered for an unknown task instance {}",
                result.id
            )));
        };
        let mut row = base.clone();
        for (column, value) in &result.changes {
            row.insert(column.clone(), value.clone());
        }
        merged.push(Value::Object(row));
    }
    Ok(merged)
}

/// `jsonb_populate_record` casts every JSON value with the column's own input function, so the
/// row crosses exactly as the columns accept it (ISO timestamps, `\x` bytea, embedded JSONB).
/// Every column of the row is present in the merged JSON, so no column is clobbered with NULL.
const UPDATE_ROW: &str = r#"
update task_instance ti
   set start_date = r.start_date,
       end_date = r.end_date,
       duration = r.duration,
       state = r.state,
       try_number = r.try_number,
       max_tries = r.max_tries,
       working_set = r.working_set,
       archived_reason = r.archived_reason,
       hostname = r.hostname,
       unixname = r.unixname,
       pool = r.pool,
       pool_slots = r.pool_slots,
       queue = r.queue,
       priority_weight = r.priority_weight,
       operator = r.operator,
       custom_operator_name = r.custom_operator_name,
       is_stub = r.is_stub,
       queued_dttm = r.queued_dttm,
       scheduled_dttm = r.scheduled_dttm,
       queued_by_job_id = r.queued_by_job_id,
       last_heartbeat_at = r.last_heartbeat_at,
       pid = r.pid,
       executor = r.executor,
       executor_config = r.executor_config,
       -- The insert stamps updated_at but the hook saw it unset, as in 3.4.1 (the flush is
       -- after the hook): an untouched column keeps the inserted value.
       updated_at = coalesce(r.updated_at, ti.updated_at),
       rendered_map_index = r.rendered_map_index,
       context_carrier = r.context_carrier,
       external_executor_id = r.external_executor_id,
       trigger_id = r.trigger_id,
       trigger_timeout = r.trigger_timeout,
       next_method = r.next_method,
       next_kwargs = r.next_kwargs,
       task_display_name = r.task_display_name,
       retry_delay_override = r.retry_delay_override,
       retry_reason = r.retry_reason,
       retry_at = r.retry_at
  from jsonb_array_elements($1::jsonb) as element,
       jsonb_populate_record(null::task_instance, element) as r
 where ti.id = r.id
"#;

/// Same as `UPDATE_ROW` but only for rows still in the expected state, so a stale refresh
/// never overwrites a concurrent scheduler transition.
const UPDATE_ROW_WHEN_STATE: &str = r#"
update task_instance ti
   set start_date = r.start_date,
       end_date = r.end_date,
       duration = r.duration,
       state = r.state,
       try_number = r.try_number,
       max_tries = r.max_tries,
       working_set = r.working_set,
       archived_reason = r.archived_reason,
       hostname = r.hostname,
       unixname = r.unixname,
       pool = r.pool,
       pool_slots = r.pool_slots,
       queue = r.queue,
       priority_weight = r.priority_weight,
       operator = r.operator,
       custom_operator_name = r.custom_operator_name,
       is_stub = r.is_stub,
       queued_dttm = r.queued_dttm,
       scheduled_dttm = r.scheduled_dttm,
       queued_by_job_id = r.queued_by_job_id,
       last_heartbeat_at = r.last_heartbeat_at,
       pid = r.pid,
       executor = r.executor,
       executor_config = r.executor_config,
       updated_at = coalesce(r.updated_at, ti.updated_at),
       rendered_map_index = r.rendered_map_index,
       context_carrier = r.context_carrier,
       external_executor_id = r.external_executor_id,
       trigger_id = r.trigger_id,
       trigger_timeout = r.trigger_timeout,
       next_method = r.next_method,
       next_kwargs = r.next_kwargs,
       task_display_name = r.task_display_name,
       retry_delay_override = r.retry_delay_override,
       retry_reason = r.retry_reason,
       retry_at = r.retry_at
  from jsonb_array_elements($1::jsonb) as element,
       jsonb_populate_record(null::task_instance, element) as r
 where ti.id = r.id
   and ti.state is not distinct from $2::text
"#;

/// The `dag_run` fields the hook can read, as the child rebuilds them. The run row is already
/// written when 3.4.1 calls the hook, so it is read back here.
pub async fn run_payload(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    dag_id: &str,
    run_id: &str,
) -> Result<Value, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select id, dag_id, run_id, queued_at, logical_date, start_date, end_date, state, run_type,
               conf, data_interval_start, data_interval_end, run_after, triggered_by,
               triggering_user_name, partition_key, bundle_version, clear_number,
               created_dag_version_id::text as created_dag_version_id
          from dag_run
         where dag_id = $1 and run_id = $2
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_one(&mut **tx)
    .await?;
    use sqlx::Row;
    let datetime = |name: &str| -> Value {
        row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>(name)
            .ok()
            .flatten()
            .map(|value| Value::String(crate::dags_write::python_isoformat(value)))
            .unwrap_or(Value::Null)
    };
    Ok(json!({
        "id": row.get::<i32, _>("id"),
        "dag_id": row.get::<String, _>("dag_id"),
        "run_id": row.get::<String, _>("run_id"),
        "queued_at": datetime("queued_at"),
        "logical_date": datetime("logical_date"),
        "start_date": datetime("start_date"),
        "end_date": datetime("end_date"),
        "state": row.get::<Option<String>, _>("state"),
        "run_type": row.get::<Option<String>, _>("run_type"),
        "conf": row.try_get::<Option<Value>, _>("conf").ok().flatten().unwrap_or_else(|| json!({})),
        "data_interval_start": datetime("data_interval_start"),
        "data_interval_end": datetime("data_interval_end"),
        "run_after": datetime("run_after"),
        "triggered_by": row.get::<Option<String>, _>("triggered_by"),
        "triggering_user_name": row.get::<Option<String>, _>("triggering_user_name"),
        "partition_key": row.get::<Option<String>, _>("partition_key"),
        "bundle_version": row.get::<Option<String>, _>("bundle_version"),
        "clear_number": row.get::<i32, _>("clear_number"),
        "created_dag_version_id": row.get::<Option<String>, _>("created_dag_version_id"),
    }))
}

/// The `task_instance` row a new instance is inserted with, as the hook sees it and as the
/// batch update re-writes it. Every column is present.
#[allow(clippy::too_many_arguments)]
pub fn new_row(
    id: &str,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    region_id: &str,
    region_index: i32,
    dag_version_id: &str,
    unixname: &str,
    settings: &TaskInstanceSettings,
    context_carrier: &Value,
) -> Value {
    json!({
        "id": id,
        "task_id": task_id,
        "dag_id": dag_id,
        "run_id": run_id,
        "region_index": region_index,
        "region_id": region_id,
        // The insert writes neither date: a fresh 3.4.1 task instance has them unset.
        "start_date": Value::Null,
        "end_date": Value::Null,
        "duration": Value::Null,
        "state": Value::Null,
        "try_number": 0,
        "max_tries": settings.max_tries,
        "working_set": true,
        "archived_reason": Value::Null,
        "hostname": "",
        "unixname": unixname,
        "pool": settings.pool,
        "pool_slots": settings.pool_slots,
        "queue": settings.queue,
        "priority_weight": settings.priority_weight,
        "operator": settings.operator,
        "custom_operator_name": settings.custom_operator_name,
        "is_stub": settings.is_stub,
        "queued_dttm": Value::Null,
        "scheduled_dttm": Value::Null,
        "queued_by_job_id": Value::Null,
        "last_heartbeat_at": Value::Null,
        "pid": Value::Null,
        "executor": settings.executor,
        "executor_config": settings.executor_config.as_deref().map(bytea).unwrap_or(Value::Null),
        "updated_at": Value::Null,
        "rendered_map_index": Value::Null,
        "context_carrier": json!({ "__var": context_carrier, "__type": "dict" }),
        "external_executor_id": Value::Null,
        "trigger_id": Value::Null,
        "trigger_timeout": Value::Null,
        "next_method": Value::Null,
        "next_kwargs": Value::Null,
        "task_display_name": settings.task_display_name,
        "dag_version_id": dag_version_id,
        "retry_delay_override": Value::Null,
        "retry_reason": Value::Null,
        "retry_at": Value::Null,
    })
}

/// Stored bytes as the `bytea` string Postgres parses.
pub fn bytea(bytes: &[u8]) -> Value {
    let mut text = String::with_capacity(2 + bytes.len() * 2);
    text.push_str("\\x");
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(text, "{byte:02x}");
    }
    Value::String(text)
}

// ---------------------------------------------------------------------------------------------
// The child process
// ---------------------------------------------------------------------------------------------

/// How a child is started: a configured shell command, or `python -c` with the embedded source.
enum ChildCommand {
    Shell(String),
    Python(String),
}

impl ChildCommand {
    fn configured() -> Self {
        if let Ok(line) = std::env::var("RUST_TI_MUTATION_CHILD") {
            return ChildCommand::Shell(line);
        }
        let python = std::env::var("RUST_TI_MUTATION_PYTHON")
            .or_else(|_| std::env::var("RUST_SCHEDULER_PYTHON"))
            .or_else(|_| std::env::var("RUST_WORKER_PYTHON"))
            .unwrap_or_else(|_| "python3.13".to_string());
        ChildCommand::Python(python)
    }

    fn command(&self) -> tokio::process::Command {
        let mut command = match self {
            ChildCommand::Shell(line) => {
                let mut command = tokio::process::Command::new("sh");
                command.arg("-c").arg(line);
                command
            }
            ChildCommand::Python(python) => {
                let mut command = tokio::process::Command::new(python);
                command.arg("-c").arg(CHILD);
                command
            }
        };
        // Every start, respawns included: the child builds sys.path from these, not from its own
        // guess of the environment.
        let (home, plugins) = sys_path_folders();
        command
            .env("RUST_TI_MUTATION_AIRFLOW_HOME", home)
            .env("RUST_TI_MUTATION_PLUGINS_FOLDER", plugins);
        command
    }
}

#[derive(Clone, Copy)]
struct Limits {
    call: Duration,
    idle: Duration,
    max_batches: u32,
    batch: usize,
}

impl Default for Limits {
    fn default() -> Self {
        let batch = std::env::var("RUST_TI_MUTATION_BATCH")
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|value| *value > 0)
            .unwrap_or(BATCH);
        Self {
            call: CALL_TIMEOUT,
            idle: IDLE_TIMEOUT,
            max_batches: MAX_BATCHES,
            batch,
        }
    }
}

#[derive(Default)]
struct State {
    child: Option<ChildIo>,
    /// Dag versions the current child holds, least recently used first: the child keeps the same
    /// `DAG_CACHE_LIMIT` entries in the same order.
    sent: VecDeque<(String, String)>,
    batches: u32,
    next_id: u64,
    last_used: Option<Instant>,
}

struct ChildIo {
    process: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl ChildIo {
    async fn exchange(&mut self, request: &Value) -> Result<Value, String> {
        let mut payload = request.to_string();
        payload.push('\n');
        self.stdin
            .write_all(payload.as_bytes())
            .await
            .map_err(|error| format!("writing to the hook child: {error}"))?;
        self.stdin
            .flush()
            .await
            .map_err(|error| format!("writing to the hook child: {error}"))?;
        let mut line = String::new();
        match self.stdout.read_line(&mut line).await {
            Ok(0) => Err("the hook child exited without an answer".to_string()),
            Ok(_) => {
                serde_json::from_str(&line).map_err(|error| format!("hook child protocol: {error}"))
            }
            Err(error) => Err(format!("reading the hook child: {error}")),
        }
    }

    async fn startup(&mut self) -> Result<bool, String> {
        let mut line = String::new();
        match self.stdout.read_line(&mut line).await {
            Ok(0) => Err("the hook child exited at startup".to_string()),
            Ok(_) => {
                let value: Value = serde_json::from_str(&line)
                    .map_err(|error| format!("hook child protocol: {error}"))?;
                if value.get("ok").and_then(Value::as_bool) != Some(true) {
                    return Err(error_message(&value));
                }
                Ok(value.get("hook").and_then(Value::as_bool).unwrap_or(false))
            }
            Err(error) => Err(format!("reading the hook child: {error}")),
        }
    }
}

enum SpawnError {
    NoInterpreter(String),
    Failed(String),
}

impl std::fmt::Display for SpawnError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SpawnError::NoInterpreter(message) | SpawnError::Failed(message) => {
                write!(formatter, "{message}")
            }
        }
    }
}

#[derive(Debug)]
enum ConnectError {
    NoInterpreter(String),
    Failed(String),
}

impl State {
    fn idle(&self, idle: Duration) -> bool {
        self.last_used.is_some_and(|last| last.elapsed() >= idle)
    }

    async fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.process.kill().await;
            let _ = child.process.wait().await;
        }
        self.sent.clear();
        self.batches = 0;
    }

    /// Starts one child and consumes its startup line, which every start writes.
    async fn spawn(&mut self, command: &ChildCommand) -> Result<bool, SpawnError> {
        let mut process = command
            .command()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    SpawnError::NoInterpreter(error.to_string())
                } else {
                    SpawnError::Failed(format!("cannot start the hook child: {error}"))
                }
            })?;
        let stdin = process.stdin.take().expect("piped stdin");
        let stdout = BufReader::new(process.stdout.take().expect("piped stdout"));
        let mut child = ChildIo {
            process,
            stdin,
            stdout,
        };
        let hook = child.startup().await.map_err(SpawnError::Failed)?;
        self.child = Some(child);
        self.sent.clear();
        self.batches = 0;
        self.next_id = 0;
        self.last_used = Some(Instant::now());
        Ok(hook)
    }

    fn document_for(&mut self, dag: &DagDocument<'_>) -> Value {
        let hash = document_hash(dag.data);
        let position = self
            .sent
            .iter()
            .position(|(version, _)| version == dag.version_id);
        if let Some(index) = position
            && self.sent[index].1 == hash
        {
            let entry = self.sent.remove(index).expect("position");
            self.sent.push_back(entry);
            return json!({"version_id": dag.version_id, "hash": hash});
        }
        if let Some(index) = position {
            self.sent.remove(index);
        }
        self.sent
            .push_back((dag.version_id.to_string(), hash.clone()));
        while self.sent.len() > DAG_CACHE_LIMIT {
            self.sent.pop_front();
        }
        json!({"version_id": dag.version_id, "hash": hash, "data": dag.data})
    }

    /// Sends one request and reads its answer. The child is taken out for the exchange: if the
    /// caller future is dropped, `kill_on_drop` kills it and the next caller starts a new one
    /// instead of reading a stale answer.
    async fn request(&mut self, request: &Value) -> Result<Value, String> {
        let Some(mut child) = self.child.take() else {
            return Err("the hook child is not running".to_string());
        };
        let outcome = child.exchange(request).await;
        match outcome {
            Ok(answer) => {
                let expected = request.get("id");
                if answer.get("id") != expected {
                    drop(child);
                    return Err(format!(
                        "hook child protocol: answer {} for request {}",
                        answer.get("id").map(Value::to_string).unwrap_or_default(),
                        expected.map(Value::to_string).unwrap_or_default()
                    ));
                }
                self.child = Some(child);
                Ok(answer)
            }
            Err(message) => {
                drop(child);
                Err(message)
            }
        }
    }
}

/// The probe child, then the hook executor: one process per scheduler/api-server/execution
/// server, kept while it is used and recycled on idle, batch count and every failure.
struct HookClient {
    state: Mutex<State>,
    limits: Limits,
    command: ChildCommand,
}

impl HookClient {
    async fn connect(
        command: ChildCommand,
        limits: Limits,
    ) -> Result<Option<HookClient>, ConnectError> {
        let client = HookClient {
            state: Mutex::new(State::default()),
            limits,
            command,
        };
        {
            let mut state = client.state.lock().await;
            let startup = tokio::time::timeout(limits.call, state.spawn(&client.command)).await;
            match startup {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => {
                    state.kill().await;
                    return Ok(None);
                }
                Ok(Err(SpawnError::NoInterpreter(message))) => {
                    return Err(ConnectError::NoInterpreter(message));
                }
                Ok(Err(SpawnError::Failed(message))) => {
                    state.kill().await;
                    return Err(ConnectError::Failed(message));
                }
                Err(_) => {
                    state.kill().await;
                    return Err(ConnectError::Failed("the hook probe timed out".to_string()));
                }
            }
        }
        Ok(Some(client))
    }

    async fn mutate(
        &self,
        mode: Mode,
        dag: &DagDocument<'_>,
        run: &Value,
        tis: &[TiPayload],
    ) -> Result<Vec<MutationResult>, MutationError> {
        let deadline = Instant::now() + self.limits.call;
        let mut results = Vec::with_capacity(tis.len());
        for chunk in tis.chunks(self.limits.batch) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(MutationError::Timeout);
            }
            let outcome =
                tokio::time::timeout(remaining, self.one_batch(mode, dag, run, chunk)).await;
            match outcome {
                Ok(Ok(mut rows)) => results.append(&mut rows),
                Ok(Err(error)) => return Err(error),
                Err(_) => return Err(MutationError::Timeout),
            }
        }
        Ok(results)
    }

    async fn one_batch(
        &self,
        mode: Mode,
        dag: &DagDocument<'_>,
        run: &Value,
        tis: &[TiPayload],
    ) -> Result<Vec<MutationResult>, MutationError> {
        let mut state = self.state.lock().await;
        if state.idle(self.limits.idle) || state.batches >= self.limits.max_batches {
            state.kill().await;
        }
        if state.child.is_none() {
            match state.spawn(&self.command).await {
                Ok(true) => {}
                Ok(false) => {
                    state.kill().await;
                    return Err(MutationError::Failed(
                        "the hook is no longer registered".to_string(),
                    ));
                }
                Err(error) => {
                    return Err(MutationError::Failed(error.to_string()));
                }
            }
        }
        state.batches += 1;
        state.last_used = Some(Instant::now());
        let id = state.next_id;
        state.next_id += 1;
        let document = state.document_for(dag);
        let request = json!({
            "id": id,
            "op": "mutate",
            "mode": mode.as_str(),
            "dag": document,
            "run": run,
            "tis": tis.iter().map(TiPayload::to_json).collect::<Vec<_>>(),
        });
        let answer = state
            .request(&request)
            .await
            .map_err(MutationError::Failed)?;
        if answer.get("ok").and_then(Value::as_bool) != Some(true) {
            // The child did not load the document: forget it, or every later call would send
            // only the hash and fail the same way until the entry is evicted.
            state.sent.retain(|(version, _)| version != dag.version_id);
        }
        parse_answer(&answer, tis)
    }
}

fn error_message(value: &Value) -> String {
    value
        .get("error")
        .and_then(|error| error.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("the hook call failed")
        .to_string()
}

fn parse_answer(value: &Value, tis: &[TiPayload]) -> Result<Vec<MutationResult>, MutationError> {
    if value.get("ok").and_then(Value::as_bool) != Some(true) {
        return Err(MutationError::Failed(error_message(value)));
    }
    let rows = value
        .get("tis")
        .and_then(Value::as_array)
        .ok_or_else(|| MutationError::Failed("hook child protocol: no tis".to_string()))?;
    if rows.len() != tis.len() {
        return Err(MutationError::Failed(format!(
            "hook child protocol: {} answers for {} task instances",
            rows.len(),
            tis.len()
        )));
    }
    let mut results = Vec::with_capacity(rows.len());
    for (row, ti) in rows.iter().zip(tis) {
        let id = row
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| MutationError::Failed("hook child protocol: no id".to_string()))?;
        if id != ti.id {
            return Err(MutationError::Failed(format!(
                "hook child protocol: answer for {id}, expected {}",
                ti.id
            )));
        }
        let changes = row
            .get("changes")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        results.push(MutationResult {
            id: id.to_string(),
            changes,
        });
    }
    Ok(results)
}

fn document_hash(data: &Value) -> String {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(data).unwrap_or_default();
    let digest = Sha256::digest(bytes);
    let mut text = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(text, "{byte:02x}");
    }
    text
}

/// The config and plugins folders `settings.initialize()` appends to `sys.path`
/// (`prepare_syspath_for_config_and_plugins`), from the real configuration: env, then
/// `airflow.cfg`, then the default, so a `plugins_folder` set only in the file is not missed.
fn sys_path_folders() -> (String, String) {
    let home = airflow_config::airflow_home();
    let plugins = airflow_config::get("core", "plugins_folder")
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| format!("{home}/plugins"));
    (home, plugins)
}

/// The path of a configured `airflow_local_settings`, if the config or plugins folder has one.
fn local_settings_path() -> Option<String> {
    let (home, plugins) = sys_path_folders();
    for folder in [format!("{home}/config"), plugins] {
        let file = format!("{folder}/airflow_local_settings.py");
        if std::path::Path::new(&file).exists() {
            return Some(file);
        }
        let package = format!("{folder}/airflow_local_settings");
        if std::path::Path::new(&package).is_dir() {
            return Some(package);
        }
    }
    None
}

/// Kills the child once it has been idle: the hook holds user code, so it does not stay forever.
fn spawn_reaper() {
    let Some(client) = CLIENT.get() else {
        return;
    };
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(IDLE_TIMEOUT / 2).await;
            let mut state = client.state.lock().await;
            if state.idle(IDLE_TIMEOUT) && state.child.is_some() {
                state.kill().await;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    /// A child that speaks the protocol: startup line, id echo, a Dag LRU of four, an id mismatch
    /// for the `unknown` task and a slow answer for the `slow` task.
    const FAKE: &str = r#"
import json, sys, time

def reply(record):
    sys.stdout.write(json.dumps(record) + "\n")
    sys.stdout.flush()

dags = []
reply({"ok": True, "hook": True})
for line in sys.stdin:
    request = json.loads(line)
    document = request.get("dag") or {}
    version = document.get("version_id")
    if document.get("data") is not None:
        if version in dags:
            dags.remove(version)
        dags.append(version)
        while len(dags) > 4:
            dags.pop(0)
    elif version not in dags:
        reply({"id": request.get("id"), "ok": False,
               "error": {"type": "DagNotLoaded", "message": version}})
        continue
    items = request.get("tis") or []
    if any(item["task_id"] == "forget" for item in items):
        dags.clear()
    if any(item["task_id"] == "slow" for item in items):
        time.sleep(5)
    answers = []
    for item in items:
        if item["task_id"] == "unknown":
            answers.append({"id": "not-the-request-id", "changes": {}})
        else:
            answers.append({"id": item["id"], "changes": {"queue": "hook"}})
    reply({"id": request.get("id"), "ok": True, "tis": answers})
"#;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn fake_command() -> Option<ChildCommand> {
        let ok = std::process::Command::new("python3")
            .arg("-c")
            .arg("")
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        if !ok {
            return None;
        }
        let path = std::env::temp_dir().join(format!(
            "ti-mutation-fake-{}-{}.py",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&path, FAKE).ok()?;
        Some(ChildCommand::Shell(format!("python3 {}", path.display())))
    }

    fn limits() -> Limits {
        Limits {
            call: Duration::from_secs(10),
            idle: Duration::from_secs(60),
            max_batches: 200,
            batch: 10,
        }
    }

    fn document(version: &str) -> Value {
        json!({"dag": {"dag_id": "d"}, "version": version})
    }

    fn ti(task_id: &str, index: usize) -> TiPayload {
        TiPayload {
            id: format!("00000000-0000-0000-0000-0000000000{index:02}"),
            task_id: task_id.to_string(),
            run_id: "run".to_string(),
            region_id: "00000000-0000-0000-0000-000000000000".to_string(),
            region_index: -1,
            dag_version_id: None,
            row: json!({}),
        }
    }

    async fn mutate_one(
        client: &HookClient,
        task_id: &str,
    ) -> Result<Vec<MutationResult>, MutationError> {
        let data = document("v");
        let dag = DagDocument {
            version_id: "v",
            data: &data,
        };
        client
            .mutate(Mode::Create, &dag, &json!({}), &[ti(task_id, 1)])
            .await
    }

    #[test]
    fn bytea_is_the_postgres_hex_form() {
        assert_eq!(
            bytea(&[0x80, 0x05, 0x7d]),
            Value::String("\\x80057d".into())
        );
        assert_eq!(bytea(&[]), Value::String("\\x".into()));
    }

    #[test]
    fn a_new_row_has_every_task_instance_column() {
        let settings = TaskInstanceSettings {
            task_id: "t".into(),
            start_date: None,
            end_date: None,
            max_tries: 2,
            pool: "default_pool".into(),
            pool_slots: 1,
            queue: "default".into(),
            priority_weight: 3,
            executor: None,
            executor_config: None,
            operator: "EmptyOperator".into(),
            custom_operator_name: Some("EmptyOperator".into()),
            is_stub: false,
            task_display_name: "t".into(),
            trigger_rule: "all_success".into(),
            depends_on_past: false,
            wait_for_downstream: false,
            retry_delay: 300.0,
            retry_exponential_backoff: 0.0,
            max_retry_delay: None,
        };
        let row = new_row(
            "0190a5d0-0000-7000-8000-000000000000",
            "d",
            "r",
            "t",
            "00000000-0000-0000-0000-000000000000",
            -1,
            "0190a5d0-0000-7000-8000-000000000001",
            "airflow",
            &settings,
            &json!({"traceparent": "x"}),
        );
        // Every column of the table, so the merged update never nulls one by omission.
        let columns = [
            "id",
            "task_id",
            "dag_id",
            "run_id",
            "region_index",
            "region_id",
            "start_date",
            "end_date",
            "duration",
            "state",
            "try_number",
            "max_tries",
            "working_set",
            "archived_reason",
            "hostname",
            "unixname",
            "pool",
            "pool_slots",
            "queue",
            "priority_weight",
            "operator",
            "custom_operator_name",
            "is_stub",
            "queued_dttm",
            "scheduled_dttm",
            "queued_by_job_id",
            "last_heartbeat_at",
            "pid",
            "executor",
            "executor_config",
            "updated_at",
            "rendered_map_index",
            "context_carrier",
            "external_executor_id",
            "trigger_id",
            "trigger_timeout",
            "next_method",
            "next_kwargs",
            "task_display_name",
            "dag_version_id",
            "retry_delay_override",
            "retry_reason",
            "retry_at",
        ];
        let row = row.as_object().expect("object");
        for column in columns {
            assert!(row.contains_key(column), "missing {column}");
        }
        assert_eq!(row.len(), 43);
        assert_eq!(row["try_number"], json!(0));
        assert_eq!(row["working_set"], json!(true));
        assert_eq!(row["priority_weight"], json!(3));
        assert_eq!(
            row["context_carrier"],
            json!({"__var": {"traceparent": "x"}, "__type": "dict"})
        );
    }

    /// Cost of one mutate call over 5000 instances. Not a gate:
    ///   TI_MUTATION_DAG=/tmp/hook-home/dag.json AIRFLOW_HOME=/tmp/hook-home \
    ///   RUST_TI_MUTATION_PYTHON=$PWD/.venv/bin/python \
    ///   cargo test -p airflow-dags --lib mutate_call_cost -- --ignored --nocapture
    #[tokio::test]
    #[ignore = "measurement: needs TI_MUTATION_DAG and a Python child with airflow"]
    async fn mutate_call_cost() {
        let Ok(path) = std::env::var("TI_MUTATION_DAG") else {
            return;
        };
        let data: Value =
            serde_json::from_str(&std::fs::read_to_string(path).expect("dag document"))
                .expect("json");
        let count: usize = std::env::var("TI_MUTATION_COUNT")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(5000);
        let payloads: Vec<TiPayload> = (0..count)
            .map(|index| TiPayload {
                id: format!("0190a5d0-0000-7000-8000-{index:012}"),
                task_id: "empty".to_string(),
                run_id: "timing".to_string(),
                region_id: "00000000-0000-0000-0000-000000000000".to_string(),
                region_index: -1,
                dag_version_id: None,
                row: json!({}),
            })
            .collect();
        let dag = DagDocument {
            version_id: "timing",
            data: &data,
        };

        // No hook registered: the call returns before any Python exists.
        let start = Instant::now();
        let rows = mutate(Mode::Create, &dag, &json!({}), &payloads)
            .await
            .expect("no hook");
        assert!(rows.is_empty());
        println!("no hook: {:.1} ms", start.elapsed().as_secs_f64() * 1000.0);

        for batch in [25_usize, 200, 100_000] {
            let limits = Limits {
                batch,
                ..Limits::default()
            };
            let client = HookClient::connect(ChildCommand::configured(), limits)
                .await
                .expect("connect")
                .expect("hook");
            let mut times = Vec::new();
            for _ in 0..3 {
                let start = Instant::now();
                let rows = client
                    .mutate(Mode::Create, &dag, &json!({}), &payloads)
                    .await
                    .unwrap_or_else(|error| panic!("batch {batch}: {error}"));
                assert_eq!(rows.len(), count);
                times.push(start.elapsed().as_secs_f64() * 1000.0);
            }
            times.sort_by(f64::total_cmp);
            println!(
                "hook batch {batch}: {times:?} ms (median {:.1} ms)",
                times[1]
            );
        }
    }

    #[tokio::test]
    async fn a_child_restarts_after_idle_and_after_the_batch_limit() {
        let Some(command) = fake_command() else {
            return;
        };
        let mut limits = limits();
        limits.idle = Duration::from_millis(50);
        limits.max_batches = 1;
        let client = HookClient::connect(command, limits)
            .await
            .expect("connect")
            .expect("hook");
        assert_eq!(mutate_one(&client, "t").await.expect("first").len(), 1);
        // Batch limit: the next call must recycle and consume the new startup line.
        assert_eq!(mutate_one(&client, "t").await.expect("second").len(), 1);
        // Idle: the same after the idle timeout.
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(mutate_one(&client, "t").await.expect("third").len(), 1);
    }

    #[tokio::test]
    async fn a_dropped_call_does_not_leave_an_answer_for_the_next_one() {
        let Some(command) = fake_command() else {
            return;
        };
        let client = HookClient::connect(command, limits())
            .await
            .expect("connect")
            .expect("hook");
        let data = document("v");
        let dag = DagDocument {
            version_id: "v",
            data: &data,
        };
        let dropped = tokio::time::timeout(
            Duration::from_millis(200),
            client.mutate(Mode::Create, &dag, &json!({}), &[ti("slow", 1)]),
        )
        .await;
        assert!(dropped.is_err(), "the slow call was not dropped");
        // The stale answer of the killed child must never be read as the answer of this call.
        let rows = mutate_one(&client, "t")
            .await
            .expect("a good call after a drop");
        assert_eq!(rows[0].id, ti("t", 1).id);
    }

    #[tokio::test]
    async fn six_dag_versions_round_robin_resend_evicted_documents() {
        let Some(command) = fake_command() else {
            return;
        };
        let client = HookClient::connect(command, limits())
            .await
            .expect("connect")
            .expect("hook");
        for round in 0..2 {
            for index in 0..6 {
                let version = format!("v{index}");
                let data = document(&version);
                let dag = DagDocument {
                    version_id: &version,
                    data: &data,
                };
                let rows = client
                    .mutate(Mode::Create, &dag, &json!({}), &[ti("t", 1)])
                    .await
                    .unwrap_or_else(|error| panic!("round {round} version {version}: {error}"));
                assert_eq!(rows.len(), 1);
            }
        }
    }

    #[tokio::test]
    async fn an_answer_for_another_task_instance_is_an_error() {
        let Some(command) = fake_command() else {
            return;
        };
        let client = HookClient::connect(command, limits())
            .await
            .expect("connect")
            .expect("hook");
        let error = mutate_one(&client, "unknown").await.expect_err("mismatch");
        assert!(error.to_string().contains("expected"), "{error}");
    }

    #[tokio::test]
    async fn a_failed_document_load_is_sent_again() {
        let Some(command) = fake_command() else {
            return;
        };
        let client = HookClient::connect(command, limits())
            .await
            .expect("connect")
            .expect("hook");
        assert_eq!(mutate_one(&client, "t").await.expect("first").len(), 1);
        // The child drops its document cache; the parent still counts the version as sent.
        assert_eq!(
            mutate_one(&client, "forget").await.expect("forget").len(),
            1
        );
        // One call fails with ok=false ...
        assert!(mutate_one(&client, "t").await.is_err());
        // ... and the next one sends the document again instead of failing forever.
        assert_eq!(mutate_one(&client, "t").await.expect("again").len(), 1);
    }

    /// Detection reads `[core] plugins_folder` from airflow.cfg, not only the environment:
    ///   RUST_TI_MUTATION_PYTHON=$PWD/.venv/bin/python \
    ///   cargo test -p airflow-dags --lib hook_in_the_configured_plugins_folder -- --ignored --exact
    #[tokio::test]
    #[ignore = "needs a Python child with airflow installed (RUST_TI_MUTATION_PYTHON); run alone"]
    async fn hook_in_the_configured_plugins_folder() {
        if std::env::var("RUST_TI_MUTATION_PYTHON").is_err() {
            return;
        }
        let root = std::env::temp_dir().join(format!("ti-mutation-plugins-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let plugins = root.join("custom-plugins");
        std::fs::create_dir_all(&plugins).expect("plugins folder");
        std::fs::create_dir_all(root.join("config")).expect("config folder");
        std::fs::write(
            root.join("airflow.cfg"),
            format!("[core]\nplugins_folder = {}\n", plugins.display()),
        )
        .expect("config");
        // SAFETY: ignored test, meant to run alone (--exact); the child inherits both.
        unsafe {
            std::env::set_var("AIRFLOW_HOME", &root);
            std::env::set_var("AIRFLOW_CONFIG", root.join("airflow.cfg"));
        }
        assert_eq!(
            airflow_config::get("core", "plugins_folder").as_deref(),
            Some(plugins.to_str().expect("utf-8"))
        );

        let settings = plugins.join("airflow_local_settings.py");
        std::fs::write(
            &settings,
            "def task_instance_mutation_hook(ti, dag_run=None):\n    ti.queue = 'hooked'\n",
        )
        .expect("settings");
        let client = HookClient::connect(ChildCommand::configured(), limits())
            .await
            .expect("connect");
        assert!(
            client.is_some(),
            "a hook in the configured plugins folder was missed"
        );

        std::fs::remove_file(&settings).expect("remove settings");
        let client = HookClient::connect(ChildCommand::configured(), limits())
            .await
            .expect("connect");
        assert!(client.is_none(), "no hook without the settings file");
    }
}
