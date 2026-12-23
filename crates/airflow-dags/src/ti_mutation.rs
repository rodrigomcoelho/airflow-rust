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

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::sync::Mutex;

use crate::task_settings::TaskInstanceSettings;

/// The child source, run with `python -c` when no command is configured.
const CHILD: &str = include_str!("../../../scripts/ti_mutation_child.py");
/// Hard limit of one child call, waiting for the child included.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// The child is killed after this long without a request.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// The child is recycled after this many batches, so a long scheduler never keeps one process.
const MAX_BATCHES: u32 = 200;
/// Task instances per child call.
const BATCH: usize = 25;

const UNKNOWN: u8 = 0;
const ENABLED: u8 = 1;
const DISABLED: u8 = 2;

static HOOK: AtomicU8 = AtomicU8::new(UNKNOWN);
static CLIENT: OnceLock<Mutex<State>> = OnceLock::new();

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
pub struct MutationResult {
    pub id: String,
    pub changes: Map<String, Value>,
}

#[derive(Debug)]
pub enum MutationError {
    /// The child did not answer within [`CALL_TIMEOUT`]; it was killed.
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
    let client = CLIENT.get_or_init(|| Mutex::new(State::default()));
    if HOOK.load(Ordering::Acquire) != UNKNOWN {
        return Ok(());
    }
    let mut state = client.lock().await;
    match state.probe().await {
        Ok(true) => {
            HOOK.store(ENABLED, Ordering::Release);
            spawn_reaper();
            Ok(())
        }
        Ok(false) => {
            state.kill().await;
            HOOK.store(DISABLED, Ordering::Release);
            Ok(())
        }
        Err(ProbeError::NoInterpreter(message)) => {
            // Not "no hook" in silence: the hook cannot run without an interpreter.
            eprintln!("airflow: task_instance_mutation_hook will not run: {message}");
            state.kill().await;
            HOOK.store(DISABLED, Ordering::Release);
            Ok(())
        }
        Err(ProbeError::Failed(message)) => {
            state.kill().await;
            Err(message)
        }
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
    if !enabled() || tis.is_empty() {
        return Ok(Vec::new());
    }
    let Some(client) = CLIENT.get() else {
        return Ok(Vec::new());
    };
    let mut results = Vec::with_capacity(tis.len());
    for chunk in tis.chunks(BATCH) {
        let outcome = tokio::time::timeout(CALL_TIMEOUT, async {
            let mut state = client.lock().await;
            state.call(mode, dag, run, chunk).await
        })
        .await;
        match outcome {
            Ok(Ok(mut rows)) => results.append(&mut rows),
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                let mut state = client.lock().await;
                state.kill().await;
                return Err(MutationError::Timeout);
            }
        }
    }
    Ok(results)
}

/// Merges the hook changes into the base rows and writes them back with one statement for the
/// whole batch. `rows` is keyed by task instance id and holds every column the insert wrote.
pub async fn apply_changes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    rows: &HashMap<String, Value>,
    results: &[MutationResult],
) -> Result<(), sqlx::Error> {
    let merged = merged_rows(rows, results);
    if merged.is_empty() {
        return Ok(());
    }
    sqlx::query(UPDATE_ROW)
        .bind(Value::Array(merged))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// The full rows `UPDATE_ROW` writes: the inserted row with the hook changes on top. Unchanged
/// columns keep the inserted value, so the update never clobbers a column with NULL.
fn merged_rows(rows: &HashMap<String, Value>, results: &[MutationResult]) -> Vec<Value> {
    let mut merged = Vec::new();
    for result in results {
        if result.changes.is_empty() {
            continue;
        }
        let Some(Value::Object(base)) = rows.get(&result.id) else {
            continue;
        };
        let mut row = base.clone();
        for (column, value) in &result.changes {
            row.insert(column.clone(), value.clone());
        }
        merged.push(Value::Object(row));
    }
    merged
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
       updated_at = r.updated_at,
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
        row.try_get::<Option<DateTime<Utc>>, _>(name)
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

#[derive(Default)]
struct State {
    child: Option<ChildIo>,
    /// Dag versions the current child already holds, with the document hash it received.
    sent: HashMap<String, String>,
    batches: u32,
    last_used: Option<Instant>,
}

struct ChildIo {
    process: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

enum SpawnError {
    NoInterpreter(String),
    Failed(String),
}

enum ProbeError {
    NoInterpreter(String),
    Failed(String),
}

impl State {
    async fn spawn(&mut self) -> Result<(), SpawnError> {
        let mut command = match std::env::var("RUST_TI_MUTATION_CHILD") {
            Ok(line) => {
                let mut command = tokio::process::Command::new("sh");
                command.arg("-c").arg(line);
                command
            }
            Err(_) => {
                let python = std::env::var("RUST_TI_MUTATION_PYTHON")
                    .or_else(|_| std::env::var("RUST_SCHEDULER_PYTHON"))
                    .or_else(|_| std::env::var("RUST_WORKER_PYTHON"))
                    .unwrap_or_else(|_| "python3.13".to_string());
                let mut command = tokio::process::Command::new(python);
                command.arg("-c").arg(CHILD);
                command
            }
        };
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        let mut process = command.spawn().map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                SpawnError::NoInterpreter(error.to_string())
            } else {
                SpawnError::Failed(format!("cannot start the hook child: {error}"))
            }
        })?;
        let stdin = process.stdin.take().expect("piped stdin");
        let stdout = BufReader::new(process.stdout.take().expect("piped stdout"));
        self.child = Some(ChildIo {
            process,
            stdin,
            stdout,
        });
        self.sent.clear();
        self.batches = 0;
        Ok(())
    }

    async fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.process.kill().await;
            let _ = child.process.wait().await;
        }
        self.sent.clear();
        self.batches = 0;
    }

    /// One request/answer over the child's pipe; a dead child is reported, never read as silence.
    async fn request(&mut self, request: &Value) -> Result<Value, String> {
        let mut payload = request.to_string();
        payload.push('\n');
        let written: Result<(), String> = {
            let Some(child) = self.child.as_mut() else {
                return Err("the hook child is not running".to_string());
            };
            match child.stdin.write_all(payload.as_bytes()).await {
                Ok(()) => child
                    .stdin
                    .flush()
                    .await
                    .map_err(|error| format!("writing to the hook child: {error}")),
                Err(error) => Err(format!("writing to the hook child: {error}")),
            }
        };
        if let Err(message) = written {
            self.kill().await;
            return Err(message);
        }
        self.read_answer().await
    }

    /// The next JSON line the child writes. A dead child is an error, never silence.
    async fn read_answer(&mut self) -> Result<Value, String> {
        let outcome: Result<Value, String> = {
            let Some(child) = self.child.as_mut() else {
                return Err("the hook child is not running".to_string());
            };
            let mut line = String::new();
            match child.stdout.read_line(&mut line).await {
                Ok(0) => Err("the hook child exited without an answer".to_string()),
                Ok(_) => serde_json::from_str(&line)
                    .map_err(|error| format!("hook child protocol: {error}")),
                Err(error) => Err(format!("reading the hook child: {error}")),
            }
        };
        match outcome {
            Ok(answer) => Ok(answer),
            Err(message) => {
                self.kill().await;
                Err(message)
            }
        }
    }

    async fn probe(&mut self) -> Result<bool, ProbeError> {
        self.spawn().await.map_err(|error| match error {
            SpawnError::NoInterpreter(message) => ProbeError::NoInterpreter(message),
            SpawnError::Failed(message) => ProbeError::Failed(message),
        })?;
        // The child answers the probe at startup, before it reads any request.
        let answer = tokio::time::timeout(CALL_TIMEOUT, self.read_answer()).await;
        match answer {
            Ok(Ok(value)) if value.get("ok").and_then(Value::as_bool) == Some(true) => {
                Ok(value.get("hook").and_then(Value::as_bool).unwrap_or(false))
            }
            Ok(Ok(value)) => Err(ProbeError::Failed(error_message(&value))),
            Ok(Err(message)) => Err(ProbeError::Failed(message)),
            Err(_) => {
                self.kill().await;
                Err(ProbeError::Failed("the hook probe timed out".to_string()))
            }
        }
    }

    async fn call(
        &mut self,
        mode: Mode,
        dag: &DagDocument<'_>,
        run: &Value,
        tis: &[TiPayload],
    ) -> Result<Vec<MutationResult>, MutationError> {
        if self.child.is_none() {
            self.spawn()
                .await
                .map_err(|error| MutationError::Failed(spawn_message(error)))?;
        }
        if self.batches >= MAX_BATCHES {
            self.kill().await;
            self.spawn()
                .await
                .map_err(|error| MutationError::Failed(spawn_message(error)))?;
        }
        let hash = document_hash(dag.data);
        let mut document = json!({"version_id": dag.version_id, "hash": hash});
        if self.sent.get(dag.version_id) != Some(&hash) {
            document["data"] = dag.data.clone();
        }
        let request = json!({
            "op": "mutate",
            "mode": mode.as_str(),
            "dag": document,
            "run": run,
            "tis": tis.iter().map(TiPayload::to_json).collect::<Vec<_>>(),
        });
        let answer = self
            .request(&request)
            .await
            .map_err(MutationError::Failed)?;
        self.sent.insert(dag.version_id.to_string(), hash);
        self.batches += 1;
        self.last_used = Some(Instant::now());
        parse_answer(&answer)
    }
}

fn spawn_message(error: SpawnError) -> String {
    match error {
        SpawnError::NoInterpreter(message) | SpawnError::Failed(message) => message,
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

fn parse_answer(value: &Value) -> Result<Vec<MutationResult>, MutationError> {
    if value.get("ok").and_then(Value::as_bool) != Some(true) {
        return Err(MutationError::Failed(error_message(value)));
    }
    let rows = value
        .get("tis")
        .and_then(Value::as_array)
        .ok_or_else(|| MutationError::Failed("hook child protocol: no tis".to_string()))?;
    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let id = row
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| MutationError::Failed("hook child protocol: no id".to_string()))?
            .to_string();
        let changes = row
            .get("changes")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        results.push(MutationResult { id, changes });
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

/// Kills the child once it has been idle: the hook holds user code, so it does not stay forever.
fn spawn_reaper() {
    let Some(client) = CLIENT.get() else {
        return;
    };
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(IDLE_TIMEOUT / 2).await;
            let mut state = client.lock().await;
            let idle = state
                .last_used
                .is_some_and(|last| last.elapsed() >= IDLE_TIMEOUT);
            if idle && state.child.is_some() {
                state.kill().await;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let columns: Vec<&str> = [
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
        ]
        .into();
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

    #[test]
    fn a_changed_column_merges_over_the_base_row() {
        let mut rows = HashMap::new();
        rows.insert(
            "a".to_string(),
            json!({"id": "a", "queue": "default", "pool": "default_pool"}),
        );
        let results = [
            MutationResult {
                id: "a".into(),
                changes: json!({"queue": "hook"})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            },
            MutationResult {
                id: "b".into(),
                changes: json!({"queue": "unknown row is dropped"})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
            },
            MutationResult {
                id: "a".into(),
                changes: Map::new(),
            },
        ];
        let merged = merged_rows(&rows, &results);
        assert_eq!(
            merged,
            vec![json!({"id": "a", "queue": "hook", "pool": "default_pool"})]
        );
    }
}
