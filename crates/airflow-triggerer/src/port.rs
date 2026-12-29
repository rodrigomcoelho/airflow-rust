//! The triggerer loop: a TriggererJob row, trigger assignment and one long-lived Python runner
//! hosting many triggers on one asyncio loop.
//!
//! Sources: `jobs/triggerer_job_runner.py:215-360,511-930,1332-1960` (job row, heartbeat,
//! assignment, runner protocol), `models/trigger.py:252-461` (cleanup, assignment), `:291-365`
//! (event/failure submit) and `:623-822` (task-end routing).

use std::collections::{HashMap, HashSet};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use airflow_assets::events::{AssetChange, EventTeams, register_asset_change};
use airflow_dags::task_settings::DagTasks;
use airflow_execution::mapped::PUBLIC_MAP_INDEX;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::event;
use crate::logs::TriggerLogs;
use crate::requests;

const RUNNER: &str = include_str!("../../../scripts/triggerer_runner.py");

/// Interpreter state and RSS grow with every imported provider module, so a runner is replaced
/// after this many trigger lifecycles (the worker bridge uses the same idea).
fn runner_max_triggers() -> usize {
    std::env::var("RUST_TRIGGERER_RUNNER_MAX_TRIGGERS")
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(100)
}

#[derive(Debug)]
pub enum TriggererError {
    Database(sqlx::Error),
    Child(std::io::Error),
    Config(String),
}

impl std::fmt::Display for TriggererError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TriggererError::Database(err) => write!(f, "database: {err}"),
            TriggererError::Child(err) => write!(f, "child: {err}"),
            TriggererError::Config(message) => write!(f, "config: {message}"),
        }
    }
}

impl std::error::Error for TriggererError {}

impl From<sqlx::Error> for TriggererError {
    fn from(err: sqlx::Error) -> Self {
        TriggererError::Database(err)
    }
}

impl From<std::io::Error> for TriggererError {
    fn from(err: std::io::Error) -> Self {
        TriggererError::Child(err)
    }
}

#[derive(Debug, Clone)]
pub struct TriggererConfig {
    pub capacity: i64,
    pub heartbeat_secs: f64,
    pub health_check_threshold_secs: f64,
    pub runner_health_check_threshold_secs: f64,
    pub on_kill_timeout_secs: f64,
    /// `blocked_main_thread_warning_threshold`: warn when the runner loop stalls longer.
    pub blocked_warning_threshold_secs: f64,
    /// `[triggerer] max_trigger_to_select_per_loop`: never take more than this per loop.
    pub max_trigger_to_select_per_loop: i64,
    /// `--queues`: None keeps the reference default of serving only unqueued triggers.
    pub queues: Option<Vec<String>>,
    /// `--team-name`, only valid with `[core] multi_team`.
    pub team_name: Option<String>,
    pub multi_team: bool,
    pub queues_enabled: bool,
    /// `--skip-serve-logs`: do not serve trigger logs to the API server.
    pub skip_serve_logs: bool,
    pub python: String,
}

pub const TRIGGERER_USAGE: &str = "usage: airflow triggerer [-h] [--capacity CAPACITY] [--queues QUEUES] \
[--team-name TEAM_NAME] [--skip-serve-logs]";

impl TriggererConfig {
    /// Parse the `airflow triggerer` flags. `Ok(None)` means `--help` was asked. Every flag this
    /// triggerer does not implement is refused instead of silently ignored.
    pub fn from_cli(args: &[String]) -> Result<Option<Self>, String> {
        let mut config = Self::from_config();
        let mut index = 0;
        while index < args.len() {
            let (flag, inline) = match args[index].split_once('=') {
                Some((flag, value)) => (flag.to_string(), Some(value.to_string())),
                None => (args[index].clone(), None),
            };
            match flag.as_str() {
                "-h" | "--help" => return Ok(None),
                "--capacity" => {
                    let value = cli_value(args, &mut index, inline, &flag)?;
                    let capacity: i64 = value
                        .parse()
                        .map_err(|_| format!("argument --capacity: invalid value: {value:?}"))?;
                    if capacity <= 0 {
                        return Err(format!(
                            "argument --capacity: must be greater than 0, got {capacity}"
                        ));
                    }
                    config.capacity = capacity;
                }
                "--queues" => {
                    let value = cli_value(args, &mut index, inline, &flag)?;
                    config.queues = Some(
                        value
                            .split(',')
                            .filter(|queue| !queue.is_empty())
                            .map(str::to_string)
                            .collect(),
                    );
                }
                "--team-name" => {
                    config.team_name = Some(cli_value(args, &mut index, inline, &flag)?);
                }
                "--skip-serve-logs" => {
                    config.skip_serve_logs = true;
                    index += 1;
                }
                other => return Err(format!("unrecognized arguments: {other}")),
            }
        }
        if config
            .queues
            .as_ref()
            .is_some_and(|queues| !queues.is_empty())
            && !config.queues_enabled
        {
            return Err(
                "--queues option may only be used when triggerer.queues_enabled is `True`."
                    .to_string(),
            );
        }
        if config.team_name.is_some() && !config.multi_team {
            return Err(
                "--team-name option may only be used when core.multi_team is enabled.".to_string(),
            );
        }
        Ok(Some(config))
    }

    pub fn from_config() -> Self {
        let number = |section: &str, key: &str, fallback: f64| {
            airflow_config::get(section, key)
                .and_then(|value| value.trim().parse::<f64>().ok())
                .filter(|value| *value > 0.0)
                .unwrap_or(fallback)
        };
        TriggererConfig {
            capacity: number("triggerer", "capacity", 1000.0) as i64,
            heartbeat_secs: number("triggerer", "job_heartbeat_sec", 5.0),
            health_check_threshold_secs: number(
                "triggerer",
                "triggerer_health_check_threshold",
                30.0,
            ),
            runner_health_check_threshold_secs: number(
                "triggerer",
                "runner_health_check_threshold",
                30.0,
            ),
            on_kill_timeout_secs: number("triggerer", "on_kill_timeout", 30.0),
            blocked_warning_threshold_secs: number(
                "triggerer",
                "blocked_main_thread_warning_threshold",
                0.2,
            ),
            max_trigger_to_select_per_loop: number(
                "triggerer",
                "max_trigger_to_select_per_loop",
                50.0,
            ) as i64,
            queues: None,
            team_name: None,
            multi_team: airflow_config::get("core", "multi_team")
                .is_some_and(|value| value.eq_ignore_ascii_case("true")),
            queues_enabled: airflow_config::get("triggerer", "queues_enabled")
                .is_some_and(|value| value.eq_ignore_ascii_case("true")),
            skip_serve_logs: false,
            python: std::env::var("RUST_TRIGGERER_PYTHON")
                .or_else(|_| std::env::var("RUST_WORKER_PYTHON"))
                .unwrap_or_else(|_| "python3".to_string()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelReason {
    /// The user acted on the task: `on_kill()` applies.
    User,
    /// The trigger belongs to another triggerer or another queue: drop it silently.
    Release,
    /// `trigger_timeout` expired: cancel without `on_kill()`.
    Timeout,
}

impl CancelReason {
    fn as_str(self) -> &'static str {
        match self {
            CancelReason::User => "user",
            CancelReason::Release => "release",
            CancelReason::Timeout => "timeout",
        }
    }
}

enum RunStatus {
    Running,
    Cancelling {
        reason: CancelReason,
        since: Instant,
        redelivered: bool,
    },
}

struct TriggerRun {
    status: RunStatus,
    /// `task_instance.trigger_timeout` as Unix epoch seconds; the triggerer cancels the trigger
    /// when it passes instead of waiting for the scheduler sweep.
    timeout_at: Option<f64>,
    /// Events the runner produced and this process applied for this run.
    events: u32,
    /// The runner already reported a failure for this run; do not fail it twice.
    failed: bool,
}

/// Trigger ids that finished at a state generation. A reconcile that read the assignment before
/// that generation must not re-create them from its stale list.
#[derive(Default)]
struct FinishedSince {
    generation: u64,
    at: HashMap<i32, u64>,
}

impl FinishedSince {
    fn finish(&mut self, id: i32) {
        self.generation += 1;
        self.at.insert(id, self.generation);
    }

    fn generation(&self) -> u64 {
        self.generation
    }

    fn finished_after(&self, id: i32, generation: u64) -> bool {
        self.at.get(&id).is_some_and(|at| *at > generation)
    }

    fn retain(&mut self, assigned: &HashSet<i32>) {
        self.at.retain(|id, _| assigned.contains(id));
    }
}

/// The one runner subprocess of this triggerer.
struct RunnerHandle {
    /// Commands are queued and written by a dedicated task: a blocked runner must never block
    /// the triggerer loop holding the state lock on a full pipe.
    outbox: mpsc::UnboundedSender<String>,
    /// The task reading the runner's log socket; aborted with the runner.
    log_task: tokio::task::JoinHandle<()>,
    /// Taken when a kill has been requested.
    kill: Option<oneshot::Sender<()>>,
    last_message: Instant,
    handled: usize,
    /// Shutdown was requested (recycle or triggerer stop), so an exit is expected and the
    /// triggers are deliberately not released.
    planned: bool,
    planned_at: Option<Instant>,
}

struct State {
    runner: Option<RunnerHandle>,
    runs: HashMap<i32, TriggerRun>,
    /// Triggers cancelled for timeout: not re-created while their row stays with this job.
    suppressed: HashSet<i32>,
    finished: FinishedSince,
    last_heartbeat: Option<Instant>,
}

/// Runner records read but not yet handled.
const RUNNER_QUEUE: usize = 1024;

enum RunnerEvent {
    Line(String),
    Exit { status: Option<i32>, stderr: String },
}

struct Assigned {
    id: i32,
    classpath: String,
    /// `None` when the trigger is already running (its kwargs were decrypted on creation).
    kwargs: Option<Result<Value, String>>,
    timeout_at: Option<f64>,
    /// The task instance the trigger runs for, as the SDK `TaskInstance` model.
    ti: Option<Value>,
    /// Set for a `start_from_trigger` task: the serialized DAG and its DagRun, which the runner
    /// needs to build the runtime TI and its template context.
    dag_data: Option<Value>,
    dag_run_data: Option<Value>,
    start_from_trigger: bool,
    /// The Dag/DagRun of a `start_from_trigger` task could not be loaded: fail only this trigger.
    context_error: Option<String>,
    /// The assets this trigger watches (`trigger.assets`) as `[{name, uri}]`; empty for a task
    /// trigger. A list, not an object: two assets can share a name and differ in uri. The runner
    /// builds the `asset_state_store` accessors from them.
    watched_assets: Value,
    /// The trigger log file, relative to the base log folder; None when the trigger has none
    /// (no task, or an unrenderable path) and its lines go to the triggerer log.
    log_path: Option<String>,
}

pub struct Triggerer {
    pool: &'static PgPool,
    pub job_id: i32,
    config: TriggererConfig,
    state: Arc<Mutex<State>>,
    sender: mpsc::Sender<RunnerEvent>,
    logs: TriggerLogs,
}

impl Triggerer {
    pub async fn start(config: TriggererConfig) -> Result<Self, TriggererError> {
        let pool = airflow_db::pool()
            .await
            .ok_or(TriggererError::Database(sqlx::Error::PoolClosed))?;
        if let Some(team) = &config.team_name {
            let exists: Option<String> =
                sqlx::query_scalar("select name from team where name = $1")
                    .bind(team)
                    .fetch_optional(pool)
                    .await?;
            if exists.is_none() {
                return Err(TriggererError::Config(format!(
                    "Team {team:?} does not exist."
                )));
            }
        }
        let hostname = airflow_config::hostname::get_hostname().map_err(TriggererError::Config)?;
        let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());
        // A previous triggerer whose heartbeat stopped is failed, as `Trigger.assign_unassigned`
        // treats it as dead and reassigns its triggers.
        sqlx::query(
            "update job set state = 'failed', end_date = now()
              where job_type = 'TriggererJob' and state = 'running'
                and latest_heartbeat < now() - make_interval(secs => $1)",
        )
        .bind(config.health_check_threshold_secs)
        .execute(pool)
        .await?;
        // `scripts/db-reset.sh` swaps in a template while daemons reconnect; keep the sequence
        // ahead of the copied rows.
        sqlx::query(
            "select setval('job_id_seq', greatest((select coalesce(max(id), 1) from job), (select last_value from job_id_seq)), true)",
        )
        .execute(pool)
        .await?;
        let job_id: i32 = sqlx::query_scalar(
            r#"
            insert into job (state, job_type, start_date, latest_heartbeat, executor_class, hostname, unixname)
            values ('running', 'TriggererJob', now(), now(), null, $1, $2)
            returning id
            "#,
        )
        .bind(hostname)
        .bind(unixname)
        .fetch_one(pool)
        .await?;
        if config.multi_team
            && let Some(team) = &config.team_name
        {
            sqlx::query("insert into job_team (job_id, team_name) values ($1, $2)")
                .bind(job_id)
                .bind(team)
                .execute(pool)
                .await?;
        }
        println!("airflow-triggerer: job {job_id} started");
        // Bounded: a slow database blocks the runner's pipe instead of growing this process.
        let (sender, receiver) = mpsc::channel::<RunnerEvent>(RUNNER_QUEUE);
        let state = Arc::new(Mutex::new(State {
            runner: None,
            runs: HashMap::new(),
            suppressed: HashSet::new(),
            finished: FinishedSince::default(),
            last_heartbeat: Some(Instant::now()),
        }));
        let dispatcher_state = state.clone();
        let logs = TriggerLogs::start();
        let dispatcher_logs = logs.clone();
        tokio::spawn(async move {
            let mut receiver = receiver;
            while let Some(event) = receiver.recv().await {
                handle_runner_event(pool, job_id, &dispatcher_state, &dispatcher_logs, event).await;
            }
        });
        Ok(Triggerer {
            pool,
            job_id,
            config,
            state,
            sender,
            logs,
        })
    }

    pub async fn run(&self) -> Result<(), TriggererError> {
        let log_server = crate::serve_logs::serve(self.config.skip_serve_logs).await;
        // One listener for the whole loop: a new one per pass misses a signal that arrives
        // during `run_once`.
        let stop = shutdown();
        tokio::pin!(stop);
        // `[database] max_db_retries` passes in a row, as `run_with_db_retries`: one dropped
        // connection must not end the triggerer and every trigger it runs.
        let attempts = airflow_config::get("database", "max_db_retries")
            .and_then(|value| value.trim().parse::<u32>().ok())
            .unwrap_or(3);
        let mut failures = 0;
        let outcome = loop {
            match self.run_once().await {
                Ok(()) => failures = 0,
                Err(TriggererError::Database(err)) if failures + 1 < attempts => {
                    failures += 1;
                    eprintln!(
                        "airflow-triggerer: database: {err}; retrying ({failures}/{attempts})"
                    );
                }
                Err(err) => break Err(err),
            }
            tokio::select! {
                _ = &mut stop => break Ok(()),
                _ = tokio::time::sleep(Duration::from_secs(1) * (failures + 1)) => {}
            }
        };
        if let Some(server) = log_server {
            server.abort();
        }
        self.stop(if outcome.is_ok() { "success" } else { "failed" })
            .await;
        outcome
    }

    pub async fn run_once(&self) -> Result<(), TriggererError> {
        // `perform_heartbeat`: a failed heartbeat is logged and the loop goes on.
        if let Err(err) = self.heartbeat().await {
            eprintln!("airflow-triggerer: heartbeat failed: {err}");
        }
        self.check_runner().await;
        self.assign_unassigned().await?;
        clean_unused(self.pool).await?;
        // The generation is read before the assignment query: a trigger that finishes while the
        // query runs is still in its result and must not be created again from that stale list.
        let (running, generation) = {
            let state = self.state.lock().await;
            (
                state.runs.keys().copied().collect::<HashSet<_>>(),
                state.finished.generation(),
            )
        };
        let assigned = self.assigned(&running).await?;
        self.reconcile(assigned, generation).await;
        Ok(())
    }

    async fn heartbeat(&self) -> Result<(), TriggererError> {
        let mut state = self.state.lock().await;
        let due = state
            .last_heartbeat
            .is_none_or(|last| last.elapsed().as_secs_f64() >= self.config.heartbeat_secs);
        if due {
            sqlx::query("update job set latest_heartbeat = now() where id = $1")
                .bind(self.job_id)
                .execute(self.pool)
                .await?;
            state.last_heartbeat = Some(Instant::now());
        }
        Ok(())
    }

    /// Keep exactly one healthy runner: start it, kill it when its event loop went silent,
    /// recycle it when idle and old.
    async fn check_runner(&self) {
        enum Action {
            Spawn,
            Kill,
            KillStuck,
            Recycle,
            None,
        }
        let action = {
            let mut state = self.state.lock().await;
            let runs_empty = state.runs.is_empty();
            match state.runner.as_mut() {
                None => Action::Spawn,
                Some(runner) if runner.planned => {
                    // A planned shutdown that never exits must not leave the triggerer without a
                    // runner forever.
                    if runner.kill.is_some()
                        && runner.planned_at.is_some_and(|at| {
                            at.elapsed().as_secs_f64() > self.config.on_kill_timeout_secs + 5.0
                        })
                    {
                        Action::KillStuck
                    } else {
                        Action::None
                    }
                }
                Some(runner)
                    if runner.kill.is_some()
                        && runner.last_message.elapsed().as_secs_f64()
                            > self.config.runner_health_check_threshold_secs =>
                {
                    Action::Kill
                }
                Some(runner)
                    if runner.kill.is_some()
                        && runner.handled >= runner_max_triggers()
                        && runs_empty =>
                {
                    Action::Recycle
                }
                Some(_) => Action::None,
            }
        };
        match action {
            Action::Spawn => self.spawn_runner().await,
            Action::Kill => {
                let mut state = self.state.lock().await;
                if let Some(runner) = state.runner.as_mut()
                    && let Some(kill) = runner.kill.take()
                {
                    eprintln!(
                        "airflow-triggerer: runner went silent for {:?}; killing it",
                        runner.last_message.elapsed()
                    );
                    let _ = kill.send(());
                }
            }
            Action::KillStuck => {
                let mut state = self.state.lock().await;
                if let Some(runner) = state.runner.as_mut()
                    && let Some(kill) = runner.kill.take()
                {
                    eprintln!("airflow-triggerer: runner did not stop after shutdown; killing it");
                    // The exit is no longer expected: its triggers are released and reassigned.
                    runner.planned = false;
                    let _ = kill.send(());
                }
            }
            Action::Recycle => {
                let mut state = self.state.lock().await;
                if let Some(runner) = state.runner.as_mut() {
                    runner.planned = true;
                    runner.planned_at = Some(Instant::now());
                    let _ = runner.outbox.send("{\"type\":\"shutdown\"}\n".to_string());
                }
            }
            Action::None => {}
        }
    }

    async fn spawn_runner(&self) {
        // Hold the state lock until the handle is installed: an instantly-exiting runner must
        // not report its exit before the dispatcher can see the handle it belongs to.
        let mut state = self.state.lock().await;
        if state.runner.is_some() {
            return;
        }
        let mut child = match Command::new(&self.config.python)
            .args(["-c", RUNNER])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
        {
            Ok(child) => child,
            Err(err) => {
                eprintln!("airflow-triggerer: cannot start the trigger runner: {err}");
                return;
            }
        };
        let stdin = child
            .stdin
            .take()
            .expect("the runner was spawned with a pipe");
        let stdout = child
            .stdout
            .take()
            .expect("the runner was spawned with a pipe");
        let stderr = child
            .stderr
            .take()
            .expect("the runner was spawned with a pipe");
        let (outbox, mut outbox_rx) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let mut stdin = stdin;
            while let Some(text) = outbox_rx.recv().await {
                if stdin.write_all(text.as_bytes()).await.is_err() {
                    break;
                }
            }
        });
        // Trigger logs travel on their own socket, never mixed with events or heartbeats: a
        // chatty trigger cannot delay an event or make the watchdog kill a healthy runner.
        let log_socket = std::env::temp_dir().join(format!(
            "aft-{}-{}.sock",
            self.job_id,
            uuid::Uuid::new_v4().simple()
        ));
        let _ = std::fs::remove_file(&log_socket);
        let log_task = match tokio::net::UnixListener::bind(&log_socket) {
            Ok(listener) => {
                let logs = self.logs.clone();
                let path = log_socket.clone();
                tokio::spawn(async move {
                    if let Ok((stream, _)) = listener.accept().await {
                        crate::logs::read_socket(stream, logs).await;
                    }
                    let _ = std::fs::remove_file(&path);
                })
            }
            Err(err) => {
                eprintln!("airflow-triggerer: cannot start the trigger log channel: {err}");
                tokio::spawn(async {})
            }
        };
        let start = json!({
            "type": "start",
            "job_id": self.job_id,
            "on_kill_timeout": self.config.on_kill_timeout_secs,
            "blocked_warning_threshold": self.config.blocked_warning_threshold_secs,
            "log_socket": log_socket.to_string_lossy(),
        });
        let _ = outbox.send(format!("{start}\n"));
        let (kill_tx, kill_rx) = oneshot::channel();
        spawn_reader(child, stdout, stderr, kill_rx, self.sender.clone());
        state.runner = Some(RunnerHandle {
            outbox,
            log_task,
            kill: Some(kill_tx),
            last_message: Instant::now(),
            handled: 0,
            planned: false,
            planned_at: None,
        });
    }

    /// `Trigger.assign_unassigned` (`models/trigger.py:432-487`): fill the free capacity with
    /// triggers no alive triggerer owns, callbacks first (by their priority), then task triggers
    /// (by the task's priority), then asset triggers, each batch row-locked with `SKIP LOCKED`.
    async fn assign_unassigned(&self) -> Result<(), TriggererError> {
        let count: i64 = sqlx::query_scalar("select count(*) from trigger where triggerer_id = $1")
            .bind(self.job_id)
            .fetch_one(self.pool)
            .await?;
        let capacity = self.config.capacity - count;
        if capacity <= 0 {
            return Ok(());
        }
        let mut assigned_total = 0;
        for source in [Assignment::Callback, Assignment::Task, Assignment::Asset] {
            // Each pass is capped so one triggerer cannot drain every trigger and starve the
            // others; the capacity left shrinks with what earlier passes took.
            let remaining = capacity - assigned_total;
            if remaining <= 0 {
                break;
            }
            let limit = remaining.min(self.config.max_trigger_to_select_per_loop);
            let assigned = sqlx::query(sqlx::AssertSqlSafe(source.sql()))
                .bind(self.job_id)
                .bind(self.config.health_check_threshold_secs)
                .bind(limit)
                .bind(
                    self.config
                        .queues
                        .as_deref()
                        .filter(|queues| !queues.is_empty()),
                )
                .bind(self.config.multi_team)
                .bind(self.config.team_name.as_deref())
                .execute(self.pool)
                .await?
                .rows_affected() as i64;
            assigned_total += assigned;
        }
        Ok(())
    }

    /// `Trigger.ids_for_triggerer`. A `running` trigger keeps what it was created with, so only
    /// its id and deadline are read again (`triggerer_job_runner.py`, `update_triggers`): its
    /// kwargs, callback payload and watched assets are not loaded every second. The serialized
    /// Dag of a `start_from_trigger` task is loaded once per Dag version per batch, not once per
    /// trigger.
    async fn assigned(&self, running: &HashSet<i32>) -> Result<Vec<Assigned>, TriggererError> {
        let running: Vec<i32> = running.iter().copied().collect();
        let rows = assigned_rows(self.pool, self.job_id, &self.config, &running).await?;
        let keys = fernet_keys();
        // One parse per Dag version for the whole batch, shared: the document is copied only
        // for a task that actually starts from its trigger, and a normal trigger is one set
        // lookup.
        let mut dag_cache: HashMap<String, Option<CachedDag>> = HashMap::new();
        // One lookup per distinct pinned template for the whole batch, not one per trigger:
        // a start with 1,000 deferred triggers must not run 1,000 identical queries.
        let mut template_cache: HashMap<Option<i32>, Option<String>> = HashMap::new();
        let mut assigned = Vec::with_capacity(rows.len());
        for row in &rows {
            let id: i32 = row.get("id");
            let classpath: String = row.get("classpath");
            let timeout_at = row.get("timeout_at");
            let ti_id: Option<String> = row.get("ti_id");
            let task_id: Option<String> = row.get("ti_task_id");
            let dag_id: Option<String> = ti_id.as_ref().map(|_| row.get("ti_dag_id"));
            let run_id: Option<String> = ti_id.as_ref().map(|_| row.get("ti_run_id"));
            let dag_version_id: Option<String> = row.get("dag_version_id");
            let region_index: i32 = row.get::<Option<i32>, _>("region_index").unwrap_or(-1);
            let region_id: Option<String> = row.get("region_id");
            let regional = region_id
                .as_deref()
                .is_some_and(|region| region != NO_REGION);
            let ti = ti_id.as_ref().map(|ti_id| {
                // `get_public_region` (`models/task_coordinates.py`): a row outside a dynamic
                // region reports no region and its plain index; a regional row keeps both.
                // A 2-to-3 upgrade TI may have no dag_version_id; the runner then fails that
                // trigger with a validation error instead of running it without a DAG.
                json!({
                    "id": ti_id,
                    "task_id": task_id,
                    "dag_id": dag_id,
                    "run_id": run_id,
                    "try_number": row.get::<i32, _>("try_number"),
                    "dag_version_id": dag_version_id,
                    "map_index": row.get::<Option<i32>, _>("public_map_index").unwrap_or(-1),
                    "region_id": if regional { json!(region_id) } else { Value::Null },
                    "region_index": if regional { json!(region_index) } else { Value::Null },
                    "queue": row.get::<Option<String>, _>("ti_queue").unwrap_or_else(|| "default".to_string()),
                })
            });
            let watched_assets: Value = row.get("watched_assets");
            // Only a `start_from_trigger` task is rendered from a template context, so only it
            // needs the serialized DAG (`triggerer_job_runner.py:1013-1044`).
            let (start_from_trigger, dag_data, dag_run_data, context_error) =
                match (ti_id.as_ref(), task_id.as_deref()) {
                    (Some(_), Some(task_id)) => {
                        // The reference resolves the Dag for the run first, then the TI version
                        // (`triggerer_job_runner.py:1000-1006`).
                        let version = row
                            .get::<Option<String>, _>("run_dag_version_id")
                            .or_else(|| dag_version_id.clone());
                        let data = match version {
                            Some(version) => {
                                if let Some(cached) = dag_cache.get(&version) {
                                    cached.clone()
                                } else {
                                    let loaded =
                                        serialized_dag(self.pool, &version).await?.map(|data| {
                                            let starts = start_from_trigger_tasks(&data);
                                            (Arc::new(data), starts)
                                        });
                                    dag_cache.insert(version, loaded.clone());
                                    loaded
                                }
                            }
                            None => None,
                        };
                        let starts = data.as_ref().is_some_and(|(_, ids)| ids.contains(task_id));
                        match (starts, dag_id.as_deref(), run_id.as_deref()) {
                            (true, Some(dag_id), Some(run_id)) => {
                                match airflow_execution::dag_run(self.pool, dag_id, run_id).await {
                                    Ok(run) => (
                                        true,
                                        data.map(|(data, _)| (*data).clone()),
                                        Some(run),
                                        None,
                                    ),
                                    // One bad row fails only its trigger, never the batch.
                                    Err(err) => (
                                        true,
                                        None,
                                        None,
                                        Some(format!(
                                            "cannot load DagRun {dag_id}/{run_id}: {}",
                                            err.body()
                                        )),
                                    ),
                                }
                            }
                            (true, _, _) => {
                                (true, data.map(|(data, _)| (*data).clone()), None, None)
                            }
                            _ => (false, None, None, None),
                        }
                    }
                    _ => (false, None, None, None),
                };
            let mut kwargs: String = row.get("kwargs");
            // Persist legacy plaintext rows encrypted at rest when picked up, then decrypt the
            // stored value for the runner.
            match encrypt_plaintext(&kwargs, keys.as_deref()) {
                Ok(Some(encrypted)) => {
                    match sqlx::query("update trigger set kwargs = $2 where id = $1")
                        .bind(id)
                        .bind(&encrypted)
                        .execute(self.pool)
                        .await
                    {
                        Ok(_) => kwargs = encrypted,
                        Err(err) => eprintln!(
                            "airflow-triggerer: cannot encrypt kwargs of trigger {id}: {err}"
                        ),
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    eprintln!("airflow-triggerer: cannot encrypt kwargs of trigger {id}: {err:?}")
                }
            }
            let log_path =
                Self::trigger_log_path(self.pool, self.job_id, row, &mut template_cache).await;
            assigned.push(Assigned {
                id,
                classpath,
                kwargs: Some(decrypt_kwargs(&kwargs, keys.as_deref())),
                timeout_at,
                ti,
                dag_data,
                dag_run_data,
                start_from_trigger,
                context_error,
                watched_assets,
                log_path,
            });
        }
        for (id, timeout_at) in running_rows(self.pool, self.job_id, &self.config, &running).await?
        {
            assigned.push(Assigned {
                id,
                classpath: String::new(),
                kwargs: None,
                timeout_at,
                ti: None,
                dag_data: None,
                dag_run_data: None,
                start_from_trigger: false,
                context_error: None,
                watched_assets: Value::Null,
                log_path: None,
            });
        }
        Ok(assigned)
    }

    /// The trigger log file of one assigned row, relative to the base log folder:
    /// `<rendered task log path>.trigger.<job id>.log` (`FileTaskHandler.add_triggerer_suffix`).
    /// The filename template is the run's pinned `LogTemplate` row, the same one the API reader
    /// renders, never the current configuration.
    async fn trigger_log_path(
        pool: &PgPool,
        job_id: i32,
        row: &sqlx::postgres::PgRow,
        template_cache: &mut HashMap<Option<i32>, Option<String>>,
    ) -> Option<String> {
        let ti_id: Option<String> = row.try_get("ti_id").ok().flatten();
        if ti_id.is_none() {
            let callback_id: Option<String> = row.try_get("callback_id").ok().flatten();
            let data: Option<Value> = row.try_get("callback_data").ok().flatten();
            return match (callback_id, data) {
                (Some(id), Some(data)) => callback_log_path(&id, &data),
                _ => None,
            };
        }
        let template_id: Option<i32> = row.try_get("log_template_id").ok().flatten();
        let template = if let Some(cached) = template_cache.get(&template_id) {
            cached.clone()
        } else {
            let loaded = airflow_dags::task_log_path::template(pool, template_id)
                .await
                .ok()
                .flatten();
            template_cache.insert(template_id, loaded.clone());
            loaded
        };
        let template = template?;
        if !airflow_dags::task_log_path::supported(&template) {
            return None;
        }
        let (dag_id, run_id, task_id) = (
            row.try_get::<Option<String>, _>("ti_dag_id").ok().flatten(),
            row.try_get::<Option<String>, _>("ti_run_id").ok().flatten(),
            row.try_get::<Option<String>, _>("ti_task_id")
                .ok()
                .flatten(),
        );
        let (Some(dag_id), Some(run_id), Some(task_id)) = (dag_id, run_id, task_id) else {
            return None;
        };
        let region_id = row
            .try_get::<Option<String>, _>("region_id")
            .ok()
            .flatten()
            .and_then(|id| uuid::Uuid::parse_str(&id).ok())
            .unwrap_or_else(|| {
                uuid::Uuid::parse_str(NO_REGION).expect("the no-region sentinel is a uuid")
            });
        let address = airflow_dags::task_log_path::TaskLogAddress {
            dag_id: &dag_id,
            run_id: &run_id,
            task_id: &task_id,
            try_number: row.try_get("try_number").unwrap_or(1),
            ti_id: ti_id.as_deref(),
            logical_date: row.try_get("logical_date").ok().flatten(),
            run_after: row.try_get("run_after").ok().flatten(),
            data_interval_start: row.try_get("data_interval_start").ok().flatten(),
            data_interval_end: row.try_get("data_interval_end").ok().flatten(),
            version: row
                .try_get::<Option<String>, _>("log_version")
                .ok()
                .flatten()
                .and_then(|version| uuid::Uuid::parse_str(&version).ok()),
            region_id,
            region_index: row
                .try_get::<Option<i32>, _>("region_index")
                .ok()
                .flatten()
                .unwrap_or(-1),
        };
        match airflow_dags::task_log_path::render(pool, &template, &address).await {
            Ok(path) => Some(format!("{path}.trigger.{job_id}.log")),
            Err(err) => {
                eprintln!(
                    "airflow-triggerer: cannot render the log path of trigger {dag_id}/{run_id}/{task_id}: {err}"
                );
                None
            }
        }
    }

    /// Current `triggerer_id` of each row that still exists.
    async fn trigger_owners(&self, ids: &[i32]) -> Result<HashMap<i32, Option<i32>>, sqlx::Error> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let rows = sqlx::query("select id, triggerer_id from trigger where id = any($1::int4[])")
            .bind(ids.to_vec())
            .fetch_all(self.pool)
            .await?;
        Ok(rows
            .iter()
            .map(|row| (row.get("id"), row.get("triggerer_id")))
            .collect())
    }

    /// Diff the DB assignment against what the runner has: create new triggers, cancel gone ones
    /// (user action vs reassignment), enforce `trigger_timeout`. `generation` is the finished
    /// state generation read before the assignment query.
    async fn reconcile(&self, assigned: Vec<Assigned>, generation: u64) {
        let assigned_ids: HashSet<i32> = assigned.iter().map(|item| item.id).collect();
        let inspect: Vec<i32> = {
            let state = self.state.lock().await;
            state
                .runs
                .keys()
                .chain(state.suppressed.iter())
                .filter(|id| !assigned_ids.contains(id))
                .copied()
                .collect::<HashSet<_>>()
                .into_iter()
                .collect()
        };
        // A missing owner means "row deleted" (`on_kill()`), so a failed lookup decides
        // nothing: the next pass asks again.
        let owners = match self.trigger_owners(&inspect).await {
            Ok(owners) => owners,
            Err(err) => {
                eprintln!("airflow-triggerer: cannot read the trigger owners: {err}");
                return;
            }
        };
        let now_epoch = epoch_now();
        let deadlines: HashMap<i32, Option<f64>> = assigned
            .iter()
            .map(|item| (item.id, item.timeout_at))
            .collect();

        let mut cancels: Vec<(i32, CancelReason)> = Vec::new();
        let mut commands: Vec<Value> = Vec::new();
        let mut failures: Vec<(i32, Option<String>)> = Vec::new();
        let mut running_callbacks: Vec<i32> = Vec::new();
        {
            let mut state = self.state.lock().await;
            state.finished.retain(&assigned_ids);
            // Suppression lasts while an expired deadline is attached to the row: a timed-out
            // trigger must not be restarted, but once the sweep detaches the expired task
            // instance (deadline gone or in the future) another deferred task may still need it.
            state.suppressed.retain(|id| {
                if let Some(deadline) = deadlines.get(id) {
                    return deadline.is_some_and(|deadline| deadline <= now_epoch);
                }
                match owners.get(id) {
                    None => false,
                    Some(Some(owner)) => *owner == self.job_id,
                    Some(None) => true,
                }
            });

            for (id, run) in state.runs.iter_mut() {
                if assigned_ids.contains(id) {
                    continue;
                }
                let reason = match owners.get(id) {
                    // The row is gone: the user acted on the task, so `on_kill()` applies.
                    None => CancelReason::User,
                    _ => CancelReason::Release,
                };
                match &mut run.status {
                    RunStatus::Running => {
                        run.status = RunStatus::Cancelling {
                            reason,
                            since: Instant::now(),
                            redelivered: false,
                        };
                        cancels.push((*id, reason));
                    }
                    RunStatus::Cancelling {
                        since, redelivered, ..
                    } => {
                        // The reference re-sends the cancelling set: a repeat cancel would land
                        // inside on_kill()'s await and abort it before its grace expired.
                        if !*redelivered
                            && since.elapsed().as_secs_f64()
                                >= self.config.on_kill_timeout_secs + 5.0
                        {
                            *redelivered = true;
                            cancels.push((*id, reason));
                        }
                    }
                }
            }

            let now = now_epoch;
            for (id, run) in state.runs.iter_mut() {
                if let RunStatus::Running = run.status
                    && run.timeout_at.is_some_and(|deadline| deadline <= now)
                {
                    run.status = RunStatus::Cancelling {
                        reason: CancelReason::Timeout,
                        since: Instant::now(),
                        redelivered: false,
                    };
                    cancels.push((*id, CancelReason::Timeout));
                }
            }

            let can_create = state
                .runner
                .as_ref()
                .is_some_and(|runner| runner.kill.is_some() && !runner.planned);
            for item in assigned {
                if !can_create
                    || state.runs.contains_key(&item.id)
                    || state.suppressed.contains(&item.id)
                    || state.finished.finished_after(item.id, generation)
                {
                    continue;
                }
                if let Some(err) = &item.context_error {
                    failures.push((item.id, Some(err.clone())));
                    state.suppressed.insert(item.id);
                    continue;
                }
                let Some(kwargs) = &item.kwargs else {
                    // Already running: its kwargs were decrypted when it was created.
                    continue;
                };
                let kwargs = match kwargs {
                    Ok(kwargs) => kwargs,
                    Err(err) => {
                        failures.push((item.id, Some(err.clone())));
                        state.suppressed.insert(item.id);
                        continue;
                    }
                };
                let command = if item.classpath == event::CALLBACK_TRIGGER_CLASSPATH {
                    match event::callback_command(item.id, kwargs) {
                        Ok(command) => {
                            running_callbacks.push(item.id);
                            command
                        }
                        Err(err) => {
                            failures.push((item.id, Some(err)));
                            state.suppressed.insert(item.id);
                            continue;
                        }
                    }
                } else {
                    let mut command = json!({
                        "type": "create",
                        "id": item.id,
                        "classpath": item.classpath,
                        "kwargs": kwargs,
                        "timeout_after": item.timeout_at,
                    });
                    if let Some(ti) = &item.ti {
                        command["ti"] = ti.clone();
                    }
                    if item
                        .watched_assets
                        .as_array()
                        .is_some_and(|assets| !assets.is_empty())
                    {
                        command["watched_assets"] = item.watched_assets.clone();
                    }
                    if item.start_from_trigger {
                        command["start_from_trigger"] = json!(true);
                        command["dag_data"] = item.dag_data.clone().unwrap_or(Value::Null);
                        command["dag_run_data"] = item.dag_run_data.clone().unwrap_or(Value::Null);
                    }
                    command
                };
                if let Some(path) = &item.log_path {
                    self.logs.register(item.id, path.clone()).await;
                }
                state.runs.insert(
                    item.id,
                    TriggerRun {
                        status: RunStatus::Running,
                        timeout_at: item.timeout_at,
                        events: 0,
                        failed: false,
                    },
                );
                commands.push(command);
            }

            if let Some(runner) = state.runner.as_mut() {
                for (id, reason) in cancels {
                    let command = json!({"type": "cancel", "id": id, "reason": reason.as_str()});
                    let _ = runner.outbox.send(format!("{command}\n"));
                }
                for command in commands {
                    let _ = runner.outbox.send(format!("{command}\n"));
                }
            }
        }
        for (id, traceback) in failures {
            submit_failure(self.pool, self.job_id, id, traceback.as_deref()).await;
        }
        for id in running_callbacks {
            callback_event(self.pool, id, &json!({ "state": "running" })).await;
        }
    }

    /// Stop the runner gracefully (cancel, `cleanup()`, no `on_kill()`) and close the job.
    async fn stop(&self, job_state: &str) {
        {
            let mut state = self.state.lock().await;
            if let Some(runner) = state.runner.as_mut() {
                runner.planned = true;
                runner.planned_at = Some(Instant::now());
                let _ = runner.outbox.send("{\"type\":\"shutdown\"}\n".to_string());
            }
        }
        let deadline = Instant::now()
            + Duration::from_secs_f64(self.config.on_kill_timeout_secs.max(1.0) + 5.0);
        while Instant::now() < deadline && self.state.lock().await.runner.is_some() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if let Some(runner) = self.state.lock().await.runner.take()
            && let Some(kill) = runner.kill
        {
            let _ = kill.send(());
        }
        let _ = sqlx::query("update job set state = $2, end_date = now() where id = $1")
            .bind(self.job_id)
            .bind(job_state)
            .execute(self.pool)
            .await;
    }
}

/// Undo the `ExtendedJSON` dict envelopes of a stored callback payload.
fn unwrap_envelopes(value: &Value) -> Value {
    match value {
        Value::Object(map) if map.get("__type").and_then(Value::as_str) == Some("dict") => map
            .get("__var")
            .map(unwrap_envelopes)
            .unwrap_or(Value::Null),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), unwrap_envelopes(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(unwrap_envelopes).collect()),
        other => other.clone(),
    }
}

/// `_SAFE_PATH_COMPONENT` (`utils/log/path_log_reader.py`): dag ids, run ids and callback ids
/// are user input and must stay one path component inside the base folder.
fn safe_log_component(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && value.chars().all(|c| {
            c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ':' | '+' | '-' | '~' | '@')
        })
}

/// `triggerer_callbacks/<dag>/<run>/<callback id>/callback.log` (`_create_workload`): one
/// directory per callback, so a remote handler deleting a callback's folder never touches
/// another callback's log. A component the API reader would reject gets no file.
fn callback_log_path(callback_id: &str, data: &Value) -> Option<String> {
    let data = unwrap_envelopes(data);
    let dag_run = data.pointer("/kwargs/context/dag_run");
    let dag_id = data
        .get("dag_id")
        .and_then(Value::as_str)
        .or_else(|| {
            dag_run
                .and_then(|run| run.get("dag_id"))
                .and_then(Value::as_str)
        })
        .unwrap_or("unknown");
    let run_id = dag_run
        .and_then(|run| run.get("dag_run_id").or_else(|| run.get("run_id")))
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    (safe_log_component(dag_id) && safe_log_component(run_id) && safe_log_component(callback_id))
        .then(|| format!("triggerer_callbacks/{dag_id}/{run_id}/{callback_id}/callback.log"))
}

/// A task instance outside any dynamic region (`models/dynamic_region.py:55`).
const NO_REGION: &str = "00000000-0000-0000-0000-000000000000";

/// `SerializedDagModel.data` of one Dag version (`serialized_dag.dag_version_id`), decoding a
/// row Airflow stored compressed (`data` is JSON null, the document is in `data_compressed`).
async fn serialized_dag(pool: &PgPool, version: &str) -> Result<Option<Value>, sqlx::Error> {
    let row = sqlx::query(
        "select data, data_compressed from serialized_dag
          where dag_version_id = $1::uuid limit 1",
    )
    .bind(version)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    // A compressed row stores JSON null, which is `Some(Value::Null)`, not SQL NULL.
    match row.try_get::<Option<Value>, _>("data")? {
        Some(Value::Null) | None => {}
        Some(data) => return Ok(Some(data)),
    }
    let compressed: Option<Vec<u8>> = row.try_get("data_compressed")?;
    let Some(blob) = compressed else {
        return Ok(None);
    };
    match airflow_db::decode_compressed_payload(&blob) {
        Ok(data) => Ok(Some(data)),
        Err(err) => {
            eprintln!("airflow-triggerer: cannot decode a compressed Dag version {version}: {err}");
            Ok(None)
        }
    }
}

fn cli_value(
    args: &[String],
    index: &mut usize,
    inline: Option<String>,
    flag: &str,
) -> Result<String, String> {
    match inline {
        Some(value) => {
            *index += 1;
            Ok(value)
        }
        None => {
            let value = args
                .get(*index + 1)
                .cloned()
                .ok_or_else(|| format!("argument {flag}: expected one argument"))?;
            *index += 2;
            Ok(value)
        }
    }
}

/// Task ids whose effective settings start from their trigger. The serialized task is wrapped
/// as `{"__var": ..., "__type": "operator"}`, so read it through [`DagTasks`], the same fold the
/// scheduler uses (wrapper removed, client defaults and mapped partial kwargs applied). Computed
/// once per Dag version: folding every task per trigger would be quadratic.
fn start_from_trigger_tasks(data: &Value) -> HashSet<String> {
    DagTasks::from_data(data)
        .tasks()
        .iter()
        .filter(|(_, task)| {
            task.get("start_from_trigger")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        })
        .map(|(task_id, _)| task_id.clone())
        .collect()
}

/// The one parsed Dag document of a version and the task ids that start from their trigger.
type CachedDag = (Arc<Value>, HashSet<String>);

/// The queue and team filter of `ids_for_triggerer`; `$1` job, `$2` queues, `$3` multi_team,
/// `$4` team.
const OWNED_TRIGGERS: &str = "t.triggerer_id = $1
           and (($2::text[] is null and t.queue is null) or t.queue = any($2::text[]))
           and (not $3::bool or (($4::text is null and t.team_name is null) or t.team_name = $4::text))";

/// The earliest deadline of the deferred task instances of trigger `t`.
const TRIGGER_TIMEOUT: &str =
    "(select extract(epoch from min(ti2.trigger_timeout))::double precision
                  from task_instance ti2
                 where ti2.trigger_id = t.id and ti2.state = 'deferred' and ti2.working_set)";

/// Id and deadline of the triggers already running that this job still owns.
async fn running_rows(
    pool: &PgPool,
    job_id: i32,
    config: &TriggererConfig,
    running: &[i32],
) -> Result<Vec<(i32, Option<f64>)>, sqlx::Error> {
    let sql = format!(
        "select t.id, {TRIGGER_TIMEOUT} from trigger t where {OWNED_TRIGGERS} and t.id = any($5)"
    );
    sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .bind(job_id)
        .bind(config.queues.as_deref().filter(|queues| !queues.is_empty()))
        .bind(config.multi_team)
        .bind(config.team_name.as_deref())
        .bind(running)
        .fetch_all(pool)
        .await
}

/// The trigger rows this job owns and is not yet running, with their first deferred task
/// instance.
async fn assigned_rows(
    pool: &PgPool,
    job_id: i32,
    config: &TriggererConfig,
    running: &[i32],
) -> Result<Vec<sqlx::postgres::PgRow>, sqlx::Error> {
    let sql = format!(
        r#"
        select t.id, t.classpath, t.kwargs,
               ti.id::text as ti_id, ti.dag_id as ti_dag_id, ti.run_id as ti_run_id,
               ti.task_id as ti_task_id, ti.try_number,
               ti.dag_version_id::text as dag_version_id,
               ti.run_dag_version_id, ti.queue as ti_queue, ti.region_index,
               ti.region_id::text as region_id,
               ti.log_template_id, ti.logical_date, ti.run_after,
               ti.data_interval_start, ti.data_interval_end, ti.log_version,
               cb.id::text as callback_id, cb.data as callback_data,
               {PUBLIC_MAP_INDEX} as public_map_index,
               {TRIGGER_TIMEOUT} as timeout_at,
               coalesce((select jsonb_agg(jsonb_build_object('name', a.name, 'uri', a.uri)
                                          order by a.name, a.uri)
                           from asset_watcher aw join asset a on a.id = aw.asset_id
                          where aw.trigger_id = t.id), '[]'::jsonb) as watched_assets
          from trigger t
          left join callback cb on cb.trigger_id = t.id
          left join lateral (
              select * from (
                  select ti.*,
                         dr.log_template_id, dr.logical_date, dr.run_after,
                         dr.data_interval_start, dr.data_interval_end,
                         coalesce(ti.dag_version_id, dr.created_dag_version_id)::text as log_version,
                         case when dr.bundle_version is not null
                                   and dr.created_dag_version_id is not null
                              then dr.created_dag_version_id
                              else coalesce(
                                  (select dv.id from dag_version dv
                                    where dv.dag_id = dr.dag_id
                                    order by dv.version_number desc limit 1),
                                  dr.created_dag_version_id)
                         end::text as run_dag_version_id
                    from task_instance ti
                    left join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
                   where ti.trigger_id = t.id and ti.state = 'deferred' and ti.working_set
                   order by ti.id
                   limit 1
              ) row
          ) ti on true
         where {OWNED_TRIGGERS} and t.id <> all($5)
         order by t.id
        "#
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(job_id)
        .bind(config.queues.as_deref().filter(|queues| !queues.is_empty()))
        .bind(config.multi_team)
        .bind(config.team_name.as_deref())
        .bind(running)
        .fetch_all(pool)
        .await
}

/// The three assignment passes of `Trigger.get_sorted_triggers` (`models/trigger.py:489-568`),
/// in the reference's priority order.
enum Assignment {
    Callback,
    Task,
    Asset,
}

impl Assignment {
    fn sql(&self) -> String {
        // `$2` health threshold, `$3` per-pass limit, `$4` queues, `$5` multi_team, `$6` team.
        // Locking only the trigger row (`of t`) keeps the joined callback/task_instance rows
        // writable by the scheduler, and SKIP LOCKED stops two triggerers taking one trigger.
        let (join, order) = match self {
            Assignment::Callback => (
                "join callback c on c.trigger_id = t.id",
                "c.priority_weight desc, t.created_date",
            ),
            Assignment::Task => (
                "join task_instance ti on ti.trigger_id = t.id",
                "coalesce(ti.priority_weight, 0) desc, t.created_date",
            ),
            Assignment::Asset => (
                "where exists (select 1 from asset_watcher aw where aw.trigger_id = t.id)",
                "t.created_date",
            ),
        };
        let where_clause = if matches!(self, Assignment::Asset) {
            "and (t.triggerer_id is null or t.triggerer_id not in (select id from alive))
             and (($4::text[] is null and t.queue is null) or t.queue = any($4::text[]))
             and (not $5::bool or (($6::text is null and t.team_name is null) or t.team_name = $6::text))"
        } else {
            "where (t.triggerer_id is null or t.triggerer_id not in (select id from alive))
               and (($4::text[] is null and t.queue is null) or t.queue = any($4::text[]))
               and (not $5::bool or (($6::text is null and t.team_name is null) or t.team_name = $6::text))"
        };
        format!(
            r#"
            with alive as (
                select id from job
                 where job_type = 'TriggererJob' and end_date is null
                   and latest_heartbeat > now() - make_interval(secs => $2)
            )
            update trigger set triggerer_id = $1
             where id in (
                 select t.id from trigger t {join}
                  {where_clause}
                  order by {order}
                  limit $3
                  for update of t skip locked)
            "#
        )
    }
}

fn epoch_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs_f64())
        .unwrap_or(0.0)
}

const STDERR_TAIL: usize = 16 * 1024;

/// Keeps the last `STDERR_TAIL` bytes: the traceback that explains a death comes last.
fn keep_tail(tail: &mut String, line: &str) {
    tail.push_str(line);
    if tail.len() > STDERR_TAIL {
        let mut cut = tail.len() - STDERR_TAIL;
        while !tail.is_char_boundary(cut) {
            cut += 1;
        }
        tail.drain(..cut);
    }
}

fn spawn_reader(
    mut child: tokio::process::Child,
    stdout: tokio::process::ChildStdout,
    stderr: tokio::process::ChildStderr,
    mut kill_rx: oneshot::Receiver<()>,
    sender: mpsc::Sender<RunnerEvent>,
) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        let mut stderr_task = tokio::spawn(async move {
            let mut stderr = BufReader::new(stderr);
            let mut bytes = Vec::new();
            let mut tail = String::new();
            loop {
                bytes.clear();
                match stderr.read_until(b'\n', &mut bytes).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        // Trigger code writes here too: stopping at a stray byte breaks its pipe.
                        let line = String::from_utf8_lossy(&bytes);
                        eprint!("{line}");
                        keep_tail(&mut tail, &line);
                    }
                }
            }
            tail
        });
        let mut status = None;
        loop {
            tokio::select! {
                biased;
                _ = &mut kill_rx => {
                    let _ = child.start_kill();
                    break;
                }
                exited = child.wait() => {
                    // The process is gone even if a grandchild still holds the pipes open.
                    status = exited.ok().and_then(|status| status.code());
                    break;
                }
                line = lines.next_line() => match line {
                    Ok(Some(line)) => {
                        if sender.send(RunnerEvent::Line(line)).await.is_err() {
                            break;
                        }
                    }
                    _ => break,
                },
            }
        }
        let status = match status {
            Some(code) => Some(code),
            None => child.wait().await.ok().and_then(|status| status.code()),
        };
        // Drain what the runner wrote before exiting, but never wait forever on a pipe a
        // grandchild inherited. The limit is on the pipe only: a full queue loses no line.
        while let Ok(Ok(Some(line))) =
            tokio::time::timeout(Duration::from_secs(2), lines.next_line()).await
        {
            if sender.send(RunnerEvent::Line(line)).await.is_err() {
                break;
            }
        }
        let stderr = match tokio::time::timeout(Duration::from_secs(5), &mut stderr_task).await {
            Ok(result) => result.unwrap_or_default(),
            Err(_) => {
                stderr_task.abort();
                String::new()
            }
        };
        let _ = sender.send(RunnerEvent::Exit { status, stderr }).await;
    });
}

async fn handle_runner_event(
    pool: &PgPool,
    job_id: i32,
    state: &Arc<Mutex<State>>,
    logs: &TriggerLogs,
    event: RunnerEvent,
) {
    match event {
        RunnerEvent::Line(line) => handle_runner_line(pool, job_id, state, logs, &line).await,
        RunnerEvent::Exit { status, stderr } => {
            handle_runner_exit(pool, job_id, state, logs, status, &stderr).await
        }
    }
}

async fn handle_runner_line(
    pool: &PgPool,
    job_id: i32,
    state: &Arc<Mutex<State>>,
    logs: &TriggerLogs,
    line: &str,
) {
    let Some(frame) = event::parse_runner_frame(line) else {
        return;
    };
    if let Some(runner) = state.lock().await.runner.as_mut() {
        // Any record, heartbeat included, proves the event loop is running.
        runner.last_message = Instant::now();
    }
    match frame {
        event::RunnerFrame::Heartbeat => {}
        event::RunnerFrame::Event {
            id,
            payload,
            legacy,
            legacy_error,
        } => {
            if let Some(run) = state.lock().await.runs.get_mut(&id) {
                run.events += 1;
            }
            let saved = match payload {
                event::EventPayload::TaskEnd {
                    state: task_state,
                    xcoms,
                    xcoms_error,
                } => finish_task(pool, id, &task_state, &xcoms, xcoms_error.as_deref()).await,
                event::EventPayload::Payload(payload) => {
                    dispatch_event(pool, id, &payload, legacy.as_ref(), legacy_error.as_deref())
                        .await
                }
            };
            if !saved {
                kill_runner(state).await;
            }
        }
        event::RunnerFrame::Callback { id, result } => {
            let payload = match result {
                Ok(body) => json!({ "state": "success", "body": body }),
                Err(error) => json!({
                    "state": "failed",
                    "body": event::callback_failure_body(&error),
                }),
            };
            callback_event(pool, id, &payload).await;
        }
        event::RunnerFrame::Failed { id, traceback } => {
            let fail = {
                let mut state = state.lock().await;
                state.runs.get_mut(&id).is_some_and(|run| {
                    run.failed = true;
                    run.events == 0
                })
            };
            if fail {
                submit_failure(pool, job_id, id, traceback.as_deref()).await;
            } else if let Some(traceback) = traceback {
                eprintln!("airflow-triggerer: trigger {id} failed after an event: {traceback}");
            }
        }
        event::RunnerFrame::Request {
            id,
            trigger_id,
            body,
        } => {
            // One task per request: a slow lookup must never delay another trigger's event or
            // request on the shared pipe.
            let pool = pool.clone();
            let state = state.clone();
            tokio::spawn(async move {
                let response = requests::handle(&pool, trigger_id, &body).await;
                let frame = json!({ "type": "response", "id": id, "body": response });
                if let Some(runner) = state.lock().await.runner.as_mut() {
                    let _ = runner.outbox.send(format!("{frame}\n"));
                }
            });
        }
        event::RunnerFrame::EventError { id, reason, error } => {
            if let Some(run) = state.lock().await.runs.get_mut(&id) {
                // The task is failed through __fail__ here; the finished frame must not fail it
                // a second time.
                run.failed = true;
            }
            if !event_error(pool, id, &reason, &error).await {
                kill_runner(state).await;
            }
        }
        event::RunnerFrame::Finished { id } => {
            // The runner's close marker queues behind every log line not yet written.
            let ack = logs.close(id).await;
            let fail = {
                let mut state = state.lock().await;
                let mut fail = false;
                if let Some(run) = state.runs.remove(&id) {
                    match run.status {
                        // `cleanup_finished_triggers` fails a trigger that exited without
                        // yielding anything (including one that returned a TriggerEvent). The
                        // row would stay deferred and be created again forever otherwise.
                        RunStatus::Running if run.events == 0 && !run.failed => {
                            fail = true;
                            state.suppressed.insert(id);
                        }
                        RunStatus::Cancelling {
                            reason: CancelReason::Timeout,
                            ..
                        } => {
                            state.suppressed.insert(id);
                        }
                        _ => {}
                    }
                    state.finished.finish(id);
                }
                if let Some(runner) = state.runner.as_mut() {
                    runner.handled += 1;
                    runner.last_message = Instant::now();
                }
                fail
            };
            if fail {
                // The log is complete before the task is resumed with the failure, as in 3.4.1.
                // Any other trigger resumed with its event frame, so waiting would only delay
                // the events queued behind this one.
                let _ = tokio::time::timeout(Duration::from_secs(5), ack).await;
                submit_failure(pool, job_id, id, None).await;
            }
        }
    }
}

/// An event could not be saved. The reference's triggerer dies there, so every trigger runs
/// again and repeats its events; killing the runner does the same through the exit handler. A
/// watcher never finishes by itself and would otherwise never repeat the lost one.
async fn kill_runner(state: &Arc<Mutex<State>>) {
    if let Some(runner) = state.lock().await.runner.as_mut()
        && !runner.planned
        && let Some(kill) = runner.kill.take()
    {
        eprintln!("airflow-triggerer: restarting the runner to repeat the lost event");
        let _ = kill.send(());
    }
}

async fn handle_runner_exit(
    pool: &PgPool,
    job_id: i32,
    state: &Arc<Mutex<State>>,
    logs: &TriggerLogs,
    status: Option<i32>,
    stderr: &str,
) {
    // Hold the lock across the release so the main loop cannot start a new runner (and insert
    // new runs) between the exit and clearing this runner's runs.
    let mut state = state.lock().await;
    let Some(runner) = state.runner.take() else {
        return;
    };
    // The socket ends by itself when the runner is gone: wait briefly so its last lines (the
    // ones a crash investigation needs) are read, and abort only when it is stuck.
    let mut log_task = runner.log_task;
    if tokio::time::timeout(Duration::from_secs(2), &mut log_task)
        .await
        .is_err()
    {
        log_task.abort();
    }
    // Whatever the runner wrote before exiting is queued ahead of this; files close after it.
    logs.reset().await;
    if runner.planned {
        return;
    }
    eprintln!(
        "airflow-triggerer: trigger runner exited unexpectedly (status {}){}",
        status.map_or_else(|| "signal".to_string(), |code| code.to_string()),
        if stderr.trim().is_empty() {
            String::new()
        } else {
            format!(": {}", stderr.trim())
        }
    );
    // Hand the triggers back so any triggerer, this one included, can pick them up again.
    if let Err(err) = sqlx::query("update trigger set triggerer_id = null where triggerer_id = $1")
        .bind(job_id)
        .execute(pool)
        .await
    {
        eprintln!("airflow-triggerer: cannot release triggers of job {job_id}: {err}");
    }
    state.runs.clear();
}

/// `[core] fernet_key` as the comma-separated key list the reference accepts.
fn fernet_keys() -> Option<String> {
    airflow_config::get("core", "fernet_key").filter(|keys| !keys.trim().is_empty())
}

/// `TriggerRunnerSupervisor._encrypt_plaintext_kwargs`: encrypt a legacy plaintext row when the
/// triggerer picks it up. Invalid JSON is left untouched for a later pass (the reference's
/// `json.loads` raises before encrypting). `None` means there is nothing to rewrite.
fn encrypt_plaintext(
    kwargs: &str,
    keys: Option<&str>,
) -> Result<Option<String>, airflow_fernet::DecryptError> {
    if !kwargs.starts_with('{') {
        return Ok(None);
    }
    let Some(keys) = keys else {
        return Ok(None);
    };
    if serde_json::from_str::<Value>(kwargs).is_err() {
        return Ok(None);
    }
    let encrypted = airflow_fernet::encrypt_new(kwargs.as_bytes(), keys)?;
    Ok((encrypted != kwargs).then_some(encrypted))
}

/// `Trigger._decrypt_kwargs` (`models/trigger.py:170-186`) decrypt/JSON stage: plaintext rows
/// start with `{`; otherwise the token is Fernet-decrypted with the comma-separated key list.
/// The runner deserializes the returned serde (or legacy `BaseSerialization`) kwargs envelope.
fn decrypt_kwargs(stored: &str, keys: Option<&str>) -> Result<Value, String> {
    let plaintext = if stored.starts_with('{') {
        stored.to_string()
    } else {
        let keys = keys
            .filter(|keys| !keys.trim().is_empty())
            .ok_or_else(|| "Fernet key is not configured".to_string())?;
        let bytes = airflow_fernet::decrypt(stored, keys)
            .map_err(|err| format!("Fernet decrypt failed: {err:?}"))?;
        String::from_utf8(bytes).map_err(|_| "decrypted kwargs are not UTF-8".to_string())?
    };
    let value: Value = serde_json::from_str(&plaintext)
        .map_err(|err| format!("trigger kwargs JSON is invalid: {err}"))?;
    if value.is_object() {
        Ok(value)
    } else {
        Err("trigger kwargs must be a JSON object".to_string())
    }
}

/// `Trigger.clean_unused` (`models/trigger.py:260-300`): detach task instances whose state is not
/// `deferred` (a NULL state never satisfies `!=` in SQL) and delete unreferenced triggers.
pub async fn clean_unused(pool: &PgPool) -> Result<(), TriggererError> {
    let batch: i64 = airflow_config::get("triggerer", "unreferenced_triggers_cleanup_batch_size")
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(500);
    if batch <= 0 {
        return Err(TriggererError::Config(
            "[triggerer] unreferenced_triggers_cleanup_batch_size must be at least 1".to_string(),
        ));
    }
    sqlx::query(
        "update task_instance set trigger_id = null, updated_at = now()
          where trigger_id is not null and (state is null or state != 'deferred')",
    )
    .execute(pool)
    .await?;
    sqlx::query(
        r#"
        delete from trigger t
         where t.id in (
             select t.id from trigger t
              where not exists (select 1 from task_instance ti where ti.trigger_id = t.id)
                and not exists (select 1 from asset_watcher aw where aw.trigger_id = t.id)
                and not exists (select 1 from callback c where c.trigger_id = t.id)
              order by t.id
              limit $1
              for update of t skip locked)
        "#,
    )
    .bind(batch)
    .execute(pool)
    .await?;
    Ok(())
}

/// `Callback.handle_event` (`models/callback.py:281-296`): the callback linked to this trigger
/// takes the event's `state`/`body`. The `trigger_id` guard makes a duplicate event a no-op.
async fn callback_event(pool: &PgPool, trigger_id: i32, payload: &Value) -> Option<bool> {
    let callback_id: Option<String> =
        sqlx::query_scalar("select id::text from callback where trigger_id = $1 limit 1")
            .bind(trigger_id)
            .fetch_optional(pool)
            .await
            .ok()
            .flatten();
    let callback_id = callback_id?;
    let state = payload.get("state").and_then(Value::as_str)?;
    if !matches!(state, "running" | "success" | "failed") {
        return Some(false);
    }
    let terminal = matches!(state, "success" | "failed");
    let output: Option<String> = match payload.get("body") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(other) => Some(other.to_string()),
    };
    let result = if terminal {
        sqlx::query(
            "update callback set state = $2, output = $3, trigger_id = null
              where id = $1::uuid and trigger_id = $4",
        )
        .bind(&callback_id)
        .bind(state)
        .bind(output)
        .bind(trigger_id)
        .execute(pool)
        .await
    } else {
        sqlx::query("update callback set state = $2 where id = $1::uuid and trigger_id = $3")
            .bind(&callback_id)
            .bind(state)
            .bind(trigger_id)
            .execute(pool)
            .await
    };
    if let Err(err) = result {
        eprintln!("airflow-triggerer: cannot update callback {callback_id}: {err}");
    }
    Some(terminal)
}

/// One deferred task instance a trigger event applies to, locked for the write.
struct EventTi {
    id: uuid::Uuid,
    dag_id: String,
    run_id: String,
    task_id: String,
    try_number: i32,
    max_tries: i32,
    dag_version_id: Option<String>,
    run_dag_version_id: Option<String>,
    region_index: i32,
    /// `public_map_index_expression`: the client-visible index of this attempt.
    map_index: i32,
    region_id: Option<String>,
    hostname: Option<String>,
    context_carrier: Option<Value>,
    queue: String,
}

impl EventTi {
    /// The SDK `TaskInstance` model the callback request carries.
    fn dto(&self) -> Value {
        let regional = self
            .region_id
            .as_deref()
            .is_some_and(|region| region != NO_REGION);
        json!({
            "id": self.id,
            "task_id": self.task_id,
            "dag_id": self.dag_id,
            "run_id": self.run_id,
            "try_number": self.try_number,
            "dag_version_id": self.dag_version_id,
            // `get_public_region`: a row outside a dynamic region reports no region.
            "map_index": self.map_index,
            "region_id": if regional { json!(self.region_id) } else { Value::Null },
            "region_index": if regional { json!(self.region_index) } else { Value::Null },
            "hostname": self.hostname,
            "context_carrier": self.context_carrier,
            "queue": self.queue,
        })
    }
}

fn ti_columns() -> String {
    format!(
        "ti.id, ti.dag_id, ti.run_id, ti.task_id, ti.try_number, ti.max_tries, \
         ti.dag_version_id::text as dag_version_id, \
         (case when dr.bundle_version is not null and dr.created_dag_version_id is not null \
               then dr.created_dag_version_id \
               else coalesce((select dv.id from dag_version dv where dv.dag_id = dr.dag_id \
                               order by dv.version_number desc limit 1), \
                             dr.created_dag_version_id) end)::text as run_dag_version_id, \
         {} as public_map_index, \
         ti.region_index, ti.region_id::text as region_id, ti.hostname, ti.context_carrier, \
         ti.queue",
        airflow_execution::mapped::PUBLIC_MAP_INDEX
    )
}

fn event_ti(row: &sqlx::postgres::PgRow) -> Result<EventTi, sqlx::Error> {
    Ok(EventTi {
        id: row.try_get("id")?,
        dag_id: row.try_get("dag_id")?,
        run_id: row.try_get("run_id")?,
        task_id: row.try_get("task_id")?,
        try_number: row.try_get("try_number")?,
        max_tries: row.try_get("max_tries")?,
        dag_version_id: row.try_get("dag_version_id")?,
        run_dag_version_id: row.try_get("run_dag_version_id")?,
        region_index: row.try_get("region_index")?,
        map_index: row.try_get("public_map_index")?,
        region_id: row.try_get("region_id")?,
        hostname: row.try_get("hostname")?,
        context_carrier: row.try_get("context_carrier")?,
        queue: row.try_get("queue")?,
    })
}

fn json_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "NoneType",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "str",
        Value::Array(_) => "list",
        Value::Object(_) => "dict",
    }
}

/// Why an event could not be handed to its task: the stored mapping or the payload encoding.
#[derive(Debug)]
enum Unresumable {
    Stored(String),
    Payload(String),
}

impl Unresumable {
    fn reason(&self) -> String {
        match self {
            Unresumable::Stored(detail) => format!(
                "Could not resume the task: its stored next_kwargs could not be decoded ({detail})"
            ),
            Unresumable::Payload(detail) => format!(
                "Could not resume the task: the event payload could not be serialized ({detail})"
            ),
        }
    }
}

/// `_split_stored_next_kwargs` (`models/trigger.py:569-607`): the stored mapping (values still
/// encoded) and whether it is the legacy `{"__type": "dict", "__var": {...}}` form. Null, empty
/// and missing all mean `{}`.
fn split_stored_next_kwargs(
    stored: Option<&Value>,
) -> Result<(serde_json::Map<String, Value>, bool), String> {
    let Some(stored) = stored.filter(|stored| !stored.is_null()) else {
        return Ok((serde_json::Map::new(), false));
    };
    let Value::Object(object) = stored else {
        return Err(format!(
            "next_kwargs is stored as {}, expected a dict",
            json_type(stored)
        ));
    };
    if let (Some(kind), Some(var)) = (object.get("__type"), object.get("__var")) {
        if kind != "dict" || !var.is_object() {
            return Err(format!(
                "next_kwargs is stored as a legacy {kind}, expected a dict"
            ));
        }
        return Ok((var.as_object().cloned().unwrap_or_default(), true));
    }
    if object.contains_key("__classname__") || object.contains_key("__version__") {
        return Err(format!(
            "next_kwargs is stored as an encoded {}, expected a dict",
            object.get("__classname__").unwrap_or(&Value::Null)
        ));
    }
    Ok((object.clone(), false))
}

/// `handle_event_submit`'s encoding step: add only the event to the stored mapping, keeping the
/// stored encoding (serde or legacy).
fn merge_event(
    stored: Option<&Value>,
    payload: &Value,
    legacy: Option<&Value>,
    legacy_error: Option<&str>,
) -> Result<Value, Unresumable> {
    let (mut map, is_legacy) = split_stored_next_kwargs(stored)
        .map_err(|err| Unresumable::Stored(format!("ValueError: {err}")))?;
    let event = if is_legacy {
        legacy.cloned().ok_or_else(|| {
            Unresumable::Payload(
                legacy_error
                    .unwrap_or("the event payload could not be serialized")
                    .to_string(),
            )
        })?
    } else {
        payload.clone()
    };
    map.insert("event".to_string(), event);
    if is_legacy {
        return Ok(json!({ "__type": "dict", "__var": map }));
    }
    Ok(Value::Object(map))
}

/// `_fail_unresumable_task_instance`: route through `__fail__` instead of stranding the task.
async fn fail_unresumable(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: uuid::Uuid,
    trigger_id: i32,
    unresumable: &Unresumable,
) -> Result<(), sqlx::Error> {
    let reason = unresumable.reason();
    let detail = match unresumable {
        Unresumable::Stored(detail) | Unresumable::Payload(detail) => detail,
    };
    let traceback = json!([format!("{reason}\n"), format!("{detail}\n")]);
    // The caller holds the row lock, so its trigger is still the one read.
    fail_with(tx, id, trigger_id, &reason, traceback).await
}

/// The runner could not encode an event: fail its task through `__fail__` with its reason.
async fn event_error(pool: &PgPool, trigger_id: i32, reason: &str, error: &str) -> bool {
    retry_operation("the event error", trigger_id, || async {
        event_error_once(pool, trigger_id, reason, error).await
    })
    .await
}

async fn event_error_once(
    pool: &PgPool,
    trigger_id: i32,
    reason: &str,
    error: &str,
) -> Result<(), sqlx::Error> {
    let ids: Vec<uuid::Uuid> = sqlx::query_scalar(
        "select id from task_instance
          where trigger_id = $1 and state = 'deferred' and working_set",
    )
    .bind(trigger_id)
    .fetch_all(pool)
    .await?;
    let traceback = json!([format!("{reason} ({error})\n")]);
    let mut first_error = None;
    for id in ids {
        // One transaction per row: a row that fails must not roll back the others.
        let result = async {
            let mut tx = pool.begin().await?;
            fail_with(&mut tx, id, trigger_id, reason, traceback.clone()).await?;
            tx.commit().await
        }
        .await;
        if let Err(err) = result {
            eprintln!("airflow-triggerer: cannot fail task instance {id}: {err}");
            first_error.get_or_insert(err);
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Fail one task through `__fail__`, only while it is still the deferred live attempt of this
/// trigger: a user clear or a success between the read and the write leaves the row alone
/// (0 rows is not an error).
async fn fail_with(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: uuid::Uuid,
    trigger_id: i32,
    reason: &str,
    traceback: Value,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        update task_instance
           set next_method = '__fail__',
               next_kwargs = jsonb_build_object('error', $3::text, 'traceback', $4::jsonb),
               trigger_id = null,
               state = 'scheduled',
               scheduled_dttm = now(),
               updated_at = now()
         where id = $1 and state = 'deferred' and working_set and trigger_id = $2
        "#,
    )
    .bind(id)
    .bind(trigger_id)
    .bind(reason)
    .bind(traceback)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

const MAX_EVENT_ATTEMPTS: u32 = 3;

/// Run one database operation for a trigger, retrying a bounded number of times. `false` when
/// every attempt failed: nothing is committed by a failed attempt, and the caller restarts the
/// runner so that the event happens again.
async fn retry_operation<E, F, Fut>(what: &str, trigger_id: i32, mut operation: F) -> bool
where
    E: std::fmt::Display,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(), E>>,
{
    for attempt in 1..=MAX_EVENT_ATTEMPTS {
        match operation().await {
            Ok(()) => return true,
            Err(err) if attempt < MAX_EVENT_ATTEMPTS => {
                eprintln!(
                    "airflow-triggerer: {what} for trigger {trigger_id} failed, retrying: {err}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(err) => {
                eprintln!("airflow-triggerer: lost {what} for trigger {trigger_id}: {err}")
            }
        }
    }
    false
}

/// `Trigger.submit_event` (`models/trigger.py:303-350`) for a normal event: resume every
/// deferred TI with the payload in `next_kwargs["event"]` and, for a trigger that watches
/// assets, register one asset event per watched asset. A task trigger keeps one transaction
/// per task instance; a watcher event is one transaction (the reference's single session), so a
/// failed asset registration rolls the resumes back and the whole event is retried. A stored `next_kwargs` that cannot be decoded or
/// re-encoded fails that task through `__fail__` instead of being left deferred.
async fn dispatch_event(
    pool: &PgPool,
    trigger_id: i32,
    payload: &Value,
    legacy: Option<&Value>,
    legacy_error: Option<&str>,
) -> bool {
    retry_operation("the event", trigger_id, || async {
        dispatch_event_once(pool, trigger_id, payload, legacy, legacy_error).await
    })
    .await
}

async fn dispatch_event_once(
    pool: &PgPool,
    trigger_id: i32,
    payload: &Value,
    legacy: Option<&Value>,
    legacy_error: Option<&str>,
) -> Result<(), sqlx::Error> {
    let ids: Vec<uuid::Uuid> = sqlx::query_scalar(
        "select id from task_instance
          where trigger_id = $1 and state = 'deferred' and working_set",
    )
    .bind(trigger_id)
    .fetch_all(pool)
    .await?;
    let mut tx = pool.begin().await?;
    let watched: Vec<i32> = sqlx::query_scalar(
        "select asset_id from asset_watcher where trigger_id = $1 order by asset_id",
    )
    .bind(trigger_id)
    .fetch_all(&mut *tx)
    .await?;
    if watched.is_empty() {
        tx.rollback().await?;
        let mut first_error = None;
        for id in ids {
            // A resumed row no longer matches the state guard, so the batch is safe to retry; a
            // failing row must not keep the others from being resumed.
            if let Err(err) = resume_one(pool, id, trigger_id, payload, legacy, legacy_error).await
            {
                eprintln!("airflow-triggerer: cannot resume {id}: {err}");
                first_error.get_or_insert(err);
            }
        }
        return match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        };
    }

    // One transaction for the whole watcher event, like `Trigger.submit_event`'s session: a
    // failed asset registration rolls the resumed tasks back too, and the event is retried.
    for id in ids {
        resume_in(&mut tx, id, trigger_id, payload, legacy, legacy_error).await?;
    }
    let extra = json!({ "from_trigger": true, "payload": payload });
    // `AssetManager.register_asset_change` without a task instance: teamless source, explicit
    // consumer teams unknown, global consumers allowed (`assets/manager.py:369-391`).
    let teams = airflow_config::multi_team().then_some(EventTeams {
        source_teams: HashSet::new(),
        allow_consumer_teams: None,
        allow_global_consumers: true,
        source_is_api: false,
    });
    for asset_id in watched {
        match register_asset_change(
            &mut tx,
            &AssetChange {
                asset_id,
                extra: Some(&extra),
                partition_key: None,
                partition_date: None,
                source: None,
                source_alias_names: &[],
                teams: teams.as_ref(),
            },
        )
        .await
        {
            Ok(Some(_)) => {}
            Ok(None) => eprintln!(
                "airflow-triggerer: asset {asset_id} of trigger {trigger_id} no longer exists; \
                 its event is not registered"
            ),
            Err(err) => return Err(err),
        }
    }
    tx.commit().await
}

async fn resume_one(
    pool: &PgPool,
    id: uuid::Uuid,
    trigger_id: i32,
    payload: &Value,
    legacy: Option<&Value>,
    legacy_error: Option<&str>,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    resume_in(&mut tx, id, trigger_id, payload, legacy, legacy_error).await?;
    tx.commit().await
}

async fn resume_in(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: uuid::Uuid,
    trigger_id: i32,
    payload: &Value,
    legacy: Option<&Value>,
    legacy_error: Option<&str>,
) -> Result<(), sqlx::Error> {
    let row = sqlx::query(
        "select next_kwargs from task_instance
          where id = $1 and state = 'deferred' and working_set for update",
    )
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(());
    };
    let next_kwargs: Option<Value> = row.try_get("next_kwargs")?;
    match merge_event(next_kwargs.as_ref(), payload, legacy, legacy_error) {
        Ok(merged) => {
            sqlx::query(
                r#"
                update task_instance
                   set state = 'scheduled',
                       next_kwargs = $2,
                       trigger_id = null,
                       scheduled_dttm = now(),
                       updated_at = now()
                 where id = $1
                "#,
            )
            .bind(id)
            .bind(merged)
            .execute(&mut **tx)
            .await?;
        }
        Err(unresumable) => fail_unresumable(tx, id, trigger_id, &unresumable).await?,
    }
    Ok(())
}

/// The serialized Dag document of this version, or `None` when the version is unknown. A row
/// Airflow stored compressed has JSON null in `data`.
async fn serialized_dag_data(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    dag_version_id: Option<&str>,
) -> Result<Option<Value>, sqlx::Error> {
    let Some(version) = dag_version_id else {
        return Ok(None);
    };
    let row = sqlx::query(
        "select data, data_compressed from serialized_dag where dag_version_id = $1::uuid limit 1",
    )
    .bind(version)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let data = match row.try_get::<Option<Value>, _>("data")? {
        Some(Value::Null) | None => match row.try_get::<Option<Vec<u8>>, _>("data_compressed")? {
            Some(blob) => match airflow_db::decode_compressed_payload(&blob) {
                Ok(data) => Some(data),
                Err(err) => {
                    eprintln!("airflow-triggerer: cannot decode Dag version {version}: {err}");
                    return Ok(None);
                }
            },
            None => None,
        },
        Some(data) => Some(data),
    };
    Ok(data)
}

/// `task.retries` of the effective task. Stored tasks are wrapped in `{"__var": ...}`, so the
/// fold must be [`DagTasks`] (wrapper removed, client defaults and mapped partial kwargs
/// applied), exactly what the scheduler reads. `0` when the field is absent, like the operator
/// default; `None` when the task itself is missing (the reference's `TaskNotFound`).
fn task_retries(data: &Value, task_id: &str) -> Option<i64> {
    let tasks = DagTasks::from_data(data);
    let task = tasks.effective(task_id)?;
    Some(task.get("retries").and_then(Value::as_i64).unwrap_or(0))
}

fn task_has_success_callback(data: &Value, task_id: &str) -> Option<bool> {
    let tasks = DagTasks::from_data(data);
    let task = tasks.effective(task_id)?;
    Some(
        task.get("has_on_success_callback")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    )
}

/// `TaskInstance.is_eligible_to_retry` (`models/taskinstance.py:2884-2897`): needs a loaded task,
/// retries left and tries left. A task that cannot be loaded fails terminally, as the reference.
async fn eligible_to_retry(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, ti: &EventTi) -> bool {
    // `get_dag_for_run`: the run's resolved version, never the TI's own.
    let version = ti.run_dag_version_id.as_deref();
    match serialized_dag_data(tx, version).await {
        Ok(Some(dag_data)) => match task_retries(&dag_data, &ti.task_id) {
            Some(retries) => retries > 0 && ti.try_number <= ti.max_tries,
            None => false,
        },
        Ok(None) => {
            eprintln!(
                "airflow-triggerer: could not load task {} of {}; failing terminally",
                ti.task_id, ti.dag_id
            );
            false
        }
        Err(err) => {
            eprintln!(
                "airflow-triggerer: could not load task {} of {}: {err}; failing terminally",
                ti.task_id, ti.dag_id
            );
            false
        }
    }
}

/// `_submit_callback_if_necessary`: one `TaskCallbackRequest` row for a finished or retried task,
/// inside a savepoint so a bad callback insert never blocks the state write.
async fn submit_callback(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ti: &EventTi,
    callback_type: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("savepoint callback").execute(&mut **tx).await?;
    let result = insert_callback(tx, ti, callback_type).await;
    if result.is_ok() {
        sqlx::query("release savepoint callback")
            .execute(&mut **tx)
            .await?;
    } else {
        sqlx::query("rollback to savepoint callback")
            .execute(&mut **tx)
            .await?;
    }
    result
}

/// fileloc pair, bundle name, Dag-version bundle version, run bundle version, version data.
type CallbackInfo = (
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    Option<Value>,
);

async fn insert_callback(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ti: &EventTi,
    callback_type: &str,
) -> Result<(), sqlx::Error> {
    let info: Option<CallbackInfo> = sqlx::query_as(
        r#"
            select d.relative_fileloc, d.fileloc, coalesce(dv.bundle_name, d.bundle_name),
                   dv.bundle_version, dr.bundle_version, dv.version_data
              from dag d
              join dag_run dr on dr.dag_id = d.dag_id
              left join dag_version dv on dv.id = $3::uuid
             where d.dag_id = $1 and dr.run_id = $2
             limit 1
            "#,
    )
    .bind(&ti.dag_id)
    .bind(&ti.run_id)
    .bind(&ti.dag_version_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((relative, fileloc, bundle_name, dag_version_bundle, run_bundle, version_data)) = info
    else {
        eprintln!(
            "airflow-triggerer: no Dag/dag run for callback of {}; skipping it",
            ti.id
        );
        return Ok(());
    };
    let Some(filepath) = relative.or(fileloc) else {
        eprintln!(
            "airflow-triggerer: relative_fileloc is null for {}; skipping its callback",
            ti.id
        );
        return Ok(());
    };
    // `_resolve_version_data`: only a run pinned to the Dag version's bundle gets the manifest.
    let version_data = match (&run_bundle, &dag_version_bundle) {
        (Some(run), Some(version)) if run == version => version_data,
        _ => None,
    };
    let request = json!({
        "filepath": filepath,
        "bundle_name": bundle_name,
        "bundle_version": run_bundle,
        "version_data": version_data,
        "ti": ti.dto(),
        "task_callback_type": callback_type,
        "context_from_server": Value::Null,
        "type": "TaskCallbackRequest",
    });
    let data = json!({
        "__var": {"req_class": "TaskCallbackRequest", "req_data": request.to_string()},
        "__type": "dict",
    });
    sqlx::query(
        r#"
        insert into callback (id, type, fetch_method, data, bundle_name, priority_weight, created_at)
        values ($1::uuid, 'dag_processor', 'dag_attribute', $2, $3, 1, now())
        "#,
    )
    .bind(uuid::Uuid::new_v4())
    .bind(data)
    .bind(bundle_name)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn push_xcoms(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: uuid::Uuid,
    xcoms: &Value,
) -> Result<(), sqlx::Error> {
    let Some(xcoms) = xcoms.as_object() else {
        return Ok(());
    };
    for (key, value) in xcoms {
        sqlx::query(
            r#"
            insert into xcom_v2 (id, task_instance_id, key, value, "timestamp", dag_result, mapped_length)
            values ($1, $2, $3, $4, now(), false, null)
            on conflict (task_instance_id, key) do update
               set value = excluded.value, "timestamp" = excluded."timestamp"
            "#,
        )
        .bind(uuid::Uuid::now_v7())
        .bind(id)
        .bind(key)
        .bind(value)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// `handle_event_submit` for a `BaseTaskEndEvent` (`models/trigger.py:711-822`): retry routing,
/// callback request, XCom push and `set_state` (start/end/duration), on the locked row id of the
/// current attempt.
async fn finish_task(
    pool: &PgPool,
    trigger_id: i32,
    task_state: &str,
    xcoms: &Value,
    xcoms_error: Option<&str>,
) -> bool {
    retry_operation("the task end", trigger_id, || async {
        finish_task_once(pool, trigger_id, task_state, xcoms, xcoms_error).await
    })
    .await
}

async fn finish_task_once(
    pool: &PgPool,
    trigger_id: i32,
    task_state: &str,
    xcoms: &Value,
    xcoms_error: Option<&str>,
) -> Result<(), sqlx::Error> {
    let state = event::task_end_state(task_state);
    let ids: Vec<uuid::Uuid> = sqlx::query_scalar(
        "select id from task_instance
          where trigger_id = $1 and state = 'deferred' and working_set",
    )
    .bind(trigger_id)
    .fetch_all(pool)
    .await?;
    let mut first_error = None;
    for id in ids {
        // The end is one transaction per row: a failed attempt is rolled back, the other rows
        // still end, and the retry finds only the row that failed.
        if let Err(err) = end_task(pool, id, state, xcoms, xcoms_error).await {
            eprintln!("airflow-triggerer: cannot end {id}: {err}");
            first_error.get_or_insert(err);
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

async fn end_task(
    pool: &PgPool,
    id: uuid::Uuid,
    state: &str,
    xcoms: &Value,
    xcoms_error: Option<&str>,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "select {} from task_instance ti
           left join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
          where ti.id = $1 and ti.state = 'deferred' and ti.working_set
          for update of ti",
        ti_columns()
    )))
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.rollback().await?;
        return Ok(());
    };
    let ti = event_ti(&row)?;
    let should_retry = state == "failed" && eligible_to_retry(&mut tx, &ti).await;
    let callback_type = if should_retry { "up_for_retry" } else { state };
    // A success callback is only requested when the task has one; a Dag that cannot be loaded
    // keeps the request (`models/trigger.py:756-775`).
    let needs_callback = if callback_type == "success" {
        match serialized_dag_data(&mut tx, ti.run_dag_version_id.as_deref()).await {
            Ok(Some(dag_data)) => task_has_success_callback(&dag_data, &ti.task_id).unwrap_or(true),
            _ => true,
        }
    } else {
        true
    };
    if needs_callback
        && matches!(callback_type, "success" | "failed" | "up_for_retry")
        && let Err(err) = submit_callback(&mut tx, &ti, callback_type).await
    {
        eprintln!(
            "airflow-triggerer: cannot submit callback for {}: {err}",
            ti.id
        );
    }
    if should_retry {
        sqlx::query(
            r#"
            update task_instance
               set end_date = now(),
                   duration = case when start_date is not null
                                   then extract(epoch from (now() - start_date)) end,
                   next_method = null,
                   next_kwargs = null,
                   updated_at = now()
             where id = $1
            "#,
        )
        .bind(ti.id)
        .execute(&mut *tx)
        .await?;
        let successor = airflow_execution::successor(&mut tx, ti.id).await?;
        sqlx::query("update task_instance set state = 'up_for_retry', updated_at = now() where id = $1::uuid")
            .bind(&successor)
            .execute(&mut *tx)
            .await?;
    } else {
        sqlx::query(
            r#"
            update task_instance
               set state = $2,
                   start_date = coalesce(start_date, now()),
                   end_date = case when $2 = any(array['success','failed','skipped','removed','upstream_failed','up_for_retry'])
                                   then coalesce(end_date, now()) else end_date end,
                   duration = case when $2 = any(array['success','failed','skipped','removed','upstream_failed','up_for_retry'])
                                   then extract(epoch from (coalesce(end_date, now()) - coalesce(start_date, now())))
                                   else duration end,
                   retry_reason = case when state = 'up_for_retry' and $2 <> 'up_for_retry' then null else retry_reason end,
                   retry_delay_override = case when state = 'up_for_retry' and $2 <> 'up_for_retry' then null else retry_delay_override end,
                   retry_at = case when state = 'up_for_retry' and $2 <> 'up_for_retry' then null else retry_at end,
                   trigger_id = null,
                   updated_at = now()
             where id = $1
            "#,
        )
        .bind(ti.id)
        .bind(state)
        .execute(&mut *tx)
        .await?;
    }
    if !should_retry {
        if let Some(err) = xcoms_error {
            eprintln!("airflow-triggerer: cannot push xcoms of {}: {err}", ti.id);
        } else {
            push_xcoms(&mut tx, ti.id, xcoms).await?;
        }
    }
    tx.commit().await
}

/// `Trigger.submit_failure` (`models/trigger.py:353-390`): the worker fails the task through the
/// `__fail__` sentinel, so callbacks still run.
async fn submit_failure(pool: &PgPool, job_id: i32, trigger_id: i32, traceback: Option<&str>) {
    let callback = sqlx::query(
        "update callback set state = 'failed', output = $2, trigger_id = null \
          where id = (select c.id from callback c join trigger t on t.id = c.trigger_id \
                       where c.trigger_id = $1 and t.triggerer_id = $3)",
    )
    .bind(trigger_id)
    .bind(traceback)
    .bind(job_id)
    .execute(pool)
    .await;
    match callback {
        Ok(result) if result.rows_affected() > 0 => return,
        Ok(_) => {}
        Err(err) => eprintln!("airflow-triggerer: cannot fail callback of {trigger_id}: {err}"),
    }
    if let Err(err) = sqlx::query(
        r#"
        update task_instance
           set state = 'scheduled',
               next_method = '__fail__',
               next_kwargs = jsonb_build_object('error', 'Trigger failure', 'traceback',
                                              case when $2::text is null then null else jsonb_build_array($2::text) end),
               trigger_id = null,
               scheduled_dttm = now(),
               updated_at = now()
         where trigger_id = $1 and state = 'deferred' and working_set
           and exists (select 1 from trigger t where t.id = $1 and t.triggerer_id = $3)
        "#,
    )
    .bind(trigger_id)
    .bind(traceback)
    .bind(job_id)
    .execute(pool)
    .await
    {
        eprintln!("airflow-triggerer: cannot fail trigger {trigger_id}: {err}");
    }
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("a SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_stderr_tail_keeps_the_end() {
        let mut tail = String::new();
        super::keep_tail(&mut tail, &"é".repeat(super::STDERR_TAIL));
        super::keep_tail(&mut tail, "last line\n");
        assert!(tail.len() <= super::STDERR_TAIL);
        assert!(tail.ends_with("last line\n"));
    }

    use super::*;

    #[tokio::test]
    async fn a_byte_that_is_not_utf8_does_not_end_the_runner_stderr() {
        let mut child = tokio::process::Command::new("sh")
            .args([
                "-c",
                r"printf 'caf\351\n' >&2; sleep 1; echo after >&2 || exit 4; exit 3",
            ])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("sh");
        let stdout = child.stdout.take().expect("stdout");
        let stderr = child.stderr.take().expect("stderr");
        let (_kill, kill_rx) = oneshot::channel();
        let (sender, mut events) = mpsc::channel(RUNNER_QUEUE);
        spawn_reader(child, stdout, stderr, kill_rx, sender);
        let Some(RunnerEvent::Exit { status, stderr }) = events.recv().await else {
            panic!("the runner prints nothing on stdout");
        };
        assert_eq!(
            status,
            Some(3),
            "the second write must not hit a closed pipe"
        );
        assert_eq!(stderr, "caf\u{fffd}\nafter\n");
    }

    const KEY: &str = "LZaaFd1p1G6jnPLo8wcHUL83XNEd278L8gg_F-wo0p4=";
    const OTHER: &str = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";

    #[test]
    fn plaintext_trigger_kwargs_are_encrypted_on_pickup() {
        let plaintext = r#"{"__type": "dict", "__var": {"key": "value"}}"#;
        let encrypted = encrypt_plaintext(plaintext, Some(KEY))
            .expect("encrypt")
            .expect("plaintext row");
        assert!(!encrypted.starts_with('{'));
        let decrypted = airflow_fernet::decrypt(&encrypted, KEY).expect("decrypt");
        assert_eq!(decrypted, plaintext.as_bytes());
    }

    #[test]
    fn plaintext_serde_and_legacy_kwargs_are_decoded_without_changing_envelopes() {
        let serde_payload = r#"{"moment":{"__classname__":"pendulum.datetime.DateTime","__version__":2,"__data__":{"timestamp":1767350400.0,"tz":{"__classname__":"builtins.tuple","__version__":1,"__data__":["UTC","pendulum.tz.timezone.Timezone",1,true]}}},"end_from_trigger":true}"#;
        let parsed = decrypt_kwargs(serde_payload, Some(KEY)).expect("plaintext serde");
        assert_eq!(
            parsed,
            serde_json::from_str::<Value>(serde_payload).unwrap()
        );
        assert_eq!(
            parsed["moment"]["__classname__"],
            "pendulum.datetime.DateTime"
        );

        let legacy =
            r#"{"__type": "dict", "__var": {"delta": {"__type": "timedelta", "__var": 5.0}}}"#;
        let parsed = decrypt_kwargs(legacy, None).expect("legacy plaintext");
        assert_eq!(parsed, serde_json::from_str::<Value>(legacy).unwrap());
    }

    #[test]
    fn encrypted_kwargs_decrypt_with_rotated_multi_key_lists() {
        let plaintext = r#"{"callback_path":"scripts.deadline_callback_probe.notify","callback_kwargs":{"context":{"deadline":{"deadline_time":{"__classname__":"datetime.datetime","__version__":2,"__data__":{"timestamp":1795618308.899742,"tz":{"__classname__":"builtins.tuple","__version__":1,"__data__":["UTC","pendulum.tz.timezone.Timezone",1,true]}}}}}}}"#;
        let token = airflow_fernet::encrypt_new(plaintext.as_bytes(), KEY).expect("encrypt");
        let expected: Value = serde_json::from_str(plaintext).unwrap();
        assert_eq!(
            decrypt_kwargs(&token, Some(KEY)).expect("current key"),
            expected
        );
        assert_eq!(
            decrypt_kwargs(&token, Some(&format!("{OTHER},{KEY}"))).expect("old key second"),
            expected
        );
        assert_eq!(
            decrypt_kwargs(&token, Some(&format!("{KEY},{OTHER}"))).expect("old key first"),
            expected
        );
    }

    #[test]
    fn decrypt_errors_do_not_echo_kwargs_or_keys() {
        let error = decrypt_kwargs("{not json secret-payload", Some(KEY)).unwrap_err();
        assert!(error.contains("JSON"), "{error}");
        assert!(!error.contains("secret-payload"), "{error}");

        let error = decrypt_kwargs("gAAAAABnot-a-token", Some(KEY)).unwrap_err();
        assert!(error.contains("Fernet"), "{error}");

        let token = airflow_fernet::encrypt_new(b"{}", KEY).expect("encrypt");
        let error = decrypt_kwargs(&token, None).unwrap_err();
        assert!(error.contains("not configured"), "{error}");

        let bad_key = "not-a-fernet-key";
        let error = decrypt_kwargs(&token, Some(bad_key)).unwrap_err();
        assert!(!error.contains(bad_key), "{error}");
        assert!(!error.contains(KEY), "{error}");
    }

    #[test]
    fn serde_plaintext_rows_are_encrypted_on_pickup() {
        let plaintext =
            r#"{"moment":{"__classname__":"datetime.timedelta","__version__":2,"__data__":30.0}}"#;
        let encrypted = encrypt_plaintext(plaintext, Some(KEY))
            .expect("encrypt")
            .expect("plaintext serde row");
        assert!(!encrypted.starts_with('{'));
        let decrypted = airflow_fernet::decrypt(&encrypted, KEY).expect("decrypt");
        assert_eq!(decrypted, plaintext.as_bytes());
    }

    #[test]
    fn encrypted_keyless_and_invalid_rows_are_left_unchanged() {
        let plaintext = r#"{"key": "value"}"#;
        assert_eq!(encrypt_plaintext(plaintext, None).unwrap(), None);
        assert_eq!(
            encrypt_plaintext("gAAAAABencrypted-token", Some(KEY)).unwrap(),
            None
        );
        assert_eq!(encrypt_plaintext("{not json", Some(KEY)).unwrap(), None);
        assert!(encrypt_plaintext(plaintext, Some("not-a-fernet-key")).is_err());
    }

    /// A throwaway database for the ignored schema tests: the DSN's own database is never
    /// touched, so a wrong variable cannot delete somebody's Airflow data.
    struct ScratchDatabase {
        admin: sqlx::PgPool,
        name: String,
        pool: sqlx::PgPool,
    }

    impl ScratchDatabase {
        /// A new empty database: the DSN's own database is never touched.
        async fn empty(dsn: &str) -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};

            // The clock is coarse: parallel tests can read the same timestamp.
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let admin = sqlx::PgPool::connect(dsn).await.expect("connect");
            let unique = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = format!("tr2_{}_{unique}_{sequence}", std::process::id());
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("create database {name}")))
                .execute(&admin)
                .await
                .expect("create scratch database");
            let options: sqlx::postgres::PgConnectOptions = dsn.parse().expect("dsn");
            let pool = sqlx::PgPool::connect_with(options.database(&name))
                .await
                .expect("connect scratch database");
            Self { admin, name, pool }
        }

        async fn new(dsn: &str) -> Self {
            let scratch = Self::empty(dsn).await;
            let schema = format!(
                "{}\nset search_path to public;\n",
                include_str!("../../airflow-db/assets/schema.sql")
            );
            sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
                .execute(&scratch.pool)
                .await
                .expect("schema");
            scratch
        }

        async fn drop(self) {
            self.pool.close().await;
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "drop database if exists {} with (force)",
                self.name
            )))
            .execute(&self.admin)
            .await
            .expect("drop scratch database");
        }
    }

    const TRIGGER_SEMANTICS: &str = include_str!("../tests/fixtures/trigger_semantics.json");
    const TRIGGER_START: &str = include_str!("../tests/fixtures/trigger_start.json");
    const MAPPED_FIXTURE: &str = include_str!("../tests/fixtures/mapped_fixture.json");

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_TRIGGERER_DSN"]
    async fn assigned_sql_reads_the_live_attempt_and_the_run_version_rule() {
        use flate2::Compression;
        use flate2::write::ZlibEncoder;
        use std::io::Write;

        let dsn = std::env::var("AIRFLOW_TRIGGERER_DSN").expect("AIRFLOW_TRIGGERER_DSN");
        let scratch = ScratchDatabase::new(&dsn).await;
        let pool = &scratch.pool;

        let old_version = "00000000-0000-0000-0000-000000000001";
        let new_version = "00000000-0000-0000-0000-000000000002";
        let live_ti = "00000000-0000-0000-0000-000000000011";
        let archived_ti = "00000000-0000-0000-0000-000000000012";
        let pinned_ti = "00000000-0000-0000-0000-000000000013";
        let mapped_ti = "00000000-0000-0000-0000-000000000014";
        let group_ti = "00000000-0000-0000-0000-000000000015";
        let mapped_region = "00000000-0000-0000-0000-0000000000a1";
        let group_region = "00000000-0000-0000-0000-0000000000a2";
        // The latest Dag version is stored compressed: data is JSON null and the document is in
        // data_compressed, which is what a real Airflow-written row looks like.
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(TRIGGER_SEMANTICS.as_bytes()).unwrap();
        let compressed = encoder.finish().unwrap();
        let hex: String = compressed
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();

        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into dag_bundle (name, active) values ('b', true);
            insert into dag (dag_id, is_paused, is_stale, timetable_type, partition_mapper_info,
                             max_active_tasks, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, bundle_name)
                 values ('trigger_semantics', false, false, 't', '{{}}'::json, 16, 0, false, 'b');
            insert into dag_version (id, version_number, dag_id, created_at, last_updated)
                 values ('{old_version}'::uuid, 1, 'trigger_semantics', now(), now()),
                        ('{new_version}'::uuid, 2, 'trigger_semantics', now(), now());
            insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash,
                                        dag_version_id)
                 values (gen_random_uuid(), 'trigger_semantics', '{mapped}'::jsonb, now(), now(),
                         'hash1', '{old_version}'::uuid);
            insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                        dag_hash, dag_version_id)
                 values (gen_random_uuid(), 'trigger_semantics', 'null'::jsonb,
                         decode('{hex}', 'hex'), now(), now(), 'hash2', '{new_version}'::uuid);
            -- r1 is not pinned to a bundle version: the latest Dag version wins even though the
            -- run was created on the old one. r2 is pinned: its created version wins.
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, bundle_version,
                                 created_dag_version_id, logical_date)
                 values (1, 'trigger_semantics', 'r1', 'manual', now(), 'running', null,
                         '{old_version}'::uuid, now()),
                        (2, 'trigger_semantics', 'r2', 'manual', now(), 'running', 'v1',
                         '{old_version}'::uuid, now() - interval '1 minute');
            insert into trigger (id, classpath, kwargs, created_date, triggerer_id)
                 values (7, 't.T', '{{}}', now(), 1), (8, 't.T', '{{}}', now(), 1),
                        (9, 't.T', '{{}}', now(), 1), (10, 't.T', '{{}}', now(), 1);
            -- A mapped task's own top-level region keeps its index; a task inside another
            -- mapped group does not.
            insert into dynamic_region (id, dag_id, run_id, node_id, family_root_id, path,
                                        created_at)
                 values ('{mapped_region}'::uuid, 'trigger_semantics', 'r1', 'template',
                         '{mapped_region}'::uuid, '\x00'::bytea, now()),
                        ('{group_region}'::uuid, 'trigger_semantics', 'r1', 'group',
                         '{group_region}'::uuid, '\x00'::bytea, now());
            -- The archived attempt kept a deferred state and the trigger id: only the live
            -- attempt owns the trigger, like the ORM relationship.
            insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots,
                                       queue, dag_version_id, state, trigger_id, working_set,
                                       region_id, region_index)
                 values ('{archived_ti}'::uuid, 'template', 'trigger_semantics', 'r1', 1,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', 7, null,
                         '00000000-0000-0000-0000-000000000000'::uuid, -1),
                        ('{live_ti}'::uuid, 'template', 'trigger_semantics', 'r1', 2,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', 7, true,
                         '00000000-0000-0000-0000-000000000000'::uuid, -1),
                        ('{pinned_ti}'::uuid, 'template', 'trigger_semantics', 'r2', 1,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', 8, true,
                         '00000000-0000-0000-0000-000000000000'::uuid, -1),
                        ('{mapped_ti}'::uuid, 'template', 'trigger_semantics', 'r1', 1,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', 9, true,
                         '{mapped_region}'::uuid, 3),
                        ('{group_ti}'::uuid, 'group.inner', 'trigger_semantics', 'r1', 1,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', 10, true,
                         '{group_region}'::uuid, 5);
            "#,
            mapped = MAPPED_FIXTURE,
        )))
        .execute(pool)
        .await
        .expect("fixtures");

        let config = TriggererConfig {
            capacity: 1,
            heartbeat_secs: 1.0,
            health_check_threshold_secs: 1.0,
            runner_health_check_threshold_secs: 1.0,
            on_kill_timeout_secs: 1.0,
            blocked_warning_threshold_secs: 0.2,
            max_trigger_to_select_per_loop: 1,
            queues: None,
            team_name: None,
            multi_team: false,
            queues_enabled: false,
            python: String::new(),
            skip_serve_logs: false,
        };
        let rows = assigned_rows(pool, 1, &config, &[])
            .await
            .expect("assigned");
        // One row per trigger: the lateral takes the first live attempt, never the archived one.
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0].get::<String, _>("ti_id"), live_ti);
        assert_eq!(rows[0].get::<i32, _>("region_index"), -1);
        assert_eq!(
            rows[0]
                .get::<Option<String>, _>("run_dag_version_id")
                .as_deref(),
            Some(new_version),
            "an unpinned run resolves to the latest Dag version"
        );
        assert_eq!(rows[1].get::<String, _>("ti_id"), pinned_ti);
        assert_eq!(
            rows[1]
                .get::<Option<String>, _>("run_dag_version_id")
                .as_deref(),
            Some(old_version),
            "a run pinned to a bundle version keeps its created version"
        );
        // `public_map_index_expression`: the task's own top-level expansion keeps its index,
        // a task inside another mapped group collapses to -1, like every non-regional row.
        assert_eq!(rows[0].get::<Option<i32>, _>("public_map_index"), Some(-1));
        assert_eq!(rows[2].get::<Option<i32>, _>("public_map_index"), Some(3));
        assert_eq!(rows[3].get::<Option<i32>, _>("public_map_index"), Some(-1));

        // A running trigger is not loaded again, only its id and deadline.
        let fresh = assigned_rows(pool, 1, &config, &[7, 8])
            .await
            .expect("assigned");
        let ids: Vec<i32> = fresh.iter().map(|row| row.get("id")).collect();
        assert_eq!(ids, [9, 10]);
        let mut running = running_rows(pool, 1, &config, &[7, 8, 99])
            .await
            .expect("running");
        running.sort_by_key(|(id, _)| *id);
        assert_eq!(running, [(7, None), (8, None)]);
        let other_job = running_rows(pool, 2, &config, &[7]).await.expect("running");
        assert!(other_job.is_empty(), "a reassigned trigger is not reported");

        let data = serialized_dag(pool, new_version)
            .await
            .expect("read")
            .expect("data");
        assert_eq!(data["dag"]["dag_id"], json!("trigger_semantics"));
        assert!(!start_from_trigger_tasks(&data).contains("multi"));

        scratch.drop().await;
    }

    #[test]
    fn start_from_trigger_is_read_from_a_real_serialized_dag() {
        let data: Value = serde_json::from_str(TRIGGER_START).expect("fixture");
        // Stored tasks are wrapped: no task_id at the top level.
        assert!(data["dag"]["tasks"][0].get("task_id").is_none());
        assert!(start_from_trigger_tasks(&data).contains("template"));
        let plain: Value = serde_json::from_str(TRIGGER_SEMANTICS).expect("fixture");
        assert!(!start_from_trigger_tasks(&plain).contains("multi"));
        assert!(!start_from_trigger_tasks(&data).contains("missing"));
        assert!(!start_from_trigger_tasks(&json!({})).contains("template"));
    }

    #[test]
    fn start_from_trigger_follows_a_mapped_task_partial_kwargs() {
        let data: Value = serde_json::from_str(MAPPED_FIXTURE).expect("fixture");
        let tasks = DagTasks::from_data(&data);
        // A mapped task keeps its own values in partial_kwargs; effective() folds them in over
        // the outer payload (here queue: partial-q wins over the task's default).
        let task = tasks.effective("mapped").expect("mapped task");
        assert_eq!(task.get("queue").and_then(Value::as_str), Some("partial-q"));
        assert!(!start_from_trigger_tasks(&data).contains("mapped"));
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_TRIGGERER_DSN"]
    async fn assignment_orders_sources_filters_queues_and_skips_locked_rows() {
        let dsn = std::env::var("AIRFLOW_TRIGGERER_DSN").expect("AIRFLOW_TRIGGERER_DSN");
        let scratch = ScratchDatabase::empty(&dsn).await;
        let pool = &scratch.pool;
        sqlx::raw_sql(
            r#"
            create table job (
                id serial primary key, job_type text, end_date timestamptz,
                latest_heartbeat timestamptz);
            create table trigger (
                id serial primary key, classpath text not null default '',
                kwargs text not null default '', queue text, triggerer_id integer,
                team_name text, created_date timestamptz not null default now());
            create table callback (
                id serial primary key, trigger_id integer, priority_weight integer not null default 1);
            create table task_instance (
                id serial primary key, trigger_id integer, priority_weight integer not null default 0);
            create table asset_watcher (id serial primary key, trigger_id integer);
            insert into job (job_type, end_date, latest_heartbeat)
                values ('TriggererJob', null, now());
            insert into trigger (id, team_name) values (1, null), (2, null), (3, null), (4, 't'), (5, null);
            update trigger set queue = 'high' where id = 4;
            insert into callback (trigger_id, priority_weight) values (1, 10);
            insert into task_instance (trigger_id, priority_weight) values (2, 5), (4, 1);
            insert into asset_watcher (trigger_id) values (3);
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");

        // One pass of each source in reference order, with the default filters.
        let mut owners = Vec::new();
        for source in [Assignment::Callback, Assignment::Task, Assignment::Asset] {
            let assigned = sqlx::query(sqlx::AssertSqlSafe(source.sql()))
                .bind(1)
                .bind(30.0)
                .bind(50)
                .bind(None::<Vec<String>>)
                .bind(false)
                .bind(None::<String>)
                .execute(pool)
                .await
                .expect("assignment")
                .rows_affected();
            owners.push(assigned);
        }
        assert_eq!(owners, [1, 1, 1]);
        let assigned: Vec<Option<i32>> =
            sqlx::query_scalar("select triggerer_id from trigger order by id")
                .fetch_all(pool)
                .await
                .expect("owners");
        // The queued and team-scoped rows stay unassigned without their flags.
        assert_eq!(assigned, [Some(1), Some(1), Some(1), None, None]);

        // --queues names the queued trigger, and multi-team with a team takes the team row.
        sqlx::query(sqlx::AssertSqlSafe(Assignment::Task.sql()))
            .bind(1)
            .bind(30.0)
            .bind(50)
            .bind(Some(vec!["high".to_string()]))
            .bind(true)
            .bind(Some("t"))
            .execute(pool)
            .await
            .expect("filtered assignment");
        let queued: Option<i32> =
            sqlx::query_scalar("select triggerer_id from trigger where id = 4")
                .fetch_one(pool)
                .await
                .expect("queued");
        assert_eq!(queued, Some(1));

        // A row locked by another transaction is skipped, never double-assigned.
        let mut tx = pool.begin().await.expect("tx");
        sqlx::query("select id from trigger where id = 3 for update")
            .execute(&mut *tx)
            .await
            .expect("lock");
        sqlx::query("update trigger set triggerer_id = null where id = 3")
            .execute(&mut *tx)
            .await
            .expect("reset");
        let assigned = sqlx::query(sqlx::AssertSqlSafe(Assignment::Asset.sql()))
            .bind(1)
            .bind(30.0)
            .bind(50)
            .bind(None::<Vec<String>>)
            .bind(false)
            .bind(None::<String>)
            .execute(pool)
            .await
            .expect("locked assignment")
            .rows_affected();
        assert_eq!(assigned, 0);
        tx.rollback().await.expect("rollback");
        scratch.drop().await;
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_TRIGGERER_DSN"]
    async fn the_trigger_log_path_uses_the_pinned_template_and_the_job_suffix() {
        let dsn = std::env::var("AIRFLOW_TRIGGERER_DSN").expect("AIRFLOW_TRIGGERER_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&dsn).await;
        let pool = scratch.pool();
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name, active) values ('b', true);
            insert into dag (dag_id, is_paused, is_stale, timetable_type, partition_mapper_info,
                             max_active_tasks, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, bundle_name)
                 values ('d', false, false, 't', '{}'::json, 16, 0, false, 'b');
            insert into log_template (id, filename, elasticsearch_id, created_at)
                 values (7, 'dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/attempt={{ try_number }}.log', '', now());
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date,
                                 log_template_id, data_interval_start, data_interval_end)
                 values (1, 'd', 'r', 'manual', now(), 'running', '2026-01-02T03:04:05+00:00'::timestamptz, 7,
                         '2026-01-01T00:00:00+00:00'::timestamptz, '2026-01-02T00:00:00+00:00'::timestamptz);
            insert into trigger (id, classpath, kwargs, triggerer_id, created_date)
                 values (5, 't.T', '{}', 9, now());
            insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots,
                                       queue, state, trigger_id, working_set, region_id, region_index)
                 values ('00000000-0000-0000-0000-000000000021'::uuid, 't', 'd', 'r', 2, 'default',
                         1, 'default', 'deferred', 5, true,
                         '00000000-0000-0000-0000-000000000000'::uuid, -1);
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");
        let mut config = TriggererConfig::from_config();
        config.multi_team = false;
        config.queues = None;
        config.team_name = None;
        let rows = assigned_rows(pool, 9, &config, &[])
            .await
            .expect("assigned rows");
        assert_eq!(rows.len(), 1);
        let path = Triggerer::trigger_log_path(pool, 42, &rows[0], &mut HashMap::new())
            .await
            .expect("log path");
        assert_eq!(
            path,
            "dag_id=d/run_id=r/task_id=t/attempt=2.log.trigger.42.log"
        );
    }

    const TASK_END_SETTINGS: &str = include_str!("../tests/fixtures/task_end_settings.json");

    #[test]
    fn task_settings_are_read_from_real_serialized_tasks() {
        let settings: Value = serde_json::from_str(TASK_END_SETTINGS).expect("fixture");
        // Every stored task is wrapped: no task_id at the top level.
        assert!(settings["dag"]["tasks"][0].get("task_id").is_none());
        assert_eq!(task_retries(&settings, "with_retries"), Some(2));
        assert_eq!(task_retries(&settings, "with_callback"), Some(1));
        // A task without the key runs with the operator default, never a guess.
        assert_eq!(task_retries(&settings, "plain"), Some(0));
        assert_eq!(task_retries(&settings, "missing"), None);
        assert_eq!(
            task_has_success_callback(&settings, "with_callback"),
            Some(true)
        );
        assert_eq!(task_has_success_callback(&settings, "plain"), Some(false));
        assert_eq!(task_has_success_callback(&settings, "missing"), None);

        let semantics: Value = serde_json::from_str(TRIGGER_SEMANTICS).expect("fixture");
        assert_eq!(task_retries(&semantics, "multi"), Some(0));
        assert_eq!(task_retries(&json!({}), "multi"), None);
    }

    #[test]
    fn mapped_task_settings_fold_their_partial_kwargs() {
        let mapped: Value = serde_json::from_str(MAPPED_FIXTURE).expect("fixture");
        let tasks = DagTasks::from_data(&mapped);
        let task = tasks.effective("mapped").expect("mapped task");
        // The expanded value lives in partial_kwargs and wins over the outer payload.
        assert_eq!(task.get("queue").and_then(Value::as_str), Some("partial-q"));
        assert_eq!(task_retries(&mapped, "mapped"), Some(0));
    }

    #[test]
    fn next_kwargs_keep_their_encoding_and_only_the_event_is_added() {
        let payload = json!({"__classname__": "X", "__version__": 2, "__data__": 1});
        let legacy_event = json!({"__type": "dict", "__var": {}});
        assert_eq!(
            merge_event(Some(&json!({"a": 1})), &payload, None, None).unwrap(),
            json!({"a": 1, "event": payload})
        );
        assert_eq!(
            merge_event(None, &payload, None, None).unwrap(),
            json!({"event": payload})
        );
        // JSON null is Some(Value::Null) in Rust but means {} in the reference.
        assert_eq!(
            merge_event(Some(&Value::Null), &payload, None, None).unwrap(),
            json!({"event": payload})
        );
        assert_eq!(
            merge_event(
                Some(&json!({"__type": "dict", "__var": {"a": 1}})),
                &payload,
                Some(&legacy_event),
                None
            )
            .unwrap(),
            json!({"__type": "dict", "__var": {"a": 1, "event": legacy_event}})
        );
        // A legacy row whose event cannot be encoded in the legacy form is not resumed.
        assert!(
            merge_event(
                Some(&json!({"__type": "dict", "__var": {}})),
                &payload,
                None,
                Some("boom")
            )
            .is_err()
        );
        // Non-object, legacy non-dict and already-encoded non-dict payloads all fail.
        for stored in [
            json!("text"),
            json!([1]),
            json!({"__type": "set", "__var": [1]}),
            json!({"__classname__": "X", "__version__": 2}),
        ] {
            assert!(
                merge_event(Some(&stored), &payload, None, None).is_err(),
                "{stored}"
            );
        }
    }

    #[test]
    fn cancel_reasons_are_named_for_the_runner_protocol() {
        assert_eq!(CancelReason::User.as_str(), "user");
        assert_eq!(CancelReason::Release.as_str(), "release");
        assert_eq!(CancelReason::Timeout.as_str(), "timeout");
    }

    #[test]
    fn a_trigger_finished_after_the_assignment_read_is_not_created_again() {
        let mut finished = FinishedSince::default();
        let read_at = finished.generation();
        finished.finish(7);
        // The assignment list read at `read_at` may still contain 7: never create it again.
        assert!(finished.finished_after(7, read_at));
        // A later read is fresh: the row is normally gone by then.
        assert!(!finished.finished_after(7, finished.generation()));
        assert!(!finished.finished_after(8, read_at));
        // Entries survive while the row is assigned and are dropped with it.
        finished.retain(&HashSet::from([7]));
        assert!(finished.finished_after(7, read_at));
        finished.retain(&HashSet::new());
        assert!(!finished.finished_after(7, read_at));
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_TRIGGERER_DSN"]
    async fn task_end_events_follow_the_run_version_and_recover_from_failures() {
        use flate2::Compression;
        use flate2::write::ZlibEncoder;
        use std::io::Write;

        let dsn = std::env::var("AIRFLOW_TRIGGERER_DSN").expect("AIRFLOW_TRIGGERER_DSN");
        let scratch = ScratchDatabase::new(&dsn).await;
        let pool = &scratch.pool;

        let old_version = "00000000-0000-0000-0000-000000000001";
        let new_version = "00000000-0000-0000-0000-000000000002";
        // The latest Dag version is stored compressed, like a real Airflow row.
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(TRIGGER_SEMANTICS.as_bytes()).unwrap();
        let compressed = encoder.finish().unwrap();
        let hex: String = compressed
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();

        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into dag_bundle (name, active) values ('b', true);
            insert into dag (dag_id, is_paused, is_stale, timetable_type, partition_mapper_info,
                             max_active_tasks, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, bundle_name, relative_fileloc)
                 values ('task_end_settings', false, false, 't', '{{}}'::json, 16, 0, false,
                         'b', 'd.py');
            insert into dag_version (id, version_number, dag_id, created_at, last_updated)
                 values ('{old_version}'::uuid, 1, 'task_end_settings', now(), now()),
                        ('{new_version}'::uuid, 2, 'task_end_settings', now(), now());
            insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash,
                                        dag_version_id)
                 values (gen_random_uuid(), 'task_end_settings', '{settings}'::jsonb, now(), now(),
                         'hash1', '{old_version}'::uuid);
            insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated,
                                        dag_hash, dag_version_id)
                 values (gen_random_uuid(), 'task_end_settings', 'null'::jsonb,
                         decode('{hex}', 'hex'), now(), now(), 'hash2', '{new_version}'::uuid);
            -- r1 is not pinned to a bundle version: the latest Dag version wins. r2 is pinned:
            -- its created version wins even though a newer one exists.
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, bundle_version,
                                 created_dag_version_id, logical_date)
                 values (1, 'task_end_settings', 'r1', 'manual', now(), 'running', null,
                         '{old_version}'::uuid, now()),
                        (2, 'task_end_settings', 'r2', 'manual', now(), 'running', 'v1',
                         '{old_version}'::uuid, now() - interval '1 minute'),
                        (3, 'task_end_settings', 'r3', 'manual', now(), 'running', 'v1',
                         '{old_version}'::uuid, now() - interval '2 minutes');
            "#,
            settings = TASK_END_SETTINGS,
        )))
        .execute(pool)
        .await
        .expect("fixtures");

        // The run version rule of `_version_from_dag_run` through the real column expression.
        let ti_id = "00000000-0000-0000-0000-000000000011";
        let ti2_id = "00000000-0000-0000-0000-000000000012";
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, dag_version_id, state, working_set)
                 values ('{ti_id}'::uuid, 'with_callback', 'task_end_settings', 'r1', 1, 1,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', true),
                        ('{ti2_id}'::uuid, 'with_callback', 'task_end_settings', 'r2', 1, 1,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', true);
            "#
        )))
        .execute(pool)
        .await
        .expect("version task instances");
        async fn run_version(pool: &sqlx::PgPool, id: &str) -> Option<String> {
            let sql = format!(
                "select {} from task_instance ti
                   left join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
                  where ti.id = $1::uuid",
                ti_columns()
            );
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(id)
                .fetch_one(pool)
                .await
                .expect("columns");
            row.get("run_dag_version_id")
        }
        assert_eq!(
            run_version(pool, ti_id).await.as_deref(),
            Some(new_version),
            "an unpinned run resolves to the latest Dag version"
        );
        assert_eq!(
            run_version(pool, ti2_id).await.as_deref(),
            Some(old_version),
            "a pinned run keeps its created Dag version"
        );

        // `public_map_index_expression`: a mapped task's own top-level expansion keeps its
        // index, a task inside another mapped group collapses to -1.
        let mapped_ti = "00000000-0000-0000-0000-000000000013";
        let group_ti = "00000000-0000-0000-0000-000000000014";
        let mapped_region = "00000000-0000-0000-0000-0000000000a1";
        let group_region = "00000000-0000-0000-0000-0000000000a2";
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into dynamic_region (id, dag_id, run_id, node_id, family_root_id, path,
                                        created_at)
                 values ('{mapped_region}'::uuid, 'task_end_settings', 'r1', 'with_callback',
                         '{mapped_region}'::uuid, '\x00'::bytea, now()),
                        ('{group_region}'::uuid, 'task_end_settings', 'r1', 'group',
                         '{group_region}'::uuid, '\x00'::bytea, now());
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, dag_version_id, state, working_set,
                                       region_id, region_index)
                 values ('{mapped_ti}'::uuid, 'with_callback', 'task_end_settings', 'r1', 1, 1,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', true,
                         '{mapped_region}'::uuid, 3),
                        ('{group_ti}'::uuid, 'group.inner', 'task_end_settings', 'r1', 1, 1,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', true,
                         '{group_region}'::uuid, 5);
            "#
        )))
        .execute(pool)
        .await
        .expect("regions");
        async fn public_index(pool: &sqlx::PgPool, id: &str) -> i64 {
            let sql = format!(
                "select {} from task_instance ti
                   left join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
                  where ti.id = $1::uuid",
                ti_columns()
            );
            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(id)
                .fetch_one(pool)
                .await
                .expect("columns");
            event_ti(&row).expect("ti").dto()["map_index"]
                .as_i64()
                .expect("map index")
        }
        assert_eq!(public_index(pool, mapped_ti).await, 3);
        assert_eq!(public_index(pool, group_ti).await, -1);
        sqlx::raw_sql("delete from task_instance")
            .execute(pool)
            .await
            .expect("reset");

        // A failed task with retries left: archive the attempt and make an up_for_retry successor.
        let retry_ti = "00000000-0000-0000-0000-000000000021";
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into trigger (id, classpath, kwargs, created_date, triggerer_id)
                 values (7, 't.T', '{{}}', now(), 1);
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, dag_version_id, state, trigger_id,
                                       working_set)
                 values ('{retry_ti}'::uuid, 'with_callback', 'task_end_settings', 'r2', 1, 2,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', 7, true);
            "#
        )))
        .execute(pool)
        .await
        .expect("retry task instance");
        finish_task(pool, 7, "failed", &json!({"pushed_on_retry": 1}), None).await;
        let archived: (Option<bool>, Option<String>, Option<i32>) = sqlx::query_as(
            "select working_set, archived_reason, trigger_id from task_instance where id = $1::uuid",
        )
        .bind(retry_ti)
        .fetch_one(pool)
        .await
        .expect("archived");
        assert_eq!(archived.0, None);
        assert_eq!(archived.1.as_deref(), Some("retry"));
        assert_eq!(
            archived.2, None,
            "the archived attempt releases its trigger"
        );
        let successor: (String, String, i32, Option<i32>) = sqlx::query_as(
            "select id::text, state, try_number, trigger_id from task_instance
              where dag_id = 'task_end_settings' and working_set order by try_number desc limit 1",
        )
        .fetch_one(pool)
        .await
        .expect("successor");
        assert_eq!(successor.1, "up_for_retry");
        assert_eq!(successor.2, 2);
        assert_eq!(successor.3, None);
        let xcoms: i64 = sqlx::query_scalar("select count(*) from xcom_v2")
            .fetch_one(pool)
            .await
            .expect("xcoms");
        assert_eq!(xcoms, 0, "a retried attempt must not push its XComs");
        let callbacks: i64 = sqlx::query_scalar("select count(*) from callback")
            .fetch_one(pool)
            .await
            .expect("callbacks");
        assert_eq!(callbacks, 1, "one up_for_retry callback request");

        // The successor runs again; its first update fails (the XCom table is briefly gone) and
        // the retry loop recovers on the next attempt.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "insert into trigger (id, classpath, kwargs, created_date, triggerer_id)
                 values (8, 't.T', '{{}}', now(), 1);
             update task_instance set state = 'deferred', trigger_id = 8
              where id = '{}'::uuid;",
            successor.0
        )))
        .execute(pool)
        .await
        .expect("second attempt");
        sqlx::raw_sql("alter table xcom_v2 rename to xcom_v2_offline")
            .execute(pool)
            .await
            .expect("hide xcoms");
        let restore = {
            let pool = pool.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                sqlx::raw_sql("alter table xcom_v2_offline rename to xcom_v2")
                    .execute(&pool)
                    .await
                    .expect("restore xcoms");
            })
        };
        finish_task(pool, 8, "success", &json!({"return_value": 42}), None).await;
        restore.await.expect("restore task");
        let state: String =
            sqlx::query_scalar("select state from task_instance where id = $1::uuid")
                .bind(&successor.0)
                .fetch_one(pool)
                .await
                .expect("state");
        assert_eq!(state, "success");
        let value: Value = sqlx::query_scalar(
            "select value from xcom_v2 where task_instance_id = $1::uuid and key = 'return_value'",
        )
        .bind(&successor.0)
        .fetch_one(pool)
        .await
        .expect("xcom");
        assert_eq!(value, json!(42));

        // A success callback is requested only when the task has one.
        let plain_ti = "00000000-0000-0000-0000-000000000031";
        let callback_ti = "00000000-0000-0000-0000-000000000032";
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into trigger (id, classpath, kwargs, created_date, triggerer_id)
                 values (9, 't.T', '{{}}', now(), 1), (10, 't.T', '{{}}', now(), 1);
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, dag_version_id, state, trigger_id,
                                       working_set)
                 values ('{plain_ti}'::uuid, 'plain', 'task_end_settings', 'r3', 1, 0,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', 9, true),
                        ('{callback_ti}'::uuid, 'with_callback', 'task_end_settings', 'r3', 1, 0,
                         'default', 1, 'default', '{old_version}'::uuid, 'deferred', 10, true);
            "#
        )))
        .execute(pool)
        .await
        .expect("callback task instances");
        let before: i64 = sqlx::query_scalar("select count(*) from callback")
            .fetch_one(pool)
            .await
            .expect("callbacks");
        finish_task(pool, 9, "success", &json!({}), None).await;
        let after_plain: i64 = sqlx::query_scalar("select count(*) from callback")
            .fetch_one(pool)
            .await
            .expect("callbacks");
        assert_eq!(after_plain, before, "no success callback without one");
        finish_task(pool, 10, "success", &json!({}), None).await;
        let after_callback: i64 = sqlx::query_scalar("select count(*) from callback")
            .fetch_one(pool)
            .await
            .expect("callbacks");
        assert_eq!(
            after_callback,
            before + 1,
            "the success callback is requested"
        );

        // A task somebody else already finished (here: a success that still carries the
        // trigger id) is not put back to scheduled by a late failure write.
        let done_ti = "00000000-0000-0000-0000-000000000041";
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into trigger (id, classpath, kwargs, created_date, triggerer_id)
                 values (11, 't.T', '{{}}', now(), 1);
            insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                       pool_slots, queue, dag_version_id, state, trigger_id,
                                       working_set)
                 values ('{done_ti}'::uuid, 'done', 'task_end_settings', 'r3', 1, 0,
                         'default', 1, 'default', '{old_version}'::uuid, 'success', 11, true);
            "#
        )))
        .execute(pool)
        .await
        .expect("finished task instance");
        let mut tx = pool.begin().await.expect("tx");
        fail_with(
            &mut tx,
            uuid::Uuid::parse_str(done_ti).expect("uuid"),
            11,
            "Trigger failure",
            json!(["traceback"]),
        )
        .await
        .expect("guarded fail");
        tx.commit().await.expect("commit");
        let finished: (String, Option<String>) =
            sqlx::query_as("select state, next_method from task_instance where id = $1::uuid")
                .bind(done_ti)
                .fetch_one(pool)
                .await
                .expect("finished");
        assert_eq!(finished.0, "success");
        assert_eq!(finished.1, None);

        // No task instance references the retried triggers any more, so cleanup can delete them.
        clean_unused(pool).await.expect("clean");
        let left: Vec<i32> = sqlx::query_scalar("select id from trigger where id in (7, 8)")
            .fetch_all(pool)
            .await
            .expect("triggers");
        assert!(left.is_empty(), "the retried trigger rows are deletable");

        scratch.drop().await;
    }

    #[tokio::test]
    async fn a_failed_event_operation_is_retried_until_it_works() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        let attempts = Arc::new(AtomicU32::new(0));
        retry_operation::<&str, _, _>("probe", 1, || {
            let attempts = attempts.clone();
            async move {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                if attempt == 1 {
                    Err("first attempt fails")
                } else {
                    Ok(())
                }
            }
        })
        .await;
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_lost_event_stops_after_the_last_attempt() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        let attempts = Arc::new(AtomicU32::new(0));
        retry_operation::<&str, _, _>("probe", 1, || {
            let attempts = attempts.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                Err("always fails")
            }
        })
        .await;
        assert_eq!(attempts.load(Ordering::SeqCst), MAX_EVENT_ATTEMPTS);
    }

    #[tokio::test]
    async fn a_failed_owner_lookup_cancels_nothing() {
        // Nothing listens on port 1: every query fails.
        let pool: &'static PgPool = Box::leak(Box::new(
            sqlx::postgres::PgPoolOptions::new()
                .acquire_timeout(Duration::from_secs(1))
                .connect_lazy("postgres://user:pass@localhost:1/none")
                .expect("lazy pool"),
        ));
        let state = Arc::new(Mutex::new(State {
            runner: None,
            runs: HashMap::from([(
                7,
                TriggerRun {
                    status: RunStatus::Running,
                    timeout_at: None,
                    events: 0,
                    failed: false,
                },
            )]),
            suppressed: HashSet::from([8]),
            finished: FinishedSince::default(),
            last_heartbeat: None,
        }));
        let triggerer = Triggerer {
            pool,
            job_id: 1,
            config: TriggererConfig::from_config(),
            state: state.clone(),
            sender: mpsc::channel(1).0,
            logs: TriggerLogs::start(),
        };
        // Neither trigger is in the assignment, so both owners have to be looked up.
        triggerer.reconcile(Vec::new(), 0).await;
        let state = state.lock().await;
        // Reading the error as a deleted row would cancel with `user` and run `on_kill()`.
        assert!(matches!(state.runs[&7].status, RunStatus::Running));
        assert!(state.suppressed.contains(&8));
    }

    #[tokio::test]
    async fn a_trigger_that_crashes_after_an_event_is_not_suppressed() {
        let pool =
            sqlx::PgPool::connect_lazy("postgres://user:pass@localhost:1/none").expect("lazy pool");
        let state = Arc::new(Mutex::new(State {
            runner: None,
            runs: HashMap::from([(
                7,
                TriggerRun {
                    status: RunStatus::Running,
                    timeout_at: None,
                    events: 1,
                    failed: false,
                },
            )]),
            suppressed: HashSet::new(),
            finished: FinishedSince::default(),
            last_heartbeat: None,
        }));
        // A crash after an event is logged but fails nothing (the reference) and the
        // trigger is not suppressed, so the next reconcile starts it again.
        let logs = TriggerLogs::start();
        handle_runner_line(
            &pool,
            1,
            &state,
            &logs,
            r#"{"type":"failed","id":7,"traceback":"boom"}"#,
        )
        .await;
        handle_runner_line(&pool, 1, &state, &logs, r#"{"type":"finished","id":7}"#).await;
        let state = state.lock().await;
        assert!(state.runs.is_empty());
        assert!(!state.suppressed.contains(&7));
        assert!(state.finished.finished_after(7, 0));
    }

    #[tokio::test]
    async fn a_finished_trigger_with_an_event_does_not_wait_for_its_log() {
        let pool =
            sqlx::PgPool::connect_lazy("postgres://user:pass@localhost:1/none").expect("lazy pool");
        let state = Arc::new(Mutex::new(State {
            runner: None,
            runs: HashMap::from([(
                7,
                TriggerRun {
                    status: RunStatus::Running,
                    timeout_at: None,
                    events: 1,
                    failed: false,
                },
            )]),
            suppressed: HashSet::new(),
            finished: FinishedSince::default(),
            last_heartbeat: None,
        }));
        // A log channel that is attached and never sends the close marker, as one with a long
        // backlog.
        let logs = TriggerLogs::start();
        let (ours, _runner) = tokio::net::UnixStream::pair().expect("socket pair");
        tokio::spawn(crate::logs::read_socket(ours, logs.clone()));
        tokio::time::sleep(Duration::from_millis(50)).await;
        logs.register(7, "dag/run/task.log".to_string()).await;
        tokio::time::timeout(
            Duration::from_secs(2),
            handle_runner_line(&pool, 1, &state, &logs, r#"{"type":"finished","id":7}"#),
        )
        .await
        .expect("the dispatcher moved on");
        assert!(state.lock().await.runs.is_empty());
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_TRIGGERER_DSN"]
    async fn an_event_that_cannot_be_saved_restarts_the_runner() {
        let dsn = std::env::var("AIRFLOW_TRIGGERER_DSN").expect("AIRFLOW_TRIGGERER_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&dsn).await;
        let pool = scratch.pool();
        sqlx::raw_sql(
            r#"
            insert into asset (id, name, uri, "group", extra, created_at, updated_at)
                 values (1, 'a', 's3://a', 'asset', '{}', now(), now());
            insert into trigger (id, classpath, kwargs, created_date) values (1, 't.T', '{}', now());
            insert into asset_watcher (asset_id, trigger_id, name) values (1, 1, 'w');
            create function refuse() returns trigger language plpgsql as
                $$ begin raise exception 'refused'; end $$;
            create trigger refuse before insert on asset_event
                for each row execute function refuse();
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");
        let (kill, mut killed) = oneshot::channel();
        let state = Arc::new(Mutex::new(State {
            runner: Some(RunnerHandle {
                outbox: mpsc::unbounded_channel().0,
                log_task: tokio::spawn(async {}),
                kill: Some(kill),
                last_message: Instant::now(),
                handled: 0,
                planned: false,
                planned_at: None,
            }),
            runs: HashMap::new(),
            suppressed: HashSet::new(),
            finished: FinishedSince::default(),
            last_heartbeat: None,
        }));
        // A watcher never finishes, so nothing else would run it again and repeat the event.
        handle_runner_line(
            pool,
            1,
            &state,
            &TriggerLogs::start(),
            r#"{"type":"event","id":1,"mro":[],"payload":1}"#,
        )
        .await;
        assert!(killed.try_recv().is_ok(), "the event is lost");
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_TRIGGERER_DSN"]
    async fn a_watcher_event_registers_every_watched_asset_and_queues_its_consumers() {
        let dsn = std::env::var("AIRFLOW_TRIGGERER_DSN").expect("AIRFLOW_TRIGGERER_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&dsn).await;
        let pool = scratch.pool();
        sqlx::raw_sql(
            r#"
            insert into dag_bundle (name, active) values ('b', true);
            insert into dag (dag_id, is_paused, is_stale, timetable_type, partition_mapper_info,
                             max_active_tasks, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, bundle_name)
                 values ('consumer', false, false, 't', '{}'::json, 16, 0, false, 'b');
            insert into asset (id, name, uri, "group", extra, created_at, updated_at)
                 values (1, 'a', 's3://a', 'asset', '{}', now(), now()),
                        (2, 'b', 's3://b', 'asset', '{}', now(), now());
            insert into asset_active (name, uri) values ('a', 's3://a'), ('b', 's3://b');
            insert into dag_schedule_asset_reference (asset_id, dag_id, created_at, updated_at)
                 values (1, 'consumer', now(), now());
            insert into trigger (id, classpath, kwargs, created_date) values (1, 't.T', '{}', now());
            insert into asset_watcher (asset_id, trigger_id, name)
                 values (1, 1, 'w1'), (2, 1, 'w2');
            "#,
        )
        .execute(pool)
        .await
        .expect("fixture");

        dispatch_event(pool, 1, &json!({"n": 1}), None, None).await;

        let events: Vec<(i32, Value)> =
            sqlx::query_as("select asset_id, extra from asset_event order by asset_id")
                .fetch_all(pool)
                .await
                .expect("events");
        assert_eq!(events.len(), 2);
        for (asset, extra) in &events {
            assert_eq!(
                *extra,
                json!({"from_trigger": true, "payload": {"n": 1}}),
                "{asset}"
            );
        }
        // Only asset 1 is scheduled by the consumer Dag, so only its event is queued.
        let queue: Vec<(String, i32)> = sqlx::query_as(
            "select target_dag_id, asset_event_id from asset_dag_run_queue order by target_dag_id",
        )
        .fetch_all(pool)
        .await
        .expect("queue");
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].0, "consumer");
        assert_eq!(queue[0].1, events[0].0);
    }

    #[tokio::test]
    #[ignore = "needs a scratch PostgreSQL database in AIRFLOW_TRIGGERER_DSN"]
    async fn a_failed_asset_registration_rolls_the_resumed_task_back() {
        let dsn = std::env::var("AIRFLOW_TRIGGERER_DSN").expect("AIRFLOW_TRIGGERER_DSN");
        let scratch = airflow_db::scratch::ScratchDatabase::migrated(&dsn).await;
        let pool = scratch.pool();
        let ti = "00000000-0000-0000-0000-000000000011";
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
            insert into dag_bundle (name, active) values ('b', true);
            insert into dag (dag_id, is_paused, is_stale, timetable_type, partition_mapper_info,
                             max_active_tasks, max_consecutive_failed_dag_runs,
                             has_task_concurrency_limits, bundle_name)
                 values ('d', false, false, 't', '{{}}'::json, 16, 0, false, 'b');
            insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date)
                 values (1, 'd', 'r', 'manual', now(), 'running', now());
            insert into asset (id, name, uri, "group", extra, created_at, updated_at)
                 values (1, 'a', 's3://a', 'asset', '{{}}', now(), now());
            insert into trigger (id, classpath, kwargs, created_date) values (1, 't.T', '{{}}', now());
            insert into asset_watcher (asset_id, trigger_id, name) values (1, 1, 'w');
            insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots,
                                       queue, state, trigger_id, working_set, next_kwargs)
                 values ('{ti}'::uuid, 't', 'd', 'r', 1, 'default', 1, 'default', 'deferred', 1,
                         true, '{{}}'::jsonb);
            "#
        )))
        .execute(pool)
        .await
        .expect("fixture");
        // The asset event cannot be written: the whole event transaction must roll back,
        // including the resume of the deferred task.
        sqlx::query("alter table asset_event rename to asset_event_offline")
            .execute(pool)
            .await
            .expect("hide events");
        dispatch_event(pool, 1, &json!({"n": 1}), None, None).await;
        let state: (String, Option<i32>) =
            sqlx::query_as("select state, trigger_id from task_instance where id = $1::uuid")
                .bind(ti)
                .fetch_one(pool)
                .await
                .expect("task instance");
        assert_eq!(state, ("deferred".to_string(), Some(1)));
        // With the table back, the retried event resumes the task and registers the asset.
        sqlx::query("alter table asset_event_offline rename to asset_event")
            .execute(pool)
            .await
            .expect("restore events");
        dispatch_event(pool, 1, &json!({"n": 1}), None, None).await;
        let state: (String, Option<i32>) =
            sqlx::query_as("select state, trigger_id from task_instance where id = $1::uuid")
                .bind(ti)
                .fetch_one(pool)
                .await
                .expect("task instance");
        assert_eq!(state, ("scheduled".to_string(), None));
        let events: i64 = sqlx::query_scalar("select count(*) from asset_event")
            .fetch_one(pool)
            .await
            .expect("events");
        assert_eq!(events, 1);
    }

    #[test]
    fn callback_log_paths_follow_the_callback_folder_and_stay_inside_it() {
        // The stored payload is wrapped in ExtendedJSON dict envelopes, like the kwargs.
        let data = json!({
            "__type": "dict",
            "__var": {
                "path": "x.y",
                "kwargs": {"__type": "dict", "__var": {"context": {"__type": "dict", "__var": {
                    "dag_run": {"__type": "dict", "__var": {"dag_id": "d", "run_id": "r"}}}}}}
            }
        });
        assert_eq!(
            callback_log_path("cb-1", &data).as_deref(),
            Some("triggerer_callbacks/d/r/cb-1/callback.log")
        );
        // A plain dag_id wins; a missing run keeps the reference "unknown".
        assert_eq!(
            callback_log_path("cb", &json!({"dag_id": "d2"})).as_deref(),
            Some("triggerer_callbacks/d2/unknown/cb/callback.log")
        );
        // User input can never leave the base folder or the reader reject the path.
        assert_eq!(callback_log_path("../cb", &json!({})), None);
        assert_eq!(
            callback_log_path("cb", &json!({"dag_id": "../../etc"})),
            None
        );
        assert_eq!(
            callback_log_path("cb", &json!({"dag_id": "with space"})),
            None
        );
    }

    #[test]
    fn runner_script_imports_no_airflow_module_at_load_time() {
        let script = include_str!("../../../scripts/triggerer_runner.py");
        for line in script.lines() {
            assert!(
                !line.starts_with("import airflow") && !line.starts_with("from airflow"),
                "runner imports Airflow at module load time: {line}"
            );
        }
    }
}
