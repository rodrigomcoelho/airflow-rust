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

use airflow_dags::task_settings::DagTasks;
use airflow_execution::mapped::PUBLIC_MAP_INDEX;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::event;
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
}

impl std::fmt::Display for TriggererError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TriggererError::Database(err) => write!(f, "database: {err}"),
            TriggererError::Child(err) => write!(f, "child: {err}"),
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
    pub idle_sleep_secs: f64,
    pub python: String,
}

impl TriggererConfig {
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
            idle_sleep_secs: number("triggerer", "triggerer_idle_sleep_time", 1.0),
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
}

pub struct Triggerer {
    pool: &'static PgPool,
    pub job_id: i32,
    config: TriggererConfig,
    state: Arc<Mutex<State>>,
    sender: mpsc::UnboundedSender<RunnerEvent>,
}

impl Triggerer {
    pub async fn start(config: TriggererConfig) -> Result<Self, TriggererError> {
        let pool = airflow_db::pool()
            .await
            .ok_or(TriggererError::Database(sqlx::Error::PoolClosed))?;
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());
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
        println!("airflow-triggerer: job {job_id} started");
        let (sender, receiver) = mpsc::unbounded_channel::<RunnerEvent>();
        let state = Arc::new(Mutex::new(State {
            runner: None,
            runs: HashMap::new(),
            suppressed: HashSet::new(),
            finished: FinishedSince::default(),
            last_heartbeat: Some(Instant::now()),
        }));
        let dispatcher_state = state.clone();
        tokio::spawn(async move {
            let mut receiver = receiver;
            while let Some(event) = receiver.recv().await {
                handle_runner_event(pool, job_id, &dispatcher_state, event).await;
            }
        });
        Ok(Triggerer {
            pool,
            job_id,
            config,
            state,
            sender,
        })
    }

    pub async fn run(&self) -> Result<(), TriggererError> {
        loop {
            self.run_once().await?;
            tokio::select! {
                _ = shutdown() => break,
                _ = tokio::time::sleep(Duration::from_secs_f64(self.config.idle_sleep_secs)) => {}
            }
        }
        self.stop().await;
        Ok(())
    }

    pub async fn run_once(&self) -> Result<(), TriggererError> {
        self.heartbeat().await?;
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
        let start = json!({
            "type": "start",
            "job_id": self.job_id,
            "on_kill_timeout": self.config.on_kill_timeout_secs,
        });
        let _ = outbox.send(format!("{start}\n"));
        let (kill_tx, kill_rx) = oneshot::channel();
        spawn_reader(child, stdout, stderr, kill_rx, self.sender.clone());
        state.runner = Some(RunnerHandle {
            outbox,
            kill: Some(kill_tx),
            last_message: Instant::now(),
            handled: 0,
            planned: false,
            planned_at: None,
        });
    }

    /// `Trigger.assign_unassigned` (`models/trigger.py:433-487`): fill the free capacity with
    /// triggers no alive triggerer owns.
    async fn assign_unassigned(&self) -> Result<(), TriggererError> {
        let count: i64 = sqlx::query_scalar("select count(*) from trigger where triggerer_id = $1")
            .bind(self.job_id)
            .fetch_one(self.pool)
            .await?;
        let remaining = self.config.capacity - count;
        if remaining <= 0 {
            return Ok(());
        }
        sqlx::query(
            r#"
            with alive as (
                select id from job
                 where job_type = 'TriggererJob' and end_date is null
                   and latest_heartbeat > now() - make_interval(secs => $2)
            ),
            free as (
                select t.id from trigger t
                 where (t.triggerer_id is null or t.triggerer_id not in (select id from alive))
                   and t.queue is null
                 order by t.id
                 limit $3
            )
            update trigger set triggerer_id = $1 where id in (select id from free)
            "#,
        )
        .bind(self.job_id)
        .bind(self.config.health_check_threshold_secs)
        .bind(remaining)
        .execute(self.pool)
        .await?;
        Ok(())
    }

    /// `Trigger.ids_for_triggerer` rows. `running` triggers keep the kwargs they were created
    /// with: Fernet-decrypting every assigned trigger every loop is wasted work. The serialized
    /// Dag of a `start_from_trigger` task is loaded once per Dag version per batch, not once per
    /// trigger.
    async fn assigned(&self, running: &HashSet<i32>) -> Result<Vec<Assigned>, TriggererError> {
        let rows = assigned_rows(self.pool, self.job_id).await?;
        let keys = fernet_keys();
        // One parse per Dag version for the whole batch, shared: the document is copied only
        // for a task that actually starts from its trigger, and a normal trigger is one set
        // lookup.
        let mut dag_cache: HashMap<String, Option<CachedDag>> = HashMap::new();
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
            if running.contains(&id) {
                assigned.push(Assigned {
                    id,
                    classpath,
                    kwargs: None,
                    timeout_at,
                    ti,
                    dag_data: None,
                    dag_run_data: None,
                    start_from_trigger: false,
                    context_error: None,
                });
                continue;
            }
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
            });
        }
        Ok(assigned)
    }

    /// Current `triggerer_id` of each row that still exists.
    async fn trigger_owners(&self, ids: &[i32]) -> HashMap<i32, Option<i32>> {
        if ids.is_empty() {
            return HashMap::new();
        }
        let rows = sqlx::query("select id, triggerer_id from trigger where id = any($1::int4[])")
            .bind(ids.to_vec())
            .fetch_all(self.pool)
            .await
            .unwrap_or_default();
        rows.iter()
            .map(|row| (row.get("id"), row.get("triggerer_id")))
            .collect()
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
        let owners = self.trigger_owners(&inspect).await;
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
                    match event::callback_command(kwargs) {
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
                    if item.start_from_trigger {
                        command["start_from_trigger"] = json!(true);
                        command["dag_data"] = item.dag_data.clone().unwrap_or(Value::Null);
                        command["dag_run_data"] = item.dag_run_data.clone().unwrap_or(Value::Null);
                    }
                    command
                };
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
    async fn stop(&self) {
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
        let _ = sqlx::query("update job set state = 'success', end_date = now() where id = $1")
            .bind(self.job_id)
            .execute(self.pool)
            .await;
    }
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

/// The trigger rows this job owns, with their first deferred task instance (`ids_for_triggerer`).
async fn assigned_rows(
    pool: &PgPool,
    job_id: i32,
) -> Result<Vec<sqlx::postgres::PgRow>, sqlx::Error> {
    let sql = format!(
        r#"
        select t.id, t.classpath, t.kwargs,
               ti.id::text as ti_id, ti.dag_id as ti_dag_id, ti.run_id as ti_run_id,
               ti.task_id as ti_task_id, ti.try_number,
               ti.dag_version_id::text as dag_version_id,
               ti.run_dag_version_id, ti.queue as ti_queue, ti.region_index,
               ti.region_id::text as region_id,
               {PUBLIC_MAP_INDEX} as public_map_index,
               (select extract(epoch from min(ti2.trigger_timeout))::double precision
                  from task_instance ti2
                 where ti2.trigger_id = t.id and ti2.state = 'deferred' and ti2.working_set) as timeout_at
          from trigger t
          left join lateral (
              select * from (
                  select ti.*,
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
         where t.triggerer_id = $1 and t.queue is null
         order by t.id
        "#
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(job_id)
        .fetch_all(pool)
        .await
}

fn epoch_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs_f64())
        .unwrap_or(0.0)
}

fn spawn_reader(
    mut child: tokio::process::Child,
    stdout: tokio::process::ChildStdout,
    stderr: tokio::process::ChildStderr,
    mut kill_rx: oneshot::Receiver<()>,
    sender: mpsc::UnboundedSender<RunnerEvent>,
) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        let mut stderr_task = tokio::spawn(async move {
            let mut stderr = BufReader::new(stderr);
            let mut line = String::new();
            let mut tail = String::new();
            loop {
                line.clear();
                match stderr.read_line(&mut line).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        eprint!("{line}");
                        if tail.len() < 16 * 1024 {
                            tail.push_str(&line);
                        }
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
                        if sender.send(RunnerEvent::Line(line)).is_err() {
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
        // grandchild inherited.
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            while let Ok(Some(line)) = lines.next_line().await {
                if sender.send(RunnerEvent::Line(line)).is_err() {
                    break;
                }
            }
        })
        .await;
        let stderr = match tokio::time::timeout(Duration::from_secs(5), &mut stderr_task).await {
            Ok(result) => result.unwrap_or_default(),
            Err(_) => {
                stderr_task.abort();
                String::new()
            }
        };
        let _ = sender.send(RunnerEvent::Exit { status, stderr });
    });
}

async fn handle_runner_event(
    pool: &PgPool,
    job_id: i32,
    state: &Arc<Mutex<State>>,
    event: RunnerEvent,
) {
    match event {
        RunnerEvent::Line(line) => handle_runner_line(pool, job_id, state, &line).await,
        RunnerEvent::Exit { status, stderr } => {
            handle_runner_exit(pool, job_id, state, status, &stderr).await
        }
    }
}

async fn handle_runner_line(pool: &PgPool, job_id: i32, state: &Arc<Mutex<State>>, line: &str) {
    let Some(frame) = event::parse_runner_frame(line) else {
        return;
    };
    if let Some(runner) = state.lock().await.runner.as_mut() {
        // Any record, heartbeat included, proves the event loop is running.
        runner.last_message = Instant::now();
    }
    match frame {
        event::RunnerFrame::Heartbeat => {}
        event::RunnerFrame::Event { id, payload } => {
            if let Some(run) = state.lock().await.runs.get_mut(&id) {
                run.events += 1;
            }
            match payload {
                event::EventPayload::TaskEnd { state: task_state } => {
                    finish_task(pool, id, &task_state).await
                }
                event::EventPayload::Payload(payload) => dispatch_event(pool, id, &payload).await,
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
        event::RunnerFrame::Finished { id } => {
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
                submit_failure(pool, job_id, id, None).await;
            }
        }
    }
}

async fn handle_runner_exit(
    pool: &PgPool,
    job_id: i32,
    state: &Arc<Mutex<State>>,
    status: Option<i32>,
    stderr: &str,
) {
    // Hold the lock across the release so the main loop cannot start a new runner (and insert
    // new runs) between the exit and clearing this runner's runs.
    let mut state = state.lock().await;
    let Some(runner) = state.runner.take() else {
        return;
    };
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
pub async fn clean_unused(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "update task_instance set trigger_id = null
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
              limit 500)
        "#,
    )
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

/// `Trigger.submit_event` (`models/trigger.py:303-350`) for a normal event: resume every
/// deferred TI with the payload in `next_kwargs["event"]`. The `trigger_id`/state guard makes a
/// replayed event a no-op.
async fn dispatch_event(pool: &PgPool, trigger_id: i32, payload: &Value) {
    if let Err(err) = sqlx::query(
        r#"
        update task_instance
           set state = 'scheduled',
               next_kwargs = jsonb_set(coalesce(next_kwargs, '{}'::jsonb), '{event}', $2, true),
               trigger_id = null,
               scheduled_dttm = now()
         where trigger_id = $1 and state = 'deferred' and working_set
        "#,
    )
    .bind(trigger_id)
    .bind(payload)
    .execute(pool)
    .await
    {
        eprintln!("airflow-triggerer: cannot submit event for trigger {trigger_id}: {err}");
    }
}

/// `handle_event_submit` for a `BaseTaskEndEvent` (`models/trigger.py:711-770`): the task ends
/// without a worker resume.
async fn finish_task(pool: &PgPool, trigger_id: i32, task_state: &str) {
    let state = event::task_end_state(task_state);
    if let Err(err) = sqlx::query(
        r#"
        update task_instance
           set state = $2,
               start_date = coalesce(start_date, now()),
               end_date = coalesce(end_date, now()),
               duration = extract(epoch from (coalesce(end_date, now()) - coalesce(start_date, now()))),
               trigger_id = null
         where trigger_id = $1 and state = 'deferred' and working_set
        "#,
    )
    .bind(trigger_id)
    .bind(state)
    .execute(pool)
    .await
    {
        eprintln!("airflow-triggerer: cannot end task for trigger {trigger_id}: {err}");
    }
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
               next_kwargs = jsonb_build_object('error', 'Trigger failure', 'traceback', $2::text),
               trigger_id = null,
               scheduled_dttm = now()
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
    use super::*;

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
        async fn new(dsn: &str) -> Self {
            let admin = sqlx::PgPool::connect(dsn).await.expect("connect");
            let unique = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let name = format!("tr2_{}_{unique}", std::process::id());
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("create database {name}")))
                .execute(&admin)
                .await
                .expect("create scratch database");
            let options: sqlx::postgres::PgConnectOptions = dsn.parse().expect("dsn");
            let pool = sqlx::PgPool::connect_with(options.database(&name))
                .await
                .expect("connect scratch database");
            let schema = format!(
                "{}\nset search_path to public;\n",
                include_str!("../../airflow-db/assets/schema.sql")
            );
            sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
                .execute(&pool)
                .await
                .expect("schema");
            Self { admin, name, pool }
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

        let rows = assigned_rows(pool, 1).await.expect("assigned");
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
