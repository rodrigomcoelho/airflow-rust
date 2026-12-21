//! The triggerer loop: a TriggererJob row, trigger assignment and one Python child per trigger.
//!
//! Sources: `jobs/triggerer_job_runner.py:215-360,769-852` (job row, heartbeat, load/assign),
//! `models/trigger.py:252-461` (cleanup, assignment, event/failure submit) and `:1738-1800`
//! (running a trigger). The reference shares one asyncio loop in a subprocess; the port runs one
//! child per trigger, so a misbehaving trigger cannot starve the others. Multi-event triggers are
//! stopped after the first event (shortcut: the common operator/sensor contract; upgrade when a
//! provider trigger needs several events from one run).

use std::collections::{HashMap, HashSet};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::event;

const CHILD: &str = include_str!("../../../scripts/triggerer_child.py");
const REFERENCE_CHILD: &str = include_str!("../../../scripts/triggerer_reference_child.py");

fn reference_child() -> bool {
    std::env::var("RUST_TRIGGERER_REFERENCE").is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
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
            idle_sleep_secs: number("triggerer", "triggerer_idle_sleep_time", 1.0),
            python: std::env::var("RUST_TRIGGERER_PYTHON")
                .or_else(|_| std::env::var("RUST_WORKER_PYTHON"))
                .unwrap_or_else(|_| "python3".to_string()),
        }
    }
}

struct State {
    children: HashMap<i32, oneshot::Sender<()>>,
    /// Triggers whose current child already produced a terminal record or exited.
    finished: HashSet<i32>,
    reference: bool,
    last_heartbeat: Option<Instant>,
}

enum ChildEvent {
    Line {
        id: i32,
        line: String,
    },
    Exit {
        id: i32,
        status: Option<i32>,
        stderr: String,
    },
}

pub struct Triggerer {
    pool: &'static PgPool,
    pub job_id: i32,
    config: TriggererConfig,
    state: Arc<Mutex<State>>,
    sender: mpsc::UnboundedSender<ChildEvent>,
    reference: bool,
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
        let reference = reference_child();
        let (sender, receiver) = mpsc::unbounded_channel::<ChildEvent>();
        let state = Arc::new(Mutex::new(State {
            children: HashMap::new(),
            finished: HashSet::new(),
            reference,
            last_heartbeat: Some(Instant::now()),
        }));
        let dispatcher_state = state.clone();
        tokio::spawn(async move {
            let mut receiver = receiver;
            while let Some(event) = receiver.recv().await {
                handle_child_event(pool, job_id, &dispatcher_state, event).await;
            }
        });
        Ok(Triggerer {
            pool,
            job_id,
            config,
            state,
            sender,
            reference,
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
        self.assign_unassigned().await?;
        clean_unused(self.pool).await?;
        let assigned = self.assigned().await?;
        let assigned_ids: HashSet<i32> = assigned.iter().map(|(id, _, _)| *id).collect();
        let mut to_spawn = Vec::new();
        {
            let mut state = self.state.lock().await;
            let stale: Vec<i32> = state
                .children
                .keys()
                .filter(|id| !assigned_ids.contains(id))
                .copied()
                .collect();
            for id in stale {
                kill_child(&mut state, id);
            }
            for (id, classpath, kwargs) in &assigned {
                if !state.children.contains_key(id) {
                    to_spawn.push((*id, classpath.clone(), kwargs.clone()));
                }
            }
        }
        for (id, classpath, kwargs) in to_spawn {
            let kwargs = match kwargs {
                Ok(kwargs) => kwargs,
                Err(err) => {
                    eprintln!("airflow-triggerer: cannot decrypt kwargs of trigger {id}: {err}");
                    submit_failure(self.pool, self.job_id, id, Some(&err)).await;
                    continue;
                }
            };
            let (script, command, native_callback) = if self.reference {
                (
                    REFERENCE_CHILD,
                    json!({ "id": id, "classpath": classpath, "kwargs": kwargs }),
                    false,
                )
            } else if classpath == event::CALLBACK_TRIGGER_CLASSPATH {
                match event::callback_command(&kwargs) {
                    Ok(command) => (CHILD, command, true),
                    Err(err) => {
                        eprintln!("airflow-triggerer: cannot start trigger {id}: {err}");
                        submit_failure(self.pool, self.job_id, id, Some(&err)).await;
                        continue;
                    }
                }
            } else {
                (
                    CHILD,
                    json!({ "id": id, "classpath": classpath, "kwargs": kwargs }),
                    false,
                )
            };
            let (kill_tx, kill_rx) = oneshot::channel();
            {
                let mut state = self.state.lock().await;
                state.finished.remove(&id);
                state.children.insert(id, kill_tx);
            }
            match spawn_child(
                &self.config.python,
                id,
                &command,
                script,
                kill_rx,
                self.sender.clone(),
            )
            .await
            {
                Ok(()) => {
                    if native_callback {
                        callback_event(self.pool, id, &json!({ "state": "running" })).await;
                    }
                }
                Err(err) => {
                    self.state.lock().await.children.remove(&id);
                    eprintln!("airflow-triggerer: cannot start trigger {id}: {err}");
                }
            }
        }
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

    /// `Trigger.assign_unassigned` (`models/trigger.py:408-461`): fill the free capacity with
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

    async fn assigned(&self) -> Result<Vec<(i32, String, Result<Value, String>)>, TriggererError> {
        let rows = sqlx::query(
            "select id, classpath, kwargs from trigger
              where triggerer_id = $1 and queue is null
              order by id",
        )
        .bind(self.job_id)
        .fetch_all(self.pool)
        .await?;
        let keys = fernet_keys();
        let mut assigned = Vec::with_capacity(rows.len());
        for row in &rows {
            let id: i32 = row.get("id");
            let classpath: String = row.get("classpath");
            let mut kwargs: String = row.get("kwargs");
            // Persist legacy plaintext rows encrypted at rest when picked up, then decrypt the
            // stored value for the child.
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
            assigned.push((id, classpath, decrypt_kwargs(&kwargs, keys.as_deref())));
        }
        Ok(assigned)
    }

    async fn stop(&self) {
        let mut state = self.state.lock().await;
        let ids: Vec<i32> = state.children.keys().copied().collect();
        for id in ids {
            kill_child(&mut state, id);
        }
        drop(state);
        let _ = sqlx::query("update job set state = 'success', end_date = now() where id = $1")
            .bind(self.job_id)
            .execute(self.pool)
            .await;
    }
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

/// `Trigger._decrypt_kwargs` (`models/trigger.py:161-186`) decrypt/JSON stage: plaintext rows
/// start with `{`; otherwise the token is Fernet-decrypted with the comma-separated key list.
/// The child deserializes the returned serde (or legacy `BaseSerialization`) kwargs envelope.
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

/// `Trigger.clean_unused` (`models/trigger.py:252-289`): detach task instances whose state is not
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

fn kill_child(state: &mut State, id: i32) {
    state.finished.insert(id);
    if let Some(sender) = state.children.remove(&id) {
        let _ = sender.send(());
    }
}

async fn finish_child(state: &Arc<Mutex<State>>, id: i32) {
    let mut guard = state.lock().await;
    kill_child(&mut guard, id);
}

async fn spawn_child(
    python: &str,
    id: i32,
    command: &Value,
    script: &'static str,
    mut kill_rx: oneshot::Receiver<()>,
    sender: mpsc::UnboundedSender<ChildEvent>,
) -> Result<(), std::io::Error> {
    let mut child = Command::new(python)
        .args(["-c", script])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(command.to_string().as_bytes()).await;
        let _ = stdin.write_all(b"\n").await;
    }
    let stdout = child
        .stdout
        .take()
        .expect("the child was spawned with a pipe");
    let stderr = child
        .stderr
        .take()
        .expect("the child was spawned with a pipe");
    tokio::spawn(async move {
        let mut stdout = BufReader::new(stdout).lines();
        let stderr_task = tokio::spawn(async move {
            let mut stderr = BufReader::new(stderr);
            let mut text = String::new();
            let _ = stderr.read_to_string(&mut text).await;
            text
        });
        loop {
            tokio::select! {
                biased;
                _ = &mut kill_rx => {
                    let _ = child.start_kill();
                    break;
                }
                line = stdout.next_line() => match line {
                    Ok(Some(line)) => {
                        if sender.send(ChildEvent::Line { id, line }).is_err() {
                            break;
                        }
                    }
                    _ => break,
                },
            }
        }
        let status = child.wait().await.ok().and_then(|status| status.code());
        let stderr = stderr_task.await.unwrap_or_default();
        let _ = sender.send(ChildEvent::Exit { id, status, stderr });
    });
    Ok(())
}

async fn handle_child_event(
    pool: &PgPool,
    job_id: i32,
    state: &Arc<Mutex<State>>,
    event: ChildEvent,
) {
    match event {
        ChildEvent::Line { id, line } => {
            let reference = state.lock().await.reference;
            if reference {
                handle_reference_line(pool, job_id, state, id, &line).await;
            } else {
                handle_native_line(pool, state, id, &line).await;
            }
        }
        ChildEvent::Exit { id, status, stderr } => {
            handle_exit(pool, job_id, state, id, status, stderr).await;
        }
    }
}

async fn handle_native_line(pool: &PgPool, state: &Arc<Mutex<State>>, id: i32, line: &str) {
    if state.lock().await.finished.contains(&id) {
        return;
    }
    let Some(frame) = event::parse_frame(line) else {
        return;
    };
    match frame {
        event::Frame::Event(event::EventPayload::TaskEnd { state: task_state }) => {
            finish_task(pool, id, &task_state).await;
        }
        event::Frame::Event(event::EventPayload::Payload(payload)) => {
            if let Some(terminal) = callback_event(pool, id, &payload).await {
                if !terminal {
                    return;
                }
            } else {
                dispatch_event(pool, id, &payload).await;
            }
        }
        event::Frame::Callback(Ok(result)) => {
            let payload = json!({ "state": "success", "body": result });
            callback_event(pool, id, &payload).await;
        }
        event::Frame::Callback(Err(error)) => {
            let payload = json!({
                "state": "failed",
                "body": event::callback_failure_body(&error),
            });
            callback_event(pool, id, &payload).await;
        }
    }
    finish_child(state, id).await;
}

async fn handle_reference_line(
    pool: &PgPool,
    job_id: i32,
    state: &Arc<Mutex<State>>,
    id: i32,
    line: &str,
) {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return;
    };
    if let Some(payload) = value.get("event") {
        if let Some(terminal) = callback_event(pool, id, payload).await {
            if !terminal {
                // The callback reports `running` first; keep the child for its terminal event.
                return;
            }
        } else {
            dispatch_event(pool, id, payload).await;
        }
    } else if let Some(task_state) = value.get("task_end").and_then(Value::as_str) {
        finish_task(pool, id, task_state).await;
    } else if let Some(traceback) = value.get("error") {
        submit_failure(pool, job_id, id, traceback.as_str()).await;
    } else if value.get("done").is_some() {
        let mut guard = state.lock().await;
        let first = guard.finished.insert(id);
        kill_child(&mut guard, id);
        drop(guard);
        // A trigger that ended without an event leaves its deferred tasks hanging; the reference
        // fails them (`jobs/triggerer_job_runner.py:834-851`).
        if first {
            submit_failure(pool, job_id, id, None).await;
        }
        return;
    } else {
        return;
    }
    finish_child(state, id).await;
}

async fn handle_exit(
    pool: &PgPool,
    job_id: i32,
    state: &Arc<Mutex<State>>,
    id: i32,
    status: Option<i32>,
    stderr: String,
) {
    let (first, reference) = {
        let mut guard = state.lock().await;
        let first = guard.finished.insert(id);
        // The process is already gone; drop its kill handle without sending.
        guard.children.remove(&id);
        (first, guard.reference)
    };
    if !first || reference {
        return;
    }
    if status == Some(0) {
        submit_failure(pool, job_id, id, None).await;
        return;
    }
    let message = if stderr.trim().is_empty() {
        format!(
            "Trigger child exited with status {}",
            status.map_or_else(|| "signal".to_string(), |code| code.to_string())
        )
    } else {
        stderr
    };
    submit_failure(pool, job_id, id, Some(&message)).await;
}

/// `Callback.handle_event` (`models/callback.py:281-296`): the callback linked to this trigger takes
/// the event's `state`/`body`; `Some(true)` means it reached a terminal state.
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
            "update callback set state = $2, output = $3, trigger_id = null where id = $1::uuid",
        )
        .bind(&callback_id)
        .bind(state)
        .bind(output)
        .execute(pool)
        .await
    } else {
        sqlx::query("update callback set state = $2 where id = $1::uuid")
            .bind(&callback_id)
            .bind(state)
            .execute(pool)
            .await
    };
    if let Err(err) = result {
        eprintln!("airflow-triggerer: cannot update callback {callback_id}: {err}");
    }
    Some(terminal)
}

/// `Trigger.submit_event` (`models/trigger.py:291-326`) for a normal event: resume every deferred
/// TI with the payload in `next_kwargs["event"]`.
async fn dispatch_event(pool: &PgPool, trigger_id: i32, payload: &Value) {
    if let Err(err) = sqlx::query(
        r#"
        update task_instance
           set state = 'scheduled',
               next_kwargs = jsonb_set(coalesce(next_kwargs, '{}'::jsonb), '{event}', $2, true),
               trigger_id = null,
               scheduled_dttm = now()
         where trigger_id = $1 and state = 'deferred'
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

/// `handle_event_submit` for a `BaseTaskEndEvent` (`models/trigger.py:660-720`): the task ends
/// without a worker resume.
async fn finish_task(pool: &PgPool, trigger_id: i32, task_state: &str) {
    let state = event::task_end_state(task_state);
    if let Err(err) = sqlx::query(
        r#"
        update task_instance
           set state = $2, end_date = now(),
               duration = case when start_date is not null
                               then extract(epoch from (now() - start_date))
                               else duration end,
               next_method = null, next_kwargs = null, trigger_id = null
         where trigger_id = $1 and state = 'deferred'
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

/// `Trigger.submit_failure` (`models/trigger.py:328-365`): the worker fails the task through the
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
         where trigger_id = $1 and state = 'deferred'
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
}
