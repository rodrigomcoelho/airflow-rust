//! Rust task supervisor: drives one forked task-runner child per workload.
//!
//! Owns `/run` registration, heartbeats, the single terminal `/state` update, retry/defer
//! decisions, execution timeout/overtime kills, process-group signals, log creation/shipping
//! and the task-runner request protocol (`protocol.rs`). The Python child is forked from the
//! shared warm zygote and runs Airflow's task runner plus user code only.

use std::io::{Read, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use reqwest::Method;
use serde_json::{Map, Value, json};

use crate::api::{ApiClient, api_error_body, transport_error_body};
use crate::log::{TaskLog, iso_now};
use crate::mask::Masker;
use crate::msgpack;
use crate::protocol::{self, Reply};
use crate::sys;
use crate::zygote::{ChannelStream, Generation, TaskChannels, TaskFork, Zygote, ZygoteConfig};

const SIGINT: i32 = libc::SIGINT;
const SIGTERM: i32 = libc::SIGTERM;
const SIGKILL: i32 = libc::SIGKILL;

#[derive(Debug, Clone)]
pub struct SupervisorConfig {
    pub container_mode: bool,
    pub heartbeat_timeout_secs: f64,
    pub min_heartbeat_interval_secs: f64,
    pub max_failed_heartbeats: u32,
    pub socket_cleanup_timeout_secs: f64,
    pub task_success_overtime_secs: f64,
    pub killed_task_cleanup_time_secs: f64,
}

/// Why a delivered workload did not complete, and whether the broker may run it again.
#[derive(Debug)]
pub enum TaskRunError {
    /// The task never reached the server: restore the message so it can run again.
    Requeue(String),
    /// The attempt ended badly: acknowledge and record the failure.
    Ack(String),
    /// Celery's `Ignore`: the attempt is already owned elsewhere, so store nothing.
    Ignore(String),
}

impl TaskRunError {
    fn requeue(message: impl Into<String>) -> Self {
        Self::Requeue(message.into())
    }

    fn ack(message: impl Into<String>) -> Self {
        Self::Ack(message.into())
    }

    fn ignore(message: impl Into<String>) -> Self {
        Self::Ignore(message.into())
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Requeue(message) | Self::Ack(message) | Self::Ignore(message) => message,
        }
    }
}

impl std::fmt::Display for TaskRunError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.message())
    }
}

fn number(section: &str, key: &str, fallback: f64) -> f64 {
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|value| value.is_finite() && *value > 0.0)
        .unwrap_or(fallback)
}

fn config_nonempty(section: &str, key: &str) -> Option<String> {
    airflow_config::get(section, key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn config_bool(section: &str, key: &str) -> bool {
    config_nonempty(section, key).is_some_and(|value| {
        matches!(
            value.to_ascii_lowercase().as_str(),
            "true" | "1" | "t" | "yes" | "on"
        )
    })
}

fn config_json_nonempty(section: &str, key: &str) -> bool {
    let Some(raw) = config_nonempty(section, key) else {
        return false;
    };
    match serde_json::from_str::<Value>(&raw) {
        Ok(Value::Object(map)) => !map.is_empty(),
        Ok(Value::Null) => false,
        Ok(_) => true,
        Err(_) => true,
    }
}

fn detect_legacy_reason() -> Option<String> {
    if let Ok(value) = std::env::var("RUST_WORKER_SUPERVISOR")
        && matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "python" | "legacy"
        )
    {
        return Some(format!("RUST_WORKER_SUPERVISOR={}", value.trim()));
    }
    if config_bool("logging", "remote_logging") {
        return Some("[logging] remote_logging (provider Python upload)".to_string());
    }
    if config_nonempty("logging", "logging_config_class").is_some() {
        return Some("[logging] logging_config_class".to_string());
    }
    if config_nonempty("logging", "secret_mask_adapter").is_some() {
        return Some("[logging] secret_mask_adapter".to_string());
    }
    if config_json_nonempty("sdk", "coordinators") {
        return Some("[sdk] coordinators".to_string());
    }
    if config_json_nonempty("sdk", "queue_to_coordinator") {
        return Some("[sdk] queue_to_coordinator".to_string());
    }
    if config_bool("core", "execute_tasks_new_python_interpreter") {
        return Some("[core] execute_tasks_new_python_interpreter".to_string());
    }
    if config_bool("traces", "otel_on") {
        return Some("[traces] otel_on".to_string());
    }
    None
}

impl SupervisorConfig {
    pub fn new(container_mode: bool) -> Self {
        Self {
            container_mode,
            heartbeat_timeout_secs: number("scheduler", "task_instance_heartbeat_timeout", 300.0),
            min_heartbeat_interval_secs: number("workers", "min_heartbeat_interval", 5.0),
            max_failed_heartbeats: airflow_config::get("workers", "max_failed_heartbeats")
                .and_then(|value| value.trim().parse::<u32>().ok())
                .unwrap_or(30),
            socket_cleanup_timeout_secs: number("workers", "socket_cleanup_timeout", 60.0),
            task_success_overtime_secs: number("core", "task_success_overtime", 20.0),
            killed_task_cleanup_time_secs: number("core", "killed_task_cleanup_time", 60.0),
        }
    }
}

pub struct WorkerRuntime {
    pub config: Arc<SupervisorConfig>,
    pub zygote: Arc<Zygote>,
    sequence: AtomicU64,
    legacy_reason: Option<String>,
    shutting_down: AtomicBool,
}

impl WorkerRuntime {
    pub fn new(concurrency: usize) -> Result<Self, String> {
        if let Err(err) = sys::make_process_nondumpable() {
            eprintln!("airflow-worker: cannot set PR_SET_DUMPABLE=0: {err}");
        }
        let legacy_reason = detect_legacy_reason();
        if legacy_reason.is_none()
            && let Err(err) = sys::make_child_subreaper()
        {
            eprintln!("airflow-worker: cannot set PR_SET_CHILD_SUBREAPER: {err}");
        }
        let zygote_config = ZygoteConfig::from_env(concurrency)?;
        let container_mode = zygote_config.container_mode;
        Ok(Self {
            config: Arc::new(SupervisorConfig::new(container_mode)),
            zygote: Arc::new(Zygote::new(zygote_config)),
            sequence: AtomicU64::new(1),
            legacy_reason,
            shutting_down: AtomicBool::new(false),
        })
    }

    pub fn legacy_reason(&self) -> Option<&str> {
        self.legacy_reason.as_deref()
    }

    pub fn legacy_bridge_required(&self) -> bool {
        self.legacy_reason.is_some()
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    /// Warm shutdown: stop taking work, keep running tasks and their zygote alive.
    pub fn begin_shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
    }

    /// Cold shutdown: also stop the zygotes and kill their running tasks.
    pub fn shutdown(&self) {
        self.begin_shutdown();
        self.zygote.shutdown();
    }

    /// `on_started` runs once the server accepted `/run`, before the task child starts: the
    /// Celery STARTED result must not exist for a delivery the server rejected.
    pub fn run_task(
        &self,
        workload: &Value,
        on_started: &mut dyn FnMut(u32),
        revoked: &dyn Fn() -> bool,
    ) -> Result<i32, TaskRunError> {
        let ti = workload
            .get("ti")
            .cloned()
            .ok_or_else(|| TaskRunError::ack("workload has no ti"))?;
        let ti_id = ti
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| TaskRunError::ack("workload ti has no id"))?
            .to_string();
        let token = workload
            .get("token")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let dag_rel_path = workload
            .get("dag_rel_path")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let bundle_info = workload.get("bundle_info").cloned().unwrap_or_else(
            || json!({"name": "dags-folder", "version": null, "version_data": null}),
        );
        let log_path = workload
            .get("log_path")
            .and_then(Value::as_str)
            .map(str::to_string);
        let sentry_integration = workload
            .get("sentry_integration")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();

        let masker = Arc::new(Mutex::new(Masker::from_config()));
        let log = Arc::new(
            TaskLog::open(ti_id.clone(), log_path.as_deref(), Arc::clone(&masker))
                .map_err(|err| TaskRunError::requeue(format!("cannot open the task log: {err}")))?,
        );
        let api = Arc::new(
            ApiClient::from_env(token, self.config.container_mode)
                .map_err(TaskRunError::requeue)?,
        );
        let mut fork_pair = None;
        let mut last_error = String::new();
        for attempt in 0..2 {
            let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
            let channels = TaskChannels::create(
                self.zygote.socket_root(),
                sequence,
                self.zygote.container_mode(),
            )
            .map_err(TaskRunError::requeue)?;
            let (transport, endpoints) = channels.endpoints();
            match self.zygote.fork_task(transport, &endpoints) {
                Ok(fork) => {
                    let pid = fork.pid;
                    match channels.accept(Duration::from_secs(15), Some(pid)) {
                        Ok(streams) => {
                            // Drop the listeners and unlink this attempt's sockets before the task
                            // runs; a late fork from a retired generation cannot connect here.
                            drop(channels);
                            fork_pair = Some((fork, streams));
                            break;
                        }
                        Err(err) => {
                            let _ = fork.generation.signal_child(pid, SIGKILL);
                            let _ = fork
                                .generation
                                .wait_exit_event(pid, Some(Duration::from_secs(1)));
                            fork.generation.mark_task_finished(pid);
                            drop(channels);
                            return Err(TaskRunError::requeue(err));
                        }
                    }
                }
                Err(err) => {
                    // Remove this attempt's socket directory before retrying with a fresh one.
                    drop(channels);
                    last_error = err;
                    if attempt == 0 {
                        continue;
                    }
                }
            }
        }
        let Some((fork, streams)) = fork_pair else {
            return Err(TaskRunError::requeue(last_error));
        };
        let TaskFork {
            pid,
            generation,
            hostname,
            unixname,
            pidfd,
        } = fork;
        let mut guard = TaskGuard {
            pid,
            generation: Arc::clone(&generation),
            armed: true,
        };
        let [mut request_stream, stdout_stream, stderr_stream, log_stream] = streams;

        let shared = Arc::new(TaskShared {
            ti_id,
            api,
            masker,
            log,
            hostname,
            unixname,
            pid,
            config: Arc::clone(&self.config),
            lifecycle: Mutex::new(Lifecycle::default()),
            exit_code: std::sync::atomic::AtomicI32::new(1),
        });
        let mut monitor = Monitor {
            shared: Arc::clone(&shared),
            generation: Arc::clone(&generation),
            pidfd,
            io: None,
            exit_code: None,
            process_exit_at: None,
            logged_exit: false,
        };

        // The scheduler took the attempt back before it started (`revoke_task`).
        if revoked() {
            monitor.kill(SIGKILL, false, Duration::from_secs(5), Some(SIGKILL));
            if monitor.exit_code.is_some() {
                guard.disarm();
            }
            return Err(TaskRunError::ignore("the task was revoked".to_string()));
        }
        let run_response = shared.api.request(
            Method::PATCH,
            &["task-instances", &shared.ti_id, "run"],
            &[],
            Some(&json!({
                "state": "running",
                "hostname": shared.hostname,
                "unixname": shared.unixname,
                "pid": pid,
                "start_date": iso_now(),
            })),
            true,
        );
        let mut start_rejected_as_cleared = false;
        match run_response {
            Ok(response) if response.success() => {
                on_started(pid);
                // The task must not start on an empty context; 3.4.1 fails the attempt.
                let context = match start_context(&response.body) {
                    Ok(context) => context,
                    Err(err) => {
                        monitor.kill(SIGKILL, false, Duration::from_secs(5), Some(SIGKILL));
                        if monitor.exit_code.is_some() {
                            guard.disarm();
                        }
                        return Err(TaskRunError::ack(format!(
                            "invalid task start response: {err}"
                        )));
                    }
                };
                let should_retry = context
                    .get("should_retry")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                {
                    let mut lifecycle = shared.lifecycle.lock().expect("lifecycle");
                    lifecycle.should_retry = should_retry;
                    lifecycle.last_successful_heartbeat = Some(Instant::now());
                }
                let start_date = context
                    .get("start_date")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(iso_now);
                let startup = json!({
                    "ti": ti,
                    "dag_rel_path": dag_rel_path,
                    "bundle_info": bundle_info,
                    "start_date": start_date,
                    "ti_context": context,
                    "sentry_integration": sentry_integration,
                    "type": "StartupDetails",
                });
                let frame = encode_response_frame(0, Some(&startup), None);
                if let Err(err) = request_stream
                    .write_all(&frame)
                    .and_then(|()| request_stream.flush())
                {
                    eprintln!("airflow-worker: cannot send StartupDetails to task child: {err}");
                }
            }
            Ok(response) => {
                monitor.kill(SIGKILL, false, Duration::from_secs(5), Some(SIGKILL));
                if response.status == 409 {
                    let detail = response.json().and_then(|body| body.get("detail").cloned());
                    let reason = detail
                        .as_ref()
                        .and_then(|detail| detail.get("reason"))
                        .and_then(Value::as_str);
                    let previous = detail
                        .as_ref()
                        .and_then(|detail| detail.get("previous_state"))
                        .and_then(Value::as_str);
                    if reason == Some("invalid_state") && previous == Some("restarting") {
                        start_rejected_as_cleared = true;
                        shared.log.supervisor_event(
                            "info",
                            "Server rejected task start because the task was cleared. Task process stopped.",
                            &[],
                        );
                        let mut lifecycle = shared.lifecycle.lock().expect("lifecycle");
                        lifecycle.terminal_state = Some("server_terminated".to_string());
                        lifecycle.pending_terminal_msg = None;
                    } else if reason == Some("running_elsewhere")
                        || (reason == Some("invalid_state") && previous == Some("running"))
                    {
                        if monitor.exit_code.is_some() {
                            guard.disarm();
                        }
                        // Celery's `Ignore`: the attempt is already owned elsewhere.
                        return Err(TaskRunError::ignore(format!(
                            "Task instance {} is already running",
                            shared.ti_id
                        )));
                    } else {
                        if monitor.exit_code.is_some() {
                            guard.disarm();
                        }
                        return Err(TaskRunError::ack(format!(
                            "task start rejected with HTTP {}",
                            response.status
                        )));
                    }
                } else {
                    if monitor.exit_code.is_some() {
                        guard.disarm();
                    }
                    let message = format!("task start failed with HTTP {}", response.status);
                    return Err(if response.status >= 500 {
                        TaskRunError::Requeue(message)
                    } else {
                        TaskRunError::Ack(message)
                    });
                }
            }
            Err(err) => {
                monitor.kill(SIGKILL, false, Duration::from_secs(5), Some(SIGKILL));
                if monitor.exit_code.is_some() {
                    guard.disarm();
                }
                return Err(TaskRunError::requeue(format!(
                    "cannot register task start: {err}"
                )));
            }
        }
        if monitor.exit_code.is_some() {
            guard.disarm();
        }

        let io = Arc::new(IoSignal::new(4));
        monitor.io = Some(Arc::clone(&io));
        let handles = spawn_io(
            Arc::clone(&shared),
            Arc::clone(&io),
            request_stream,
            stdout_stream,
            stderr_stream,
            log_stream,
        );

        if !start_rejected_as_cleared {
            monitor.run();
        }
        drain_io(&shared, &io, &mut monitor, handles);
        let confirmed_exit = monitor.exit_code.is_some();
        if !confirmed_exit {
            monitor.exit_code = Some(1);
        } else {
            guard.disarm();
        }
        let result = shared.update_task_state_if_needed();
        if let Err(err) = result {
            return Err(TaskRunError::ack(format!(
                "cannot report task terminal state: {err}"
            )));
        }
        Ok(monitor.exit_code.unwrap_or(1))
    }
}

struct TaskGuard {
    pid: u32,
    generation: Arc<Generation>,
    armed: bool,
}

impl TaskGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.generation.signal_child(self.pid, SIGKILL);
            let _ = self
                .generation
                .wait_exit_event(self.pid, Some(Duration::from_secs(1)));
            self.generation.mark_task_finished(self.pid);
        }
    }
}

#[derive(Default)]
pub struct Lifecycle {
    pub terminal_state: Option<String>,
    pub pending_terminal_msg: Option<Value>,
    pub rendered_map_index: Option<String>,
    pub execution_timeout_secs: Option<f64>,
    pub execution_timeout_enforce_at: Option<Instant>,
    pub task_end_time: Option<Instant>,
    pub should_retry: bool,
    pub failed_heartbeats: u32,
    pub last_successful_heartbeat: Option<Instant>,
    pub last_heartbeat_attempt: Option<Instant>,
    pub terminal_accepted: bool,
}

pub struct TaskShared {
    pub ti_id: String,
    pub api: Arc<ApiClient>,
    pub masker: Arc<Mutex<Masker>>,
    pub log: Arc<TaskLog>,
    pub hostname: String,
    pub unixname: String,
    pub pid: u32,
    pub config: Arc<SupervisorConfig>,
    pub lifecycle: Mutex<Lifecycle>,
    exit_code: std::sync::atomic::AtomicI32,
}

/// The `TIRunContext` of an accepted task start.
fn start_context(body: &[u8]) -> Result<Value, serde_json::Error> {
    serde_json::from_slice(body)
}

const STATES_SENT_DIRECTLY: [&str; 5] = [
    "deferred",
    "awaiting_input",
    "up_for_reschedule",
    "up_for_retry",
    "success",
];

fn rendered_from(msg: &Value) -> Option<String> {
    msg.get("rendered_map_index")
        .and_then(Value::as_str)
        .map(str::to_string)
}

impl TaskShared {
    pub fn set_execution_timeout(&self, timeout_seconds: f64) {
        if timeout_seconds <= 0.0 {
            return;
        }
        let mut lifecycle = self.lifecycle.lock().expect("lifecycle");
        lifecycle.execution_timeout_secs = Some(timeout_seconds);
        lifecycle.execution_timeout_enforce_at = Some(
            Instant::now()
                + Duration::from_secs_f64(
                    timeout_seconds + self.config.killed_task_cleanup_time_secs,
                ),
        );
    }

    pub fn handle_task_state(&self, msg: &Value) {
        let mut lifecycle = self.lifecycle.lock().expect("lifecycle");
        if lifecycle.terminal_state.as_deref() == Some("server_terminated") {
            return;
        }
        lifecycle.terminal_state = msg.get("state").and_then(Value::as_str).map(str::to_string);
        lifecycle.pending_terminal_msg = Some(msg.clone());
        lifecycle.task_end_time = Some(Instant::now());
        lifecycle.rendered_map_index = rendered_from(msg);
    }

    pub fn handle_finished_task(&self, msg: &Value) -> Result<(), Value> {
        {
            let mut lifecycle = self.lifecycle.lock().expect("lifecycle");
            lifecycle.task_end_time = Some(Instant::now());
            lifecycle.rendered_map_index = rendered_from(msg);
        }
        self.send_terminal_state_msg(msg)
    }

    pub fn handle_suspended_task(&self, msg: &Value) -> Result<(), Value> {
        {
            let mut lifecycle = self.lifecycle.lock().expect("lifecycle");
            lifecycle.rendered_map_index = rendered_from(msg);
        }
        self.send_terminal_state_msg(msg)
    }

    pub fn handle_reschedule_task(&self, msg: &Value) -> Result<(), Value> {
        self.send_terminal_state_msg(msg)
    }

    fn terminal_body(&self, msg: &Value, rendered_map_index: Option<&str>) -> Value {
        let kind = msg.get("type").and_then(Value::as_str).unwrap_or_default();
        let rendered =
            rendered_map_index.map_or(Value::Null, |value| Value::String(value.to_string()));
        match kind {
            "TaskState" => {
                let state = msg.get("state").cloned().unwrap_or(Value::Null);
                let end_date = msg
                    .get("end_date")
                    .filter(|value| !value.is_null())
                    .cloned()
                    .unwrap_or_else(|| Value::String(iso_now()));
                let mut body = Map::new();
                body.insert("state".to_string(), state);
                body.insert("end_date".to_string(), end_date);
                body.insert("rendered_map_index".to_string(), rendered);
                body.insert(
                    "retry_reason".to_string(),
                    msg.get("retry_reason").cloned().unwrap_or(Value::Null),
                );
                if let Some(decision) = msg.get("loop_decision").filter(|value| !value.is_null()) {
                    body.insert("loop_decision".to_string(), decision.clone());
                }
                Value::Object(body)
            }
            "RetryTask" => json!({
                "state": "up_for_retry",
                "end_date": msg.get("end_date").cloned().unwrap_or_else(|| Value::String(iso_now())),
                "rendered_map_index": rendered,
                "retry_delay_seconds": msg.get("retry_delay_seconds").cloned().unwrap_or(Value::Null),
                "retry_reason": msg.get("retry_reason").cloned().unwrap_or(Value::Null),
            }),
            "SucceedTask" => json!({
                "state": "success",
                "end_date": msg.get("end_date").cloned().unwrap_or_else(|| Value::String(iso_now())),
                "task_outlets": msg.get("task_outlets").cloned().unwrap_or(Value::Null),
                "outlet_events": msg.get("outlet_events").cloned().unwrap_or(Value::Null),
                "rendered_map_index": rendered,
                "loop_decision": msg.get("loop_decision").cloned().unwrap_or(Value::Null),
            }),
            "DeferTask" | "AwaitInputTask" | "RescheduleTask" => {
                let state = match kind {
                    "DeferTask" => "deferred",
                    "AwaitInputTask" => "awaiting_input",
                    _ => "up_for_reschedule",
                };
                let mut body = msg.clone();
                if let Value::Object(map) = &mut body {
                    map.shift_remove("type");
                    map.insert("state".to_string(), Value::String(state.to_string()));
                }
                body
            }
            _ => msg.clone(),
        }
    }

    pub fn send_terminal_state_msg(&self, msg: &Value) -> Result<(), Value> {
        let kind = msg.get("type").and_then(Value::as_str).unwrap_or_default();
        let state = match kind {
            "TaskState" => msg
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("failed")
                .to_string(),
            "RetryTask" => "up_for_retry".to_string(),
            "SucceedTask" => "success".to_string(),
            "DeferTask" => "deferred".to_string(),
            "AwaitInputTask" => "awaiting_input".to_string(),
            "RescheduleTask" => "up_for_reschedule".to_string(),
            _ => "failed".to_string(),
        };
        let rendered = {
            let mut lifecycle = self.lifecycle.lock().expect("lifecycle");
            if lifecycle.terminal_state.as_deref() == Some("server_terminated") {
                return Ok(());
            }
            lifecycle.terminal_state = Some(state);
            lifecycle.pending_terminal_msg = Some(msg.clone());
            lifecycle.rendered_map_index.clone()
        };
        let body = self.terminal_body(msg, rendered.as_deref());
        match self.api.request(
            Method::PATCH,
            &["task-instances", &self.ti_id, "state"],
            &[],
            Some(&body),
            true,
        ) {
            Ok(response) if response.success() => {
                let mut lifecycle = self.lifecycle.lock().expect("lifecycle");
                lifecycle.pending_terminal_msg = None;
                lifecycle.terminal_accepted = true;
                Ok(())
            }
            Ok(response) if response.status == 409 => {
                let mut lifecycle = self.lifecycle.lock().expect("lifecycle");
                lifecycle.terminal_state = Some("server_terminated".to_string());
                lifecycle.pending_terminal_msg = None;
                drop(lifecycle);
                self.log.supervisor_event(
                    "info",
                    "Server rejected task outcome with a conflict. Discarding task outcome.",
                    &[],
                );
                Ok(())
            }
            Ok(response) => Err(api_error_body(Some(response.status), Some(&response))),
            Err(err) => Err(transport_error_body(&err)),
        }
    }

    fn finish_body(
        &self,
        state: &str,
        end_date: String,
        rendered: Option<&str>,
        pid: Option<u32>,
    ) -> Value {
        let mut body = Map::new();
        body.insert("state".to_string(), Value::String(state.to_string()));
        body.insert("end_date".to_string(), Value::String(end_date));
        body.insert(
            "rendered_map_index".to_string(),
            rendered.map_or(Value::Null, |value| Value::String(value.to_string())),
        );
        if state == "server_terminated" {
            body.insert("hostname".to_string(), Value::String(self.hostname.clone()));
            body.insert("pid".to_string(), Value::from(pid.unwrap_or(self.pid)));
        }
        Value::Object(body)
    }

    pub(crate) fn final_state(
        &self,
        exit_code: i32,
        terminal_state: Option<&str>,
        should_retry: bool,
    ) -> String {
        if matches!(
            terminal_state,
            Some("server_terminated") | Some("up_for_retry")
        ) {
            return terminal_state.unwrap_or("failed").to_string();
        }
        if exit_code == 0 {
            return terminal_state.unwrap_or("success").to_string();
        }
        if should_retry {
            return "up_for_retry".to_string();
        }
        "failed".to_string()
    }

    pub fn update_task_state_if_needed(&self) -> Result<(), Value> {
        let (terminal, pending, rendered, should_retry, exit_code) = {
            let lifecycle = self.lifecycle.lock().expect("lifecycle");
            (
                lifecycle.terminal_state.clone(),
                lifecycle.pending_terminal_msg.clone(),
                lifecycle.rendered_map_index.clone(),
                lifecycle.should_retry,
                self.last_exit_code(),
            )
        };
        if terminal.as_deref() != Some("server_terminated")
            && let Some(msg) = pending
        {
            let kind = msg.get("type").and_then(Value::as_str).unwrap_or_default();
            if kind == "TaskState" || kind == "RetryTask" {
                self.send_terminal_state_msg(&msg)?;
            } else if let Err(err) = self.send_terminal_state_msg(&msg) {
                eprintln!(
                    "airflow-worker: recovery retry of terminal-state API call failed: {err}"
                );
            }
            let terminal_now = self
                .lifecycle
                .lock()
                .expect("lifecycle")
                .terminal_state
                .clone();
            if terminal_now.as_deref() != Some("server_terminated") {
                return Ok(());
            }
        }
        let terminal = self
            .lifecycle
            .lock()
            .expect("lifecycle")
            .terminal_state
            .clone();
        if terminal.as_deref() == Some("server_terminated") {
            self.lifecycle
                .lock()
                .expect("lifecycle")
                .pending_terminal_msg = None;
            let body = self.finish_body("server_terminated", iso_now(), rendered.as_deref(), None);
            match self.api.request(
                Method::PATCH,
                &["task-instances", &self.ti_id, "state"],
                &[],
                Some(&body),
                true,
            ) {
                Ok(response)
                    if response.success() || matches!(response.status, 404 | 409 | 410) =>
                {
                    return Ok(());
                }
                Ok(response) => return Err(api_error_body(Some(response.status), Some(&response))),
                Err(err) => return Err(transport_error_body(&err)),
            }
        }
        if self.lifecycle.lock().expect("lifecycle").terminal_accepted {
            // A terminal state already accepted by the server (success/defer/await-input/retry/
            // reschedule) is final even if the process later exits with an unknown/abnormal code.
            return Ok(());
        }
        let final_state = self.final_state(exit_code, terminal.as_deref(), should_retry);
        if !STATES_SENT_DIRECTLY.contains(&final_state.as_str()) {
            let body = self.finish_body(&final_state, iso_now(), rendered.as_deref(), None);
            match self.api.request(
                Method::PATCH,
                &["task-instances", &self.ti_id, "state"],
                &[],
                Some(&body),
                true,
            ) {
                Ok(response) if response.success() => {}
                Ok(response) => return Err(api_error_body(Some(response.status), Some(&response))),
                Err(err) => return Err(transport_error_body(&err)),
            }
        }
        Ok(())
    }

    fn last_exit_code(&self) -> i32 {
        // Set by the monitor thread through this atomic-free side channel: exit_code is read
        // from the `Lifecycle` only after the monitor sets it in `update_task_state_if_needed`.
        self.exit_code.load(Ordering::Relaxed)
    }

    pub fn heartbeat_allowed(&self) -> bool {
        let lifecycle = self.lifecycle.lock().expect("lifecycle");
        lifecycle.terminal_state.as_deref() != Some("server_terminated")
            && !(lifecycle.terminal_state.is_some() && lifecycle.pending_terminal_msg.is_none())
    }

    pub fn heartbeat_due(&self, now: Instant) -> bool {
        if !self.heartbeat_allowed() {
            return false;
        }
        let lifecycle = self.lifecycle.lock().expect("lifecycle");
        lifecycle.last_heartbeat_attempt.is_none_or(|attempt| {
            now.duration_since(attempt).as_secs_f64() >= self.config.min_heartbeat_interval_secs
        })
    }

    pub fn next_heartbeat_due(&self) -> Option<Instant> {
        if !self.heartbeat_allowed() {
            return None;
        }
        let lifecycle = self.lifecycle.lock().expect("lifecycle");
        match lifecycle.last_heartbeat_attempt {
            Some(attempt) => {
                Some(attempt + Duration::from_secs_f64(self.config.min_heartbeat_interval_secs))
            }
            None => Some(Instant::now()),
        }
    }
}

impl TaskShared {
    fn set_exit_code(&self, code: i32) {
        self.exit_code.store(code, Ordering::Relaxed);
    }
}

struct Monitor {
    shared: Arc<TaskShared>,
    generation: Arc<Generation>,
    pidfd: Option<OwnedFd>,
    io: Option<Arc<IoSignal>>,
    exit_code: Option<i32>,
    process_exit_at: Option<Instant>,
    logged_exit: bool,
}

impl Monitor {
    fn record_exit(&mut self, code: i32, expected_signal: Option<i32>) {
        if self.exit_code.is_some() {
            return;
        }
        self.exit_code = Some(code);
        self.process_exit_at = Some(Instant::now());
        self.shared.set_exit_code(code);
        self.generation.mark_task_finished(self.shared.pid);
        if self.logged_exit {
            return;
        }
        self.logged_exit = true;
        if expected_signal.is_some_and(|signal| code == -signal) {
            return;
        }
        if code == -libc::SIGSEGV {
            self.shared.log.supervisor_event(
                "critical",
                "Received SIGSEGV: the task process crashed with a segmentation violation.",
                &[],
            );
        } else if code < 0 {
            let signal = -code;
            let name = sys::signal_name(signal);
            let mut message = "Process terminated by signal.".to_string();
            let level = if signal == SIGKILL {
                message.push_str(" Likely out of memory error (OOM).");
                "critical"
            } else {
                "error"
            };
            message.push_str(" For more information, see https://airflow.apache.org/docs/apache-airflow/stable/troubleshooting.html#process-terminated-by-signal.");
            self.shared.log.supervisor_event(
                level,
                &message,
                &[("signal", json!(code)), ("signal_name", json!(name))],
            );
        } else if code != 0 {
            self.shared.log.supervisor_event(
                "warning",
                "Process exited abnormally",
                &[("exit_code", json!(code))],
            );
        }
    }

    fn independent_end(&self) -> bool {
        if !self.generation.container_mode() {
            if let Some(pidfd) = &self.pidfd {
                return sys::wait_pidfd(pidfd, Duration::ZERO) || !sys::pid_alive(self.shared.pid);
            }
            if !sys::pid_alive(self.shared.pid) {
                return true;
            }
        }
        self.io.as_ref().is_some_and(|io| io.all_done())
    }

    fn wait_for_exit(
        &mut self,
        timeout: Option<Duration>,
        expected_signal: Option<i32>,
    ) -> Option<i32> {
        if let Some(code) = self.exit_code {
            return Some(code);
        }
        let pid = self.shared.pid;
        if let Some(code) = self.generation.try_take_exit(pid) {
            self.record_exit(code, expected_signal);
            return Some(code);
        }
        let independent = self.generation.is_retired() || !self.generation.is_alive();
        if !independent {
            if let Some(code) = self.generation.wait_exit_event(pid, timeout) {
                self.record_exit(code, expected_signal);
                return Some(code);
            }
            return None;
        }
        let deadline = timeout.map(|limit| Instant::now() + limit);
        loop {
            if let Some(code) = self.generation.try_take_exit(pid) {
                self.record_exit(code, expected_signal);
                return Some(code);
            }
            if let sys::WaitResult::Exited(code) = sys::waitpid_nohang(pid) {
                self.generation.mark_task_finished(pid);
                self.record_exit(code, expected_signal);
                return Some(code);
            }
            if self.independent_end() {
                if let Some(code) = self.generation.try_take_exit(pid) {
                    self.record_exit(code, expected_signal);
                    return Some(code);
                }
                // Let the reaper/zygote deliver the real exit code briefly before treating the
                // unknown end as abnormal; a hung zygote must not extend this past the budget.
                if let Some(code) = self
                    .generation
                    .wait_exit_event_any(pid, Duration::from_millis(500))
                {
                    self.record_exit(code, expected_signal);
                    return Some(code);
                }
                if let Some(code) = self.generation.try_take_exit(pid) {
                    self.record_exit(code, expected_signal);
                    return Some(code);
                }
                self.generation.mark_task_finished(pid);
                // No real exit status is available after the zygote is gone; treat it as abnormal.
                self.record_exit(1, expected_signal);
                return Some(1);
            }
            let remaining = match deadline {
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return None;
                    }
                    deadline - now
                }
                None => Duration::from_secs(3600),
            };
            let slice = remaining.min(Duration::from_millis(100));
            if let Some(pidfd) = &self.pidfd {
                let _ = sys::wait_pidfd(pidfd, slice);
            } else if let Some(io) = &self.io {
                let _ = io.wait(slice);
            } else {
                thread::sleep(slice.min(Duration::from_millis(10)));
            }
        }
    }

    fn kill(&mut self, signal: i32, force: bool, escalation: Duration, expected: Option<i32>) {
        if self.exit_code.is_some() {
            return;
        }
        let path: Vec<i32> = if force {
            match signal {
                SIGINT => vec![SIGINT, SIGTERM, SIGKILL],
                SIGTERM => vec![SIGTERM, SIGKILL],
                SIGKILL => vec![SIGKILL],
                other => vec![other],
            }
        } else {
            vec![signal]
        };
        for sig in path {
            let _ = self.generation.signal_child(self.shared.pid, sig);
            if self
                .wait_for_exit(Some(escalation), expected.or(Some(sig)))
                .is_some()
            {
                return;
            }
            if sig != SIGKILL {
                eprintln!(
                    "airflow-worker: task process {} did not terminate in time; escalating",
                    self.shared.pid
                );
            }
        }
        eprintln!(
            "airflow-worker: failed to terminate task process {}",
            self.shared.pid
        );
    }

    fn run(&mut self) {
        let shared = Arc::clone(&self.shared);
        let config = Arc::clone(&shared.config);
        while self.exit_code.is_none() {
            // Check an already-finished child before sending a heartbeat (fast tasks must not
            // produce a trailing heartbeat).
            if self.wait_for_exit(Some(Duration::ZERO), None).is_some() {
                break;
            }
            let now = Instant::now();
            if shared.heartbeat_due(now) {
                self.send_heartbeat();
                if self.exit_code.is_some() {
                    break;
                }
            }
            let now = Instant::now();
            let (task_end, enforce_at, timeout_seconds, terminal) = {
                let lifecycle = shared.lifecycle.lock().expect("lifecycle");
                (
                    lifecycle.task_end_time,
                    lifecycle.execution_timeout_enforce_at,
                    lifecycle.execution_timeout_secs,
                    lifecycle.terminal_state.clone(),
                )
            };
            if let Some(task_end) = task_end
                && now.duration_since(task_end).as_secs_f64() > config.task_success_overtime_secs
            {
                shared.log.supervisor_event(
                    "warning",
                    "Task success overtime reached; terminating process. Modify `task_success_overtime` setting in [core] section of Airflow configuration to change this limit.",
                    &[],
                );
                let escalate = Duration::from_secs(5);
                self.kill(SIGTERM, true, escalate, None);
                if self.exit_code.is_some() {
                    break;
                }
            }
            if terminal.is_none()
                && let Some(enforce_at) = enforce_at
                && now >= enforce_at
            {
                {
                    let mut lifecycle = shared.lifecycle.lock().expect("lifecycle");
                    lifecycle.execution_timeout_enforce_at = None;
                }
                shared.log.supervisor_event(
                    "error",
                    "Task did not stop before execution_timeout elapsed; terminating process",
                    &[
                        ("timeout_seconds", json!(timeout_seconds)),
                        (
                            "grace_period_seconds",
                            json!(config.killed_task_cleanup_time_secs),
                        ),
                    ],
                );
                let escalate = Duration::from_secs_f64(config.killed_task_cleanup_time_secs);
                self.kill(SIGTERM, true, escalate, None);
                if self.exit_code.is_some() {
                    break;
                }
            }
            let mut wait = Duration::from_millis(100);
            if let Some(due) = shared.next_heartbeat_due() {
                wait = wait.min(due.saturating_duration_since(Instant::now()));
            }
            {
                let lifecycle = shared.lifecycle.lock().expect("lifecycle");
                if let Some(last_success) = lifecycle.last_successful_heartbeat {
                    let elapsed = now.duration_since(last_success).as_secs_f64();
                    let remaining = (config.heartbeat_timeout_secs - elapsed * 0.75).max(0.0);
                    wait = wait.min(Duration::from_secs_f64(remaining));
                }
            }
            if let Some(enforce_at) = enforce_at {
                wait = wait.min(enforce_at.saturating_duration_since(Instant::now()));
            }
            if let Some(task_end) = task_end {
                let due = task_end + Duration::from_secs_f64(config.task_success_overtime_secs);
                wait = wait.min(due.saturating_duration_since(Instant::now()));
            }
            let wait = wait.max(Duration::from_millis(1));
            if self.wait_for_exit(Some(wait), None).is_some() {
                break;
            }
        }
    }

    fn send_heartbeat(&mut self) {
        let shared = Arc::clone(&self.shared);
        let now = Instant::now();
        {
            let mut lifecycle = shared.lifecycle.lock().expect("lifecycle");
            lifecycle.last_heartbeat_attempt = Some(now);
        }
        let body = json!({"pid": shared.pid, "hostname": shared.hostname});
        let response = shared.api.request(
            Method::PUT,
            &["task-instances", &shared.ti_id, "heartbeat"],
            &[],
            Some(&body),
            false,
        );
        match response {
            Ok(response) if response.success() => {
                let mut lifecycle = shared.lifecycle.lock().expect("lifecycle");
                lifecycle.last_successful_heartbeat = Some(Instant::now());
                lifecycle.failed_heartbeats = 0;
            }
            Ok(response) if matches!(response.status, 404 | 409 | 410) => {
                shared.log.supervisor_event(
                    "error",
                    "Server indicated the task shouldn't be running anymore. Terminating process",
                    &[("detail", response.json().unwrap_or(Value::Null))],
                );
                {
                    let mut lifecycle = shared.lifecycle.lock().expect("lifecycle");
                    lifecycle.terminal_state = Some("server_terminated".to_string());
                    lifecycle.pending_terminal_msg = None;
                }
                let escalate = Duration::from_secs_f64(shared.config.killed_task_cleanup_time_secs);
                self.kill(SIGTERM, true, escalate, None);
                shared.log.supervisor_event("error", "Task killed!", &[]);
            }
            other => {
                let message = match &other {
                    Ok(response) => format!("HTTP status {}", response.status),
                    Err(err) => err.clone(),
                };
                let failed = {
                    let mut lifecycle = shared.lifecycle.lock().expect("lifecycle");
                    lifecycle.failed_heartbeats += 1;
                    lifecycle.failed_heartbeats
                };
                eprintln!(
                    "airflow-worker: failed to send heartbeat ({failed}/{}): {message}",
                    shared.config.max_failed_heartbeats
                );
                if failed >= shared.config.max_failed_heartbeats {
                    eprintln!("airflow-worker: too many failed heartbeats; terminating process");
                    self.kill(SIGTERM, true, Duration::from_secs(5), None);
                }
            }
        }
    }
}

struct IoSignal {
    pending: AtomicUsize,
    stop: AtomicBool,
    mutex: Mutex<()>,
    cond: Condvar,
    dynamic: Mutex<Vec<JoinHandle<()>>>,
}

impl IoSignal {
    fn new(count: usize) -> Arc<Self> {
        Arc::new(Self {
            pending: AtomicUsize::new(count),
            stop: AtomicBool::new(false),
            mutex: Mutex::new(()),
            cond: Condvar::new(),
            dynamic: Mutex::new(Vec::new()),
        })
    }

    fn add_stream(&self) {
        self.pending.fetch_add(1, Ordering::AcqRel);
    }

    fn add_dynamic(&self, handle: JoinHandle<()>) {
        self.dynamic.lock().expect("io dynamic").push(handle);
    }

    fn mark_done(&self) {
        self.pending.fetch_sub(1, Ordering::AcqRel);
        let _guard = self.mutex.lock().expect("io lock");
        self.cond.notify_all();
    }

    fn all_done(&self) -> bool {
        self.pending.load(Ordering::Acquire) == 0
    }

    fn wait(&self, timeout: Duration) -> bool {
        if self.all_done() {
            return true;
        }
        let guard = self.mutex.lock().expect("io lock");
        let _ = self.cond.wait_timeout(guard, timeout);
        self.all_done()
    }
}

fn spawn_io(
    shared: Arc<TaskShared>,
    io: Arc<IoSignal>,
    request_stream: ChannelStream,
    stdout_stream: ChannelStream,
    stderr_stream: ChannelStream,
    log_stream: ChannelStream,
) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::with_capacity(4);
    {
        let shared = Arc::clone(&shared);
        let io = Arc::clone(&io);
        handles.push(thread::spawn(move || {
            let _ = request_stream.set_read_timeout(Some(Duration::from_millis(100)));
            let mut writer = match request_stream.try_clone() {
                Ok(stream) => stream,
                Err(_) => {
                    io.mark_done();
                    return;
                }
            };
            let mut reader = request_stream;
            let mut buffer = Vec::new();
            let mut chunk = vec![0u8; 16 * 1024];
            loop {
                loop {
                    if buffer.len() < 4 {
                        break;
                    }
                    let size =
                        u32::from_be_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;
                    let Some(total) = 4usize.checked_add(size) else {
                        eprintln!("airflow-worker: task request frame length overflows usize");
                        io.mark_done();
                        return;
                    };
                    if buffer.len() < total {
                        break;
                    }
                    let frame: Vec<u8> = buffer[4..total].to_vec();
                    buffer.drain(..total);
                    match decode_request_frame(&frame) {
                        Ok((id, body)) => {
                            if body.get("type").and_then(Value::as_str) == Some("ResendLoggingFD")
                                && writer.supports_fd()
                            {
                                if let Err(err) =
                                    handle_resend_logging_fd(&shared, &io, &writer, id)
                                {
                                    eprintln!("airflow-worker: cannot send logging fd: {err}");
                                    let error = transport_error_body(&err);
                                    let response = encode_response_frame(id, None, Some(&error));
                                    if writer
                                        .write_all(&response)
                                        .and_then(|()| writer.flush())
                                        .is_err()
                                    {
                                        io.mark_done();
                                        return;
                                    }
                                }
                                continue;
                            }
                            let reply = protocol::handle_request(&shared, &body);
                            let response = match reply {
                                Ok(Reply::Empty) => encode_response_frame(id, None, None),
                                Ok(Reply::Body(body)) => {
                                    encode_response_frame(id, Some(&body), None)
                                }
                                Err(error) => encode_response_frame(id, None, Some(&error)),
                            };
                            if writer
                                .write_all(&response)
                                .and_then(|()| writer.flush())
                                .is_err()
                            {
                                io.mark_done();
                                return;
                            }
                        }
                        Err(err) => {
                            eprintln!("airflow-worker: invalid task request frame: {err}");
                            let error = transport_error_body(&err);
                            let response = encode_response_frame(0, None, Some(&error));
                            let _ = writer.write_all(&response);
                        }
                    }
                }
                if io.stop.load(Ordering::Acquire) {
                    break;
                }
                match reader.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => buffer.extend_from_slice(&chunk[..n]),
                    Err(err)
                        if matches!(
                            err.kind(),
                            std::io::ErrorKind::WouldBlock
                                | std::io::ErrorKind::TimedOut
                                | std::io::ErrorKind::Interrupted
                        ) => {}
                    Err(_) => break,
                }
            }
            io.mark_done();
        }));
    }
    let stream_specs = [
        (stdout_stream, "task.stdout", "info"),
        (stderr_stream, "task.stderr", "error"),
    ];
    for (stream, logger, level) in stream_specs {
        let shared = Arc::clone(&shared);
        let io = Arc::clone(&io);
        handles.push(thread::spawn(move || {
            read_text_stream(&shared, &io, stream, logger, level);
        }));
    }
    {
        let shared = Arc::clone(&shared);
        let io = Arc::clone(&io);
        handles.push(thread::spawn(move || {
            read_log_channel(&shared, &io, log_stream);
        }));
    }
    handles
}

fn handle_resend_logging_fd(
    shared: &Arc<TaskShared>,
    io: &Arc<IoSignal>,
    writer: &ChannelStream,
    id: i64,
) -> Result<(), String> {
    let (supervisor_end, child_end) = sys::unix_socketpair()
        .map_err(|err| format!("cannot create a logging socketpair: {err}"))?;
    let child_fd = child_end.as_raw_fd();
    let body = json!({"type": "SentFDs", "fds": [child_fd]});
    let response = encode_response_frame(id, Some(&body), None);
    writer
        .send_with_fd(&response, child_fd)
        .map_err(|err| format!("cannot send the new logging fd: {err}"))?;
    drop(child_end);
    io.add_stream();
    let shared = Arc::clone(shared);
    let reader_io = Arc::clone(io);
    let handle = thread::spawn(move || {
        read_log_channel(&shared, &reader_io, ChannelStream::Unix(supervisor_end));
    });
    io.add_dynamic(handle);
    Ok(())
}

fn stream_loop(stream: &mut ChannelStream, io: &IoSignal, mut on_line: impl FnMut(&str)) {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
    let mut buffer = Vec::new();
    let mut scan_from = 0usize;
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        if io.stop.load(Ordering::Acquire) {
            break;
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                if !buffer.is_empty() {
                    let line = String::from_utf8_lossy(&buffer).into_owned();
                    on_line(&line);
                }
                break;
            }
            Ok(n) => {
                buffer.extend_from_slice(&chunk[..n]);
                loop {
                    let Some(offset) = buffer[scan_from..].iter().position(|byte| *byte == b'\n')
                    else {
                        scan_from = buffer.len();
                        break;
                    };
                    let position = scan_from + offset;
                    let line = String::from_utf8_lossy(&buffer[..position]).into_owned();
                    buffer.drain(..=position);
                    scan_from = 0;
                    on_line(&line);
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) => {}
            Err(_) => break,
        }
    }
    if io.stop.load(Ordering::Acquire) && !buffer.is_empty() {
        let line = String::from_utf8_lossy(&buffer).into_owned();
        on_line(&line);
    }
}

fn read_text_stream(
    shared: &TaskShared,
    io: &IoSignal,
    mut stream: ChannelStream,
    logger: &str,
    level: &str,
) {
    stream_loop(&mut stream, io, |line| {
        shared.log.write_stream_line(logger, level, line);
    });
    io.mark_done();
}

fn read_log_channel(shared: &TaskShared, io: &IoSignal, mut stream: ChannelStream) {
    stream_loop(&mut stream, io, |line| {
        shared.log.write_structured_line(line);
    });
    io.mark_done();
}

fn drain_io(
    shared: &TaskShared,
    io: &IoSignal,
    monitor: &mut Monitor,
    handles: Vec<JoinHandle<()>>,
) {
    let dead_line = monitor.process_exit_at.unwrap_or_else(Instant::now)
        + Duration::from_secs_f64(shared.config.socket_cleanup_timeout_secs);
    loop {
        if io.all_done() {
            break;
        }
        let now = Instant::now();
        if now >= dead_line {
            io.stop.store(true, Ordering::Release);
            break;
        }
        io.wait((dead_line - now).min(Duration::from_millis(100)));
    }
    for handle in handles {
        let _ = handle.join();
    }
    let dynamic: Vec<JoinHandle<()>> = std::mem::take(&mut *io.dynamic.lock().expect("io dynamic"));
    for handle in dynamic {
        let _ = handle.join();
    }
}

fn decode_request_frame(frame: &[u8]) -> Result<(i64, Value), String> {
    let value = msgpack::decode(frame)?;
    let msgpack::Value::Array(items) = value else {
        return Err("request frame is not an array".to_string());
    };
    let id = items.first().and_then(msgpack::Value::as_i64).unwrap_or(0);
    let body = match items.get(1) {
        Some(msgpack::Value::Nil) | None => Value::Null,
        Some(value) => value.to_json()?,
    };
    Ok((id, body))
}

fn encode_response_frame(id: i64, body: Option<&Value>, error: Option<&Value>) -> Vec<u8> {
    let frame = msgpack::Value::Array(vec![
        msgpack::Value::Int(id),
        body.map_or(msgpack::Value::Nil, msgpack::Value::from_json),
        error.map_or(msgpack::Value::Nil, msgpack::Value::from_json),
    ]);
    let encoded = msgpack::encode(&frame);
    let length = u32::try_from(encoded.len()).expect("task reply fits in u32");
    let mut out = Vec::with_capacity(4 + encoded.len());
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(&encoded);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_frames_are_length_prefixed_msgpack_arrays() {
        let frame =
            encode_response_frame(4, Some(&json!({"type": "OKResponse", "ok": true})), None);
        assert_eq!(&frame[..4], &(frame.len() as u32 - 4).to_be_bytes());
        let decoded = msgpack::decode(&frame[4..]).expect("decode");
        let msgpack::Value::Array(items) = decoded else {
            panic!("array");
        };
        assert_eq!(items[0], msgpack::Value::Int(4));
        assert_eq!(
            items[1].map_get("type").and_then(msgpack::Value::as_str),
            Some("OKResponse")
        );
        assert_eq!(items[2], msgpack::Value::Nil);
    }

    #[test]
    fn terminal_state_mapping_follows_the_sdk_decision_table() {
        let shared = Arc::new(TaskShared {
            ti_id: "ti".into(),
            api: Arc::new(ApiClient::from_env("t", true).expect("client")),
            masker: Arc::new(Mutex::new(Masker::default())),
            log: Arc::new(
                TaskLog::open("ti".into(), None, Arc::new(Mutex::new(Masker::default())))
                    .expect("log"),
            ),
            hostname: "h".into(),
            unixname: "u".into(),
            pid: 1,
            config: Arc::new(SupervisorConfig::new(true)),
            lifecycle: Mutex::new(Lifecycle::default()),
            exit_code: std::sync::atomic::AtomicI32::new(1),
        });
        assert_eq!(shared.final_state(0, None, false), "success");
        assert_eq!(shared.final_state(0, Some("failed"), false), "failed");
        assert_eq!(shared.final_state(1, None, false), "failed");
        assert_eq!(shared.final_state(1, None, true), "up_for_retry");
        assert_eq!(
            shared.final_state(-9, Some("server_terminated"), false),
            "server_terminated"
        );
        assert_eq!(
            shared.final_state(-9, Some("up_for_retry"), false),
            "up_for_retry"
        );
        assert_eq!(shared.final_state(0, Some("deferred"), false), "deferred");
        shared.handle_task_state(
            &json!({"type": "RetryTask", "state": "up_for_retry", "rendered_map_index": "2"}),
        );
        let lifecycle = shared.lifecycle.lock().expect("lifecycle");
        assert_eq!(lifecycle.terminal_state.as_deref(), Some("up_for_retry"));
        assert_eq!(lifecycle.rendered_map_index.as_deref(), Some("2"));
        assert!(lifecycle.pending_terminal_msg.is_some());
    }

    #[test]
    fn accepted_terminal_state_is_not_overwritten_by_an_unknown_exit_code() {
        let shared = Arc::new(TaskShared {
            ti_id: "ti".into(),
            api: Arc::new(ApiClient::from_env("t", true).expect("client")),
            masker: Arc::new(Mutex::new(Masker::default())),
            log: Arc::new(
                TaskLog::open("ti".into(), None, Arc::new(Mutex::new(Masker::default())))
                    .expect("log"),
            ),
            hostname: "h".into(),
            unixname: "u".into(),
            pid: 1,
            config: Arc::new(SupervisorConfig::new(true)),
            lifecycle: Mutex::new(Lifecycle::default()),
            exit_code: std::sync::atomic::AtomicI32::new(1),
        });
        {
            let mut lifecycle = shared.lifecycle.lock().expect("lifecycle");
            lifecycle.terminal_state = Some("success".to_string());
            lifecycle.terminal_accepted = true;
        }
        // With terminal_accepted, update_task_state_if_needed returns without contacting the API
        // (a failed request would error on the unreachable default URL).
        shared
            .update_task_state_if_needed()
            .expect("accepted terminal state must not send failed afterwards");
    }

    #[test]
    fn stream_loop_handles_a_line_larger_than_the_read_chunk() {
        let (mut writer, reader) = sys::unix_socketpair().expect("socketpair");
        let io = IoSignal::new(0);
        let huge = "x".repeat(2 * 1024 * 1024);
        let expected = huge.clone();
        let feeder = thread::spawn(move || {
            writer.write_all(huge.as_bytes()).expect("write huge line");
            writer
                .write_all(b"\nsecond\n")
                .expect("write trailing lines");
        });
        let mut lines = Vec::new();
        stream_loop(&mut ChannelStream::Unix(reader), &io, |line| {
            lines.push(line.to_string());
        });
        feeder.join().expect("feeder");
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0], expected);
        assert_eq!(lines[1], "second");
    }

    #[test]
    fn a_task_start_response_that_is_not_a_context_is_an_error() {
        assert!(start_context(br#"{"should_retry": true}"#).is_ok());
        assert!(start_context(b"").is_err());
        assert!(start_context(br#"{"should_re"#).is_err());
    }

    #[test]
    fn an_unreadable_xcom_count_is_an_error_not_zero() {
        let response = "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 0\r\n\
                        content-range: map_indexes many\r\n\r\n";
        let shared = Arc::new(TaskShared {
            ti_id: "ti".into(),
            api: Arc::new(crate::api::fake_api(vec![response.into()])),
            masker: Arc::new(Mutex::new(Masker::default())),
            log: Arc::new(
                TaskLog::open("ti".into(), None, Arc::new(Mutex::new(Masker::default())))
                    .expect("log"),
            ),
            hostname: "h".into(),
            unixname: "u".into(),
            pid: 1,
            config: Arc::new(SupervisorConfig::new(true)),
            lifecycle: Mutex::new(Lifecycle::default()),
            exit_code: std::sync::atomic::AtomicI32::new(0),
        });
        let message = json!({"type": "GetXComCount", "dag_id": "d", "run_id": "r",
                             "task_id": "t", "key": "k"});
        assert!(protocol::handle_request(&shared, &message).is_err());
    }
}
