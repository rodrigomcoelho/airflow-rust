//! Warm Python zygote generations for the Rust worker supervisor and the per-task fork protocol.
//!
//! Each generation is a separate Python process (or host-harness container fallback) that imports
//! Airflow's task runner once and forks task children. A failed fork retires that generation without
//! touching its running children: the retired process stays alive and its reader keeps draining exit
//! events until its last child finishes, then it is stopped. Every task is tied to the generation
//! that forked it.

use std::collections::{HashMap, HashSet};
use std::fs::DirBuilder;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::sys;

pub const ZYGOTE_SCRIPT: &str = include_str!("../../../scripts/worker_zygote.py");
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_FORK_TIMEOUT: Duration = Duration::from_secs(30);
const RETIRED_STOP_GRACE: Duration = Duration::from_secs(3);

/// Container fallback flags used by host harnesses (`RUST_WORKER_PYTHON` unset), matching the
/// one-off worker container the Python bridge used.
const CONTAINER_RUN: [&str; 10] = [
    "docker",
    "compose",
    "-p",
    "airflow-original",
    "-f",
    "compose.reference.yaml",
    "run",
    "--rm",
    "-T",
    "--no-deps",
];

#[derive(Debug, Clone)]
pub struct ZygoteConfig {
    pub command: Vec<String>,
    pub env: Vec<(String, String)>,
    pub idle_secs: f64,
    pub max_forks: usize,
    pub fork_timeout: Duration,
    pub kill_cleanup: Duration,
    pub socket_root: PathBuf,
    pub container_mode: bool,
}

impl ZygoteConfig {
    pub fn from_env(concurrency: usize) -> Result<Self, String> {
        let python = std::env::var("RUST_WORKER_PYTHON").ok();
        let container_mode = python.is_none();
        if container_mode && running_inside_container() {
            return Err(
                "container fallback TCP task channels are for host harnesses only; set RUST_WORKER_PYTHON inside the packaged worker"
                    .to_string(),
            );
        }
        let idle_secs = std::env::var("RUST_WORKER_ZYGOTE_IDLE_SECS")
            .ok()
            .and_then(|value| value.trim().parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value > 0.0)
            .unwrap_or(60.0);
        let max_tasks = std::env::var("RUST_WORKER_BRIDGE_MAX_TASKS")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(100);
        let max_forks = max_tasks.saturating_mul(concurrency.max(1));
        let fork_timeout = std::env::var("RUST_WORKER_ZYGOTE_FORK_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.trim().parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value > 0.0)
            .map(Duration::from_secs_f64)
            .unwrap_or(DEFAULT_FORK_TIMEOUT);
        let kill_cleanup_secs = airflow_config::get("core", "killed_task_cleanup_time")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value > 0.0)
            .unwrap_or(60.0);
        let kill_cleanup = Duration::from_secs_f64(kill_cleanup_secs);
        let socket_root = create_private_socket_root()?;
        let (command, env) = match python {
            Some(python) => (
                vec![python, "-c".to_string(), ZYGOTE_SCRIPT.to_string()],
                vec![
                    (
                        "RUST_WORKER_ZYGOTE_IDLE_SECS".to_string(),
                        idle_secs.to_string(),
                    ),
                    (
                        "RUST_WORKER_ZYGOTE_MAX_FORKS".to_string(),
                        max_forks.to_string(),
                    ),
                ],
            ),
            None => {
                let mut command: Vec<String> = CONTAINER_RUN
                    .iter()
                    .map(|value| value.to_string())
                    .collect();
                command.extend([
                    "-e".to_string(),
                    "USER=default".to_string(),
                    "-e".to_string(),
                    "LOGNAME=default".to_string(),
                    "-e".to_string(),
                    format!("RUST_WORKER_ZYGOTE_IDLE_SECS={idle_secs}"),
                    "-e".to_string(),
                    format!("RUST_WORKER_ZYGOTE_MAX_FORKS={max_forks}"),
                    "--entrypoint".to_string(),
                    "python".to_string(),
                    "airflow-worker".to_string(),
                    "-c".to_string(),
                    ZYGOTE_SCRIPT.to_string(),
                ]);
                (command, Vec::new())
            }
        };
        Ok(Self {
            command,
            env,
            idle_secs,
            max_forks,
            fork_timeout,
            kill_cleanup,
            socket_root,
            container_mode,
        })
    }
}

fn running_inside_container() -> bool {
    Path::new("/.dockerenv").exists() || Path::new("/run/.containerenv").exists()
}

fn create_private_socket_root() -> Result<PathBuf, String> {
    // Unix socket paths must stay under SUN_LEN; /tmp is short on both Linux and macOS.
    let temp = if Path::new("/tmp").is_dir() {
        PathBuf::from("/tmp")
    } else {
        std::env::temp_dir()
    };
    let uid = sys::effective_uid();
    for _ in 0..8 {
        let path = temp.join(format!(
            "airflow-worker-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let mut builder = DirBuilder::new();
        builder.mode(0o700);
        match builder.create(&path) {
            Ok(()) => {
                if let Err(err) = std::fs::set_permissions(&path, PermissionsExt::from_mode(0o700))
                {
                    let _ = std::fs::remove_dir_all(&path);
                    return Err(format!(
                        "cannot secure zygote socket folder {}: {err}",
                        path.display()
                    ));
                }
                let meta = match std::fs::symlink_metadata(&path) {
                    Ok(meta) => meta,
                    Err(err) => {
                        let _ = std::fs::remove_dir_all(&path);
                        return Err(format!(
                            "cannot inspect zygote socket folder {}: {err}",
                            path.display()
                        ));
                    }
                };
                if !meta.is_dir() || meta.uid() != uid || meta.permissions().mode() & 0o077 != 0 {
                    let _ = std::fs::remove_dir_all(&path);
                    return Err(format!(
                        "zygote socket folder {} is not a private 0700 directory",
                        path.display()
                    ));
                }
                return Ok(path);
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(format!(
                    "cannot create zygote socket folder {}: {err}",
                    path.display()
                ));
            }
        }
    }
    Err("cannot allocate a unique zygote socket folder".to_string())
}

fn task_tcp_bind_addr() -> Result<IpAddr, String> {
    #[cfg(target_os = "macos")]
    {
        Ok(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST))
    }
    #[cfg(target_os = "linux")]
    {
        if let Some(value) = std::env::var("RUST_WORKER_TCP_BIND")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
        {
            let ip: IpAddr = value
                .parse()
                .map_err(|err| format!("invalid RUST_WORKER_TCP_BIND '{value}': {err}"))?;
            if ip.is_unspecified() {
                return Err("RUST_WORKER_TCP_BIND cannot be an unspecified address".to_string());
            }
            return Ok(ip);
        }
        sys::docker_bridge_ipv4().map(IpAddr::V4).ok_or_else(|| {
            "cannot find the docker bridge address for TCP task channels".to_string()
        })
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        Err("TCP task channels are not supported on this platform".to_string())
    }
}

struct ForkAck {
    pid: u32,
    pidfd: Option<OwnedFd>,
}

pub struct TaskFork {
    pub pid: u32,
    pub generation: Arc<Generation>,
    pub hostname: String,
    pub unixname: String,
    pub pidfd: Option<OwnedFd>,
}

enum ReapTarget {
    Zygote(Arc<Generation>),
    Task(Arc<Generation>),
}

struct ReaperState {
    targets: HashMap<u32, ReapTarget>,
    early: HashMap<u32, (Instant, i32)>,
}

struct ReaperShared {
    state: Mutex<ReaperState>,
}

struct Reaper {
    shared: Arc<ReaperShared>,
    started: AtomicBool,
}

impl Reaper {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            shared: Arc::new(ReaperShared {
                state: Mutex::new(ReaperState {
                    targets: HashMap::new(),
                    early: HashMap::new(),
                }),
            }),
            started: AtomicBool::new(false),
        })
    }

    fn ensure_started(&self) {
        if self.started.swap(true, Ordering::SeqCst) {
            return;
        }
        let shared = Arc::clone(&self.shared);
        thread::spawn(move || reaper_loop(shared));
    }

    fn register_zygote(&self, pid: u32, generation: Arc<Generation>, request_started: Instant) {
        self.ensure_started();
        let early = {
            let mut state = self.shared.state.lock().expect("reaper state");
            match state.early.remove(&pid) {
                Some((at, code)) if at >= request_started => Some(code),
                _ => {
                    state
                        .targets
                        .insert(pid, ReapTarget::Zygote(generation.clone()));
                    None
                }
            }
        };
        if let Some(code) = early {
            generation.mark_zygote_dead(Some(code));
        }
    }

    fn register_task(&self, pid: u32, generation: Arc<Generation>, request_started: Instant) {
        let early = {
            let mut state = self.shared.state.lock().expect("reaper state");
            match state.early.remove(&pid) {
                Some((at, code)) if at >= request_started => Some(code),
                _ => {
                    state
                        .targets
                        .insert(pid, ReapTarget::Task(generation.clone()));
                    None
                }
            }
        };
        if let Some(code) = early {
            generation.deliver_exit(pid, code);
        }
    }

    fn unregister_task(&self, pid: u32) {
        let mut state = self.shared.state.lock().expect("reaper state");
        if matches!(state.targets.get(&pid), Some(ReapTarget::Task(_))) {
            state.targets.remove(&pid);
        }
    }
}

fn reaper_loop(shared: Arc<ReaperShared>) {
    loop {
        match sys::waitpid_any() {
            sys::AnyChild::Exited(pid, code) => {
                let target = {
                    let mut state = shared.state.lock().expect("reaper state");
                    match state.targets.remove(&pid) {
                        Some(target) => Some(target),
                        None => {
                            if state.early.len() >= 4096 {
                                state.early.clear();
                            }
                            state.early.insert(pid, (Instant::now(), code));
                            None
                        }
                    }
                };
                if let Some(target) = target {
                    match target {
                        ReapTarget::Zygote(generation) => {
                            generation.mark_zygote_dead(Some(code));
                        }
                        ReapTarget::Task(generation) => {
                            generation.deliver_exit(pid, code);
                        }
                    }
                }
            }
            sys::AnyChild::NoChildren => {
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

#[derive(Default)]
struct GenInner {
    alive: bool,
    ready: bool,
    reply: Option<(u64, Result<ForkAck, String>)>,
    exits: HashMap<u32, i32>,
    identity: Option<(String, String)>,
    retired: bool,
    active: HashSet<u32>,
    forks: u64,
    stop_started: bool,
    process_exited: bool,
    unexpected_exit: bool,
    shutdown_done: bool,
}

struct GenShared {
    inner: Mutex<GenInner>,
    cond: Condvar,
}

pub struct Generation {
    id: u64,
    pid: u32,
    container_mode: bool,
    fork_timeout: Duration,
    shared: Arc<GenShared>,
    stdin: Mutex<Option<ChildStdin>>,
    fork_gate: Mutex<()>,
    reaper: Arc<Reaper>,
}

impl Generation {
    fn new(
        id: u64,
        pid: u32,
        container_mode: bool,
        fork_timeout: Duration,
        stdin: ChildStdin,
        reaper: Arc<Reaper>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            pid,
            container_mode,
            fork_timeout,
            shared: Arc::new(GenShared {
                inner: Mutex::new(GenInner {
                    alive: true,
                    ..GenInner::default()
                }),
                cond: Condvar::new(),
            }),
            stdin: Mutex::new(Some(stdin)),
            fork_gate: Mutex::new(()),
            reaper,
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn is_alive(&self) -> bool {
        self.shared.inner.lock().expect("generation").alive
    }

    pub fn is_retired(&self) -> bool {
        self.shared.inner.lock().expect("generation").retired
    }

    pub fn container_mode(&self) -> bool {
        self.container_mode
    }

    fn identity(&self) -> Option<(String, String)> {
        self.shared
            .inner
            .lock()
            .expect("generation")
            .identity
            .clone()
    }

    fn active_count(&self) -> usize {
        self.shared.inner.lock().expect("generation").active.len()
    }

    fn active_pids(&self) -> Vec<u32> {
        self.shared
            .inner
            .lock()
            .expect("generation")
            .active
            .iter()
            .copied()
            .collect()
    }

    fn record_fork(&self) -> u64 {
        let mut inner = self.shared.inner.lock().expect("generation");
        inner.forks = inner.forks.saturating_add(1);
        inner.forks
    }

    fn start_reader(self: &Arc<Self>, stdout: impl Read + Send + 'static) {
        let generation = Arc::clone(self);
        thread::spawn(move || read_zygote(stdout, generation));
    }

    fn mark_zygote_dead(&self, status: Option<i32>) {
        let changed = {
            let mut inner = self.shared.inner.lock().expect("generation");
            let changed = inner.alive || inner.ready;
            inner.alive = false;
            inner.ready = false;
            inner.process_exited = true;
            if status.is_some_and(|code| code != 0) {
                inner.unexpected_exit = true;
            }
            changed
        };
        let _ = self.stdin.lock().expect("generation stdin").take();
        if changed {
            self.shared.cond.notify_all();
        }
    }

    fn deliver_exit(self: &Arc<Self>, pid: u32, code: i32) {
        self.reaper.unregister_task(pid);
        let accepted = {
            let mut inner = self.shared.inner.lock().expect("generation");
            if inner.active.remove(&pid) {
                inner.exits.insert(pid, code);
                true
            } else {
                false
            }
        };
        if accepted {
            self.shared.cond.notify_all();
            self.maybe_stop_retired();
        }
    }

    pub fn try_take_exit(&self, pid: u32) -> Option<i32> {
        self.shared
            .inner
            .lock()
            .expect("generation")
            .exits
            .remove(&pid)
    }

    pub fn wait_exit_event(&self, pid: u32, timeout: Option<Duration>) -> Option<i32> {
        let deadline = timeout.map(|limit| Instant::now() + limit);
        let mut inner = self.shared.inner.lock().expect("generation");
        loop {
            if let Some(code) = inner.exits.remove(&pid) {
                return Some(code);
            }
            if !inner.alive || inner.retired {
                return None;
            }
            let wait = match deadline {
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return None;
                    }
                    deadline - now
                }
                None => Duration::from_secs(3600),
            };
            let (guard, _) = self
                .shared
                .cond
                .wait_timeout(inner, wait)
                .expect("generation");
            inner = guard;
        }
    }

    /// Wait a bounded time for an exit code even after the generation was retired or died.
    pub fn wait_exit_event_any(&self, pid: u32, timeout: Duration) -> Option<i32> {
        let deadline = Instant::now() + timeout;
        let mut inner = self.shared.inner.lock().expect("generation");
        loop {
            if let Some(code) = inner.exits.remove(&pid) {
                return Some(code);
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            let (guard, _) = self
                .shared
                .cond
                .wait_timeout(inner, deadline - now)
                .expect("generation");
            inner = guard;
        }
    }

    pub fn mark_task_finished(self: &Arc<Self>, pid: u32) {
        self.reaper.unregister_task(pid);
        let removed = self
            .shared
            .inner
            .lock()
            .expect("generation")
            .active
            .remove(&pid);
        if removed {
            self.shared.cond.notify_all();
            self.maybe_stop_retired();
        }
    }

    fn mark_retired(self: &Arc<Self>) {
        let changed = {
            let mut inner = self.shared.inner.lock().expect("generation");
            let changed = !inner.retired;
            inner.retired = true;
            changed
        };
        if changed {
            self.shared.cond.notify_all();
            self.maybe_stop_retired();
        }
    }

    fn maybe_stop_retired(self: &Arc<Self>) {
        let should_stop = {
            let mut inner = self.shared.inner.lock().expect("generation");
            if inner.retired
                && inner.active.is_empty()
                && !inner.stop_started
                && !inner.process_exited
                && !inner.shutdown_done
            {
                inner.stop_started = true;
                true
            } else {
                false
            }
        };
        if !should_stop {
            return;
        }
        let _ = self.stdin.lock().expect("generation stdin").take();
        let shared = Arc::clone(&self.shared);
        let pid = self.pid;
        thread::spawn(move || {
            thread::sleep(RETIRED_STOP_GRACE);
            let alive = shared.inner.lock().expect("generation").alive;
            if alive {
                let _ = sys::kill(pid, libc::SIGKILL);
            }
        });
    }

    fn begin_shutdown(&self) {
        let mut inner = self.shared.inner.lock().expect("generation");
        if inner.shutdown_done {
            return;
        }
        inner.shutdown_done = true;
        inner.retired = true;
        drop(inner);
        self.shared.cond.notify_all();
    }

    fn close_stdin(&self) {
        let _ = self.stdin.lock().expect("generation stdin").take();
    }

    fn signal_task(&self, pid: u32, signal: i32) {
        if self.container_mode {
            let _ = self.signal_child(pid, signal);
        } else {
            let _ = sys::killpg(pid, signal);
        }
    }

    fn force_kill_zygote(&self) {
        if self.is_alive() {
            let _ = sys::kill(self.pid, libc::SIGKILL);
        }
    }

    pub fn signal_child(&self, pid: u32, signal: i32) -> Result<(), String> {
        if !self.container_mode {
            return sys::killpg(pid, signal).map_err(|err| err.to_string());
        }
        let mut guard = self.stdin.lock().expect("generation stdin");
        let Some(stdin) = guard.as_mut() else {
            return Err("worker zygote generation is not running".to_string());
        };
        let request = serde_json::json!({"cmd": "kill", "pid": pid, "signal": signal});
        stdin
            .write_all(format!("{request}\n").as_bytes())
            .and_then(|()| stdin.flush())
            .map_err(|err| format!("cannot signal task child through zygote: {err}"))
    }

    fn fork_request(
        &self,
        token: u64,
        transport: &str,
        endpoints: &[String],
    ) -> Result<ForkAck, String> {
        {
            let mut inner = self.shared.inner.lock().expect("generation");
            if inner.retired {
                return Err("worker zygote generation is retired".to_string());
            }
            if !inner.alive {
                return Err("worker zygote exited before forking".to_string());
            }
            if !inner.ready {
                return Err("worker zygote is not ready".to_string());
            }
            inner.reply = None;
        }
        let request = serde_json::json!({
            "cmd": "fork",
            "token": token,
            "transport": transport,
            "endpoints": endpoints,
        });
        let write_result = {
            let mut guard = self.stdin.lock().expect("generation stdin");
            match guard.as_mut() {
                Some(stdin) => stdin
                    .write_all(format!("{request}\n").as_bytes())
                    .and_then(|()| stdin.flush())
                    .map_err(|err| format!("cannot ask the zygote to fork: {err}")),
                None => Err("worker zygote stdin is closed".to_string()),
            }
        };
        write_result?;
        let deadline = Instant::now() + self.fork_timeout;
        let mut inner = self.shared.inner.lock().expect("generation");
        loop {
            if let Some((reply_token, result)) = inner.reply.take() {
                if reply_token == token {
                    return result;
                }
                inner.reply = Some((reply_token, result));
                return Err("zygote reply token mismatch".to_string());
            }
            if !inner.alive {
                return Err("worker zygote exited while forking".to_string());
            }
            if inner.retired {
                return Err("worker zygote generation was retired while forking".to_string());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(format!(
                    "worker zygote did not answer a fork request within {}s",
                    self.fork_timeout.as_secs_f64()
                ));
            }
            let (guard, _) = self
                .shared
                .cond
                .wait_timeout(inner, deadline - now)
                .expect("generation");
            inner = guard;
        }
    }
}

fn read_zygote(stdout: impl Read, generation: Arc<Generation>) {
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line.trim()) else {
            eprintln!("airflow-worker: malformed zygote line: {}", line.trim());
            continue;
        };
        if value.get("ready").and_then(serde_json::Value::as_bool) == Some(true) {
            let hostname = value
                .get("hostname")
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .map(str::to_string);
            let unixname = value
                .get("unixname")
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .map(str::to_string);
            let mut inner = generation.shared.inner.lock().expect("generation");
            inner.ready = true;
            inner.identity = hostname.zip(unixname);
            generation.shared.cond.notify_all();
        } else if let Some(pid) = value.get("exit").and_then(serde_json::Value::as_u64) {
            if let Some(code) = value.get("code").and_then(serde_json::Value::as_i64) {
                generation.deliver_exit(pid as u32, code as i32);
            }
        } else if let Some(token) = value.get("token").and_then(serde_json::Value::as_u64) {
            let result = if value.get("ok").and_then(serde_json::Value::as_bool) == Some(true) {
                value
                    .get("pid")
                    .and_then(serde_json::Value::as_u64)
                    .map(|pid| pid as u32)
                    .ok_or_else(|| "zygote reply has no pid".to_string())
                    .map(|pid| ForkAck {
                        pid,
                        pidfd: sys::pidfd_open(pid),
                    })
            } else {
                Err(value
                    .get("error")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("zygote fork failed")
                    .to_string())
            };
            let mut inner = generation.shared.inner.lock().expect("generation");
            if let Ok(ack) = &result {
                // A pid reused from an earlier task must not inherit its stale exit event, and the
                // exit event for this pid (written after this reply) can arrive immediately after.
                inner.exits.remove(&ack.pid);
                inner.active.insert(ack.pid);
                inner.reply = Some((token, result));
                generation.shared.cond.notify_all();
            } else {
                inner.reply = Some((token, result));
                generation.shared.cond.notify_all();
            }
        }
    }
    generation.mark_zygote_dead(None);
}

struct ManagerState {
    current: Option<Arc<Generation>>,
    pending: Option<Arc<Generation>>,
    retired: Vec<Arc<Generation>>,
    next_id: u64,
    retired_total: u64,
    failure_streak: u32,
    starting: bool,
}

pub struct Zygote {
    config: ZygoteConfig,
    state: Mutex<ManagerState>,
    state_cond: Condvar,
    shutting_down: AtomicBool,
    reaper: Arc<Reaper>,
    next_token: AtomicU64,
}

impl Zygote {
    pub fn new(config: ZygoteConfig) -> Self {
        Self {
            config,
            state: Mutex::new(ManagerState {
                current: None,
                pending: None,
                retired: Vec::new(),
                next_id: 1,
                retired_total: 0,
                failure_streak: 0,
                starting: false,
            }),
            state_cond: Condvar::new(),
            shutting_down: AtomicBool::new(false),
            reaper: Reaper::new(),
            next_token: AtomicU64::new(1),
        }
    }

    pub fn socket_root(&self) -> &Path {
        &self.config.socket_root
    }

    pub fn container_mode(&self) -> bool {
        self.config.container_mode
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    fn prune_retired_locked(&self, state: &mut ManagerState) {
        state
            .retired
            .retain(|generation| !(generation.process_exited() && generation.active_count() == 0));
    }

    fn backoff(streak: u32) -> Duration {
        let exponent = streak.saturating_sub(1).min(5);
        Duration::from_millis(100 * (1u64 << exponent)).min(Duration::from_secs(5))
    }

    fn retire_locked(&self, state: &mut ManagerState, reason: &str, failure: bool) {
        let Some(generation) = state.current.take() else {
            return;
        };
        if generation.is_retired() {
            return;
        }
        generation.mark_retired();
        if failure {
            state.failure_streak = state.failure_streak.saturating_add(1);
        } else {
            state.failure_streak = 0;
        }
        state.retired_total = state.retired_total.saturating_add(1);
        state.retired.push(Arc::clone(&generation));
        eprintln!(
            "airflow-worker: retired zygote generation {} ({reason}); retired_active={} retired_total={} consecutive_failures={} active_tasks={}",
            generation.id(),
            state.retired.len(),
            state.retired_total,
            state.failure_streak,
            generation.active_count()
        );
    }

    fn finish_starting(&self) {
        let mut state = self.state.lock().expect("zygote state");
        state.starting = false;
        self.state_cond.notify_all();
    }

    fn acquire_generation(self: &Arc<Self>) -> Result<Arc<Generation>, String> {
        loop {
            if self.shutting_down.load(Ordering::Acquire) {
                return Err("worker is shutting down".to_string());
            }
            let backoff = {
                let mut state = self.state.lock().expect("zygote state");
                if self.shutting_down.load(Ordering::Acquire) {
                    return Err("worker is shutting down".to_string());
                }
                self.prune_retired_locked(&mut state);
                if let Some(generation) = state.current.clone() {
                    if !generation.is_alive() {
                        if generation.active_count() == 0 && !generation.unexpected_exit() {
                            state.current = None;
                        } else {
                            self.retire_locked(&mut state, "zygote exited unexpectedly", true);
                        }
                    } else if generation.is_retired() {
                        self.retire_locked(&mut state, "zygote generation was retired", true);
                    }
                }
                if let Some(generation) = state.current.clone() {
                    return Ok(generation);
                }
                if state.starting {
                    let _guard = self.state_cond.wait(state).expect("zygote state");
                    continue;
                }
                state.starting = true;
                if state.failure_streak > 0 {
                    Some(Self::backoff(state.failure_streak))
                } else {
                    None
                }
            };
            if let Some(delay) = backoff {
                let deadline = Instant::now() + delay;
                while Instant::now() < deadline {
                    if self.shutting_down.load(Ordering::Acquire) {
                        self.finish_starting();
                        return Err("worker is shutting down".to_string());
                    }
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    thread::sleep(remaining.min(Duration::from_millis(25)));
                }
            }
            if self.shutting_down.load(Ordering::Acquire) {
                self.finish_starting();
                return Err("worker is shutting down".to_string());
            }
            let generation_id = {
                let mut state = self.state.lock().expect("zygote state");
                if self.shutting_down.load(Ordering::Acquire) {
                    state.starting = false;
                    self.state_cond.notify_all();
                    return Err("worker is shutting down".to_string());
                }
                let id = state.next_id;
                state.next_id = state.next_id.saturating_add(1);
                id
            };
            let result = self.spawn_generation(generation_id);
            let mut state = self.state.lock().expect("zygote state");
            state.starting = false;
            self.state_cond.notify_all();
            match result {
                Ok(generation) => return Ok(generation),
                Err(err) => {
                    if !self.shutting_down.load(Ordering::Acquire) {
                        state.failure_streak = state.failure_streak.saturating_add(1);
                        eprintln!(
                            "airflow-worker: cannot start zygote generation: {err}; consecutive_failures={}",
                            state.failure_streak
                        );
                    }
                    return Err(err);
                }
            }
        }
    }

    fn spawn_generation(&self, generation_id: u64) -> Result<Arc<Generation>, String> {
        let Some((program, arguments)) = self.config.command.split_first() else {
            return Err("empty zygote command".to_string());
        };
        let mut command = Command::new(program);
        command
            .args(arguments)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        for (key, value) in &self.config.env {
            command.env(key, value);
        }
        self.reaper.ensure_started();
        let spawn_started = Instant::now();
        let mut child = command
            .spawn()
            .map_err(|err| format!("cannot start the worker zygote: {err}"))?;
        let zygote_pid = child.id();
        let Some(stdin) = child.stdin.take() else {
            let _ = child.kill();
            let _ = child.wait();
            return Err("zygote stdin is not piped".to_string());
        };
        let Some(stdout) = child.stdout.take() else {
            let _ = child.kill();
            let _ = child.wait();
            return Err("zygote stdout is not piped".to_string());
        };
        let generation = Generation::new(
            generation_id,
            zygote_pid,
            self.config.container_mode,
            self.config.fork_timeout,
            stdin,
            Arc::clone(&self.reaper),
        );
        self.reaper
            .register_zygote(zygote_pid, Arc::clone(&generation), spawn_started);
        drop(child);
        generation.start_reader(stdout);
        {
            let mut state = self.state.lock().expect("zygote state");
            if self.shutting_down.load(Ordering::Acquire) {
                drop(state);
                generation.begin_shutdown();
                generation.close_stdin();
                generation.force_kill_zygote();
                return Err("worker is shutting down".to_string());
            }
            state.pending = Some(Arc::clone(&generation));
        }
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        let ready_error = loop {
            if self.shutting_down.load(Ordering::Acquire) {
                break Some("worker is shutting down".to_string());
            }
            let inner = generation.shared.inner.lock().expect("generation");
            if inner.ready && inner.alive {
                if inner.identity.is_some() {
                    break None;
                }
                break Some("worker zygote ready message has no hostname/unixname".to_string());
            }
            if !inner.alive {
                break Some("worker zygote exited before it was ready".to_string());
            }
            if inner.retired {
                break Some("worker zygote generation was retired".to_string());
            }
            let now = Instant::now();
            if now >= deadline {
                break Some("worker zygote did not become ready within 60s".to_string());
            }
            let (_guard, _) = generation
                .shared
                .cond
                .wait_timeout(inner, (deadline - now).min(Duration::from_millis(100)))
                .expect("generation");
        };
        if let Some(err) = ready_error {
            let mut state = self.state.lock().expect("zygote state");
            let ours = state
                .pending
                .as_ref()
                .is_some_and(|pending| Arc::ptr_eq(pending, &generation));
            if ours {
                state.pending = None;
            }
            drop(state);
            generation.begin_shutdown();
            if ours {
                generation.close_stdin();
                generation.force_kill_zygote();
            }
            return Err(err);
        }
        let mut state = self.state.lock().expect("zygote state");
        if self.shutting_down.load(Ordering::Acquire) {
            let ours = state
                .pending
                .as_ref()
                .is_some_and(|pending| Arc::ptr_eq(pending, &generation));
            if ours {
                state.pending = None;
            }
            drop(state);
            generation.begin_shutdown();
            if ours {
                generation.close_stdin();
                generation.force_kill_zygote();
            }
            return Err("worker is shutting down".to_string());
        }
        if state
            .pending
            .as_ref()
            .is_some_and(|pending| Arc::ptr_eq(pending, &generation))
        {
            state.pending = None;
        }
        state.current = Some(Arc::clone(&generation));
        drop(state);
        Ok(generation)
    }

    pub fn fork_task(
        self: &Arc<Self>,
        transport: &str,
        endpoints: &[String],
    ) -> Result<TaskFork, String> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err("worker is shutting down".to_string());
        }
        loop {
            let generation = self.acquire_generation()?;
            // Held until a planned retirement is done, so no request is in flight on a generation
            // when it retires: its late child would find the task sockets already removed.
            let _gate = generation.fork_gate.lock().expect("fork gate");
            if !generation.is_retired() {
                return self.fork_on(Arc::clone(&generation), transport, endpoints);
            }
        }
    }

    /// The caller holds `generation.fork_gate`.
    fn fork_on(
        &self,
        generation: Arc<Generation>,
        transport: &str,
        endpoints: &[String],
    ) -> Result<TaskFork, String> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err("worker is shutting down".to_string());
        }
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let request_started = Instant::now();
        match generation.fork_request(token, transport, endpoints) {
            Ok(ack) => {
                if self.shutting_down.load(Ordering::Acquire) {
                    let _ = generation.signal_child(ack.pid, libc::SIGKILL);
                    generation.mark_task_finished(ack.pid);
                    return Err("worker is shutting down".to_string());
                }
                let Some((hostname, unixname)) = generation.identity() else {
                    let _ = generation.signal_child(ack.pid, libc::SIGKILL);
                    generation.mark_task_finished(ack.pid);
                    return Err("worker zygote ready message has no hostname/unixname".to_string());
                };
                let forks = generation.record_fork();
                self.reaper
                    .register_task(ack.pid, Arc::clone(&generation), request_started);
                {
                    let mut state = self.state.lock().expect("zygote state");
                    if state
                        .current
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(current, &generation))
                    {
                        if self.config.max_forks > 0 && forks >= self.config.max_forks as u64 {
                            self.retire_locked(&mut state, "fork limit reached", false);
                        } else {
                            state.failure_streak = 0;
                        }
                    }
                }
                Ok(TaskFork {
                    pid: ack.pid,
                    generation,
                    hostname,
                    unixname,
                    pidfd: ack.pidfd,
                })
            }
            Err(err) => {
                {
                    let mut state = self.state.lock().expect("zygote state");
                    if state
                        .current
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(current, &generation))
                    {
                        self.retire_locked(&mut state, &format!("fork failed: {err}"), true);
                    }
                }
                Err(err)
            }
        }
    }

    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        let generations = {
            let mut state = self.state.lock().expect("zygote state");
            let mut all = Vec::new();
            if let Some(pending) = state.pending.take() {
                pending.begin_shutdown();
                all.push(pending);
            }
            if let Some(current) = state.current.take() {
                current.begin_shutdown();
                all.push(current);
            }
            for generation in state.retired.drain(..) {
                generation.begin_shutdown();
                all.push(generation);
            }
            state.current = None;
            self.state_cond.notify_all();
            all
        };
        if generations.is_empty() {
            let _ = std::fs::remove_dir_all(&self.config.socket_root);
            return;
        }
        for generation in &generations {
            for pid in generation.active_pids() {
                generation.signal_task(pid, libc::SIGTERM);
            }
        }
        let deadline = Instant::now() + self.config.kill_cleanup;
        loop {
            if generations
                .iter()
                .all(|generation| generation.active_count() == 0)
            {
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            thread::sleep((deadline - now).min(Duration::from_millis(25)));
        }
        for generation in &generations {
            for pid in generation.active_pids() {
                generation.signal_task(pid, libc::SIGKILL);
            }
        }
        for generation in &generations {
            generation.close_stdin();
        }
        let stop_deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < stop_deadline
            && generations.iter().any(|generation| generation.is_alive())
        {
            thread::sleep(Duration::from_millis(25));
        }
        for generation in &generations {
            generation.force_kill_zygote();
        }
        let _ = std::fs::remove_dir_all(&self.config.socket_root);
    }
}

impl Generation {
    fn process_exited(&self) -> bool {
        self.shared.inner.lock().expect("generation").process_exited
    }

    fn unexpected_exit(&self) -> bool {
        self.shared
            .inner
            .lock()
            .expect("generation")
            .unexpected_exit
    }
}

impl Drop for Zygote {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[derive(Debug)]
pub enum ChannelStream {
    Unix(UnixStream),
    Tcp(TcpStream),
}

impl ChannelStream {
    pub fn try_clone(&self) -> std::io::Result<Self> {
        match self {
            ChannelStream::Unix(stream) => stream.try_clone().map(ChannelStream::Unix),
            ChannelStream::Tcp(stream) => stream.try_clone().map(ChannelStream::Tcp),
        }
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
        match self {
            ChannelStream::Unix(stream) => stream.set_read_timeout(timeout),
            ChannelStream::Tcp(stream) => stream.set_read_timeout(timeout),
        }
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
        match self {
            ChannelStream::Unix(stream) => stream.set_write_timeout(timeout),
            ChannelStream::Tcp(stream) => stream.set_write_timeout(timeout),
        }
    }

    pub fn supports_fd(&self) -> bool {
        matches!(self, ChannelStream::Unix(_))
    }

    pub fn send_with_fd(&self, data: &[u8], fd: std::os::fd::RawFd) -> std::io::Result<()> {
        match self {
            ChannelStream::Unix(stream) => sys::unix_send_fd(stream, data, fd),
            ChannelStream::Tcp(_) => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "file descriptor passing requires a Unix task channel",
            )),
        }
    }
}

impl Read for ChannelStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            ChannelStream::Unix(stream) => stream.read(buf),
            ChannelStream::Tcp(stream) => stream.read(buf),
        }
    }
}

impl Write for ChannelStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            ChannelStream::Unix(stream) => stream.write(buf),
            ChannelStream::Tcp(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            ChannelStream::Unix(stream) => stream.flush(),
            ChannelStream::Tcp(stream) => stream.flush(),
        }
    }
}

enum Listeners {
    Unix([UnixListener; 4]),
    Tcp([TcpListener; 4]),
}

/// Per-task channel listeners; each child connects its four sockets here (Unix in the worker
/// namespace, TCP loopback/bridge only for the host-harness container fallback).
pub struct TaskChannels {
    dir: Option<PathBuf>,
    listeners: Listeners,
}

impl TaskChannels {
    pub fn create(socket_root: &Path, sequence: u64, container_mode: bool) -> Result<Self, String> {
        if container_mode {
            let bind_ip = task_tcp_bind_addr()?;
            let mut listeners = Vec::with_capacity(4);
            for _ in 0..4 {
                let listener = TcpListener::bind(SocketAddr::new(bind_ip, 0)).map_err(|err| {
                    format!("cannot bind a task channel port on {bind_ip}: {err}")
                })?;
                listener
                    .set_nonblocking(true)
                    .map_err(|err| format!("cannot make task listener non-blocking: {err}"))?;
                listeners.push(listener);
            }
            let listeners: [TcpListener; 4] = listeners.try_into().expect("four listeners");
            return Ok(Self {
                dir: None,
                listeners: Listeners::Tcp(listeners),
            });
        }
        verify_private_dir(socket_root)?;
        let dir = socket_root.join(format!("task-{sequence}"));
        let mut builder = DirBuilder::new();
        builder.mode(0o700);
        builder
            .create(&dir)
            .map_err(|err| format!("cannot create task socket folder: {err}"))?;
        if let Err(err) = std::fs::set_permissions(&dir, PermissionsExt::from_mode(0o700)) {
            let _ = std::fs::remove_dir_all(&dir);
            return Err(format!("cannot secure task socket folder: {err}"));
        }
        let names = ["requests.sock", "stdout.sock", "stderr.sock", "logs.sock"];
        let mut listeners = Vec::with_capacity(4);
        for name in names {
            let path = dir.join(name);
            let listener = match UnixListener::bind(&path) {
                Ok(listener) => listener,
                Err(err) => {
                    let _ = std::fs::remove_dir_all(&dir);
                    return Err(format!("cannot bind {}: {err}", path.display()));
                }
            };
            if let Err(err) = std::fs::set_permissions(&path, PermissionsExt::from_mode(0o600)) {
                let _ = std::fs::remove_dir_all(&dir);
                return Err(format!("cannot secure socket {}: {err}", path.display()));
            }
            listener
                .set_nonblocking(true)
                .map_err(|err| format!("cannot make task listener non-blocking: {err}"))?;
            listeners.push(listener);
        }
        let listeners: [UnixListener; 4] = listeners.try_into().expect("four listeners");
        Ok(Self {
            dir: Some(dir),
            listeners: Listeners::Unix(listeners),
        })
    }

    pub fn endpoints(&self) -> (&'static str, Vec<String>) {
        match &self.listeners {
            Listeners::Unix(listeners) => {
                let dir = self.dir.as_ref().expect("unix channel dir");
                let _ = listeners;
                (
                    "unix",
                    ["requests.sock", "stdout.sock", "stderr.sock", "logs.sock"]
                        .iter()
                        .map(|name| dir.join(name).to_string_lossy().into_owned())
                        .collect(),
                )
            }
            Listeners::Tcp(listeners) => (
                "tcp",
                listeners
                    .iter()
                    .map(|listener| {
                        listener
                            .local_addr()
                            .map(|address| address.port().to_string())
                            .unwrap_or_default()
                    })
                    .collect(),
            ),
        }
    }

    pub fn accept(
        &self,
        timeout: Duration,
        expected_pid: Option<u32>,
    ) -> Result<[ChannelStream; 4], String> {
        let deadline = Instant::now() + timeout;
        let mut streams = Vec::with_capacity(4);
        match &self.listeners {
            Listeners::Unix(listeners) => {
                for listener in listeners {
                    let stream = loop {
                        match listener.accept() {
                            Ok((stream, _)) => {
                                let peer = sys::unix_peer_pid(&stream);
                                let accepted = match (&peer, expected_pid) {
                                    (Ok(pid), Some(expected)) if *pid == expected => true,
                                    (Ok(pid), Some(expected)) => {
                                        eprintln!(
                                            "airflow-worker: rejected task channel connection from pid {pid}, expected {expected}"
                                        );
                                        false
                                    }
                                    (Err(err), _) => {
                                        eprintln!(
                                            "airflow-worker: cannot verify task channel peer pid: {err}"
                                        );
                                        false
                                    }
                                    (Ok(_), None) => true,
                                };
                                if accepted {
                                    break stream;
                                }
                                drop(stream);
                            }
                            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                                if Instant::now() >= deadline {
                                    return Err("timed out waiting for the task child to connect"
                                        .to_string());
                                }
                                thread::sleep(Duration::from_millis(5));
                            }
                            Err(err) => {
                                return Err(format!("cannot accept task channel: {err}"));
                            }
                        }
                    };
                    // macOS accepts inherit O_NONBLOCK from a non-blocking listener; clear it so
                    // SO_RCVTIMEO drives the reader loops instead of spinning on EAGAIN.
                    stream
                        .set_nonblocking(false)
                        .map_err(|err| format!("cannot make task channel blocking: {err}"))?;
                    let _ = listener.set_nonblocking(false);
                    let channel = ChannelStream::Unix(stream);
                    configure_channel(&channel)?;
                    streams.push(channel);
                }
            }
            Listeners::Tcp(listeners) => {
                for listener in listeners {
                    let stream = loop {
                        match listener.accept() {
                            Ok((stream, _)) => break stream,
                            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                                if Instant::now() >= deadline {
                                    return Err("timed out waiting for the task child to connect"
                                        .to_string());
                                }
                                thread::sleep(Duration::from_millis(5));
                            }
                            Err(err) => return Err(format!("cannot accept task channel: {err}")),
                        }
                    };
                    stream
                        .set_nonblocking(false)
                        .map_err(|err| format!("cannot make task channel blocking: {err}"))?;
                    let _ = stream.set_nodelay(true);
                    let channel = ChannelStream::Tcp(stream);
                    configure_channel(&channel)?;
                    streams.push(channel);
                }
            }
        }
        Ok(streams.try_into().expect("four streams"))
    }
}

fn verify_private_dir(path: &Path) -> Result<(), String> {
    let meta = std::fs::symlink_metadata(path)
        .map_err(|err| format!("cannot inspect socket folder {}: {err}", path.display()))?;
    if !meta.is_dir()
        || meta.uid() != sys::effective_uid()
        || meta.permissions().mode() & 0o077 != 0
    {
        return Err(format!(
            "socket folder {} is not a private 0700 directory",
            path.display()
        ));
    }
    Ok(())
}

fn configure_channel(channel: &ChannelStream) -> Result<(), String> {
    channel
        .set_read_timeout(Some(Duration::from_millis(100)))
        .map_err(|err| format!("cannot set task channel timeout: {err}"))?;
    channel
        .set_write_timeout(Some(Duration::from_secs(30)))
        .map_err(|err| format!("cannot set task channel timeout: {err}"))
}

impl Drop for TaskChannels {
    fn drop(&mut self) {
        if let Some(dir) = &self.dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::os::unix::fs::PermissionsExt;

    fn test_generation() -> (Arc<Generation>, std::process::Child) {
        let mut child = Command::new("sh")
            .args(["-c", "sleep 30"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn fake zygote");
        let stdin = child.stdin.take().expect("stdin");
        let generation = Generation::new(
            1,
            child.id(),
            false,
            Duration::from_secs(1),
            stdin,
            Reaper::new(),
        );
        (generation, child)
    }

    #[test]
    fn fork_reply_clears_a_stale_exit_in_the_reader_thread() {
        let (generation, mut child) = test_generation();
        let lines = concat!(
            "{\"exit\":42,\"code\":7}\n",
            "{\"ok\":true,\"token\":1,\"pid\":42}\n",
            "{\"exit\":42,\"code\":0}\n",
        );
        read_zygote(
            Cursor::new(lines.as_bytes().to_vec()),
            Arc::clone(&generation),
        );
        assert_eq!(generation.try_take_exit(42), Some(0));
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn stale_reaper_exits_are_ignored_and_fresh_early_exits_are_delivered() {
        let reaper = Reaper::new();
        reaper.started.store(true, Ordering::SeqCst);
        let (task_generation, mut task_child) = test_generation();
        task_generation
            .shared
            .inner
            .lock()
            .expect("generation")
            .active
            .insert(700);
        let started = Instant::now();
        reaper
            .shared
            .state
            .lock()
            .expect("reaper state")
            .early
            .insert(700, (started - Duration::from_secs(1), 9));
        reaper.register_task(700, Arc::clone(&task_generation), started);
        assert!(task_generation.try_take_exit(700).is_none());
        assert!(
            reaper
                .shared
                .state
                .lock()
                .expect("reaper state")
                .targets
                .contains_key(&700)
        );

        task_generation
            .shared
            .inner
            .lock()
            .expect("generation")
            .active
            .insert(701);
        let started = Instant::now();
        reaper
            .shared
            .state
            .lock()
            .expect("reaper state")
            .early
            .insert(701, (Instant::now(), 11));
        reaper.register_task(701, Arc::clone(&task_generation), started);
        assert_eq!(task_generation.try_take_exit(701), Some(11));

        let (zygote_generation, mut zygote_child) = test_generation();
        let started = Instant::now();
        reaper
            .shared
            .state
            .lock()
            .expect("reaper state")
            .early
            .insert(802, (started - Duration::from_secs(1), 5));
        reaper.register_zygote(802, Arc::clone(&zygote_generation), started);
        assert!(zygote_generation.is_alive());
        assert!(
            reaper
                .shared
                .state
                .lock()
                .expect("reaper state")
                .targets
                .contains_key(&802)
        );

        let (fresh_zygote, mut fresh_child) = test_generation();
        let started = Instant::now();
        reaper
            .shared
            .state
            .lock()
            .expect("reaper state")
            .early
            .insert(803, (Instant::now(), 1));
        reaper.register_zygote(803, Arc::clone(&fresh_zygote), started);
        assert!(!fresh_zygote.is_alive());
        assert!(fresh_zygote.unexpected_exit());

        for child in [&mut task_child, &mut zygote_child, &mut fresh_child] {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    #[test]
    fn wait_exit_event_any_receives_a_late_exit_code() {
        let (generation, mut child) = test_generation();
        generation
            .shared
            .inner
            .lock()
            .expect("generation")
            .active
            .insert(42);
        let delayed = Arc::clone(&generation);
        let feeder = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            delayed.deliver_exit(42, 7);
        });
        assert_eq!(
            generation.wait_exit_event_any(42, Duration::from_secs(1)),
            Some(7)
        );
        feeder.join().expect("feeder");
        assert_eq!(
            generation.wait_exit_event_any(43, Duration::from_millis(20)),
            None
        );
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn planned_retirement_leaves_no_fork_request_in_flight() {
        let root = create_private_socket_root().expect("private socket root");
        let log = root.join("requests");
        // A fake zygote that notes its pid per fork request and answers slowly.
        let script = r#"echo '{"ready":true,"hostname":"h","unixname":"u"}'
while read -r line; do
  echo $$ >>"$0"
  sleep 0.5
  token=$(echo "$line" | sed 's/.*"token":\([0-9]*\).*/\1/')
  echo "{\"ok\":true,\"token\":$token,\"pid\":$((2147000000 + token))}"
done"#;
        let zygote = Arc::new(Zygote::new(ZygoteConfig {
            command: ["sh", "-c", script, log.to_str().expect("utf-8 path")]
                .map(String::from)
                .to_vec(),
            env: Vec::new(),
            idle_secs: 60.0,
            max_forks: 1,
            fork_timeout: Duration::from_secs(10),
            kill_cleanup: Duration::from_millis(100),
            socket_root: root,
            container_mode: false,
        }));
        // The reaper would wait() on the children of the other tests.
        zygote.reaper.started.store(true, Ordering::SeqCst);
        zygote.acquire_generation().expect("first generation");
        let forks: Vec<_> = (0..2)
            .map(|_| {
                let zygote = Arc::clone(&zygote);
                thread::spawn(move || zygote.fork_task("unix", &[]))
            })
            .collect();
        // One request is in flight and the other waits. Hold back the retirement that follows
        // the first answer long enough for the waiter to send, if nothing stops it.
        thread::sleep(Duration::from_millis(200));
        let state = zygote.state.lock().expect("zygote state");
        thread::sleep(Duration::from_millis(600));
        drop(state);
        let forks: Vec<_> = forks
            .into_iter()
            .map(|fork| fork.join().expect("thread").expect("fork"))
            .collect();
        let requests = std::fs::read_to_string(&log).expect("request log");
        let pids: HashSet<_> = requests.lines().collect();
        assert_eq!((requests.lines().count(), pids.len()), (2, 2), "{requests}");
        for fork in forks {
            fork.generation.mark_task_finished(fork.pid);
        }
    }

    #[test]
    fn task_sockets_are_private_and_reject_another_process() {
        let root = create_private_socket_root().expect("private socket root");
        let root_mode = std::fs::symlink_metadata(&root)
            .expect("root metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(root_mode, 0o700);
        let channels = TaskChannels::create(&root, 1, false).expect("channels");
        let dir = channels.dir.clone().expect("unix task dir");
        let dir_mode = std::fs::symlink_metadata(&dir)
            .expect("task dir metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);
        for name in ["requests.sock", "stdout.sock", "stderr.sock", "logs.sock"] {
            let mode = std::fs::symlink_metadata(dir.join(name))
                .expect("socket metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "{name}");
        }
        let (_, endpoints) = channels.endpoints();
        let script = "import socket,sys,time\nsocks=[]\nfor path in sys.argv[2:]:\n s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)\n s.connect(path)\n socks.append(s)\ntime.sleep(float(sys.argv[1]))\n";
        let mut attacker = Command::new("python3")
            .args(["-c", script, "5"])
            .args(&endpoints)
            .spawn()
            .expect("attacker");
        let legit_script = "import socket,sys,time\ntime.sleep(0.5)\nsocks=[]\nfor path in sys.argv[2:]:\n s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)\n s.connect(path)\n socks.append(s)\ntime.sleep(float(sys.argv[1]))\n";
        let mut legit = Command::new("python3")
            .args(["-c", legit_script, "5"])
            .args(&endpoints)
            .spawn()
            .expect("legit");
        let streams = channels
            .accept(Duration::from_secs(5), Some(legit.id()))
            .expect("peer pid check accepts only the forked pid");
        assert_eq!(streams.len(), 4);
        drop(streams);
        drop(channels);
        let _ = attacker.kill();
        let _ = attacker.wait();
        let _ = legit.kill();
        let _ = legit.wait();
        let _ = std::fs::remove_dir_all(&root);
    }
}
