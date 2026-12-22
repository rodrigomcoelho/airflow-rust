//! One warm Python zygote per Rust worker and the per-task fork protocol.
//!
//! The zygote imports Airflow's task runner once (never user Dag code); every task asks it to
//! fork a child which connects four Unix sockets owned by the supervisor. One process serves
//! every worker slot, so idle Python memory does not grow with `worker_concurrency`.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

pub const ZYGOTE_SCRIPT: &str = include_str!("../../../scripts/worker_zygote.py");
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
const FORK_TIMEOUT: Duration = Duration::from_secs(30);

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
    pub socket_root: PathBuf,
    pub container_mode: bool,
}

impl ZygoteConfig {
    pub fn from_env(concurrency: usize) -> Self {
        let python = std::env::var("RUST_WORKER_PYTHON").ok();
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
        let socket_root =
            PathBuf::from("/tmp").join(format!("airflow-worker-{}-sockets", std::process::id()));
        let _ = std::fs::remove_dir_all(&socket_root);
        if let Err(err) = std::fs::create_dir_all(&socket_root) {
            eprintln!(
                "airflow-worker: cannot create zygote socket folder {}: {err}",
                socket_root.display()
            );
        }
        let _ = std::fs::set_permissions(
            &socket_root,
            std::os::unix::fs::PermissionsExt::from_mode(0o777),
        );
        let (command, env, container_mode) = match python {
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
                false,
            ),
            None => {
                let mut command: Vec<String> = CONTAINER_RUN
                    .iter()
                    .map(|value| value.to_string())
                    .collect();
                let root = socket_root.to_string_lossy().into_owned();
                command.extend([
                    "-v".to_string(),
                    format!("{root}:{root}"),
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
                (command, Vec::new(), true)
            }
        };
        Self {
            command,
            env,
            idle_secs,
            max_forks,
            socket_root,
            container_mode,
        }
    }
}

struct Inner {
    alive: bool,
    ready: bool,
    reply: Option<(u64, Result<u32, String>)>,
    exits: HashMap<u32, i32>,
}

struct Shared {
    inner: Mutex<Inner>,
    cond: Condvar,
}

struct Process {
    child: Child,
    stdin: ChildStdin,
}

pub struct Zygote {
    config: ZygoteConfig,
    process: Mutex<Option<Process>>,
    shared: Arc<Shared>,
    next_token: AtomicU64,
}

impl Zygote {
    pub fn new(config: ZygoteConfig) -> Self {
        Self {
            config,
            process: Mutex::new(None),
            shared: Arc::new(Shared {
                inner: Mutex::new(Inner {
                    alive: false,
                    ready: false,
                    reply: None,
                    exits: HashMap::new(),
                }),
                cond: Condvar::new(),
            }),
            next_token: AtomicU64::new(1),
        }
    }

    pub fn socket_root(&self) -> &Path {
        &self.config.socket_root
    }

    pub fn container_mode(&self) -> bool {
        self.config.container_mode
    }

    /// Signal a task child's whole process group. In container mode the child lives in the
    /// container's PID namespace, so the zygote delivers the signal.
    pub fn signal_child(&self, pid: u32, signal: i32) -> Result<(), String> {
        if !self.config.container_mode {
            return crate::sys::killpg(pid, signal).map_err(|err| err.to_string());
        }
        let mut process = self.process.lock().expect("zygote lock");
        let Some(running) = process.as_mut() else {
            return Err("worker zygote is not running".to_string());
        };
        let request = serde_json::json!({"cmd": "kill", "pid": pid, "signal": signal});
        running
            .stdin
            .write_all(format!("{request}\n").as_bytes())
            .and_then(|()| running.stdin.flush())
            .map_err(|err| format!("cannot signal task child through zygote: {err}"))
    }

    pub fn stop(&self) {
        let mut process = self.process.lock().expect("zygote lock");
        stop_process(process.take(), &self.shared);
    }

    fn stop_locked(process: &mut Option<Process>, shared: &Shared) {
        stop_process(process.take(), shared);
    }

    fn ensure_ready(&self, process: &mut Option<Process>) -> Result<(), String> {
        let ready = {
            let inner = self.shared.inner.lock().expect("zygote state");
            inner.alive && inner.ready
        };
        if ready && process.is_some() {
            return Ok(());
        }
        Self::stop_locked(process, &self.shared);
        self.spawn(process)
    }

    fn spawn(&self, process: &mut Option<Process>) -> Result<(), String> {
        {
            let mut inner = self.shared.inner.lock().expect("zygote state");
            inner.alive = false;
            inner.ready = false;
            inner.reply = None;
        }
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
        let mut child = command
            .spawn()
            .map_err(|err| format!("cannot start the worker zygote: {err}"))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "zygote stdin is not piped".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "zygote stdout is not piped".to_string())?;
        {
            let mut inner = self.shared.inner.lock().expect("zygote state");
            inner.alive = true;
        }
        let shared = Arc::clone(&self.shared);
        thread::spawn(move || read_zygote(stdout, shared));
        *process = Some(Process { child, stdin });
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        let mut inner = self.shared.inner.lock().expect("zygote state");
        loop {
            if inner.ready && inner.alive {
                break;
            }
            if !inner.alive {
                drop(inner);
                Self::stop_locked(process, &self.shared);
                return Err("worker zygote exited before it was ready".to_string());
            }
            let now = Instant::now();
            if now >= deadline {
                drop(inner);
                Self::stop_locked(process, &self.shared);
                return Err("worker zygote did not become ready within 60s".to_string());
            }
            let (guard, _) = self
                .shared
                .cond
                .wait_timeout(inner, deadline - now)
                .expect("zygote state");
            inner = guard;
        }
        Ok(())
    }

    pub fn fork_task(&self, transport: &str, endpoints: &[String]) -> Result<u32, String> {
        let mut process = self.process.lock().expect("zygote lock");
        self.ensure_ready(&mut process)?;
        for attempt in 0..2 {
            let token = self.next_token.fetch_add(1, Ordering::Relaxed);
            {
                let mut inner = self.shared.inner.lock().expect("zygote state");
                inner.reply = None;
            }
            let request = serde_json::json!({
                "cmd": "fork",
                "token": token,
                "transport": transport,
                "endpoints": endpoints,
            });
            let write_result = process
                .as_mut()
                .ok_or_else(|| "worker zygote is not running".to_string())
                .and_then(|running| {
                    running
                        .stdin
                        .write_all(format!("{request}\n").as_bytes())
                        .and_then(|()| running.stdin.flush())
                        .map_err(|err| format!("cannot ask the zygote to fork: {err}"))
                });
            if let Err(err) = write_result {
                if attempt == 0 {
                    Self::stop_locked(&mut process, &self.shared);
                    self.ensure_ready(&mut process)?;
                    continue;
                }
                return Err(err);
            }
            let deadline = Instant::now() + FORK_TIMEOUT;
            let mut inner = self.shared.inner.lock().expect("zygote state");
            loop {
                if let Some((reply_token, result)) = inner.reply.take() {
                    if reply_token == token {
                        return result;
                    }
                    inner.reply = Some((reply_token, result));
                    return Err("zygote reply token mismatch".to_string());
                }
                if !inner.alive {
                    drop(inner);
                    if attempt == 0 {
                        Self::stop_locked(&mut process, &self.shared);
                        self.ensure_ready(&mut process)?;
                        break;
                    }
                    return Err("worker zygote exited while forking".to_string());
                }
                let now = Instant::now();
                if now >= deadline {
                    drop(inner);
                    Self::stop_locked(&mut process, &self.shared);
                    return Err("worker zygote did not answer a fork request".to_string());
                }
                let (guard, _) = self
                    .shared
                    .cond
                    .wait_timeout(inner, deadline - now)
                    .expect("zygote state");
                inner = guard;
            }
        }
        Err("worker zygote could not fork".to_string())
    }

    /// Wait for a child exit code reported by the zygote. `None` on timeout or a dead zygote.
    pub fn wait_exit(&self, pid: u32, timeout: Option<Duration>) -> Option<i32> {
        let deadline = timeout.map(|limit| Instant::now() + limit);
        let mut inner = self.shared.inner.lock().expect("zygote state");
        loop {
            if let Some(code) = inner.exits.remove(&pid) {
                return Some(code);
            }
            if !inner.alive {
                return inner.exits.remove(&pid);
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
                .expect("zygote state");
            inner = guard;
        }
    }
}

fn stop_process(process: Option<Process>, shared: &Shared) {
    if let Some(mut process) = process {
        drop(process.stdin);
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            match process.child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) => thread::sleep(Duration::from_millis(20)),
                Err(_) => break,
            }
        }
        let _ = process.child.kill();
        let _ = process.child.wait();
    }
    let mut inner = shared.inner.lock().expect("zygote state");
    inner.alive = false;
    inner.ready = false;
    shared.cond.notify_all();
}

impl Drop for Zygote {
    fn drop(&mut self) {
        if let Ok(mut process) = self.process.lock() {
            stop_process(process.take(), &self.shared);
        }
    }
}

fn read_zygote(stdout: impl std::io::Read, shared: Arc<Shared>) {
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
        let mut inner = shared.inner.lock().expect("zygote state");
        if value.get("ready").and_then(serde_json::Value::as_bool) == Some(true) {
            inner.ready = true;
        } else if let Some(pid) = value.get("exit").and_then(serde_json::Value::as_u64)
            && let Some(code) = value.get("code").and_then(serde_json::Value::as_i64)
        {
            inner.exits.insert(pid as u32, code as i32);
        } else if let Some(token) = value.get("token").and_then(serde_json::Value::as_u64) {
            let result = if value.get("ok").and_then(serde_json::Value::as_bool) == Some(true) {
                value
                    .get("pid")
                    .and_then(serde_json::Value::as_u64)
                    .map(|pid| pid as u32)
                    .ok_or_else(|| "zygote reply has no pid".to_string())
            } else {
                Err(value
                    .get("error")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("zygote fork failed")
                    .to_string())
            };
            inner.reply = Some((token, result));
        }
        shared.cond.notify_all();
    }
    let mut inner = shared.inner.lock().expect("zygote state");
    inner.alive = false;
    inner.ready = false;
    shared.cond.notify_all();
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
/// namespace, TCP loopback for the container fallback because Docker Desktop does not expose
/// host Unix sockets through bind mounts).
pub struct TaskChannels {
    dir: Option<PathBuf>,
    listeners: Listeners,
}

impl TaskChannels {
    pub fn create(socket_root: &Path, sequence: u64, container_mode: bool) -> Result<Self, String> {
        if container_mode {
            let mut listeners = Vec::with_capacity(4);
            for _ in 0..4 {
                let listener = TcpListener::bind("0.0.0.0:0")
                    .map_err(|err| format!("cannot bind a task channel port: {err}"))?;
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
        let dir = socket_root.join(format!("task-{sequence}"));
        std::fs::create_dir_all(&dir)
            .map_err(|err| format!("cannot create task socket folder: {err}"))?;
        let _ = std::fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o777));
        let names = ["requests.sock", "stdout.sock", "stderr.sock", "logs.sock"];
        let mut listeners = Vec::with_capacity(4);
        for name in names {
            let path = dir.join(name);
            let listener = UnixListener::bind(&path)
                .map_err(|err| format!("cannot bind {}: {err}", path.display()))?;
            let _ = std::fs::set_permissions(
                &path,
                std::os::unix::fs::PermissionsExt::from_mode(0o777),
            );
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

    pub fn accept(&self, timeout: Duration) -> Result<[ChannelStream; 4], String> {
        let deadline = Instant::now() + timeout;
        let mut streams = Vec::with_capacity(4);
        match &self.listeners {
            Listeners::Unix(listeners) => {
                for listener in listeners {
                    listener
                        .set_nonblocking(true)
                        .map_err(|err| format!("cannot make task listener non-blocking: {err}"))?;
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
