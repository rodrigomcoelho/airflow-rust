//! Long-lived Python bridge for one worker slot (W1).
//!
//! The bridge imports Airflow once and runs one workload per length-prefixed frame on stdin/stdout
//! (4-byte big-endian length + UTF-8 JSON), still through `BaseExecutor.run_workload`. The task
//! runner is forked/spawned by the supervisor inside Python, so user Dag code never runs in this
//! interpreter. A bridge is recycled after `RUST_WORKER_BRIDGE_MAX_TASKS` workloads (default 100)
//! and replaced after a crash, timeout, malformed reply, rejection or non-zero workload exit.

use std::io::{Read, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

pub const BRIDGE_SCRIPT: &str = include_str!("../../../scripts/worker_bridge.py");
const MAX_FRAME: usize = 64 * 1024 * 1024;
const DEFAULT_MAX_TASKS: usize = 100;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
const RECYCLE_GRACE: Duration = Duration::from_secs(5);

/// One-off container from the worker image, so the task keeps the dags folder, logs volume and env.
pub const CONTAINER_BRIDGE: [&str; 14] = [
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
    "-e",
    "USER=default",
    "-e",
    "LOGNAME=default",
];

#[derive(Debug, Clone)]
pub struct BridgeConfig {
    pub command: Vec<String>,
    pub env: Vec<(String, String)>,
    pub max_tasks: usize,
    pub timeout: Option<Duration>,
    pub startup_timeout: Duration,
}

impl BridgeConfig {
    pub fn from_env() -> Self {
        // Same resolution as the worker's own API client: `RUST_WORKER_EXECUTION_URL`, then the
        // inherited `[core] execution_api_server_url`, then the `[api]` address.
        let execution_url = crate::api::resolve_base_url();
        // `RUST_WORKER_PYTHON` runs the bridge in the worker's namespace (production compose is
        // already inside the image); otherwise a harness worker on the host uses a container.
        let (command, env) = match std::env::var("RUST_WORKER_PYTHON").ok() {
            Some(python) => (
                vec![python, "-c".to_string(), BRIDGE_SCRIPT.to_string()],
                vec![(
                    "AIRFLOW__CORE__EXECUTION_API_SERVER_URL".to_string(),
                    execution_url,
                )],
            ),
            None => {
                let mut command: Vec<String> = CONTAINER_BRIDGE
                    .iter()
                    .map(|argument| argument.to_string())
                    .collect();
                command.push("-e".to_string());
                command.push(format!(
                    "AIRFLOW__CORE__EXECUTION_API_SERVER_URL={execution_url}"
                ));
                command.extend(
                    [
                        "--entrypoint",
                        "python",
                        "airflow-worker",
                        "-c",
                        BRIDGE_SCRIPT,
                    ]
                    .into_iter()
                    .map(str::to_string),
                );
                (command, Vec::new())
            }
        };
        // Same idea as `[celery] worker_max_tasks_per_child`: cap interpreter state and RSS growth.
        let max_tasks = std::env::var("RUST_WORKER_BRIDGE_MAX_TASKS")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(DEFAULT_MAX_TASKS);
        // No default task timeout: Airflow tasks may legitimately run for hours.
        let timeout = std::env::var("RUST_WORKER_BRIDGE_TIMEOUT_SECS")
            .ok()
            .and_then(|value| value.trim().parse::<f64>().ok())
            .filter(|value| *value > 0.0)
            .map(Duration::from_secs_f64);
        Self {
            command,
            env,
            max_tasks,
            timeout,
            startup_timeout: STARTUP_TIMEOUT,
        }
    }
}

#[derive(Debug, serde::Deserialize)]
struct Reply {
    #[serde(default)]
    ready: bool,
    #[serde(default)]
    ok: bool,
    #[serde(default)]
    exit_code: i32,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Debug)]
pub enum BridgeError {
    Spawn(std::io::Error),
    Send(std::io::Error),
    Timeout(Duration),
    Closed(String),
    Protocol(String),
    Workload(String),
}

impl std::fmt::Display for BridgeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BridgeError::Spawn(err) => write!(formatter, "cannot start the bridge: {err}"),
            BridgeError::Send(err) => write!(formatter, "cannot send a workload frame: {err}"),
            BridgeError::Timeout(limit) => {
                write!(
                    formatter,
                    "bridge did not answer within {:.1}s",
                    limit.as_secs_f64()
                )
            }
            BridgeError::Closed(message) | BridgeError::Protocol(message) => {
                write!(formatter, "{message}")
            }
            BridgeError::Workload(message) => {
                write!(formatter, "bridge rejected the workload: {message}")
            }
        }
    }
}

impl std::error::Error for BridgeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            BridgeError::Spawn(err) | BridgeError::Send(err) => Some(err),
            _ => None,
        }
    }
}

/// The warm Python process owned by one worker slot.
pub struct Bridge {
    slot: usize,
    config: BridgeConfig,
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    replies: Option<Receiver<Result<Vec<u8>, String>>>,
    handled: usize,
}

impl Bridge {
    pub fn new(slot: usize, config: BridgeConfig) -> Self {
        Self {
            slot,
            config,
            child: None,
            stdin: None,
            replies: None,
            handled: 0,
        }
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(Child::id)
    }

    pub fn slot(&self) -> usize {
        self.slot
    }

    fn alive(&mut self) -> bool {
        matches!(self.child.as_mut().map(Child::try_wait), Some(Ok(None)))
    }

    /// Run one serialized workload on the cached bridge, starting it on first use or after any
    /// failure/recycle. A cached bridge that dies between tasks is replaced once before replaying
    /// the frame; a bridge that dies after receiving a frame is not replayed.
    pub fn run(&mut self, payload: &str) -> Result<i32, BridgeError> {
        let frame = encode_frame(payload);
        let reused = self.alive();
        if !reused {
            self.stop(Duration::ZERO);
            self.start()?;
        }
        if let Err(err) = self.send(&frame) {
            if !reused {
                self.stop(Duration::ZERO);
                return Err(err);
            }
            self.stop(Duration::ZERO);
            self.start()?;
            if let Err(err) = self.send(&frame) {
                self.stop(Duration::ZERO);
                return Err(err);
            }
        }
        let reply = match self.next_reply(self.config.timeout) {
            Ok(reply) => reply,
            Err(err) => {
                self.stop(Duration::ZERO);
                return Err(err);
            }
        };
        if !reply.ok {
            self.stop(Duration::ZERO);
            return Err(BridgeError::Workload(
                reply.error.unwrap_or_else(|| "unknown error".to_string()),
            ));
        }
        self.handled += 1;
        if reply.exit_code != 0 {
            // A failed workload is a dirty exit: recycle so no interpreter state leaks to retries.
            self.stop(Duration::ZERO);
        } else if self.handled >= self.config.max_tasks {
            self.stop(RECYCLE_GRACE);
        } else if !self.alive() {
            self.stop(Duration::ZERO);
        }
        Ok(reply.exit_code)
    }

    fn start(&mut self) -> Result<(), BridgeError> {
        self.stop(Duration::ZERO);
        let Some((program, arguments)) = self.config.command.split_first() else {
            return Err(BridgeError::Protocol("empty bridge command".to_string()));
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
        let mut child = command.spawn().map_err(BridgeError::Spawn)?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| BridgeError::Protocol("bridge stdin is not piped".to_string()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| BridgeError::Protocol("bridge stdout is not piped".to_string()))?;
        let (sender, replies) = mpsc::channel();
        thread::spawn(move || read_replies(stdout, sender));
        self.child = Some(child);
        self.stdin = Some(stdin);
        self.replies = Some(replies);
        self.handled = 0;
        match self.next_reply(Some(self.config.startup_timeout)) {
            Ok(reply) if reply.ready => {
                if let Some(pid) = self.pid() {
                    eprintln!("airflow-worker: slot {} bridge pid={pid} ready", self.slot);
                }
                Ok(())
            }
            Ok(_) => {
                self.stop(Duration::ZERO);
                Err(BridgeError::Protocol(
                    "bridge started without a ready frame".to_string(),
                ))
            }
            Err(err) => {
                self.stop(Duration::ZERO);
                Err(err)
            }
        }
    }

    fn send(&mut self, frame: &[u8]) -> Result<(), BridgeError> {
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| BridgeError::Protocol("bridge stdin is closed".to_string()))?;
        stdin
            .write_all(frame)
            .and_then(|()| stdin.flush())
            .map_err(BridgeError::Send)
    }

    fn next_reply(&mut self, timeout: Option<Duration>) -> Result<Reply, BridgeError> {
        let replies = self
            .replies
            .as_ref()
            .ok_or_else(|| BridgeError::Protocol("bridge is not running".to_string()))?;
        let frame = match timeout {
            Some(limit) => match replies.recv_timeout(limit) {
                Ok(frame) => frame,
                Err(RecvTimeoutError::Timeout) => return Err(BridgeError::Timeout(limit)),
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(BridgeError::Closed(
                        "bridge closed its reply stream".to_string(),
                    ));
                }
            },
            None => replies
                .recv()
                .map_err(|_| BridgeError::Closed("bridge closed its reply stream".to_string()))?,
        };
        let body = frame.map_err(BridgeError::Closed)?;
        serde_json::from_slice(&body)
            .map_err(|err| BridgeError::Protocol(format!("invalid bridge reply: {err}")))
    }

    /// Close stdin so an idle bridge exits cleanly, then kill it if it misses `grace`.
    fn stop(&mut self, grace: Duration) {
        self.stdin.take();
        self.replies.take();
        let Some(mut child) = self.child.take() else {
            return;
        };
        if !grace.is_zero() {
            let deadline = Instant::now() + grace;
            while Instant::now() < deadline {
                match child.try_wait() {
                    Ok(Some(_)) => return,
                    Ok(None) => thread::sleep(Duration::from_millis(20)),
                    Err(_) => break,
                }
            }
        }
        let _ = child.kill();
        let _ = child.wait();
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        self.stop(RECYCLE_GRACE);
    }
}

fn encode_frame(payload: &str) -> Vec<u8> {
    let body = payload.as_bytes();
    let length = u32::try_from(body.len()).expect("workload frame fits in u32");
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(body);
    frame
}

fn read_frame(reader: &mut impl Read) -> Result<Option<Vec<u8>>, String> {
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(format!("cannot read bridge reply header: {err}")),
    }
    let length = u32::from_be_bytes(header) as usize;
    if length > MAX_FRAME {
        return Err(format!("bridge reply is too large: {length} bytes"));
    }
    let mut body = vec![0u8; length];
    reader
        .read_exact(&mut body)
        .map_err(|err| format!("cannot read bridge reply body: {err}"))?;
    Ok(Some(body))
}

fn read_replies(mut stdout: impl Read, sender: mpsc::Sender<Result<Vec<u8>, String>>) {
    loop {
        let outcome = match read_frame(&mut stdout) {
            Ok(Some(body)) => Ok(body),
            Ok(None) => Err("bridge closed its reply stream".to_string()),
            Err(err) => Err(err),
        };
        let failed = outcome.is_err();
        if sender.send(outcome).is_err() || failed {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::path::PathBuf;

    const FAKE_BRIDGE: &str = r#"
import json, os, struct, sys, time

def read(size):
    data = b""
    while len(data) < size:
        chunk = sys.stdin.buffer.read(size - len(data))
        if not chunk:
            return None
        data += chunk
    return data

def write(payload):
    body = json.dumps(payload).encode()
    sys.stdout.buffer.write(struct.pack(">I", len(body)) + body)
    sys.stdout.buffer.flush()

mode = os.environ["FAKE_MODE"]
marker = os.environ.get("FAKE_MARKER", "")
first = bool(marker) and not os.path.exists(marker)
if first:
    open(marker, "w").close()
write({"ok": True} if mode == "bad_ready" else {"ready": True})
if mode == "exit_after_ready":
    sys.exit(0)
while True:
    header = read(4)
    if header is None:
        break
    if read(struct.unpack(">I", header)[0]) is None:
        break
    if mode == "crash_once" and first:
        os._exit(7)
    if mode == "hang_once" and first:
        time.sleep(30)
    if mode == "exit_after_one":
        write({"ok": True, "exit_code": 0})
        sys.exit(0)
    if mode == "exit_code":
        write({"ok": True, "exit_code": 3})
        continue
    if mode == "reject":
        write({"ok": False, "error": "bad workload"})
        continue
    write({"ok": True, "exit_code": 0})
"#;

    fn marker(name: &str) -> String {
        let path: PathBuf = std::env::temp_dir().join(format!(
            "airflow-worker-bridge-{name}-{}.marker",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        path.to_string_lossy().into_owned()
    }

    fn config(mode: &str, marker: Option<&str>, max_tasks: usize) -> BridgeConfig {
        let mut env = vec![("FAKE_MODE".to_string(), mode.to_string())];
        if let Some(path) = marker {
            env.push(("FAKE_MARKER".to_string(), path.to_string()));
        }
        let python = std::env::var("PYTHON").unwrap_or_else(|_| "python3".to_string());
        BridgeConfig {
            command: vec![python, "-c".to_string(), FAKE_BRIDGE.to_string()],
            env,
            max_tasks,
            timeout: None,
            startup_timeout: Duration::from_secs(5),
        }
    }

    #[test]
    fn frames_are_length_prefixed() {
        let frame = encode_frame("{\"a\":1}");
        assert_eq!(&frame[..4], &[0, 0, 0, 7]);
        let mut reader = Cursor::new(frame.clone());
        assert_eq!(
            read_frame(&mut reader).expect("frame"),
            Some(b"{\"a\":1}".to_vec())
        );
        assert_eq!(read_frame(&mut reader).expect("eof"), None);

        let mut oversized = Cursor::new(((MAX_FRAME as u32) + 1).to_be_bytes());
        assert!(read_frame(&mut oversized).is_err());
    }

    #[test]
    fn reuses_one_process_and_recycles_after_max_tasks() {
        let mut bridge = Bridge::new(0, config("ok", None, 3));
        assert_eq!(bridge.run("one").expect("first"), 0);
        let first = bridge.pid().expect("running");
        assert_eq!(bridge.run("two").expect("second"), 0);
        assert_eq!(bridge.pid(), Some(first));
        assert_eq!(bridge.run("three").expect("third"), 0);
        assert_eq!(bridge.pid(), None);
        assert_eq!(bridge.run("four").expect("fourth"), 0);
        assert_ne!(bridge.pid(), Some(first));
    }

    #[test]
    fn recovers_after_a_crash_mid_task() {
        let path = marker("crash");
        let mut bridge = Bridge::new(0, config("crash_once", Some(&path), 100));
        assert!(matches!(
            bridge.run("one"),
            Err(BridgeError::Closed(_) | BridgeError::Protocol(_))
        ));
        assert_eq!(bridge.run("two").expect("fresh bridge"), 0);
        let pid = bridge.pid().expect("running");
        assert_eq!(bridge.run("three").expect("reused bridge"), 0);
        assert_eq!(bridge.pid(), Some(pid));
    }

    #[test]
    fn recycles_after_a_failed_workload_and_after_a_dirty_exit() {
        let mut failed = Bridge::new(0, config("exit_code", None, 100));
        assert_eq!(failed.run("one").expect("exit code"), 3);
        assert_eq!(failed.pid(), None);

        let mut dirty = Bridge::new(0, config("exit_after_one", None, 100));
        assert_eq!(dirty.run("one").expect("first"), 0);
        let first = dirty.pid();
        thread::sleep(Duration::from_millis(100));
        assert_eq!(dirty.run("two").expect("second"), 0);
        assert_ne!(dirty.pid(), first);
    }

    #[test]
    fn times_out_and_restarts_within_the_task_timeout() {
        let path = marker("hang");
        let mut config = config("hang_once", Some(&path), 100);
        config.timeout = Some(Duration::from_millis(150));
        let mut bridge = Bridge::new(0, config);
        assert!(matches!(bridge.run("one"), Err(BridgeError::Timeout(_))));
        assert_eq!(bridge.run("two").expect("fresh bridge"), 0);
        assert!(bridge.pid().is_some());
    }

    #[test]
    fn reports_rejected_workloads_and_missing_ready_frames() {
        let mut rejected = Bridge::new(0, config("reject", None, 100));
        assert!(matches!(
            rejected.run("one"),
            Err(BridgeError::Workload(message)) if message == "bad workload"
        ));

        let mut missing = Bridge::new(0, config("bad_ready", None, 100));
        assert!(matches!(
            missing.run("one"),
            Err(BridgeError::Protocol(message)) if message.contains("ready")
        ));
    }
}
