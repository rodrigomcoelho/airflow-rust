//! Long-lived Python child for the configured `[secrets] backend`.
//!
//! A secrets backend class is user/provider code, so it only ever loads in Python
//! (`scripts/secrets_child.py`). One child serves lookup requests concurrently: each request line
//! carries a request number, the child runs the backend call in its thread pool (the reference's
//! sync route already runs backends in one), and a reader task here dispatches replies back by that
//! number. Per-request timeouts fail only that request; a child that is dead is replaced at once,
//! and one that keeps timing out is retired after a few in a row. Recycling drains: the child
//! stops receiving new requests and exits after its in-flight ones answer, so nothing in flight is
//! ever killed.
//!
//! Nothing here imports user code, and no child exists unless a backend is configured and a
//! lookup asks for one. The child never sends a secret back in an error: a failed backend call is
//! reported by exception class name and backend class only.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child as Process, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex, Semaphore, oneshot};

/// The child is embedded so any way of running the binary (image, chart, plain `docker run`) has
/// it; it is passed as `python -c <script>`, like the triggerer child.
const CHILD: &str = include_str!("../../../scripts/secrets_child.py");
const DEFAULT_TIMEOUT_SECS: u64 = 15;
const DEFAULT_SPAWN_TIMEOUT_SECS: u64 = 60;
const DEFAULT_RECYCLE_REQUESTS: u64 = 10_000;
const DEFAULT_CONCURRENCY: usize = 32;
const MAX_CONSECUTIVE_TIMEOUTS: u32 = 3;

/// Whether `[secrets] backend` names a backend. `backend_kwarg__*` overrides do not matter here:
/// the child asks Airflow's own configuration for the instance.
pub fn configured() -> bool {
    airflow_config::get("secrets", "backend").is_some_and(|value| !value.trim().is_empty())
}

/// The result of one backend lookup. A generic backend failure is `NotFound` because the
/// reference logs it and tries the next backend; an authoritative deny stops the search, and a
/// failure of the child itself is `Failed` (a 500, never a silent fall-through).
pub enum Lookup<T> {
    Found(T),
    NotFound,
    Denied,
    Failed,
}

/// One connection as a backend returned it, already plaintext.
#[derive(Debug, Deserialize)]
pub struct ConnectionValue {
    pub conn_id: String,
    pub conn_type: Option<String>,
    pub host: Option<String>,
    pub schema: Option<String>,
    pub login: Option<String>,
    pub password: Option<String>,
    pub port: Option<i32>,
    pub extra: Option<String>,
}

#[derive(Serialize)]
struct Request<'a> {
    request: u64,
    kind: &'static str,
    team: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    conn_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
struct Reply {
    #[serde(default)]
    request: u64,
    status: String,
    #[serde(default)]
    connection: Option<ConnectionValue>,
    #[serde(default)]
    value: Option<String>,
    #[serde(default)]
    class: Option<String>,
    #[serde(default)]
    backend: Option<String>,
}

/// One warm child: its process, the protocol pipe and the replies still expected from it.
struct Child {
    // Held only so `kill_on_drop` runs when the last `Arc` goes away.
    _process: Mutex<Process>,
    stdin: Mutex<Option<ChildStdin>>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Reply>>>>,
    ready: tokio::sync::watch::Receiver<bool>,
    served: AtomicU64,
}

struct PoolState {
    active: Option<Arc<Child>>,
    /// A replacement started at the recycle limit; requests keep using `active` until it is ready.
    warming: Option<Arc<Child>>,
    draining: Vec<Arc<Child>>,
    consecutive_timeouts: u32,
}

struct Pool {
    command: Vec<String>,
    timeout: Duration,
    spawn_timeout: Duration,
    recycle: u64,
    permits: Semaphore,
    state: Mutex<PoolState>,
    next_request: AtomicU64,
}

#[derive(Debug, Clone, Copy)]
enum Failure {
    Spawn,
    Timeout,
    Dead,
}

impl Failure {
    fn label(self) -> &'static str {
        match self {
            Failure::Spawn => "cannot start the child",
            Failure::Timeout => "the child timed out",
            Failure::Dead => "the child went away",
        }
    }
}

#[derive(Clone, Copy)]
enum Target<'a> {
    Connection(&'a str),
    Variable(&'a str),
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

impl Pool {
    fn from_env() -> Option<Self> {
        if !configured() {
            return None;
        }
        let command = std::env::var("RUST_EXECUTION_SECRETS_CHILD")
            .map(|command| command.split_whitespace().map(str::to_string).collect())
            .unwrap_or_else(|_| vec!["python3".to_string()]);
        Some(Pool {
            command,
            timeout: Duration::from_secs(env_u64(
                "RUST_EXECUTION_SECRETS_TIMEOUT",
                DEFAULT_TIMEOUT_SECS,
            )),
            spawn_timeout: Duration::from_secs(env_u64(
                "RUST_EXECUTION_SECRETS_SPAWN_TIMEOUT",
                DEFAULT_SPAWN_TIMEOUT_SECS,
            )),
            recycle: env_u64("RUST_EXECUTION_SECRETS_RECYCLE", DEFAULT_RECYCLE_REQUESTS),
            permits: Semaphore::new(env_usize(
                "RUST_EXECUTION_SECRETS_CONCURRENCY",
                DEFAULT_CONCURRENCY,
            )),
            state: Mutex::new(PoolState {
                active: None,
                warming: None,
                draining: Vec::new(),
                consecutive_timeouts: 0,
            }),
            next_request: AtomicU64::new(1),
        })
    }

    /// The active child, started on first use and ready to serve. A warmed replacement is swapped
    /// in here once it is ready; until then requests keep using the old child.
    async fn child(&self) -> Result<Arc<Child>, Failure> {
        let child = {
            let mut state = self.state.lock().await;
            if let Some(warming) = state.warming.clone() {
                match warming.ready.has_changed() {
                    Ok(_) if *warming.ready.borrow() => {
                        state.warming = None;
                        if let Some(old) = state.active.replace(Arc::clone(&warming)) {
                            state.draining.push(old);
                        }
                    }
                    // The replacement died before it was ready; keep the old child and retry later.
                    Err(_) => state.warming = None,
                    _ => {}
                }
            }
            match &state.active {
                Some(child) => Arc::clone(child),
                None => {
                    let child = Arc::new(spawn(&self.command)?);
                    state.active = Some(Arc::clone(&child));
                    child
                }
            }
        };
        self.await_ready(&child).await?;
        Ok(child)
    }

    /// Wait for the child's `ready` line; Airflow's import is part of starting it, so this has its
    /// own budget instead of the request timeout.
    async fn await_ready(&self, child: &Arc<Child>) -> Result<(), Failure> {
        let mut ready = child.ready.clone();
        if *ready.borrow() {
            return Ok(());
        }
        let wait = async {
            while !*ready.borrow() {
                if ready.changed().await.is_err() {
                    return false;
                }
            }
            true
        };
        match tokio::time::timeout(self.spawn_timeout, wait).await {
            Ok(true) => Ok(()),
            Ok(false) => {
                self.retire(child).await;
                Err(Failure::Dead)
            }
            Err(_) => {
                self.retire(child).await;
                Err(Failure::Timeout)
            }
        }
    }

    /// Stop sending to `child`; its in-flight requests finish and it is closed afterwards.
    async fn retire(&self, child: &Arc<Child>) {
        let mut state = self.state.lock().await;
        if state
            .active
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, child))
        {
            state.active = None;
            state.consecutive_timeouts = 0;
        }
        if !state
            .draining
            .iter()
            .any(|draining| Arc::ptr_eq(draining, child))
        {
            state.draining.push(Arc::clone(child));
        }
    }

    /// Close the stdin of drained children that have answered everything, so they exit on EOF.
    async fn finish_draining(&self) {
        let draining: Vec<Arc<Child>> = self.state.lock().await.draining.clone();
        let mut finished: Vec<Arc<Child>> = Vec::new();
        for child in &draining {
            if child.pending.lock().await.is_empty() {
                child.stdin.lock().await.take();
                finished.push(Arc::clone(child));
            }
        }
        if !finished.is_empty() {
            let mut state = self.state.lock().await;
            state
                .draining
                .retain(|child| !finished.iter().any(|done| Arc::ptr_eq(child, done)));
        }
    }

    /// One request, retried once on a fresh child when the warm one turns out to be dead.
    async fn lookup(&self, target: &Target<'_>, team: Option<&str>) -> Result<Reply, Failure> {
        let _permit = self.permits.acquire().await.map_err(|_| Failure::Dead)?;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let child = match self.child().await {
                Ok(child) => child,
                Err(Failure::Dead) if attempt == 1 => continue,
                Err(failure) => return Err(failure),
            };
            let number = self.next_request.fetch_add(1, Ordering::Relaxed) + 1;
            let request = Request {
                request: number,
                kind: match *target {
                    Target::Connection(_) => "connection",
                    Target::Variable(_) => "variable",
                },
                team,
                conn_id: match *target {
                    Target::Connection(conn_id) => Some(conn_id),
                    Target::Variable(_) => None,
                },
                key: match *target {
                    Target::Variable(key) => Some(key),
                    Target::Connection(_) => None,
                },
            };
            let Ok(line) = serde_json::to_string(&request) else {
                return Err(Failure::Dead);
            };
            let (sender, receiver) = oneshot::channel();
            child.pending.lock().await.insert(number, sender);
            let written = {
                let mut stdin = child.stdin.lock().await;
                match stdin.as_mut() {
                    Some(stdin) => tokio::time::timeout(self.timeout, async {
                        stdin.write_all(line.as_bytes()).await?;
                        stdin.write_all(b"\n").await?;
                        stdin.flush().await
                    })
                    .await
                    .map(|result| result.is_ok()),
                    None => Ok(false),
                }
            };
            if !matches!(written, Ok(true)) {
                child.pending.lock().await.remove(&number);
                self.retire(&child).await;
                self.finish_draining().await;
                if attempt == 1 {
                    continue;
                }
                return Err(Failure::Dead);
            }
            match tokio::time::timeout(self.timeout, receiver).await {
                Ok(Ok(reply)) => {
                    self.succeeded(&child).await;
                    self.finish_draining().await;
                    return Ok(reply);
                }
                Ok(Err(_)) => {
                    // The reader dropped the sender on EOF: the child died.
                    self.retire(&child).await;
                    self.finish_draining().await;
                    if attempt == 1 {
                        continue;
                    }
                    return Err(Failure::Dead);
                }
                Err(_) => {
                    child.pending.lock().await.remove(&number);
                    self.timed_out(&child).await;
                    self.finish_draining().await;
                    return Err(Failure::Timeout);
                }
            }
        }
    }

    async fn succeeded(&self, child: &Arc<Child>) {
        child.served.fetch_add(1, Ordering::Relaxed);
        let mut state = self.state.lock().await;
        if !state
            .active
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, child))
        {
            return;
        }
        state.consecutive_timeouts = 0;
        if child.served.load(Ordering::Relaxed) >= self.recycle && state.warming.is_none() {
            // Start the replacement now but keep serving from `child`: swapping happens in
            // `child()` once the new process has reported ready.
            if let Ok(warming) = spawn(&self.command) {
                state.warming = Some(Arc::new(warming));
            }
        }
    }

    async fn timed_out(&self, child: &Arc<Child>) {
        let mut state = self.state.lock().await;
        if state
            .active
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, child))
        {
            state.consecutive_timeouts += 1;
            if state.consecutive_timeouts >= MAX_CONSECUTIVE_TIMEOUTS {
                state.consecutive_timeouts = 0;
                state.draining.push(Arc::clone(child));
                // A replacement may already be warming; otherwise the next request starts one.
                state.active = state.warming.take();
            }
        }
    }
}

fn spawn(command: &[String]) -> Result<Child, Failure> {
    let (program, rest) = command.split_first().ok_or(Failure::Spawn)?;
    let mut process = Command::new(program)
        .args(rest)
        .arg("-c")
        .arg(CHILD)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| Failure::Spawn)?;
    let stdin = process.stdin.take().ok_or(Failure::Spawn)?;
    let stdout = process.stdout.take().ok_or(Failure::Spawn)?;
    if let Some(stderr) = process.stderr.take() {
        // Drain so the child cannot block on a full pipe; content is discarded on purpose
        // because a backend traceback may quote a secret.
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(_)) = lines.next_line().await {}
        });
    }
    let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Reply>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let (ready_tx, ready_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(read_replies(stdout, Arc::clone(&pending), ready_tx));
    Ok(Child {
        _process: Mutex::new(process),
        stdin: Mutex::new(Some(stdin)),
        pending,
        ready: ready_rx,
        served: AtomicU64::new(0),
    })
}

/// Read protocol lines and hand each reply to the request waiting for its number. On EOF every
/// waiter is dropped so it fails at once instead of waiting for its timeout.
async fn read_replies(
    stdout: ChildStdout,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Reply>>>>,
    ready: tokio::sync::watch::Sender<bool>,
) {
    let mut lines = BufReader::new(stdout).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(reply) = serde_json::from_str::<Reply>(&line) else {
            continue;
        };
        if reply.status == "ready" {
            let _ = ready.send(true);
            continue;
        }
        if let Some(sender) = pending.lock().await.remove(&reply.request) {
            let _ = sender.send(reply);
        }
    }
    drop(ready);
    pending.lock().await.clear();
}

static POOL: std::sync::OnceLock<Option<Pool>> = std::sync::OnceLock::new();

fn pool() -> Option<&'static Pool> {
    POOL.get_or_init(Pool::from_env).as_ref()
}

/// The configured backend's connection for `conn_id`, scoped to `team`.
pub async fn connection(conn_id: &str, team: Option<&str>) -> Lookup<ConnectionValue> {
    let Some(pool) = pool() else {
        return Lookup::NotFound;
    };
    match pool.lookup(&Target::Connection(conn_id), team).await {
        Ok(reply) => match reply.status.as_str() {
            "ok" => reply.connection.map_or(Lookup::NotFound, Lookup::Found),
            "denied" => Lookup::Denied,
            _ => {
                log_backend_error(&reply, "connection", conn_id);
                Lookup::NotFound
            }
        },
        Err(failure) => {
            eprintln!(
                "airflow-execution: secrets backend child: {}",
                failure.label()
            );
            Lookup::Failed
        }
    }
}

/// The configured backend's variable value for `key`, scoped to `team`.
pub async fn variable(key: &str, team: Option<&str>) -> Lookup<String> {
    let Some(pool) = pool() else {
        return Lookup::NotFound;
    };
    match pool.lookup(&Target::Variable(key), team).await {
        Ok(reply) => match reply.status.as_str() {
            "ok" => reply.value.map_or(Lookup::NotFound, Lookup::Found),
            "denied" => Lookup::Denied,
            _ => {
                log_backend_error(&reply, "variable", key);
                Lookup::NotFound
            }
        },
        Err(failure) => {
            eprintln!(
                "airflow-execution: secrets backend child: {}",
                failure.label()
            );
            Lookup::Failed
        }
    }
}

/// The reference logs the backend class and target, never the exception message.
fn log_backend_error(reply: &Reply, kind: &str, target: &str) {
    eprintln!(
        "airflow-execution: secrets backend {} raised {} for {kind} '{target}'",
        reply.backend.as_deref().unwrap_or("?"),
        reply.class.as_deref().unwrap_or("?"),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_pool(script: &str, timeout: Duration, recycle: u64) -> Pool {
        Pool {
            command: vec!["python3".to_string(), "-c".to_string(), script.to_string()],
            timeout,
            spawn_timeout: Duration::from_secs(5),
            recycle,
            permits: Semaphore::new(4),
            state: Mutex::new(PoolState {
                active: None,
                warming: None,
                draining: Vec::new(),
                consecutive_timeouts: 0,
            }),
            next_request: AtomicU64::new(0),
        }
    }

    const ECHO: &str = r#"
import json, sys
print(json.dumps({"status": "ready"}), flush=True)
for line in sys.stdin:
    request = json.loads(line)
    print(json.dumps({"request": request["request"], "status": "ok", "value": "v"}), flush=True)
"#;

    #[tokio::test]
    async fn a_warm_child_answers_and_is_recycled() {
        let pool = test_pool(ECHO, Duration::from_secs(5), 2);
        for _ in 0..5 {
            match pool.lookup(&Target::Variable("key"), None).await {
                Ok(reply) => assert_eq!(reply.value.as_deref(), Some("v")),
                Err(failure) => panic!("expected a value, got {failure:?}"),
            }
        }
    }

    #[tokio::test]
    async fn replies_are_dispatched_by_request_number() {
        // Answer the second request first: a read that just took the next line would mix them up.
        let script = r#"
import json, sys
print(json.dumps({"status": "ready"}), flush=True)
first = json.loads(sys.stdin.readline())
second = json.loads(sys.stdin.readline())
for request in (second, first):
    print(json.dumps({"request": request["request"], "status": "ok",
                      "value": request["key"]}), flush=True)
"#;
        let pool = test_pool(script, Duration::from_secs(5), 100);
        let (a, b) = tokio::join!(
            pool.lookup(&Target::Variable("a"), None),
            pool.lookup(&Target::Variable("b"), None),
        );
        let a = a.expect("first reply");
        let b = b.expect("second reply");
        assert_eq!(a.value.as_deref(), Some("a"));
        assert_eq!(b.value.as_deref(), Some("b"));
    }

    #[tokio::test]
    async fn recycling_does_not_wait_for_the_replacement() {
        // The child takes half a second to import; after the recycle limit the old one must keep
        // answering while the replacement warms up.
        let script = r#"
import json, sys, time
time.sleep(0.5)
print(json.dumps({"status": "ready"}), flush=True)
for line in sys.stdin:
    request = json.loads(line)
    print(json.dumps({"request": request["request"], "status": "ok", "value": "v"}), flush=True)
"#;
        let pool = test_pool(script, Duration::from_secs(5), 2);
        pool.lookup(&Target::Variable("key"), None)
            .await
            .expect("the first lookup pays the start");
        for _ in 0..6 {
            let started = std::time::Instant::now();
            pool.lookup(&Target::Variable("key"), None)
                .await
                .expect("served");
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_millis(300),
                "waited {elapsed:?} for a replacement"
            );
        }
    }

    #[tokio::test]
    async fn a_denied_reply_is_authoritative() {
        let script = r#"
import json, sys
print(json.dumps({"status": "ready"}), flush=True)
for line in sys.stdin:
    request = json.loads(line)
    print(json.dumps({"request": request["request"], "status": "denied"}), flush=True)
"#;
        let pool = test_pool(script, Duration::from_secs(5), 100);
        let reply = pool
            .lookup(&Target::Variable("key"), None)
            .await
            .expect("reply");
        assert_eq!(reply.status, "denied");
    }

    #[tokio::test]
    async fn a_silent_child_times_out() {
        let pool = test_pool(
            "import json, time; print(json.dumps({\"status\": \"ready\"}), flush=True); time.sleep(60)",
            Duration::from_millis(100),
            100,
        );
        let failure = pool
            .lookup(&Target::Variable("key"), None)
            .await
            .expect_err("must time out");
        assert!(matches!(failure, Failure::Timeout), "{failure:?}");
    }

    #[tokio::test]
    async fn a_child_that_exits_is_replaced_once_then_fails() {
        let pool = test_pool("import os; os._exit(1)", Duration::from_secs(5), 100);
        let failure = pool
            .lookup(&Target::Variable("key"), None)
            .await
            .expect_err("must fail");
        assert!(matches!(failure, Failure::Dead), "{failure:?}");
    }
}
