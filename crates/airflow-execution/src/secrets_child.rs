//! Long-lived Python child for the configured `[secrets] backend`.
//!
//! A secrets backend class is user/provider code, so it only ever loads in Python
//! (`scripts/secrets_child.py`). This parent keeps a bounded pool of warm children: a request takes
//! a slot, writes one JSON line and reads one reply line under a timeout; a timed-out or broken
//! child is killed and replaced, and a child is recycled after a number of requests. Nothing here
//! imports user code, and no child exists unless a backend is configured and a lookup asks for one.
//!
//! The child never sends a secret back in an error: a failed backend call is reported by exception
//! class name only, so nothing it returns can leak a value into a response or a log.

use std::sync::OnceLock;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex, Semaphore};

const DEFAULT_POOL_SIZE: usize = 2;
const DEFAULT_TIMEOUT_SECS: u64 = 15;
const DEFAULT_RECYCLE_REQUESTS: u64 = 100;

/// Whether `[secrets] backend` names a backend. `backend_kwarg__*` overrides do not matter here:
/// the child asks Airflow's own configuration for the instance.
pub fn configured() -> bool {
    airflow_config::get("secrets", "backend").is_some_and(|value| !value.trim().is_empty())
}

/// The result of one backend lookup. A generic backend failure is `NotFound` because the reference
/// logs it and tries the next backend; only an authoritative deny stops the search.
pub enum Lookup<T> {
    Found(T),
    NotFound,
    Denied,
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
    kind: &'static str,
    team: Option<&'a str>,
    id: Option<&'a str>,
    key: Option<&'a str>,
}

#[derive(Deserialize)]
struct Reply {
    status: String,
    #[serde(default)]
    connection: Option<ConnectionValue>,
    #[serde(default)]
    value: Option<String>,
    #[serde(default)]
    class: Option<String>,
}

struct Worker {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    served: u64,
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

#[derive(Debug, Clone, Copy)]
enum Failure {
    Spawn,
    Timeout,
    Io,
    Protocol,
}

impl Failure {
    fn label(self) -> &'static str {
        match self {
            Failure::Spawn => "cannot start the child",
            Failure::Timeout => "the child timed out",
            Failure::Io => "the child went away",
            Failure::Protocol => "the child answered something that is not a reply",
        }
    }
}

impl Worker {
    async fn request(&mut self, line: &str, timeout: Duration) -> Result<Reply, Failure> {
        let write = async {
            self.stdin
                .write_all(line.as_bytes())
                .await
                .map_err(|_| Failure::Io)?;
            self.stdin.write_all(b"\n").await.map_err(|_| Failure::Io)?;
            self.stdin.flush().await.map_err(|_| Failure::Io)
        };
        tokio::time::timeout(timeout, write)
            .await
            .map_err(|_| Failure::Timeout)??;
        let mut response = String::new();
        let read = self.stdout.read_line(&mut response);
        match tokio::time::timeout(timeout, read)
            .await
            .map_err(|_| Failure::Timeout)?
        {
            Ok(0) | Err(_) => Err(Failure::Io),
            Ok(_) => serde_json::from_str(&response).map_err(|_| Failure::Protocol),
        }
    }
}

struct ChildPool {
    command: Vec<String>,
    timeout: Duration,
    recycle: u64,
    slots: Mutex<Vec<Worker>>,
    permits: Semaphore,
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

impl ChildPool {
    fn from_env() -> Option<Self> {
        if !configured() {
            return None;
        }
        let command = std::env::var("RUST_EXECUTION_SECRETS_CHILD")
            .map(|command| command.split_whitespace().map(str::to_string).collect())
            .unwrap_or_else(|_| {
                vec![
                    "python3".to_string(),
                    format!("{}/scripts/secrets_child.py", env!("CARGO_MANIFEST_DIR")),
                ]
            });
        let size = env_usize("RUST_EXECUTION_SECRETS_POOL", DEFAULT_POOL_SIZE);
        Some(ChildPool {
            command,
            timeout: Duration::from_secs(env_u64(
                "RUST_EXECUTION_SECRETS_TIMEOUT",
                DEFAULT_TIMEOUT_SECS,
            )),
            recycle: env_u64("RUST_EXECUTION_SECRETS_RECYCLE", DEFAULT_RECYCLE_REQUESTS),
            slots: Mutex::new(Vec::with_capacity(size)),
            permits: Semaphore::new(size),
        })
    }

    async fn keep(&self, worker: Worker) {
        if worker.served < self.recycle {
            self.slots.lock().await.push(worker);
        }
    }

    async fn lookup(&self, request: &Request<'_>) -> Lookup<Reply> {
        let Ok(_permit) = self.permits.acquire().await else {
            return Lookup::NotFound;
        };
        let existing = self.slots.lock().await.pop();
        let mut worker = match existing {
            Some(worker) => worker,
            None => match spawn(&self.command) {
                Ok(worker) => worker,
                Err(failure) => {
                    eprintln!(
                        "airflow-execution: secrets backend child: {}",
                        failure.label()
                    );
                    return Lookup::NotFound;
                }
            },
        };
        let Ok(line) = serde_json::to_string(request) else {
            return Lookup::NotFound;
        };
        match worker.request(&line, self.timeout).await {
            Ok(reply) => {
                worker.served += 1;
                let outcome = match reply.status.as_str() {
                    "ok" => Lookup::Found(reply),
                    "denied" => Lookup::Denied,
                    _ => {
                        if let Some(class) = &reply.class {
                            eprintln!("airflow-execution: secrets backend raised {class}");
                        }
                        Lookup::NotFound
                    }
                };
                self.keep(worker).await;
                outcome
            }
            Err(failure) => {
                eprintln!(
                    "airflow-execution: secrets backend child: {}",
                    failure.label()
                );
                // `worker` drops here, killing the child so the next request starts a fresh one.
                Lookup::NotFound
            }
        }
    }
}

fn spawn(command: &[String]) -> Result<Worker, Failure> {
    let (program, rest) = command.split_first().ok_or(Failure::Spawn)?;
    let mut process = Command::new(program)
        .args(rest)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| Failure::Spawn)?;
    let stdin = process.stdin.take().ok_or(Failure::Spawn)?;
    let stdout = process.stdout.take().ok_or(Failure::Spawn)?;
    if let Some(stderr) = process.stderr.take() {
        // Drain so the child cannot block on a full pipe; the content is discarded on purpose:
        // a backend traceback may quote a secret.
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(_)) = lines.next_line().await {}
        });
    }
    Ok(Worker {
        child: process,
        stdin,
        stdout: BufReader::new(stdout),
        served: 0,
    })
}

static POOL: OnceLock<Option<ChildPool>> = OnceLock::new();

fn pool() -> Option<&'static ChildPool> {
    POOL.get_or_init(ChildPool::from_env).as_ref()
}

/// The configured backend's connection for `conn_id`, scoped to `team`.
pub async fn connection(conn_id: &str, team: Option<&str>) -> Lookup<ConnectionValue> {
    let Some(pool) = pool() else {
        return Lookup::NotFound;
    };
    let request = Request {
        kind: "connection",
        team,
        id: Some(conn_id),
        key: None,
    };
    match pool.lookup(&request).await {
        Lookup::Found(reply) => match reply.connection {
            Some(connection) => Lookup::Found(connection),
            None => Lookup::NotFound,
        },
        Lookup::NotFound => Lookup::NotFound,
        Lookup::Denied => Lookup::Denied,
    }
}

/// The configured backend's variable value for `key`, scoped to `team`.
pub async fn variable(key: &str, team: Option<&str>) -> Lookup<String> {
    let Some(pool) = pool() else {
        return Lookup::NotFound;
    };
    let request = Request {
        kind: "variable",
        team,
        id: None,
        key: Some(key),
    };
    match pool.lookup(&request).await {
        Lookup::Found(reply) => match reply.value {
            Some(value) => Lookup::Found(value),
            None => Lookup::NotFound,
        },
        Lookup::NotFound => Lookup::NotFound,
        Lookup::Denied => Lookup::Denied,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_pool(script: &str, timeout: Duration, recycle: u64) -> ChildPool {
        ChildPool {
            command: vec!["sh".to_string(), "-c".to_string(), script.to_string()],
            timeout,
            recycle,
            slots: Mutex::new(Vec::new()),
            permits: Semaphore::new(1),
        }
    }

    fn variable_request() -> Request<'static> {
        Request {
            kind: "variable",
            team: None,
            id: None,
            key: Some("key"),
        }
    }

    #[tokio::test]
    async fn a_warm_child_answers_and_is_recycled() {
        let pool = test_pool(
            r#"while read line; do echo '{"status":"ok","value":"v"}'; done"#,
            Duration::from_secs(5),
            2,
        );
        for _ in 0..5 {
            match pool.lookup(&variable_request()).await {
                Lookup::Found(reply) => assert_eq!(reply.value.as_deref(), Some("v")),
                _ => panic!("expected a value"),
            }
        }
    }

    #[tokio::test]
    async fn a_denied_reply_is_authoritative() {
        let pool = test_pool(
            r#"while read line; do echo '{"status":"denied","class":"Denied"}'; done"#,
            Duration::from_secs(5),
            100,
        );
        assert!(matches!(
            pool.lookup(&variable_request()).await,
            Lookup::Denied
        ));
    }

    #[tokio::test]
    async fn a_silent_child_times_out_and_is_replaced() {
        let pool = test_pool("sleep 60", Duration::from_millis(100), 100);
        assert!(matches!(
            pool.lookup(&variable_request()).await,
            Lookup::NotFound
        ));
        assert!(matches!(
            pool.lookup(&variable_request()).await,
            Lookup::NotFound
        ));
    }
}
