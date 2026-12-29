//! Plugin listeners of the writes the API serves (`_emit_state_listener_hooks`,
//! `patch_dag_run_state`, `register_asset_change`) and of the Dag runs the scheduler starts or
//! finishes. Rust calls one long-lived Python child
//! (`RUST_API_LISTENER_CHILD`) after it commits and before it builds the response. The reference
//! calls them before its commit; here no row lock is held, so a listener that writes the same rows
//! cannot stall the request. A listener error or a dead child is logged and never fails it.

use std::process::Stdio;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;

const TIMEOUT: Duration = Duration::from_secs(120);

static ENABLED: AtomicBool = AtomicBool::new(false);

struct Host {
    // Held so that dropping the host kills the child.
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

fn command() -> Option<String> {
    std::env::var("RUST_API_LISTENER_CHILD")
        .ok()
        .filter(|command| !command.trim().is_empty())
}

pub fn configured() -> bool {
    command().is_some()
}

/// Called by the API server once it knows a plugin registers a listener.
pub fn enable() {
    ENABLED.store(true, Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// The scheduler's `notify_dagrun_state_changed`, after the change is committed. The first call
/// asks a short-lived child whether a plugin implements a Dag run hook; if none does, nothing is
/// started again. A child that cannot answer is asked again only after `PROBE_RETRY`: the
/// reference loads its listeners once, so starting it on every run would be a cost of its own.
pub async fn scheduler_dag_run(id: i32, state: &str, msg: &str) {
    static LISTENING: tokio::sync::OnceCell<bool> = tokio::sync::OnceCell::const_new();
    static FAILED_AT: std::sync::Mutex<Option<Instant>> = std::sync::Mutex::new(None);
    let Some(command) = command() else {
        return;
    };
    if !LISTENING.initialized() && FAILED_AT.lock().is_ok_and(|at| backing_off(*at)) {
        return;
    }
    match LISTENING.get_or_try_init(|| probe(&command)).await {
        Ok(true) => {
            send(&json!({ "dag_run": id, "state": state, "msg": msg, "task_instances": [] })).await
        }
        Ok(false) => {}
        Err(error) => {
            if let Ok(mut at) = FAILED_AT.lock() {
                *at = Some(Instant::now());
            }
            log::error!("error calling listener: {error}");
        }
    }
}

const PROBE_RETRY: Duration = Duration::from_secs(60);

fn backing_off(failed_at: Option<Instant>) -> bool {
    failed_at.is_some_and(|at| at.elapsed() < PROBE_RETRY)
}

async fn probe(command: &str) -> std::io::Result<bool> {
    use tokio::io::AsyncWriteExt as _;
    let mut child = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(command)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        // Dropping stdin ends the child after its answer.
        stdin.write_all(b"{\"probe\":true}\n").await?;
    }
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(120),
        child.wait_with_output(),
    )
    .await
    .map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut))??;
    serde_json::from_slice::<Value>(&output.stdout)?["dag_run_listeners"]
        .as_bool()
        .ok_or_else(|| std::io::Error::other("the listener child did not answer the probe"))
}

/// The task instance hooks of a manual state change.
pub async fn task_instances(ids: &[String], state: &str) {
    if enabled() && !ids.is_empty() {
        send(&json!({ "task_instances": ids, "state": state })).await;
    }
}

/// The hooks of a Dag run set to `success` or `failed`: its killed task instances, then the run.
pub async fn dag_run(id: i32, state: &str, killed: &[String]) {
    if enabled() {
        send(&json!({ "dag_run": id, "task_instances": killed, "state": state })).await;
    }
}

/// `on_asset_changed` and `on_asset_event_emitted` of an event posted to the REST API.
pub async fn asset_event(asset_id: i32, extra: &Value, partition_key: Option<&str>) {
    if enabled() {
        send(&json!({ "asset_event": {
            "asset_id": asset_id, "extra": extra, "partition_key": partition_key,
        }}))
        .await;
    }
}

async fn send(request: &Value) {
    // shortcut: one child answers one request at a time; add a pool if slow listeners queue writes.
    static HOST: OnceLock<Mutex<Option<Host>>> = OnceLock::new();
    let mut slot = HOST.get_or_init(Mutex::default).lock().await;
    let Some(command) = command() else {
        return;
    };
    // Taken out while in use: a cancelled or failed exchange drops, and so kills, the child.
    let host = match slot.take() {
        Some(host) => Ok(host),
        None => spawn(&command),
    };
    let answer = match host {
        Ok(host) => tokio::time::timeout(TIMEOUT, exchange(host, request))
            .await
            .unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into())),
        Err(error) => Err(error),
    };
    match answer {
        Ok(host) => *slot = Some(host),
        Err(error) => log::error!("error calling listener: {error}"),
    }
}

fn spawn(command: &str) -> std::io::Result<Host> {
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return Err(std::io::ErrorKind::BrokenPipe.into());
    };
    Ok(Host {
        _child: child,
        stdin,
        stdout: BufReader::new(stdout),
    })
}

async fn exchange(mut host: Host, request: &Value) -> std::io::Result<Host> {
    host.stdin
        .write_all(format!("{request}\n").as_bytes())
        .await?;
    host.stdin.flush().await?;
    let mut line = String::new();
    if host.stdout.read_line(&mut line).await? == 0 {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok(host)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_probe_is_not_repeated_at_once() {
        assert!(!backing_off(None));
        assert!(backing_off(Some(Instant::now())));
        assert!(!backing_off(Instant::now().checked_sub(PROBE_RETRY)));
    }

    #[tokio::test]
    async fn the_probe_reads_the_child_answer_and_an_empty_one_is_an_error() {
        let answer = r#"read -r _; echo '{"dag_run_listeners":false}'"#;
        assert!(!probe(answer).await.expect("answer"));
        assert!(probe("read -r _").await.is_err());
    }

    #[tokio::test]
    async fn a_child_answers_line_by_line_and_a_dead_one_is_an_error() {
        let host = spawn("while read -r _; do echo '{}'; done").expect("spawn");
        let host = exchange(host, &json!({"a": 1})).await.expect("first");
        exchange(host, &json!({"a": 2})).await.expect("second");
        let host = spawn("read -r _").expect("spawn");
        assert!(exchange(host, &json!({})).await.is_err());
    }
}
