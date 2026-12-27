//! Plugin listeners of the writes the API serves (`_emit_state_listener_hooks`,
//! `patch_dag_run_state`, `register_asset_change`). Rust calls one long-lived Python child
//! (`RUST_API_LISTENER_CHILD`) before it commits, as the reference does. The child cannot see the
//! open transaction, so it gets the changed columns and lays them over the committed row. A
//! listener error or a dead child is logged and never fails the request.

use std::process::Stdio;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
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

/// The task instance hooks of a manual state change; `note` is set when the request changed it.
pub async fn task_instances(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[String],
    state: &str,
    note: Option<Option<&str>>,
) -> Result<(), sqlx::Error> {
    if !enabled() || ids.is_empty() {
        return Ok(());
    }
    let mut request = json!({ "task_instances": rows(tx, ids).await?, "state": state });
    if let Some(note) = note {
        request["note"] = json!(note);
    }
    send(&request).await;
    Ok(())
}

/// The hooks of a Dag run set to `success` or `failed`: its killed task instances, then the run.
pub async fn dag_run(
    tx: &mut Transaction<'_, Postgres>,
    id: i32,
    state: &str,
    note: Option<Option<&str>>,
    killed: &[String],
) -> Result<(), sqlx::Error> {
    let run: Value = sqlx::query_scalar(
        "select to_jsonb(r) from (select id, state, end_date, updated_at from dag_run \
         where id = $1) r",
    )
    .bind(id)
    .fetch_one(&mut **tx)
    .await?;
    let mut request =
        json!({ "dag_run": run, "task_instances": rows(tx, killed).await?, "state": state });
    if let Some(note) = note {
        request["run_note"] = json!(note);
    }
    send(&request).await;
    Ok(())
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

async fn rows(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[String],
) -> Result<Vec<Value>, sqlx::Error> {
    sqlx::query_scalar(
        "select to_jsonb(t) from (select id, state, start_date, end_date, duration, updated_at \
         from task_instance where id = any($1::uuid[])) t \
         order by array_position($1::uuid[], t.id)",
    )
    .bind(ids)
    .fetch_all(&mut **tx)
    .await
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

    #[tokio::test]
    async fn a_child_answers_line_by_line_and_a_dead_one_is_an_error() {
        let host = spawn("while read -r _; do echo '{}'; done").expect("spawn");
        let host = exchange(host, &json!({"a": 1})).await.expect("first");
        exchange(host, &json!({"a": 2})).await.expect("second");
        let host = spawn("read -r _").expect("spawn");
        assert!(exchange(host, &json!({})).await.is_err());
    }
}
