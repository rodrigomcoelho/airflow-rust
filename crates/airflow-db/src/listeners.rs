//! Plugin listeners of the writes the API serves (`_emit_state_listener_hooks`,
//! `patch_dag_run_state`, `register_asset_change`). Rust calls one long-lived Python child
//! (`RUST_API_LISTENER_CHILD`) after it commits and before it builds the response. The reference
//! calls them before its commit; here no row lock is held, so a listener that writes the same rows
//! cannot stall the request. A listener error or a dead child is logged and never fails it.

use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::line_child::{self, LineChild};

static ENABLED: AtomicBool = AtomicBool::new(false);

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
    static HOST: Mutex<Option<LineChild>> = Mutex::const_new(None);
    let Some(command) = command() else {
        return;
    };
    if let Err(error) = line_child::call(&HOST, &command, request).await {
        log::error!("error calling listener: {error}");
    }
}
