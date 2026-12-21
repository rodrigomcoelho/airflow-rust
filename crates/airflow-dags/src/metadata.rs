//! `GET /api/v2/plugins`, `GET /api/v2/providers` and the connection provider metadata.
//!
//! These lists are Python-defined (`plugins_manager.get_plugin_info()`,
//! `ProvidersManager().providers`, the provider hooks behind `HookMetaService` and
//! `Connection.test_connection`), so the native API asks `scripts/metadata_child.py` and relays the
//! body. Sources: `routes/public/plugins.py:33-62`, `routes/public/providers.py:31-51`,
//! `routes/ui/connections.py:28-36`, `routes/public/connections.py:337-435`.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;

/// Whether a metadata child is configured; otherwise the route proxies.
pub fn native() -> bool {
    std::env::var_os("RUST_API_METADATA_CHILD").is_some()
}

pub async fn fetch(mode: &str, limit: Option<i64>, offset: Option<i64>) -> Result<String, String> {
    request(json!({"mode": mode, "limit": limit, "offset": offset})).await
}

/// `GET /api/v2/plugins` with the caller's authorized teams, so the child filters before
/// validating and paginating like `routes/public/plugins.py:44-54`.
pub async fn fetch_plugins(
    limit: Option<i64>,
    offset: Option<i64>,
    teams: Option<&[String]>,
) -> Result<String, String> {
    request(json!({"mode": "plugins", "limit": limit, "offset": offset, "teams": teams})).await
}

/// `GET /ui/connections/hook_meta`: the provider hook metadata, Python-defined.
pub async fn hook_meta() -> Result<String, String> {
    request(json!({"mode": "hook_meta"})).await
}

/// `POST /api/v2/connections/test`: provider hooks implement the test, so it runs in the child.
pub async fn connection_test(body: serde_json::Value, execute: bool) -> Result<String, String> {
    request(json!({"mode": "connection_test", "body": body, "execute": execute})).await
}

/// Plugin-contributed UI translations (`language -> namespace -> keys`), loaded once at api-server
/// startup like `core_api/app.py:init_ui_translation_views` (`plugins_manager.get_ui_translations`).
pub async fn ui_translations() -> Result<serde_json::Map<String, serde_json::Value>, String> {
    let body = request(json!({"mode": "ui_translations"})).await?;
    let value: serde_json::Value =
        serde_json::from_str(&body).map_err(|err| format!("metadata child: {err}"))?;
    match value {
        serde_json::Value::Object(map) => Ok(map),
        _ => Err("metadata child: ui_translations is not an object".to_string()),
    }
}

async fn request(request: Value) -> Result<String, String> {
    let command = std::env::var("RUST_API_METADATA_CHILD")
        .map_err(|_| "RUST_API_METADATA_CHILD is not configured".to_string())?;
    let mut child = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(&command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| format!("metadata child: {err}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(request.to_string().as_bytes())
            .await
            .map_err(|err| format!("metadata child: {err}"))?;
    }
    let output = tokio::time::timeout(Duration::from_secs(60), child.wait_with_output())
        .await
        .map_err(|_| "metadata child timed out".to_string())?
        .map_err(|err| format!("metadata child: {err}"))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("");
    let body: Value = serde_json::from_str(line).map_err(|_| {
        format!(
            "metadata child: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
    })?;
    Ok(body.to_string())
}
