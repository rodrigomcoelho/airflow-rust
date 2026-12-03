//! `GET /api/v2/plugins` and `GET /api/v2/providers`: the installed plugin/provider metadata.
//!
//! Both lists are Python-defined (`plugins_manager.get_plugin_info()`,
//! `ProvidersManager().providers`), so the native API asks `scripts/metadata_child.py` and relays the
//! `PluginCollectionResponse`/`ProviderCollectionResponse` body. Sources:
//! `routes/public/plugins.py:33-62`, `routes/public/providers.py:31-51`.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;

/// Whether a metadata child is configured; otherwise the route proxies.
pub fn native() -> bool {
    std::env::var_os("RUST_API_METADATA_CHILD").is_some()
}

pub async fn fetch(mode: &str, limit: Option<i64>, offset: Option<i64>) -> Result<String, String> {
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
        let request = json!({"mode": mode, "limit": limit, "offset": offset});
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
