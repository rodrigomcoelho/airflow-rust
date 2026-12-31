//! `GET /api/v2/plugins`, `GET /api/v2/providers`, config and the connection provider metadata.
//!
//! Python owns only the plugin/provider-defined data and hooks (`scripts/metadata_child.py`).
//! One snapshot child runs at API-server startup and exits; Rust caches its raw plugins, import
//! errors, providers, config values + sensitivity flags and hook metadata, then validates,
//! filters, paginates, masks and serializes every response. Provider hook calls
//! (`Connection.test_connection` and the stored secret lookup) spawn a short-lived child on
//! demand. `RUST_API_METADATA_REFERENCE=1` keeps the previous one-shot child (every request in
//! `scripts/metadata_reference_child.py`) for A/B; `RUST_API_METADATA_CHILD` unset still proxies.
//! Sources: `routes/public/{plugins,providers,config}.py`, `routes/ui/connections.py`,
//! `routes/public/connections.py`, `datamodels/{plugins,providers,config}.py`.

use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

const TIMEOUT: Duration = Duration::from_secs(60);
const HIDDEN: &str = "< hidden >";
const PER_KEY_SENSITIVE_PREFIXES: [(&str, &str); 2] = [
    ("secrets", "backend_kwarg__"),
    ("workers", "secrets_backend_kwarg__"),
];

/// Whether a metadata child is configured; otherwise the routes proxy.
pub fn native() -> bool {
    std::env::var_os("RUST_API_METADATA_CHILD").is_some()
}

/// `RUST_API_METADATA_REFERENCE=1` keeps the previous per-request Python reference child for A/B.
pub fn reference() -> bool {
    std::env::var("RUST_API_METADATA_REFERENCE").is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

/// The snapshot cache: one cold snapshot child at startup, then no Python until a hook call.
fn cache() -> &'static Mutex<Option<Arc<Value>>> {
    static CACHE: OnceLock<Mutex<Option<Arc<Value>>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(None))
}

/// Loads the startup snapshot once; the child exits after printing it. Called from the server
/// startup task, and lazily by the first metadata request if the startup load has not finished.
pub async fn preload() {
    if !native() || reference() {
        return;
    }
    if let Err(error) = snapshot().await {
        eprintln!("metadata snapshot: {error}");
    }
    // Turns the listener hooks on before the first write.
    api_write_hooks().await;
}

async fn snapshot() -> Result<Arc<Value>, String> {
    let mut guard = cache().lock().await;
    if let Some(value) = guard.as_ref() {
        return Ok(value.clone());
    }
    let raw = run_child(&json!({"mode": "snapshot"})).await?;
    if !raw.is_object() {
        return Err("metadata child returned a non-object snapshot".to_string());
    }
    let value = Arc::new(raw);
    *guard = Some(value.clone());
    Ok(value)
}

/// Whether a write must go to the reference api-server because a plugin registers a listener and
/// there is no listener child to call it. With a child, this turns the native hooks on
/// (`airflow_db::listeners`). `true` when that cannot be known.
pub async fn api_write_hooks() -> bool {
    let Ok(snapshot) = snapshot().await else {
        return true;
    };
    if !has_listeners(&snapshot) {
        return false;
    }
    if airflow_db::listeners::configured() {
        airflow_db::listeners::enable();
        return false;
    }
    true
}

/// Whether a plugin registers a partition mapper, user code only the reference runs when an asset
/// event carries a partition key. `true` when that cannot be known.
pub async fn custom_partition_mappers() -> bool {
    snapshot()
        .await
        .map_or(true, |snapshot| has_partition_mappers(&snapshot))
}

fn has_partition_mappers(snapshot: &Value) -> bool {
    !snapshot
        .get("partition_mappers")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
}

fn has_listeners(snapshot: &Value) -> bool {
    !snapshot
        .get("plugins")
        .and_then(Value::as_array)
        .is_some_and(|plugins| {
            plugins.iter().all(|p| {
                p.get("listeners")
                    .and_then(Value::as_array)
                    .is_some_and(Vec::is_empty)
            })
        })
}

async fn request_legacy(request: Value) -> Result<String, String> {
    Ok(run_child(&request).await?.to_string())
}

/// `GET /api/v2/config`, `GET /api/v2/plugins/importErrors`, or `GET /api/v2/providers`, shaped in
/// Rust from the cached snapshot (or relayed through the reference child in A/B mode).
pub async fn fetch(mode: &str, limit: Option<i64>, offset: Option<i64>) -> Result<String, String> {
    if reference() {
        return request_legacy(json!({"mode": mode, "limit": limit, "offset": offset})).await;
    }
    let snap = snapshot().await?;
    match mode {
        "config" => shape_config(&snap),
        "plugin_import_errors" | "plugins/importErrors" => shape_import_errors(&snap),
        "providers" => shape_providers(&snap, limit, offset),
        other => Err(format!("metadata: unknown mode {other:?}")),
    }
}

/// `GET /api/v2/plugins` with the caller's authorized teams; filtering, validation, pagination and
/// serialization happen here from the cached raw plugin info.
pub async fn fetch_plugins(
    limit: Option<i64>,
    offset: Option<i64>,
    teams: Option<&[String]>,
) -> Result<String, String> {
    if reference() {
        return request_legacy(
            json!({"mode": "plugins", "limit": limit, "offset": offset, "teams": teams}),
        )
        .await;
    }
    let snap = snapshot().await?;
    shape_plugins(&snap, limit, offset, teams)
}

/// `GET /ui/connections/hook_meta`: the cached provider hook metadata (the (U) hook boundary).
pub async fn hook_meta() -> Result<String, String> {
    if reference() {
        return request_legacy(json!({"mode": "hook_meta"})).await;
    }
    let snap = snapshot().await?;
    let value = snap
        .get("hook_meta")
        .ok_or_else(|| "metadata snapshot is missing hook_meta".to_string())?;
    serde_json::to_string(value).map_err(|err| format!("metadata hook_meta: {err}"))
}

/// The previous two-call connection-test protocol, kept only for `RUST_API_METADATA_REFERENCE=1`.
pub async fn connection_test_legacy(body: Value, execute: bool) -> Result<String, String> {
    request_legacy(json!({"mode": "connection_test", "body": body, "execute": execute})).await
}

/// Runs the provider hook boundary for an already validated connection test: stored secret lookup
/// or transient connection construction, then `Connection.test_connection()` in a short-lived child.
pub async fn connection_test_hook(request: Value) -> Result<Value, String> {
    run_child(&request).await
}

/// Configured FAB login/session/CSRF settings from the startup snapshot (F5).
///
/// The child evaluates the same `webserver_config.py` + AppBuilder defaults as 3.4.1 and returns
/// `supported = false` for AUTH_LDAP/AUTH_OAUTH/AUTH_REMOTE_USER or a custom security manager, so
/// those deployments stay on the original FAB views.
pub async fn fab_login_config() -> Result<serde_json::Value, String> {
    if reference() {
        return Err("fab login uses the startup snapshot".to_string());
    }
    let snap = snapshot().await?;
    snap.get("fab_login")
        .cloned()
        .ok_or_else(|| "metadata snapshot is missing fab_login".to_string())
}

/// Plugin-contributed UI translations (`language -> namespace -> keys`), read from the startup
/// snapshot (F2) or the reference child in A/B mode; consumed once at startup by `units::ui_i18n`.
pub async fn ui_translations() -> Result<serde_json::Map<String, serde_json::Value>, String> {
    let value = if reference() {
        let body = request_legacy(json!({"mode": "ui_translations"})).await?;
        serde_json::from_str::<Value>(&body).map_err(|err| format!("metadata child: {err}"))?
    } else {
        let snap = snapshot().await?;
        snap.get("ui_translations")
            .cloned()
            .ok_or_else(|| "metadata snapshot is missing ui_translations".to_string())?
    };
    match value {
        Value::Object(map) => Ok(map),
        _ => Err("metadata child: ui_translations is not an object".to_string()),
    }
}

/// Plugin extra-link registry (`global`/`operator` link metadata), read from the startup snapshot
/// (F2) or the reference child in A/B mode; consumed by the native extra-links route.
pub async fn extra_link_plugins() -> Result<Value, String> {
    let value = if reference() {
        run_child(&json!({"mode": "extra_link_plugins"})).await?
    } else {
        let snap = snapshot().await?;
        snap.get("extra_link_plugins")
            .cloned()
            .ok_or_else(|| "metadata snapshot is missing extra_link_plugins".to_string())?
    };
    if value.is_object() {
        Ok(value)
    } else {
        Err("metadata child: extra_link_plugins is not an object".to_string())
    }
}

fn child_command() -> Result<String, String> {
    let command = std::env::var("RUST_API_METADATA_CHILD")
        .map_err(|_| "RUST_API_METADATA_CHILD is not configured".to_string())?;
    Ok(if reference() {
        reference_command(&command).unwrap_or(command)
    } else {
        command
    })
}

fn reference_command(command: &str) -> Option<String> {
    command
        .contains("metadata_child.py")
        .then(|| command.replace("metadata_child.py", "metadata_reference_child.py"))
}

pub(crate) async fn run_child(request: &Value) -> Result<Value, String> {
    let command = child_command()?;
    let mut child = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(&command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| format!("metadata child: {err}"))?;
    let mut stdin = child.stdin.take();
    let payload = request.to_string();
    let output = tokio::time::timeout(TIMEOUT, async {
        if let Some(mut stdin) = stdin.take() {
            stdin
                .write_all(payload.as_bytes())
                .await
                .map_err(|err| format!("metadata child: {err}"))?;
        }
        child
            .wait_with_output()
            .await
            .map_err(|err| format!("metadata child: {err}"))
    })
    .await
    .map_err(|_| "metadata child timed out".to_string())??;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("");
    serde_json::from_str(line).map_err(|_| {
        format!(
            "metadata child: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
    })
}

// ---------------------------------------------------------------------------------------------
// Response shaping (pure functions over the cached snapshot).
// ---------------------------------------------------------------------------------------------

#[derive(Serialize)]
struct ConfigOut {
    sections: Vec<ConfigSectionOut>,
}

#[derive(Serialize)]
struct ConfigSectionOut {
    name: String,
    options: Vec<ConfigOptionOut>,
}

#[derive(Serialize)]
struct ConfigOptionOut {
    key: String,
    value: String,
}

fn shape_config(snapshot: &Value) -> Result<String, String> {
    let config = snapshot
        .get("config")
        .ok_or_else(|| "metadata snapshot is missing config".to_string())?;
    let sections = config
        .get("sections")
        .and_then(Value::as_array)
        .ok_or_else(|| "metadata snapshot config has no sections".to_string())?;
    let mut out = Vec::with_capacity(sections.len());
    for section in sections {
        let name = required_str(section, "name")?;
        let options = section
            .get("options")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("metadata config section {name:?} has no options"))?;
        let mut shaped = Vec::with_capacity(options.len());
        for option in options {
            let key = required_str(option, "key")?;
            let value = required_str(option, "value")?;
            let sensitive = option
                .get("sensitive")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let per_key = PER_KEY_SENSITIVE_PREFIXES
                .iter()
                .any(|(section_name, prefix)| name == *section_name && key.starts_with(prefix));
            let value = if per_key || (sensitive && !value.is_empty()) {
                HIDDEN.to_string()
            } else {
                value.to_string()
            };
            shaped.push(ConfigOptionOut {
                key: key.to_string(),
                value,
            });
        }
        out.push(ConfigSectionOut {
            name: name.to_string(),
            options: shaped,
        });
    }
    serde_json::to_string(&ConfigOut { sections: out })
        .map_err(|err| format!("metadata config: {err}"))
}

#[derive(Serialize)]
struct ImportErrorOut {
    source: String,
    error: String,
}

#[derive(Serialize)]
struct ImportErrorCollectionOut {
    import_errors: Vec<ImportErrorOut>,
    total_entries: i64,
}

fn shape_import_errors(snapshot: &Value) -> Result<String, String> {
    let errors = snapshot
        .get("import_errors")
        .and_then(Value::as_object)
        .ok_or_else(|| "metadata snapshot import_errors is not an object".to_string())?;
    let mut out = Vec::with_capacity(errors.len());
    for (source, error) in errors {
        let error = error
            .as_str()
            .ok_or_else(|| format!("metadata import error for {source:?} is not a string"))?;
        out.push(ImportErrorOut {
            source: source.clone(),
            error: error.to_string(),
        });
    }
    let total_entries = out.len() as i64;
    serde_json::to_string(&ImportErrorCollectionOut {
        import_errors: out,
        total_entries,
    })
    .map_err(|err| format!("metadata import_errors: {err}"))
}

#[derive(Clone, Serialize)]
struct ProviderOut {
    package_name: String,
    description: String,
    version: String,
    documentation_url: Option<String>,
}

#[derive(Serialize)]
struct ProviderCollectionOut {
    providers: Vec<ProviderOut>,
    total_entries: i64,
}

fn shape_providers(
    snapshot: &Value,
    limit: Option<i64>,
    offset: Option<i64>,
) -> Result<String, String> {
    let raw = snapshot
        .get("providers")
        .and_then(Value::as_array)
        .ok_or_else(|| "metadata snapshot providers is not an array".to_string())?;
    let mut providers = Vec::with_capacity(raw.len());
    for provider in raw {
        let package_name = required_str(provider, "package_name")?;
        let description = required_str(provider, "description")?;
        let version = required_str(provider, "version")?;
        let documentation_url = match provider.get("documentation_url") {
            None | Some(Value::Null) => None,
            Some(Value::String(url)) => Some(url.clone()),
            Some(_) => {
                return Err(format!(
                    "metadata provider {package_name:?} documentation_url is not a string"
                ));
            }
        };
        providers.push(ProviderOut {
            package_name: package_name.to_string(),
            description: remove_rst_syntax(description),
            version: version.to_string(),
            documentation_url,
        });
    }
    providers.sort_by(|left, right| left.package_name.cmp(&right.package_name));
    let total_entries = providers.len() as i64;
    let (start, end) = page_bounds(providers.len(), limit, offset);
    let page = providers[start..end].to_vec();
    serde_json::to_string(&ProviderCollectionOut {
        providers: page,
        total_entries,
    })
    .map_err(|err| format!("metadata providers: {err}"))
}

/// `_remove_rst_syntax` (`services/public/providers.py:24-27`): strip ` \n.` at the ends and
/// remove every backtick/underscore/angle bracket.
fn remove_rst_syntax(value: &str) -> String {
    value
        .trim_matches(|character| matches!(character, ' ' | '\n' | '.'))
        .chars()
        .filter(|character| !matches!(character, '`' | '_' | '<' | '>'))
        .collect()
}

fn config_int(key: &str, default: i64) -> i64 {
    airflow_config::get("api", key)
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(default)
}

fn page_bounds(len: usize, limit: Option<i64>, offset: Option<i64>) -> (usize, usize) {
    let fallback = config_int("fallback_page_limit", 50);
    let maximum = config_int("maximum_page_limit", 100);
    let limit = limit.unwrap_or(fallback).clamp(0, maximum.max(0));
    let offset = offset.unwrap_or(0).max(0);
    let start = usize::try_from(offset).unwrap_or(usize::MAX).min(len);
    let end = start
        .saturating_add(usize::try_from(limit).unwrap_or(0))
        .min(len);
    (start, end)
}

fn shape_plugins(
    snapshot: &Value,
    limit: Option<i64>,
    offset: Option<i64>,
    teams: Option<&[String]>,
) -> Result<String, String> {
    let raw = snapshot
        .get("plugins")
        .and_then(Value::as_array)
        .ok_or_else(|| "metadata snapshot plugins is not an array".to_string())?;
    let mut plugins: Vec<&Value> = raw.iter().collect();
    // `sorted(plugins_info, key=lambda item: item["name"])`: stable by name string.
    plugins.sort_by(|left, right| plugin_name(left).cmp(plugin_name(right)));
    if let Some(teams) = teams {
        plugins.retain(|plugin| {
            let Some(object) = plugin.as_object() else {
                return false;
            };
            match object.get("team_name") {
                None | Some(Value::Null) => true,
                Some(Value::String(team)) => teams.iter().any(|allowed| allowed == team),
                Some(_) => false,
            }
        });
    }
    let mut valid = Vec::new();
    for plugin in plugins {
        if let Some(shaped) = validate_plugin(plugin) {
            valid.push(shaped);
        }
    }
    let total_entries = valid.len() as i64;
    let (start, end) = page_bounds(valid.len(), limit, offset);
    let page = valid[start..end].to_vec();
    #[derive(Serialize)]
    struct PluginCollectionOut {
        plugins: Vec<Value>,
        total_entries: i64,
    }
    serde_json::to_string(&PluginCollectionOut {
        plugins: page,
        total_entries,
    })
    .map_err(|err| format!("metadata plugins: {err}"))
}

fn plugin_name(value: &Value) -> &str {
    value
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
}

fn required_str<'a>(value: &'a Value, key: &str) -> Result<&'a str, String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("metadata value is missing string field {key:?}"))
}

fn obj_str<'a>(object: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    object.get(key).and_then(Value::as_str)
}

fn required_string_field(object: &Map<String, Value>, key: &str) -> Option<Value> {
    obj_str(object, key).map(|value| Value::String(value.to_string()))
}

fn optional_string_field(object: &Map<String, Value>, key: &str) -> Option<Value> {
    match object.get(key) {
        None | Some(Value::Null) => Some(Value::Null),
        Some(Value::String(value)) => Some(Value::String(value.clone())),
        Some(_) => None,
    }
}

fn string_list_field(object: &Map<String, Value>, key: &str) -> Option<Value> {
    let items = object.get(key)?.as_array()?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(Value::String(item.as_str()?.to_string()));
    }
    Some(Value::Array(out))
}

fn bool_field(object: &Map<String, Value>, key: &str, default: bool) -> Option<Value> {
    match object.get(key) {
        None => Some(Value::Bool(default)),
        Some(Value::Null) => Some(Value::Null),
        Some(Value::Bool(value)) => Some(Value::Bool(*value)),
        Some(Value::String(value)) => {
            crate::api_error::as_bool(&Value::String(value.clone())).map(Value::Bool)
        }
        Some(Value::Number(number)) => match number.as_f64() {
            Some(0.0) => Some(Value::Bool(false)),
            Some(1.0) => Some(Value::Bool(true)),
            _ => None,
        },
        Some(_) => None,
    }
}

fn applies_to_field(object: &Map<String, Value>, key: &str) -> Option<Value> {
    match object.get(key) {
        None | Some(Value::Null) => Some(Value::Null),
        Some(Value::Object(map)) => {
            let mut out = Map::new();
            for (path, values) in map {
                let values = values.as_array()?;
                let mut shaped = Vec::with_capacity(values.len());
                for item in values {
                    shaped.push(Value::String(item.as_str()?.to_string()));
                }
                out.insert(path.clone(), Value::Array(shaped));
            }
            Some(Value::Object(out))
        }
        Some(_) => None,
    }
}

fn append_extras(out: &mut Map<String, Value>, input: &Map<String, Value>, known: &[&str]) {
    for (key, value) in input {
        if !known.contains(&key.as_str()) {
            out.insert(key.clone(), value.clone());
        }
    }
}

fn literal_field(
    object: &Map<String, Value>,
    key: &str,
    default: Option<&str>,
    allowed: &[&str],
) -> Option<Value> {
    match object.get(key) {
        None => default.map(|value| Value::String(value.to_string())),
        Some(Value::String(value)) if allowed.contains(&value.as_str()) => {
            Some(Value::String(value.clone()))
        }
        Some(_) => None,
    }
}

fn validate_plugin(plugin: &Value) -> Option<Value> {
    let object = plugin.as_object()?;
    let mut out = Map::new();
    out.insert("name".into(), required_string_field(object, "name")?);
    out.insert(
        "team_name".into(),
        optional_string_field(object, "team_name")?,
    );
    out.insert("macros".into(), string_list_field(object, "macros")?);
    out.insert(
        "flask_blueprints".into(),
        string_list_field(object, "flask_blueprints")?,
    );
    out.insert(
        "fastapi_apps".into(),
        list_of_models(object, "fastapi_apps", validate_fastapi_app)?,
    );
    out.insert(
        "fastapi_root_middlewares".into(),
        list_of_models(
            object,
            "fastapi_root_middlewares",
            validate_fastapi_root_middleware,
        )?,
    );
    let external_views = object.get("external_views")?.as_array()?;
    let menu_items = object.get("appbuilder_menu_items")?.as_array()?;
    let mut combined = external_views.clone();
    combined.extend(menu_items.clone());
    let mut shaped_views = Vec::with_capacity(combined.len());
    for view in &combined {
        shaped_views.push(validate_external_view(view)?);
    }
    out.insert("external_views".into(), Value::Array(shaped_views));
    out.insert(
        "react_apps".into(),
        list_of_models(object, "react_apps", validate_react_app)?,
    );
    let actions = match object.get("ui_actions") {
        None => Vec::new(),
        Some(Value::Array(items)) => {
            let mut shaped = Vec::with_capacity(items.len());
            for item in items {
                shaped.push(validate_ui_action(item)?);
            }
            shaped
        }
        Some(_) => return None,
    };
    out.insert("ui_actions".into(), Value::Array(actions));
    out.insert(
        "appbuilder_views".into(),
        list_of_models(object, "appbuilder_views", validate_appbuilder_view)?,
    );
    out.insert(
        "appbuilder_menu_items".into(),
        list_of_models(object, "appbuilder_menu_items", validate_menu_item)?,
    );
    out.insert(
        "global_operator_extra_links".into(),
        string_list_field(object, "global_operator_extra_links")?,
    );
    out.insert(
        "operator_extra_links".into(),
        string_list_field(object, "operator_extra_links")?,
    );
    out.insert(
        "source".into(),
        Value::String(convert_source(object.get("source")?)?),
    );
    out.insert("listeners".into(), string_list_field(object, "listeners")?);
    out.insert(
        "timetables".into(),
        string_list_field(object, "timetables")?,
    );
    Some(Value::Object(out))
}

fn convert_source(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Bool(flag) => Some(if *flag { "True" } else { "False" }.to_string()),
        Value::Null => Some("None".to_string()),
        Value::Number(number) => Some(number.to_string()),
        Value::Array(_) | Value::Object(_) => None,
    }
}

fn list_of_models(
    object: &Map<String, Value>,
    key: &str,
    validate: fn(&Value) -> Option<Value>,
) -> Option<Value> {
    let items = object.get(key)?.as_array()?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(validate(item)?);
    }
    Some(Value::Array(out))
}

fn validate_fastapi_app(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    let mut out = Map::new();
    out.insert("app".into(), required_string_field(object, "app")?);
    out.insert(
        "url_prefix".into(),
        required_string_field(object, "url_prefix")?,
    );
    out.insert("name".into(), required_string_field(object, "name")?);
    append_extras(&mut out, object, &["app", "url_prefix", "name"]);
    Some(Value::Object(out))
}

fn validate_fastapi_root_middleware(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    let mut out = Map::new();
    out.insert(
        "middleware".into(),
        required_string_field(object, "middleware")?,
    );
    out.insert("name".into(), required_string_field(object, "name")?);
    append_extras(&mut out, object, &["middleware", "name"]);
    Some(Value::Object(out))
}

fn base_ui_fields(object: &Map<String, Value>, out: &mut Map<String, Value>) -> Option<()> {
    out.insert("name".into(), required_string_field(object, "name")?);
    out.insert("icon".into(), optional_string_field(object, "icon")?);
    out.insert(
        "icon_dark_mode".into(),
        optional_string_field(object, "icon_dark_mode")?,
    );
    out.insert(
        "url_route".into(),
        optional_string_field(object, "url_route")?,
    );
    out.insert(
        "category".into(),
        optional_string_field(object, "category")?,
    );
    out.insert(
        "nav_top_level".into(),
        bool_field(object, "nav_top_level", false)?,
    );
    out.insert("applies_to".into(), applies_to_field(object, "applies_to")?);
    out.insert(
        "show_icon_with_label".into(),
        bool_field(object, "show_icon_with_label", false)?,
    );
    Some(())
}

const EXTERNAL_VIEW_FIELDS: [&str; 10] = [
    "name",
    "icon",
    "icon_dark_mode",
    "url_route",
    "category",
    "nav_top_level",
    "applies_to",
    "show_icon_with_label",
    "href",
    "destination",
];
const REACT_APP_FIELDS: [&str; 10] = [
    "name",
    "icon",
    "icon_dark_mode",
    "url_route",
    "category",
    "nav_top_level",
    "applies_to",
    "show_icon_with_label",
    "bundle_url",
    "destination",
];

const BASE_DESTINATIONS: [&str; 7] = [
    "nav",
    "dag",
    "dag_run",
    "task",
    "task_instance",
    "asset",
    "base",
];

const REACT_DESTINATIONS: [&str; 10] = [
    "nav",
    "dag",
    "dag_run",
    "task",
    "task_instance",
    "asset",
    "base",
    "dashboard",
    "dag_overview",
    "task_overview",
];

fn validate_external_view(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    let mut out = Map::new();
    base_ui_fields(object, &mut out)?;
    out.insert("href".into(), required_string_field(object, "href")?);
    out.insert(
        "destination".into(),
        literal_field(object, "destination", Some("nav"), &BASE_DESTINATIONS)?,
    );
    append_extras(&mut out, object, &EXTERNAL_VIEW_FIELDS);
    Some(Value::Object(out))
}

fn validate_react_app(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    let mut out = Map::new();
    base_ui_fields(object, &mut out)?;
    out.insert(
        "bundle_url".into(),
        required_string_field(object, "bundle_url")?,
    );
    out.insert(
        "destination".into(),
        literal_field(object, "destination", Some("nav"), &REACT_DESTINATIONS)?,
    );
    append_extras(&mut out, object, &REACT_APP_FIELDS);
    Some(Value::Object(out))
}

fn validate_ui_action(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    let action_type = obj_str(object, "action_type")?;
    let declared = match action_type {
        "link" => &[
            "name",
            "destination",
            "icon",
            "icon_dark_mode",
            "applies_to",
            "action_type",
            "href",
        ][..],
        "react" => &[
            "name",
            "destination",
            "icon",
            "icon_dark_mode",
            "applies_to",
            "action_type",
            "bundle_url",
        ][..],
        _ => return None,
    };
    let mut out = Map::new();
    out.insert("name".into(), required_string_field(object, "name")?);
    out.insert(
        "destination".into(),
        literal_field(
            object,
            "destination",
            None,
            &["dag", "dag_run", "task_instance"],
        )?,
    );
    out.insert("icon".into(), optional_string_field(object, "icon")?);
    out.insert(
        "icon_dark_mode".into(),
        optional_string_field(object, "icon_dark_mode")?,
    );
    out.insert("applies_to".into(), applies_to_field(object, "applies_to")?);
    out.insert("action_type".into(), Value::String(action_type.to_string()));
    if action_type == "link" {
        out.insert("href".into(), required_string_field(object, "href")?);
    } else {
        out.insert(
            "bundle_url".into(),
            required_string_field(object, "bundle_url")?,
        );
    }
    append_extras(&mut out, object, declared);
    Some(Value::Object(out))
}

fn validate_appbuilder_view(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    let mut out = Map::new();
    out.insert("name".into(), optional_string_field(object, "name")?);
    out.insert(
        "category".into(),
        optional_string_field(object, "category")?,
    );
    out.insert("view".into(), optional_string_field(object, "view")?);
    out.insert("label".into(), optional_string_field(object, "label")?);
    append_extras(&mut out, object, &["name", "category", "view", "label"]);
    Some(Value::Object(out))
}

fn validate_menu_item(value: &Value) -> Option<Value> {
    let object = value.as_object()?;
    let mut out = Map::new();
    out.insert("name".into(), required_string_field(object, "name")?);
    out.insert("href".into(), required_string_field(object, "href")?);
    out.insert(
        "category".into(),
        optional_string_field(object, "category")?,
    );
    append_extras(&mut out, object, &["name", "href", "category"]);
    Some(Value::Object(out))
}

#[cfg(test)]
mod tests {
    #[test]
    fn write_hooks_are_listeners_or_partition_mappers() {
        let snapshot = |listeners: Value, mappers: Value| json!({"plugins": [{"listeners": listeners}], "partition_mappers": mappers});
        let none = snapshot(json!([]), json!([]));
        assert!(!has_listeners(&none) && !has_partition_mappers(&none));
        assert!(has_listeners(&snapshot(json!(["l"]), json!([]))));
        assert!(has_partition_mappers(&snapshot(json!([]), json!(["m"]))));
        assert!(has_listeners(&json!({})) && has_partition_mappers(&json!({})));
    }

    use super::*;

    #[test]
    fn config_masks_sensitive_and_per_key_secret_options() {
        let snapshot = json!({
            "config": {"sections": [
                {"name": "core", "options": [
                    {"key": "dags_folder", "value": "/opt/airflow/dags", "sensitive": false},
                    {"key": "fernet_key", "value": "secret", "sensitive": true},
                    {"key": "empty_secret", "value": "", "sensitive": true}
                ]},
                {"name": "secrets", "options": [
                    {"key": "backend_kwarg__vault__role_id", "value": "role", "sensitive": false},
                    {"key": "backend", "value": "vault", "sensitive": false}
                ]},
                {"name": "workers", "options": [
                    {"key": "secrets_backend_kwarg__token", "value": "", "sensitive": false}
                ]}
            ]}
        });
        let body = shape_config(&snapshot).unwrap();
        assert_eq!(
            body,
            r#"{"sections":[{"name":"core","options":[{"key":"dags_folder","value":"/opt/airflow/dags"},{"key":"fernet_key","value":"< hidden >"},{"key":"empty_secret","value":""}]},{"name":"secrets","options":[{"key":"backend_kwarg__vault__role_id","value":"< hidden >"},{"key":"backend","value":"vault"}]},{"name":"workers","options":[{"key":"secrets_backend_kwarg__token","value":"< hidden >"}]}]}"#
        );
    }

    #[test]
    fn import_errors_keep_the_python_mapping_order() {
        let snapshot = json!({"import_errors": {"b.py": "second", "a.py": "first"}});
        assert_eq!(
            shape_import_errors(&snapshot).unwrap(),
            r#"{"import_errors":[{"source":"b.py","error":"second"},{"source":"a.py","error":"first"}],"total_entries":2}"#
        );
    }

    #[test]
    fn providers_strip_rst_sort_and_paginate() {
        let snapshot = json!({"providers": [
            {"package_name": "z-pkg", "description": " `Zed <https://x>`__ \n", "version": "2", "documentation_url": null},
            {"package_name": "a-pkg", "description": "Alpha.", "version": "1", "documentation_url": "https://a"}
        ]});
        let all = shape_providers(&snapshot, Some(1), Some(0)).unwrap();
        assert_eq!(
            all,
            r#"{"providers":[{"package_name":"a-pkg","description":"Alpha","version":"1","documentation_url":"https://a"}],"total_entries":2}"#
        );
        let second = shape_providers(&snapshot, Some(1), Some(1)).unwrap();
        assert_eq!(
            second,
            r#"{"providers":[{"package_name":"z-pkg","description":"Zed https://x","version":"2","documentation_url":null}],"total_entries":2}"#
        );
    }

    fn plugin(name: &str, team: Option<&str>) -> Value {
        json!({
            "name": name,
            "team_name": team,
            "macros": ["m"],
            "flask_blueprints": [],
            "fastapi_apps": [{"app": "A", "url_prefix": "/x", "name": "app", "z": 1}],
            "fastapi_root_middlewares": [],
            "external_views": [{"name": "v", "href": "/u", "extra_x": 1}],
            "react_apps": [],
            "ui_actions": [
                {"name": "a", "destination": "dag", "action_type": "link", "href": "/h", "k": 4},
                {"name": "b", "destination": "task_instance", "action_type": "react", "bundle_url": "/b.js"}
            ],
            "appbuilder_views": [],
            "appbuilder_menu_items": [{"name": "mi", "href": "/m"}],
            "global_operator_extra_links": [],
            "operator_extra_links": [],
            "source": "plugins/x.py",
            "listeners": [],
            "timetables": [],
            "admin_views": ["ignored"]
        })
    }

    #[test]
    fn plugins_validate_shape_filter_and_paginate_like_pydantic() {
        let snapshot = json!({"plugins": [
            plugin("zeta", None),
            plugin("alpha", Some("team_a")),
            plugin("beta", Some("team_b")),
            {"name": "broken", "macros": "not-a-list"}
        ]});
        let body = shape_plugins(&snapshot, Some(2), Some(0), None).unwrap();
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["total_entries"], 3);
        let names: Vec<&str> = parsed["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["alpha", "beta"]);

        let first = &parsed["plugins"][0];
        assert_eq!(
            first["external_views"][0],
            json!({"name": "v", "icon": null, "icon_dark_mode": null, "url_route": null,
                   "category": null, "nav_top_level": false, "applies_to": null,
                   "show_icon_with_label": false, "href": "/u", "destination": "nav",
                   "extra_x": 1})
        );
        assert_eq!(first["external_views"][1]["name"], "mi");
        assert_eq!(first["ui_actions"][0]["action_type"], "link");
        assert_eq!(first["ui_actions"][0]["k"], 4);
        assert!(first.get("admin_views").is_none());
        assert_eq!(
            first
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
            [
                "name",
                "team_name",
                "macros",
                "flask_blueprints",
                "fastapi_apps",
                "fastapi_root_middlewares",
                "external_views",
                "react_apps",
                "ui_actions",
                "appbuilder_views",
                "appbuilder_menu_items",
                "global_operator_extra_links",
                "operator_extra_links",
                "source",
                "listeners",
                "timetables"
            ]
        );

        let team_a = shape_plugins(&snapshot, None, None, Some(&["team_a".to_string()])).unwrap();
        let parsed: Value = serde_json::from_str(&team_a).unwrap();
        let names: Vec<&str> = parsed["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["alpha", "zeta"]);
        assert_eq!(parsed["total_entries"], 2);
    }

    #[test]
    fn reference_script_command_swaps_to_the_reference_child() {
        assert_eq!(
            reference_command("python3 scripts/metadata_child.py").as_deref(),
            Some("python3 scripts/metadata_reference_child.py")
        );
        assert_eq!(
            reference_command("python3 scripts/metadata_reference_child.py"),
            None
        );
        assert_eq!(reference_command("custom-hook"), None);
    }
}
