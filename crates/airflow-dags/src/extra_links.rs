//! `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links`: the operator's
//! extra links.
//!
//! Source: `routes/public/extra_links.py:65-131`, `routers/public/extra_links.py`,
//! `models/task_coordinates.py` and `serialization/definitions/{baseoperator,mappedoperator}.py`.
//!
//! The route resolves the TaskInstance, task scope, Dag version and task natively, and reads the
//! operator links Airflow serializes as `_operator_extra_links` (name -> XCom key) from the XCom
//! store. Plugin links are user/providers Python code, so only those link methods run in the
//! configured child (`scripts/extra_links_child.py`): a one-shot registry call describes the
//! installed plugin links once per process, and a links call invokes `get_extra_links` only for
//! visible plugin links (or for operator XCom links when a custom `core.xcom_backend` is set).

use std::collections::{BTreeMap, BTreeSet};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::api_error::ApiError;
use crate::task_coordinates::{ResolvedScope, resolve_scope};
use crate::task_scope::{Error as ScopeError, Scope};

const DEFAULT_XCOM_BACKEND: &str = "airflow.sdk.execution_time.xcom.BaseXCom";

/// The `.../links` route is native only where the link child and the metadata snapshot child are
/// configured; otherwise the route proxies, like the other shapes away from the native engine.
pub fn native() -> bool {
    std::env::var_os("RUST_API_CHILD").is_some() && crate::metadata::native()
}

#[derive(Debug)]
pub struct Params {
    pub try_number: Option<i32>,
    pub map_index: i32,
    pub region_id: Option<String>,
    pub region_index: Option<i32>,
}

fn int_error(name: &str, raw: &str, kind: &str) -> Value {
    let (error, message, ctx) = match kind {
        "ge" => (
            "greater_than_equal",
            "Input should be greater than or equal to -1",
            json!({"ge": -1}),
        ),
        _ => (
            "int_parsing",
            "Input should be a valid integer, unable to parse string as an integer",
            Value::Null,
        ),
    };
    let mut error = json!({
        "type": error,
        "loc": ["query", name],
        "msg": message,
        "input": raw,
    });
    if !ctx.is_null() {
        error["ctx"] = ctx;
    }
    error
}

fn uuid_error(name: &str, raw: &str, error: &str) -> Value {
    json!({
        "type": "uuid_parsing",
        "loc": ["query", name],
        "msg": format!("Input should be a valid UUID, {error}"),
        "input": raw,
        "ctx": { "error": error },
    })
}

/// The query pydantic validates before the route runs (`_task_scope` + `TryNumberDep`), in
/// declaration order: `map_index`, `region_id`, `region_index`, then `try_number`.
pub fn parse_query(query: &str) -> Result<Params, ApiError> {
    let pairs = crate::query::pairs(query);
    let last = |name: &str| crate::query::last(&pairs, name);
    let mut errors = Vec::new();
    let mut map_index = -1;
    let mut map_index_below_minus_one = false;
    if let Some(raw) = last("map_index") {
        match raw.parse::<i32>() {
            Ok(value) if value >= -1 => map_index = value,
            Ok(_) => map_index_below_minus_one = true,
            Err(_) => errors.push(int_error("map_index", raw, "int")),
        }
    }
    let mut region_id = None;
    if let Some(raw) = last("region_id") {
        match crate::dag_list::parse_uuid(raw) {
            Ok(_) => region_id = Some(raw.to_string()),
            Err(error) => errors.push(uuid_error("region_id", raw, &error)),
        }
    }
    let mut region_index = None;
    if let Some(raw) = last("region_index") {
        match raw.parse::<i32>() {
            Ok(value) if value >= -1 => region_index = Some(value),
            Ok(_) => errors.push(int_error("region_index", raw, "ge")),
            Err(_) => errors.push(int_error("region_index", raw, "int")),
        }
    }
    let mut try_number = None;
    if let Some(raw) = last("try_number") {
        match raw.parse::<i32>() {
            Ok(value) => try_number = Some(value),
            Err(_) => errors.push(int_error("try_number", raw, "int")),
        }
    }
    if !errors.is_empty() {
        return Err(ApiError::Unprocessable(Value::Array(errors)));
    }
    if map_index_below_minus_one {
        return Err(ApiError::Unprocessable(Value::String(
            "map_index must be greater than or equal to -1".to_string(),
        )));
    }
    Ok(Params {
        try_number,
        map_index,
        region_id,
        region_index,
    })
}

fn scope_error(error: ScopeError) -> ApiError {
    let status = error.status();
    let detail = serde_json::from_str::<Value>(&error.body())
        .ok()
        .and_then(|body| body.get("detail").cloned())
        .unwrap_or(Value::Null);
    match status {
        400 => ApiError::BadRequest(detail.as_str().unwrap_or_default().to_string()),
        404 => ApiError::NotFound(detail.as_str().unwrap_or_default().to_string()),
        409 => ApiError::Conflict(detail),
        422 => ApiError::Unprocessable(detail),
        _ => ApiError::Internal(
            detail
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| error.body()),
        ),
    }
}

fn task_not_found(task_id: &str) -> ApiError {
    ApiError::NotFound(format!("Task with ID = {task_id} not found"))
}

#[derive(Debug, Clone)]
struct TaskInstanceRow {
    dag_version_id: Option<Uuid>,
    try_number: i32,
    region_id: Uuid,
    region_index: i32,
}

async fn load_task_instance(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    scope: ResolvedScope,
    try_number: Option<i32>,
) -> Result<Option<TaskInstanceRow>, sqlx::Error> {
    // With `try_number` the reference turns off the ORM's current-attempt (`working_set`) filter,
    // so archived attempts are addressable; without it only the live row is read.
    let sql = if try_number.is_some() {
        "select dag_version_id::text as dag_version_id, try_number, region_id::text as region_id, \
         region_index from task_instance where dag_id = $1 and run_id = $2 and task_id = $3 \
         and region_id = $4::uuid and region_index = $5 and try_number = $6 limit 1"
    } else {
        "select dag_version_id::text as dag_version_id, try_number, region_id::text as region_id, \
         region_index from task_instance where dag_id = $1 and run_id = $2 and task_id = $3 \
         and region_id = $4::uuid and region_index = $5 and working_set limit 1"
    };
    let mut query = sqlx::query(sql)
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(scope.region_id.to_string())
        .bind(scope.region_index);
    if let Some(number) = try_number {
        query = query.bind(number);
    }
    let row = query.fetch_optional(pool).await?;
    let Some(row) = row else { return Ok(None) };
    let dag_version_id = row
        .try_get::<Option<String>, _>("dag_version_id")?
        .and_then(|value| Uuid::parse_str(&value).ok());
    let region_id = Uuid::parse_str(&row.try_get::<String, _>("region_id")?).unwrap_or(Uuid::nil());
    Ok(Some(TaskInstanceRow {
        dag_version_id,
        try_number: row.try_get("try_number")?,
        region_id,
        region_index: row.try_get("region_index")?,
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TaskInfo {
    task_type: String,
    task_module: String,
    mapped: bool,
    operator_links: Vec<(String, String)>,
}

impl TaskInfo {
    fn from_var(var: &Map<String, Value>) -> Self {
        let text = |keys: &[&str]| {
            keys.iter()
                .find_map(|key| var.get(*key).and_then(Value::as_str))
                .unwrap_or_default()
                .to_string()
        };
        let mut operator_links = Vec::new();
        if let Some(links) = var.get("_operator_extra_links").and_then(Value::as_object) {
            for (name, key) in links {
                operator_links.push((name.clone(), key.as_str().unwrap_or_default().to_string()));
            }
        }
        TaskInfo {
            task_type: text(&["task_type", "_task_type"]),
            task_module: text(&["_task_module", "task_module"]),
            mapped: var
                .get("_is_mapped")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            operator_links,
        }
    }
}

fn extract_task(data: &Value, task_id: &str) -> Option<TaskInfo> {
    let tasks = data.get("dag")?.get("tasks")?.as_array()?;
    let mut found = None;
    for task in tasks {
        if task.get("__type").and_then(Value::as_str) != Some("operator") {
            continue;
        }
        let Some(var) = task.get("__var").and_then(Value::as_object) else {
            continue;
        };
        if var.get("task_id").and_then(Value::as_str) != Some(task_id) {
            continue;
        }
        found = Some(TaskInfo::from_var(var));
    }
    found
}

type VersionData = (Option<Uuid>, Value);

fn version_row(row: &sqlx::postgres::PgRow) -> Result<VersionData, sqlx::Error> {
    let id = row
        .try_get::<String, _>("id")
        .ok()
        .and_then(|value| Uuid::parse_str(&value).ok());
    Ok((
        id,
        airflow_db::serialized_row_data(row)?.unwrap_or_default(),
    ))
}

async fn load_version_data(
    pool: &PgPool,
    version_id: &str,
) -> Result<Option<VersionData>, sqlx::Error> {
    let row = sqlx::query(
        "select s.dag_version_id::text as id, s.data, s.data_compressed from dag_version v \
         join serialized_dag s on s.dag_version_id = v.id where v.id = $1::uuid limit 1",
    )
    .bind(version_id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(version_row).transpose()
}

async fn load_latest_dag_data(
    pool: &PgPool,
    dag_id: &str,
) -> Result<Option<VersionData>, sqlx::Error> {
    let row = sqlx::query(
        "select s.dag_version_id::text as id, s.data, s.data_compressed from dag_version v \
         join serialized_dag s on s.dag_version_id = v.id where v.dag_id = $1 \
         order by v.version_number desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(version_row).transpose()
}

/// Resolve the serialized Dag and task like `get_dag_for_run_or_latest_version` +
/// `TaskCoordinateResolver.get_task` (`routes/public/extra_links.py:78-84`).
async fn load_task(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    ti: &TaskInstanceRow,
) -> Result<(Value, TaskInfo, Option<Uuid>), ApiError> {
    if let Some(version_id) = ti.dag_version_id {
        let (loaded_id, data) = load_version_data(pool, &version_id.to_string())
            .await
            .map_err(|err| ApiError::Internal(err.to_string()))?
            .ok_or_else(|| task_not_found(task_id))?;
        if !data.is_object() {
            return Err(task_not_found(task_id));
        }
        if data
            .get("dag")
            .and_then(|dag| dag.get("dag_id"))
            .and_then(Value::as_str)
            != Some(dag_id)
        {
            return Err(task_not_found(task_id));
        }
        let info = extract_task(&data, task_id).ok_or_else(|| task_not_found(task_id))?;
        return Ok((data, info, loaded_id.or(Some(version_id))));
    }

    // `ti.dag_version_id is None` takes `get_dag_for_run_or_latest_version(dag_bag, ti.dag_run, ...)`.
    let run: Option<(Option<String>, Option<String>)> = sqlx::query_as(
        "select created_dag_version_id::text, bundle_version from dag_run \
         where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await
    .map_err(|err| ApiError::Internal(err.to_string()))?;
    let mut loaded = None;
    if let Some((created, bundle_version)) = &run {
        if let Some(created) = created {
            loaded = load_version_data(pool, created)
                .await
                .map_err(|err| ApiError::Internal(err.to_string()))?
                .filter(|(_, data)| data.is_object());
        }
        if loaded.is_none()
            && (created.is_none() || bundle_version.as_deref().is_none_or(str::is_empty))
        {
            loaded = load_latest_dag_data(pool, dag_id)
                .await
                .map_err(|err| ApiError::Internal(err.to_string()))?
                .filter(|(_, data)| data.is_object());
        }
    } else {
        loaded = load_latest_dag_data(pool, dag_id)
            .await
            .map_err(|err| ApiError::Internal(err.to_string()))?
            .filter(|(_, data)| data.is_object());
    }
    let Some((version_id, data)) = loaded else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
    let info = extract_task(&data, task_id).ok_or_else(|| task_not_found(task_id))?;
    Ok((data, info, version_id))
}

#[derive(Debug, Clone, Deserialize)]
struct PluginLink {
    name: String,
    /// `None` when the link's class is not registered by a plugin (not team-restricted);
    /// otherwise the teams of the plugins that registered the class, with `null` for global.
    #[serde(default)]
    teams: Option<Vec<Option<String>>>,
    #[serde(default)]
    operators: Vec<[String; 2]>,
}

impl PluginLink {
    fn visible(&self, team: Option<&str>) -> bool {
        match &self.teams {
            None => true,
            Some(teams) => teams
                .iter()
                .any(|entry| entry.is_none() || entry.as_deref() == team),
        }
    }

    fn matches_exact(&self, task: &TaskInfo) -> bool {
        self.operators
            .iter()
            .any(|[module, name]| module == &task.task_module && name == &task.task_type)
    }

    fn matches_mapped_class(&self, task: &TaskInfo) -> bool {
        // SerializedMappedOperator.operator_extra_link_dict matches the class name as a substring.
        !self.operators.is_empty()
            && self
                .operators
                .iter()
                .any(|[_, name]| name.contains(&task.task_type))
    }
}

#[derive(Debug, Clone, Deserialize)]
struct Registry {
    #[serde(default)]
    global: Vec<PluginLink>,
    #[serde(default)]
    operator: Vec<PluginLink>,
}

#[derive(Debug, Clone)]
enum LinkKind {
    XCom(String),
    Plugin(PluginLink),
}

/// The visible links in `sorted(set(operator) | set(global))` order. An operator link wins over
/// a global plugin link with the same name (`_find_operator_link` and `get_extra_links`), and a
/// plugin link wins over the serialized XCom link it overrides.
fn select_links(
    registry: &Registry,
    task: &TaskInfo,
    multi_team: bool,
    team_name: Option<&str>,
) -> Vec<(String, LinkKind)> {
    let mut operator: BTreeMap<String, LinkKind> = BTreeMap::new();
    for (name, key) in &task.operator_links {
        operator.insert(name.clone(), LinkKind::XCom(key.clone()));
    }
    for link in &registry.operator {
        if link.matches_exact(task) {
            operator.insert(link.name.clone(), LinkKind::Plugin(link.clone()));
        }
    }
    if task.mapped {
        for link in &registry.operator {
            if link.matches_mapped_class(task) {
                operator.insert(link.name.clone(), LinkKind::Plugin(link.clone()));
            }
        }
    }
    let mut global: BTreeMap<String, LinkKind> = BTreeMap::new();
    for link in &registry.global {
        global.insert(link.name.clone(), LinkKind::Plugin(link.clone()));
    }
    let names: BTreeSet<String> = operator.keys().chain(global.keys()).cloned().collect();
    names
        .into_iter()
        .filter_map(|name| {
            let selected = operator.get(&name).or_else(|| global.get(&name))?.clone();
            if multi_team {
                let visible = match &selected {
                    // Operator-defined links (XComOperatorLink) are not plugin-owned.
                    LinkKind::XCom(_) => true,
                    LinkKind::Plugin(link) => link.visible(team_name),
                };
                if !visible {
                    return None;
                }
            }
            Some((name, selected))
        })
        .collect()
}

fn xcom_backend_is_default(value: Option<&str>) -> bool {
    matches!(
        value.map(str::trim),
        None | Some("") | Some(DEFAULT_XCOM_BACKEND)
    )
}

fn custom_xcom_backend() -> bool {
    !xcom_backend_is_default(airflow_config::get("core", "xcom_backend").as_deref())
}

fn needs_child_link(link: &LinkKind, custom_xcom: bool) -> bool {
    match link {
        LinkKind::Plugin(_) => true,
        // Custom XCom backends are user code: their operator links stay in the Python child.
        LinkKind::XCom(_) => custom_xcom,
    }
}

async fn plugin_registry() -> Result<Arc<Registry>, ApiError> {
    static REGISTRY: tokio::sync::Mutex<Option<Arc<Registry>>> =
        tokio::sync::Mutex::const_new(None);
    let mut cached = REGISTRY.lock().await;
    if let Some(registry) = cached.as_ref() {
        return Ok(Arc::clone(registry));
    }
    let value = crate::metadata::extra_link_plugins()
        .await
        .map_err(ApiError::Internal)?;
    let registry: Registry = serde_json::from_value(value)
        .map_err(|err| ApiError::Internal(format!("metadata child: {err}")))?;
    let registry = Arc::new(registry);
    *cached = Some(Arc::clone(&registry));
    Ok(registry)
}

async fn run_child(request: &Value) -> Result<Value, ApiError> {
    let command = std::env::var("RUST_API_CHILD")
        .map_err(|_| ApiError::NotPorted("RUST_API_CHILD is not configured".to_string()))?;
    let mut child = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(&command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| ApiError::Internal(format!("extra links child: {err}")))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(request.to_string().as_bytes())
            .await
            .map_err(|err| ApiError::Internal(format!("extra links child: {err}")))?;
    }
    let output = tokio::time::timeout(Duration::from_secs(120), child.wait_with_output())
        .await
        .map_err(|_| ApiError::Internal("extra links child timed out".to_string()))?
        .map_err(|err| ApiError::Internal(format!("extra links child: {err}")))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("");
    let answer: Value = serde_json::from_str(line).map_err(|_| {
        ApiError::Internal(format!(
            "extra links child: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    })?;
    if let Some(status) = answer.get("status").and_then(Value::as_u64) {
        let detail = answer.get("detail").cloned().unwrap_or(Value::Null);
        return Err(match status {
            400 => ApiError::BadRequest(detail_string(&detail)),
            404 => ApiError::NotFound(detail_string(&detail)),
            409 => ApiError::Conflict(detail),
            _ => ApiError::Internal(detail_string(&detail)),
        });
    }
    Ok(answer)
}

fn detail_string(detail: &Value) -> String {
    detail
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| detail.to_string())
}

async fn child_links(
    data: &Value,
    dag_version_id: Option<Uuid>,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    ti: &TaskInstanceRow,
    names: &[String],
) -> Result<Map<String, Value>, ApiError> {
    let request = json!({
        "mode": "links",
        "dag_data": data,
        "task_id": task_id,
        "dag_version_id": dag_version_id.map(|id| id.to_string()),
        "ti_key": {
            "dag_id": dag_id,
            "task_id": task_id,
            "run_id": run_id,
            "try_number": ti.try_number,
            "map_index": ti.region_index,
        },
        "region_id": ti.region_id.to_string(),
        "link_names": names,
    });
    let answer = run_child(&request).await?;
    Ok(answer
        .get("links")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default())
}

/// `XComOperatorLink.get_link` (`serialization/definitions/operatorlink.py:49-89`) over the
/// 3.4.1 dual XCom store, keeping `XComModel.get_many`'s producer/try/region filters, ordering and
/// `json.loads` + `stringify` value handling.
async fn native_xcom_link(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    ti: &TaskInstanceRow,
    xcom_key: &str,
) -> Result<String, ApiError> {
    if xcom_key.is_empty() {
        return Err(ApiError::Internal(
            "ValueError: XCom key must be a non-empty string. Received: ''".to_string(),
        ));
    }
    let region_filter = "ti.region_id = $7::uuid \
        or ($7::uuid = '00000000-0000-0000-0000-000000000000'::uuid \
            and exists (select 1 from dynamic_region r \
                        where r.id = ti.region_id and r.dag_id = $1 and r.run_id = $2 \
                          and r.node_id = $3 and r.parent_region_id is null))";
    let sql = format!(
        "select value from ( \
           select x2.value as value, dr.logical_date as logical_date, x2.timestamp as timestamp \
           from xcom_v2 x2 \
           join task_instance ti on ti.id = x2.task_instance_id \
           join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
           where x2.key = $6 and ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 \
             and ti.try_number = $4 and ti.region_index = $5 and ({region_filter}) \
           union all \
           select x1.value as value, dr.logical_date as logical_date, x1.timestamp as timestamp \
           from legacy_task_data_owner o \
           join xcom_v1 x1 on x1.dag_id = o.dag_id and x1.task_id = o.task_id \
             and x1.run_id = o.run_id and x1.map_index = o.map_index \
           join task_instance ti on ti.id = o.task_instance_id \
           join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id \
           where x1.key = $6 and ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 \
             and ti.try_number = $4 and ti.region_index = $5 and ({region_filter}) \
             and not exists (select 1 from xcom_v2 x2 \
                             where x2.task_instance_id = o.task_instance_id and x2.key = x1.key) \
         ) links \
         order by logical_date desc, timestamp desc limit 1"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(ti.try_number)
        .bind(ti.region_index)
        .bind(xcom_key)
        .bind(ti.region_id.to_string())
        .fetch_optional(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    let Some(row) = row else {
        return Ok(String::new());
    };
    let raw: Option<Value> = row
        .try_get("value")
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    let raw = raw.unwrap_or(Value::Null);
    let parsed = match &raw {
        Value::String(text) => serde_json::from_str::<Value>(text).unwrap_or_else(|_| raw.clone()),
        _ => raw,
    };
    let rendered = crate::stringify::stringify(&parsed).map_err(ApiError::Internal)?;
    Ok(crate::stringify::python_str(&rendered))
}

fn link_json_value(value: Option<&Value>) -> Result<Value, ApiError> {
    let Some(value) = value else {
        return Ok(Value::Null);
    };
    match value {
        Value::Null => Ok(Value::Null),
        Value::Bool(false) => Ok(Value::Null),
        Value::String(text) if text.is_empty() => Ok(Value::Null),
        Value::String(text) => Ok(Value::String(text.clone())),
        Value::Number(number) if number.as_f64() == Some(0.0) => Ok(Value::Null),
        Value::Array(items) if items.is_empty() => Ok(Value::Null),
        Value::Object(map) if map.is_empty() => Ok(Value::Null),
        _ => Err(ApiError::Internal(
            "Response validation error: extra link URL must be a string or null".to_string(),
        )),
    }
}

/// Run the native resolution and relay the answer: either the two-field collection or an HTTP error.
pub async fn extra_links(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    params: &Params,
) -> Result<String, ApiError> {
    let region_id = params
        .region_id
        .as_deref()
        .map(|raw| Uuid::parse_str(raw).expect("parse_query validated the UUID"));
    let scope = Scope {
        map_index: params.map_index,
        region_id,
        region_index: params.region_index,
    };
    let resolved = resolve_scope(dag_id, run_id, task_id, scope)
        .await
        .map_err(scope_error)?;
    let pool = crate::task_state_store::db()
        .await
        .map_err(ApiError::Internal)?;
    let Some(ti) = load_task_instance(pool, dag_id, run_id, task_id, resolved, params.try_number)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?
    else {
        return Err(ApiError::NotFound("TaskInstance not found".to_string()));
    };
    let (data, task, dag_version_id) = load_task(pool, dag_id, run_id, task_id, &ti).await?;

    let registry = plugin_registry().await?;
    let multi_team = airflow_config::multi_team();
    let team_name = if multi_team {
        sqlx::query_scalar::<_, String>(
            "select t.name from dag d \
             join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
             join team t on t.name = bt.team_name \
             where d.dag_id = $1",
        )
        .bind(dag_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?
    } else {
        None
    };
    let links = select_links(&registry, &task, multi_team, team_name.as_deref());
    let custom_xcom = custom_xcom_backend();
    let child_names: Vec<String> = links
        .iter()
        .filter(|(_, kind)| needs_child_link(kind, custom_xcom))
        .map(|(name, _)| name.clone())
        .collect();
    let child_values = if child_names.is_empty() {
        Map::new()
    } else {
        child_links(
            &data,
            dag_version_id,
            dag_id,
            run_id,
            task_id,
            &ti,
            &child_names,
        )
        .await?
    };

    let mut out = Map::new();
    for (name, kind) in links {
        let value = match kind {
            LinkKind::Plugin(_) => link_json_value(child_values.get(&name))?,
            LinkKind::XCom(_) if custom_xcom => link_json_value(child_values.get(&name))?,
            LinkKind::XCom(key) => {
                let value = native_xcom_link(pool, dag_id, run_id, task_id, &ti, &key).await?;
                link_json_value(Some(&Value::String(value)))?
            }
        };
        out.insert(name, value);
    }
    let total = out.len();
    Ok(json!({"extra_links": out, "total_entries": total}).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_query_parameters_are_listed_in_declaration_order() {
        let error =
            parse_query("try_number=x&region_index=y&region_id=nope&map_index=x").unwrap_err();
        assert_eq!(error.status(), 422);
        let body: Value = serde_json::from_str(&error.body()).expect("valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        let locs: Vec<&Value> = detail.iter().map(|item| &item["loc"][1]).collect();
        assert_eq!(
            locs,
            vec![
                &json!("map_index"),
                &json!("region_id"),
                &json!("region_index"),
                &json!("try_number"),
            ]
        );
    }

    #[test]
    fn the_scope_parameters_are_validated_like_pydantic() {
        assert!(parse_query("").is_ok());
        assert!(parse_query("try_number=2&map_index=-1").is_ok());
        let error = parse_query("region_index=-2").expect_err("ge");
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("greater_than_equal"));
        let error = parse_query("region_id=nope").expect_err("uuid");
        assert_eq!(error.status(), 422);
        let body: Value = serde_json::from_str(&error.body()).expect("valid JSON");
        assert_eq!(body["detail"][0]["type"], "uuid_parsing");
        assert_eq!(
            body["detail"][0]["ctx"]["error"],
            "invalid character: found `n` at 0"
        );
        // `_task_scope` raises the plain 422 after pydantic validation.
        let error = parse_query("map_index=-2").expect_err("map_index");
        assert_eq!(error.status(), 422);
        assert_eq!(
            error.body(),
            r#"{"detail":"map_index must be greater than or equal to -1"}"#
        );
        // A pydantic error is reported before the plain map_index check.
        let error = parse_query("map_index=-2&try_number=x").expect_err("try_number");
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("\"type\":\"int_parsing\""));
        assert!(!error.body().contains("map_index must"));
    }

    fn task(links: &[(&str, &str)], mapped: bool, task_type: &str) -> TaskInfo {
        TaskInfo {
            task_type: task_type.to_string(),
            task_module: "custom.ops".to_string(),
            mapped,
            operator_links: links
                .iter()
                .map(|(name, key)| (name.to_string(), key.to_string()))
                .collect(),
        }
    }

    fn plugin(
        name: &str,
        teams: Option<&[Option<&str>]>,
        operators: &[(&str, &str)],
    ) -> PluginLink {
        PluginLink {
            name: name.to_string(),
            teams: teams.map(|teams| teams.iter().map(|team| team.map(str::to_string)).collect()),
            operators: operators
                .iter()
                .map(|(module, name)| [module.to_string(), name.to_string()])
                .collect(),
        }
    }

    #[test]
    fn serialized_xcom_links_resolve_without_the_child() {
        let registry = Registry {
            global: vec![],
            operator: vec![],
        };
        let task = task(&[("Probe", "_link_Probe")], false, "LinkOperator");
        let links = select_links(&registry, &task, false, None);
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].0, "Probe");
        assert!(matches!(&links[0].1, LinkKind::XCom(key) if key == "_link_Probe"));
        assert!(!needs_child_link(&links[0].1, false));
    }

    #[test]
    fn plugin_operator_links_need_the_child_and_override_serialized_links() {
        let registry = Registry {
            global: vec![],
            operator: vec![plugin(
                "Probe",
                Some(&[None]),
                &[("custom.ops", "LinkOperator")],
            )],
        };
        let task = task(&[("Probe", "_link_Probe")], false, "LinkOperator");
        let links = select_links(&registry, &task, false, None);
        assert!(matches!(&links[0].1, LinkKind::Plugin(_)));
        assert!(needs_child_link(&links[0].1, false));

        let other_module = Registry {
            global: vec![],
            operator: vec![plugin(
                "Probe",
                Some(&[None]),
                &[("other.module", "LinkOperator")],
            )],
        };
        let links = select_links(&other_module, &task, false, None);
        assert!(matches!(&links[0].1, LinkKind::XCom(key) if key == "_link_Probe"));
    }

    #[test]
    fn mapped_operator_plugin_matching_uses_class_name_substring() {
        let registry = Registry {
            global: vec![],
            operator: vec![plugin(
                "Mapped",
                Some(&[None]),
                &[("provider.ops", "CustomOperatorMapped")],
            )],
        };
        let mapped = task(&[], true, "CustomOperator");
        let unmapped = task(&[], false, "CustomOperator");
        assert!(matches!(
            &select_links(&registry, &mapped, false, None)[0].1,
            LinkKind::Plugin(_)
        ));
        assert!(select_links(&registry, &unmapped, false, None).is_empty());
    }

    #[test]
    fn global_plugin_links_and_team_visibility_follow_the_reference() {
        let registry = Registry {
            global: vec![
                plugin("Team A", Some(&[Some("team-a")]), &[]),
                plugin("Everyone", Some(&[None]), &[]),
            ],
            operator: vec![],
        };
        let task = task(&[("Own", "_link_Own")], false, "LinkOperator");
        let names = |multi: bool, team: Option<&str>| -> Vec<String> {
            select_links(&registry, &task, multi, team)
                .into_iter()
                .map(|(name, _)| name)
                .collect()
        };
        assert_eq!(
            names(true, Some("team-a")),
            vec!["Everyone", "Own", "Team A"]
        );
        assert_eq!(names(true, Some("team-b")), vec!["Everyone", "Own"]);
        assert_eq!(names(true, None), vec!["Everyone", "Own"]);
        assert_eq!(
            names(false, Some("team-b")),
            vec!["Everyone", "Own", "Team A"]
        );

        // A team plugin reusing the operator link's name does not make the operator link
        // team-scoped: the operator link wins lookup and ownership is by class.
        let collision = Registry {
            global: vec![plugin("Own", Some(&[Some("team-a")]), &[])],
            operator: vec![],
        };
        let selected = select_links(&collision, &task, true, Some("team-b"));
        assert_eq!(selected.len(), 1);
        assert!(matches!(&selected[0].1, LinkKind::XCom(key) if key == "_link_Own"));
    }

    #[test]
    fn custom_xcom_backend_routes_operator_links_through_the_child() {
        assert!(xcom_backend_is_default(None));
        assert!(xcom_backend_is_default(Some("")));
        assert!(xcom_backend_is_default(Some(DEFAULT_XCOM_BACKEND)));
        assert!(!xcom_backend_is_default(Some("my.backend.CustomXCom")));
        let xcom = LinkKind::XCom("_link_Probe".to_string());
        assert!(!needs_child_link(&xcom, false));
        assert!(needs_child_link(&xcom, true));
    }

    #[test]
    fn link_values_are_null_coerced_and_fail_on_non_strings() {
        assert_eq!(link_json_value(None).unwrap(), Value::Null);
        assert_eq!(link_json_value(Some(&json!(null))).unwrap(), Value::Null);
        assert_eq!(link_json_value(Some(&json!(""))).unwrap(), Value::Null);
        assert_eq!(link_json_value(Some(&json!(false))).unwrap(), Value::Null);
        assert_eq!(link_json_value(Some(&json!(0))).unwrap(), Value::Null);
        assert_eq!(link_json_value(Some(&json!({}))).unwrap(), Value::Null);
        assert_eq!(
            link_json_value(Some(&json!("https://example.com"))).unwrap(),
            json!("https://example.com")
        );
        assert!(link_json_value(Some(&json!(["a"]))).is_err());
    }

    #[test]
    fn registry_parses_the_metadata_snapshot_shape() {
        let value = json!({
            "global": [{"name": "Team A", "teams": ["team-a"], "operators": []}],
            "operator": [{
                "name": "Operator Probe",
                "teams": [null],
                "operators": [["airflow.providers.standard.operators.bash", "BashOperator"]]
            }]
        });
        let registry: Registry = serde_json::from_value(value).expect("registry");
        assert_eq!(registry.global.len(), 1);
        assert_eq!(registry.global[0].name, "Team A");
        assert_eq!(registry.operator[0].operators[0][1], "BashOperator");
        assert!(!registry.global[0].visible(None));
        assert!(registry.global[0].visible(Some("team-a")));
        assert!(registry.operator[0].visible(Some("team-b")));
    }

    #[test]
    fn task_info_reads_serialized_operator_extra_links_and_mapped_flag() {
        let data = json!({"dag": {"tasks": [
            {"__type": "operator", "__var": {"task_id": "linked", "task_type": "LinkOperator",
                "_task_module": "custom.ops", "_operator_extra_links": {"Probe": "_link_Probe"},
                "_is_mapped": true}}
        ]}});
        let info = extract_task(&data, "linked").expect("task");
        assert_eq!(info.task_type, "LinkOperator");
        assert_eq!(info.task_module, "custom.ops");
        assert!(info.mapped);
        assert_eq!(
            info.operator_links,
            vec![("Probe".to_string(), "_link_Probe".to_string())]
        );
        assert!(extract_task(&data, "missing").is_none());
    }
}
