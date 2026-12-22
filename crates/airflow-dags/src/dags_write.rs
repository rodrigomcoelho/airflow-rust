//! Write endpoints of the Dag family: `PATCH /api/v2/dags/{dag_id}` (pause/unpause/drain) and
//! `POST /api/v2/dags/{dag_id}/dagRuns` (manual run).
//!
//! Sources: `core_api/routes/public/dags.py:325-363` (parallel update mask and body validators),
//! `core_api/datamodels/dags.py:164-181` (`DAGPatchBody`, `DAGPatchBodyPartial`),
//! `core_api/services/public/dags.py:36-42` (`get_scheduling_state`),
//! `models/dag.py:497-512` (`scheduling_state` property and setter),
//! `core_api/routes/public/dag_run.py:782-880` (trigger flow),
//! `core_api/datamodels/dag_run.py:227-293` (body, `validate_context`),
//! `serialization/definitions/dag.py:614-727` (`create_dagrun`),
//! `serialization/definitions/dag.py:1436-1506` (`_create_orm_dagrun`: run row + `verify_integrity`)
//! and `models/taskinstance.py:1364-1417` (`insert_mapping`: the TI columns the run creates).

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::api_error::{
    ApiError, as_bool, as_datetime, bool_error, datetime_error, extra_errors, field_error,
    model_error, parse_body, unprocessable,
};
use crate::executor_config::UnsupportedExecutorConfig;
use crate::task_settings::DagTasks;

pub(crate) const PATCH_FIELDS: [&str; 2] = ["is_paused", "scheduling_state"];
const TRIGGER_FIELDS: [&str; 10] = [
    "dag_run_id",
    "data_interval_start",
    "data_interval_end",
    "logical_date",
    "run_after",
    "conf",
    "note",
    "partition_key",
    "bundle_version",
    "drain_dag",
];

// ---------------------------------------------------------------------------------------------
// PATCH /api/v2/dags/{dag_id}
// ---------------------------------------------------------------------------------------------

/// [pydantic's `DAGPatchBody`](datamodels/dags.py:164): both fields optional, exactly one non-null.
pub(crate) struct PatchBody {
    pub(crate) is_paused: Option<bool>,
    pub(crate) scheduling_state: Option<String>,
    /// `model_fields_set`: the keys the client sent, null ones included.
    pub(crate) present: HashSet<String>,
    pub(crate) raw: Map<String, Value>,
}

pub(crate) fn parse_patch(bytes: &[u8]) -> Result<PatchBody, ApiError> {
    let body = parse_body(bytes)?;
    let mut errors = Vec::new();

    let is_paused = match body.get("is_paused") {
        None | Some(Value::Null) => None,
        Some(value) => match as_bool(value) {
            Some(flag) => Some(flag),
            None => {
                errors.push(bool_error("is_paused", value));
                None
            }
        },
    };
    let scheduling_state = match body.get("scheduling_state") {
        None | Some(Value::Null) => None,
        Some(Value::String(state))
            if ["active", "draining", "paused"].contains(&state.as_str()) =>
        {
            Some(state.clone())
        }
        Some(value) => {
            let mut error = field_error(
                "enum",
                "scheduling_state",
                "Input should be 'active', 'draining' or 'paused'",
                value,
            );
            error["ctx"] = json!({ "expected": "'active', 'draining' or 'paused'" });
            errors.push(error);
            None
        }
    };
    errors.extend(extra_errors(&body, &PATCH_FIELDS));
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }

    Ok(PatchBody {
        is_paused,
        scheduling_state,
        present: body.keys().cloned().collect(),
        raw: body,
    })
}

pub(crate) fn single_state(
    body: &PatchBody,
    input: Value,
    partial: bool,
) -> Result<String, ApiError> {
    let provided = [
        ("is_paused", body.is_paused.is_some()),
        ("scheduling_state", body.scheduling_state.is_some()),
    ];
    let count = provided.iter().filter(|(_, set)| *set).count();
    if count != 1 {
        return Err(unprocessable(vec![model_error(
            "Exactly one of `is_paused` or `scheduling_state` must be provided",
            &input,
            partial,
        )]));
    }
    if let Some(state) = &body.scheduling_state {
        return Ok(state.clone());
    }
    Ok(if body.is_paused == Some(true) {
        "paused"
    } else {
        "active"
    }
    .to_string())
}

pub(crate) fn filtered(body: &PatchBody, mask: &[String]) -> Map<String, Value> {
    let mut out = Map::new();
    for (key, value) in &body.raw {
        if body.present.contains(key) && mask.contains(key) {
            out.insert(key.clone(), value.clone());
        }
    }
    out
}

pub async fn patch(
    pool: &PgPool,
    dag_id: &str,
    bytes: &[u8],
    update_mask: Option<Vec<String>>,
) -> Result<String, ApiError> {
    let body = parse_patch(bytes)?;

    let state = match &update_mask {
        Some(mask) => {
            if mask.len() != 1 || !PATCH_FIELDS.contains(&mask[0].as_str()) {
                return Err(ApiError::BadRequest(
                    "Only one of `is_paused` or `scheduling_state` can be updated through the REST API"
                        .to_string(),
                ));
            }
            let filtered_body = filtered(&body, mask);
            let partial = PatchBody {
                is_paused: filtered_body.get("is_paused").and_then(as_bool),
                scheduling_state: filtered_body
                    .get("scheduling_state")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                present: filtered_body.keys().cloned().collect(),
                raw: filtered_body,
            };
            single_state(&partial, Value::Object(partial.raw.clone()), true)?
        }
        None => single_state(&body, Value::Object(body.raw.clone()), false)?,
    };

    let exists = sqlx::query_scalar::<_, String>("select dag_id from dag where dag_id = $1")
        .bind(dag_id)
        .fetch_optional(pool)
        .await
        .map_err(internal)?;
    if exists.is_none() {
        return Err(ApiError::NotFound(format!(
            "Dag with id: {dag_id} was not found"
        )));
    }

    sqlx::query("update dag set is_paused = $2, is_draining = $3 where dag_id = $1")
        .bind(dag_id)
        .bind(state == "paused")
        .bind(state == "draining")
        .execute(pool)
        .await
        .map_err(internal)?;

    let dag = crate::dag_list::get(pool, dag_id)
        .await
        .map_err(internal)?
        .ok_or_else(|| ApiError::NotFound(format!("Dag with id: {dag_id} was not found")))?;
    serde_json::to_string(&dag).map_err(internal)
}

// ---------------------------------------------------------------------------------------------
// POST /api/v2/dags/{dag_id}/dagRuns
// ---------------------------------------------------------------------------------------------

struct TriggerBody {
    dag_run_id: Option<String>,
    data_interval_start: Option<DateTime<Utc>>,
    data_interval_end: Option<DateTime<Utc>>,
    logical_date: Option<DateTime<Utc>>,
    run_after: Option<DateTime<Utc>>,
    conf: Option<Value>,
    note: Option<String>,
    partition_key: Option<String>,
    bundle_version: Option<String>,
    drain_dag: bool,
}

fn text_field(body: &Map<String, Value>, name: &str, errors: &mut Vec<Value>) -> Option<String> {
    match body.get(name) {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(value) => {
            errors.push(field_error(
                "string_type",
                name,
                "Input should be a valid string",
                value,
            ));
            None
        }
    }
}

fn datetime_field(
    body: &Map<String, Value>,
    name: &str,
    errors: &mut Vec<Value>,
) -> Option<DateTime<Utc>> {
    match body.get(name) {
        None | Some(Value::Null) => None,
        Some(value) => match as_datetime(value) {
            Some(datetime) => Some(datetime),
            None => {
                errors.push(datetime_error(name, value));
                None
            }
        },
    }
}

fn parse_trigger(bytes: &[u8], kind: RunKind) -> Result<TriggerBody, ApiError> {
    let body = parse_body(bytes)?;
    let mut errors = Vec::new();

    let dag_run_id = text_field(&body, "dag_run_id", &mut errors);
    let data_interval_start = datetime_field(&body, "data_interval_start", &mut errors);
    let data_interval_end = datetime_field(&body, "data_interval_end", &mut errors);
    let logical_date = datetime_field(&body, "logical_date", &mut errors);
    let run_after = datetime_field(&body, "run_after", &mut errors);

    let conf = match body.get("conf") {
        None => Some(json!({})),
        Some(Value::Null) => Some(Value::Null),
        Some(Value::Object(_)) => body.get("conf").cloned(),
        Some(value) => {
            errors.push(field_error(
                "dict_type",
                "conf",
                "Input should be a valid dictionary",
                value,
            ));
            None
        }
    };
    let note = text_field(&body, "note", &mut errors);
    let partition_key = text_field(&body, "partition_key", &mut errors);
    let bundle_version = text_field(&body, "bundle_version", &mut errors);

    let drain_dag = match body.get("drain_dag") {
        None => false,
        Some(value) => match as_bool(value) {
            Some(flag) => flag,
            None => {
                errors.push(bool_error("drain_dag", value));
                false
            }
        },
    };

    errors.extend(extra_errors(&body, &TRIGGER_FIELDS));
    if kind.is_manual() && !body.contains_key("logical_date") {
        errors.insert(
            0,
            json!({
                "type": "missing",
                "loc": ["body", "logical_date"],
                "msg": "Field required",
                "input": Value::Object(body.clone()),
            }),
        );
    }
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }
    if data_interval_start.is_some() != data_interval_end.is_some() {
        return Err(unprocessable(vec![model_error(
            "Either both data_interval_start and data_interval_end must be provided or both must be None",
            &Value::Object(body.clone()),
            false,
        )]));
    }

    Ok(TriggerBody {
        dag_run_id,
        data_interval_start,
        data_interval_end,
        logical_date,
        run_after,
        conf,
        note,
        partition_key,
        bundle_version,
        drain_dag,
    })
}

/// `DagRun.validate_run_id`: reserved prefixes, the scheduler pattern, then the manual check.
fn validate_run_id(run_id: &str) -> Result<(), String> {
    if run_id.contains("..") {
        return Err(format!(
            "The run_id '{run_id}' must not contain '..' to prevent path traversal"
        ));
    }
    let timestamp_form = regex_like_timestamp_run_id(run_id);
    if timestamp_form {
        return Ok(());
    }
    let allowed = "^[A-Za-z0-9_.~:+-]+$";
    if run_id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || "_.~:+-".contains(c))
    {
        if let Some(prefix) = ["scheduled", "asset_triggered"]
            .iter()
            .find(|prefix| run_id.starts_with(&format!("{prefix}__")))
        {
            return Err(format!(
                "A manual DAG run cannot use ID '{run_id}' since it is reserved for {prefix} runs"
            ));
        }
        return Ok(());
    }
    Err(format!(
        "The run_id provided '{run_id}' does not match regex pattern '{allowed}' or '^(?:manual|scheduled|asset_triggered)__(?:\\d{{4}}-\\d{{2}}-\\d{{2}}T\\d{{2}}:\\d{{2}}:\\d{{2}}\\+00:00)$'"
    ))
}

/// `RUN_ID_REGEX`: `manual__2026-01-01T00:00:00+00:00`.
fn regex_like_timestamp_run_id(run_id: &str) -> bool {
    let Some((prefix, rest)) = run_id.split_once("__") else {
        return false;
    };
    if !["manual", "scheduled", "asset_triggered"].contains(&prefix) {
        return false;
    }
    let bytes = rest.as_bytes();
    if bytes.len() != 25 {
        return false;
    }
    let shape = "dddd-dd-ddTdd:dd:dd+00:00";
    shape.chars().zip(bytes).all(|(want, got)| {
        if want == 'd' {
            got.is_ascii_digit()
        } else {
            *got == want as u8
        }
    })
}

/// Python's `datetime.isoformat()` for a UTC timestamp: `+00:00`, microseconds only when set.
pub fn python_isoformat(datetime: DateTime<Utc>) -> String {
    let base = datetime.format("%Y-%m-%dT%H:%M:%S").to_string();
    let micros = datetime.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}+00:00")
    } else {
        format!("{base}.{micros:06}+00:00")
    }
}

/// `priority_weight` per `task.priority_strategy`: own weight plus the transitive relatives.
/// Kept for callers that only have the task map (`clear.rs`); run creation computes all weights
/// once in [`DagTasks`].
pub(crate) fn priority_weight(task: &Value, tasks: &HashMap<&str, &Value>, rule: &str) -> i64 {
    let rule = match task.get("weight_rule") {
        Some(Value::Null) => "absolute",
        _ => rule,
    };
    if !matches!(rule, "absolute" | "downstream" | "upstream") {
        eprintln!(
            "airflow: task {}: custom priority weight rule {rule} is not supported natively; using downstream",
            task.get("task_id").and_then(Value::as_str).unwrap_or("")
        );
    }
    let own = |candidate: &Value| {
        crate::task_settings::db_safe_priority(i128::from(
            crate::task_settings::number_field(candidate, "priority_weight").unwrap_or(1),
        ))
    };
    let own_weight = own(task);
    if rule == "absolute" {
        return own_weight;
    }
    let mut children: HashMap<&str, Vec<&str>> = HashMap::new();
    for (task_id, candidate) in tasks {
        children.insert(task_id, task_ids(candidate));
    }
    let mut parents: HashMap<&str, Vec<&str>> = HashMap::new();
    for (task_id, candidate) in tasks {
        for child in task_ids(candidate) {
            if tasks.contains_key(child) {
                parents.entry(child).or_default().push(task_id);
            }
        }
    }
    let task_id = task.get("task_id").and_then(Value::as_str).unwrap_or("");
    let adjacency = if rule == "upstream" {
        &parents
    } else {
        &children
    };
    let mut seen: HashSet<&str> = HashSet::new();
    let mut total = 0_i128;
    let mut stack: Vec<&str> = adjacency.get(task_id).cloned().unwrap_or_default();
    while let Some(id) = stack.pop() {
        if !seen.insert(id) {
            continue;
        }
        let Some(candidate) = tasks.get(id) else {
            continue;
        };
        total += i128::from(own(candidate));
        stack.extend(adjacency.get(id).cloned().unwrap_or_default());
    }
    let total = i128::from(own_weight) + total;
    crate::task_settings::db_safe_priority(total)
}

fn task_ids(task: &Value) -> Vec<&str> {
    task.get("downstream_task_ids")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

/// Monotonic UUIDv7: same layout as RFC 9562, with the 12 free `rand_a` bits as a counter so two
/// ids minted in the same millisecond still sort in creation order.
#[derive(Default)]
struct UuidClock {
    last_ms: u64,
    counter: u16,
}

impl UuidClock {
    fn next(&mut self) -> uuid::Uuid {
        use std::time::{SystemTime, UNIX_EPOCH};
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as u64)
            .unwrap_or_default();
        if now == self.last_ms {
            self.counter = (self.counter + 1) & 0x0fff;
        } else {
            self.last_ms = now;
            self.counter = 0;
        }
        let random = uuid::Uuid::new_v4();
        let mut bytes = [0_u8; 16];
        bytes[..6].copy_from_slice(&now.to_be_bytes()[2..]);
        bytes[6] = 0x70 | ((self.counter >> 8) as u8 & 0x0f);
        bytes[7] = self.counter as u8;
        bytes[8] = 0x80 | (random.as_bytes()[8] & 0x3f);
        bytes[9..].copy_from_slice(&random.as_bytes()[9..]);
        uuid::Uuid::from_bytes(bytes)
    }
}

/// Errors creating task instances while writing a run.
#[derive(Debug)]
pub enum CreateTaskInstancesError {
    Database(sqlx::Error),
    ExecutorConfig(UnsupportedExecutorConfig),
}

impl std::fmt::Display for CreateTaskInstancesError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "{error}"),
            Self::ExecutorConfig(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for CreateTaskInstancesError {}

impl From<sqlx::Error> for CreateTaskInstancesError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<UnsupportedExecutorConfig> for CreateTaskInstancesError {
    fn from(error: UnsupportedExecutorConfig) -> Self {
        Self::ExecutorConfig(error)
    }
}

/// `TI.insert_mapping` (`taskinstance.py:1394-1417`) into `task_instance`, plus `verify_integrity`'s
/// task filter. `data` is the full `serialized_dag.data` root (`dag` and `client_defaults`).
/// Also used by the scheduler when it creates a scheduled run. Literal mapped inputs create their
/// slots here like `_create_tasks(expand_literals=True)`; XCom-driven mapped tasks keep a single
/// placeholder for the scheduler to expand later.
pub async fn create_task_instances(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    dag_version_id: &str,
    data: &Value,
    logical_date: Option<DateTime<Utc>>,
    carrier: &Value,
) -> Result<(), CreateTaskInstancesError> {
    let tasks = DagTasks::from_data(data);
    if tasks.tasks().is_empty() {
        return Ok(());
    }
    let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());

    let mut clock = UuidClock::default();
    for (task_id, task) in tasks.tasks() {
        let Some((start_date, end_date)) = tasks.date_range(task_id) else {
            continue;
        };
        if let Some(logical_date) = logical_date
            && (start_date.is_some_and(|start| start > logical_date)
                || end_date.is_some_and(|end| logical_date > end))
        {
            continue;
        }
        let Some(settings) = tasks.settings(task_id) else {
            continue;
        };
        let settings = settings?;
        let indexes: Vec<i32> = match crate::task_settings::literal_mapped_count(task) {
            Some(count) if count > 0 => (0..count).map(|index| index as i32).collect(),
            _ => vec![-1],
        };
        for region_index in indexes {
            sqlx::query(
                r#"
                insert into task_instance (
                    id, task_id, dag_id, run_id, try_number, hostname, unixname, queue, pool,
                    pool_slots, priority_weight, max_tries, executor, executor_config, operator,
                    custom_operator_name, is_stub, region_index, region_id, task_display_name,
                    dag_version_id, context_carrier
                ) values (
                    $1::uuid, $2, $3, $4, 0, '', $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                    $15, $16, '00000000-0000-0000-0000-000000000000'::uuid, $17, $18::uuid, $19
                )
                "#,
            )
            .bind(clock.next().to_string())
            .bind(&settings.task_id)
            .bind(dag_id)
            .bind(run_id)
            .bind(&unixname)
            .bind(&settings.queue)
            .bind(&settings.pool)
            .bind(settings.pool_slots)
            .bind(settings.priority_weight)
            .bind(settings.max_tries)
            .bind(settings.executor.as_deref())
            .bind(settings.executor_config.as_deref())
            .bind(&settings.operator)
            .bind(settings.custom_operator_name.as_deref())
            .bind(settings.is_stub)
            .bind(region_index)
            .bind(&settings.task_display_name)
            .bind(dag_version_id)
            .bind(json!({ "__var": carrier, "__type": "dict" }))
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}

/// Whether the latest Dag version has a task whose `executor_config` encoding the native trigger
/// cannot pickle; the API front door proxies that trigger before any write.
pub async fn dag_has_unsupported_executor_config(dag_id: &str) -> bool {
    let Some(pool) = airflow_db::pool().await else {
        return false;
    };
    let data = sqlx::query_scalar::<_, Value>(
        r#"
        select s.data
        from dag_version v
        join serialized_dag s on s.dag_version_id = v.id
        where v.dag_id = $1
        order by v.version_number desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();
    data.is_some_and(|data| crate::task_settings::unsupported_executor_config(&data).is_some())
}

fn internal(err: impl std::fmt::Display) -> ApiError {
    ApiError::Internal(err.to_string())
}

/// The API's 409 middleware answer for a `dag_run` unique violation (custom run id, or an already
/// used logical date). The request id it quotes is random, as in the original.
fn unique_violation(err: &sqlx::Error) -> Option<ApiError> {
    let database = err.as_database_error()?;
    if database.code().as_deref() != Some("23505") {
        return None;
    }
    let id = uuid::Uuid::new_v4().simple().to_string();
    Some(ApiError::Conflict(json!({
        "reason": "Unique constraint violation",
        "statement": "hidden",
        "orig_error": "hidden",
        "message": format!(
            "Serious error when handling your request. Check logs for more details - you will find it in api server when you look for ID {}",
            &id[..8]
        ),
    })))
}

pub enum TriggeredBy {
    RestApi,
    Ui,
}

/// The `DagRunType` value a created run carries; the run id prefix and the
/// `allowed_run_types` check follow it (`models/dagrun.py`, `utils/types.py:24-44`).
#[derive(Clone, Copy)]
pub enum RunKind {
    Manual,
    AssetMaterialization,
}

impl RunKind {
    fn value(self) -> &'static str {
        match self {
            RunKind::Manual => "manual",
            RunKind::AssetMaterialization => "asset_materialization",
        }
    }

    fn label(self) -> &'static str {
        match self {
            RunKind::Manual => "manual",
            RunKind::AssetMaterialization => "asset materialization",
        }
    }

    /// `MaterializeAssetBody` overrides the required `logical_date` with a None default.
    fn is_manual(self) -> bool {
        matches!(self, RunKind::Manual)
    }
}

impl TriggeredBy {
    /// The API stores the enum *name*.
    fn stored(&self) -> &'static str {
        match self {
            TriggeredBy::RestApi => "REST_API",
            TriggeredBy::Ui => "UI",
        }
    }
}

/// `get_display_name()`: FAB's `"{first_name} {last_name}"` of the token's user, or the Simple
/// username.
async fn display_name(pool: &PgPool, user_id: &str) -> Result<Option<String>, sqlx::Error> {
    if airflow_auth::simple::enabled() {
        return Ok(Some(user_id.to_string()));
    }
    let Ok(id) = user_id.parse::<i32>() else {
        return Ok(None);
    };
    let row = sqlx::query("select first_name, last_name from ab_user where id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|row| {
        format!(
            "{} {}",
            row.get::<Option<String>, _>("first_name")
                .unwrap_or_default(),
            row.get::<Option<String>, _>("last_name")
                .unwrap_or_default()
        )
    }))
}

pub async fn create_run(
    pool: &PgPool,
    dag_id: &str,
    bytes: &[u8],
    triggered_by: TriggeredBy,
    kind: RunKind,
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let body = parse_trigger(bytes, kind)?;

    let row = sqlx::query(
        "select is_stale, has_import_errors, bundle_version from dag where dag_id = $1 and not is_stale limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .map_err(internal)?;
    let Some(dag_row) = row else {
        return Err(ApiError::NotFound(format!(
            "Dag with dag_id: '{dag_id}' not found"
        )));
    };
    if dag_row
        .get::<Option<bool>, _>("has_import_errors")
        .unwrap_or(false)
    {
        return Err(ApiError::BadRequest(format!(
            "Dag with dag_id: '{dag_id}' has import errors and cannot be triggered"
        )));
    }

    let latest = sqlx::query(
        r#"
        select v.id::text as id, v.bundle_version, s.data as data
        from dag_version v
        left join serialized_dag s on s.dag_version_id = v.id
        where v.dag_id = $1
        order by v.version_number desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .map_err(internal)?;
    let Some(latest) = latest else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
    let mut dag_version_id: String = latest.get("id");
    let mut data: Value = latest.try_get("data").unwrap_or(Value::Null);
    let mut serialized = data.get("dag").cloned().unwrap_or(Value::Null);

    if let Some(version) = &body.bundle_version {
        let disabled = serialized
            .get("disable_bundle_versioning")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if disabled {
            return Err(ApiError::BadRequest(format!(
                "DAG with dag_id: '{dag_id}' does not support bundle versioning"
            )));
        }
        let pinned = sqlx::query(
            r#"
            select v.id::text as id, s.data as data
            from dag_version v
            left join serialized_dag s on s.dag_version_id = v.id
            where v.dag_id = $1 and v.bundle_version = $2
            order by v.version_number desc
            limit 1
            "#,
        )
        .bind(dag_id)
        .bind(version)
        .fetch_optional(pool)
        .await
        .map_err(internal)?;
        let Some(pinned) = pinned else {
            return Err(ApiError::NotFound(format!(
                "DAG with dag_id: '{dag_id}' does not have a version for bundle_version '{version}'"
            )));
        };
        dag_version_id = pinned.get("id");
        data = pinned.try_get("data").unwrap_or(Value::Null);
        serialized = data.get("dag").cloned().unwrap_or(Value::Null);
    }

    if let Some(allowed) = serialized.get("allowed_run_types") {
        let allowed_kind = allowed
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item.as_str() == Some(kind.value())));
        if !allowed.is_null() && !allowed_kind {
            return Err(ApiError::BadRequest(format!(
                "Dag with dag_id: '{dag_id}' does not allow {} runs",
                kind.label()
            )));
        }
    }

    if body.partition_key.is_some()
        && !serialized
            .get("timetable_partitioned")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    {
        return Err(ApiError::BadRequest(format!(
            "Dag '{dag_id}' is not a partitioned Dag and does not accept a partition_key."
        )));
    }

    let run_after = body.run_after.unwrap_or_else(Utc::now);
    let run_id = match body.dag_run_id.as_deref() {
        Some(id) if !id.is_empty() => {
            validate_run_id(id).map_err(ApiError::BadRequest)?;
            id.to_string()
        }
        _ => format!("{}__{}", kind.value(), python_isoformat(run_after)),
    };

    // `validate_context` (`datamodels/dag_run.py:268-289`): the interval comes from the timetable
    // when the user supplies a logical date, and stays null otherwise.
    let (interval_start, interval_end) = match (body.data_interval_start, body.data_interval_end) {
        (Some(start), Some(end)) => (Some(start), Some(end)),
        _ => match body.logical_date {
            Some(logical_date) => {
                let (start, end) = airflow_timetable::from_serialized(&serialized["timetable"])
                    .map(|timetable| timetable.infer_manual_data_interval(logical_date))
                    .unwrap_or((logical_date, logical_date));
                (Some(start), Some(end))
            }
            None => (None, None),
        },
    };

    // A new run traces as a fresh root W3C carrier.
    let trace_id = uuid::Uuid::new_v4().simple().to_string();
    let span_id = &uuid::Uuid::new_v4().simple().to_string()[..16];
    let carrier = json!({ "traceparent": format!("00-{trace_id}-{span_id}-01") });

    let triggering_user_name = match user_id {
        Some(user) => display_name(pool, user).await.map_err(internal)?,
        None => None,
    };

    let mut tx = pool.begin().await.map_err(internal)?;
    let run_pk: i32 = sqlx::query_scalar(
        r#"
        insert into dag_run (
            dag_id, queued_at, logical_date, state, run_id, run_type, triggered_by,
            triggering_user_name, conf, data_interval_start, data_interval_end, run_after,
            created_at, updated_at, clear_number, bundle_version, context_carrier,
            created_dag_version_id, partition_key, log_template_id
        ) values (
            $1, now(), $2, 'queued', $3, $14, $4, $5, $6, $7, $8, $9, now(), now(), 0,
            $10, $11, $12::uuid, $13, (select coalesce(max(id), 0) from log_template)
        )
        returning id
        "#,
    )
    .bind(dag_id)
    .bind(body.logical_date)
    .bind(&run_id)
    .bind(triggered_by.stored())
    .bind(triggering_user_name)
    .bind(body.conf.clone())
    .bind(interval_start)
    .bind(interval_end)
    .bind(run_after)
    .bind(if body.bundle_version.is_some() {
        body.bundle_version.clone()
    } else {
        dag_row.get::<Option<String>, _>("bundle_version")
    })
    // The column's SQLAlchemy type stores the serialized dict envelope, not the bare carrier.
    .bind(json!({ "__var": carrier, "__type": "dict" }))
    .bind(&dag_version_id)
    .bind(&body.partition_key)
    .bind(kind.value())
    .fetch_one(&mut *tx)
    .await
    .map_err(|err| unique_violation(&err).unwrap_or_else(|| internal(err)))?;

    if body.drain_dag {
        sqlx::query("update dag set is_paused = false, is_draining = true where dag_id = $1")
            .bind(dag_id)
            .execute(&mut *tx)
            .await
            .map_err(internal)?;
    }

    if let Some(note) = body.note.filter(|note| !note.is_empty()) {
        sqlx::query(
            r#"
            insert into dag_run_note (dag_run_id, user_id, content, created_at, updated_at)
            values ($1, $2, $3, now(), now())
            "#,
        )
        .bind(run_pk)
        .bind(user_id)
        .bind(note)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    }

    create_task_instances(
        &mut tx,
        dag_id,
        &run_id,
        &dag_version_id,
        &data,
        body.logical_date,
        &carrier,
    )
    .await
    .map_err(|err| match err {
        CreateTaskInstancesError::Database(err) => internal(err),
        CreateTaskInstancesError::ExecutorConfig(err) => ApiError::NotPorted(err.to_string()),
    })?;
    crate::deadlines::create_for_run(&mut tx, dag_id, run_pk, &dag_version_id)
        .await
        .map_err(internal)?;
    tx.commit().await.map_err(internal)?;

    // Answer from the row the API would read back: same field derivation as the GET.
    let run = crate::dag_runs::run(pool, dag_id, &run_id)
        .await
        .map_err(internal)?
        .ok_or_else(|| {
            ApiError::NotFound(format!("Dag Run id {run_id} not found in dag {dag_id}"))
        })?;
    Ok(run.to_json())
}

async fn pool() -> Result<&'static PgPool, ApiError> {
    airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))
}

/// `PATCH /api/v2/dags/{dag_id}` against the shared pool.
pub async fn patch_dag(
    dag_id: &str,
    bytes: &[u8],
    update_mask: Option<Vec<String>>,
) -> Result<String, ApiError> {
    patch(pool().await?, dag_id, bytes, update_mask).await
}

/// `POST /api/v2/dags/{dag_id}/dagRuns` against the shared pool.
pub async fn create_dag_run(
    dag_id: &str,
    bytes: &[u8],
    triggered_by: TriggeredBy,
    kind: RunKind,
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    create_run(pool().await?, dag_id, bytes, triggered_by, kind, user_id).await
}

/// Whether the trigger body asks to drain the Dag (the materialize route checks the PUT grant
/// before the run is created).
pub fn requests_drain(bytes: &[u8]) -> bool {
    parse_trigger(bytes, RunKind::AssetMaterialization).is_ok_and(|body| body.drain_dag)
}

/// The distinct Dags whose tasks declare the asset as an outlet (`TaskOutletAssetReference`).
pub async fn materializing_dags(asset_id: i32) -> Result<Vec<String>, ApiError> {
    let pool = pool().await?;
    sqlx::query_scalar(
        "select distinct dag_id from task_outlet_asset_reference \
         where asset_id = $1 order by dag_id limit 2",
    )
    .bind(asset_id)
    .fetch_all(pool)
    .await
    .map_err(internal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_ids_follow_the_two_patterns() {
        assert!(validate_run_id("manual__2026-01-01T00:00:00+00:00").is_ok());
        assert!(validate_run_id("api_probe_1").is_ok());
        assert_eq!(
            validate_run_id("scheduled__2026-05-01").unwrap_err(),
            "A manual DAG run cannot use ID 'scheduled__2026-05-01' since it is reserved for scheduled runs"
        );
        assert!(
            validate_run_id("a..b")
                .unwrap_err()
                .contains("path traversal")
        );
        assert!(
            validate_run_id("a b")
                .unwrap_err()
                .contains("does not match regex")
        );
    }

    #[test]
    fn generated_ids_use_python_isoformat() {
        use chrono::TimeZone;
        let datetime = Utc.with_ymd_and_hms(2026, 5, 1, 0, 0, 0).unwrap();
        assert_eq!(python_isoformat(datetime), "2026-05-01T00:00:00+00:00");
        let with_micros = datetime + chrono::Duration::microseconds(1500);
        assert_eq!(
            python_isoformat(with_micros),
            "2026-05-01T00:00:00.001500+00:00"
        );
    }

    #[test]
    fn downstream_weight_sums_relatives() {
        let a = json!({ "task_id": "a", "downstream_task_ids": ["b"] });
        let b = json!({ "task_id": "b", "downstream_task_ids": ["c"] });
        let c = json!({ "task_id": "c" });
        let tasks: HashMap<&str, &Value> = [("a", &a), ("b", &b), ("c", &c)].into_iter().collect();
        assert_eq!(priority_weight(&a, &tasks, "downstream"), 3);
        assert_eq!(priority_weight(&c, &tasks, "downstream"), 1);
        assert_eq!(priority_weight(&a, &tasks, "absolute"), 1);
        assert_eq!(priority_weight(&c, &tasks, "upstream"), 3);
    }

    #[test]
    fn patch_requires_exactly_one_state() {
        let error = parse_patch(br#"{}"#).and_then(|body| single_state(&body, json!({}), false));
        assert_eq!(error.expect_err("must fail").status(), 422);
        let body = parse_patch(br#"{"is_paused": true}"#).expect("valid body");
        assert_eq!(single_state(&body, json!({}), false).unwrap(), "paused");
    }
}

#[cfg(test)]
mod shape_tests {
    use super::*;

    #[test]
    fn enum_error_carries_expected() {
        let error = match parse_patch(br#"{"scheduling_state": "nope"}"#) {
            Ok(_) => panic!("must fail"),
            Err(error) => error,
        };
        let body = error.body();
        assert!(body.contains(r#""ctx":{"expected":"#), "{body}");
    }
}
