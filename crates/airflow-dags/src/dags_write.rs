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
use crate::task_settings::{DagTasks, TaskInstanceSettings};
use crate::timetable_child::manual_interval;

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
pub fn priority_weight(task: &Value, tasks: &HashMap<&str, &Value>, rule: &str) -> i64 {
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
    /// `task_instance_mutation_hook` raised, timed out or changed something unstorable.
    Hook(String),
}

impl std::fmt::Display for CreateTaskInstancesError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "{error}"),
            Self::ExecutorConfig(error) => write!(formatter, "{error}"),
            Self::Hook(message) => write!(formatter, "{message}"),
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

/// `TI.insert_mapping` (`taskinstance.py:1354-1409`) into `task_instance`, plus
/// `DagRun.verify_integrity` (`models/dagrun.py:2044-2112`): a mapped task gets its
/// `dynamic_region` row and either a placeholder (`region_index` -1) or its literal slots, and a
/// zero-length literal root task is skipped at once. `data` is the full `serialized_dag.data`
/// root (`dag` and `client_defaults`). Also used by the scheduler when it creates a run or adds a
/// task to one, and by backfills and operator-triggered runs.
pub async fn create_task_instances(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    dag_version_id: &str,
    data: &Value,
    logical_date: Option<DateTime<Utc>>,
    carrier: &Value,
) -> Result<(), CreateTaskInstancesError> {
    create_task_instances_for(
        tx,
        dag_id,
        run_id,
        dag_version_id,
        data,
        logical_date,
        carrier,
        None,
    )
    .await
}

/// The creation half of `DagRun.verify_integrity` (`models/dagrun.py:2077-2091`): only the tasks
/// of `data` that have no instance in the run yet (`task_filter`). `existing_task_ids` is the set
/// the caller already read, so no second query is spent.
#[allow(clippy::too_many_arguments)]
pub async fn create_missing_task_instances(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    dag_version_id: &str,
    data: &Value,
    logical_date: Option<DateTime<Utc>>,
    carrier: &Value,
    existing_task_ids: &HashSet<String>,
) -> Result<(), CreateTaskInstancesError> {
    create_task_instances_for(
        tx,
        dag_id,
        run_id,
        dag_version_id,
        data,
        logical_date,
        carrier,
        Some(existing_task_ids),
    )
    .await
}

/// The one creation engine: a run's first instances (`skip` None) or the missing ones of an
/// existing run (`skip` Some).
#[allow(clippy::too_many_arguments)]
async fn create_task_instances_for(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    dag_version_id: &str,
    data: &Value,
    logical_date: Option<DateTime<Utc>>,
    carrier: &Value,
    skip: Option<&HashSet<String>>,
) -> Result<(), CreateTaskInstancesError> {
    // The inner Dag object is not enough: a caller passing it would create a run with no rows.
    if data.get("dag").is_none() {
        return Err(CreateTaskInstancesError::Database(sqlx::Error::Protocol(
            "serialized Dag data has no 'dag' object".to_string(),
        )));
    }
    let tasks = DagTasks::from_data(data);
    if tasks.tasks().is_empty() {
        return Ok(());
    }
    let unixname = std::env::var("USER").unwrap_or_else(|_| "airflow".to_string());

    // `verify_integrity` reconciles a legacy expansion before creating the missing rows.
    if tasks.has_dynamic_nodes() {
        crate::clear_api::reconcile_legacy_expansions(tx, dag_id, run_id, Some(dag_version_id))
            .await?;
    }

    // `_check_for_removed_or_restored_tasks` + `task_filter`: the tasks this run creates.
    let mut selected = Vec::new();
    for (task_id, _task) in tasks.tasks() {
        if skip.is_some_and(|skip| skip.contains(task_id)) {
            continue;
        }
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
        selected.push((
            task_id.as_str(),
            settings?,
            tasks.literal_expansion_count(task_id),
        ));
    }

    // `_create_tasks` (`dagrun.py:2484-2520`): one region per task that expands. A task inside
    // a loop keeps today's sentinel placeholder; loop regions are SC5.
    let expanding: Vec<&str> = selected
        .iter()
        .filter(|(task_id, _, _)| {
            tasks.needs_expansion(task_id) && !tasks.mapped_context(task_id).in_loop
        })
        .map(|(task_id, _, _)| *task_id)
        .collect();
    let regions = ensure_original_regions(tx, dag_id, run_id, &expanding).await?;

    // Ids are drawn before the hook: the child must see the same row ids the insert writes.
    struct Planned<'a> {
        task_id: &'a str,
        settings: &'a TaskInstanceSettings,
        region_id: String,
        indexes: Vec<i32>,
        ids: Vec<String>,
    }
    let mut clock = UuidClock::default();
    let mut planned = Vec::with_capacity(selected.len());
    for (task_id, settings, count) in &selected {
        // `expand_literals=True`: a fully literal expansion is created whole; a zero-length or
        // run-time one keeps its placeholder and is decided by the scheduling pass.
        let (region_id, indexes) = match regions.get(*task_id) {
            Some(region_id) => match count {
                Some(count) if *count > 0 => (
                    region_id.clone(),
                    (0..*count).map(|index| index as i32).collect(),
                ),
                _ => (region_id.clone(), vec![-1]),
            },
            None => (crate::task_scope::SENTINEL.to_string(), vec![-1]),
        };
        let ids = indexes.iter().map(|_| clock.next().to_string()).collect();
        planned.push(Planned {
            task_id,
            settings,
            region_id,
            indexes,
            ids,
        });
    }

    // `task_instance_mutation_hook` runs inside this transaction, after the run row is written,
    // as in 3.4.1 (`_get_task_creator.create_ti`). Its changed columns are written back after the
    // insert; with no hook registered nothing here runs.
    let mut hook_rows: HashMap<String, Value> = HashMap::new();
    let mut hook_results = Vec::new();
    if crate::ti_mutation::enabled() {
        let mut payloads = Vec::new();
        for item in &planned {
            for (index, id) in item.indexes.iter().zip(&item.ids) {
                let row = crate::ti_mutation::new_row(
                    id,
                    dag_id,
                    run_id,
                    item.task_id,
                    &item.region_id,
                    *index,
                    dag_version_id,
                    &unixname,
                    item.settings,
                    carrier,
                );
                payloads.push(crate::ti_mutation::TiPayload {
                    id: id.clone(),
                    task_id: item.task_id.to_string(),
                    run_id: run_id.to_string(),
                    region_id: item.region_id.clone(),
                    region_index: *index,
                    dag_version_id: Some(dag_version_id.to_string()),
                    row: row.clone(),
                });
                hook_rows.insert(id.clone(), row);
            }
        }
        if !payloads.is_empty() {
            let document = crate::ti_mutation::DagDocument {
                version_id: dag_version_id,
                data,
            };
            let run = crate::ti_mutation::run_payload(tx, dag_id, run_id).await?;
            hook_results = crate::ti_mutation::mutate(
                crate::ti_mutation::Mode::Create,
                &document,
                &run,
                &payloads,
            )
            .await
            .map_err(|error| CreateTaskInstancesError::Hook(error.to_string()))?;
        }
    }

    for item in &planned {
        insert_task_instances(
            tx,
            dag_id,
            run_id,
            dag_version_id,
            item.settings,
            &item.region_id,
            &item.ids,
            &item.indexes,
            carrier,
            &unixname,
        )
        .await?;
    }
    if !hook_results.is_empty() {
        crate::ti_mutation::apply_changes(tx, &hook_rows, &hook_results).await?;
    }

    // The empty literal expansions `verify_integrity` skips right away: a root task with no
    // past dependency has nothing to wait for, so its placeholder is skipped instead of
    // waiting for an expansion that can never produce an instance.
    let empty: Vec<String> = selected
        .iter()
        .filter(|(_, _, count)| *count == Some(0))
        .filter(|(task_id, _, _)| {
            tasks.effective(task_id).is_some_and(|task| {
                task.get("upstream_task_ids")
                    .and_then(Value::as_array)
                    .is_none_or(Vec::is_empty)
                    && task.get("depends_on_past").and_then(Value::as_bool) != Some(true)
                    && task.get("wait_for_downstream").and_then(Value::as_bool) != Some(true)
            })
        })
        .map(|(task_id, _, _)| task_id.to_string())
        .collect();
    if !empty.is_empty() {
        sqlx::query(
            r#"
            update task_instance set state = 'skipped', updated_at = now()
             where dag_id = $1 and run_id = $2 and task_id = any($3)
               and region_index = -1 and working_set
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(&empty)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// `DynamicRegion.slot_key` (`models/dynamic_region.py:92-108`) of a top-level slot.
fn slot_key(dag_id: &str, run_id: &str, node_id: &str) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for part in [dag_id, run_id, node_id] {
        let bytes = part.as_bytes();
        digest.update((bytes.len() as u32).to_be_bytes());
        digest.update(bytes);
    }
    digest.update([0_u8; 16]);
    digest.update((-1_i32).to_be_bytes());
    digest.finalize().to_vec()
}

/// `DynamicRegion.get_or_create_many` (`models/dynamic_region.py:317-363`): the original region
/// of each task's top-level slot, created in one statement when missing. The `slot_key` unique
/// constraint makes two writers of one slot converge on the first region.
pub(crate) async fn ensure_original_regions(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    node_ids: &[&str],
) -> Result<HashMap<String, String>, sqlx::Error> {
    if node_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut found = load_original_regions(tx, dag_id, run_id, node_ids).await?;
    let missing: Vec<&str> = node_ids
        .iter()
        .copied()
        .filter(|node| !found.contains_key(*node))
        .collect();
    if missing.is_empty() {
        return Ok(found);
    }
    let ids: Vec<String> = missing
        .iter()
        .map(|_| uuid::Uuid::now_v7().to_string())
        .collect();
    let nodes: Vec<String> = missing.iter().map(|node| node.to_string()).collect();
    let keys: Vec<Vec<u8>> = missing
        .iter()
        .map(|node| slot_key(dag_id, run_id, node))
        .collect();
    sqlx::query(
        r#"
        insert into dynamic_region (
            id, dag_id, run_id, node_id, parent_region_id, parent_region_index,
            forked_from_region_id, family_root_id, path, resumes_from_index, slot_key, created_at
        )
        select slot.id::uuid, $1, $2, slot.node_id, null, null, null, slot.id::uuid,
               ''::bytea, 0, slot.slot_key, $3
          from unnest($4::text[], $5::text[], $6::bytea[]) as slot(id, node_id, slot_key)
        on conflict (slot_key) do nothing
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(Utc::now())
    .bind(&ids)
    .bind(&nodes)
    .bind(&keys)
    .execute(&mut **tx)
    .await?;
    // A conflicting insert kept the winner's row; read the final ids back.
    found = load_original_regions(tx, dag_id, run_id, node_ids).await?;
    Ok(found)
}

async fn load_original_regions(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    node_ids: &[&str],
) -> Result<HashMap<String, String>, sqlx::Error> {
    let wanted: Vec<String> = node_ids.iter().map(|node| node.to_string()).collect();
    let rows: Vec<(String, String)> = sqlx::query_as(
        r#"
        select id::text as id, node_id from dynamic_region
         where dag_id = $1 and run_id = $2
           and parent_region_id is null and forked_from_region_id is null
           and node_id = any($3)
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(&wanted)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows.into_iter().map(|(id, node)| (node, id)).collect())
}

/// Single-slot form of [`ensure_original_regions`], for a caller that already holds the run row
/// lock (clear, or a run being created).
pub async fn ensure_original_region(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    node_id: &str,
) -> Result<String, sqlx::Error> {
    ensure_original_regions(tx, dag_id, run_id, &[node_id])
        .await?
        .remove(node_id)
        .ok_or(sqlx::Error::RowNotFound)
}

/// One `task_instance` row per index, in one statement: a placeholder passes `&[-1]`, a literal
/// expansion passes `0..count` (5000 indexes stay one insert).
#[allow(clippy::too_many_arguments)]
async fn insert_task_instances(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    dag_version_id: &str,
    settings: &crate::task_settings::TaskInstanceSettings,
    region_id: &str,
    ids: &[String],
    indexes: &[i32],
    carrier: &Value,
    unixname: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        insert into task_instance (
            id, task_id, dag_id, run_id, try_number, hostname, unixname, queue, pool,
            pool_slots, priority_weight, max_tries, executor, executor_config, operator,
            custom_operator_name, is_stub, region_index, region_id, task_display_name,
            dag_version_id, context_carrier, updated_at
        )
        select slot.id::uuid, $3, $4, $5, 0, '', $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
               $16, slot.region_index, $17::uuid, $18, $19::uuid, $20, now()
          from unnest($1::text[], $2::int[]) as slot(id, region_index)
        "#,
    )
    .bind(ids)
    .bind(indexes)
    .bind(&settings.task_id)
    .bind(dag_id)
    .bind(run_id)
    .bind(unixname)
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
    .bind(region_id)
    .bind(&settings.task_display_name)
    .bind(dag_version_id)
    .bind(json!({ "__var": carrier, "__type": "dict" }))
    .execute(&mut **tx)
    .await?;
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
    /// `airflow dags trigger`; the user id passed along is the OS user name itself.
    Cli,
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
            TriggeredBy::Cli => "CLI",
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
    let (run_id, committed) = insert_run(pool, dag_id, bytes, triggered_by, kind, user_id).await?;
    committed.map_err(internal)?;

    // Answer from the row the API would read back: same field derivation as the GET.
    let run = crate::dag_runs::run(pool, dag_id, &run_id)
        .await
        .map_err(internal)?
        .ok_or_else(|| {
            ApiError::NotFound(format!("Dag Run id {run_id} not found in dag {dag_id}"))
        })?;
    Ok(run.to_json())
}

/// `create_run` without reading the run back: its id and the result of the commit. An `Err` means
/// nothing was written; a failed commit may still have reached the database.
pub async fn insert_run(
    pool: &PgPool,
    dag_id: &str,
    bytes: &[u8],
    triggered_by: TriggeredBy,
    kind: RunKind,
    user_id: Option<&str>,
) -> Result<(String, Result<(), sqlx::Error>), ApiError> {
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
                let (start, end) = manual_interval(&serialized["timetable"], logical_date)
                    .await
                    .map_err(ApiError::Internal)?
                    .ok_or_else(|| {
                        ApiError::NotPorted(format!(
                            "Dag '{dag_id}' uses a timetable this server does not implement; \
                             its data interval cannot be inferred"
                        ))
                    })?;
                (Some(start), Some(end))
            }
            None => (None, None),
        },
    };

    crate::params::validate_conf(&serialized["params"], body.conf.as_ref())
        .map_err(ApiError::BadRequest)?;

    // A new run traces as a fresh root W3C carrier.
    let trace_id = uuid::Uuid::new_v4().simple().to_string();
    let span_id = &uuid::Uuid::new_v4().simple().to_string()[..16];
    let carrier = json!({ "traceparent": format!("00-{trace_id}-{span_id}-01") });

    let triggering_user_name = match user_id {
        Some(user) if matches!(triggered_by, TriggeredBy::Cli) => Some(user.to_string()),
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
        // 3.4.1 lets the hook exception become a 500 and rolls the run back.
        CreateTaskInstancesError::Hook(message) => ApiError::Internal(message),
    })?;
    crate::deadlines::create_for_run(&mut tx, dag_id, run_pk, &dag_version_id)
        .await
        .map_err(internal)?;
    let committed = tx.commit().await;
    Ok((run_id, committed))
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
