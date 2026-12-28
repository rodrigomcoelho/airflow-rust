//! Column projection for the `dag` row.
//!
//! `project` is total over the serialized document: a missing or mistyped field is an
//! [`ProjectError`], never a panic. Nullable columns stay `Option`, and every value that cannot be
//! rebuilt from `data` alone is `None` plus a flag in [`Gaps`].

use std::collections::HashMap;
use std::fmt;

use serde::Serialize;
use serde_json::{Map, Value, json};

/// `[core] max_active_tasks_per_dag` (`config_templates/config.yml`).
const DEFAULT_MAX_ACTIVE_TASKS_PER_DAG: i64 = 16;
/// `[core] max_active_runs_per_dag` (`config_templates/config.yml`).
const DEFAULT_MAX_ACTIVE_RUNS_PER_DAG: i64 = 16;
/// `[core] max_consecutive_failed_dag_runs_per_dag` (`config_templates/config.yml`).
const DEFAULT_MAX_CONSECUTIVE_FAILED_DAG_RUNS: i64 = 0;
/// `[operators] default_owner` (`config_templates/config.yml`).
const DEFAULT_OWNER: &str = "airflow";

/// A `[core]`/`[operators]` integer default, read at projection time so airflow.cfg applies.
/// A value that is not an integer is an error naming the option: 3.4.1 raises
/// `AirflowConfigException` from `conf.getint` instead of falling back to the default.
fn configured_int(
    section: &'static str,
    key: &'static str,
    fallback: i64,
) -> Result<i64, ProjectError> {
    match airflow_config::get(section, key) {
        Some(value) => value
            .trim()
            .parse()
            .map_err(|_| ProjectError::InvalidConfig(section, key)),
        None => Ok(fallback),
    }
}

/// Reads the `[core]` integer defaults once at service start, so a wrong value fails the service
/// with its option name instead of being silently replaced by the built-in default.
pub fn validate_config() -> Result<(), ProjectError> {
    configured_int(
        "core",
        "max_active_tasks_per_dag",
        DEFAULT_MAX_ACTIVE_TASKS_PER_DAG,
    )?;
    configured_int(
        "core",
        "max_active_runs_per_dag",
        DEFAULT_MAX_ACTIVE_RUNS_PER_DAG,
    )?;
    configured_int(
        "core",
        "max_consecutive_failed_dag_runs_per_dag",
        DEFAULT_MAX_CONSECUTIVE_FAILED_DAG_RUNS,
    )?;
    Ok(())
}

/// Columns that are not a function of `serialized_dag.data`, or that need another table.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Gaps {
    /// `deadline` is a list of `deadline_alert` UUIDs; the definitions are not in the document.
    pub deadline_unresolved: bool,
    /// `asset_expression` omits the `asset.id` that `update_dag_asset_expression` injects.
    pub asset_expression_ids_missing: bool,
    /// Custom timetable: properties are the base protocol defaults, not the overrides.
    pub timetable_assumed: bool,
    /// A tie-break in the timetable (unsupported cron shape, `relativedelta` delta) is missing.
    pub timetable_unresolved: bool,
    /// More than one task owner: Python joins a `set`, whose order is not reproducible.
    pub owners_order_undefined: bool,
    /// Custom partition mapper: `is_rollup` is a class attribute, assumed `false`.
    pub partition_mapper_rollup_assumed: bool,
}

/// One `PartitionMapperInfo` entry (`timetables/base.py:45-56`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PartitionMapperInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    pub is_rollup: bool,
}

/// The static `dag` columns derived from `serialized_dag.data`, in table order.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DagRow {
    pub description: Option<String>,
    pub owners: String,
    pub dag_display_name: Option<String>,
    pub timetable_type: String,
    pub timetable_summary: Option<String>,
    pub timetable_description: Option<String>,
    pub timetable_partitioned: bool,
    pub timetable_periodic: bool,
    pub timetable_asset_gated: bool,
    /// Not a `dag` column; the 3.4.1 gate for active-run counting (`_RunInfo.calculate`).
    #[serde(skip)]
    pub timetable_can_be_scheduled: bool,
    pub partition_mapper_info: Vec<PartitionMapperInfo>,
    pub asset_expression: Option<Value>,
    pub deadline: Option<Value>,
    pub max_active_tasks: i64,
    pub max_active_runs: i64,
    pub max_consecutive_failed_dag_runs: i64,
    pub has_task_concurrency_limits: bool,
    pub fail_fast: bool,
    pub allowed_run_types: Option<Vec<String>>,
    /// Not a column; documents what the projection could not see. Skipped by `serialize`.
    #[serde(skip)]
    pub gaps: Gaps,
}

/// A structural problem in the serialized document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectError {
    /// `data` has no `dag` object.
    MissingDag,
    /// A field is absent or has the wrong JSON type.
    InvalidField(&'static str),
    /// The timetable object has no `__type`/required member.
    InvalidTimetable,
    /// An asset condition has an unknown `__type` or misses `name`/`uri`.
    InvalidAsset,
    /// A `[core]` option is not an integer (`conf.getint` raises in 3.4.1).
    InvalidConfig(&'static str, &'static str),
    /// Serialization of an already-built [`DagRow`] failed.
    Serialize,
}

impl fmt::Display for ProjectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingDag => f.write_str("data has no `dag` object"),
            Self::InvalidField(field) => write!(f, "invalid or missing `{field}`"),
            Self::InvalidTimetable => f.write_str("invalid timetable document"),
            Self::InvalidAsset => f.write_str("invalid asset condition"),
            Self::InvalidConfig(section, key) => {
                write!(f, "[{section}] {key} is not an integer")
            }
            Self::Serialize => f.write_str("could not serialize the dag row"),
        }
    }
}

impl std::error::Error for ProjectError {}

/// Projects the inner `serialized_dag.data` object (`{"__version__": 3, "dag": {...}}`).
pub fn project(data: &Value) -> Result<DagRow, ProjectError> {
    let dag = match data.get("dag") {
        Some(dag @ Value::Object(_)) => dag,
        _ => return Err(ProjectError::MissingDag),
    };

    let mut gaps = Gaps::default();

    let dag_id = required_string(dag, "dag_id")?;
    let description = optional_string(dag, "description")?;

    let display_name = optional_string(dag, "dag_display_name")?;
    let dag_display_name = display_name.filter(|name| name != &dag_id);

    let tasks: &[Value] = match dag.get("tasks") {
        None | Some(Value::Null) => &[],
        Some(Value::Array(tasks)) => tasks.as_slice(),
        _ => return Err(ProjectError::InvalidField("tasks")),
    };

    let owners = owners(tasks, &mut gaps);
    let has_task_concurrency_limits = tasks.iter().any(task_has_concurrency_limits);
    let fail_fast = bool_or(dag, "fail_fast", false)?;

    let max_active_tasks = int_or(
        dag,
        "max_active_tasks",
        configured_int(
            "core",
            "max_active_tasks_per_dag",
            DEFAULT_MAX_ACTIVE_TASKS_PER_DAG,
        )?,
    )?;
    let max_active_runs = int_or(
        dag,
        "max_active_runs",
        configured_int(
            "core",
            "max_active_runs_per_dag",
            DEFAULT_MAX_ACTIVE_RUNS_PER_DAG,
        )?,
    )?;
    let max_consecutive_failed_dag_runs = int_or(
        dag,
        "max_consecutive_failed_dag_runs",
        configured_int(
            "core",
            "max_consecutive_failed_dag_runs_per_dag",
            DEFAULT_MAX_CONSECUTIVE_FAILED_DAG_RUNS,
        )?,
    )?;

    let allowed_run_types = allowed_run_types(dag)?;
    let deadline = deadline(dag, &mut gaps)?;

    let timetable = dag.get("timetable").ok_or(ProjectError::InvalidTimetable)?;
    let facts = timetable_facts(timetable, &mut gaps)?;

    let asset_expression = match &facts.asset_condition {
        Some(condition) => {
            let expression = asset_expression(condition)?;
            if contains_asset_object(&expression) {
                gaps.asset_expression_ids_missing = true;
            }
            Some(expression)
        }
        None => None,
    };

    Ok(DagRow {
        description,
        owners,
        dag_display_name,
        timetable_type: facts.type_name,
        timetable_summary: facts.summary,
        timetable_description: facts.description,
        timetable_partitioned: facts.partitioned,
        timetable_periodic: facts.periodic,
        timetable_asset_gated: facts.asset_gated,
        timetable_can_be_scheduled: facts.can_be_scheduled,
        partition_mapper_info: facts.mapper_info,
        asset_expression,
        deadline,
        max_active_tasks,
        max_active_runs,
        max_consecutive_failed_dag_runs,
        has_task_concurrency_limits,
        fail_fast,
        allowed_run_types,
        gaps,
    })
}

/// Serializes a [`DagRow`] with the DB column names; `gaps` is not emitted.
pub fn to_json(row: &DagRow) -> Result<String, ProjectError> {
    serde_json::to_string(row).map_err(|_| ProjectError::Serialize)
}

fn required_string(object: &Value, key: &'static str) -> Result<String, ProjectError> {
    object
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(ProjectError::InvalidField(key))
}

fn optional_string(object: &Value, key: &'static str) -> Result<Option<String>, ProjectError> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        _ => Err(ProjectError::InvalidField(key)),
    }
}

fn int_or(object: &Value, key: &'static str, default: i64) -> Result<i64, ProjectError> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(value) => value.as_i64().ok_or(ProjectError::InvalidField(key)),
    }
}

fn bool_or(object: &Value, key: &'static str, default: bool) -> Result<bool, ProjectError> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(value)) => Ok(*value),
        _ => Err(ProjectError::InvalidField(key)),
    }
}

/// `LazyDeserializedDAG.owner` (`serialized_objects.py:2438-2442`) plus the config fallback.
fn owners(tasks: &[Value], gaps: &mut Gaps) -> String {
    let mut owners: Vec<String> = Vec::new();
    for task in tasks {
        let owner = task
            .get("__var")
            .and_then(|var| var.get("owner"))
            .and_then(Value::as_str);
        if let Some(owner) = owner.filter(|owner| !owner.is_empty())
            && !owners.iter().any(|known| known == owner)
        {
            owners.push(owner.to_owned());
        }
    }
    if owners.len() > 1 {
        gaps.owners_order_undefined = true;
    }
    if owners.is_empty() {
        // `[operators] default_owner`, falling back to the reference default.
        airflow_config::get("operators", "default_owner")
            .map(|owner| owner.trim().to_string())
            .filter(|owner| !owner.is_empty())
            .unwrap_or_else(|| DEFAULT_OWNER.to_owned())
    } else {
        owners.join(", ")
    }
}

/// `LazyDeserializedDAG.has_task_concurrency_limits` (`serialized_objects.py:2429-2436`).
fn task_has_concurrency_limits(task: &Value) -> bool {
    let Some(var) = task.get("__var") else {
        return false;
    };
    let limited = |object: &Value| {
        object
            .get("max_active_tis_per_dag")
            .is_some_and(|value| !value.is_null())
            || object
                .get("max_active_tis_per_dagrun")
                .is_some_and(|value| !value.is_null())
    };
    limited(var) || var.get("partial_kwargs").is_some_and(limited)
}

fn allowed_run_types(dag: &Value) -> Result<Option<Vec<String>>, ProjectError> {
    match dag.get("allowed_run_types") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(types)) => {
            let mut types = types
                .iter()
                .map(|value| {
                    value
                        .as_str()
                        .map(str::to_owned)
                        .ok_or(ProjectError::InvalidField("allowed_run_types"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            if types.is_empty() {
                return Ok(None);
            }
            types.sort();
            Ok(Some(types))
        }
        _ => Err(ProjectError::InvalidField("allowed_run_types")),
    }
}

/// `DagModel.deadline` keeps inline definitions, but `serialized_dag` stores UUID references
/// (`models/serialized_dag.py:413-436`). Only the inline shape can be rebuilt.
fn deadline(dag: &Value, gaps: &mut Gaps) -> Result<Option<Value>, ProjectError> {
    match dag.get("deadline") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(items)) if items.iter().all(Value::is_object) => {
            Ok(Some(Value::Array(items.clone())))
        }
        Some(Value::Object(_)) => Ok(dag.get("deadline").cloned()),
        _ => {
            gaps.deadline_unresolved = true;
            Ok(None)
        }
    }
}

struct TimetableFacts {
    type_name: String,
    summary: Option<String>,
    description: Option<String>,
    partitioned: bool,
    periodic: bool,
    asset_gated: bool,
    can_be_scheduled: bool,
    asset_condition: Option<Value>,
    mapper_info: Vec<PartitionMapperInfo>,
}

/// Decodes the timetable properties that `update_dags` copies (`collection.py:813-824`).
///
/// The type entry is `{"__type": <import path>, "__var": <Timetable.serialize() output>}`
/// (`serialization/encoders.py:377-386`). Core and SDK classes report their bare class name;
/// plugins report the full path (`timetables/base.py:429-450`).
fn timetable_facts(encoded: &Value, gaps: &mut Gaps) -> Result<TimetableFacts, ProjectError> {
    let type_name = required_string(encoded, "__type")?;
    let class = type_name.rsplit('.').next().unwrap_or_default().to_owned();
    let empty = Map::new();
    let var = encoded
        .get("__var")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let builtin = type_name.starts_with("airflow.timetables.")
        || type_name.starts_with("airflow.sdk.definitions.timetables.");

    let mut facts = TimetableFacts {
        type_name: if builtin { class.clone() } else { type_name },
        summary: None,
        description: None,
        partitioned: false,
        periodic: true,
        asset_gated: false,
        can_be_scheduled: true,
        asset_condition: None,
        mapper_info: Vec::new(),
    };

    if !builtin {
        facts.summary = Some(class);
        facts.description = Some(String::new());
        gaps.timetable_assumed = true;
        return Ok(facts);
    }

    match class.as_str() {
        "NullTimetable" => {
            facts.summary = Some("None".to_owned());
            facts.description = Some("Never, external triggers only".to_owned());
            facts.periodic = false;
            facts.can_be_scheduled = false;
        }
        "OnceTimetable" => {
            facts.summary = Some("@once".to_owned());
            facts.description = Some("Once, as soon as possible".to_owned());
            facts.periodic = false;
        }
        "ContinuousTimetable" => {
            facts.summary = Some("@continuous".to_owned());
            facts.description =
                Some("As frequently as possible, but only one run at a time.".to_owned());
            facts.periodic = false;
        }
        "PartitionedAtRuntime" => {
            facts.summary = Some("PartitionedAtRuntime".to_owned());
            facts.description = Some("Never, partition key(s) set at runtime".to_owned());
            facts.periodic = false;
            facts.can_be_scheduled = false;
        }
        "AssetTriggeredTimetable" => {
            facts.summary = Some("Asset".to_owned());
            facts.description = Some("Triggered by assets".to_owned());
            facts.periodic = false;
            facts.asset_condition = Some(asset_condition(var)?);
        }
        "PartitionedAssetTimetable" => {
            facts.summary = Some("Partitioned Asset".to_owned());
            facts.description = Some("Triggered by assets".to_owned());
            facts.periodic = false;
            facts.partitioned = true;
            let condition = asset_condition(var)?;
            facts.mapper_info = partition_mapper_info(var, &condition, gaps)?;
            facts.asset_condition = Some(condition);
        }
        "AssetOrTimeSchedule" => {
            let inner = var
                .get("timetable")
                .ok_or(ProjectError::InvalidTimetable)
                .and_then(|inner| timetable_facts(inner, gaps))?;
            facts.summary = inner
                .summary
                .as_ref()
                .map(|summary| format!("Asset or {summary}"));
            facts.description = inner
                .description
                .as_ref()
                .map(|description| format!("Triggered by assets or {description}"));
            facts.periodic = inner.periodic;
            facts.can_be_scheduled = inner.can_be_scheduled;
            facts.asset_condition = Some(asset_condition(var)?);
        }
        "AssetAndTimeSchedule" => {
            let inner = var
                .get("timetable")
                .ok_or(ProjectError::InvalidTimetable)
                .and_then(|inner| timetable_facts(inner, gaps))?;
            facts.summary = inner
                .summary
                .as_ref()
                .map(|summary| format!("Asset and {summary}"));
            facts.description = inner
                .description
                .as_ref()
                .map(|description| format!("Triggered by assets and {description}"));
            facts.periodic = inner.periodic;
            facts.can_be_scheduled = inner.can_be_scheduled;
            facts.asset_gated = true;
            facts.asset_condition = Some(asset_condition(var)?);
        }
        "CronTriggerTimetable" | "CronPartitionTimetable" | "CronDataIntervalTimetable" => {
            let expression = expand_cron_preset(&var_string(var, "expression")?);
            facts.summary = Some(expression.clone());
            match cron_description(&expression) {
                Some(description) => facts.description = Some(description),
                None => gaps.timetable_unresolved = true,
            }
            facts.partitioned = class == "CronPartitionTimetable";
        }
        "DeltaTriggerTimetable" | "DeltaDataIntervalTimetable" => {
            facts.description = Some(String::new());
            match var.get("delta").and_then(Value::as_f64) {
                Some(seconds) => facts.summary = Some(timedelta_str(seconds)),
                None => gaps.timetable_unresolved = true,
            }
        }
        "MultipleCronTriggerTimetable" => {
            let expressions = var
                .get("expressions")
                .and_then(Value::as_array)
                .ok_or(ProjectError::InvalidTimetable)?;
            let mut summaries = Vec::with_capacity(expressions.len());
            let mut descriptions = Vec::with_capacity(expressions.len());
            let mut complete = true;
            for expression in expressions {
                let expression =
                    expand_cron_preset(expression.as_str().ok_or(ProjectError::InvalidTimetable)?);
                summaries.push(expression.clone());
                match cron_description(&expression) {
                    Some(description) => descriptions.push(description),
                    None => complete = false,
                }
            }
            facts.summary = Some(summaries.join(", "));
            if complete {
                facts.description = Some(descriptions.join(", "));
            } else {
                gaps.timetable_unresolved = true;
            }
        }
        "EventsTimetable" => {
            // Mirrors `airflow.timetables.events.EventsTimetable.deserialize`: the Task SDK
            // encoder omits `_summary`, so the decoder derives it from `description`/`event_dates`.
            let description = var_optional_string(var, "description")?;
            let dates = var.get("event_dates").and_then(Value::as_array);
            let event_count = dates.map_or(0, Vec::len);
            facts.description = Some(match description.clone() {
                Some(description) => description,
                None if event_count == 0 => "No events".to_owned(),
                None => {
                    let first = dates
                        .and_then(|dates| dates.first())
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let last = dates
                        .and_then(|dates| dates.last())
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    format!("{event_count} events between {first} and {last}")
                }
            });
            facts.summary = match var_optional_string(var, "_summary")? {
                Some(summary) => Some(summary),
                None => Some(description.unwrap_or_else(|| format!("{event_count} events"))),
            };
        }
        _ => {
            facts.summary = Some(class);
            facts.description = Some(String::new());
            gaps.timetable_assumed = true;
        }
    }

    Ok(facts)
}

fn asset_condition(var: &Map<String, Value>) -> Result<Value, ProjectError> {
    var.get("asset_condition")
        .cloned()
        .ok_or(ProjectError::InvalidTimetable)
}

/// `SerializedAssetBase.as_expression()` (`serialization/definitions/assets.py:129-322`), without
/// the ORM `id` that `update_dag_asset_expression` adds (`collection.py:850-907`).
pub(crate) fn asset_expression(condition: &Value) -> Result<Value, ProjectError> {
    let kind = condition
        .get("__type")
        .and_then(Value::as_str)
        .ok_or(ProjectError::InvalidAsset)?;
    match kind {
        "asset" => Ok(json!({
            "asset": {
                "uri": required_asset_string(condition, "uri")?,
                "name": required_asset_string(condition, "name")?,
                "group": required_asset_string(condition, "group")?,
            }
        })),
        "asset_alias" => Ok(json!({
            "alias": {
                "name": required_asset_string(condition, "name")?,
                "group": required_asset_string(condition, "group")?,
            }
        })),
        "asset_ref" => {
            let body = if let Some(name) = condition.get("name") {
                json!({ "name": name.as_str().ok_or(ProjectError::InvalidAsset)? })
            } else if let Some(uri) = condition.get("uri") {
                json!({ "uri": uri.as_str().ok_or(ProjectError::InvalidAsset)? })
            } else {
                return Err(ProjectError::InvalidAsset);
            };
            Ok(json!({ "asset_ref": body }))
        }
        "asset_all" | "asset_any" => {
            let key = if kind == "asset_all" { "all" } else { "any" };
            let objects = condition
                .get("objects")
                .and_then(Value::as_array)
                .ok_or(ProjectError::InvalidAsset)?;
            let expanded = objects
                .iter()
                .map(asset_expression)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(json!({ key: expanded }))
        }
        _ => Err(ProjectError::InvalidAsset),
    }
}

fn required_asset_string(object: &Value, key: &'static str) -> Result<String, ProjectError> {
    object
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(ProjectError::InvalidAsset)
}

fn contains_asset_object(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            map.get("asset").is_some_and(Value::is_object)
                || map.values().any(contains_asset_object)
        }
        Value::Array(items) => items.iter().any(contains_asset_object),
        _ => false,
    }
}

#[derive(Debug, Default)]
struct AssetKey {
    name: Option<String>,
    uri: Option<String>,
}

/// `SerializedAssetBase.iter_assets()`: assets of a boolean condition in document order; aliases
/// and references yield nothing.
fn collect_asset_keys(value: &Value, out: &mut Vec<AssetKey>) -> Result<(), ProjectError> {
    let kind = value
        .get("__type")
        .and_then(Value::as_str)
        .ok_or(ProjectError::InvalidAsset)?;
    match kind {
        "asset" => out.push(AssetKey {
            name: Some(required_asset_string(value, "name")?),
            uri: Some(required_asset_string(value, "uri")?),
        }),
        "asset_all" | "asset_any" => {
            let objects = value
                .get("objects")
                .and_then(Value::as_array)
                .ok_or(ProjectError::InvalidAsset)?;
            for object in objects {
                collect_asset_keys(object, out)?;
            }
        }
        "asset_alias" | "asset_ref" => {}
        _ => return Err(ProjectError::InvalidAsset),
    }
    Ok(())
}

/// `SerializedAssetBase.iter_asset_refs()`: name/URI references of a boolean condition in
/// document order.
fn collect_ref_keys(value: &Value, out: &mut Vec<AssetKey>) -> Result<(), ProjectError> {
    let kind = value
        .get("__type")
        .and_then(Value::as_str)
        .ok_or(ProjectError::InvalidAsset)?;
    match kind {
        "asset_ref" => {
            let name = value.get("name").and_then(Value::as_str).map(str::to_owned);
            let uri = value.get("uri").and_then(Value::as_str).map(str::to_owned);
            if name.is_none() && uri.is_none() {
                return Err(ProjectError::InvalidAsset);
            }
            out.push(AssetKey { name, uri });
        }
        "asset_all" | "asset_any" => {
            let objects = value
                .get("objects")
                .and_then(Value::as_array)
                .ok_or(ProjectError::InvalidAsset)?;
            for object in objects {
                collect_ref_keys(object, out)?;
            }
        }
        "asset" | "asset_alias" => {}
        _ => return Err(ProjectError::InvalidAsset),
    }
    Ok(())
}

/// `PartitionedAssetTimetable.partition_mapper_info` (`timetables/simple.py:369-402`), using
/// `get_partition_mapper` (`simple.py:347-356`): name first, then URI, then the default mapper.
fn partition_mapper_info(
    var: &Map<String, Value>,
    condition: &Value,
    gaps: &mut Gaps,
) -> Result<Vec<PartitionMapperInfo>, ProjectError> {
    let mut by_name: HashMap<String, &Value> = HashMap::new();
    let mut by_uri: HashMap<String, &Value> = HashMap::new();

    if let Some(configs) = var.get("partition_mapper_config").and_then(Value::as_array) {
        for config in configs {
            let pair = config.as_array().ok_or(ProjectError::InvalidTimetable)?;
            let [asset, mapper] = pair.as_slice() else {
                return Err(ProjectError::InvalidTimetable);
            };
            let mut keys = Vec::new();
            collect_asset_keys(asset, &mut keys)?;
            let mut refs = Vec::new();
            collect_ref_keys(asset, &mut refs)?;
            for key in keys.into_iter().chain(refs) {
                if let Some(name) = key.name {
                    by_name.insert(name, mapper);
                }
                if let Some(uri) = key.uri {
                    by_uri.insert(uri, mapper);
                }
            }
        }
    }

    let default_mapper = var.get("default_partition_mapper");
    let mut assets = Vec::new();
    collect_asset_keys(condition, &mut assets)?;
    let mut refs = Vec::new();
    collect_ref_keys(condition, &mut refs)?;

    let mut entries = Vec::with_capacity(assets.len() + refs.len());
    for key in assets.into_iter().chain(refs) {
        let mapper = key
            .name
            .as_ref()
            .filter(|name| !name.is_empty())
            .and_then(|name| by_name.get(name).copied())
            .or_else(|| {
                key.uri
                    .as_ref()
                    .filter(|uri| !uri.is_empty())
                    .and_then(|uri| by_uri.get(uri).copied())
            })
            .or(default_mapper);
        entries.push(PartitionMapperInfo {
            is_rollup: mapper.is_some_and(|mapper| mapper_is_rollup(mapper, gaps)),
            name: key.name,
            uri: key.uri,
        });
    }
    Ok(entries)
}

/// `PartitionMapper.is_rollup` is a class attribute (`partition_mappers/base.py:39,163`); only
/// `RollupMapper` sets it true and it is not serialized.
fn mapper_is_rollup(mapper: &Value, gaps: &mut Gaps) -> bool {
    let kind = mapper
        .get("__type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if kind.ends_with(".RollupMapper") {
        return true;
    }
    if !kind.starts_with("airflow.partition_mappers.")
        && !kind.starts_with("airflow.sdk.definitions.partition_mappers.")
    {
        gaps.partition_mapper_rollup_assumed = true;
    }
    false
}

/// `cron_presets` (`utils/dates.py:24-31`), applied by `CronMixin.__init__` (`_cron.py:88`).
fn expand_cron_preset(expression: &str) -> String {
    match expression {
        "@hourly" => "0 * * * *",
        "@daily" => "0 0 * * *",
        "@weekly" => "0 0 * * 0",
        "@monthly" => "0 0 1 * *",
        "@quarterly" => "0 0 1 */3 *",
        "@yearly" => "0 0 1 1 *",
        other => other,
    }
    .to_owned()
}

/// The `cron_descriptor` subset used by `CronMixin._describe_with_dom_dow_fix` (`_cron.py:105-146`).
///
/// Time: every minute, `*/n` minutes, a fixed minute every hour, or a fixed hour and minute. Day
/// of month, month and weekday: `*`, one value, an ascending range or a list; month also `*/n`.
/// Anything else (hour ranges or steps, `L`, `#`, names, six fields) returns `None` instead of an
/// approximation.
fn cron_description(expression: &str) -> Option<String> {
    let fields: Vec<&str> = expression.split_whitespace().collect();
    let [minute, hour, day_of_month, month, day_of_week] = fields.as_slice() else {
        return None;
    };
    let time = time_description(minute, hour)?;
    let month = match *month {
        "*" => String::new(),
        field => match field.strip_prefix("*/") {
            Some(step) => {
                let step = canonical(step, 2, 12)?;
                format!(", every {step} months")
            }
            None => match Field::parse(field, 1, 12)? {
                Field::One(one) => format!(", only in {}", month_name(one)),
                Field::Range(from, to) => {
                    format!(", {} through {}", month_name(from), month_name(to))
                }
                Field::List(items) => {
                    format!(", only in {}", join(items.into_iter().map(month_name)))
                }
            },
        },
    };
    let day = match *day_of_month {
        "*" => None,
        field => Some(match Field::parse(field, 1, 31)? {
            Field::One(one) => format!(", on day {one} of the month"),
            Field::Range(from, to) => format!(", between day {from} and {to} of the month"),
            Field::List(items) => format!(
                ", on day {} of the month",
                join(items.into_iter().map(|day| day.to_string()))
            ),
        }),
    };
    let weekday = match *day_of_week {
        "*" => None,
        field => Some(match Field::parse(field, 0, 7)? {
            Field::One(one) => format!(", only on {}", weekday_name(one)),
            // `0-7` names Sunday at both ends and the reference rewrites it.
            Field::Range(0, 7) => return None,
            Field::Range(from, to) => {
                format!(", {} through {}", weekday_name(from), weekday_name(to))
            }
            // `0` and `7` are both Sunday: the reference drops the repeat.
            Field::List(items) if items.contains(&0) && items.contains(&7) => return None,
            Field::List(items) => {
                format!(", only on {}", join(items.into_iter().map(weekday_name)))
            }
        }),
    };
    // Both restricted: cron runs on either, described as two sentences (`_cron.py:127-141`).
    Some(match (day, weekday) {
        (Some(day), Some(weekday)) => {
            format!("{time}{day}{month} (or) {time}{weekday}{month}")
        }
        (day, weekday) => format!("{time}{}{month}", day.or(weekday).unwrap_or_default()),
    })
}

fn time_description(minute: &str, hour: &str) -> Option<String> {
    if hour == "*" {
        return match minute {
            "*" => Some("Every minute".to_owned()),
            step => {
                if let Some(count) = step.strip_prefix("*/") {
                    let count: u32 = count.parse().ok()?;
                    if count == 1 {
                        Some("Every minute".to_owned())
                    } else {
                        Some(format!("Every {count} minutes"))
                    }
                } else {
                    match single_value(minute, 59)? {
                        0 => Some("Every hour".to_owned()),
                        minute => Some(format!("At {minute} minutes past the hour")),
                    }
                }
            }
        };
    }
    let hour = single_value(hour, 23)?;
    let minute = single_value(minute, 59)?;
    Some(format!("At {hour:02}:{minute:02}"))
}

/// A day-of-month, month or weekday field.
enum Field {
    One(u32),
    Range(u32, u32),
    List(Vec<u32>),
}

impl Field {
    fn parse(field: &str, min: u32, max: u32) -> Option<Self> {
        let value = |text| canonical(text, min, max);
        if let Some((from, to)) = field.split_once('-') {
            let (from, to) = (value(from)?, value(to)?);
            return (from < to).then_some(Self::Range(from, to));
        }
        let items: Vec<u32> = field.split(',').map(value).collect::<Option<_>>()?;
        match items.as_slice() {
            [one] => Some(Self::One(*one)),
            _ => {
                let distinct = (1..items.len()).all(|at| !items[..at].contains(&items[at]));
                distinct.then_some(Self::List(items))
            }
        }
    }
}

/// A number written without sign or leading zero: the reference echoes day numbers as typed.
fn canonical(text: &str, min: u32, max: u32) -> Option<u32> {
    let value: u32 = text.parse().ok()?;
    ((min..=max).contains(&value) && value.to_string() == text).then_some(value)
}

/// `A`, `A and B`, `A, B, and C`.
fn join(items: impl Iterator<Item = impl std::fmt::Display>) -> String {
    let items: Vec<String> = items.map(|item| item.to_string()).collect();
    match items.as_slice() {
        [one] => one.clone(),
        [first, second] => format!("{first} and {second}"),
        [rest @ .., last] => format!("{}, and {last}", rest.join(", ")),
        [] => String::new(),
    }
}

fn single_value(field: &str, max: u32) -> Option<u32> {
    if field.contains(['*', ',', '-', '/']) {
        return None;
    }
    field.parse::<u32>().ok().filter(|value| *value <= max)
}

fn month_name(month: u32) -> &'static str {
    const NAMES: [&str; 12] = [
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
    ];
    NAMES[month as usize - 1]
}

fn weekday_name(day: u32) -> &'static str {
    const NAMES: [&str; 7] = [
        "Sunday",
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
    ];
    NAMES[day as usize % 7]
}

/// Python's `str(datetime.timedelta)` from the serialized `total_seconds()` (`_delta.py:47-49`).
fn timedelta_str(seconds: f64) -> String {
    let total_micros = (seconds * 1_000_000.0).round() as i64;
    let mut days = total_micros / 86_400_000_000;
    let mut rest = total_micros % 86_400_000_000;
    if rest < 0 {
        days -= 1;
        rest += 86_400_000_000;
    }
    let hours = rest / 3_600_000_000;
    let rest = rest % 3_600_000_000;
    let minutes = rest / 60_000_000;
    let rest = rest % 60_000_000;
    let seconds = rest / 1_000_000;
    let micros = rest % 1_000_000;

    let mut rendered = if days == 0 {
        format!("{hours}:{minutes:02}:{seconds:02}")
    } else {
        let plural = if days == 1 || days == -1 {
            "day"
        } else {
            "days"
        };
        format!("{days} {plural}, {hours}:{minutes:02}:{seconds:02}")
    };
    if micros != 0 {
        rendered.push_str(&format!(".{micros:06}"));
    }
    rendered
}

fn var_string(var: &Map<String, Value>, key: &'static str) -> Result<String, ProjectError> {
    var.get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(ProjectError::InvalidField(key))
}

fn var_optional_string(
    var: &Map<String, Value>,
    key: &'static str,
) -> Result<Option<String>, ProjectError> {
    match var.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        _ => Err(ProjectError::InvalidField(key)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn null_timetable() -> Value {
        json!({
            "__type": "airflow.timetables.simple.NullTimetable",
            "__var": {},
        })
    }

    #[test]
    fn no_description_or_owners_uses_the_default_owner() {
        let data = json!({
            "dag": {
                "dag_id": "plain",
                "description": null,
                "tasks": [],
                "timetable": null_timetable(),
            }
        });
        let row = project(&data).unwrap();
        assert_eq!(row.owners, "airflow");
        assert_eq!(row.description, None);
        assert_eq!(row.dag_display_name, None);
        assert_eq!(row.timetable_summary.as_deref(), Some("None"));
        assert!(!row.timetable_periodic);
        assert_eq!(row.max_active_tasks, 16);
        assert_eq!(row.max_active_runs, 16);
        assert_eq!(row.max_consecutive_failed_dag_runs, 0);
    }

    #[test]
    fn events_timetable_without_summary_keeps_the_constructor_summary() {
        let project_with = |var: Value| {
            project(&json!({
                "dag": {
                    "dag_id": "events",
                    "tasks": [],
                    "timetable": {
                        "__type": "airflow.sdk.definitions.timetables.events.EventsTimetable",
                        "__var": var,
                    },
                }
            }))
            .unwrap()
        };
        let dates = json!(["2026-01-01T00:00:00+00:00", "2026-01-02T00:00:00+00:00",]);
        let row = project_with(json!({
            "event_dates": dates,
            "restrict_to_events": false,
            "description": "Holidays",
        }));
        assert_eq!(row.timetable_summary.as_deref(), Some("Holidays"));
        assert_eq!(row.timetable_description.as_deref(), Some("Holidays"));

        let row = project_with(json!({
            "event_dates": dates,
            "restrict_to_events": false,
            "description": null,
        }));
        assert_eq!(row.timetable_summary.as_deref(), Some("2 events"));
        assert_eq!(
            row.timetable_description.as_deref(),
            Some("2 events between 2026-01-01T00:00:00+00:00 and 2026-01-02T00:00:00+00:00")
        );

        let row = project_with(json!({
            "event_dates": dates,
            "restrict_to_events": false,
            "description": null,
            "_summary": "Stored summary",
        }));
        assert_eq!(row.timetable_summary.as_deref(), Some("Stored summary"));
        assert_eq!(
            row.timetable_description.as_deref(),
            Some("2 events between 2026-01-01T00:00:00+00:00 and 2026-01-02T00:00:00+00:00")
        );

        let empty = project_with(json!({
            "event_dates": [],
            "restrict_to_events": false,
            "description": null,
        }));
        assert_eq!(empty.timetable_summary.as_deref(), Some("0 events"));
        assert_eq!(empty.timetable_description.as_deref(), Some("No events"));
    }

    #[test]
    fn multiple_task_owners_are_deduped_and_flagged() {
        let data = json!({
            "dag": {
                "dag_id": "owned",
                "tasks": [
                    {"__var": {"owner": "alice"}},
                    {"__var": {"owner": "bob"}},
                    {"__var": {"owner": "alice"}},
                    {"__var": {}},
                ],
                "timetable": null_timetable(),
            }
        });
        let row = project(&data).unwrap();
        let mut owners: Vec<&str> = row.owners.split(", ").collect();
        owners.sort_unstable();
        assert_eq!(owners, ["alice", "bob"]);
        assert!(row.gaps.owners_order_undefined);
    }

    #[test]
    fn cron_descriptions_match_the_corpus() {
        for (expression, expected) in [
            ("*/1 * * * *", "Every minute"),
            ("0 * * * *", "Every hour"),
            ("15 * * * *", "At 15 minutes past the hour"),
            ("30 * * * *", "At 30 minutes past the hour"),
            ("0 0 * * *", "At 00:00"),
            ("0 0 * * 1", "At 00:00, only on Monday"),
            ("0 1 * * 3", "At 01:00, only on Wednesday"),
            ("1 * * * *", "At 1 minutes past the hour"),
            ("0 0 1 * *", "At 00:00, on day 1 of the month"),
            (
                "0 0 1 */3 *",
                "At 00:00, on day 1 of the month, every 3 months",
            ),
            (
                "0 0 1 1 *",
                "At 00:00, on day 1 of the month, only in January",
            ),
            ("0 0 1,15 * *", "At 00:00, on day 1 and 15 of the month"),
            ("0 0 * 1-3 *", "At 00:00, January through March"),
            ("0 9 * * 1-5", "At 09:00, Monday through Friday"),
            (
                "0 9 * * 1,3,5",
                "At 09:00, only on Monday, Wednesday, and Friday",
            ),
            (
                "0 0 1-5 2 1-5",
                "At 00:00, between day 1 and 5 of the month, only in February (or) \
                 At 00:00, Monday through Friday, only in February",
            ),
        ] {
            assert_eq!(
                cron_description(expression).as_deref(),
                Some(expected),
                "{expression}"
            );
        }
        // Outside the ported subset: no description rather than an approximation.
        for expression in ["10-20 * * * *", "0 9-17 * * *", "0 0 L * *", "0 0 * * 0,7"] {
            assert_eq!(cron_description(expression), None, "{expression}");
        }
    }

    #[test]
    fn timedelta_summaries_match_python() {
        assert_eq!(timedelta_str(14_400.0), "4:00:00");
        assert_eq!(timedelta_str(1_800.0), "0:30:00");
        assert_eq!(timedelta_str(86_400.0), "1 day, 0:00:00");
        assert_eq!(timedelta_str(-1.0), "-1 day, 23:59:59");
    }

    #[test]
    fn deadline_uuids_are_a_documented_gap() {
        let data = json!({
            "dag": {
                "dag_id": "with_deadline",
                "deadline": ["01a1f991-f29a-716a-a054-998e4546def9"],
                "tasks": [],
                "timetable": null_timetable(),
            }
        });
        let row = project(&data).unwrap();
        assert_eq!(row.deadline, None);
        assert!(row.gaps.deadline_unresolved);
    }

    #[test]
    fn inline_deadline_definitions_pass_through() {
        let alerts =
            json!([{"name": "alert", "reference": {"reference_type": "DagRunQueuedAtDeadline"}}]);
        let data = json!({
            "dag": {
                "dag_id": "inline_deadline",
                "deadline": alerts,
                "tasks": [],
                "timetable": null_timetable(),
            }
        });
        let row = project(&data).unwrap();
        assert_eq!(row.deadline, Some(alerts));
        assert!(!row.gaps.deadline_unresolved);
    }
}
