//! The 3.4.1 serialized Dag document built in Rust from the parse child's neutral IR.
//!
//! `DagSerialization.to_dict` (`serialization/serialized_objects.py:1740-1994`), the operator and
//! task-group encoders, the value encoders (`encoders.py`) and the JSON schema defaults are
//! owned here. The Python child returns only reflected object state and the results of user
//! hooks; it never calls `DagSerialization`.
//!
//! Unknown constructs return an error so the dag-processor can fall back to the Python serializer
//! for that Dag only (`parse_files`).

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use serde_json::{Map, Value, json};

const DAG_FIELDS: &[&str] = &[
    "access_control",
    "allowed_run_types",
    "bundle_name",
    "catchup",
    "dag_display_name",
    "dag_id",
    "dagrun_timeout",
    "deadline",
    "default_args",
    "description",
    "disable_bundle_versioning",
    "doc_md",
    "edge_info",
    "end_date",
    "fail_fast",
    "fileloc",
    "is_paused_upon_creation",
    "max_active_runs",
    "max_active_tasks",
    "max_consecutive_failed_dag_runs",
    "owner_links",
    "relative_fileloc",
    "render_template_as_native_obj",
    "rerun_with_latest_version",
    "start_date",
    "tags",
    "task_group",
    "timetable",
    "timezone",
];

const OP_FIELDS: &[&str] = &[
    "_logger_name",
    "_needs_expansion",
    "_post_execute_hook",
    "_pre_execute_hook",
    "_task_display_name",
    "allow_nested_operators",
    "depends_on_past",
    "do_xcom_push",
    "doc",
    "doc_json",
    "doc_md",
    "doc_rst",
    "doc_yaml",
    "downstream_task_ids",
    "email",
    "email_on_failure",
    "email_on_retry",
    "end_date",
    "execution_timeout",
    "executor",
    "executor_config",
    "has_on_execute_callback",
    "has_on_failure_callback",
    "has_on_retry_callback",
    "has_on_skipped_callback",
    "has_on_success_callback",
    "has_retry_policy",
    "ignore_first_depends_on_past",
    "inlets",
    "is_setup",
    "is_teardown",
    "map_index_template",
    "max_active_tis_per_dag",
    "max_active_tis_per_dagrun",
    "max_retry_delay",
    "multiple_outputs",
    "on_failure_fail_dagrun",
    "outlets",
    "owner",
    "params",
    "pool",
    "pool_slots",
    "priority_weight",
    "queue",
    "render_template_as_native_obj",
    "resources",
    "retries",
    "retry_delay",
    "retry_exponential_backoff",
    "returns_dag_result",
    "run_as_user",
    "start_date",
    "start_from_trigger",
    "start_trigger_args",
    "task_id",
    "task_type",
    "template_ext",
    "template_fields",
    "template_fields_renderers",
    "trigger_rule",
    "ui_color",
    "ui_fgcolor",
    "wait_for_downstream",
    "wait_for_past_depends_before_skipping",
    "weight_rule",
];

const MAPPED_FIELDS: &[&str] = &[
    "_disallow_kwargs_override",
    "_expand_input_attr",
    "_is_mapped",
    "_is_sensor",
    "_operator_name",
    "_task_module",
    "downstream_task_ids",
    "end_date",
    "params",
    "returns_dag_result",
    "start_date",
    "start_from_trigger",
    "start_trigger_args",
    "task_id",
    "task_type",
    "template_ext",
    "template_fields",
    "template_fields_renderers",
    "ui_color",
    "ui_fgcolor",
];

const SENSOR_FIELDS: &[&str] = &["_is_sensor", "reschedule"];
const EXTERNAL_MARKER_FIELDS: &[&str] = &["recursion_depth"];
const DAG_DECORATED_FIELDS: &[&str] = &["default_args", "access_control"];
const OP_DECORATED_FIELDS: &[&str] = &["executor_config"];
const HAS_FLAG_FIELDS: &[&str] = &[
    "on_execute_callback",
    "on_failure_callback",
    "on_success_callback",
    "on_retry_callback",
    "on_skipped_callback",
    "retry_policy",
];
const FORBIDDEN_TEMPLATE_FIELDS: &[&str] = &[
    "allow_nested_operators",
    "dag",
    "default_args",
    "depends_on_past",
    "do_xcom_push",
    "doc",
    "doc_json",
    "doc_md",
    "doc_rst",
    "doc_yaml",
    "email_on_failure",
    "email_on_retry",
    "end_date",
    "execution_timeout",
    "executor",
    "executor_config",
    "ignore_first_depends_on_past",
    "inlets",
    "kwargs",
    "logger_name",
    "map_index_template",
    "max_active_tis_per_dag",
    "max_active_tis_per_dagrun",
    "max_retry_delay",
    "multiple_outputs",
    "on_execute_callback",
    "on_failure_callback",
    "on_retry_callback",
    "on_skipped_callback",
    "on_success_callback",
    "outlets",
    "owner",
    "params",
    "pool",
    "pool_slots",
    "post_execute",
    "pre_execute",
    "priority_weight",
    "queue",
    "render_template_as_native_obj",
    "resources",
    "retries",
    "retry_delay",
    "retry_exponential_backoff",
    "retry_policy",
    "run_as_user",
    "self",
    "sla",
    "start_date",
    "task_display_name",
    "task_group",
    "task_id",
    "trigger_rule",
    "wait_for_downstream",
    "wait_for_past_depends_before_skipping",
    "weight_rule",
];

static NULL_IR: Value = Value::Null;

#[derive(Debug, Clone)]
pub struct SerializeError(pub String);

impl std::fmt::Display for SerializeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for SerializeError {}

type Result<T> = std::result::Result<T, SerializeError>;

fn fail<T>(message: impl Into<String>) -> Result<T> {
    Err(SerializeError(message.into()))
}

fn tag(value: &Value) -> Option<&str> {
    value.get("k").and_then(Value::as_str)
}

fn attr<'a>(attrs: &'a Map<String, Value>, key: &str) -> &'a Value {
    attrs.get(key).unwrap_or(&NULL_IR)
}

fn obj_attrs(value: &Value) -> Result<&Map<String, Value>> {
    value
        .get("attrs")
        .and_then(Value::as_object)
        .ok_or_else(|| SerializeError("object IR has no attrs".to_string()))
}

fn class_path(value: &Value) -> Option<&str> {
    value.get("cls").and_then(Value::as_str)
}

fn mro_has(value: &Value, base: &str) -> bool {
    value
        .get("mro")
        .and_then(Value::as_array)
        .is_some_and(|items| items.iter().any(|item| item.as_str() == Some(base)))
}

fn class_name(class_path: &str) -> &str {
    class_path.rsplit('.').next().unwrap_or(class_path)
}

fn class_module(class_path: &str) -> &str {
    class_path.rsplit_once('.').map_or("", |(module, _)| module)
}

struct SchemaInfo {
    dag_defaults: Map<String, Value>,
    dag_optional: HashSet<String>,
    op_defaults: Map<String, Value>,
    op_optional: HashSet<String>,
    op_const: HashSet<String>,
}

fn schema() -> &'static SchemaInfo {
    static SCHEMA: OnceLock<SchemaInfo> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        let root: Value =
            serde_json::from_str(include_str!("schema.json")).expect("embedded 3.4.1 schema");
        let definitions = root["definitions"].as_object().expect("schema definitions");
        let section = |name: &str| {
            let def = definitions[name].as_object().expect("schema definition");
            let properties = def["properties"].as_object().expect("properties");
            let required: HashSet<String> = def
                .get("required")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let optional = properties
                .keys()
                .filter(|key| !required.contains(*key))
                .cloned()
                .collect();
            let defaults = properties
                .iter()
                .filter_map(|(key, value)| {
                    value
                        .get("default")
                        .map(|default| (key.clone(), default.clone()))
                })
                .collect();
            let consts = properties
                .iter()
                .filter_map(|(key, value)| value.get("const").map(|_| key.clone()))
                .collect();
            (defaults, optional, consts)
        };
        let (dag_defaults, dag_optional, _) = section("dag");
        let (op_defaults, op_optional, op_const) = section("operator");
        SchemaInfo {
            dag_defaults,
            dag_optional,
            op_defaults,
            op_optional,
            op_const,
        }
    })
}

fn is_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(inner) => *inner,
        Value::Number(inner) => inner.as_f64().unwrap_or(0.0) != 0.0,
        Value::String(inner) => !inner.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => match tag(value) {
            Some("dict") => map
                .get("v")
                .and_then(Value::as_object)
                .is_some_and(|inner| !inner.is_empty()),
            Some("list" | "tuple" | "set" | "frozenset") => map
                .get("v")
                .and_then(Value::as_array)
                .is_some_and(|inner| !inner.is_empty()),
            Some("params") => map
                .get("v")
                .and_then(Value::as_array)
                .is_some_and(|inner| !inner.is_empty()),
            Some("oplinks") => map
                .get("v")
                .and_then(Value::as_array)
                .is_some_and(|inner| !inner.is_empty()),
            Some("timedelta") => map.get("v").and_then(Value::as_f64).unwrap_or(0.0) != 0.0,
            Some("enum") => {
                if map.get("primitive").and_then(Value::as_bool) == Some(true) {
                    map.get("v").is_some_and(is_truthy)
                } else {
                    true
                }
            }
            _ => !map.is_empty(),
        },
    }
}

fn is_empty_collection(value: &Value) -> bool {
    match tag(value) {
        Some("list" | "tuple" | "set" | "frozenset") => value
            .get("v")
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty),
        Some("dict") => value
            .get("v")
            .and_then(Value::as_object)
            .is_some_and(Map::is_empty),
        Some("params") => value
            .get("v")
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty),
        _ => false,
    }
}

fn normalize_enum(value: &Value) -> Option<&Value> {
    if tag(value) == Some("enum") && value.get("primitive").and_then(Value::as_bool) == Some(true) {
        value.get("v")
    } else {
        None
    }
}

fn ir_equals(left: &Value, right: &Value) -> bool {
    let left = normalize_enum(left).unwrap_or(left);
    let right = normalize_enum(right).unwrap_or(right);
    match (left, right) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Bool(a), Value::Number(b)) | (Value::Number(b), Value::Bool(a)) => {
            let a = if *a { 1.0 } else { 0.0 };
            b.as_f64() == Some(a)
        }
        (Value::String(a), Value::String(b)) => a == b,
        _ => match (tag(left), tag(right)) {
            (Some("datetime"), Some("datetime")) => {
                left.get("v").and_then(Value::as_f64) == right.get("v").and_then(Value::as_f64)
            }
            (Some("timedelta"), Some("timedelta")) => {
                left.get("v").and_then(Value::as_f64) == right.get("v").and_then(Value::as_f64)
            }
            (Some("timezone"), Some("timezone")) => left.get("v") == right.get("v"),
            (Some("date"), Some("date")) => left.get("v") == right.get("v"),
            (Some("time"), Some("time")) => left.get("v") == right.get("v"),
            (Some("dict"), Some("dict")) => {
                let (Some(a), Some(b)) = (
                    left.get("v").and_then(Value::as_object),
                    right.get("v").and_then(Value::as_object),
                ) else {
                    return false;
                };
                a.len() == b.len()
                    && a.iter()
                        .all(|(key, item)| b.get(key).is_some_and(|other| ir_equals(item, other)))
            }
            (Some("list"), Some("list")) | (Some("tuple"), Some("tuple")) => {
                let (Some(a), Some(b)) = (
                    left.get("v").and_then(Value::as_array),
                    right.get("v").and_then(Value::as_array),
                ) else {
                    return false;
                };
                a.len() == b.len() && a.iter().zip(b).all(|(item, other)| ir_equals(item, other))
            }
            (Some("set" | "frozenset"), Some("set" | "frozenset")) => {
                let (Some(a), Some(b)) = (
                    left.get("v").and_then(Value::as_array),
                    right.get("v").and_then(Value::as_array),
                ) else {
                    return false;
                };
                a.len() == b.len()
                    && a.iter()
                        .all(|item| b.iter().any(|other| ir_equals(item, other)))
            }
            _ => false,
        },
    }
}

fn raw_equals_default(ir: &Value, default: &Value) -> bool {
    let ir = normalize_enum(ir).unwrap_or(ir);
    match (ir, default) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Bool(a), Value::Number(b)) | (Value::Number(b), Value::Bool(a)) => {
            let a = if *a { 1.0 } else { 0.0 };
            b.as_f64() == Some(a)
        }
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Array(items), Value::Array(defaults)) => {
            items.len() == defaults.len()
                && items
                    .iter()
                    .zip(defaults)
                    .all(|(item, default)| raw_equals_default(item, default))
        }
        (Value::Object(_), Value::Array(defaults)) if tag(ir) == Some("list") => {
            let Some(items) = ir.get("v").and_then(Value::as_array) else {
                return false;
            };
            items.len() == defaults.len()
                && items
                    .iter()
                    .zip(defaults)
                    .all(|(item, default)| raw_equals_default(item, default))
        }
        (Value::Object(_), Value::Object(defaults)) if tag(ir) == Some("dict") => {
            let Some(items) = ir.get("v").and_then(Value::as_object) else {
                return false;
            };
            items.len() == defaults.len()
                && items.iter().all(|(key, item)| {
                    defaults
                        .get(key)
                        .is_some_and(|default| raw_equals_default(item, default))
                })
        }
        _ => false,
    }
}

fn dag_is_excluded(key: &str, value: &Value, attrs: &Map<String, Value>) -> bool {
    if key == "access_control" && !value.is_null() {
        return false;
    }
    if key == "dag_display_name" && ir_equals(value, attr(attrs, "dag_id")) {
        return true;
    }
    let info = schema();
    if let Some(default) = info.dag_defaults.get(key)
        && raw_equals_default(value, default)
    {
        return true;
    }
    if value.is_null() {
        return true;
    }
    if info.dag_optional.contains(key) && is_empty_collection(value) {
        return true;
    }
    if tag(value) == Some("class") {
        return true;
    }
    if let Some(class) = class_path(value)
        && class == "airflow.models.connection.Connection"
    {
        return true;
    }
    false
}

fn op_is_excluded(key: &str, value: &Value, dag_attrs: &Map<String, Value>) -> bool {
    let info = schema();
    if info.op_const.contains(key) && matches!(value, Value::Bool(false)) {
        return true;
    }
    if let Some(default) = info.op_defaults.get(key)
        && raw_equals_default(value, default)
    {
        return true;
    }
    if value.is_null() {
        return true;
    }
    if info.op_optional.contains(key) && is_empty_collection(value) {
        return true;
    }
    if key.ends_with("_date")
        && let Some(dag_value) = dag_attrs.get(key)
        && ir_equals(value, dag_value)
    {
        return true;
    }
    false
}

fn unwrap_typed(value: Value) -> Value {
    if let Value::Object(map) = &value
        && map.contains_key("__type")
        && let Some(inner) = map.get("__var")
    {
        return inner.clone();
    }
    value
}

fn ir_plain(value: &Value) -> Result<Value> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Ok(value.clone()),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(ir_plain(item)?);
            }
            Ok(Value::Array(out))
        }
        Value::Object(map) => match tag(value) {
            Some("enum") => {
                if map.get("primitive").and_then(Value::as_bool) == Some(true) {
                    ir_plain(attr(map, "v"))
                } else {
                    fail("plain Enum is not JSON-serializable")
                }
            }
            Some("dict") => {
                let entries = map
                    .get("v")
                    .and_then(Value::as_object)
                    .ok_or_else(|| SerializeError("dict IR missing v".into()))?;
                let mut out = Map::new();
                for (key, item) in entries {
                    out.insert(key.clone(), ir_plain(item)?);
                }
                Ok(Value::Object(out))
            }
            Some("list" | "tuple") => {
                let items = map
                    .get("v")
                    .and_then(Value::as_array)
                    .ok_or_else(|| SerializeError("list IR missing v".into()))?;
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(ir_plain(item)?);
                }
                Ok(Value::Array(out))
            }
            Some("pod") => Ok(attr(map, "v").clone()),
            Some("object") => {
                let attrs = obj_attrs(value)?;
                let mut out = Map::new();
                for (key, item) in attrs {
                    out.insert(key.clone(), ir_plain(item)?);
                }
                Ok(Value::Object(out))
            }
            Some("datetime" | "date" | "time") => {
                let iso = map
                    .get("iso")
                    .or_else(|| map.get("v"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| SerializeError("date IR has no value".into()))?;
                Ok(Value::String(iso.to_string()))
            }
            Some("timezone") => Ok(attr(map, "v").clone()),
            Some("unknown") => fail(format!(
                "unknown IR construct {}",
                map.get("cls").and_then(Value::as_str).unwrap_or("?")
            )),
            other => fail(format!("IR kind {other:?} cannot be embedded raw")),
        },
    }
}

fn sort_python(values: &mut [Value]) {
    if values.iter().all(|value| matches!(value, Value::String(_))) {
        values.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
        return;
    }
    if values
        .iter()
        .all(|value| matches!(value, Value::Number(_) | Value::Bool(_)))
    {
        let key = |value: &Value| match value {
            Value::Number(number) => number.as_f64().unwrap_or(0.0),
            Value::Bool(flag) if *flag => 1.0,
            _ => 0.0,
        };
        values.sort_by(|a, b| {
            key(a)
                .partial_cmp(&key(b))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    }
}

fn sorted_set_items(value: &Value) -> Result<Vec<Value>> {
    let items = value
        .get("v")
        .and_then(Value::as_array)
        .ok_or_else(|| SerializeError("set IR missing v".into()))?;
    let mut encoded = Vec::with_capacity(items.len());
    for item in items {
        encoded.push(serialize_value(item)?);
    }
    sort_python(&mut encoded);
    Ok(encoded)
}

fn serialize_value(value: &Value) -> Result<Value> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Ok(value.clone()),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(serialize_value(item)?);
            }
            Ok(Value::Array(out))
        }
        Value::Object(map) => {
            let Some(kind) = tag(value) else {
                return fail("IR object without k");
            };
            match kind {
                "float" => Ok(Value::String(
                    map.get("v")
                        .and_then(Value::as_str)
                        .unwrap_or("nan")
                        .to_string(),
                )),
                "enum" => {
                    if map.get("primitive").and_then(Value::as_bool) == Some(true) {
                        Ok(attr(map, "v").clone())
                    } else {
                        Ok(Value::String(
                            map.get("s")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                        ))
                    }
                }
                "arg_not_set" => Ok(json!({"__type": "arg_not_set", "__var": null})),
                "dict" => {
                    let entries = map
                        .get("v")
                        .and_then(Value::as_object)
                        .ok_or_else(|| SerializeError("dict IR missing v".into()))?;
                    let mut inner = Map::new();
                    for (key, item) in entries {
                        inner.insert(key.clone(), serialize_value(item)?);
                    }
                    Ok(json!({"__type": "dict", "__var": Value::Object(inner)}))
                }
                "list" => {
                    let items = map
                        .get("v")
                        .and_then(Value::as_array)
                        .ok_or_else(|| SerializeError("list IR missing v".into()))?;
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        out.push(serialize_value(item)?);
                    }
                    Ok(Value::Array(out))
                }
                "tuple" => {
                    let items = map
                        .get("v")
                        .and_then(Value::as_array)
                        .ok_or_else(|| SerializeError("tuple IR missing v".into()))?;
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        out.push(serialize_value(item)?);
                    }
                    Ok(json!({"__type": "tuple", "__var": Value::Array(out)}))
                }
                "set" => {
                    let items = sorted_set_items(value)?;
                    Ok(json!({"__type": "set", "__var": Value::Array(items)}))
                }
                "frozenset" => Ok(Value::String(
                    map.get("s")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                )),
                "datetime" => Ok(json!({"__type": "datetime", "__var": attr(map, "v").clone()})),
                "date" | "time" => Ok(Value::String(
                    map.get("s")
                        .or_else(|| map.get("v"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                )),
                "timedelta" => Ok(json!({"__type": "timedelta", "__var": attr(map, "v").clone()})),
                "timezone" => Ok(json!({"__type": "timezone", "__var": attr(map, "v").clone()})),
                "relativedelta" => {
                    Ok(json!({"__type": "relativedelta", "__var": attr(map, "v").clone()}))
                }
                "pod" => Ok(json!({"__type": "k8s.V1Pod", "__var": attr(map, "v").clone()})),
                "callable" | "class" => {
                    let source = map.get("source").cloned().unwrap_or(Value::Null);
                    match source {
                        Value::String(text) => Ok(Value::String(text)),
                        Value::Null => Ok(Value::String("None".to_string())),
                        other => Ok(other),
                    }
                }
                "repr" => Ok(Value::String(
                    map.get("v")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                )),
                "xcomarg" => Ok(json!({"__type": "xcomref", "__var": serialize_xcom_arg(value)?})),
                "mapped_argument" => {
                    let input = map
                        .get("input")
                        .ok_or_else(|| SerializeError("mapped_argument has no input".into()))?;
                    let key = map
                        .get("key")
                        .ok_or_else(|| SerializeError("mapped_argument has no key".into()))?;
                    Ok(json!({
                        "__type": "mapped_argument",
                        "__var": {
                            "input": encode_expand_input(input)?,
                            "key": ir_plain(key)?,
                        }
                    }))
                }
                "outlet_accessors" => encode_outlet_accessors(value),
                "airflow_exc" => {
                    let data = map
                        .get("v")
                        .ok_or_else(|| SerializeError("airflow_exc missing v".into()))?;
                    Ok(json!({"__type": "airflow_exc_ser", "__var": serialize_value(data)?}))
                }
                "base_exc" => {
                    let data = map
                        .get("v")
                        .ok_or_else(|| SerializeError("base_exc missing v".into()))?;
                    Ok(json!({"__type": "base_exc_ser", "__var": serialize_value(data)?}))
                }
                "object" => serialize_object_value(value),
                "unknown" => fail(format!(
                    "unknown IR construct {}",
                    map.get("cls").and_then(Value::as_str).unwrap_or("?")
                )),
                other => fail(format!("cannot serialize IR kind {other:?}")),
            }
        }
    }
}

fn serialize_object_value(value: &Value) -> Result<Value> {
    let cls = class_path(value).unwrap_or("");
    let attrs = obj_attrs(value)?;
    if cls == "airflow.sdk.definitions.param.Param"
        || mro_has(value, "airflow.sdk.definitions.param.Param")
    {
        return Ok(json!({"__type": "param", "__var": param_inner(value)?}));
    }
    if mro_has(value, "airflow.sdk.definitions.deadline.DeadlineAlert")
        || cls == "airflow.sdk.definitions.deadline.DeadlineAlert"
    {
        return Ok(json!({"__type": "deadline_alert", "__var": encode_deadline_alert(value)?}));
    }
    if let Ok(asset) = encode_asset_like(value) {
        let mut asset = asset;
        let type_name = asset
            .as_object_mut()
            .and_then(|map| map.remove("__type"))
            .and_then(|item| item.as_str().map(str::to_string))
            .ok_or_else(|| SerializeError("asset encoding has no __type".into()))?;
        return Ok(json!({"__type": type_name, "__var": asset}));
    }
    if mro_has(
        value,
        "airflow.sdk.definitions.operator_resources.Resources",
    ) || cls == "airflow.sdk.definitions.operator_resources.Resources"
    {
        return Ok(Value::Object(resources_to_dict(value, attrs)?));
    }
    if cls.ends_with("TaskInstanceKey")
        || mro_has(
            value,
            "airflow.sdk.definitions.taskinstancekey.TaskInstanceKey",
        )
    {
        let mut out = Map::new();
        for (key, item) in attrs {
            out.insert(key.clone(), ir_plain(item)?);
        }
        return Ok(json!({"__type": "task_instance_key", "__var": Value::Object(out)}));
    }
    if cls.ends_with("AssetUniqueKey")
        || mro_has(value, "airflow.sdk.definitions.asset.AssetUniqueKey")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetUniqueKey",
        )
    {
        let mut out = Map::new();
        for key in ["name", "uri"] {
            if let Some(item) = attrs.get(key) {
                out.insert(key.to_string(), ir_plain(item)?);
            }
        }
        return Ok(json!({"__type": "asset_unique_key", "__var": Value::Object(out)}));
    }
    if cls.ends_with("AssetAliasUniqueKey")
        || mro_has(value, "airflow.sdk.definitions.asset.AssetAliasUniqueKey")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetAliasUniqueKey",
        )
    {
        let mut out = Map::new();
        if let Some(item) = attrs.get("name") {
            out.insert("name".to_string(), ir_plain(item)?);
        }
        return Ok(json!({"__type": "asset_alias_unique_key", "__var": Value::Object(out)}));
    }
    if cls == "airflow.models.connection.Connection" {
        return fail("Connection serialization is not ported");
    }
    if mro_has(value, "airflow.sdk.definitions.xcom_arg.XComArg") {
        return fail("nested XComArg object IR");
    }
    if let Some(text) = value.get("str").and_then(Value::as_str) {
        return Ok(Value::String(text.to_string()));
    }
    fail(format!("unknown object {cls}"))
}

fn param_inner(value: &Value) -> Result<Value> {
    let attrs = obj_attrs(value)?;
    let class_path = class_path(value).unwrap_or("airflow.sdk.definitions.param.Param");
    let class_identity = if let (Some(module), Some(name)) = (
        value.get("module").and_then(Value::as_str),
        value.get("name").and_then(Value::as_str),
    ) {
        format!("{module}.{name}")
    } else {
        class_path.to_string()
    };
    Ok(json!({
        "__class": class_identity,
        "default": serialize_value(attr(attrs, "value"))?,
        "description": serialize_value(attr(attrs, "description"))?,
        "schema": serialize_value(attr(attrs, "schema"))?,
        "source": serialize_value(attr(attrs, "source"))?,
    }))
}

fn serialize_params_list(value: &Value) -> Result<Value> {
    let items: Vec<Value> = match tag(value) {
        Some("dict") => value
            .get("v")
            .and_then(Value::as_object)
            .map(|entries| {
                entries
                    .iter()
                    .map(|(key, item)| json!([key, item]))
                    .collect()
            })
            .unwrap_or_default(),
        _ => value
            .get("v")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| SerializeError("params IR missing v".into()))?,
    };
    let mut out = Vec::with_capacity(items.len());
    for item in &items {
        let pair = item
            .as_array()
            .ok_or_else(|| SerializeError("params item is not a pair".into()))?;
        if pair.len() != 2 {
            return fail("params item is not a pair");
        }
        let key = pair[0]
            .as_str()
            .ok_or_else(|| SerializeError("params key is not a string".into()))?;
        let raw = &pair[1];
        let param = if class_path(raw).is_some_and(|cls| cls.ends_with(".param.Param"))
            || mro_has(raw, "airflow.sdk.definitions.param.Param")
        {
            param_inner(raw)?
        } else {
            json!({
                "__class": "airflow.sdk.definitions.param.Param",
                "default": serialize_value(raw)?,
                "description": Value::Null,
                "schema": json!({"__type": "dict", "__var": {}}),
                "source": Value::Null,
            })
        };
        out.push(json!([key, param]));
    }
    Ok(Value::Array(out))
}

fn resources_to_dict(value: &Value, attrs: &Map<String, Value>) -> Result<Map<String, Value>> {
    let mut out = Map::new();
    for name in ["cpus", "ram", "disk", "gpus"] {
        let resource = attr(attrs, name);
        let resource_attrs = obj_attrs(resource)?;
        out.insert(
            name.to_string(),
            json!({
                "name": ir_plain(attr(resource_attrs, "_name"))?,
                "qty": ir_plain(attr(resource_attrs, "_qty"))?,
                "units_str": ir_plain(attr(resource_attrs, "_units_str"))?,
            }),
        );
    }
    let _ = value;
    Ok(out)
}

fn encode_expand_input(value: &Value) -> Result<Value> {
    if tag(value) != Some("expandinput") {
        return fail("expected expandinput IR");
    }
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| SerializeError("expandinput missing type".into()))?;
    let raw = value
        .get("value")
        .ok_or_else(|| SerializeError("expandinput missing value".into()))?;
    Ok(json!({"type": kind, "value": serialize_value(raw)?}))
}

fn serialize_xcom_arg(value: &Value) -> Result<Value> {
    if tag(value) != Some("xcomarg") {
        return fail("expected xcomarg IR");
    }
    let xcom = value
        .as_object()
        .ok_or_else(|| SerializeError("xcomarg IR is not an object".into()))?;
    let kind = xcom.get("type").and_then(Value::as_str).unwrap_or("");
    let mut out = Map::new();
    if !kind.is_empty() {
        out.insert("type".to_string(), Value::String(kind.to_string()));
    }
    match kind {
        "" => {
            out.insert("task_id".to_string(), ir_plain(attr(xcom, "task_id"))?);
            out.insert("key".to_string(), ir_plain(attr(xcom, "key"))?);
        }
        "map" => {
            let arg = xcom
                .get("arg")
                .ok_or_else(|| SerializeError("map xcomarg missing arg".into()))?;
            out.insert("arg".to_string(), serialize_xcom_arg(arg)?);
            out.insert("callables".to_string(), ir_plain(attr(xcom, "callables"))?);
        }
        "zip" => {
            let args = attr(xcom, "args")
                .get("v")
                .and_then(Value::as_array)
                .ok_or_else(|| SerializeError("zip xcomarg missing args".into()))?;
            let mut encoded = Vec::with_capacity(args.len());
            for arg in args {
                encoded.push(serialize_xcom_arg(arg)?);
            }
            out.insert("args".to_string(), Value::Array(encoded));
            if let Some(fill) = xcom.get("fillvalue") {
                out.insert("fillvalue".to_string(), ir_plain(fill)?);
            }
        }
        "concat" => {
            let args = attr(xcom, "args")
                .get("v")
                .and_then(Value::as_array)
                .ok_or_else(|| SerializeError("concat xcomarg missing args".into()))?;
            let mut encoded = Vec::with_capacity(args.len());
            for arg in args {
                encoded.push(serialize_xcom_arg(arg)?);
            }
            out.insert("args".to_string(), Value::Array(encoded));
        }
        other => return fail(format!("unknown xcomarg kind {other}")),
    }
    Ok(Value::Object(out))
}

fn encode_outlet_accessors(value: &Value) -> Result<Value> {
    let items = value
        .get("items")
        .and_then(Value::as_array)
        .ok_or_else(|| SerializeError("outlet_accessors missing items".into()))?;
    let mut rows = Vec::with_capacity(items.len());
    for item in items {
        let pair = item
            .as_array()
            .ok_or_else(|| SerializeError("outlet pair is not an array".into()))?;
        if pair.len() != 2 {
            return fail("outlet pair length");
        }
        let accessor_attrs = obj_attrs(&pair[1])?;
        let events = attr(accessor_attrs, "asset_alias_events");
        let events_plain = match tag(events) {
            Some("list") => events
                .get("v")
                .and_then(Value::as_array)
                .map(|list| list.iter().map(ir_plain).collect::<Result<Vec<Value>>>())
                .transpose()?
                .unwrap_or_default(),
            _ => Vec::new(),
        };
        rows.push(json!({
            "key": serialize_value(&pair[0])?,
            "value": {
                "key": serialize_value(attr(accessor_attrs, "key"))?,
                "extra": ir_plain(attr(accessor_attrs, "extra"))?,
                "asset_alias_events": events_plain,
            }
        }));
    }
    let inner = json!({
        "__type": "asset_event_accessors",
        "_dict": rows,
    });
    Ok(json!({"__type": "asset_event_accessors", "__var": inner}))
}

fn timezone_value(value: &Value) -> Result<Value> {
    match tag(value) {
        Some("timezone") => Ok(attr(
            value
                .as_object()
                .ok_or_else(|| SerializeError("bad timezone".into()))?,
            "v",
        )
        .clone()),
        None if value.is_string() || value.is_number() => Ok(value.clone()),
        _ => fail("unsupported timezone IR"),
    }
}

fn encode_interval(value: &Value) -> Result<Value> {
    match tag(value) {
        Some("timedelta") => Ok(attr(
            value
                .as_object()
                .ok_or_else(|| SerializeError("bad timedelta".into()))?,
            "v",
        )
        .clone()),
        Some("relativedelta") => Ok(attr(
            value
                .as_object()
                .ok_or_else(|| SerializeError("bad relativedelta".into()))?,
            "v",
        )
        .clone()),
        _ => fail("unsupported interval IR"),
    }
}

fn encode_run_immediately(value: &Value) -> Result<Value> {
    match tag(value) {
        Some("timedelta") => encode_interval(value),
        _ => ir_plain(value),
    }
}

fn encode_trigger(value: &Value) -> Result<Value> {
    if tag(value) != Some("trigger") {
        return fail("expected trigger IR");
    }
    let classpath = ir_plain(attr(
        value
            .as_object()
            .ok_or_else(|| SerializeError("bad trigger".into()))?,
        "classpath",
    ))?;
    let kwargs_ir = attr(
        value
            .as_object()
            .ok_or_else(|| SerializeError("bad trigger".into()))?,
        "kwargs",
    );
    let mut kwargs = Map::new();
    if let Some(entries) = kwargs_ir.get("v").and_then(Value::as_object) {
        for (key, item) in entries {
            kwargs.insert(key.clone(), serialize_value(item)?);
        }
    } else if !kwargs_ir.is_null() {
        return fail("trigger kwargs IR is not a dict");
    }
    let mut out = Map::new();
    out.insert("classpath".to_string(), classpath);
    out.insert("kwargs".to_string(), Value::Object(kwargs));
    let queue = attr(
        value
            .as_object()
            .ok_or_else(|| SerializeError("bad trigger".into()))?,
        "queue",
    );
    if !queue.is_null() {
        out.insert("queue".to_string(), ir_plain(queue)?);
    }
    Ok(Value::Object(out))
}

fn encode_asset_like(value: &Value) -> Result<Value> {
    if tag(value) != Some("object") {
        return fail("expected object IR for asset");
    }
    let cls = class_path(value).unwrap_or("");
    let attrs = obj_attrs(value)?;
    let is_asset = mro_has(value, "airflow.sdk.definitions.asset.Asset")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAsset",
        )
        || cls == "airflow.sdk.definitions.asset.Asset";
    if is_asset {
        let mut out = Map::new();
        out.insert("__type".to_string(), json!("asset"));
        for key in ["name", "uri", "group"] {
            out.insert(key.to_string(), ir_plain(attr(attrs, key))?);
        }
        out.insert("extra".to_string(), ir_plain(attr(attrs, "extra"))?);
        let watchers = attr(attrs, "watchers");
        let watcher_items = watchers
            .get("v")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if !watcher_items.is_empty() {
            let mut encoded = Vec::with_capacity(watcher_items.len());
            for watcher in &watcher_items {
                let watcher_attrs = obj_attrs(watcher)?;
                encoded.push(json!({
                    "name": ir_plain(attr(watcher_attrs, "name"))?,
                    "trigger": encode_trigger(attr(watcher_attrs, "trigger"))?,
                }));
            }
            out.insert("watchers".to_string(), Value::Array(encoded));
        }
        let access_control = attr(attrs, "access_control");
        match tag(access_control) {
            Some("dict") => {
                let plain = ir_plain(access_control)?;
                let non_empty = plain.as_object().is_some_and(|map| !map.is_empty());
                if non_empty {
                    out.insert("access_control".to_string(), plain);
                }
            }
            Some("object") => {
                let ac_attrs = obj_attrs(access_control)?;
                let producer_teams = ir_plain(attr(ac_attrs, "producer_teams"))?;
                let consumer_teams = ir_plain(attr(ac_attrs, "consumer_teams"))?;
                let allow_global = ir_plain(attr(ac_attrs, "allow_global"))?;
                let has_producers = producer_teams
                    .as_array()
                    .is_some_and(|items| !items.is_empty());
                let consumer_is_set = !consumer_teams.is_null();
                let allow_global_false = allow_global.as_bool() == Some(false);
                if has_producers || consumer_is_set || allow_global_false {
                    let mut ac = Map::new();
                    ac.insert("producer_teams".to_string(), producer_teams);
                    ac.insert("allow_global".to_string(), allow_global);
                    if consumer_is_set {
                        ac.insert("consumer_teams".to_string(), consumer_teams);
                    }
                    out.insert("access_control".to_string(), Value::Object(ac));
                }
            }
            _ => {}
        }
        return Ok(Value::Object(out));
    }
    if mro_has(value, "airflow.sdk.definitions.asset.AssetAlias")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetAlias",
        )
        || cls == "airflow.sdk.definitions.asset.AssetAlias"
    {
        return Ok(json!({
            "__type": "asset_alias",
            "name": ir_plain(attr(attrs, "name"))?,
            "group": ir_plain(attr(attrs, "group"))?,
        }));
    }
    if mro_has(value, "airflow.sdk.definitions.asset.AssetAll")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetAll",
        )
    {
        let objects = attr(attrs, "objects")
            .get("v")
            .and_then(Value::as_array)
            .ok_or_else(|| SerializeError("AssetAll missing objects".into()))?;
        let mut encoded = Vec::with_capacity(objects.len());
        for object in objects {
            encoded.push(encode_asset_like(object)?);
        }
        return Ok(json!({"__type": "asset_all", "objects": encoded}));
    }
    if mro_has(value, "airflow.sdk.definitions.asset.AssetAny")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetAny",
        )
    {
        let objects = attr(attrs, "objects")
            .get("v")
            .and_then(Value::as_array)
            .ok_or_else(|| SerializeError("AssetAny missing objects".into()))?;
        let mut encoded = Vec::with_capacity(objects.len());
        for object in objects {
            encoded.push(encode_asset_like(object)?);
        }
        return Ok(json!({"__type": "asset_any", "objects": encoded}));
    }
    if mro_has(value, "airflow.sdk.definitions.asset.AssetRef")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetRef",
        )
        || cls.ends_with(".AssetRef")
        || cls.ends_with("AssetNameRef")
        || cls.ends_with("AssetUriRef")
    {
        let mut out = Map::new();
        out.insert("__type".to_string(), json!("asset_ref"));
        for key in ["name", "uri"] {
            if let Some(item) = attrs.get(key)
                && !item.is_null()
            {
                out.insert(key.to_string(), ir_plain(item)?);
            }
        }
        return Ok(Value::Object(out));
    }
    fail(format!("unknown asset class {cls}"))
}

fn encode_priority_weight_strategy(value: &Value) -> Result<String> {
    if let Some(text) = value.as_str() {
        return Ok(text.to_string());
    }
    if tag(value) == Some("enum")
        && let Some(inner) = value.get("v").and_then(Value::as_str)
    {
        return Ok(inner.to_string());
    }
    if tag(value) == Some("weight_rule") {
        let cls = value
            .get("cls")
            .and_then(Value::as_str)
            .ok_or_else(|| SerializeError("weight_rule missing cls".into()))?;
        return Ok(match class_name(cls) {
            "_AbsolutePriorityWeightStrategy" => "absolute".to_string(),
            "_DownstreamPriorityWeightStrategy" => "downstream".to_string(),
            "_UpstreamPriorityWeightStrategy" => "upstream".to_string(),
            _ => cls.to_string(),
        });
    }
    fail("unsupported weight_rule IR")
}

fn encode_deadline_reference(value: &Value) -> Result<Value> {
    if tag(value) != Some("object") {
        return fail("expected deadline reference IR");
    }
    let cls = class_path(value).unwrap_or("");
    if let Some(opaque) = value.get("opaque") {
        let mut out = opaque
            .as_object()
            .cloned()
            .ok_or_else(|| SerializeError("deadline reference opaque is not an object".into()))?;
        out.insert("__class_path".to_string(), Value::String(cls.to_string()));
        return Ok(Value::Object(out));
    }
    let attrs = obj_attrs(value)?;
    match class_name(cls) {
        "DagRunLogicalDateDeadline" => Ok(json!({"reference_type": "DagRunLogicalDateDeadline"})),
        "DagRunQueuedAtDeadline" => Ok(json!({"reference_type": "DagRunQueuedAtDeadline"})),
        "FixedDatetimeDeadline" => {
            let datetime = attr(attrs, "_datetime");
            let timestamp = datetime
                .get("v")
                .cloned()
                .ok_or_else(|| SerializeError("FixedDatetimeDeadline missing _datetime".into()))?;
            Ok(json!({"reference_type": "FixedDatetimeDeadline", "datetime": timestamp}))
        }
        "AverageRuntimeDeadline" => Ok(json!({
            "reference_type": "AverageRuntimeDeadline",
            "max_runs": ir_plain(attr(attrs, "max_runs"))?,
            "min_runs": ir_plain(attr(attrs, "min_runs"))?,
        })),
        other => fail(format!("unknown deadline reference {other}")),
    }
}

fn serde_value(value: &Value) -> Result<Value> {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Ok(value.clone()),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(serde_value(item)?);
            }
            Ok(Value::Array(out))
        }
        Value::Object(map) => match tag(value) {
            Some("timedelta") => Ok(json!({
                "__classname__": "datetime.timedelta",
                "__version__": 2,
                "__data__": attr(map, "v").clone(),
            })),
            Some("enum") => {
                if map.get("primitive").and_then(Value::as_bool) == Some(true) {
                    serde_value(attr(map, "v"))
                } else {
                    fail("plain Enum cannot be serde-encoded")
                }
            }
            Some("dict") => {
                let entries = map
                    .get("v")
                    .and_then(Value::as_object)
                    .ok_or_else(|| SerializeError("serde dict missing v".into()))?;
                let mut out = Map::new();
                for (key, item) in entries {
                    out.insert(key.clone(), serde_value(item)?);
                }
                Ok(Value::Object(out))
            }
            Some("list") => {
                let items = map
                    .get("v")
                    .and_then(Value::as_array)
                    .ok_or_else(|| SerializeError("serde list missing v".into()))?;
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(serde_value(item)?);
                }
                Ok(Value::Array(out))
            }
            Some("object") => {
                let cls = class_path(value).unwrap_or("");
                let attrs = obj_attrs(value)?;
                if mro_has(value, "airflow.sdk.definitions.callback.AsyncCallback")
                    || mro_has(value, "airflow.sdk.definitions.callback.SyncCallback")
                    || cls.ends_with(".callback.AsyncCallback")
                    || cls.ends_with(".callback.SyncCallback")
                {
                    let is_async = mro_has(value, "airflow.sdk.definitions.callback.AsyncCallback")
                        || cls.ends_with(".callback.AsyncCallback");
                    let mut data = Map::new();
                    data.insert("path".to_string(), serde_value(attr(attrs, "path"))?);
                    data.insert("kwargs".to_string(), serde_value(attr(attrs, "kwargs"))?);
                    if is_async {
                        data.insert("queue".to_string(), serde_value(attr(attrs, "queue"))?);
                    } else {
                        data.insert(
                            "executor".to_string(),
                            serde_value(attr(attrs, "executor"))?,
                        );
                    }
                    return Ok(json!({
                        "__classname__": cls,
                        "__version__": value.get("version").cloned().unwrap_or(json!(0)),
                        "__data__": Value::Object(data),
                    }));
                }
                if cls == "airflow.sdk.definitions.deadline.VariableInterval"
                    || mro_has(value, "airflow.sdk.definitions.deadline.VariableInterval")
                {
                    let mut data = Map::new();
                    data.insert("key".to_string(), serde_value(attr(attrs, "key"))?);
                    return Ok(json!({
                        "__classname__": cls,
                        "__version__": value.get("version").cloned().unwrap_or(json!(0)),
                        "__data__": Value::Object(data),
                    }));
                }
                fail(format!("serde cannot encode object {cls}"))
            }
            Some("unknown") => fail("serde unknown IR"),
            other => fail(format!("serde cannot encode IR kind {other:?}")),
        },
    }
}

fn encode_deadline_alert(value: &Value) -> Result<Value> {
    let attrs = obj_attrs(value)?;
    Ok(json!({
        "name": ir_plain(attr(attrs, "name"))?,
        "reference": encode_deadline_reference(attr(attrs, "reference"))?,
        "interval": serde_value(attr(attrs, "interval"))?,
        "callback": serde_value(attr(attrs, "callback"))?,
    }))
}

fn encode_timetable(value: &Value) -> Result<Value> {
    if tag(value) != Some("object") {
        return fail("expected timetable IR");
    }
    let cls = class_path(value).unwrap_or("");
    if let Some(opaque) = value.get("opaque") {
        return Ok(json!({"__type": cls, "__var": opaque.clone()}));
    }
    let attrs = obj_attrs(value)?;
    let name = class_name(cls);
    let canonical = match name {
        "AssetAndTimeSchedule" => "airflow.timetables.assets.AssetAndTimeSchedule",
        "AssetOrTimeSchedule" => "airflow.timetables.assets.AssetOrTimeSchedule",
        "AssetTriggeredTimetable" => "airflow.timetables.simple.AssetTriggeredTimetable",
        "ContinuousTimetable" => "airflow.timetables.simple.ContinuousTimetable",
        "CronDataIntervalTimetable" => "airflow.timetables.interval.CronDataIntervalTimetable",
        "CronPartitionTimetable" => "airflow.timetables.trigger.CronPartitionTimetable",
        "CronTriggerTimetable" => "airflow.timetables.trigger.CronTriggerTimetable",
        "DeltaDataIntervalTimetable" => "airflow.timetables.interval.DeltaDataIntervalTimetable",
        "DeltaTriggerTimetable" => "airflow.timetables.trigger.DeltaTriggerTimetable",
        "EventsTimetable" => "airflow.timetables.events.EventsTimetable",
        "MultipleCronTriggerTimetable" => "airflow.timetables.trigger.MultipleCronTriggerTimetable",
        "NullTimetable" => "airflow.timetables.simple.NullTimetable",
        "OnceTimetable" => "airflow.timetables.simple.OnceTimetable",
        "PartitionedAssetTimetable" => "airflow.timetables.simple.PartitionedAssetTimetable",
        "PartitionedAtRuntime" => "airflow.timetables.simple.PartitionedAtRuntime",
        other => return fail(format!("unknown timetable {other}")),
    };
    let mut var = Map::new();
    match name {
        "NullTimetable" | "OnceTimetable" | "ContinuousTimetable" | "PartitionedAtRuntime" => {}
        "AssetTriggeredTimetable" => {
            var.insert(
                "asset_condition".to_string(),
                encode_asset_like(attr(attrs, "asset_condition"))?,
            );
            var.insert(
                "batch_asset_events".to_string(),
                ir_plain(attr(attrs, "batch_asset_events"))?,
            );
        }
        "EventsTimetable" => {
            let dates = attr(attrs, "event_dates")
                .get("v")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let mut encoded = Vec::with_capacity(dates.len());
            for date in &dates {
                let iso = date
                    .get("iso")
                    .or_else(|| date.get("v"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        SerializeError("EventsTimetable date has no isoformat".into())
                    })?;
                encoded.push(Value::String(iso.to_string()));
            }
            var.insert("event_dates".to_string(), Value::Array(encoded));
            var.insert(
                "restrict_to_events".to_string(),
                ir_plain(attr(attrs, "restrict_to_events"))?,
            );
            var.insert(
                "description".to_string(),
                ir_plain(attr(attrs, "description"))?,
            );
        }
        "CronDataIntervalTimetable" => {
            var.insert(
                "expression".to_string(),
                ir_plain(attr(attrs, "expression"))?,
            );
            var.insert(
                "timezone".to_string(),
                timezone_value(attr(attrs, "timezone"))?,
            );
        }
        "DeltaDataIntervalTimetable" => {
            var.insert("delta".to_string(), encode_interval(attr(attrs, "delta"))?);
        }
        "CronTriggerTimetable" => {
            var.insert(
                "expression".to_string(),
                ir_plain(attr(attrs, "expression"))?,
            );
            var.insert(
                "timezone".to_string(),
                timezone_value(attr(attrs, "timezone"))?,
            );
            var.insert(
                "interval".to_string(),
                encode_interval(attr(attrs, "interval"))?,
            );
            var.insert(
                "run_immediately".to_string(),
                encode_run_immediately(attr(attrs, "run_immediately"))?,
            );
        }
        "CronPartitionTimetable" => {
            var.insert(
                "expression".to_string(),
                ir_plain(attr(attrs, "expression"))?,
            );
            var.insert(
                "timezone".to_string(),
                timezone_value(attr(attrs, "timezone"))?,
            );
            var.insert(
                "run_immediately".to_string(),
                encode_run_immediately(attr(attrs, "run_immediately"))?,
            );
            var.insert(
                "run_offset".to_string(),
                ir_plain(attr(attrs, "run_offset"))?,
            );
            var.insert(
                "key_format".to_string(),
                ir_plain(attr(attrs, "key_format"))?,
            );
        }
        "DeltaTriggerTimetable" => {
            var.insert("delta".to_string(), encode_interval(attr(attrs, "delta"))?);
            var.insert(
                "interval".to_string(),
                encode_interval(attr(attrs, "interval"))?,
            );
        }
        "MultipleCronTriggerTimetable" => {
            let timetables = attr(attrs, "timetables")
                .get("v")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let first = timetables.first().ok_or_else(|| {
                SerializeError("MultipleCronTriggerTimetable has no timetables".into())
            })?;
            let mut expressions = Vec::with_capacity(timetables.len());
            for item in &timetables {
                let item_attrs = obj_attrs(item)?;
                expressions.push(ir_plain(attr(item_attrs, "expression"))?);
            }
            let first_attrs = obj_attrs(first)?;
            var.insert("expressions".to_string(), Value::Array(expressions));
            var.insert(
                "timezone".to_string(),
                timezone_value(attr(first_attrs, "timezone"))?,
            );
            var.insert(
                "interval".to_string(),
                encode_interval(attr(first_attrs, "interval"))?,
            );
            var.insert(
                "run_immediately".to_string(),
                encode_run_immediately(attr(first_attrs, "run_immediately"))?,
            );
        }
        "AssetAndTimeSchedule" => {
            var.insert(
                "asset_condition".to_string(),
                encode_asset_like(attr(attrs, "asset_condition"))?,
            );
            var.insert(
                "timetable".to_string(),
                encode_timetable(attr(attrs, "timetable"))?,
            );
        }
        "AssetOrTimeSchedule" => {
            var.insert(
                "asset_condition".to_string(),
                encode_asset_like(attr(attrs, "asset_condition"))?,
            );
            var.insert(
                "timetable".to_string(),
                encode_timetable(attr(attrs, "timetable"))?,
            );
            var.insert(
                "batch_asset_events".to_string(),
                ir_plain(attr(attrs, "batch_asset_events"))?,
            );
        }
        "PartitionedAssetTimetable" => {
            var.insert(
                "asset_condition".to_string(),
                encode_asset_like(attr(attrs, "asset_condition"))?,
            );
            var.insert(
                "batch_asset_events".to_string(),
                ir_plain(attr(attrs, "batch_asset_events"))?,
            );
            var.insert(
                "default_partition_mapper".to_string(),
                encode_partition_mapper(attr(attrs, "default_partition_mapper"))?,
            );
            let config = attr(attrs, "partition_mapper_config")
                .get("v")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let mut pairs = Vec::with_capacity(config.len());
            for pair in &config {
                let pair = pair
                    .as_array()
                    .ok_or_else(|| SerializeError("partition_mapper_config pair".into()))?;
                if pair.len() != 2 {
                    return fail("partition_mapper_config pair length");
                }
                pairs.push(json!([
                    encode_asset_like(&pair[0])?,
                    encode_partition_mapper(&pair[1])?,
                ]));
            }
            var.insert("partition_mapper_config".to_string(), Value::Array(pairs));
        }
        _ => unreachable!(),
    }
    Ok(json!({"__type": canonical, "__var": Value::Object(var)}))
}

fn max_downstream_keys(attrs: &Map<String, Value>, out: &mut Map<String, Value>) -> Result<()> {
    let value = attr(attrs, "max_downstream_keys");
    if !value.is_null() {
        out.insert("max_downstream_keys".to_string(), ir_plain(value)?);
    }
    Ok(())
}

fn encode_partition_mapper(value: &Value) -> Result<Value> {
    if tag(value) != Some("object") {
        return fail("expected partition mapper IR");
    }
    let cls = class_path(value).unwrap_or("");
    if let Some(opaque) = value.get("opaque") {
        return Ok(json!({"__type": cls, "__var": opaque.clone()}));
    }
    let attrs = obj_attrs(value)?;
    let name = class_name(cls);
    let canonical = match name {
        "AllowedKeyMapper" => "airflow.partition_mappers.allowed_key.AllowedKeyMapper",
        "ChainMapper" => "airflow.partition_mappers.chain.ChainMapper",
        "FanOutMapper" => "airflow.partition_mappers.temporal.FanOutMapper",
        "FixedKeyMapper" => "airflow.partition_mappers.fixed_key.FixedKeyMapper",
        "IdentityMapper" => "airflow.partition_mappers.identity.IdentityMapper",
        "ProductMapper" => "airflow.partition_mappers.product.ProductMapper",
        "RollupMapper" => "airflow.partition_mappers.base.RollupMapper",
        "StartOfDayMapper" => "airflow.partition_mappers.temporal.StartOfDayMapper",
        "StartOfHourMapper" => "airflow.partition_mappers.temporal.StartOfHourMapper",
        "StartOfMonthMapper" => "airflow.partition_mappers.temporal.StartOfMonthMapper",
        "StartOfQuarterMapper" => "airflow.partition_mappers.temporal.StartOfQuarterMapper",
        "StartOfWeekMapper" => "airflow.partition_mappers.temporal.StartOfWeekMapper",
        "StartOfYearMapper" => "airflow.partition_mappers.temporal.StartOfYearMapper",
        other => return fail(format!("unknown partition mapper {other}")),
    };
    let mut var = Map::new();
    match name {
        "ChainMapper" => {
            let mappers = attr(attrs, "mappers")
                .get("v")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let mut encoded = Vec::with_capacity(mappers.len());
            for mapper in &mappers {
                encoded.push(encode_partition_mapper(mapper)?);
            }
            var.insert("mappers".to_string(), Value::Array(encoded));
            max_downstream_keys(attrs, &mut var)?;
        }
        "IdentityMapper" => max_downstream_keys(attrs, &mut var)?,
        "FixedKeyMapper" => {
            var.insert(
                "downstream_key".to_string(),
                ir_plain(attr(attrs, "downstream_key"))?,
            );
            max_downstream_keys(attrs, &mut var)?;
        }
        "StartOfDayMapper"
        | "StartOfHourMapper"
        | "StartOfMonthMapper"
        | "StartOfQuarterMapper"
        | "StartOfWeekMapper"
        | "StartOfYearMapper" => {
            let tz = match attrs.get("_timezone") {
                Some(value) => value,
                None => attr(attrs, "timezone"),
            };
            var.insert("timezone".to_string(), timezone_value(tz)?);
            var.insert(
                "input_format".to_string(),
                ir_plain(attr(attrs, "input_format"))?,
            );
            var.insert(
                "output_format".to_string(),
                ir_plain(attr(attrs, "output_format"))?,
            );
            max_downstream_keys(attrs, &mut var)?;
        }
        "ProductMapper" => {
            var.insert("delimiter".to_string(), ir_plain(attr(attrs, "delimiter"))?);
            let mappers = attr(attrs, "mappers")
                .get("v")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let mut encoded = Vec::with_capacity(mappers.len());
            for mapper in &mappers {
                encoded.push(encode_partition_mapper(mapper)?);
            }
            var.insert("mappers".to_string(), Value::Array(encoded));
            max_downstream_keys(attrs, &mut var)?;
        }
        "AllowedKeyMapper" => {
            var.insert(
                "allowed_keys".to_string(),
                ir_plain(attr(attrs, "allowed_keys"))?,
            );
            max_downstream_keys(attrs, &mut var)?;
        }
        "RollupMapper" => {
            var.insert(
                "upstream_mapper".to_string(),
                encode_partition_mapper(attr(attrs, "upstream_mapper"))?,
            );
            var.insert("window".to_string(), encode_window(attr(attrs, "window"))?);
            var.insert(
                "wait_policy".to_string(),
                encode_wait_policy(attr(attrs, "wait_policy"))?,
            );
            max_downstream_keys(attrs, &mut var)?;
        }
        "FanOutMapper" => {
            var.insert(
                "upstream_mapper".to_string(),
                encode_partition_mapper(attr(attrs, "upstream_mapper"))?,
            );
            var.insert("window".to_string(), encode_window(attr(attrs, "window"))?);
            var.insert(
                "downstream_mapper".to_string(),
                encode_partition_mapper(attr(attrs, "downstream_mapper"))?,
            );
            max_downstream_keys(attrs, &mut var)?;
        }
        _ => unreachable!(),
    }
    Ok(json!({"__type": canonical, "__var": Value::Object(var)}))
}

fn encode_window(value: &Value) -> Result<Value> {
    if tag(value) != Some("object") {
        return fail("expected window IR");
    }
    let cls = class_path(value).unwrap_or("");
    if let Some(opaque) = value.get("opaque") {
        return Ok(json!({"__type": cls, "__var": opaque.clone()}));
    }
    let attrs = obj_attrs(value)?;
    let name = class_name(cls);
    let canonical = match name {
        "DayWindow" => "airflow.partition_mappers.window.DayWindow",
        "HourWindow" => "airflow.partition_mappers.window.HourWindow",
        "MonthWindow" => "airflow.partition_mappers.window.MonthWindow",
        "QuarterWindow" => "airflow.partition_mappers.window.QuarterWindow",
        "SegmentWindow" => "airflow.partition_mappers.window.SegmentWindow",
        "WeekWindow" => "airflow.partition_mappers.window.WeekWindow",
        "YearWindow" => "airflow.partition_mappers.window.YearWindow",
        other => return fail(format!("unknown window {other}")),
    };
    let var = if name == "SegmentWindow" {
        let segments = attr(attrs, "_segments");
        let mut values = Vec::new();
        if let Some(items) = segments.get("v").and_then(Value::as_array) {
            for item in items {
                values.push(ir_plain(item)?);
            }
        }
        values.sort_by(|a, b| a.as_str().unwrap_or("").cmp(b.as_str().unwrap_or("")));
        json!({"segments": values})
    } else {
        let direction = attr(attrs, "direction");
        let direction = match tag(direction) {
            Some("enum") => attr(
                direction
                    .as_object()
                    .ok_or_else(|| SerializeError("bad direction".into()))?,
                "v",
            )
            .clone(),
            _ => ir_plain(direction)?,
        };
        json!({"direction": direction})
    };
    Ok(json!({"__type": canonical, "__var": var}))
}

fn encode_wait_policy(value: &Value) -> Result<Value> {
    if tag(value) != Some("object") {
        return fail("expected wait policy IR");
    }
    let cls = class_path(value).unwrap_or("");
    if let Some(opaque) = value.get("opaque") {
        return Ok(json!({"__type": cls, "__var": opaque.clone()}));
    }
    let attrs = obj_attrs(value)?;
    let name = class_name(cls);
    let canonical = match name {
        "WaitForAll" => "airflow.partition_mappers.wait_policy.WaitForAll",
        "MinimumCount" => "airflow.partition_mappers.wait_policy.MinimumCount",
        other => return fail(format!("unknown wait policy {other}")),
    };
    let var = if name == "MinimumCount" {
        json!({"n": ir_plain(attr(attrs, "n"))?})
    } else {
        json!({})
    };
    Ok(json!({"__type": canonical, "__var": var}))
}

fn encode_start_trigger_args(value: &Value) -> Result<Value> {
    if tag(value) != Some("object") {
        return fail("expected StartTriggerArgs IR");
    }
    let attrs = obj_attrs(value)?;
    let kwargs = |key: &str| -> Result<Value> {
        let raw = attr(attrs, key);
        if raw.is_null() {
            Ok(Value::Null)
        } else {
            serialize_value(raw)
        }
    };
    let timeout = attr(attrs, "timeout");
    let timeout = match tag(timeout) {
        Some("timedelta") => {
            let seconds = timeout.get("v").and_then(Value::as_f64).unwrap_or(0.0);
            if seconds == 0.0 {
                Value::Null
            } else {
                json!(seconds)
            }
        }
        _ if timeout.is_null() => Value::Null,
        _ => return fail("StartTriggerArgs timeout is not a timedelta"),
    };
    Ok(json!({
        "__type": "START_TRIGGER_ARGS",
        "trigger_cls": ir_plain(attr(attrs, "trigger_cls"))?,
        "trigger_kwargs": kwargs("trigger_kwargs")?,
        "next_method": ir_plain(attr(attrs, "next_method"))?,
        "next_kwargs": kwargs("next_kwargs")?,
        "timeout": timeout,
    }))
}

fn serialize_task_group(value: &Value) -> Result<Value> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    if tag(value) != Some("taskgroup") {
        return fail("expected taskgroup IR");
    }
    let attrs = obj_attrs(value)?;
    let mut out = Map::new();
    out.insert("_group_id".to_string(), ir_plain(attr(attrs, "_group_id"))?);
    out.insert(
        "group_display_name".to_string(),
        ir_plain(attr(attrs, "group_display_name"))?,
    );
    out.insert(
        "prefix_group_id".to_string(),
        ir_plain(attr(attrs, "prefix_group_id"))?,
    );
    out.insert("tooltip".to_string(), ir_plain(attr(attrs, "tooltip"))?);
    out.insert("ui_color".to_string(), ir_plain(attr(attrs, "ui_color"))?);
    out.insert(
        "ui_fgcolor".to_string(),
        ir_plain(attr(attrs, "ui_fgcolor"))?,
    );
    let mut children = Map::new();
    let child_items = value
        .get("children")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for item in &child_items {
        let pair = item
            .as_array()
            .ok_or_else(|| SerializeError("taskgroup child is not a pair".into()))?;
        if pair.len() != 2 {
            return fail("taskgroup child pair length");
        }
        let label = pair[0]
            .as_str()
            .ok_or_else(|| SerializeError("taskgroup child label".into()))?;
        let node = &pair[1];
        let encoded = match tag(node) {
            Some("taskgroup") => {
                let inner = node.get("v").unwrap_or(&NULL_IR);
                json!(["taskgroup", serialize_task_group(inner)?])
            }
            Some("node") => ir_plain(node.get("v").unwrap_or(&NULL_IR))?,
            _ => return fail("unknown taskgroup child node"),
        };
        children.insert(label.to_string(), encoded);
    }
    out.insert("children".to_string(), Value::Object(children));
    let sorted_ids = |key: &str| -> Result<Value> {
        let raw = attr(attrs, key);
        let mut items = Vec::new();
        if let Some(list) = raw.get("v").and_then(Value::as_array) {
            for item in list {
                items.push(ir_plain(item)?);
            }
        }
        sort_python(&mut items);
        Ok(Value::Array(items))
    };
    out.insert(
        "upstream_group_ids".to_string(),
        sorted_ids("upstream_group_ids")?,
    );
    out.insert(
        "downstream_group_ids".to_string(),
        sorted_ids("downstream_group_ids")?,
    );
    out.insert(
        "upstream_task_ids".to_string(),
        sorted_ids("upstream_task_ids")?,
    );
    out.insert(
        "downstream_task_ids".to_string(),
        sorted_ids("downstream_task_ids")?,
    );
    let doc_md = attr(attrs, "doc_md");
    if !doc_md.is_null() {
        out.insert("doc_md".to_string(), ir_plain(doc_md)?);
    }
    if mro_has(
        value,
        "airflow.sdk.definitions._internal.loop.LoopTaskGroup",
    ) || mro_has(
        value,
        "airflow.serialization.definitions.taskgroup.SerializedLoopTaskGroup",
    ) {
        out.insert(
            "loop".to_string(),
            json!({
                "max_iterations": ir_plain(attr(attrs, "max_iterations"))?,
                "has_until": ir_plain(attr(attrs, "has_until"))?,
                "terminal_task_id": ir_plain(attr(attrs, "terminal_task_id"))?,
                "gate_task_id": ir_plain(attr(attrs, "gate_task_id"))?,
            }),
        );
    }
    if mro_has(value, "airflow.sdk.definitions.taskgroup.MappedTaskGroup")
        || mro_has(
            value,
            "airflow.serialization.definitions.taskgroup.SerializedMappedTaskGroup",
        )
    {
        out.insert(
            "expand_input".to_string(),
            encode_expand_input(attr(attrs, "_expand_input"))?,
        );
        out.insert("is_mapped".to_string(), Value::Bool(true));
    }
    Ok(Value::Object(out))
}

fn task_display_name(attrs: &Map<String, Value>) -> String {
    if let Some(text) = attr(attrs, "task_display_name").as_str()
        && !text.is_empty()
    {
        return text.to_string();
    }
    let display = attr(attrs, "_task_display_name");
    if let Some(text) = display.as_str()
        && !text.is_empty()
    {
        return text.to_string();
    }
    if tag(display) == Some("enum")
        && let Some(text) = display.get("v").and_then(Value::as_str)
        && !text.is_empty()
    {
        return text.to_string();
    }
    attr(attrs, "task_id").as_str().unwrap_or("").to_string()
}

fn ir_dict_get<'a>(value: &'a Value, key: &str) -> &'a Value {
    value
        .get("v")
        .and_then(Value::as_object)
        .and_then(|map| map.get(key))
        .unwrap_or(&NULL_IR)
}

fn asset_unique_key_id(name: &str, uri: &str) -> String {
    airflow_daghash::python_json(&json!({"name": name, "uri": uri}))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Dependency {
    source: String,
    target: String,
    label: String,
    dependency_type: String,
    dependency_id: String,
}

impl Dependency {
    fn to_value(&self) -> Value {
        json!({
            "source": self.source,
            "target": self.target,
            "label": self.label,
            "dependency_type": self.dependency_type,
            "dependency_id": self.dependency_id,
        })
    }
}

fn asset_condition_dependencies(
    value: &Value,
    source: &str,
    target: &str,
    out: &mut Vec<Dependency>,
) -> Result<()> {
    if tag(value) != Some("object") {
        return fail("expected asset condition object IR");
    }
    let cls = class_path(value).unwrap_or("");
    let attrs = obj_attrs(value)?;
    if mro_has(value, "airflow.sdk.definitions.asset.Asset")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAsset",
        )
        || cls == "airflow.sdk.definitions.asset.Asset"
    {
        let name = attr(attrs, "name").as_str().unwrap_or("");
        let uri = attr(attrs, "uri").as_str().unwrap_or("");
        out.push(Dependency {
            source: if source.is_empty() {
                "asset".to_string()
            } else {
                source.to_string()
            },
            target: if target.is_empty() {
                "asset".to_string()
            } else {
                target.to_string()
            },
            label: name.to_string(),
            dependency_type: "asset".to_string(),
            dependency_id: asset_unique_key_id(name, uri),
        });
        return Ok(());
    }
    if mro_has(value, "airflow.sdk.definitions.asset.AssetAlias")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetAlias",
        )
        || cls == "airflow.sdk.definitions.asset.AssetAlias"
    {
        let name = attr(attrs, "name").as_str().unwrap_or("");
        out.push(Dependency {
            source: if source.is_empty() {
                "asset-alias".to_string()
            } else {
                source.to_string()
            },
            target: if target.is_empty() {
                "asset-alias".to_string()
            } else {
                target.to_string()
            },
            label: name.to_string(),
            dependency_type: "asset-alias".to_string(),
            dependency_id: name.to_string(),
        });
        return Ok(());
    }
    if mro_has(value, "airflow.sdk.definitions.asset.AssetRef")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetRef",
        )
        || cls.ends_with(".AssetRef")
        || cls.ends_with("AssetNameRef")
        || cls.ends_with("AssetUriRef")
    {
        let dependency_type = match cls.rsplit('.').next().unwrap_or("") {
            "AssetNameRef" => "asset-name-ref".to_string(),
            "AssetUriRef" => "asset-uri-ref".to_string(),
            _ => attrs
                .get("dependency_type")
                .and_then(Value::as_str)
                .unwrap_or("asset-name-ref")
                .to_string(),
        };
        let dependency_id = if let Some(name) = attrs.get("name").and_then(Value::as_str) {
            name.to_string()
        } else {
            attrs
                .get("uri")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string()
        };
        out.push(Dependency {
            source: if source.is_empty() {
                dependency_type.clone()
            } else {
                source.to_string()
            },
            target: if target.is_empty() {
                dependency_type.clone()
            } else {
                target.to_string()
            },
            label: dependency_id.clone(),
            dependency_type,
            dependency_id,
        });
        return Ok(());
    }
    if mro_has(value, "airflow.sdk.definitions.asset.AssetAll")
        || mro_has(value, "airflow.sdk.definitions.asset.AssetAny")
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetAll",
        )
        || mro_has(
            value,
            "airflow.serialization.definitions.assets.SerializedAssetAny",
        )
    {
        let objects = attr(attrs, "objects")
            .get("v")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for object in &objects {
            asset_condition_dependencies(object, source, target, out)?;
        }
        return Ok(());
    }
    fail(format!("unknown asset condition class {cls}"))
}

fn timetable_asset_condition(value: &Value) -> Option<&Value> {
    if tag(value) != Some("object") {
        return None;
    }
    let attrs = value.get("attrs").and_then(Value::as_object)?;
    let name = class_name(class_path(value)?);
    match name {
        "AssetTriggeredTimetable"
        | "PartitionedAssetTimetable"
        | "AssetAndTimeSchedule"
        | "AssetOrTimeSchedule" => attrs.get("asset_condition"),
        _ => None,
    }
}

fn detect_dependencies(
    dag_id: &str,
    dag_attrs: &Map<String, Value>,
    tasks: &[Value],
) -> Result<Vec<Value>> {
    let mut deps = Vec::new();
    for task in tasks {
        let attrs = obj_attrs(task)?;
        let task_id = attr(attrs, "task_id").as_str().unwrap_or("");
        let display = task_display_name(attrs);
        let mapped = attr(attrs, "is_mapped").as_bool() == Some(true);
        let operator_class = attr(attrs, "operator_class")
            .get("cls")
            .and_then(Value::as_str);
        let is_subclass = |base: &str| -> bool {
            let mro = attr(attrs, "operator_class")
                .get("mro")
                .and_then(Value::as_array);
            mro.is_some_and(|items| items.iter().any(|item| item.as_str() == Some(base)))
        };
        let trigger_op =
            "airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator";
        let sensor_op = "airflow.providers.standard.sensors.external_task.ExternalTaskSensor";
        if (!mapped && mro_has(task, trigger_op))
            || (mapped && (operator_class == Some(trigger_op) || is_subclass(trigger_op)))
        {
            let target = if mapped {
                ir_dict_get(attr(attrs, "partial_kwargs"), "trigger_dag_id")
            } else {
                attr(attrs, "trigger_dag_id")
            };
            if let Some(target) = target.as_str() {
                deps.push(Dependency {
                    source: dag_id.to_string(),
                    target: target.to_string(),
                    label: display,
                    dependency_type: "trigger".to_string(),
                    dependency_id: task_id.to_string(),
                });
            }
        } else if (!mapped && mro_has(task, sensor_op))
            || (mapped && (operator_class == Some(sensor_op) || is_subclass(sensor_op)))
        {
            let source = if mapped {
                ir_dict_get(attr(attrs, "partial_kwargs"), "external_dag_id")
            } else {
                attr(attrs, "external_dag_id")
            };
            if let Some(source) = source.as_str() {
                deps.push(Dependency {
                    source: source.to_string(),
                    target: dag_id.to_string(),
                    label: display,
                    dependency_type: "sensor".to_string(),
                    dependency_id: task_id.to_string(),
                });
            }
        }
        let outlets = attr(attrs, "outlets");
        let outlet_items = outlets
            .get("v")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for outlet in &outlet_items {
            if tag(outlet) != Some("object") {
                continue;
            }
            let cls = class_path(outlet).unwrap_or("");
            let outlet_attrs = obj_attrs(outlet)?;
            if mro_has(outlet, "airflow.sdk.definitions.asset.Asset")
                || mro_has(
                    outlet,
                    "airflow.serialization.definitions.assets.SerializedAsset",
                )
                || cls == "airflow.sdk.definitions.asset.Asset"
            {
                let name = attr(outlet_attrs, "name").as_str().unwrap_or("");
                let uri = attr(outlet_attrs, "uri").as_str().unwrap_or("");
                deps.push(Dependency {
                    source: dag_id.to_string(),
                    target: "asset".to_string(),
                    label: name.to_string(),
                    dependency_type: "asset".to_string(),
                    dependency_id: asset_unique_key_id(name, uri),
                });
            } else if mro_has(outlet, "airflow.sdk.definitions.asset.AssetAlias")
                || mro_has(
                    outlet,
                    "airflow.serialization.definitions.assets.SerializedAssetAlias",
                )
                || cls == "airflow.sdk.definitions.asset.AssetAlias"
            {
                let name = attr(outlet_attrs, "name").as_str().unwrap_or("");
                deps.push(Dependency {
                    source: dag_id.to_string(),
                    target: "asset-alias".to_string(),
                    label: name.to_string(),
                    dependency_type: "asset-alias".to_string(),
                    dependency_id: name.to_string(),
                });
            }
        }
    }
    let timetable = attr(dag_attrs, "timetable");
    if let Some(condition) = timetable_asset_condition(timetable) {
        asset_condition_dependencies(condition, "", dag_id, &mut deps)?;
    }
    deps.sort();
    Ok(deps.into_iter().map(|dep| dep.to_value()).collect())
}

fn serialize_operator(task: &Value, dag_attrs: &Map<String, Value>) -> Result<Value> {
    if tag(task) != Some("operator") {
        return fail("expected operator IR");
    }
    let attrs = obj_attrs(task)?;
    let mapped = attr(attrs, "is_mapped").as_bool() == Some(true)
        || mro_has(
            task,
            "airflow.sdk.definitions.mappedoperator.MappedOperator",
        );
    let mut fields: Vec<&str> = if mapped {
        MAPPED_FIELDS.to_vec()
    } else {
        OP_FIELDS.to_vec()
    };
    if mro_has(task, "airflow.sdk.bases.sensor.BaseSensorOperator") {
        fields.extend_from_slice(SENSOR_FIELDS);
    }
    if mro_has(
        task,
        "airflow.providers.standard.sensors.external_task.ExternalTaskMarker",
    ) {
        fields.extend_from_slice(EXTERNAL_MARKER_FIELDS);
    }
    let mut out = Map::new();
    let resolved_needs_expansion = attr(attrs, "_needs_expansion_resolved");
    for key in fields {
        if key == "params" || key == "start_trigger_args" {
            continue;
        }
        let value = if key == "_needs_expansion" && !mapped {
            resolved_needs_expansion
        } else {
            attr(attrs, key)
        };
        if op_is_excluded(key, value, dag_attrs) {
            continue;
        }
        if key == "weight_rule" {
            if !value.is_null() {
                let encoded = encode_priority_weight_strategy(value)?;
                let default = schema()
                    .op_defaults
                    .get("weight_rule")
                    .cloned()
                    .unwrap_or(Value::Null);
                if default != Value::String(encoded.clone()) {
                    out.insert(key.to_string(), Value::String(encoded));
                }
            }
            continue;
        }
        if key == "_operator_name" {
            let task_type = attr(attrs, "task_type").as_str().unwrap_or("");
            if value.as_str() != Some(task_type) {
                out.insert(key.to_string(), serialize_value(value)?);
            }
            continue;
        }
        if OP_DECORATED_FIELDS.contains(&key) {
            out.insert(key.to_string(), serialize_value(value)?);
            continue;
        }
        let encoded = unwrap_typed(serialize_value(value)?);
        out.insert(key.to_string(), encoded);
    }
    if !is_truthy(attr(attrs, "email")) {
        out.remove("email_on_failure");
        out.remove("email_on_retry");
    }
    if is_truthy(attr(attrs, "python_callable")) {
        let callable = attr(attrs, "python_callable");
        let short = callable
            .get("short")
            .and_then(Value::as_str)
            .ok_or_else(|| SerializeError("python_callable has no short name".into()))?;
        out.insert(
            "python_callable_name".to_string(),
            Value::String(short.to_string()),
        );
    }
    let cls = class_path(task).unwrap_or("");
    let task_type = match attr(attrs, "task_type").as_str() {
        Some(text) => text.to_string(),
        None => class_name(cls).to_string(),
    };
    out.insert("task_type".to_string(), Value::String(task_type.clone()));
    let task_module = match attr(attrs, "_task_module").as_str() {
        Some(text) => text.to_string(),
        None => match task.get("module").and_then(Value::as_str) {
            Some(module) => module.to_string(),
            None => class_module(cls).to_string(),
        },
    };
    out.insert("_task_module".to_string(), Value::String(task_module));
    let operator_name = attr(attrs, "operator_name").as_str().unwrap_or(&task_type);
    if operator_name != task_type {
        out.insert(
            "_operator_name".to_string(),
            Value::String(operator_name.to_string()),
        );
    }
    if attr(attrs, "inherits_from_empty_operator").as_bool() == Some(true) {
        out.insert("_is_empty".to_string(), Value::Bool(true));
    }
    if attr(attrs, "inherits_from_skipmixin").as_bool() == Some(true) {
        out.insert("_can_skip_downstream".to_string(), Value::Bool(true));
    }
    if is_truthy(attr(attrs, "is_stub")) {
        out.insert("is_stub".to_string(), Value::Bool(true));
        if !mapped {
            let bindings = attr(attrs, "arg_bindings");
            if !bindings.is_null() {
                let plain = ir_plain(bindings)?;
                if is_truthy(&plain) {
                    out.insert("_arg_bindings".to_string(), plain);
                }
            }
        }
    }
    let start_trigger = attr(attrs, "start_trigger_args");
    if !start_trigger.is_null() && is_truthy(start_trigger) {
        out.insert(
            "start_trigger_args".to_string(),
            encode_start_trigger_args(start_trigger)?,
        );
    }
    let links = attr(attrs, "operator_extra_links");
    if let Some(items) = links.get("v").and_then(Value::as_array)
        && !items.is_empty()
    {
        let mut encoded = Map::new();
        for link in items {
            let name = ir_plain(attr(link.as_object().unwrap_or(&Map::new()), "name"))?;
            let xcom_key = ir_plain(attr(link.as_object().unwrap_or(&Map::new()), "xcom_key"))?;
            if let Some(name) = name.as_str() {
                encoded.insert(name.to_string(), xcom_key);
            } else {
                return fail("operator extra link has no name");
            }
        }
        out.insert("_operator_extra_links".to_string(), Value::Object(encoded));
    }
    let template_fields = attr(attrs, "template_fields");
    let template_names = template_fields
        .get("v")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let rendered = task
        .get("template_rendered")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let template_raw = task
        .get("template_raw")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for field in &template_names {
        let name = field
            .as_str()
            .ok_or_else(|| SerializeError("template field name is not a string".into()))?;
        if FORBIDDEN_TEMPLATE_FIELDS.contains(&name) {
            return fail(format!("forbidden template field {name}"));
        }
        let raw_value = template_raw.get(name).unwrap_or(&NULL_IR);
        let value = if raw_value.is_null() {
            attr(attrs, name)
        } else {
            raw_value
        };
        if op_is_excluded(name, value, dag_attrs) {
            continue;
        }
        let rendered_value = rendered
            .get(name)
            .cloned()
            .ok_or_else(|| SerializeError(format!("template field {name} was not rendered")))?;
        out.insert(name.to_string(), rendered_value);
    }
    let params = attr(attrs, "params");
    if is_truthy(params) {
        out.insert("params".to_string(), serialize_params_list(params)?);
    }
    if mapped {
        let attr_name = attr(attrs, "_expand_input_attr")
            .as_str()
            .ok_or_else(|| SerializeError("mapped operator has no _expand_input_attr".into()))?;
        let expansion = attr(attrs, "_specified_expand_input");
        if expansion.is_null() {
            return fail("mapped operator has no specified expand input");
        }
        out.insert(attr_name.to_string(), encode_expand_input(expansion)?);
        let partial = attr(attrs, "partial_kwargs");
        if let Some(entries) = partial.get("v").and_then(Value::as_object)
            && !entries.is_empty()
        {
            let mut partial_out = Map::new();
            for (key, value) in entries {
                if op_is_excluded(key, value, dag_attrs) {
                    continue;
                }
                if HAS_FLAG_FIELDS.contains(&key.as_str()) {
                    if is_truthy(value) {
                        partial_out.insert(format!("has_{key}"), Value::Bool(true));
                    }
                    continue;
                }
                partial_out.insert(key.clone(), serialize_value(value)?);
            }
            if let Some(callable) = entries.get("python_callable")
                && is_truthy(callable)
            {
                let short = callable
                    .get("short")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        SerializeError("partial python_callable has no short name".into())
                    })?;
                partial_out.insert(
                    "python_callable_name".to_string(),
                    Value::String(short.to_string()),
                );
                partial_out.remove("python_callable");
            }
            out.insert("partial_kwargs".to_string(), Value::Object(partial_out));
        }
        out.insert("_is_mapped".to_string(), Value::Bool(true));
    }
    Ok(Value::Object(out))
}

fn serialize_dag_document(ir: &Value) -> Result<Value> {
    if tag(ir) != Some("dag") {
        return fail("expected dag IR");
    }
    let attrs = obj_attrs(ir)?;
    let dag_id = attr(attrs, "dag_id").as_str().unwrap_or("");
    let mut dag = Map::new();
    for key in DAG_FIELDS {
        if matches!(
            *key,
            "task_group" | "deadline" | "allowed_run_types" | "edge_info"
        ) {
            continue;
        }
        let value = attr(attrs, key);
        if dag_is_excluded(key, value, attrs) {
            continue;
        }
        if *key == "timetable" && !value.is_null() {
            dag.insert(key.to_string(), encode_timetable(value)?);
            continue;
        }
        if DAG_DECORATED_FIELDS.contains(key) {
            dag.insert(key.to_string(), serialize_value(value)?);
            continue;
        }
        let encoded = unwrap_typed(serialize_value(value)?);
        dag.insert(key.to_string(), encoded);
    }
    dag.insert(
        "_processor_dags_folder".to_string(),
        ir.get("dags_folder").cloned().unwrap_or(Value::Null),
    );
    let tasks_ir = ir
        .get("tasks")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut tasks = Vec::with_capacity(tasks_ir.len());
    for task in &tasks_ir {
        tasks.push(json!({
            "__type": "operator",
            "__var": serialize_operator(task, attrs)?,
        }));
    }
    dag.insert("tasks".to_string(), Value::Array(tasks));
    dag.insert(
        "dag_dependencies".to_string(),
        Value::Array(detect_dependencies(dag_id, attrs, &tasks_ir)?),
    );
    dag.insert(
        "task_group".to_string(),
        serialize_task_group(ir.get("task_group").unwrap_or(&NULL_IR))?,
    );
    let deadline = attr(attrs, "deadline");
    let deadline_value = if deadline.is_null() {
        Value::Null
    } else {
        let alerts: Vec<Value> = match tag(deadline) {
            Some("list") => deadline
                .get("v")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
            _ => vec![deadline.clone()],
        };
        if alerts.is_empty() {
            Value::Null
        } else {
            let mut encoded = Vec::with_capacity(alerts.len());
            for alert in &alerts {
                encoded.push(encode_deadline_alert(alert)?);
            }
            Value::Array(encoded)
        }
    };
    dag.insert("deadline".to_string(), deadline_value);
    let allowed = attr(attrs, "allowed_run_types");
    let allowed_value = if allowed.is_null() {
        Value::Null
    } else {
        let items = allowed
            .get("v")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut values = Vec::new();
        for item in &items {
            let raw = match tag(item) {
                Some("enum") => attr(
                    item.as_object()
                        .ok_or_else(|| SerializeError("bad enum".into()))?,
                    "v",
                )
                .clone(),
                _ => ir_plain(item)?,
            };
            values.push(raw);
        }
        if values.is_empty() {
            Value::Null
        } else {
            values.sort_by(|a, b| a.as_str().unwrap_or("").cmp(b.as_str().unwrap_or("")));
            Value::Array(values)
        }
    };
    dag.insert("allowed_run_types".to_string(), allowed_value);
    dag.insert("edge_info".to_string(), ir_plain(attr(attrs, "edge_info"))?);
    dag.insert(
        "params".to_string(),
        serialize_params_list(attr(attrs, "params"))?,
    );
    for field in ["has_on_success_callback", "has_on_failure_callback"] {
        if attr(attrs, field).as_bool() == Some(true) {
            dag.insert(field.to_string(), Value::Bool(true));
        }
    }
    if let Some(Value::Object(wrapper)) = dag.get_mut("default_args")
        && let Some(Value::Object(default_args)) = wrapper.get_mut("__var")
    {
        let keys: Vec<String> = default_args.keys().cloned().collect();
        for key in keys {
            if HAS_FLAG_FIELDS.contains(&key.as_str()) {
                let flag = default_args.remove(&key);
                if flag.as_ref().is_some_and(is_truthy) {
                    default_args.insert(format!("has_{key}"), Value::Bool(true));
                }
            }
        }
    }
    Ok(json!({"__version": 3, "dag": Value::Object(dag)}))
}

/// Build the 3.4.1 inner `serialized_dag.data` document (`{"__version": 3, "dag": {...}}`)
/// from the parse child's neutral Dag IR. `client_defaults` is empty in 3.4.1 because
/// `OPERATOR_DEFAULTS` matches the operator schema defaults after serialization.
pub fn serialize_dag(ir: &Value) -> Result<Value> {
    serialize_dag_document(ir)
}

// Kept for callers that want to inspect the embedded schema version tables in tests.
#[allow(dead_code)]
fn schema_counts() -> HashMap<&'static str, usize> {
    let info = schema();
    HashMap::from([
        ("dag_defaults", info.dag_defaults.len()),
        ("dag_optional", info.dag_optional.len()),
        ("op_defaults", info.op_defaults.len()),
        ("op_optional", info.op_optional.len()),
        ("op_const", info.op_const.len()),
    ])
}
