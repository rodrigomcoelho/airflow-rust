//! Executor callback row decoding: the scheduler reads the stored ExtendedJSON `data` column,
//! frames the callable path/args/context for the Python child and validates `kwargs_encoding`.
//!
//! Sources: `models/callback.py:299-327` (`ExecutorCallback` data), `models/deadline.py:265-310`
//! (`handle_miss` context), `executors/workloads/callback.py:50-75` (`CallbackDTO`) and
//! `sdk/execution_time/callback_supervisor.py:92-108` (`decode_callback_kwargs`).

use serde_json::{Map, Value};

/// The decoded callback row delivered to `scripts/executor_callback_child.py`.
pub enum CallbackRow {
    /// Current rows: serde-encoded kwargs plus the runtime context framed as `CallbackDTO` JSON.
    Serde {
        path: String,
        args: Map<String, Value>,
        context: Option<Value>,
    },
    /// Rows stored before `kwargs_encoding`: the child inflates raw kwargs with
    /// `BaseSerialization.deserialize`.
    Legacy { path: String, kwargs: Option<Value> },
}

impl CallbackRow {
    /// Resolve the callable target in Rust and build the child load request. Missing path,
    /// `unusual_prefix_` Dag-file resolution and the reference 3.4.1 messages live here; the
    /// child only loads the module/callable and inflates kwargs.
    pub fn into_request(self, dags_folder: &str, relative_fileloc: &str) -> Result<Value, String> {
        let path = match &self {
            CallbackRow::Serde { path, .. } | CallbackRow::Legacy { path, .. } => path.clone(),
        };
        let (module_path, attribute) = split_callback_path(&path)?;
        let mut request = Map::new();
        request.insert("op".to_string(), Value::String("load".to_string()));
        request.insert(
            "module_path".to_string(),
            Value::String(module_path.to_string()),
        );
        request.insert(
            "attribute".to_string(),
            Value::String(attribute.to_string()),
        );
        if module_path.starts_with(UNUSUAL_MODULE_PREFIX) {
            if relative_fileloc.is_empty() {
                return Err("Dag relative path not found.".to_string());
            }
            if dags_folder.is_empty() {
                return Err("Bundle path not found.".to_string());
            }
            request.insert(
                "file".to_string(),
                Value::String(python_path_join(dags_folder, relative_fileloc)),
            );
        }
        match self {
            CallbackRow::Serde { args, context, .. } => {
                request.insert(
                    "kwargs_encoding".to_string(),
                    Value::String("serde".to_string()),
                );
                request.insert("args".to_string(), Value::Object(args));
                if let Some(context) = context {
                    request.insert("context".to_string(), context);
                }
            }
            CallbackRow::Legacy { kwargs, .. } => {
                request.insert("kwargs_encoding".to_string(), Value::Null);
                if let Some(kwargs) = kwargs {
                    request.insert("legacy_kwargs".to_string(), kwargs);
                }
            }
        }
        Ok(Value::Object(request))
    }
}

const UNUSUAL_MODULE_PREFIX: &str = "unusual_prefix_";

fn split_callback_path(path: &str) -> Result<(&str, &str), String> {
    if path.is_empty() {
        return Err("Callback path not found.".to_string());
    }
    path.rsplit_once('.').ok_or_else(|| {
        callback_failure(
            "ValueError",
            "not enough values to unpack (expected 2, got 1)",
        )
    })
}

/// Format a caught user/import exception as the reference `execute_callback` does.
pub fn callback_failure(kind: &str, message: &str) -> String {
    format!("Callback execution failed: {kind}: {message}")
}

/// Plain loader failures returned by `execute_callback` before formatting exceptions.
pub fn loader_failure(status: &str, module_path: &str) -> Option<String> {
    match status {
        "spec_missing" => Some(format!("Could not create module spec for {module_path}")),
        "loader_missing" => Some(format!("Module spec has no loader for {module_path}")),
        _ => None,
    }
}

/// `accepts_context` from `airflow._shared.module_loading`, over the child's raw
/// `inspect.signature` parameter list (`[[name, kind], ...]`); `null` means
/// `inspect.signature` raised `ValueError`/`TypeError` and both predicates are true.
pub fn accepts_context(signature: &Value) -> bool {
    let Some(parameters) = signature_parameters(signature) else {
        return true;
    };
    parameters
        .iter()
        .any(|(name, kind)| *name == "context" || *kind == 4)
}

/// `accepts_keyword_args` from `airflow._shared.module_loading`.
pub fn accepts_keyword_args(signature: &Value) -> bool {
    let Some(parameters) = signature_parameters(signature) else {
        return true;
    };
    parameters
        .iter()
        .any(|(_, kind)| matches!(*kind, 1 | 3 | 4))
}

fn signature_parameters(signature: &Value) -> Option<Vec<(&str, u64)>> {
    let items = signature.as_array()?;
    let mut parameters = Vec::with_capacity(items.len());
    for item in items {
        let pair = item.as_array()?;
        if pair.len() != 2 {
            return None;
        }
        let name = pair[0].as_str()?;
        let kind = pair[1].as_u64()?;
        parameters.push((name, kind));
    }
    Some(parameters)
}

/// `Path(bundle_path) / Path(dag_rel_path)` on POSIX (`pathlib` drops empty and `.` parts,
/// keeps `..`, and an absolute right side replaces the base).
fn python_path_join(base: &str, relative: &str) -> String {
    if relative.starts_with('/') {
        return python_path_normalize(relative);
    }
    let base = python_path_normalize(base);
    let relative = python_path_normalize(relative);
    if relative == "." {
        return base;
    }
    if base == "." {
        return relative;
    }
    if base == "/" {
        return format!("/{relative}");
    }
    format!("{base}/{relative}")
}

fn python_path_normalize(path: &str) -> String {
    let absolute = path.starts_with('/');
    let mut parts = Vec::new();
    for part in path.split('/') {
        if part.is_empty() || part == "." {
            continue;
        }
        parts.push(part);
    }
    if absolute {
        if parts.is_empty() {
            "/".to_string()
        } else {
            format!("/{}", parts.join("/"))
        }
    } else if parts.is_empty() {
        ".".to_string()
    } else {
        parts.join("/")
    }
}

/// Decode one stored callback `data` value. Errors are the callback output recorded on failure.
pub fn decode_row(raw: &Value) -> Result<CallbackRow, String> {
    let data = top_level_map(raw).map_err(decode_error)?;
    let path = match data.get("path") {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(path)) => path.clone(),
        Some(_) => return Err(decode_error("callback path must be a string")),
    };
    // `execute_callback` checks the path before `decode_callback_kwargs`, so a missing path does
    // not validate the encoding or touch the payload.
    if path.is_empty() {
        return Ok(CallbackRow::Legacy { path, kwargs: None });
    }
    match encoding_kind(data.get("kwargs_encoding"))? {
        Encoding::Legacy => Ok(CallbackRow::Legacy {
            path,
            kwargs: data.get("kwargs").cloned(),
        }),
        Encoding::Serde => {
            let decoded = match data.get("kwargs") {
                None | Some(Value::Null) => Value::Object(Map::new()),
                Some(kwargs) => decode_extended_json(kwargs).map_err(decode_error)?,
            };
            // `kwargs = data.get("kwargs") or {}` in the reference runner.
            let decoded = if python_truthy(&decoded) {
                decoded
            } else {
                Value::Object(Map::new())
            };
            let Value::Object(mut kwargs) = decoded else {
                return Err(format!(
                    "Callback execution failed: AttributeError: '{}' object has no attribute 'items'",
                    python_type_name(&decoded)
                ));
            };
            let context = kwargs.remove("context");
            Ok(CallbackRow::Serde {
                path,
                args: kwargs,
                context,
            })
        }
    }
}

enum Encoding {
    Serde,
    Legacy,
}

fn encoding_kind(value: Option<&Value>) -> Result<Encoding, String> {
    let Some(value) = value else {
        return Ok(Encoding::Legacy);
    };
    if !python_truthy(value) {
        return Ok(Encoding::Legacy);
    }
    if value.as_str() == Some("serde") {
        return Ok(Encoding::Serde);
    }
    // `decode_callback_kwargs`: raise ValueError(f"Unsupported callback kwargs encoding: {encoding!r}")
    Err(format!(
        "Callback execution failed: ValueError: Unsupported callback kwargs encoding: {}",
        python_repr(value)
    ))
}

fn decode_error(message: impl AsRef<str>) -> String {
    format!("Callback payload decode failed: {}", message.as_ref())
}

/// Unwrap the top-level `ExtendedJSON` dict envelope (`{"__type": "dict", "__var": {...}}`).
fn top_level_map(raw: &Value) -> Result<&Map<String, Value>, String> {
    let map = raw
        .as_object()
        .ok_or_else(|| "callback data is not a mapping".to_string())?;
    match map.get("__type") {
        Some(Value::String(kind)) if kind == "dict" => map
            .get("__var")
            .and_then(Value::as_object)
            .ok_or_else(|| "callback data dict envelope has no object __var".to_string()),
        Some(Value::String(kind)) => Err(format!(
            "callback data has unsupported ExtendedJSON type {kind:?}"
        )),
        Some(_) => Err("callback data has a non-string ExtendedJSON type".to_string()),
        None => Ok(map),
    }
}

/// `BaseSerialization.deserialize` of the outer envelope, framed as the JSON the reference
/// worker gets after `CallbackDTO.model_dump_json` (datetimes as ISO-8601 strings, timedeltas
/// as ISO-8601 durations, tuples/sets as arrays). Serde-encoded kwargs stay untouched dicts.
fn decode_extended_json(value: &Value) -> Result<Value, String> {
    match value {
        Value::Array(items) => Ok(Value::Array(
            items
                .iter()
                .map(decode_extended_json)
                .collect::<Result<_, _>>()?,
        )),
        Value::Object(map) => {
            let Some(kind) = map.get("__type") else {
                let mut decoded = Map::new();
                for (key, value) in map {
                    decoded.insert(key.clone(), decode_extended_json(value)?);
                }
                return Ok(Value::Object(decoded));
            };
            let kind = kind
                .as_str()
                .ok_or_else(|| "ExtendedJSON type is not a string".to_string())?;
            let var = map
                .get("__var")
                .ok_or_else(|| format!("ExtendedJSON {kind} node has no __var"))?;
            match kind {
                "dict" => {
                    let inner = var
                        .as_object()
                        .ok_or_else(|| "ExtendedJSON dict __var is not an object".to_string())?;
                    let mut decoded = Map::new();
                    for (key, value) in inner {
                        decoded.insert(key.clone(), decode_extended_json(value)?);
                    }
                    Ok(Value::Object(decoded))
                }
                "tuple" | "set" => {
                    let items = var
                        .as_array()
                        .ok_or_else(|| format!("ExtendedJSON {kind} __var is not a list"))?;
                    let mut decoded = Vec::with_capacity(items.len());
                    for item in items {
                        decoded.push(decode_extended_json(item)?);
                    }
                    Ok(Value::Array(decoded))
                }
                "datetime" => {
                    let seconds = var
                        .as_f64()
                        .ok_or_else(|| "ExtendedJSON datetime __var is not a number".to_string())?;
                    Ok(Value::String(format_datetime(seconds)?))
                }
                "timedelta" => {
                    let seconds = var.as_f64().ok_or_else(|| {
                        "ExtendedJSON timedelta __var is not a number".to_string()
                    })?;
                    Ok(Value::String(format_timedelta(seconds)?))
                }
                other => Err(format!("unsupported ExtendedJSON type {other:?}")),
            }
        }
        other => Ok(other.clone()),
    }
}

/// Pydantic JSON serialization of a Python `datetime` (UTC, `Z`, six fractional digits when
/// the microsecond is non-zero).
fn format_datetime(seconds: f64) -> Result<String, String> {
    if !seconds.is_finite() {
        return Err("datetime timestamp is not finite".to_string());
    }
    let micros = (seconds * 1_000_000.0).round();
    if !micros.is_finite() || micros < i64::MIN as f64 || micros > i64::MAX as f64 {
        return Err("datetime timestamp is out of range".to_string());
    }
    let micros = micros as i64;
    let secs = micros.div_euclid(1_000_000);
    let micros = micros.rem_euclid(1_000_000) as u32;
    let datetime = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, micros * 1_000)
        .ok_or_else(|| "datetime timestamp is out of range".to_string())?;
    let mut rendered = datetime.format("%Y-%m-%dT%H:%M:%S").to_string();
    if micros != 0 {
        rendered.push_str(&format!(".{micros:06}"));
    }
    rendered.push('Z');
    Ok(rendered)
}

/// Pydantic JSON serialization of a Python `timedelta` (ISO-8601 duration, 365-day years).
fn format_timedelta(seconds: f64) -> Result<String, String> {
    if !seconds.is_finite() {
        return Err("timedelta is not finite".to_string());
    }
    let total_micros = seconds * 1_000_000.0;
    if !total_micros.is_finite() || total_micros.abs() > i128::MAX as f64 {
        return Err("timedelta is out of range".to_string());
    }
    let total_micros = total_micros.round() as i128;
    let negative = total_micros < 0;
    let mut remaining = total_micros.abs();
    let micros = remaining % 1_000_000;
    remaining /= 1_000_000;
    let secs = remaining % 60;
    remaining /= 60;
    let minutes = remaining % 60;
    remaining /= 60;
    let hours = remaining % 24;
    remaining /= 24;
    let days = remaining % 365;
    let years = remaining / 365;

    let mut rendered = String::new();
    if negative {
        rendered.push('-');
    }
    rendered.push('P');
    if years > 0 {
        rendered.push_str(&format!("{years}Y"));
    }
    if days > 0 {
        rendered.push_str(&format!("{days}D"));
    }
    let has_time = hours > 0 || minutes > 0 || secs > 0 || micros > 0;
    if has_time || (years == 0 && days == 0) {
        rendered.push('T');
        if hours > 0 {
            rendered.push_str(&format!("{hours}H"));
        }
        if minutes > 0 {
            rendered.push_str(&format!("{minutes}M"));
        }
        if secs > 0 || micros > 0 {
            if micros > 0 {
                let fraction = format!("{micros:06}");
                let fraction = fraction.trim_end_matches('0');
                rendered.push_str(&format!("{secs}.{fraction}S"));
            } else {
                rendered.push_str(&format!("{secs}S"));
            }
        } else if years == 0 && days == 0 && hours == 0 && minutes == 0 {
            rendered.push_str("0S");
        }
    }
    Ok(rendered)
}

/// Python truthiness for a JSON value (`if kwargs_encoding := ...`, `kwargs or {}`).
fn python_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64() != Some(0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

fn python_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "NoneType",
        Value::Bool(_) => "bool",
        Value::Number(number) if number.is_i64() || number.is_u64() => "int",
        Value::Number(_) => "float",
        Value::String(_) => "str",
        Value::Array(_) => "list",
        Value::Object(_) => "dict",
    }
}

/// Python `repr` for the values that can appear in `kwargs_encoding` error messages.
fn python_repr(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        Value::Number(number) => number.to_string(),
        Value::String(text) => python_string_repr(text),
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(python_repr).collect::<Vec<_>>().join(", ")
        ),
        Value::Object(map) => format!(
            "{{{}}}",
            map.iter()
                .map(|(key, value)| format!("{}: {}", python_string_repr(key), python_repr(value)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn python_string_repr(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut rendered = String::with_capacity(text.len() + 2);
    rendered.push(quote);
    for character in text.chars() {
        match character {
            '\\' => rendered.push_str("\\\\"),
            '\n' => rendered.push_str("\\n"),
            '\r' => rendered.push_str("\\r"),
            '\t' => rendered.push_str("\\t"),
            character if character == quote => {
                rendered.push('\\');
                rendered.push(character);
            }
            character if character.is_control() => {
                rendered.push_str(&format!("\\x{:02x}", character as u32));
            }
            character => rendered.push(character),
        }
    }
    rendered.push(quote);
    rendered
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn raw_serde_row(kwargs: Value, encoding: Value) -> Value {
        json!({
            "__var": {
                "path": "scripts.executor_callback_probe.notify",
                "executor": null,
                "dag_id": "deadlines_probe",
                "kwargs": {"__var": kwargs, "__type": "dict"},
                "kwargs_encoding": encoding,
                "prefix": "deadline_alerts",
            },
            "__type": "dict",
        })
    }

    #[test]
    fn serde_row_decodes_envelope_and_frames_context() {
        let raw = raw_serde_row(
            json!({
                "interval": {
                    "__var": {
                        "__classname__": "datetime.timedelta",
                        "__version__": 2,
                        "__data__": 3600.0,
                    },
                    "__type": "dict",
                },
                "moment": {
                    "__var": {
                        "__classname__": "datetime.datetime",
                        "__version__": 2,
                        "__data__": {
                            "__var": {
                                "timestamp": 1767225600.0,
                                "tz": {
                                    "__var": {
                                        "__classname__": "builtins.tuple",
                                        "__version__": 1,
                                        "__data__": ["UTC", "pendulum.tz.timezone.Timezone", 1, true],
                                    },
                                    "__type": "dict",
                                },
                            },
                            "__type": "dict",
                        },
                    },
                    "__type": "dict",
                },
                "plain": {
                    "__var": {"nested": [1, "two"]},
                    "__type": "dict",
                },
                "context": {
                    "__var": {
                        "dag_run": {
                            "__var": {"dag_run_id": "probe", "state": "running"},
                            "__type": "dict",
                        },
                        "deadline": {
                            "__var": {
                                "id": "d",
                                "deadline_time": {
                                    "__var": 1795618308.899742,
                                    "__type": "datetime",
                                },
                            },
                            "__type": "dict",
                        },
                    },
                    "__type": "dict",
                },
            }),
            json!("serde"),
        );
        let CallbackRow::Serde {
            path,
            args,
            context,
        } = decode_row(&raw).expect("decodes")
        else {
            panic!("serde row");
        };
        assert_eq!(path, "scripts.executor_callback_probe.notify");
        assert_eq!(
            args["interval"],
            json!({
                "__classname__": "datetime.timedelta",
                "__version__": 2,
                "__data__": 3600.0,
            })
        );
        assert_eq!(
            args["moment"]["__data__"]["tz"]["__data__"][0],
            json!("UTC")
        );
        assert_eq!(args["plain"], json!({"nested": [1, "two"]}));
        let context = context.expect("context present");
        assert_eq!(context["dag_run"]["dag_run_id"], json!("probe"));
        assert_eq!(context["deadline"]["id"], json!("d"));
        assert_eq!(
            context["deadline"]["deadline_time"],
            json!("2026-11-25T14:51:48.899742Z")
        );
    }

    #[test]
    fn legacy_row_keeps_raw_kwargs_for_base_serialization_fallback() {
        let kwargs = json!({
            "__var": {
                "interval": {"__var": 3600.0, "__type": "timedelta"},
                "context": {
                    "__var": {
                        "deadline": {
                            "__var": {
                                "deadline_time": {"__var": 1767225600.0, "__type": "datetime"},
                            },
                            "__type": "dict",
                        },
                    },
                    "__type": "dict",
                },
            },
            "__type": "dict",
        });
        let raw = json!({
            "__var": {
                "path": "scripts.executor_callback_probe.notify",
                "kwargs": kwargs.clone(),
                "prefix": "deadline_alerts",
            },
            "__type": "dict",
        });
        let CallbackRow::Legacy { path, kwargs: kept } = decode_row(&raw).expect("decodes") else {
            panic!("legacy row");
        };
        assert_eq!(path, "scripts.executor_callback_probe.notify");
        assert_eq!(kept, Some(kwargs));
        let request = CallbackRow::Legacy { path, kwargs: kept }
            .into_request("dags", "relative.py")
            .expect("resolves");
        assert_eq!(
            request["module_path"],
            json!("scripts.executor_callback_probe")
        );
        assert_eq!(request["attribute"], json!("notify"));
        assert_eq!(request["kwargs_encoding"], Value::Null);
        assert_eq!(request["legacy_kwargs"]["__type"], json!("dict"));
        assert!(request.get("file").is_none());
        assert!(request.get("context").is_none());
    }

    #[test]
    fn falsy_encoding_is_a_legacy_row() {
        for encoding in [Value::Null, json!(""), json!(false), json!(0), json!([])] {
            let raw = raw_serde_row(json!({"a": 1}), encoding);
            assert!(matches!(decode_row(&raw), Ok(CallbackRow::Legacy { .. })));
        }
    }

    #[test]
    fn unsupported_encoding_matches_the_341_error() {
        let raw = raw_serde_row(json!({}), json!("unknown"));
        assert_eq!(
            decode_row(&raw).err().expect("fails"),
            "Callback execution failed: ValueError: Unsupported callback kwargs encoding: 'unknown'"
        );
        let raw = raw_serde_row(json!({}), json!("a'b"));
        assert_eq!(
            decode_row(&raw).err().expect("fails"),
            "Callback execution failed: ValueError: Unsupported callback kwargs encoding: \"a'b\""
        );
        let raw = raw_serde_row(json!({}), json!(5));
        assert_eq!(
            decode_row(&raw).err().expect("fails"),
            "Callback execution failed: ValueError: Unsupported callback kwargs encoding: 5"
        );
    }

    #[test]
    fn missing_path_wins_before_encoding_validation() {
        let raw = json!({
            "__var": {"kwargs_encoding": "unknown", "kwargs": {}},
            "__type": "dict",
        });
        let CallbackRow::Legacy { path, kwargs } = decode_row(&raw).expect("decodes") else {
            panic!("empty path envelope");
        };
        assert!(path.is_empty());
        assert!(kwargs.is_none());
        let error = CallbackRow::Legacy { path, kwargs }
            .into_request("dags", "relative.py")
            .expect_err("missing path fails");
        assert_eq!(error, "Callback path not found.");
    }

    #[test]
    fn datetime_framing_matches_callback_dto_json() {
        assert_eq!(
            format_datetime(1767225600.0).unwrap(),
            "2026-01-01T00:00:00Z"
        );
        assert_eq!(
            format_datetime(1767225600.12).unwrap(),
            "2026-01-01T00:00:00.120000Z"
        );
        assert_eq!(
            format_datetime(1767225600.000005).unwrap(),
            "2026-01-01T00:00:00.000005Z"
        );
        assert_eq!(
            format_datetime(1767225600.999).unwrap(),
            "2026-01-01T00:00:00.999000Z"
        );
    }

    #[test]
    fn timedelta_framing_matches_callback_dto_json() {
        for (seconds, expected) in [
            (0.0, "PT0S"),
            (1.0, "PT1S"),
            (90.0, "PT1M30S"),
            (3600.0, "PT1H"),
            (5400.0, "PT1H30M"),
            (86400.0, "P1D"),
            (90000.0, "P1DT1H"),
            (1.5, "PT1.5S"),
            (1.12, "PT1.12S"),
            (-1.5, "-PT1.5S"),
            (365.0 * 86400.0, "P1Y"),
        ] {
            assert_eq!(format_timedelta(seconds).unwrap(), expected, "{seconds}");
        }
    }

    #[test]
    fn extended_json_tuple_and_set_are_framed_as_arrays() {
        let raw = raw_serde_row(
            json!({
                "pair": {"__var": [1, 2], "__type": "tuple"},
                "items": {"__var": [3], "__type": "set"},
            }),
            json!("serde"),
        );
        let CallbackRow::Serde { args, .. } = decode_row(&raw).expect("decodes") else {
            panic!("serde row");
        };
        assert_eq!(args["pair"], json!([1, 2]));
        assert_eq!(args["items"], json!([3]));
    }

    #[test]
    fn serde_legacy_dicts_are_not_decoded_as_extended_json() {
        let raw = raw_serde_row(
            json!({
                "interval": {
                    "__var": {"__type": "timedelta", "__var": 3600.0},
                    "__type": "dict",
                },
            }),
            json!("serde"),
        );
        let CallbackRow::Serde { args, .. } = decode_row(&raw).expect("decodes") else {
            panic!("serde row");
        };
        assert_eq!(
            args["interval"],
            json!({"__type": "timedelta", "__var": 3600.0})
        );
    }

    #[test]
    fn non_object_kwargs_reports_the_reference_attribute_error() {
        let raw = json!({
            "__var": {
                "path": "scripts.executor_callback_probe.notify",
                "kwargs": "not-a-map",
                "kwargs_encoding": "serde",
            },
            "__type": "dict",
        });
        assert_eq!(
            decode_row(&raw).err().expect("fails"),
            "Callback execution failed: AttributeError: 'str' object has no attribute 'items'"
        );
    }

    #[test]
    fn malformed_top_level_is_rejected() {
        assert!(
            decode_row(&json!([]))
                .err()
                .expect("fails")
                .starts_with("Callback payload decode failed:")
        );
        assert!(
            decode_row(&json!({"__type": "operator", "__var": {}}))
                .err()
                .expect("fails")
                .starts_with("Callback payload decode failed:")
        );
    }

    fn request_row(path: &str, dags_folder: &str, relative: &str) -> Result<Value, String> {
        CallbackRow::Serde {
            path: path.to_string(),
            args: Map::new(),
            context: None,
        }
        .into_request(dags_folder, relative)
    }

    #[test]
    fn path_resolution_splits_callable_and_resolves_unusual_dag_file() {
        let request = request_row(
            "scripts.executor_callback_probe.notify",
            "dags",
            "relative.py",
        )
        .expect("normal module");
        assert_eq!(request["op"], json!("load"));
        assert_eq!(
            request["module_path"],
            json!("scripts.executor_callback_probe")
        );
        assert_eq!(request["attribute"], json!("notify"));
        assert!(request.get("file").is_none());

        let request = request_row(
            "unusual_prefix_abc_dag.callback",
            "/opt/airflow/dags/",
            "./sub/../dag.py",
        )
        .expect("unusual dag");
        assert_eq!(request["module_path"], json!("unusual_prefix_abc_dag"));
        assert_eq!(request["attribute"], json!("callback"));
        assert_eq!(request["file"], json!("/opt/airflow/dags/sub/../dag.py"));

        let request = request_row("unusual_prefix_abc_dag.callback", "dags", "/abs/dag.py")
            .expect("absolute");
        assert_eq!(request["file"], json!("/abs/dag.py"));
    }

    #[test]
    fn path_resolution_matches_341_missing_and_unpack_errors() {
        assert_eq!(
            request_row("nodot", "dags", "dag.py").expect_err("no dot"),
            "Callback execution failed: ValueError: not enough values to unpack (expected 2, got 1)"
        );
        assert_eq!(
            request_row("unusual_prefix_abc_dag.callback", "dags", "").expect_err("no relative"),
            "Dag relative path not found."
        );
        assert_eq!(
            request_row("unusual_prefix_abc_dag.callback", "", "dag.py").expect_err("no folder"),
            "Bundle path not found."
        );
        assert_eq!(
            request_row("", "dags", "dag.py").expect_err("no path"),
            "Callback path not found."
        );
    }

    #[test]
    fn loader_failures_match_341_strings() {
        assert_eq!(
            loader_failure("spec_missing", "unusual_prefix_x.dag"),
            Some("Could not create module spec for unusual_prefix_x.dag".to_string())
        );
        assert_eq!(
            loader_failure("loader_missing", "unusual_prefix_x.dag"),
            Some("Module spec has no loader for unusual_prefix_x.dag".to_string())
        );
        assert_eq!(loader_failure("other", "x"), None);
    }

    #[test]
    fn signature_predicates_match_module_loading_semantics() {
        let context = json!([["context", 1]]);
        let kwargs = json!([["kwargs", 4]]);
        let no_params = json!([]);
        let positional = json!([["a", 0], ["args", 2]]);
        let keyword = json!([["a", 1], ["kwonly", 3]]);
        assert!(accepts_context(&context));
        assert!(accepts_context(&kwargs));
        assert!(!accepts_context(&no_params));
        assert!(!accepts_context(&positional));
        assert!(!accepts_context(&keyword));
        assert!(accepts_context(&Value::Null));
        assert!(!accepts_keyword_args(&no_params));
        assert!(!accepts_keyword_args(&positional));
        assert!(accepts_keyword_args(&keyword));
        assert!(accepts_keyword_args(&kwargs));
        assert!(accepts_keyword_args(&Value::Null));
    }

    #[test]
    fn callback_failure_matches_reference_formatting() {
        assert_eq!(
            callback_failure("AttributeError", "module 'x' has no attribute 'y'"),
            "Callback execution failed: AttributeError: module 'x' has no attribute 'y'"
        );
    }
}
