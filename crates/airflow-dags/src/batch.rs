//! `POST dagRuns/list` and `POST taskInstances/list`: the JSON body turned into the parameters the
//! GET lists already run.
//!
//! Source: `routes/public/dag_run.py` and `task_instances.py` (`get_list_dag_runs_batch`,
//! `get_task_instances_batch`), bodies in `datamodels/`.

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde_json::{Map, Value, json};

use crate::api_error::{ApiError, field_error, normalize_int_text, unprocessable};
use crate::dag_list::{Bind, Clause, ListParams, clause};
use crate::dag_runs::DagRunListParams;
use crate::task_instances::TaskInstanceListParams;

const RUN_STATES: &[&str] = &["queued", "running", "success", "failed"];
const TI_STATES: &[&str] = &[
    "removed",
    "scheduled",
    "queued",
    "running",
    "success",
    "restarting",
    "failed",
    "up_for_retry",
    "up_for_reschedule",
    "upstream_failed",
    "skipped",
    "deferred",
    "awaiting_input",
];

struct Body<'a> {
    map: &'a Map<String, Value>,
    errors: Vec<Value>,
    known: Vec<&'static str>,
    clauses: Vec<Clause>,
}

fn error(kind: &str, loc: Value, msg: &str, input: &Value) -> Value {
    json!({ "type": kind, "loc": loc, "msg": msg, "input": input })
}

fn with_ctx(mut error: Value, ctx: Value) -> Value {
    error["ctx"] = ctx;
    error
}

impl<'a> Body<'a> {
    fn get(&mut self, name: &'static str) -> Option<&'a Value> {
        self.known.push(name);
        self.map.get(name)
    }

    /// `str | None`
    fn string(&mut self, name: &'static str) -> Option<String> {
        match self.get(name)? {
            Value::Null => None,
            Value::String(text) => Some(text.clone()),
            other => {
                let msg = "Input should be a valid string";
                self.errors
                    .push(field_error("string_type", name, msg, other));
                None
            }
        }
    }

    /// `NonNegativeInt` with a default.
    fn count(&mut self, name: &'static str, default: i64) -> i64 {
        let Some(value) = self.get(name) else {
            return default;
        };
        let parsed: Result<i64, (&str, &str)> = match value {
            Value::Bool(flag) => Ok(i64::from(*flag)),
            Value::Number(number) => match number.as_i64() {
                Some(number) => Ok(number),
                None => match number.as_f64() {
                    Some(float) if float.fract() != 0.0 => Err((
                        "int_from_float",
                        "Input should be a valid integer, got a number with a fractional part",
                    )),
                    Some(float) if float.abs() < i64::MAX as f64 => Ok(float as i64),
                    _ => Err((
                        "int_parsing_size",
                        "Unable to parse input string as an integer, exceeded maximum size",
                    )),
                },
            },
            Value::String(text) => {
                let trimmed = text.trim();
                let whole = match trimmed.split_once('.') {
                    Some((whole, zeros)) if zeros.chars().all(|c| c == '0') => whole,
                    _ => trimmed,
                };
                normalize_int_text(whole)
                    .and_then(|text| text.parse().ok())
                    .ok_or((
                        "int_parsing",
                        "Input should be a valid integer, unable to parse string as an integer",
                    ))
            }
            _ => Err(("int_type", "Input should be a valid integer")),
        };
        match parsed {
            Ok(number) if number >= 0 => number,
            Ok(_) => {
                let msg = "Input should be greater than or equal to 0";
                let failed = field_error("greater_than_equal", name, msg, value);
                self.errors.push(with_ctx(failed, json!({ "ge": 0 })));
                default
            }
            Err((kind, msg)) => {
                self.errors.push(field_error(kind, name, msg, value));
                default
            }
        }
    }

    /// `list[str] | None`, or a list of `states` enum members where `null` is one.
    fn list(&mut self, name: &'static str, states: Option<&[&str]>) -> (Vec<String>, bool) {
        let mut values = Vec::new();
        let mut null = false;
        match self.get(name) {
            None | Some(Value::Null) => {}
            Some(Value::Array(items)) => {
                for (index, item) in items.iter().enumerate() {
                    let loc = json!(["body", name, index]);
                    match (item, states) {
                        (Value::Null, Some(_)) => null = true,
                        (Value::String(text), None) => values.push(text.clone()),
                        (Value::String(text), Some(states)) if states.contains(&text.as_str()) => {
                            values.push(text.clone());
                        }
                        (_, Some(states)) => {
                            let quoted: Vec<String> =
                                states.iter().map(|state| format!("'{state}'")).collect();
                            let (last, head) = quoted.split_last().expect("states");
                            let expected = format!("{} or {last}", head.join(", "));
                            let msg = format!("Input should be {expected}");
                            let failed = error("enum", loc, &msg, item);
                            self.errors
                                .push(with_ctx(failed, json!({ "expected": expected })));
                        }
                        (_, None) => {
                            let msg = "Input should be a valid string";
                            self.errors.push(error("string_type", loc, msg, item));
                        }
                    }
                }
            }
            Some(other) => {
                let msg = "Input should be a valid list";
                self.errors.push(field_error("list_type", name, msg, other));
            }
        }
        (values, null)
    }

    /// `FilterParam` `IN` / `ANY_EQUAL`: an empty list filters nothing.
    fn any_of(&mut self, name: &'static str, column: &str, states: Option<&[&str]>) {
        let (values, null) = self.list(name, states);
        let any = format!("{column} = any(?)");
        let is_null = format!("{column} is null");
        match (values.is_empty(), null) {
            (true, false) => {}
            (true, true) => self.clauses.push(clause(is_null, Vec::new())),
            (false, false) => self.clauses.push(clause(any, vec![Bind::Texts(values)])),
            (false, true) => self.clauses.push(clause(
                format!("{is_null} or {any}"),
                vec![Bind::Texts(values)],
            )),
        }
    }

    /// The four `AwareDatetime` bounds of a `RangeFilter`.
    fn datetimes(&mut self, names: [&'static str; 4], column: &str) {
        for (name, op) in names.into_iter().zip([">=", ">", "<=", "<"]) {
            let Some(value) = self.get(name).filter(|value| !value.is_null()) else {
                continue;
            };
            match aware_datetime(name, value) {
                Ok(moment) => self.clauses.push(clause(
                    format!("{column} {op} ?"),
                    vec![Bind::Timestamp(moment)],
                )),
                Err(failed) => self.errors.push(failed),
            }
        }
    }

    /// The four `float` bounds; `RangeFilter` tests them for truth, so zero filters nothing.
    fn durations(&mut self, column: &str) {
        let names = ["duration_gte", "duration_gt", "duration_lte", "duration_lt"];
        for (name, op) in names.into_iter().zip([">=", ">", "<=", "<"]) {
            let Some(value) = self.get(name).filter(|value| !value.is_null()) else {
                continue;
            };
            let number = match value {
                Value::Bool(flag) => Some(f64::from(u8::from(*flag))),
                Value::Number(number) => number.as_f64(),
                Value::String(text) => text.trim().parse().ok(),
                _ => None,
            };
            match number {
                Some(number) if number != 0.0 => self.clauses.push(clause(
                    format!("{column} {op} ?"),
                    vec![Bind::Float(number)],
                )),
                Some(_) => {}
                None => {
                    let (kind, msg) = if value.is_string() {
                        (
                            "float_parsing",
                            "Input should be a valid number, unable to parse string as a number",
                        )
                    } else {
                        ("float_type", "Input should be a valid number")
                    };
                    self.errors.push(field_error(kind, name, msg, value));
                }
            }
        }
    }

    /// `StrictBaseModel`: unknown keys come after the declared fields' errors.
    fn finish(
        mut self,
        mut errors: Vec<Value>,
        limit: i64,
        offset: i64,
    ) -> Result<(ListParams, Vec<Clause>), ApiError> {
        errors.append(&mut self.errors);
        errors.extend(crate::api_error::extra_errors(self.map, &self.known));
        if !errors.is_empty() {
            return Err(unprocessable(errors));
        }
        let list = ListParams {
            limit,
            offset,
            order: Vec::new(),
            cursor: None,
            filters: Vec::new(),
        };
        Ok((list, self.clauses))
    }
}

/// pydantic's `AwareDatetime`: a timestamp number, or ISO 8601 that names its offset.
fn aware_datetime(name: &str, value: &Value) -> Result<DateTime<Utc>, Value> {
    let number = match value {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.parse::<f64>().ok().filter(|n| n.is_finite()),
        _ => {
            let msg = "Input should be a valid datetime";
            return Err(field_error("datetime_type", name, msg, value));
        }
    };
    if let Some(number) = number {
        // Above 2e10 pydantic reads milliseconds.
        let seconds = if number.abs() > 2e10 {
            number / 1000.0
        } else {
            number
        };
        if let Some(moment) = DateTime::from_timestamp_micros((seconds * 1e6) as i64) {
            return Ok(moment);
        }
    }
    let text = value.as_str().unwrap_or_default();
    let mut iso = text.to_string();
    if iso.len() > 10 && matches!(iso.as_bytes()[10], b't' | b'_' | b' ') {
        iso.replace_range(10..11, "T");
    }
    if let Some(head) = iso.strip_suffix(['Z', 'z']) {
        iso = format!("{head}+00:00");
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f%#z", "%Y-%m-%dT%H:%M%#z"] {
        if let Ok(moment) = DateTime::parse_from_str(&iso, format) {
            return Ok(moment.with_timezone(&Utc));
        }
    }
    let naive = NaiveDate::parse_from_str(&iso, "%Y-%m-%d").is_ok()
        || ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M"]
            .iter()
            .any(|format| NaiveDateTime::parse_from_str(&iso, format).is_ok());
    if naive {
        let msg = "Input should have timezone info";
        return Err(field_error("timezone_aware", name, msg, value));
    }
    let mut failed = crate::query::datetime_from_date_parsing(name, text).to_json();
    failed["loc"] = json!(["body", name]);
    Err(failed)
}

/// The `Literal["~"]` path segments, reported together with the body errors.
fn path_errors(params: &[(&str, &str)]) -> Vec<Value> {
    params
        .iter()
        .filter(|(_, value)| *value != "~")
        .map(|(name, value)| {
            let failed = error(
                "literal_error",
                json!(["path", name]),
                "Input should be '~'",
                &json!(value),
            );
            with_ctx(failed, json!({ "expected": "'~'" }))
        })
        .collect()
}

/// The body as FastAPI reads it: only a JSON content type is decoded.
pub fn read_body(bytes: &[u8], json_content: bool) -> Result<Value, ApiError> {
    let missing = || {
        unprocessable(vec![error(
            "missing",
            json!(["body"]),
            "Field required",
            &Value::Null,
        )])
    };
    if bytes.is_empty() {
        return Err(missing());
    }
    if !json_content {
        return Ok(Value::String(String::from_utf8_lossy(bytes).into_owned()));
    }
    match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Null) => Err(missing()),
        Ok(value) => Ok(value),
        Err(_) => Err(crate::api_error::parse_body(bytes).expect_err("invalid JSON")),
    }
}

fn object<'a>(body: &'a Value, path: &[Value]) -> Result<Body<'a>, ApiError> {
    let Value::Object(map) = body else {
        let mut errors = path.to_vec();
        errors.push(error(
            "model_attributes_type",
            json!(["body"]),
            "Input should be a valid dictionary or object to extract fields from",
            body,
        ));
        return Err(unprocessable(errors));
    };
    Ok(Body {
        map,
        errors: Vec::new(),
        known: Vec::new(),
        clauses: Vec::new(),
    })
}

/// The `order_by` the model has no column for, named as `SortParam` names it.
fn disallowed(order: Option<&str>, allowed: &[&str]) -> Option<String> {
    let name = order?.trim_start_matches('-');
    (!allowed.contains(&name)).then(|| name.to_string())
}

pub fn dag_run_params(dag_id: &str, body: &Value) -> Result<DagRunListParams, ApiError> {
    let path = path_errors(&[("dag_id", dag_id)]);
    let mut body = object(body, &path)?;
    let order = body.string("order_by").filter(|order| !order.is_empty());
    let offset = body.count("page_offset", 0);
    let limit = body.count("page_limit", 100);
    body.any_of("dag_ids", "dr.dag_id", None);
    body.any_of("states", "dr.state", Some(RUN_STATES));
    for (names, column) in [
        (
            [
                "run_after_gte",
                "run_after_gt",
                "run_after_lte",
                "run_after_lt",
            ],
            "dr.run_after",
        ),
        (
            [
                "logical_date_gte",
                "logical_date_gt",
                "logical_date_lte",
                "logical_date_lt",
            ],
            "dr.logical_date",
        ),
        (
            [
                "start_date_gte",
                "start_date_gt",
                "start_date_lte",
                "start_date_lt",
            ],
            "dr.start_date",
        ),
        (
            ["end_date_gte", "end_date_gt", "end_date_lte", "end_date_lt"],
            "dr.end_date",
        ),
    ] {
        body.datetimes(names, column);
    }
    body.durations("extract(epoch from dr.end_date - dr.start_date)");
    if let Some(conf) = body.string("conf_contains").filter(|conf| !conf.is_empty()) {
        body.clauses.push(clause(
            "cast(dr.conf as text) like ?",
            vec![Bind::Text(format!("%{conf}%"))],
        ));
    }
    let (mut list, clauses) = body.finish(path, limit, offset)?;
    let bad_order = disallowed(
        order.as_deref(),
        &[
            "id",
            "state",
            "dag_id",
            "run_after",
            "logical_date",
            "run_id",
            "dag_run_id",
            "start_date",
            "end_date",
            "updated_at",
            "conf",
        ],
    );
    list.order = sort(order, "id");
    Ok(DagRunListParams::batch(list, clauses, bad_order))
}

pub fn task_instance_params(
    dag_id: &str,
    run_id: &str,
    body: &Value,
) -> Result<TaskInstanceListParams, ApiError> {
    let path = path_errors(&[("dag_id", dag_id), ("dag_run_id", run_id)]);
    let mut body = object(body, &path)?;
    body.any_of("dag_ids", "ti.dag_id", None);
    body.any_of("dag_run_ids", "ti.run_id", None);
    body.any_of("task_ids", "ti.task_id", None);
    body.any_of("state", "ti.state", Some(TI_STATES));
    for (names, column) in [
        (
            [
                "run_after_gte",
                "run_after_gt",
                "run_after_lte",
                "run_after_lt",
            ],
            "dr.run_after",
        ),
        (
            [
                "logical_date_gte",
                "logical_date_gt",
                "logical_date_lte",
                "logical_date_lt",
            ],
            "dr.logical_date",
        ),
        (
            [
                "start_date_gte",
                "start_date_gt",
                "start_date_lte",
                "start_date_lt",
            ],
            "ti.start_date",
        ),
        (
            ["end_date_gte", "end_date_gt", "end_date_lte", "end_date_lt"],
            "ti.end_date",
        ),
    ] {
        body.datetimes(names, column);
    }
    body.durations("ti.duration");
    body.any_of("pool", "ti.pool", None);
    body.any_of("queue", "ti.queue", None);
    body.any_of("executor", "ti.executor", None);
    let offset = body.count("page_offset", 0);
    let limit = body.count("page_limit", 100);
    let order = body.string("order_by").filter(|order| !order.is_empty());
    let (mut list, clauses) = body.finish(path, limit, offset)?;
    let bad_order = disallowed(
        order.as_deref(),
        &[
            "id",
            "state",
            "duration",
            "start_date",
            "end_date",
            "map_index",
        ],
    );
    list.order = sort(order, "id");
    Ok(TaskInstanceListParams::batch(list, clauses, bad_order))
}

/// `SortParam.set_value(None)` sorts by the primary key.
fn sort(order: Option<String>, primary_key: &str) -> Vec<(String, bool)> {
    let order = order.unwrap_or_else(|| primary_key.to_string());
    vec![(
        order.trim_start_matches('-').to_string(),
        order.starts_with('-'),
    )]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn detail(error: ApiError) -> Value {
        serde_json::from_str::<Value>(&error.body()).expect("json")["detail"].clone()
    }

    #[test]
    fn errors_follow_field_order_with_unknown_keys_last() {
        let body = json!({ "zz": 1, "page_limit": -1, "order_by": 2, "states": ["x", null] });
        let failed = detail(dag_run_params("a", &body).expect_err("invalid"));
        let kinds: Vec<&str> = failed
            .as_array()
            .expect("list")
            .iter()
            .map(|error| error["type"].as_str().expect("type"))
            .collect();
        assert_eq!(
            kinds,
            [
                "literal_error",
                "string_type",
                "greater_than_equal",
                "enum",
                "extra_forbidden"
            ]
        );
    }

    #[test]
    fn datetimes_must_carry_an_offset() {
        for text in [
            "2026-01-01t00:00z",
            "2026-01-01_00:00:00+0000",
            "1700000000",
        ] {
            assert!(aware_datetime("d", &json!(text)).is_ok(), "{text}");
        }
        for text in ["2026-01-01", "2026-01-01T00:00:00"] {
            let failed = aware_datetime("d", &json!(text)).expect_err("naive");
            assert_eq!(failed["type"], "timezone_aware", "{text}");
        }
    }

    #[test]
    fn empty_lists_and_zero_durations_filter_nothing() {
        let body = json!({ "dag_ids": [], "state": [], "duration_gte": 0, "pool": null });
        let params = task_instance_params("~", "~", &body).expect("valid");
        assert_eq!(params.list.limit, 100);
        assert_eq!(params.list.order, [("id".to_string(), false)]);
    }
}
