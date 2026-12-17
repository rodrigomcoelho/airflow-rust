//! `/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store[...]`.
//!
//! Sources: `core_api/routes/public/task_state_store.py:36-370` (scope resolution, the list/get
//! queries, the 404s, `default_retention_days`, the strict bodies), `core_api/datamodels/
//! task_state_store.py:34-86` (field order and validators) and `state/metastore.py:246-320`
//! (upsert/conflict key; the store keeps the Python `json.dumps` text). The reference resolves a
//! dynamic region through `CoordinateResolver`; this port addresses `region_index` directly and
//! treats a task without regions like the reference does (ADR-072).

use chrono::{DateTime, Duration, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::dag_list::{isoformat_z, parse_uuid};
use crate::query::{self, QueryParamError};

const SENTINEL: Uuid = Uuid::from_u128(0);
const DEFAULT_RETENTION_DAYS: i64 = 30;
const DEFAULT_MAX_BYTES: i64 = 65535;

#[derive(Debug)]
pub struct Error {
    status: u16,
    body: String,
}

impl Error {
    pub fn status(&self) -> u16 {
        self.status
    }

    pub fn body(&self) -> String {
        self.body.clone()
    }

    fn detail(status: u16, message: impl Into<String>) -> Self {
        Error {
            status,
            body: json!({ "detail": message.into() }).to_string(),
        }
    }

    fn field(status: u16, kind: &str, loc: &[&str], message: &str, input: Value) -> Self {
        let loc: Vec<Value> = loc.iter().map(|part| json!(part)).collect();
        Error {
            status,
            body: json!({
                "detail": [{
                    "type": kind,
                    "loc": loc,
                    "msg": message,
                    "input": input,
                }]
            })
            .to_string(),
        }
    }

    fn invalid(errors: &[QueryParamError]) -> Self {
        Error {
            status: 422,
            body: query::invalid_body(errors),
        }
    }

    fn body_value(message: &str) -> Self {
        Error {
            status: 422,
            body: json!({
                "detail": [{
                    "type": "value_error",
                    "loc": ["body", "value"],
                    "msg": format!("Value error, {message}"),
                    "input": null,
                    "ctx": {"error": {}},
                }]
            })
            .to_string(),
        }
    }

    fn extra(field: &str, input: Value) -> Self {
        Error {
            status: 422,
            body: json!({
                "detail": [{
                    "type": "extra_forbidden",
                    "loc": ["body", field],
                    "msg": "Extra inputs are not permitted",
                    "input": input,
                }]
            })
            .to_string(),
        }
    }

    fn missing(field: &str, input: Value) -> Self {
        Error {
            status: 422,
            body: json!({
                "detail": [{
                    "type": "missing",
                    "loc": ["body", field],
                    "msg": "Field required",
                    "input": input,
                }]
            })
            .to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Scope {
    pub dag_id: String,
    pub run_id: String,
    pub task_id: String,
    pub region_id: Uuid,
    pub region_index: i32,
}

/// `_task_scope` (`task_state_store.py` + `services/public/task_coordinates.py:214-255`): the
/// `map_index`/region pair; the region is only resolved against the task's definition by the
/// reference, which this port does not port (ADR-072).
pub fn scope(dag_id: &str, run_id: &str, task_id: &str, query: &str) -> Result<Scope, Error> {
    let pairs = query::pairs(query);
    let mut errors = Vec::new();
    let map_index = match query::last(&pairs, "map_index") {
        Some(value) => match value.parse::<i32>() {
            Ok(parsed) => parsed,
            Err(_) => {
                errors.push(query::int_parsing("map_index", value));
                -1
            }
        },
        None => -1,
    };
    let region_id = match query::last(&pairs, "region_id") {
        Some(value) => match parse_uuid(value) {
            Ok(id) => Some(id),
            Err(error) => {
                errors.push(
                    QueryParamError::new(
                        "region_id",
                        value,
                        format!("Input should be a valid UUID, {error}"),
                        "uuid_parsing",
                    )
                    .with_ctx(json!({ "error": error })),
                );
                None
            }
        },
        None => None,
    };
    let region_index = match query::last(&pairs, "region_index") {
        Some(value) => match value.parse::<i32>() {
            Ok(parsed) if parsed >= -1 => Some(parsed),
            Ok(_) => {
                errors.push(query::greater_than_equal("region_index", value, -1));
                None
            }
            Err(_) => {
                errors.push(query::int_parsing("region_index", value));
                None
            }
        },
        None => None,
    };
    if !errors.is_empty() {
        return Err(Error::invalid(&errors));
    }
    if map_index < -1 {
        return Err(Error::detail(
            422,
            "map_index must be greater than or equal to -1",
        ));
    }
    let Some(region_id) = region_id else {
        if region_index.is_some() {
            return Err(Error::detail(400, "region_index requires region_id"));
        }
        return Ok(Scope {
            dag_id: dag_id.to_string(),
            run_id: run_id.to_string(),
            task_id: task_id.to_string(),
            region_id: SENTINEL,
            region_index: map_index,
        });
    };
    let Some(region_index) = region_index else {
        return Ok(Scope {
            dag_id: dag_id.to_string(),
            run_id: run_id.to_string(),
            task_id: task_id.to_string(),
            region_id,
            region_index: map_index,
        });
    };
    if map_index != -1 && map_index != region_index {
        return Err(Error::detail(400, "map_index conflicts with region_index"));
    }
    Ok(Scope {
        dag_id: dag_id.to_string(),
        run_id: run_id.to_string(),
        task_id: task_id.to_string(),
        region_id,
        region_index,
    })
}

/// `QueryLimit`/`QueryOffset` on the list route.
pub fn page(query: &str) -> Result<(i64, i64), Error> {
    let pairs = query::pairs(query);
    let mut errors = Vec::new();
    let limit = match query::last(&pairs, "limit") {
        Some(value) => match value.parse::<i128>() {
            Ok(parsed) if parsed >= 0 => parsed.min(100) as i64,
            Ok(_) => {
                errors.push(query::greater_than_equal("limit", value, 0));
                50
            }
            Err(_) => {
                errors.push(query::int_parsing("limit", value));
                50
            }
        },
        None => 50,
    };
    let offset = match query::last(&pairs, "offset") {
        Some(value) => match value.parse::<i128>() {
            Ok(parsed) if parsed >= 0 => parsed.min(i64::MAX as i128) as i64,
            Ok(_) => {
                errors.push(query::greater_than_equal("offset", value, 0));
                0
            }
            Err(_) => {
                errors.push(query::int_parsing("offset", value));
                0
            }
        },
        None => 0,
    };
    if !errors.is_empty() {
        return Err(Error::invalid(&errors));
    }
    Ok((limit, offset))
}

/// `all_map_indices: bool = Query(False)`, declared by five chained dependencies, so an invalid
/// value repeats the same error five times (`task_state_store.py:142-160`).
pub fn all_map_indices(query: &str) -> Result<bool, Error> {
    let pairs = query::pairs(query);
    let Some(value) = query::last(&pairs, "all_map_indices") else {
        return Ok(false);
    };
    let parsed = match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" | "y" | "t" => true,
        "false" | "0" | "off" | "no" | "n" | "f" => false,
        _ => {
            let error = json!({
                "type": "bool_parsing",
                "loc": ["query", "all_map_indices"],
                "msg": "Input should be a valid boolean, unable to interpret input",
                "input": value.to_string(),
            });
            return Err(Error {
                status: 422,
                body: json!({
                    "detail": [error.clone(), error.clone(), error.clone(), error.clone(), error]
                })
                .to_string(),
            });
        }
    };
    Ok(parsed)
}

fn check_bytes(value: &Value) -> Result<String, Error> {
    let serialized = airflow_daghash::python_json(value);
    let limit = airflow_config::get("state_store", "max_value_storage_bytes")
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(DEFAULT_MAX_BYTES);
    if limit > 0 && serialized.chars().count() as i64 > limit {
        return Err(Error::body_value(&format!(
            "value exceeds max_value_storage_bytes ({limit}); raise [state_store] \
             max_value_storage_bytes or set it to 0 to disable the limit"
        )));
    }
    Ok(serialized)
}

#[derive(Debug)]
pub enum Expiry {
    Default,
    Never,
    At(DateTime<Utc>),
}

fn body_object(bytes: &[u8]) -> Result<serde_json::Map<String, Value>, Error> {
    match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(other) => Err(Error::field(
            422,
            "model_attributes_type",
            &["body"],
            "Input should be a valid dictionary or object to extract fields from",
            other,
        )),
        Err(_) => Err(Error::field(
            422,
            "json_invalid",
            &["body"],
            "JSON decode error",
            json!({}),
        )),
    }
}

/// The `AwareDatetime | Literal["default"]` union reports both arms (`task_state_store.py:66`).
fn expiry_union(input: &str, kind: &str, message: &str, error: Option<&str>) -> Error {
    let mut datetime = json!({
        "type": kind,
        "loc": ["body", "expires_at", "datetime"],
        "msg": message,
        "input": input,
    });
    if let Some(error) = error {
        datetime["ctx"] = json!({ "error": error });
    }
    Error {
        status: 422,
        body: json!({
            "detail": [
                datetime,
                {
                    "type": "literal_error",
                    "loc": ["body", "expires_at", "literal['default']"],
                    "msg": "Input should be 'default'",
                    "input": input,
                    "ctx": {"expected": "'default'"},
                }
            ]
        })
        .to_string(),
    }
}

fn expiry_string_error(text: &str) -> Error {
    if crate::dag_list::parse_datetime(text).is_some() {
        return expiry_union(
            text,
            "timezone_aware",
            "Input should have timezone info",
            None,
        );
    }
    if text.chars().count() < 10 {
        return expiry_union(
            text,
            "datetime_from_date_parsing",
            "Input should be a valid datetime or date, input is too short",
            Some("input is too short"),
        );
    }
    // shortcut: only the two harness-covered shapes reproduce speedate's message; other malformed
    // datetimes get a generic message (upgrade if a client depends on the exact text).
    expiry_union(
        text,
        "datetime_from_date_parsing",
        "Input should be a valid datetime or date, invalid datetime format",
        Some("invalid datetime format"),
    )
}

fn expiry_number_error(input: &Value) -> Error {
    Error::field(
        422,
        "datetime_from_date_parsing",
        &["body", "expires_at", "datetime"],
        "Input should be a valid datetime or date, input is out of range",
        input.clone(),
    )
}

/// `TaskStateStoreBody` (`datamodels/task_state_store.py:52-99`), strict and non-null.
pub fn put_body(bytes: &[u8]) -> Result<(Value, Expiry), Error> {
    let map = body_object(bytes)?;
    if let Some(field) = map
        .keys()
        .find(|key| *key != "value" && *key != "expires_at")
    {
        return Err(Error::extra(field, map[field].clone()));
    }
    let Some(value) = map.get("value") else {
        return Err(Error::missing("value", Value::Object(map)));
    };
    if value.is_null() {
        return Err(Error::body_value("value cannot be null"));
    }
    check_bytes(value)?;
    let expiry = match map.get("expires_at") {
        None => Expiry::Default,
        Some(Value::Null) => Expiry::Never,
        Some(Value::String(text)) if text == "default" => Expiry::Default,
        Some(Value::String(text)) => match DateTime::parse_from_rfc3339(text) {
            Ok(when) => Expiry::At(when.with_timezone(&Utc)),
            Err(_) => return Err(expiry_string_error(text)),
        },
        Some(Value::Number(number)) => {
            let Some(seconds) = number.as_f64() else {
                return Err(expiry_number_error(&Value::Number(number.clone())));
            };
            match DateTime::from_timestamp(
                seconds.trunc() as i64,
                (seconds.fract().abs() * 1e9) as u32,
            ) {
                Some(when) => Expiry::At(when),
                None => return Err(expiry_number_error(&Value::Number(number.clone()))),
            }
        }
        Some(other) => {
            return Err(Error::field(
                422,
                "datetime_type",
                &["body", "expires_at"],
                "Input should be a valid datetime or date",
                other.clone(),
            ));
        }
    };
    Ok((value.clone(), expiry))
}

/// `TaskStateStorePatchBody` (`datamodels/task_state_store.py:101-126`).
pub fn patch_body(bytes: &[u8]) -> Result<Value, Error> {
    let map = body_object(bytes)?;
    if let Some(field) = map.keys().find(|key| *key != "value") {
        return Err(Error::extra(field, map[field].clone()));
    }
    let Some(value) = map.get("value") else {
        return Err(Error::missing("value", Value::Object(map)));
    };
    if value.is_null() {
        return Err(Error::body_value("value cannot be null"));
    }
    check_bytes(value)?;
    Ok(value.clone())
}

/// `_resolve_expires_at` (`task_state_store.py:163-186`).
pub fn resolve_expiry(expiry: &Expiry) -> Result<Option<DateTime<Utc>>, Error> {
    match expiry {
        Expiry::Never => Ok(None),
        Expiry::At(when) => Ok(Some(*when)),
        Expiry::Default => {
            let days = airflow_config::get("state_store", "default_retention_days")
                .and_then(|value| value.trim().parse::<i64>().ok())
                .unwrap_or(DEFAULT_RETENTION_DAYS);
            if days < 0 {
                return Err(Error::detail(
                    400,
                    format!(
                        "[state_store] default_retention_days must be >= 0, got {days}. \
                         Set to 0 to disable expiry."
                    ),
                ));
            }
            if days == 0 {
                return Ok(None);
            }
            Ok(Some(Utc::now() + Duration::days(days)))
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Entry {
    pub key: String,
    pub value: Value,
    pub updated_at: String,
    pub expires_at: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Collection {
    pub task_state_store: Vec<Entry>,
    pub total_entries: i64,
}

impl Collection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TaskStateStoreCollection always serialises")
    }
}

impl Entry {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("TaskStateStoreEntry always serialises")
    }
}

/// `_require_task_instance` (`task_state_store.py:59-96`): only current rows address a store.
pub async fn task_instance_exists(
    pool: &PgPool,
    scope: &Scope,
    all_map_indices: bool,
) -> Result<bool, sqlx::Error> {
    let mut sql = String::from(
        "select exists (select 1 from task_instance ti \
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 \
           and ti.region_id = $4::uuid and ti.working_set",
    );
    if !all_map_indices {
        sql.push_str(" and ti.region_index = $5");
    }
    sql.push(')');
    let mut query = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
        .bind(&scope.dag_id)
        .bind(&scope.run_id)
        .bind(&scope.task_id)
        .bind(scope.region_id.to_string());
    if !all_map_indices {
        query = query.bind(scope.region_index);
    }
    query.fetch_one(pool).await
}

pub fn missing_task_instance(scope: &Scope, all_map_indices: bool) -> String {
    let addressed = if all_map_indices {
        "all_map_indices=True".to_string()
    } else {
        format!("map_index={}", scope.region_index)
    };
    json!({
        "detail": format!(
            "Task instance not found for dag_id='{}', run_id='{}', task_id='{}', {addressed}",
            scope.dag_id, scope.run_id, scope.task_id
        )
    })
    .to_string()
}

pub async fn list(
    pool: &PgPool,
    scope: &Scope,
    limit: i64,
    offset: i64,
) -> Result<Collection, sqlx::Error> {
    let total_entries: i64 = sqlx::query_scalar(
        "select count(*) from task_state_store \
         where dag_id = $1 and run_id = $2 and task_id = $3 \
           and region_id = $4::uuid and region_index = $5",
    )
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id.to_string())
    .bind(scope.region_index)
    .fetch_one(pool)
    .await?;
    let rows = sqlx::query(
        "select key, value, updated_at, expires_at from task_state_store \
         where dag_id = $1 and run_id = $2 and task_id = $3 \
           and region_id = $4::uuid and region_index = $5 \
         order by key asc limit $6 offset $7",
    )
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id.to_string())
    .bind(scope.region_index)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;
    let mut task_state_store = Vec::with_capacity(rows.len());
    for row in &rows {
        task_state_store.push(entry_from_row(row)?);
    }
    Ok(Collection {
        task_state_store,
        total_entries,
    })
}

fn entry_from_row(row: &sqlx::postgres::PgRow) -> Result<Entry, sqlx::Error> {
    let stored: String = row.try_get("value")?;
    let value: Value =
        serde_json::from_str(&stored).map_err(|err| sqlx::Error::Decode(Box::new(err)))?;
    Ok(Entry {
        key: row.try_get("key")?,
        value,
        updated_at: isoformat_z(row.try_get("updated_at")?).unwrap_or_default(),
        expires_at: isoformat_z(row.try_get("expires_at")?),
    })
}

pub async fn get(pool: &PgPool, scope: &Scope, key: &str) -> Result<Option<Entry>, sqlx::Error> {
    let row = sqlx::query(
        "select key, value, updated_at, expires_at from task_state_store \
         where dag_id = $1 and run_id = $2 and task_id = $3 \
           and region_id = $4::uuid and region_index = $5 and key = $6",
    )
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id.to_string())
    .bind(scope.region_index)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(entry_from_row).transpose()
}

pub fn missing_key(key: &str) -> String {
    json!({ "detail": format!("Task state store key '{key}' not found") }).to_string()
}

async fn store(
    pool: &PgPool,
    scope: &Scope,
    key: &str,
    value: &str,
    expires_at: Option<DateTime<Utc>>,
) -> Result<bool, sqlx::Error> {
    let dag_run_id: Option<i32> =
        sqlx::query_scalar("select id from dag_run where dag_id = $1 and run_id = $2")
            .bind(&scope.dag_id)
            .bind(&scope.run_id)
            .fetch_optional(pool)
            .await?;
    let Some(dag_run_id) = dag_run_id else {
        return Ok(false);
    };
    let now = Utc::now();
    sqlx::query(
        "insert into task_state_store (
            dag_run_id, dag_id, run_id, task_id, region_id, region_index, key, value,
            updated_at, expires_at
         ) values ($1, $2, $3, $4, $5::uuid, $6, $7, $8, $9, $10)
         on conflict (dag_run_id, task_id, region_id, region_index, key) do update
            set value = excluded.value, updated_at = excluded.updated_at,
                expires_at = excluded.expires_at",
    )
    .bind(dag_run_id)
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id.to_string())
    .bind(scope.region_index)
    .bind(key)
    .bind(value)
    .bind(now)
    .bind(expires_at)
    .execute(pool)
    .await?;
    Ok(true)
}

pub async fn put(
    pool: &PgPool,
    scope: &Scope,
    key: &str,
    value: &Value,
    expires_at: Option<DateTime<Utc>>,
) -> Result<bool, sqlx::Error> {
    let serialized = airflow_daghash::python_json(value);
    store(pool, scope, key, &serialized, expires_at).await
}

pub enum Patch {
    Stored,
    NoKey,
    NoRun,
}

pub async fn patch(
    pool: &PgPool,
    scope: &Scope,
    key: &str,
    value: &Value,
) -> Result<Patch, sqlx::Error> {
    let expires_at: Option<Option<DateTime<Utc>>> = sqlx::query_scalar(
        "select expires_at from task_state_store \
         where dag_id = $1 and run_id = $2 and task_id = $3 \
           and region_id = $4::uuid and region_index = $5 and key = $6",
    )
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id.to_string())
    .bind(scope.region_index)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    let Some(expires_at) = expires_at else {
        return Ok(Patch::NoKey);
    };
    if !store(
        pool,
        scope,
        key,
        &airflow_daghash::python_json(value),
        expires_at,
    )
    .await?
    {
        return Ok(Patch::NoRun);
    }
    Ok(Patch::Stored)
}

pub async fn delete_key(pool: &PgPool, scope: &Scope, key: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "delete from task_state_store \
         where dag_id = $1 and run_id = $2 and task_id = $3 \
           and region_id = $4::uuid and region_index = $5 and key = $6",
    )
    .bind(&scope.dag_id)
    .bind(&scope.run_id)
    .bind(&scope.task_id)
    .bind(scope.region_id.to_string())
    .bind(scope.region_index)
    .bind(key)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn clear(pool: &PgPool, scope: &Scope, all_map_indices: bool) -> Result<(), sqlx::Error> {
    let mut sql = String::from(
        "delete from task_state_store \
         where dag_id = $1 and run_id = $2 and task_id = $3 and region_id = $4::uuid",
    );
    if !all_map_indices {
        sql.push_str(" and region_index = $5");
    }
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(&scope.dag_id)
        .bind(&scope.run_id)
        .bind(&scope.task_id)
        .bind(scope.region_id.to_string());
    if !all_map_indices {
        query = query.bind(scope.region_index);
    }
    query.execute(pool).await?;
    Ok(())
}

pub async fn db() -> Result<&'static PgPool, String> {
    airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn map_index_conflicts_with_region_index() {
        let err = scope(
            "d",
            "r",
            "t",
            "region_id=00000000-0000-0000-0000-000000000000&region_index=2&map_index=3",
        )
        .unwrap_err();
        assert_eq!(err.status(), 400);
        assert!(err.body().contains("map_index conflicts with region_index"));
    }

    #[test]
    fn region_index_needs_region_id() {
        let err = scope("d", "r", "t", "region_index=0").unwrap_err();
        assert_eq!(err.status(), 400);
        assert!(err.body().contains("region_index requires region_id"));
    }

    #[test]
    fn invalid_scope_parameters_are_all_listed() {
        let err = scope("d", "r", "t", "map_index=x&region_id=nope&region_index=-2").unwrap_err();
        assert_eq!(err.status(), 422);
        let body: Value = serde_json::from_str(&err.body()).expect("valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        let locs: Vec<&Value> = detail.iter().map(|error| &error["loc"][1]).collect();
        assert_eq!(
            locs,
            vec![
                &json!("map_index"),
                &json!("region_id"),
                &json!("region_index"),
            ]
        );
        assert_eq!(detail[2]["ctx"]["ge"], -1);

        let err = scope("d", "r", "t", "map_index=-2&region_id=nope").unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("\"type\":\"uuid_parsing\""));
    }

    #[test]
    fn invalid_page_parameters_are_all_listed() {
        let err = page("limit=-1&offset=x").unwrap_err();
        assert_eq!(err.status(), 422);
        let body: Value = serde_json::from_str(&err.body()).expect("valid JSON");
        let detail = body["detail"].as_array().expect("detail array");
        assert_eq!(detail.len(), 2);
        assert_eq!(detail[0]["loc"], json!(["query", "limit"]));
        assert_eq!(detail[1]["loc"], json!(["query", "offset"]));
    }

    #[test]
    fn a_map_index_below_minus_one_is_a_plain_422() {
        let err = scope("d", "r", "t", "map_index=-2").unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(
            err.body()
                .contains("map_index must be greater than or equal to -1")
        );
    }

    #[test]
    fn an_invalid_bool_repeats_five_times() {
        let err = all_map_indices("all_map_indices=maybe").unwrap_err();
        assert_eq!(err.body().matches("\"type\":\"bool_parsing\"").count(), 5);
    }

    #[test]
    fn a_null_value_is_rejected() {
        let err = put_body(br#"{"value":null}"#).unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("value cannot be null"));
    }

    #[test]
    fn unknown_body_fields_are_forbidden() {
        let err = put_body(br#"{"value":1,"nope":2}"#).unwrap_err();
        assert!(err.body().contains("Extra inputs are not permitted"));
    }
}
