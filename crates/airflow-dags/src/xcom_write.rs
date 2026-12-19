//! Native REST XCom writes (`POST`, `PATCH`, `DELETE .../xcomEntries`).
//!
//! Sources: `core_api/routes/public/xcom.py:322-547`, `core_api/datamodels/xcom.py:22-112`,
//! `models/xcom.py:148-317` and `services/public/task_coordinates.py:147-205`.

use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::api_error::{ApiError, extra_errors, field_error, parse_body, unprocessable};

const FORBIDDEN_KEYS: [&str; 8] = [
    "__classname__",
    "__version__",
    "__data__",
    "__id__",
    "__cache__",
    "__type",
    "__source",
    "__var",
];
const LOOP_XCOM_PREFIX: &str = "_airflow_loop_";
/// The reference leaves the empty-key `ValueError` uncaught; the route answers a plain 500.
pub const EMPTY_KEY_ERROR: &str = "XCom key must be a non-empty string";
const CREATE_FIELDS: [&str; 5] = ["key", "value", "map_index", "region_id", "region_index"];
const UPDATE_FIELDS: [&str; 4] = ["value", "map_index", "region_id", "region_index"];

struct XcomCreateBody {
    key: String,
    value: Value,
    map_index: i32,
    region_id: Option<Uuid>,
    region_index: Option<i32>,
}

struct XcomUpdateBody {
    value: Value,
    map_index: i32,
    region_id: Option<Uuid>,
    region_index: Option<i32>,
}

fn uuid_error(name: &str, text: &str) -> Value {
    let detail = if text.len() != 32 && text.len() != 36 {
        format!(
            "invalid length: expected length 32 for simple format, found {}",
            text.len()
        )
    } else if let Some((index, found)) = text
        .char_indices()
        .find(|(_, character)| !character.is_ascii_hexdigit() && *character != '-')
    {
        format!(
            "invalid character: expected an optional prefix of `urn:uuid:` followed by [0-9a-fA-F-], found `{found}` at {index}"
        )
    } else {
        format!(
            "invalid group count: expected 5, found {}",
            text.split('-').count()
        )
    };
    json!({
        "type": "uuid_parsing",
        "loc": ["body", name],
        "msg": format!("Input should be a valid UUID, {detail}"),
        "input": text,
        "ctx": { "error": detail },
    })
}

fn uuid_field(body: &Map<String, Value>, name: &str, errors: &mut Vec<Value>) -> Option<Uuid> {
    match body.get(name) {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => match Uuid::parse_str(text) {
            Ok(id) => Some(id),
            Err(_) => {
                errors.push(uuid_error(name, text));
                None
            }
        },
        Some(value) => {
            errors.push(field_error(
                "uuid_type",
                name,
                "Input should be a valid UUID",
                value,
            ));
            None
        }
    }
}

fn int_value(value: &Value) -> Option<i64> {
    let number = match value {
        Value::Number(number) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|float| float.fract() == 0.0)
                .map(|float| float as i64)
        }),
        Value::String(text) => text.trim().parse::<i64>().ok(),
        _ => None,
    };
    number.and_then(|number| i32::try_from(number).ok().map(i64::from))
}

fn int_error(name: &str, value: &Value) -> Value {
    let (kind, message) = match value {
        Value::Number(number) if number.as_f64().is_some_and(|float| float.fract() != 0.0) => (
            "int_from_float",
            "Input should be a valid integer, got a number with a fractional part",
        ),
        Value::String(_) => (
            "int_parsing",
            "Input should be a valid integer, unable to parse string as an integer",
        ),
        _ => ("int_type", "Input should be a valid integer"),
    };
    field_error(kind, name, message, value)
}

fn parse_map_index(body: &Map<String, Value>, errors: &mut Vec<Value>) -> i32 {
    match body.get("map_index") {
        None => -1,
        Some(value) => match int_value(value) {
            Some(number) => number as i32,
            None => {
                errors.push(int_error("map_index", value));
                -1
            }
        },
    }
}

fn parse_region_index(body: &Map<String, Value>, errors: &mut Vec<Value>) -> Option<i32> {
    match body.get("region_index") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let parsed = int_value(value);
            match parsed {
                Some(number) if number >= -1 => Some(number as i32),
                Some(_) => {
                    errors.push(json!({
                        "type": "greater_than_equal",
                        "loc": ["body", "region_index"],
                        "msg": "Input should be greater than or equal to -1",
                        "input": value,
                        "ctx": { "ge": -1 },
                    }));
                    None
                }
                None => {
                    errors.push(int_error("region_index", value));
                    None
                }
            }
        }
    }
}

fn find_reserved_keys(value: &Value, root: &str) -> Option<(String, Vec<String>)> {
    fn walk(value: &Value, path: &str) -> Option<(String, Vec<String>)> {
        match value {
            Value::String(text) => {
                let decoded: Value = serde_json::from_str(text).ok()?;
                (decoded.is_object() || decoded.is_array())
                    .then(|| walk(&decoded, path))
                    .flatten()
            }
            Value::Object(map) => {
                let mut found: Vec<String> = FORBIDDEN_KEYS
                    .iter()
                    .filter(|key| map.contains_key(**key))
                    .map(|key| (*key).to_string())
                    .collect();
                if !found.is_empty() {
                    found.sort();
                    return Some((path.to_string(), found));
                }
                map.iter()
                    .find_map(|(key, item)| walk(item, &format!("{path}.{key}")))
            }
            Value::Array(items) => items
                .iter()
                .enumerate()
                .find_map(|(index, item)| walk(item, &format!("{path}[{index}]"))),
            _ => None,
        }
    }
    walk(value, root)
}

fn check_value(value: &Value, errors: &mut Vec<Value>) {
    if let Some((path, keys)) = find_reserved_keys(value, "value") {
        errors.push(json!({
            "type": "value_error",
            "loc": ["body", "value"],
            "msg": format!(
                "Value error, XCom {path} contains reserved serialization keys: {}. These keys are reserved for internal use.",
                keys.join(", ")
            ),
            "input": value,
            "ctx": { "error": {} },
        }));
    }
}

fn missing(field: &str, body: &Map<String, Value>) -> Value {
    json!({
        "type": "missing",
        "loc": ["body", field],
        "msg": "Field required",
        "input": Value::Object(body.clone()),
    })
}

fn parse_create_body(bytes: &[u8]) -> Result<XcomCreateBody, ApiError> {
    let body = parse_body(bytes)?;
    let mut errors = Vec::new();
    let key = match body.get("key") {
        None => {
            errors.push(missing("key", &body));
            None
        }
        Some(Value::String(key)) => Some(key.clone()),
        Some(value) => {
            errors.push(field_error(
                "string_type",
                "key",
                "Input should be a valid string",
                value,
            ));
            None
        }
    };
    let value = match body.get("value") {
        None => {
            errors.push(missing("value", &body));
            None
        }
        Some(value) => {
            check_value(value, &mut errors);
            Some(value.clone())
        }
    };
    let map_index = parse_map_index(&body, &mut errors);
    let region_id = uuid_field(&body, "region_id", &mut errors);
    let region_index = parse_region_index(&body, &mut errors);
    errors.extend(extra_errors(&body, &CREATE_FIELDS));
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }
    Ok(XcomCreateBody {
        key: key.expect("validated key"),
        value: value.expect("validated value"),
        map_index,
        region_id,
        region_index,
    })
}

fn parse_update_body(bytes: &[u8]) -> Result<XcomUpdateBody, ApiError> {
    let body = parse_body(bytes)?;
    let mut errors = Vec::new();
    let value = match body.get("value") {
        None => {
            errors.push(missing("value", &body));
            None
        }
        Some(value) => {
            check_value(value, &mut errors);
            Some(value.clone())
        }
    };
    let map_index = parse_map_index(&body, &mut errors);
    let region_id = uuid_field(&body, "region_id", &mut errors);
    let region_index = parse_region_index(&body, &mut errors);
    errors.extend(extra_errors(&body, &UPDATE_FIELDS));
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }
    Ok(XcomUpdateBody {
        value: value.expect("validated value"),
        map_index,
        region_id,
        region_index,
    })
}

fn scope_error(error: crate::task_scope::Error) -> ApiError {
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
        _ => ApiError::Internal(error.body()),
    }
}

/// The predicate `select_producers(region_id=resolved, include_node_regions=true)` compiles to for
/// the resolved public scope (`models/xcom.py:649-665`).
const PRODUCER_PREDICATE: &str = "t.working_set \
    and (t.region_id = $4::uuid \
    or ($4::uuid = '00000000-0000-0000-0000-000000000000'::uuid \
        and exists (select 1 from dynamic_region r \
                    where r.id = t.region_id and r.dag_id = $1 and r.run_id = $2 \
                      and r.node_id = $3 and r.parent_region_id is null))) \
    and t.region_index = $5";

async fn db() -> Result<&'static PgPool, ApiError> {
    crate::task_state_store::db()
        .await
        .map_err(ApiError::Internal)
}

/// Pre-3.4 XCom rows live in `xcom_v1`; the reference reads both stores, while this port only
/// handles `xcom_v2`, so a database with legacy rows keeps using the reference for writes.
pub async fn has_legacy_rows() -> bool {
    let Some(pool) = airflow_db::pool().await else {
        return true;
    };
    sqlx::query_scalar::<_, bool>("select exists(select 1 from xcom_v1)")
        .fetch_one(pool)
        .await
        .unwrap_or(true)
}

async fn resolve(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    region_id: Option<Uuid>,
    region_index: Option<i32>,
) -> Result<crate::task_coordinates::ResolvedScope, ApiError> {
    let scope = crate::task_scope::Scope {
        map_index,
        region_id,
        region_index,
    };
    crate::task_coordinates::resolve_scope(dag_id, run_id, task_id, scope)
        .await
        .map_err(scope_error)
}

async fn dag_for_run_or_latest(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Option<(bool, Option<Value>)>, ApiError> {
    let run_version: Option<Option<String>> = sqlx::query_scalar(
        "select created_dag_version_id::text from dag_run where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await
    .map_err(|err| ApiError::Internal(err.to_string()))?;
    let run_exists = run_version.is_some();
    let mut data: Option<Value> = None;
    if let Some(Some(version)) = &run_version {
        data =
            sqlx::query_scalar("select data from serialized_dag where dag_version_id = $1::uuid")
                .bind(version)
                .fetch_optional(pool)
                .await
                .map_err(|err| ApiError::Internal(err.to_string()))?;
    }
    if data.is_none() {
        data = sqlx::query_scalar(
            "select s.data from dag_version v \
               join serialized_dag s on s.dag_version_id = v.id \
              where v.dag_id = $1 order by v.version_number desc limit 1",
        )
        .bind(dag_id)
        .fetch_optional(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    }
    Ok(data.map(|data| (run_exists, Some(data))))
}

async fn xcom_row(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    resolved: &crate::task_coordinates::ResolvedScope,
    key: &str,
) -> Result<Option<(String, Option<i32>)>, ApiError> {
    let sql = format!(
        "select x.task_instance_id::text as ti_id, x.mapped_length \
           from xcom_v2 x join task_instance t on t.id = x.task_instance_id \
          where t.dag_id = $1 and t.run_id = $2 and t.task_id = $3 and {PRODUCER_PREDICATE} \
            and x.key = $6 \
          order by x.timestamp desc limit 1"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(resolved.region_id.to_string())
        .bind(resolved.region_index)
        .bind(key)
        .fetch_optional(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    row.as_ref()
        .map(|row| {
            Ok((
                row.try_get::<String, _>("ti_id")
                    .map_err(|err| ApiError::Internal(err.to_string()))?,
                row.try_get::<Option<i32>, _>("mapped_length")
                    .map_err(|err| ApiError::Internal(err.to_string()))?,
            ))
        })
        .transpose()
}

async fn producer_id(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    resolved: &crate::task_coordinates::ResolvedScope,
) -> Result<Option<String>, ApiError> {
    let sql = format!(
        "select t.id::text as id from task_instance t \
          where t.dag_id = $1 and t.run_id = $2 and t.task_id = $3 and {PRODUCER_PREDICATE} \
          limit 2"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id)
        .bind(resolved.region_id.to_string())
        .bind(resolved.region_index)
        .fetch_all(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    if rows.len() > 1 {
        return Err(ApiError::Internal("Multiple rows were found".to_string()));
    }
    rows.first()
        .map(|row| {
            row.try_get::<String, _>("id")
                .map_err(|err| ApiError::Internal(err.to_string()))
        })
        .transpose()
}

async fn response(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    resolved: &crate::task_coordinates::ResolvedScope,
) -> Result<String, ApiError> {
    match crate::xcoms::xcom_detail_scoped(
        dag_id,
        run_id,
        task_id,
        key,
        resolved.region_id,
        resolved.region_index,
        crate::xcoms::XcomDetailOptions::default(),
    )
    .await
    {
        Ok(Some(detail)) => Ok(detail.to_json()),
        Ok(None) => Err(ApiError::Internal(
            "XCom disappeared after the write".to_string(),
        )),
        Err(err) => Err(ApiError::Internal(err)),
    }
}

pub async fn create(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    bytes: &[u8],
) -> Result<String, ApiError> {
    let body = parse_create_body(bytes)?;
    if body.key.starts_with(LOOP_XCOM_PREFIX) {
        return Err(ApiError::BadRequest("Reserved loop XCom key".to_string()));
    }
    let pool = db().await?;
    let Some((run_exists, dag_data)) = dag_for_run_or_latest(pool, dag_id, run_id).await? else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
    let dag = dag_data
        .as_ref()
        .and_then(|data| data.get("dag"))
        .cloned()
        .unwrap_or(Value::Null);
    let task_exists = dag
        .get("tasks")
        .and_then(Value::as_array)
        .is_some_and(|tasks| {
            tasks.iter().any(|task| {
                task.get("__var")
                    .and_then(|var| var.get("task_id"))
                    .and_then(Value::as_str)
                    == Some(task_id)
            })
        });
    if !task_exists {
        return Err(ApiError::NotFound(format!(
            "Task with ID: `{task_id}` not found in dag: `{dag_id}`"
        )));
    }
    if !run_exists {
        return Err(ApiError::NotFound(format!(
            "Dag Run with ID: `{run_id}` not found for dag: `{dag_id}`"
        )));
    }
    let resolved = resolve(
        dag_id,
        run_id,
        task_id,
        body.map_index,
        body.region_id,
        body.region_index,
    )
    .await?;
    if body.key.is_empty() {
        return Err(ApiError::Internal(EMPTY_KEY_ERROR.to_string()));
    }
    if xcom_row(pool, dag_id, run_id, task_id, &resolved, &body.key)
        .await?
        .is_some()
    {
        return Err(ApiError::Conflict(json!(format!(
            "The XCom with key: `{}` with mentioned task instance already exists.",
            body.key
        ))));
    }
    let Some(owner) = producer_id(pool, dag_id, run_id, task_id, &resolved).await? else {
        return Err(ApiError::BadRequest(format!(
            "Couldn't serialise the XCom with key: `{}`",
            body.key
        )));
    };
    sqlx::query(
        "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result, mapped_length) \
         values (gen_random_uuid(), $1::uuid, $2, $3, now(), false, null)",
    )
    .bind(&owner)
    .bind(&body.key)
    .bind(&body.value)
    .execute(pool)
    .await
    .map_err(|err| {
        if err
            .as_database_error()
            .is_some_and(|err| err.is_unique_violation())
        {
            ApiError::Conflict(json!(format!(
                "The XCom with key: `{}` with mentioned task instance already exists.",
                body.key
            )))
        } else {
            ApiError::Internal(err.to_string())
        }
    })?;
    response(dag_id, run_id, task_id, &body.key, &resolved).await
}

pub async fn update(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    bytes: &[u8],
) -> Result<String, ApiError> {
    let body = parse_update_body(bytes)?;
    if key.starts_with(LOOP_XCOM_PREFIX) {
        return Err(ApiError::BadRequest("Reserved loop XCom key".to_string()));
    }
    let resolved = resolve(
        dag_id,
        run_id,
        task_id,
        body.map_index,
        body.region_id,
        body.region_index,
    )
    .await?;
    let pool = db().await?;
    let Some((ti_id, _mapped_length)) =
        xcom_row(pool, dag_id, run_id, task_id, &resolved, key).await?
    else {
        return Err(ApiError::NotFound(format!(
            "The XCom with key: `{key}` with mentioned task instance doesn't exist."
        )));
    };
    sqlx::query(
        "update xcom_v2 set value = $2, \"timestamp\" = now(), dag_result = false \
         where task_instance_id = $1::uuid and key = $3",
    )
    .bind(&ti_id)
    .bind(&body.value)
    .bind(key)
    .execute(pool)
    .await
    .map_err(|err| ApiError::Internal(err.to_string()))?;
    response(dag_id, run_id, task_id, key, &resolved).await
}

pub async fn delete(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    query: &str,
) -> Result<(), ApiError> {
    let scope = crate::task_scope::parse(query, crate::task_scope::MapIndex::Query, &[])
        .map_err(scope_error)?;
    let resolved = crate::task_coordinates::resolve_scope(dag_id, run_id, task_id, scope)
        .await
        .map_err(scope_error)?;
    let pool = db().await?;
    let Some((ti_id, _)) = xcom_row(pool, dag_id, run_id, task_id, &resolved, key).await? else {
        return Err(ApiError::NotFound(format!(
            "The XCom with key: `{key}` with mentioned task instance doesn't exist."
        )));
    };
    sqlx::query("delete from xcom_v2 where task_instance_id = $1::uuid and key = $2")
        .bind(&ti_id)
        .bind(key)
        .execute(pool)
        .await
        .map_err(|err| ApiError::Internal(err.to_string()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bodies_follow_the_strict_xcom_models() {
        let parsed = parse_create_body(br#"{"key":"k","value":{"a":1},"map_index":2}"#).unwrap();
        assert_eq!(parsed.key, "k");
        assert_eq!(parsed.value, json!({"a": 1}));
        assert_eq!(parsed.map_index, 2);

        let error = parse_create_body(br#"{"key":"k"}"#).err().unwrap();
        assert_eq!(error.status(), 422);
        assert!(error.body().contains(r#""loc":["body","value"]"#));

        let error = parse_create_body(br#"{"key":"k","value":1,"extra":1}"#)
            .err()
            .unwrap();
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("extra_forbidden"));

        let error = parse_update_body(br#"{"value":{"__type":"dict","__var":{}}}"#)
            .err()
            .unwrap();
        assert_eq!(error.status(), 422);
        assert!(
            error
                .body()
                .contains("XCom value contains reserved serialization keys")
        );

        let error = parse_update_body(br#"{"value":"{\"__var\": 1}"}"#)
            .err()
            .unwrap();
        assert_eq!(error.status(), 422);
        assert!(error.body().contains("reserved serialization keys"));

        let error = parse_create_body(br#"{"key":"k","value":1,"map_index":"x"}"#)
            .err()
            .unwrap();
        assert!(error.body().contains("int_parsing"));
    }
}
