//! `/api/v2/assets/{asset_id}/state-store[...]`.
//!
//! Sources: `core_api/routes/public/asset_state_store.py:36-205` (asset existence, list/get,
//! the API writer kind, delete/clear), `core_api/datamodels/asset_state_store.py:32-83` (field
//! order, `last_updated_by`, the strict body) and `state/metastore.py:95-128,332-372` (writer
//! attribution and the `(asset_id, key)` upsert). The Core API write is always kind `api` with no
//! execution identity.

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::isoformat_z_opt;

const SENTINEL: &str = "00000000-0000-0000-0000-000000000000";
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

    pub fn detail(status: u16, message: impl Into<String>) -> Self {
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

    pub fn path_int(raw: &str) -> Self {
        Error::field(
            422,
            "int_parsing",
            &["path", "asset_id"],
            "Input should be a valid integer, unable to parse string as an integer",
            json!(raw),
        )
    }

    pub fn query_int(name: &str, raw: &str) -> Self {
        Error::field(
            422,
            "int_parsing",
            &["query", name],
            "Input should be a valid integer, unable to parse string as an integer",
            json!(raw),
        )
    }

    pub fn query_ge(name: &str, raw: &str) -> Self {
        let mut error = Error::field(
            422,
            "greater_than_equal",
            &["query", name],
            "Input should be greater than or equal to 0",
            json!(raw),
        );
        if let Ok(mut body) = serde_json::from_str::<Value>(&error.body) {
            body["detail"][0]["ctx"] = json!({ "ge": 0 });
            error.body = body.to_string();
        }
        error
    }

    pub fn body_value(message: &str) -> Self {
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
        Error::field(
            422,
            "extra_forbidden",
            &["body", field],
            "Extra inputs are not permitted",
            input,
        )
    }
}

pub fn missing_asset(asset_id: i32) -> String {
    json!({ "detail": format!("Asset with id {asset_id} not found") }).to_string()
}

pub fn missing_key(key: &str) -> String {
    json!({ "detail": format!("Asset state store key '{key}' not found") }).to_string()
}

fn last_updated_by(row: &sqlx::postgres::PgRow) -> Result<Option<LastUpdatedBy>, sqlx::Error> {
    let Some(kind) = row.try_get::<Option<String>, _>("last_updated_by_kind")? else {
        return Ok(None);
    };
    let region_id: Option<String> = row.try_get("last_updated_by_region_id")?;
    let region_index: Option<i32> = row.try_get("last_updated_by_region_index")?;
    let (region_id, region_index) = match region_id {
        Some(region_id) if region_id != SENTINEL => (Some(region_id), region_index),
        _ => (None, None),
    };
    Ok(Some(LastUpdatedBy {
        kind,
        dag_id: row.try_get("last_updated_by_dag_id")?,
        run_id: row.try_get("last_updated_by_run_id")?,
        task_id: row.try_get("last_updated_by_task_id")?,
        map_index: row.try_get("last_updated_by_map_index")?,
        task_instance_id: row.try_get("last_updated_by_task_instance_id")?,
        region_id,
        region_index,
        try_number: row.try_get("last_updated_by_try_number")?,
    }))
}

#[derive(Debug, Serialize)]
pub struct LastUpdatedBy {
    pub kind: String,
    pub dag_id: Option<String>,
    pub run_id: Option<String>,
    pub task_id: Option<String>,
    pub map_index: Option<i32>,
    pub task_instance_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region_index: Option<i32>,
    pub try_number: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct Entry {
    pub key: String,
    pub value: Value,
    pub updated_at: String,
    pub last_updated_by: Option<LastUpdatedBy>,
}

#[derive(Debug, Serialize)]
pub struct Collection {
    pub asset_state_store: Vec<Entry>,
    pub total_entries: i64,
}

impl Collection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("AssetStateStoreCollection always serialises")
    }
}

impl Entry {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("AssetStateStoreEntry always serialises")
    }
}

fn entry_from_row(row: &sqlx::postgres::PgRow) -> Result<Entry, sqlx::Error> {
    let stored: String = row.try_get("value")?;
    let value: Value =
        serde_json::from_str(&stored).map_err(|err| sqlx::Error::Decode(Box::new(err)))?;
    Ok(Entry {
        key: row.try_get("key")?,
        value,
        updated_at: isoformat_z_opt(row.try_get::<Option<DateTime<Utc>>, _>("updated_at")?)
            .unwrap_or_default(),
        last_updated_by: last_updated_by(row)?,
    })
}

const COLUMNS: &str = "key, value, updated_at, last_updated_by_kind, last_updated_by_dag_id, \
     last_updated_by_run_id, last_updated_by_task_id, last_updated_by_map_index, \
     last_updated_by_task_instance_id::text as last_updated_by_task_instance_id, \
     last_updated_by_region_id::text as last_updated_by_region_id, \
     last_updated_by_region_index, last_updated_by_try_number";

pub async fn asset_exists(pool: &PgPool, asset_id: i32) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("select exists (select 1 from asset where id = $1)")
        .bind(asset_id)
        .fetch_one(pool)
        .await
}

/// `QueryLimit`/`QueryOffset` with the same defaults as the task store.
pub fn page(query: &str) -> Result<(i64, i64), Error> {
    let last = |name: &str| -> Option<String> {
        query
            .split('&')
            .filter(|pair| !pair.is_empty())
            .filter_map(|pair| {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                (crate::port::percent_decode(key) == name)
                    .then(|| crate::port::percent_decode(value))
            })
            .next_back()
    };
    let number = |name: &str| -> Result<Option<i64>, Error> {
        let Some(raw) = last(name) else {
            return Ok(None);
        };
        let parsed = raw.parse::<i128>().map_err(|_| Error::path_int(&raw))?;
        if parsed < 0 {
            return Err(Error::query_ge(name, &raw));
        }
        Ok(Some(parsed.min(i64::MAX as i128) as i64))
    };
    let limit = number("limit")?.unwrap_or(50).min(100);
    let offset = number("offset")?.unwrap_or(0);
    Ok((limit, offset))
}

pub async fn list(
    pool: &PgPool,
    asset_id: i32,
    limit: i64,
    offset: i64,
) -> Result<Collection, sqlx::Error> {
    let total_entries: i64 =
        sqlx::query_scalar("select count(*) from asset_state_store where asset_id = $1")
            .bind(asset_id)
            .fetch_one(pool)
            .await?;
    let sql = format!(
        "select {COLUMNS} from asset_state_store where asset_id = $1 \
         order by key asc limit $2 offset $3"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(asset_id)
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await?;
    let mut asset_state_store = Vec::with_capacity(rows.len());
    for row in &rows {
        asset_state_store.push(entry_from_row(row)?);
    }
    Ok(Collection {
        asset_state_store,
        total_entries,
    })
}

pub async fn get(pool: &PgPool, asset_id: i32, key: &str) -> Result<Option<Entry>, sqlx::Error> {
    let sql = format!("select {COLUMNS} from asset_state_store where asset_id = $1 and key = $2");
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(asset_id)
        .bind(key)
        .fetch_optional(pool)
        .await?;
    row.as_ref().map(entry_from_row).transpose()
}

fn check_bytes(value: &Value) -> Result<(), Error> {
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
    Ok(())
}

/// `AssetStateStoreBody`: strict, `value` only, non-null.
pub fn put_body(bytes: &[u8]) -> Result<Value, Error> {
    let map = match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Object(map)) => map,
        Ok(other) => {
            return Err(Error::field(
                422,
                "model_attributes_type",
                &["body"],
                "Input should be a valid dictionary or object to extract fields from",
                other,
            ));
        }
        Err(_) => {
            return Err(Error::field(
                422,
                "json_invalid",
                &["body"],
                "JSON decode error",
                json!({}),
            ));
        }
    };
    if let Some(field) = map.keys().find(|key| *key != "value") {
        return Err(Error::extra(field, map[field].clone()));
    }
    let Some(value) = map.get("value") else {
        return Err(Error::field(
            422,
            "missing",
            &["body", "value"],
            "Field required",
            Value::Object(map),
        ));
    };
    if value.is_null() {
        return Err(Error::body_value("value cannot be null"));
    }
    check_bytes(value)?;
    Ok(value.clone())
}

pub async fn put(
    pool: &PgPool,
    asset_id: i32,
    key: &str,
    value: &Value,
) -> Result<(), sqlx::Error> {
    let value = airflow_daghash::python_json(value);
    sqlx::query(
        r#"
        insert into asset_state_store (
            asset_id, key, value, updated_at, last_updated_by_kind, last_updated_by_dag_id,
            last_updated_by_run_id, last_updated_by_task_id, last_updated_by_map_index,
            last_updated_by_task_instance_id, last_updated_by_region_id,
            last_updated_by_region_index, last_updated_by_try_number
        ) values ($1, $2, $3, $4, 'api', null, null, null, null, null, null, null, null)
        on conflict (asset_id, key) do update
           set value = excluded.value, updated_at = excluded.updated_at,
               last_updated_by_kind = excluded.last_updated_by_kind,
               last_updated_by_dag_id = excluded.last_updated_by_dag_id,
               last_updated_by_run_id = excluded.last_updated_by_run_id,
               last_updated_by_task_id = excluded.last_updated_by_task_id,
               last_updated_by_map_index = excluded.last_updated_by_map_index,
               last_updated_by_task_instance_id = excluded.last_updated_by_task_instance_id,
               last_updated_by_region_id = excluded.last_updated_by_region_id,
               last_updated_by_region_index = excluded.last_updated_by_region_index,
               last_updated_by_try_number = excluded.last_updated_by_try_number
        "#,
    )
    .bind(asset_id)
    .bind(key)
    .bind(value)
    .bind(Utc::now())
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn delete_key(pool: &PgPool, asset_id: i32, key: &str) -> Result<(), sqlx::Error> {
    sqlx::query("delete from asset_state_store where asset_id = $1 and key = $2")
        .bind(asset_id)
        .bind(key)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn clear(pool: &PgPool, asset_id: i32) -> Result<(), sqlx::Error> {
    sqlx::query("delete from asset_state_store where asset_id = $1")
        .bind(asset_id)
        .execute(pool)
        .await?;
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
    fn a_null_value_is_rejected() {
        let err = put_body(br#"{"value":null}"#).unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("value cannot be null"));
    }

    #[test]
    fn expires_at_is_not_part_of_the_asset_body() {
        let err = put_body(br#"{"value":1,"expires_at":null}"#).unwrap_err();
        assert!(err.body().contains("Extra inputs are not permitted"));
    }

    #[test]
    fn the_asset_404_is_repr_of_the_integer() {
        assert_eq!(
            missing_asset(42),
            r#"{"detail":"Asset with id 42 not found"}"#
        );
    }
}
