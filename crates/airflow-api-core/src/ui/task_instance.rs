//! Native reads and writes of the task-instance tabs (RT-16/RT-17/RT-18).
//!
//! Sources (Apache Airflow 3.4.0):
//! - `pages/XCom/XCom.tsx` reads `GET …/taskInstances/{task_id}/xcomEntries` and
//!   `GET …/xcomEntries/{xcom_key}`; its modal writes `POST`/`PATCH`/`DELETE` on the same route;
//! - `pages/TaskStateStore/TaskStateStore.tsx` reads `GET …/taskInstances/{task_id}/state-store`
//!   and its dialogs write the `PUT`/`DELETE` variants;
//! - `pages/TaskInstance/HITLResponse.tsx` reads
//!   `GET …/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}`.
//!
//! The xcom list route applies the filters the task-instance tab's filter bar sends; the domain
//! `airflow-dags` list keeps its narrower REST contract, so the filtered page query lives here.
//! The task state store and HITL reads reuse `airflow-dags` (one SQL path with the REST routes).
//! Region coordinates are not modelled (ADR-072): map indices address `region_index` under the
//! sentinel region, which is what an unmapped task instance uses.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::Row;

use airflow_dags::xcoms::{XcomCollection, XcomEntry};

use crate::error::ApiError;

const SENTINEL: &str = "00000000-0000-0000-0000-000000000000";
const LOOP_XCOM_PREFIX: &str = "_airflow_loop_";

/// The reference's `datetime.isoformat()` with the `Z` suffix (`airflow-dags` keeps its copy
/// private to the REST serializers).
fn isoformat_z(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(|dt| {
        let base = dt.format("%Y-%m-%dT%H:%M:%S").to_string();
        let micros = dt.timestamp_subsec_micros();
        if micros == 0 {
            format!("{base}Z")
        } else {
            format!("{base}.{micros:06}Z")
        }
    })
}

fn pairs(query: &str) -> Vec<(String, String)> {
    form_urlencoded::parse(query.as_bytes())
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect()
}

fn last(pairs: &[(String, String)], name: &str) -> Option<String> {
    pairs
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.clone())
}

fn int(name: &str, value: &str) -> Result<i64, ApiError> {
    value.parse::<i64>().map_err(|_| ApiError::Invalid {
        field: name.to_string(),
        input: value.to_string(),
        message: "Input should be a valid integer, unable to parse string as an integer"
            .to_string(),
        kind: "int_parsing",
    })
}

fn non_negative(name: &str, value: &str) -> Result<i64, ApiError> {
    let parsed = int(name, value)?;
    if parsed < 0 {
        return Err(ApiError::Invalid {
            field: name.to_string(),
            input: value.to_string(),
            message: "Input should be greater than or equal to 0".to_string(),
            kind: "greater_than_equal",
        });
    }
    Ok(parsed)
}

fn bool(name: &str, value: &str) -> Result<bool, ApiError> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" | "y" | "t" => Ok(true),
        "false" | "0" | "off" | "no" | "n" | "f" => Ok(false),
        _ => Err(ApiError::Invalid {
            field: name.to_string(),
            input: value.to_string(),
            message: "Input should be a valid boolean, unable to interpret input".to_string(),
            kind: "bool_parsing",
        }),
    }
}

fn datetime(name: &str, value: &str) -> Result<String, ApiError> {
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.to_utc().to_rfc3339())
        .map_err(|_| ApiError::Invalid {
            field: name.to_string(),
            input: value.to_string(),
            message: "Input should be a valid datetime".to_string(),
            kind: "datetime_parsing",
        })
}

/// `build_xcom_read_query`: the public map index and the Dag/task display names.
const XCOM_SELECT: &str = r#"
    select x.key, x."timestamp", dr.logical_date, t.region_index as map_index,
           t.task_id, t.dag_id, t.run_id,
           coalesce(d.dag_display_name, d.dag_id) as dag_display_name,
           coalesce(
               (select task->'__var'->>'task_display_name'
                from serialized_dag sd, jsonb_array_elements(sd.data->'dag'->'tasks') as task
                where sd.dag_id = t.dag_id
                  and task->'__var'->>'task_id' = t.task_id),
               t.task_id
           ) as task_display_name,
           dr.run_after, bt.team_name as team_name
    from xcom_v2 x
    join task_instance t on t.id = x.task_instance_id
    join dag_run dr on dr.dag_id = t.dag_id and dr.run_id = t.run_id
    join dag d on d.dag_id = t.dag_id
    left join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name
"#;

#[derive(Debug)]
struct XcomFilters {
    map_index: Option<i32>,
    exclude_internal_keys: bool,
    key: Option<String>,
    key_pattern: Option<String>,
    key_prefix_pattern: Option<String>,
    logical_date_gte: Option<String>,
    logical_date_lte: Option<String>,
    run_after_gte: Option<String>,
    run_after_lte: Option<String>,
    teams: Vec<String>,
}

#[derive(Debug, PartialEq)]
enum Bind {
    Text(String),
    Texts(Vec<String>),
}

impl XcomFilters {
    fn parse(query: &str) -> Result<Self, ApiError> {
        let pairs = pairs(query);
        let text = |name: &str| last(&pairs, name).filter(|value| !value.is_empty());
        Ok(Self {
            map_index: last(&pairs, "map_index")
                .map(|value| int("map_index", &value).map(|index| index as i32))
                .transpose()?,
            exclude_internal_keys: last(&pairs, "exclude_internal_keys")
                .map(|value| bool("exclude_internal_keys", &value))
                .transpose()?
                .unwrap_or(false),
            key: text("xcom_key"),
            key_pattern: text("xcom_key_pattern").map(|value| format!("%{value}%")),
            key_prefix_pattern: text("xcom_key_prefix_pattern").map(|value| format!("{value}%")),
            logical_date_gte: text("logical_date_gte")
                .map(|value| datetime("logical_date_gte", &value))
                .transpose()?,
            logical_date_lte: text("logical_date_lte")
                .map(|value| datetime("logical_date_lte", &value))
                .transpose()?,
            run_after_gte: text("run_after_gte")
                .map(|value| datetime("run_after_gte", &value))
                .transpose()?,
            run_after_lte: text("run_after_lte")
                .map(|value| datetime("run_after_lte", &value))
                .transpose()?,
            teams: pairs
                .iter()
                .filter(|(key, _)| key == "teams")
                .map(|(_, value)| value.clone())
                .collect(),
        })
    }

    /// `(where, binds)` with the table aliases of [`XCOM_SELECT`].
    fn where_clause(
        &self,
        dag_id: &str,
        run_id: &str,
        task_id: &str,
        readable_dags: Option<&std::collections::HashSet<String>>,
    ) -> (String, Vec<Bind>) {
        let mut clauses = Vec::new();
        let mut binds = Vec::new();
        fn push_text(
            clauses: &mut Vec<String>,
            binds: &mut Vec<Bind>,
            clause: &str,
            value: String,
        ) {
            binds.push(Bind::Text(value));
            clauses.push(format!("{clause}${}", binds.len()));
        }
        if dag_id != "~" {
            push_text(&mut clauses, &mut binds, "t.dag_id = ", dag_id.to_string());
        }
        if run_id != "~" {
            push_text(&mut clauses, &mut binds, "t.run_id = ", run_id.to_string());
        }
        if task_id != "~" {
            push_text(
                &mut clauses,
                &mut binds,
                "t.task_id = ",
                task_id.to_string(),
            );
        }
        if let Some(index) = self.map_index {
            push_text(
                &mut clauses,
                &mut binds,
                "t.region_index = ",
                index.to_string(),
            );
        }
        if self.exclude_internal_keys {
            clauses.push(format!("x.key not like '{LOOP_XCOM_PREFIX}%'"));
        }
        if let Some(key) = &self.key {
            push_text(&mut clauses, &mut binds, "x.key = ", key.clone());
        }
        if let Some(pattern) = &self.key_pattern {
            push_text(&mut clauses, &mut binds, "x.key ilike ", pattern.clone());
        }
        if let Some(pattern) = &self.key_prefix_pattern {
            push_text(&mut clauses, &mut binds, "x.key like ", pattern.clone());
        }
        for (clause, value) in [
            ("dr.logical_date >= ", &self.logical_date_gte),
            ("dr.logical_date <= ", &self.logical_date_lte),
            ("dr.run_after >= ", &self.run_after_gte),
            ("dr.run_after <= ", &self.run_after_lte),
        ] {
            if let Some(value) = value {
                let index = binds.len() + 1;
                binds.push(Bind::Text(value.clone()));
                clauses.push(format!("{clause}${index}::timestamptz"));
            }
        }
        if !self.teams.is_empty() {
            binds.push(Bind::Texts(self.teams.clone()));
            clauses.push(format!(
                "t.dag_id in (select d.dag_id from dag d \
                 join dag_bundle_team bt on bt.dag_bundle_name = d.bundle_name \
                 where bt.team_name = any(${}))",
                binds.len()
            ));
        }
        if let Some(ids) = readable_dags {
            binds.push(Bind::Texts(ids.iter().cloned().collect()));
            clauses.push(format!("t.dag_id = any(${})", binds.len()));
        }
        if clauses.is_empty() {
            (String::new(), binds)
        } else {
            (format!(" where {}", clauses.join(" and ")), binds)
        }
    }
}

/// `GET …/taskInstances/{task_id}/xcomEntries` narrowed to one task instance.
pub async fn xcom_entries(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    query: &str,
    readable_dags: Option<&std::collections::HashSet<String>>,
) -> Result<String, ApiError> {
    let pairs = pairs(query);
    let limit = last(&pairs, "limit")
        .map(|value| non_negative("limit", &value))
        .transpose()?
        .unwrap_or(50)
        .min(100);
    let offset = last(&pairs, "offset")
        .map(|value| non_negative("offset", &value))
        .transpose()?
        .unwrap_or(0);
    // `order_by` is accepted only in the shapes the page sends; the default reference order is
    // the primary-key tuple below.
    let direction = last(&pairs, "order_by")
        .map(|value| {
            let descending = value.starts_with('-');
            let name = value.trim_start_matches('-');
            if !matches!(
                name,
                "key" | "timestamp" | "task_id" | "run_id" | "map_index"
            ) {
                return Err(ApiError::BadRequest(format!(
                    "Invalid order_by column: {name}"
                )));
            }
            Ok((name.to_string(), descending))
        })
        .transpose()?;
    let filters = XcomFilters::parse(query)?;
    let (where_sql, binds) = filters.where_clause(dag_id, run_id, task_id, readable_dags);
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;

    let count_sql = format!(
        "select count(*) from xcom_v2 x \
         join task_instance t on t.id = x.task_instance_id \
         join dag_run dr on dr.dag_id = t.dag_id and dr.run_id = t.run_id \
         join dag d on d.dag_id = t.dag_id{where_sql}"
    );
    let mut count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(count_sql));
    for value in &binds {
        count = match value {
            Bind::Text(value) => count.bind(value.as_str()),
            Bind::Texts(values) => count.bind(values.as_slice()),
        };
    }
    let total_entries = count.fetch_one(pool).await?;

    let order_sql = match direction {
        Some((name, descending)) => {
            let direction = if descending { "desc" } else { "asc" };
            match name.as_str() {
                "key" => format!(" order by x.key {direction}"),
                "timestamp" => format!(" order by x.\"timestamp\" {direction}"),
                "task_id" => format!(" order by t.task_id {direction}"),
                "run_id" => format!(" order by t.run_id {direction}"),
                _ => format!(" order by t.region_index {direction}"),
            }
        }
        None => " order by t.dag_id, t.task_id, t.run_id, t.region_id, t.region_index, x.key"
            .to_string(),
    };
    let limit_at = binds.len() + 1;
    let offset_at = limit_at + 1;
    let sql = format!("{XCOM_SELECT}{where_sql}{order_sql} limit ${limit_at} offset ${offset_at}");
    let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql));
    for value in &binds {
        rows = match value {
            Bind::Text(value) => rows.bind(value.as_str()),
            Bind::Texts(values) => rows.bind(values.as_slice()),
        };
    }
    let rows = rows.bind(limit).bind(offset).fetch_all(pool).await?;
    let mut xcom_entries = Vec::with_capacity(rows.len());
    for row in &rows {
        xcom_entries.push(XcomEntry {
            key: row.try_get("key")?,
            timestamp: isoformat_z(row.try_get("timestamp")?),
            logical_date: isoformat_z(row.try_get("logical_date")?),
            map_index: row.try_get("map_index")?,
            region_id: None,
            region_index: None,
            task_id: row.try_get("task_id")?,
            dag_id: row.try_get("dag_id")?,
            run_id: row.try_get("run_id")?,
            dag_display_name: row.try_get("dag_display_name")?,
            task_display_name: row.try_get("task_display_name")?,
            run_after: isoformat_z(row.try_get("run_after")?),
            team_name: if airflow_config::multi_team() {
                row.try_get("team_name")?
            } else {
                None
            },
        });
    }
    Ok(XcomCollection {
        xcom_entries,
        total_entries,
    }
    .to_json())
}

/// `GET …/xcomEntries/{xcom_key}` with the raw stored value (`deserialize=false`).
pub async fn xcom_entry(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: i32,
) -> Result<Option<String>, ApiError> {
    airflow_dags::xcom_detail(dag_id, run_id, task_id, key, map_index)
        .await
        .map(|detail| detail.map(|detail| detail.to_json()))
        .map_err(ApiError::Internal)
}

/// `reject_reserved_xcom_key` (`common/xcom.py:24`): only loop gates may write these keys.
fn reject_reserved_loop_key(key: &str) -> Result<(), ApiError> {
    if key.starts_with(LOOP_XCOM_PREFIX) {
        return Err(ApiError::BadRequest("Reserved loop XCom key".to_string()));
    }
    Ok(())
}

/// `POST …/xcomEntries`.
pub async fn xcom_create(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    body: &[u8],
) -> Result<String, ApiError> {
    let body: Value = serde_json::from_slice(body).map_err(|_| ApiError::Invalid {
        field: "body".to_string(),
        input: String::new(),
        message: "JSON decode error".to_string(),
        kind: "json_invalid",
    })?;
    let object = body
        .as_object()
        .ok_or_else(|| ApiError::BadRequest("XCom body must be an object".to_string()))?;
    let key = object
        .get("key")
        .and_then(Value::as_str)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| ApiError::BadRequest("XCom key must be a non-empty string".to_string()))?;
    reject_reserved_loop_key(key)?;
    let value = object.get("value").cloned().unwrap_or(Value::Null);
    crate::ui::hitl::check_reserved_keys(&value, "value")?;
    let map_index = object
        .get("map_index")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    insert_xcom(dag_id, run_id, task_id, key, &value, map_index as i32).await
}

/// `PATCH …/xcomEntries/{xcom_key}`.
pub async fn xcom_update(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    body: &[u8],
) -> Result<String, ApiError> {
    let body: Value = serde_json::from_slice(body).map_err(|_| ApiError::Invalid {
        field: "body".to_string(),
        input: String::new(),
        message: "JSON decode error".to_string(),
        kind: "json_invalid",
    })?;
    let object = body
        .as_object()
        .ok_or_else(|| ApiError::BadRequest("XCom body must be an object".to_string()))?;
    reject_reserved_loop_key(key)?;
    let value = object.get("value").cloned().unwrap_or(Value::Null);
    crate::ui::hitl::check_reserved_keys(&value, "value")?;
    let map_index = object
        .get("map_index")
        .and_then(Value::as_i64)
        .unwrap_or(-1) as i32;
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let ti_id = xcom_task_instance(pool, dag_id, run_id, task_id, map_index).await?;
    let updated = sqlx::query(
        "update xcom_v2 set value = $2, \"timestamp\" = now() \
         where task_instance_id = $1::uuid and key = $3",
    )
    .bind(&ti_id)
    .bind(&value)
    .bind(key)
    .execute(pool)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(ApiError::Response {
            status: 404,
            message: format!(
                "The XCom with key: `{key}` with mentioned task instance doesn't exist."
            ),
        });
    }
    xcom_entry(dag_id, run_id, task_id, key, map_index)
        .await?
        .ok_or_else(|| ApiError::Internal("XCom disappeared after the update".to_string()))
}

/// `DELETE …/xcomEntries/{xcom_key}`.
pub async fn xcom_delete(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    map_index: i32,
) -> Result<(), ApiError> {
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let ti_id = xcom_task_instance(pool, dag_id, run_id, task_id, map_index).await?;
    let deleted = sqlx::query("delete from xcom_v2 where task_instance_id = $1::uuid and key = $2")
        .bind(&ti_id)
        .bind(key)
        .execute(pool)
        .await?;
    if deleted.rows_affected() == 0 {
        return Err(ApiError::Response {
            status: 404,
            message: format!(
                "The XCom with key: `{key}` with mentioned task instance doesn't exist."
            ),
        });
    }
    Ok(())
}

async fn xcom_task_instance(
    pool: &sqlx::PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
) -> Result<String, ApiError> {
    let row = sqlx::query(
        "select id::text as id from task_instance \
         where dag_id = $1 and run_id = $2 and task_id = $3 \
           and region_id = $4::uuid and region_index = $5",
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(task_id)
    .bind(SENTINEL)
    .bind(map_index)
    .fetch_optional(pool)
    .await?;
    row.map(|row| row.try_get("id"))
        .transpose()?
        .ok_or_else(|| ApiError::Response {
            status: 404,
            message: format!(
                "The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found"
            ),
        })
}

async fn insert_xcom(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    value: &Value,
    map_index: i32,
) -> Result<String, ApiError> {
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let ti_id = xcom_task_instance(pool, dag_id, run_id, task_id, map_index).await?;
    let exists: bool = sqlx::query_scalar(
        "select exists (select 1 from xcom_v2 where task_instance_id = $1::uuid and key = $2)",
    )
    .bind(&ti_id)
    .bind(key)
    .fetch_one(pool)
    .await?;
    if exists {
        return Err(ApiError::Response {
            status: 409,
            message: format!(
                "The XCom with key: `{key}` with mentioned task instance already exists."
            ),
        });
    }
    sqlx::query(
        "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result, mapped_length) \
         values (gen_random_uuid(), $1::uuid, $2, $3, now(), false, null)",
    )
    .bind(&ti_id)
    .bind(key)
    .bind(value)
    .execute(pool)
    .await?;
    xcom_entry(dag_id, run_id, task_id, key, map_index)
        .await?
        .ok_or_else(|| ApiError::Internal("XCom disappeared after the insert".to_string()))
}

fn task_store_error(error: airflow_dags::task_state_store::Error) -> ApiError {
    let status = error.status();
    let body: Value = serde_json::from_str(&error.body())
        .unwrap_or_else(|_| serde_json::json!({ "detail": error.body() }));
    let message = match body.get("detail") {
        Some(Value::String(message)) => message.clone(),
        Some(detail) => detail.to_string(),
        None => error.body(),
    };
    ApiError::Response { status, message }
}

fn task_store_scope(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    query: &str,
) -> Result<airflow_dags::task_state_store::Scope, ApiError> {
    airflow_dags::task_state_store::scope(dag_id, run_id, task_id, query).map_err(task_store_error)
}

fn missing_dag_run(dag_id: &str, run_id: &str) -> ApiError {
    ApiError::Response {
        status: 404,
        message: format!("The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"),
    }
}

/// `GET …/taskInstances/{task_id}/state-store`.
pub async fn task_state_store_list(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    query: &str,
) -> Result<String, ApiError> {
    let scope = task_store_scope(dag_id, run_id, task_id, query)?;
    let (limit, offset) = airflow_dags::task_state_store::page(query).map_err(task_store_error)?;
    let pool = airflow_dags::task_state_store::db()
        .await
        .map_err(ApiError::Internal)?;
    if !airflow_dags::task_state_store::task_instance_exists(pool, &scope, false).await? {
        return Err(ApiError::Response {
            status: 404,
            message: airflow_dags::task_state_store::missing_task_instance(&scope, false),
        });
    }
    airflow_dags::task_state_store::list(pool, &scope, limit, offset)
        .await
        .map(|collection| collection.to_json())
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// `PUT …/state-store/{key}`.
pub async fn task_state_store_put(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    query: &str,
    bytes: &[u8],
) -> Result<(), ApiError> {
    let scope = task_store_scope(dag_id, run_id, task_id, query)?;
    let (value, expiry) =
        airflow_dags::task_state_store::put_body(bytes).map_err(task_store_error)?;
    let expires_at =
        airflow_dags::task_state_store::resolve_expiry(&expiry).map_err(task_store_error)?;
    let pool = airflow_dags::task_state_store::db()
        .await
        .map_err(ApiError::Internal)?;
    if !airflow_dags::task_state_store::task_instance_exists(pool, &scope, false).await? {
        return Err(ApiError::Response {
            status: 404,
            message: airflow_dags::task_state_store::missing_task_instance(&scope, false),
        });
    }
    if airflow_dags::task_state_store::put(pool, &scope, key, &value, expires_at).await? {
        Ok(())
    } else {
        Err(missing_dag_run(dag_id, run_id))
    }
}

/// `DELETE …/state-store/{key}`.
pub async fn task_state_store_delete(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    key: &str,
    query: &str,
) -> Result<(), ApiError> {
    let scope = task_store_scope(dag_id, run_id, task_id, query)?;
    let pool = airflow_dags::task_state_store::db()
        .await
        .map_err(ApiError::Internal)?;
    if !airflow_dags::task_state_store::task_instance_exists(pool, &scope, false).await? {
        return Err(ApiError::Response {
            status: 404,
            message: airflow_dags::task_state_store::missing_task_instance(&scope, false),
        });
    }
    airflow_dags::task_state_store::delete_key(pool, &scope, key)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// `DELETE …/state-store`.
pub async fn task_state_store_clear(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    query: &str,
) -> Result<(), ApiError> {
    let scope = task_store_scope(dag_id, run_id, task_id, query)?;
    let all_map_indices =
        airflow_dags::task_state_store::all_map_indices(query).map_err(task_store_error)?;
    let pool = airflow_dags::task_state_store::db()
        .await
        .map_err(ApiError::Internal)?;
    if !airflow_dags::task_state_store::task_instance_exists(pool, &scope, all_map_indices).await? {
        return Err(ApiError::Response {
            status: 404,
            message: airflow_dags::task_state_store::missing_task_instance(&scope, all_map_indices),
        });
    }
    airflow_dags::task_state_store::clear(pool, &scope, all_map_indices)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// `GET …/{map_index}/hitlDetails/tries/{try_number}`; `query` carries the region coordinates.
pub async fn task_instance_hitl_try(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    map_index: i32,
    try_number: i32,
    query: &str,
) -> Result<String, ApiError> {
    let address =
        airflow_dags::hitl::address(map_index, query).map_err(super::hitl::param_error)?;
    match airflow_dags::hitl::one_try(dag_id, run_id, task_id, address, try_number)
        .await
        .map_err(ApiError::Internal)?
    {
        airflow_dags::hitl::Lookup::Found(detail) => Ok(detail.to_json()),
        airflow_dags::hitl::Lookup::NoTaskInstance => Err(ApiError::Response {
            status: 404,
            message: format!(
                "The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found"
            ),
        }),
        airflow_dags::hitl::Lookup::NoDetail(id) => Err(ApiError::Response {
            status: 404,
            message: format!(
                "Human-in-the-loop detail does not exist for Task Instance with id {id}"
            ),
        }),
    }
}

fn db_unavailable() -> ApiError {
    ApiError::Internal("database unavailable".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_filter_query_keeps_repeated_values_last_wins() {
        let filters = XcomFilters::parse(
            "map_index=2&exclude_internal_keys=true&xcom_key=a&xcom_key=b\
             &logical_date_gte=2026-01-15T00%3A00%3A00Z",
        )
        .unwrap();
        assert_eq!(filters.map_index, Some(2));
        assert!(filters.exclude_internal_keys);
        assert_eq!(filters.key.as_deref(), Some("b"));
        assert_eq!(
            filters.logical_date_gte.as_deref(),
            Some("2026-01-15T00:00:00+00:00")
        );
        let (where_sql, binds) = filters.where_clause("d", "r", "t", None);
        assert!(where_sql.contains("t.region_index = $4"));
        assert!(where_sql.contains("x.key not like"));
        assert!(
            binds
                .iter()
                .any(|bind| matches!(bind, Bind::Text(value) if value == "b"))
        );
    }

    #[test]
    fn wildcard_scope_without_filters_leaves_no_where() {
        let (sql, binds) = XcomFilters::parse("")
            .unwrap()
            .where_clause("~", "~", "~", None);
        assert_eq!(sql, "");
        assert!(binds.is_empty());
    }

    #[test]
    fn an_unparsable_map_index_is_a_422() {
        let error = XcomFilters::parse("map_index=nope").unwrap_err();
        assert_eq!(error.status(), 422);
    }

    #[test]
    fn reserved_loop_xcom_keys_are_rejected() {
        let error = reject_reserved_loop_key("_airflow_loop_decision_reason").unwrap_err();
        assert_eq!(error.status(), 400);
        assert_eq!(error.body(), r#"{"detail":"Reserved loop XCom key"}"#);
        reject_reserved_loop_key("_airflow_loop").unwrap();
        reject_reserved_loop_key("plain").unwrap();
    }
}
