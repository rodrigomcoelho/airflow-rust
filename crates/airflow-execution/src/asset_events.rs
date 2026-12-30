//! `GET /execution/asset-events/by-asset` and `/by-asset-alias`.
//!
//! Sources: `execution_api/routes/asset_events.py:45-230` (joins, filters, order and the missing
//! parameter error), `datamodels/asset_event.py:27-56` (`AssetEventResponse` and
//! `DagRunAssetReference`), and `models/asset.py:912-922` (the `dagrun_asset_event` and
//! `asset_alias_asset_event` associations).

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::{ExecutionError, isoformat_utc};

/// The query of `by-asset` (the alias route uses `alias_name` through [`alias`]).
pub struct Query {
    pub after: Option<DateTime<Utc>>,
    pub before: Option<DateTime<Utc>>,
    pub ascending: bool,
    pub limit: Option<i64>,
    pub extra: Vec<(String, String)>,
    pub partition_key: Option<String>,
    pub partition_key_regexp: Option<String>,
}

/// `RegexpParam.__init__` (`common/parameters/search.py:304-314`): regex filters are disabled until
/// `[api] regexp_query_timeout` is positive, and that same value bounds the statement.
fn regexp_timeout_millis() -> Option<i64> {
    airflow_config::get("api", "regexp_query_timeout")
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|seconds| *seconds > 0.0)
        .map(|seconds| (seconds * 1000.0).max(1.0) as i64)
}

fn regexp_enabled() -> bool {
    regexp_timeout_millis().is_some()
}

impl Default for Query {
    fn default() -> Self {
        Query {
            after: None,
            before: None,
            ascending: true,
            limit: None,
            extra: Vec::new(),
            partition_key: None,
            partition_key_regexp: None,
        }
    }
}

fn event_json(row: &sqlx::postgres::PgRow, created: Value) -> Result<Value, sqlx::Error> {
    Ok(json!({
        "id": row.try_get::<i32, _>("id")?,
        "timestamp": isoformat_utc(row.try_get("timestamp")?),
        "extra": row.try_get::<Option<Value>, _>("extra")?,
        "asset": {
            "name": row.try_get::<String, _>("asset_name")?,
            "uri": row.try_get::<String, _>("asset_uri")?,
            "group": row.try_get::<String, _>("asset_group")?,
            "extra": row.try_get::<Option<Value>, _>("asset_extra")?,
        },
        "created_dagruns": created,
        "source_task_id": row.try_get::<Option<String>, _>("source_task_id")?,
        "source_dag_id": row.try_get::<Option<String>, _>("source_dag_id")?,
        "source_run_id": row.try_get::<Option<String>, _>("source_run_id")?,
        "source_map_index": row.try_get::<Option<i32>, _>("source_map_index")?,
        "partition_key": row.try_get::<Option<String>, _>("partition_key")?,
    }))
}

/// `created_dagruns`: the runs that consumed each event (`models/asset.py:912-916`), read in one
/// query for the whole answer.
async fn created_dagruns(
    pool: &PgPool,
    event_ids: &[i32],
) -> Result<HashMap<i32, Vec<Value>>, ExecutionError> {
    let rows = sqlx::query(
        r#"
        select dae.event_id, d.dag_id, d.run_id, d.logical_date, d.start_date, d.end_date,
               d.state, d.data_interval_start, d.data_interval_end, d.partition_key
          from dagrun_asset_event dae
          join dag_run d on d.id = dae.dag_run_id
         where dae.event_id = any($1)
         order by d.id
        "#,
    )
    .bind(event_ids)
    .fetch_all(pool)
    .await?;
    let mut runs: HashMap<i32, Vec<Value>> = HashMap::new();
    for row in &rows {
        runs.entry(row.try_get("event_id")?)
            .or_default()
            .push(json!({
                "run_id": row.try_get::<String, _>("run_id")?,
                "dag_id": row.try_get::<String, _>("dag_id")?,
                "logical_date": isoformat_utc(row.try_get("logical_date")?),
                "start_date": isoformat_utc(row.try_get("start_date")?),
                "end_date": isoformat_utc(row.try_get("end_date")?),
                "state": row.try_get::<Option<String>, _>("state")?,
                "data_interval_start": isoformat_utc(row.try_get("data_interval_start")?),
                "data_interval_end": isoformat_utc(row.try_get("data_interval_end")?),
                "partition_key": row.try_get::<Option<String>, _>("partition_key")?,
            }));
    }
    Ok(runs)
}

enum Bind {
    Text(String),
    Timestamp(DateTime<Utc>),
    Json(Value),
}

async fn run(
    pool: &PgPool,
    filter: String,
    binds: Vec<Bind>,
    query: &Query,
) -> Result<Value, ExecutionError> {
    let order = if query.ascending { "asc" } else { "desc" };
    let mut sql = format!(
        r#"
        select e.id, e.timestamp, e.extra, e.source_task_id, e.source_dag_id, e.source_run_id,
               e.source_map_index, e.partition_key,
               a.name as asset_name, a.uri as asset_uri, a."group" as asset_group,
               a.extra as asset_extra
          from asset_event e
          join asset a on a.id = e.asset_id
         where {filter}
         order by e.timestamp {order}
        "#
    );
    if let Some(limit) = query.limit.filter(|limit| *limit > 0) {
        sql.push_str(&format!(" limit {limit}"));
    }
    let mut statement = sqlx::query(sqlx::AssertSqlSafe(sql));
    for bind in binds {
        statement = match bind {
            Bind::Text(text) => statement.bind(text),
            Bind::Timestamp(value) => statement.bind(value),
            Bind::Json(value) => statement.bind(value),
        };
    }
    // `apply_regex_query_timeout` (`common/parameters/search.py:304-314`): the regex engine runs in
    // the database, so the pattern's runtime must be bounded or it is a ReDoS.
    let timeout = query
        .partition_key_regexp
        .as_ref()
        .and_then(|_| regexp_timeout_millis());
    let rows = match timeout {
        Some(millis) => {
            let mut tx = pool.begin().await?;
            sqlx::query("select set_config('statement_timeout', $1, true)")
                .bind(format!("{millis}ms"))
                .execute(&mut *tx)
                .await?;
            let rows = statement.fetch_all(&mut *tx).await?;
            tx.commit().await?;
            rows
        }
        None => statement.fetch_all(pool).await?,
    };
    let ids = rows
        .iter()
        .map(|row| row.try_get("id"))
        .collect::<Result<Vec<i32>, _>>()?;
    let mut runs = created_dagruns(pool, &ids).await?;
    let mut events = Vec::with_capacity(rows.len());
    for (row, id) in rows.iter().zip(ids) {
        let created = runs.remove(&id).unwrap_or_default();
        events.push(event_json(row, Value::Array(created))?);
    }
    Ok(json!({ "asset_events": events }))
}

/// The filters shared by both routes: time range, partition, extra.
fn filters(
    query: &Query,
    mut conditions: Vec<String>,
    mut binds: Vec<Bind>,
) -> (Vec<String>, Vec<Bind>) {
    if let Some(after) = query.after {
        conditions.push(format!("e.timestamp >= ${}", binds.len() + 1));
        binds.push(Bind::Timestamp(after));
    }
    if let Some(before) = query.before {
        conditions.push(format!("e.timestamp <= ${}", binds.len() + 1));
        binds.push(Bind::Timestamp(before));
    }
    if let Some(partition) = &query.partition_key {
        conditions.push(format!("e.partition_key = ${}", binds.len() + 1));
        binds.push(Bind::Text(partition.clone()));
    }
    if let Some(pattern) = &query.partition_key_regexp {
        // shortcut: the match runs without the reference's statement timeout; upgrade when a
        // deployment enables `[api] regexp_query_timeout`.
        conditions.push(format!("e.partition_key ~ ${}", binds.len() + 1));
        binds.push(Bind::Text(pattern.clone()));
    }
    if !query.extra.is_empty() {
        let object: serde_json::Map<String, Value> = query
            .extra
            .iter()
            .map(|(key, value)| (key.clone(), Value::String(value.clone())))
            .collect();
        conditions.push(format!("e.extra::jsonb @> ${}::jsonb", binds.len() + 1));
        binds.push(Bind::Json(Value::Object(object)));
    }
    (conditions, binds)
}

/// `get_asset_event_by_asset_name_uri` (`routes/asset_events.py:110-168`).
pub async fn by_asset(
    pool: &PgPool,
    name: Option<&str>,
    uri: Option<&str>,
    query: &Query,
) -> Result<Value, ExecutionError> {
    let mut conditions = Vec::new();
    let mut binds = Vec::new();
    match (name, uri) {
        (Some(name), Some(uri)) => {
            conditions.push("a.name = $1 and a.uri = $2".to_string());
            binds.push(Bind::Text(name.to_string()));
            binds.push(Bind::Text(uri.to_string()));
        }
        (None, Some(uri)) => {
            conditions.push(
                "a.uri = $1 and exists(select 1 from asset_active aa where aa.name = a.name and aa.uri = a.uri)".to_string(),
            );
            binds.push(Bind::Text(uri.to_string()));
        }
        (Some(name), None) => {
            conditions.push(
                "a.name = $1 and exists(select 1 from asset_active aa where aa.name = a.name and aa.uri = a.uri)".to_string(),
            );
            binds.push(Bind::Text(name.to_string()));
        }
        (None, None) => {
            return Err(ExecutionError::Refused(json!({
                "reason": "Missing parameter",
                "message": "name and uri cannot both be None",
            })));
        }
    }
    if query.partition_key_regexp.is_some() && !regexp_enabled() {
        return Err(ExecutionError::BadRequest(
            "Regexp query filters are disabled. Set [api] regexp_query_timeout to a positive number of seconds to enable them."
                .to_string(),
        ));
    }
    let (conditions, binds) = filters(query, conditions, binds);
    run(pool, conditions.join(" and "), binds, query).await
}

/// `get_asset_event_by_asset_alias` (`routes/asset_events.py:171-229`).
pub async fn alias(
    pool: &PgPool,
    alias_name: &str,
    query: &Query,
) -> Result<Value, ExecutionError> {
    if query.partition_key_regexp.is_some() && !regexp_enabled() {
        return Err(ExecutionError::BadRequest(
            "Regexp query filters are disabled. Set [api] regexp_query_timeout to a positive number of seconds to enable them."
                .to_string(),
        ));
    }
    let condition = "exists(select 1 from asset_alias_asset_event ae join asset_alias al on al.id = ae.alias_id where ae.event_id = e.id and al.name = $1)".to_string();
    let (conditions, binds) = filters(
        query,
        vec![condition],
        vec![Bind::Text(alias_name.to_string())],
    );
    run(pool, conditions.join(" and "), binds, query).await
}
