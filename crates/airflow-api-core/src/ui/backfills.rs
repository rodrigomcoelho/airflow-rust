//! Backfill reads and lifecycle writes for the Dag backfills tab (RT-09).
//!
//! Sources (Apache Airflow 3.4.0):
//! - `core_api/routes/ui/backfills.py:49-107` — the filtered list the React tab calls
//!   (`GET /ui/backfills`): `from_date`/`to_date`/`created_at`/`completed_at` datetime ranges,
//!   `max_active_runs` and `duration` numeric ranges, `reprocess_behavior`, `dag_id`, `active`,
//!   `order_by=id` and offset pagination.
//! - `core_api/routes/public/backfills.py` — the single read, the slot list
//!   (`GET /backfills/{id}/dag_runs`) and the pause/unpause/cancel writes, which `airflow-ops`
//!   already serves natively; this module reuses them so the BFF and the REST route answer from
//!   the same SQL (ADR-118).
//!
//! The permission filter (`ReadableBackfillsFilterDep`) is applied by the caller: the server
//! function passes the readable Dag ids it resolved from the FAB grants.

use std::collections::HashSet;

use airflow_ops::{Backfill, LifecycleError};
use airflow_ui_api::QueryParams;
use airflow_ui_api::dto::backfills::{
    BackfillCollection, BackfillDagRunCollection, BackfillDagRunResponse, BackfillPostBody,
    BackfillResponse, DryRunBackfillCollection,
};
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};

use crate::error::ApiError;

/// `[api] fallback_page_limit` and `maximum_page_limit`, the same bounds the list routes apply.
const FALLBACK_PAGE_LIMIT: i64 = 50;
const MAX_PAGE_LIMIT: i64 = 100;

/// The only ordering attribute the UI route allows (`SortParam(["id"], Backfill)`).
const ORDER: &[&str] = &["id"];

const SELECT: &str = r#"
        select b.id, b.dag_id, b.from_date, b.to_date, b.dag_run_conf, b.is_paused,
               b.reprocess_behavior, b.max_active_runs, b.created_at, b.completed_at,
               b.updated_at, coalesce(d.dag_display_name, b.dag_id) as dag_display_name
          from backfill b
          left join dag d on d.dag_id = b.dag_id
"#;

#[derive(Debug, Clone, PartialEq)]
enum Bind {
    Text(String),
    Texts(Vec<String>),
    Int(i64),
    Float(f64),
    Timestamp(DateTime<Utc>),
}

/// `GET /ui/backfills` with the tab's filters. `readable` is `None` when the caller may read
/// every Dag; otherwise the query is scoped to those Dag ids like `ReadableBackfillsFilterDep`.
pub async fn list(
    query: &str,
    readable: Option<&HashSet<String>>,
) -> Result<BackfillCollection, ApiError> {
    let params = QueryParams::parse(query);
    let mut clauses: Vec<String> = Vec::new();
    let mut binds: Vec<Bind> = Vec::new();

    let push_range = |column: &str,
                      name: &str,
                      binds: &mut Vec<Bind>,
                      clauses: &mut Vec<String>|
     -> Result<(), ApiError> {
        for (suffix, operator) in [("_gte", ">="), ("_gt", ">"), ("_lte", "<="), ("_lt", "<")] {
            let Some(value) = params.get_raw(&format!("{name}{suffix}")) else {
                continue;
            };
            let parsed =
                parse_timestamp(value).ok_or_else(|| invalid(&format!("{name}{suffix}"), value))?;
            binds.push(Bind::Timestamp(parsed));
            clauses.push(format!("b.{column} {operator} ${}", binds.len()));
        }
        Ok(())
    };
    push_range("from_date", "from_date", &mut binds, &mut clauses)?;
    push_range("to_date", "to_date", &mut binds, &mut clauses)?;
    push_range("created_at", "created_at", &mut binds, &mut clauses)?;
    push_range("completed_at", "completed_at", &mut binds, &mut clauses)?;

    for (suffix, operator) in [("_gte", ">="), ("_gt", ">"), ("_lte", "<="), ("_lt", "<")] {
        let key = format!("max_active_runs{suffix}");
        if let Some(value) = params.get_raw(&key) {
            let parsed = value.parse::<i64>().map_err(|_| invalid(&key, value))?;
            binds.push(Bind::Int(parsed));
            clauses.push(format!("b.max_active_runs {operator} ${}", binds.len()));
        }
    }

    for (suffix, operator) in [("_gte", ">="), ("_gt", ">"), ("_lte", "<="), ("_lt", "<")] {
        let key = format!("duration{suffix}");
        if let Some(value) = params.get_raw(&key) {
            let parsed = value.parse::<f64>().map_err(|_| invalid(&key, value))?;
            binds.push(Bind::Float(parsed));
            clauses.push(format!(
                "extract(epoch from (b.completed_at - b.created_at)) {operator} ${}",
                binds.len()
            ));
        }
    }

    if let Some(behavior) = params.get_raw("reprocess_behavior") {
        binds.push(Bind::Text(behavior.to_string()));
        clauses.push(format!("b.reprocess_behavior = ${}", binds.len()));
    }
    if let Some(dag_id) = params.get_raw("dag_id") {
        binds.push(Bind::Text(dag_id.to_string()));
        clauses.push(format!("b.dag_id = ${}", binds.len()));
    }
    if let Some(active) = params.get_raw("active") {
        let active =
            airflow_ui_api::query::parse_bool(active).ok_or_else(|| invalid("active", active))?;
        clauses.push(
            if active {
                "b.completed_at is null"
            } else {
                "b.completed_at is not null"
            }
            .to_string(),
        );
    }
    if let Some(readable) = readable {
        binds.push(Bind::Texts(readable.iter().cloned().collect()));
        clauses.push(format!("b.dag_id = any(${})", binds.len()));
    }

    let limit = params
        .get_i64(airflow_ui_api::QueryKey::Limit)
        .unwrap_or(FALLBACK_PAGE_LIMIT)
        .clamp(0, MAX_PAGE_LIMIT);
    let offset = params
        .get_i64(airflow_ui_api::QueryKey::Offset)
        .unwrap_or(0)
        .max(0);
    let order = order_by(&params)?;

    let pool = pool().await?;
    let filter = if clauses.is_empty() {
        String::new()
    } else {
        format!(" where {}", clauses.join(" and "))
    };
    let count_sql = format!("select count(*) from backfill b{filter}");
    let mut count = sqlx::query(sqlx::AssertSqlSafe(count_sql));
    for bind in &binds {
        count = bind_value(count, bind);
    }
    let total_entries: i64 = count
        .fetch_one(pool)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
        .get::<i64, _>(0);

    let list_sql = format!(
        "{SELECT}{filter} order by {order} limit ${} offset ${}",
        binds.len() + 1,
        binds.len() + 2
    );
    let mut list = sqlx::query(sqlx::AssertSqlSafe(list_sql));
    for bind in &binds {
        list = bind_value(list, bind);
    }
    let rows = list
        .bind(limit)
        .bind(offset)
        .fetch_all(pool)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    let backfills = rows
        .iter()
        .map(from_row)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    Ok(BackfillCollection {
        backfills,
        total_entries,
    })
}

/// `GET /ui/backfills/{backfill_id}`.
pub async fn get(id: i32) -> Result<Option<BackfillResponse>, ApiError> {
    airflow_ops::backfill(id)
        .await
        .map_err(ApiError::Internal)?
        .map(|backfill| Ok(dto(backfill)))
        .transpose()
}

/// `GET /ui/backfills/{backfill_id}/dag_runs`.
pub async fn dag_runs(id: i32, query: &str) -> Result<Option<BackfillDagRunCollection>, ApiError> {
    let params = airflow_ops::parse_backfill_dag_run_params(query).map_err(query_error)?;
    let collection = airflow_ops::backfill_dag_runs(id, &params)
        .await
        .map_err(ApiError::Internal)?;
    Ok(collection.map(|collection| BackfillDagRunCollection {
        backfill_dag_runs: collection
            .backfill_dag_runs
            .into_iter()
            .map(|row| BackfillDagRunResponse {
                id: row.id,
                backfill_id: row.backfill_id,
                dag_id: row.dag_id,
                dag_run_id: row.dag_run_id,
                logical_date: row.logical_date,
                partition_key: row.partition_key,
                sort_ordinal: row.sort_ordinal,
                exception_reason: row.exception_reason,
                dag_run_state: row.dag_run_state,
            })
            .collect(),
        total_entries: collection.total_entries,
    }))
}

/// `PUT /ui/backfills/{backfill_id}/pause` and `/unpause`.
pub async fn set_paused(id: i32, paused: bool) -> Result<BackfillResponse, ApiError> {
    airflow_ops::set_paused(id, paused)
        .await
        .map(dto)
        .map_err(lifecycle_error)
}

/// `PUT /ui/backfills/{backfill_id}/cancel`.
pub async fn cancel(id: i32) -> Result<BackfillResponse, ApiError> {
    airflow_ops::cancel(id)
        .await
        .map(dto)
        .map_err(lifecycle_error)
}

/// The Dag a backfill belongs to, or `None` when the row is gone (the server function turns the
/// two cases into the route's 404 before writing).
pub async fn dag_id(id: i32) -> Result<Option<String>, ApiError> {
    airflow_ops::backfill_dag_id(id)
        .await
        .map_err(ApiError::Internal)
}

fn dto(backfill: Backfill) -> BackfillResponse {
    BackfillResponse {
        id: backfill.id,
        dag_id: backfill.dag_id,
        from_date: backfill.from_date,
        to_date: backfill.to_date,
        dag_run_conf: backfill.dag_run_conf,
        is_paused: backfill.is_paused.unwrap_or(false),
        reprocess_behavior: backfill.reprocess_behavior,
        max_active_runs: backfill.max_active_runs,
        created_at: backfill.created_at,
        completed_at: backfill.completed_at,
        updated_at: backfill.updated_at,
        dag_display_name: backfill.dag_display_name,
    }
}

/// `POST /ui/backfills`: the native create. The reference relays to the same model code; this
/// port answers the common body `airflow-ops` implements and reports a 501 for the shapes it
/// declines, which the UI only reaches when a user picks a non-default reprocess mode or config.
pub async fn create(
    body: &BackfillPostBody,
    user_name: &str,
) -> Result<BackfillResponse, ApiError> {
    let bytes = serde_json::to_vec(body).map_err(|error| ApiError::Internal(error.to_string()))?;
    let create = airflow_ops::parse_create_backfill(&bytes).ok_or_else(unsupported_create)?;
    let json = airflow_ops::create_backfill(&create, user_name)
        .await
        .map_err(backfill_error)?;
    let value: serde_json::Value =
        serde_json::from_str(&json).map_err(|error| ApiError::Internal(error.to_string()))?;
    let paused = value.get("is_paused").and_then(serde_json::Value::as_bool);
    let mut dto: BackfillResponse =
        serde_json::from_value(value).map_err(|error| ApiError::Internal(error.to_string()))?;
    dto.is_paused = paused.unwrap_or(false);
    Ok(dto)
}

/// `POST /ui/backfills/dry_run`: the same filter without writes.
pub async fn dry_run(body: &BackfillPostBody) -> Result<DryRunBackfillCollection, ApiError> {
    let bytes = serde_json::to_vec(body).map_err(|error| ApiError::Internal(error.to_string()))?;
    let create = airflow_ops::parse_create_backfill(&bytes).ok_or_else(unsupported_create)?;
    let json = airflow_ops::dry_run_backfill(&create)
        .await
        .map_err(backfill_error)?;
    serde_json::from_str(&json).map_err(|error| ApiError::Internal(error.to_string()))
}

fn unsupported_create() -> ApiError {
    ApiError::Response {
        status: 501,
        message: "the native backfill create does not cover this request".to_string(),
    }
}

fn backfill_error(error: airflow_ops::BackfillError) -> ApiError {
    match error {
        airflow_ops::BackfillError::Unsupported => unsupported_create(),
        error => {
            let body: serde_json::Value =
                serde_json::from_str(&error.body()).unwrap_or(serde_json::Value::Null);
            let message = match body.get("detail") {
                Some(serde_json::Value::String(message)) => message.clone(),
                Some(detail) => detail.to_string(),
                None => error.body(),
            };
            ApiError::Response {
                status: error.status(),
                message,
            }
        }
    }
}

fn lifecycle_error(error: LifecycleError) -> ApiError {
    match error {
        LifecycleError::NotFound => ApiError::Response {
            status: 404,
            message: "Backfill not found".to_string(),
        },
        LifecycleError::Conflict(message) => ApiError::Response {
            status: 409,
            message: message.to_string(),
        },
        LifecycleError::Internal(message) => ApiError::Internal(message),
    }
}

/// The FastAPI error the same query string answers on the REST route.
fn query_error(error: airflow_ops::QueryError) -> ApiError {
    let body: serde_json::Value =
        serde_json::from_str(&error.body()).unwrap_or(serde_json::Value::Null);
    let message = match body.get("detail") {
        Some(serde_json::Value::String(message)) => message.clone(),
        Some(detail) => detail.to_string(),
        None => error.body(),
    };
    ApiError::Response {
        status: error.status(),
        message,
    }
}

fn from_row(row: &sqlx::postgres::PgRow) -> Result<BackfillResponse, sqlx::Error> {
    Ok(BackfillResponse {
        id: row.try_get("id")?,
        dag_id: row.try_get("dag_id")?,
        from_date: isoformat_z(row.try_get("from_date")?),
        to_date: isoformat_z(row.try_get("to_date")?),
        dag_run_conf: row.try_get("dag_run_conf")?,
        is_paused: row
            .try_get::<Option<bool>, _>("is_paused")?
            .unwrap_or(false),
        reprocess_behavior: row.try_get("reprocess_behavior")?,
        max_active_runs: row.try_get("max_active_runs")?,
        created_at: isoformat_z(row.try_get("created_at")?),
        completed_at: row
            .try_get::<Option<DateTime<Utc>>, _>("completed_at")?
            .map(isoformat_z),
        updated_at: isoformat_z(row.try_get("updated_at")?),
        dag_display_name: row.try_get("dag_display_name")?,
    })
}

/// `datetime.isoformat()` with `Z`, the shape the other units emit.
fn isoformat_z(value: DateTime<Utc>) -> String {
    let base = value.format("%Y-%m-%dT%H:%M:%S").to_string();
    let micros = value.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}Z")
    } else {
        format!("{base}.{}Z", format!("{micros:06}").trim_end_matches('0'))
    }
}

fn bind_value<'q>(
    query: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    bind: &'q Bind,
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    match bind {
        Bind::Text(value) => query.bind(value),
        Bind::Texts(values) => query.bind(values),
        Bind::Int(value) => query.bind(value),
        Bind::Float(value) => query.bind(value),
        Bind::Timestamp(value) => query.bind(value),
    }
}

fn order_by(params: &QueryParams) -> Result<String, ApiError> {
    let Some(value) = params.get_raw("order_by") else {
        return Ok("b.id".to_string());
    };
    let descending = value.starts_with('-');
    let name = value.trim_start_matches('-');
    if !ORDER.contains(&name) {
        return Err(ApiError::BadRequest(format!(
            "Ordering with '{name}' is disallowed or the attribute does not exist on the model"
        )));
    }
    Ok(if descending {
        "b.id desc".to_string()
    } else {
        "b.id".to_string()
    })
}

fn parse_timestamp(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| value.with_timezone(&Utc))
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
                .ok()
                .map(|value| value.and_utc())
        })
}

fn invalid(field: &str, input: &str) -> ApiError {
    ApiError::Invalid {
        field: field.to_string(),
        input: input.to_string(),
        message: "Input should be a valid datetime or number".to_string(),
        kind: "parsing",
    }
}

async fn pool() -> Result<&'static PgPool, ApiError> {
    airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_timestamp_shapes_the_ui_sends_parse() {
        assert!(parse_timestamp("2026-01-15T00:00:00Z").is_some());
        assert!(parse_timestamp("2026-01-15T00:00:00.000Z").is_some());
        assert!(parse_timestamp("2026-01-15 00:00:00").is_none());
    }

    #[test]
    fn only_the_id_ordering_is_allowed() {
        assert_eq!(order_by(&QueryParams::parse("")).unwrap(), "b.id");
        assert_eq!(
            order_by(&QueryParams::parse("order_by=-id")).unwrap(),
            "b.id desc"
        );
        assert_eq!(
            order_by(&QueryParams::parse("order_by=dag_id"))
                .unwrap_err()
                .status(),
            400
        );
    }

    #[test]
    fn the_wire_shape_maps_the_nullable_paused_column() {
        let row = Backfill {
            id: 1,
            dag_id: "canary".into(),
            from_date: "2026-01-15T00:00:00Z".into(),
            to_date: "2026-01-15T06:00:00Z".into(),
            dag_run_conf: None,
            is_paused: None,
            reprocess_behavior: "none".into(),
            max_active_runs: 10,
            created_at: "2026-01-15T12:00:00Z".into(),
            completed_at: None,
            updated_at: "2026-01-15T12:00:00Z".into(),
            dag_display_name: "Canary".into(),
        };
        assert!(!dto(row).is_paused);
    }
}
