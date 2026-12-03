//! `GET /api/v2/backfills`.
//!
//! Source: `core_api/routes/public/backfills.py:85-107` (required `dag_id`, `order_by` allow-list
//! `["id"]`, page) and `core_api/datamodels/backfills.py:63-85` (field order and
//! `dag_display_name` from the joined Dag).

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use sqlx::{PgPool, Row};

use crate::port::{ListParams, QueryError, parse};

const ORDER: [(&str, &str); 1] = [("id", "id")];

const COLUMNS: &str = r#"b.id, b.dag_id, b.from_date, b.to_date, b.dag_run_conf, b.is_paused,
       b.reprocess_behavior, b.max_active_runs, b.created_at, b.completed_at, b.updated_at,
       coalesce(d.dag_display_name, b.dag_id) as dag_display_name"#;

#[derive(Debug, Serialize)]
pub struct Backfill {
    pub id: i32,
    pub dag_id: String,
    pub from_date: String,
    pub to_date: String,
    pub dag_run_conf: Option<Value>,
    pub is_paused: Option<bool>,
    pub reprocess_behavior: String,
    pub max_active_runs: i32,
    pub created_at: String,
    pub completed_at: Option<String>,
    pub updated_at: String,
    pub dag_display_name: String,
}

#[derive(Debug, Serialize)]
pub struct BackfillCollection {
    pub backfills: Vec<Backfill>,
    pub total_entries: i64,
}

impl BackfillCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("BackfillCollection always serialises")
    }
}

impl Backfill {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("Backfill always serialises")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillParams {
    pub dag_id: String,
    pub list: ListParams,
}

pub fn parse_backfill_params(query: &str) -> Result<BackfillParams, QueryError> {
    let mut dag_id = None;
    let list = parse(query, &ORDER, "id", |key, value| {
        if key == "dag_id" {
            dag_id = Some(value.to_string());
        }
        Ok(())
    })?;
    let Some(dag_id) = dag_id else {
        return Err(QueryError::Missing("dag_id"));
    };
    Ok(BackfillParams { dag_id, list })
}

pub async fn backfill_list(params: &BackfillParams) -> Result<BackfillCollection, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    backfills(pool, params).await.map_err(|err| err.to_string())
}

async fn backfills(
    pool: &PgPool,
    params: &BackfillParams,
) -> Result<BackfillCollection, sqlx::Error> {
    let total_entries: i64 = sqlx::query_scalar("select count(*) from backfill where dag_id = $1")
        .bind(&params.dag_id)
        .fetch_one(pool)
        .await?;
    let sql = format!(
        r#"select {COLUMNS}
             from backfill b
             left join dag d on d.dag_id = b.dag_id
            where b.dag_id = $1
            order by {}
            limit $2 offset $3"#,
        crate::port::order_clause(&params.list.order)
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(&params.dag_id)
        .bind(params.list.limit)
        .bind(params.list.offset)
        .fetch_all(pool)
        .await?;
    let mut backfills = Vec::with_capacity(rows.len());
    for row in &rows {
        backfills.push(from_row(row)?);
    }
    Ok(BackfillCollection {
        backfills,
        total_entries,
    })
}

fn from_row(row: &sqlx::postgres::PgRow) -> Result<Backfill, sqlx::Error> {
    Ok(Backfill {
        id: row.try_get("id")?,
        dag_id: row.try_get("dag_id")?,
        from_date: isoformat_z(row.try_get("from_date")?),
        to_date: isoformat_z(row.try_get("to_date")?),
        dag_run_conf: row.try_get("dag_run_conf")?,
        is_paused: row.try_get("is_paused")?,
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

/// `datetime.isoformat()` with `Z`, as the other units write it (`jobs.rs:76-88`).
fn isoformat_z(value: DateTime<Utc>) -> String {
    let base = value.format("%Y-%m-%dT%H:%M:%S").to_string();
    let micros = value.timestamp_subsec_micros();
    if micros == 0 {
        format!("{base}Z")
    } else {
        let fraction = format!("{micros:06}");
        format!("{base}.{}Z", fraction.trim_end_matches('0'))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dag_id_is_required() {
        let err = parse_backfill_params("").unwrap_err();
        assert_eq!(err.status(), 422);
        assert!(err.body().contains(r#""type":"missing""#));
    }

    #[test]
    fn paging_and_order_follow_the_route() {
        let params = parse_backfill_params("dag_id=canary&limit=2&offset=1&order_by=-id").unwrap();
        assert_eq!(params.dag_id, "canary");
        assert_eq!(params.list.limit, 2);
        assert_eq!(params.list.offset, 1);
        assert_eq!(params.list.order, vec![("id", true)]);
        assert_eq!(
            parse_backfill_params("dag_id=canary&order_by=dag_id")
                .unwrap_err()
                .status(),
            400
        );
    }
}

/// `GET /api/v2/backfills/{backfill_id}` (`routes/public/backfills.py:119-133`).
pub async fn backfill(id: i32) -> Result<Option<Backfill>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    backfill_row(pool, id).await.map_err(|err| err.to_string())
}

/// The Dag a backfill belongs to; `None` when the row is gone. The authorization of the routes
/// that name the backfill by id reads it (`security.py:565-584`).
pub async fn backfill_dag_id(id: i32) -> Result<Option<String>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    sqlx::query_scalar("select dag_id from backfill where id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(|err| err.to_string())
}

pub(crate) async fn backfill_row(pool: &PgPool, id: i32) -> Result<Option<Backfill>, sqlx::Error> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"select {COLUMNS} from backfill b left join dag d on d.dag_id = b.dag_id where b.id = $1"#
    )))
    .bind(id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(from_row).transpose()
}

/// `BackfillDagRunResponse` (`datamodels/backfills.py:87-99`).
#[derive(Debug, Serialize)]
pub struct BackfillDagRun {
    pub id: i32,
    pub backfill_id: i32,
    pub dag_id: String,
    pub dag_run_id: Option<String>,
    pub logical_date: Option<String>,
    pub partition_key: Option<String>,
    pub sort_ordinal: i32,
    pub exception_reason: Option<String>,
    pub dag_run_state: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct BackfillDagRunCollection {
    pub backfill_dag_runs: Vec<BackfillDagRun>,
    pub total_entries: i64,
}

impl BackfillDagRunCollection {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("BackfillDagRunCollection always serialises")
    }
}

/// `GET /api/v2/backfills/{backfill_id}/dag_runs` (`routes/public/backfills.py:137-166`): default
/// order `sort_ordinal` plus the model PK, `dag_run` left-joined (a skipped slot has none).
pub fn parse_backfill_dag_run_params(query: &str) -> Result<ListParams, QueryError> {
    let has_order = query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .any(|pair| pair.split_once('=').map_or(pair, |(key, _)| key) == "order_by");
    let mut params = parse(
        query,
        &[("id", "r.id"), ("sort_ordinal", "r.sort_ordinal")],
        "r.id",
        |_, _| Ok(()),
    )?;
    if !has_order {
        params.order = vec![("r.sort_ordinal", false), ("r.id", false)];
    }
    Ok(params)
}

pub async fn backfill_dag_runs(
    id: i32,
    params: &ListParams,
) -> Result<Option<BackfillDagRunCollection>, String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let exists: bool = sqlx::query_scalar("select exists (select 1 from backfill where id = $1)")
        .bind(id)
        .fetch_one(pool)
        .await
        .map_err(|err| err.to_string())?;
    if !exists {
        return Ok(None);
    }
    let total_entries: i64 =
        sqlx::query_scalar("select count(*) from backfill_dag_run where backfill_id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .map_err(|err| err.to_string())?;
    let sql = format!(
        r#"select r.id, r.backfill_id, b.dag_id, dr.run_id as dag_run_id, r.logical_date,
                  r.partition_key, r.sort_ordinal, r.exception_reason, dr.state as dag_run_state
             from backfill_dag_run r
             join backfill b on b.id = r.backfill_id
             left join dag_run dr on dr.id = r.dag_run_id
            where r.backfill_id = $1
            order by {}
            limit $2 offset $3"#,
        crate::port::order_clause(&params.order)
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .bind(params.limit)
        .bind(params.offset)
        .fetch_all(pool)
        .await
        .map_err(|err| err.to_string())?;
    let mut dag_runs = Vec::with_capacity(rows.len());
    for row in &rows {
        dag_runs.push(BackfillDagRun {
            id: row.try_get("id").map_err(|err| err.to_string())?,
            backfill_id: row.try_get("backfill_id").map_err(|err| err.to_string())?,
            dag_id: row.try_get("dag_id").map_err(|err| err.to_string())?,
            dag_run_id: row.try_get("dag_run_id").map_err(|err| err.to_string())?,
            logical_date: row
                .try_get::<Option<DateTime<Utc>>, _>("logical_date")
                .map_err(|err| err.to_string())?
                .map(isoformat_z),
            partition_key: row
                .try_get("partition_key")
                .map_err(|err| err.to_string())?,
            sort_ordinal: row.try_get("sort_ordinal").map_err(|err| err.to_string())?,
            exception_reason: row
                .try_get("exception_reason")
                .map_err(|err| err.to_string())?,
            dag_run_state: row
                .try_get("dag_run_state")
                .map_err(|err| err.to_string())?,
        });
    }
    Ok(Some(BackfillDagRunCollection {
        backfill_dag_runs: dag_runs,
        total_entries,
    }))
}

/// The three failures `pause`/`unpause`/`cancel` distinguish (`routes/public/backfills.py:189-292`).
#[derive(Debug)]
pub enum LifecycleError {
    NotFound,
    Conflict(&'static str),
    Internal(String),
}

/// `PUT /api/v2/backfills/{backfill_id}/pause` and `/unpause`.
pub async fn set_paused(id: i32, paused: bool) -> Result<Backfill, LifecycleError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| LifecycleError::Internal("database unavailable".to_string()))?;
    let mut tx = pool
        .begin()
        .await
        .map_err(|err| LifecycleError::Internal(err.to_string()))?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "select {COLUMNS} from backfill b left join dag d on d.dag_id = b.dag_id where b.id = $1 for update of b"
    )))
    .bind(id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|err| LifecycleError::Internal(err.to_string()))?;
    let Some(row) = row else {
        return Err(LifecycleError::NotFound);
    };
    let mut backfill = from_row(&row).map_err(|err| LifecycleError::Internal(err.to_string()))?;
    if backfill.completed_at.is_some() {
        return Err(LifecycleError::Conflict("Backfill is already completed."));
    }
    if backfill.is_paused != Some(paused) {
        let updated_at: DateTime<Utc> = sqlx::query_scalar(
            "update backfill set is_paused = $2, updated_at = now() where id = $1 returning updated_at",
        )
        .bind(id)
        .bind(paused)
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| LifecycleError::Internal(err.to_string()))?;
        backfill.is_paused = Some(paused);
        backfill.updated_at = isoformat_z(updated_at);
    }
    tx.commit()
        .await
        .map_err(|err| LifecycleError::Internal(err.to_string()))?;
    Ok(backfill)
}

/// `PUT /api/v2/backfills/{backfill_id}/cancel`: pause, fail the queued runs of the backfill, then
/// stamp `completed_at` (`routes/public/backfills.py:241-292`).
pub async fn cancel(id: i32) -> Result<Backfill, LifecycleError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| LifecycleError::Internal("database unavailable".to_string()))?;
    // The pause is its own committed transaction so no run starts between the pause and the sweep
    // (`routes/public/backfills.py:268-272`).
    let mut backfill = {
        let mut tx = pool
            .begin()
            .await
            .map_err(|err| LifecycleError::Internal(err.to_string()))?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "select {COLUMNS} from backfill b left join dag d on d.dag_id = b.dag_id where b.id = $1 for update of b"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| LifecycleError::Internal(err.to_string()))?;
        let Some(row) = row else {
            return Err(LifecycleError::NotFound);
        };
        let backfill = from_row(&row).map_err(|err| LifecycleError::Internal(err.to_string()))?;
        if backfill.completed_at.is_some() {
            return Err(LifecycleError::Conflict("Backfill is already completed."));
        }
        if backfill.is_paused != Some(true) {
            sqlx::query("update backfill set is_paused = true, updated_at = now() where id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(|err| LifecycleError::Internal(err.to_string()))?;
        }
        tx.commit()
            .await
            .map_err(|err| LifecycleError::Internal(err.to_string()))?;
        backfill
    };
    sqlx::query(
        r#"update dag_run set state = 'failed'
            where id in (select dag_run_id from backfill_dag_run
                          where backfill_id = $1 and dag_run_id is not null)
              and state = 'queued'"#,
    )
    .bind(id)
    .execute(pool)
    .await
    .map_err(|err| LifecycleError::Internal(err.to_string()))?;
    let (completed_at, updated_at): (DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(
        "update backfill set completed_at = now(), updated_at = now() where id = $1 \
         returning completed_at, updated_at",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .map_err(|err| LifecycleError::Internal(err.to_string()))?;
    backfill.is_paused = Some(true);
    backfill.completed_at = Some(isoformat_z(completed_at));
    backfill.updated_at = isoformat_z(updated_at);
    Ok(backfill)
}

#[cfg(test)]
mod route_tests {
    use super::*;

    #[test]
    fn dag_run_params_default_to_sort_ordinal_plus_the_primary_key() {
        let params = parse_backfill_dag_run_params("").expect("empty query is valid");
        assert_eq!(
            params.order,
            vec![("r.sort_ordinal", false), ("r.id", false)]
        );

        let params =
            parse_backfill_dag_run_params("order_by=-id&limit=2&offset=1").expect("valid query");
        assert_eq!(params.order, vec![("r.id", true)]);
        assert_eq!(params.limit, 2);
        assert_eq!(params.offset, 1);

        let params = parse_backfill_dag_run_params("order_by=sort_ordinal").expect("valid query");
        assert_eq!(
            params.order,
            vec![("r.sort_ordinal", false), ("r.id", false)]
        );

        let err = parse_backfill_dag_run_params("order_by=nope").expect_err("disallowed field");
        assert!(matches!(err, QueryError::Disallowed(name) if name == "nope"));
    }
}
