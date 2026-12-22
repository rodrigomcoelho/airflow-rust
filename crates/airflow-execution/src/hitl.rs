//! `POST|GET|PATCH /execution/hitlDetails/{task_instance_id}` — the Human-in-the-loop request and
//! response the supervisor and task read.
//!
//! Sources: `execution_api/routes/hitl.py:46-179` (upsert, get, respond; error shapes and the
//! 409 on a second response), `datamodels/hitl.py:30-84` (request/response models), and
//! `models/hitl.py:60-190` (columns and `response_received`/`assigned_users` properties).

use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::port::ExecutionError;

/// `HITLDetailRequest` (`datamodels/hitl.py:37-47`), `extra="forbid"`.
/// The reference model is a plain `BaseModel`, so extra keys (the SDK's `type` discriminator) are
/// ignored instead of rejected.
#[derive(Debug, Deserialize)]
pub struct CreateBody {
    pub ti_id: String,
    pub options: Vec<String>,
    pub subject: String,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub defaults: Option<Vec<String>>,
    #[serde(default)]
    pub multiple: bool,
    #[serde(default)]
    pub params: Option<Value>,
    #[serde(default)]
    pub assigned_users: Vec<Value>,
}

fn detail_not_found() -> ExecutionError {
    ExecutionError::NotFound(json!({
        "reason": "not_found",
        "message": "HITLDetail not found. This happens most likely due to clearing task instance before receiving response.",
    }))
}

fn request_json(row: &sqlx::postgres::PgRow) -> Result<Value, sqlx::Error> {
    let assignees: Option<Value> = row.try_get("assignees")?;
    Ok(json!({
        "ti_id": row.try_get::<uuid::Uuid, _>("ti_id")?.to_string(),
        "options": row.try_get::<Value, _>("options")?,
        "subject": row.try_get::<String, _>("subject")?,
        "body": row.try_get::<Option<String>, _>("body")?,
        "defaults": row.try_get::<Option<Value>, _>("defaults")?,
        "multiple": row.try_get::<Option<bool>, _>("multiple")?.unwrap_or(false),
        "params": row.try_get::<Option<Value>, _>("params")?.unwrap_or_else(|| json!({})),
        "assigned_users": assignees.unwrap_or_else(|| json!([])),
    }))
}

fn response_json(row: &sqlx::postgres::PgRow) -> Result<Value, sqlx::Error> {
    let responded_by: Option<Value> = row.try_get("responded_by")?;
    Ok(json!({
        "response_received": row.try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("responded_at")?.is_some(),
        "responded_by_user": responded_by,
        "responded_at": crate::port::isoformat_utc(row.try_get("responded_at")?),
        "chosen_options": row.try_get::<Option<Value>, _>("chosen_options")?.unwrap_or_else(|| json!([])),
        "params_input": row.try_get::<Option<Value>, _>("params_input")?.unwrap_or_else(|| json!({})),
    }))
}

/// `upsert_hitl_detail` (`routes/hitl.py:53-108`): refresh the request part; a previous response is
/// dropped because a retry re-runs the operator.
pub async fn create(
    pool: &PgPool,
    ti_id: &str,
    body: &CreateBody,
) -> Result<Value, ExecutionError> {
    let id = uuid::Uuid::parse_str(ti_id).map_err(|_| detail_not_found())?;
    if body.options.is_empty() {
        return Err(ExecutionError::Unprocessable(
            "options must not be empty".to_string(),
        ));
    }
    let params = body.params.clone().unwrap_or_else(|| json!({}));
    let assignees = Value::Array(body.assigned_users.clone());
    sqlx::query(
        r#"
        insert into hitl_detail (ti_id, options, subject, body, defaults, multiple, params,
                                 assignees, created_at, params_input)
        values ($1, $2, $3, $4, $5, $6, $7, $8, now(), '{}'::json)
        on conflict (ti_id) do update
           set options = excluded.options, subject = excluded.subject, body = excluded.body,
               defaults = excluded.defaults, multiple = excluded.multiple,
               params = excluded.params, assignees = excluded.assignees,
               created_at = excluded.created_at,
               responded_by = null, responded_at = null, chosen_options = null,
               params_input = '{}'::json
        "#,
    )
    .bind(id)
    .bind(json!(body.options))
    .bind(&body.subject)
    .bind(&body.body)
    .bind(body.defaults.as_ref().map(|defaults| json!(defaults)))
    .bind(body.multiple)
    .bind(&params)
    .bind(&assignees)
    .execute(pool)
    .await?;
    let row = sqlx::query(
        "select ti_id, options, subject, body, defaults, multiple, params, assignees from hitl_detail where ti_id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await?;
    Ok(request_json(&row)?)
}

/// `get_hitl_detail` (`routes/hitl.py:163-179`): the response part.
pub async fn get(pool: &PgPool, ti_id: &str) -> Result<Value, ExecutionError> {
    let Ok(id) = uuid::Uuid::parse_str(ti_id) else {
        return Err(detail_not_found());
    };
    let row = sqlx::query(
        "select responded_at, responded_by, chosen_options, params_input from hitl_detail where ti_id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(detail_not_found)?;
    Ok(response_json(&row)?)
}

/// The locked response columns the `awaiting_input` park reads (`routes/task_instances.py:1012-1042`).
pub(crate) struct LockedResponse {
    pub(crate) responded_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(crate) chosen_options: Option<Value>,
    pub(crate) params_input: Option<Value>,
    pub(crate) responded_by: Option<Value>,
}

/// Locks the detail row after the task instance, the reference's fixed order. `of=hitl_detail`
/// is required: the model eager-joins the task instance, and Postgres rejects `FOR UPDATE` on the
/// nullable side of an outer join.
pub(crate) async fn lock_response(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ti_id: uuid::Uuid,
) -> Result<Option<LockedResponse>, sqlx::Error> {
    let Some(row) = sqlx::query(
        r#"
        select responded_at, chosen_options, params_input, responded_by
          from hitl_detail
         where ti_id = $1
           for update of hitl_detail
        "#,
    )
    .bind(ti_id)
    .fetch_optional(&mut **transaction)
    .await?
    else {
        return Ok(None);
    };
    Ok(Some(LockedResponse {
        responded_at: row.try_get("responded_at")?,
        chosen_options: row.try_get("chosen_options")?,
        params_input: row.try_get("params_input")?,
        responded_by: row.try_get("responded_by")?,
    }))
}

/// `HITLDetail.as_resume_event_payload` (`models/hitl.py:181-199`) in the SDK serde form the
/// scheduler's HITL sweep already stores.
pub(crate) fn resume_event(response: &LockedResponse) -> Value {
    let defaulted = |value: Option<Value>, default: Value| match value {
        Some(Value::Null) | None => default,
        Some(value) => value,
    };
    json!({
        "chosen_options": defaulted(response.chosen_options.clone(), json!([])),
        "params_input": defaulted(response.params_input.clone(), json!({})),
        "responded_at": serde_datetime(response.responded_at.unwrap_or_else(chrono::Utc::now)),
        "responded_by_user": response.responded_by,
        "timedout": false,
    })
}

/// The SDK serde form of an aware UTC datetime (`serde/serializers/datetime.py:51-60`), as in
/// `airflow-scheduler`'s HITL sweep, so the worker's `deserialize` reads a `datetime` back.
fn serde_datetime(at: chrono::DateTime<chrono::Utc>) -> Value {
    let timestamp = at.timestamp() as f64 + f64::from(at.timestamp_subsec_micros()) / 1_000_000.0;
    json!({
        "__classname__": "datetime.datetime",
        "__version__": 2,
        "__data__": {
            "timestamp": timestamp,
            "tz": {
                "__classname__": "builtins.tuple",
                "__version__": 1,
                "__data__": ["UTC", "pendulum.tz.timezone.FixedTimezone", 1, true],
            },
        },
    })
}

/// `update_hitl_detail` (`routes/hitl.py:123-160`): one response per detail; a second is a 409.
pub async fn respond(
    pool: &PgPool,
    ti_id: &str,
    chosen_options: &[String],
    params_input: &Value,
) -> Result<Value, ExecutionError> {
    let Ok(id) = uuid::Uuid::parse_str(ti_id) else {
        return Err(detail_not_found());
    };
    if chosen_options.is_empty() {
        return Err(ExecutionError::Unprocessable(
            "chosen_options must not be empty".to_string(),
        ));
    }
    let updated = sqlx::query(
        r#"
        update hitl_detail
           set responded_by = null, responded_at = now(), chosen_options = $2,
               params_input = $3
         where ti_id = $1 and responded_at is null
        "#,
    )
    .bind(id)
    .bind(json!(chosen_options))
    .bind(params_input)
    .execute(pool)
    .await?
    .rows_affected();
    if updated == 0 {
        let exists: bool =
            sqlx::query_scalar("select exists(select 1 from hitl_detail where ti_id = $1)")
                .bind(id)
                .fetch_one(pool)
                .await?;
        if !exists {
            return Err(detail_not_found());
        }
        return Err(ExecutionError::Conflict(json!(format!(
            "Human-in-the-loop detail for Task Instance with id {id} already exists."
        ))));
    }
    let row = sqlx::query(
        "select responded_at, responded_by, chosen_options, params_input from hitl_detail where ti_id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await?;
    Ok(response_json(&row)?)
}
