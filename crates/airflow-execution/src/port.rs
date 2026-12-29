//! `PATCH /execution/task-instances/{id}/run` — the worker's first call for a task.
//!
//! Sources: `execution_api/routes/task_instances.py:135-433` (state checks, update, RUNNING log,
//! `TIRunContext`, `Refreshed-API-Token`), the datamodels in
//! `execution_api/datamodels/taskinstance.py:262-570` (payload and context field order), and
//! `execution_api/security.py:145-360` (audience, scopes, `ti:self`).
//!
//! Scope: the payload/context of a task instance, including mapped/regional coordinates
//! (`expanded_ti_count`, `loop`) and stub arg bindings. HITL states are handled by the state route.

use chrono::{DateTime, Utc};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Row};

use crate::router::HEAD_VERSION;

/// `TIEnterRunningPayload` (`datamodels/taskinstance.py:262-275`), `extra="forbid"`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunPayload {
    pub state: String,
    pub hostname: String,
    pub unixname: String,
    pub pid: i32,
    pub start_date: Option<DateTime<Utc>>,
}

/// `TIRunContext` (`datamodels/taskinstance.py:495-570`) plus the refreshed execution token.
pub struct RunContext {
    pub body: String,
    pub refresh: Option<String>,
}

/// The refreshed execution token (`scope=execution`) the worker swaps in after `/run`.
pub struct Refresh {
    pub secret: String,
    pub issuer: Option<String>,
    pub audience: String,
    pub ttl_secs: i64,
}

#[derive(Debug)]
pub enum ExecutionError {
    NotFound(Value),
    Conflict(Value),
    Forbidden(Value),
    Gone(Value),
    BadRequest(String),
    /// A 422 whose `detail` is a JSON value (Pydantic's error list or the `{reason, message}` body).
    InvalidPayload(Value),
    /// A 400 whose `detail` is a `{reason, message}` object (the executing routes' shape).
    Refused(Value),
    Unprocessable(String),
    /// A 500 the route raises itself, with a JSON `detail` object.
    ServerError(Value),
    NotPorted(String),
    /// A 500 with the api-server's unhandled-exception body.
    UnhandledError,
    Internal(String),
    Database(sqlx::Error),
}

impl ExecutionError {
    pub fn status(&self) -> u16 {
        match self {
            ExecutionError::NotFound(_) => 404,
            ExecutionError::Conflict(_) => 409,
            ExecutionError::Forbidden(_) => 403,
            ExecutionError::Gone(_) => 410,
            ExecutionError::BadRequest(_) | ExecutionError::Refused(_) => 400,
            ExecutionError::Unprocessable(_) | ExecutionError::InvalidPayload(_) => 422,
            ExecutionError::ServerError(_) => 500,
            ExecutionError::NotPorted(_) => 501,
            ExecutionError::UnhandledError => 500,
            ExecutionError::Internal(_) => 500,
            ExecutionError::Database(_) => 500,
        }
    }

    pub fn body(&self) -> String {
        match self {
            ExecutionError::NotFound(detail)
            | ExecutionError::Conflict(detail)
            | ExecutionError::Gone(detail)
            | ExecutionError::Refused(detail)
            | ExecutionError::InvalidPayload(detail) => json!({ "detail": detail }).to_string(),
            ExecutionError::ServerError(detail) => json!({ "detail": detail }).to_string(),
            // The api-server's unhandled-exception handler (`{"message": "Internal server error"}`).
            ExecutionError::UnhandledError => {
                json!({ "message": "Internal server error" }).to_string()
            }
            // FastAPI's unhandled-error body names nothing (`starlette`'s 500 handler).
            ExecutionError::Internal(message) => {
                eprintln!("airflow-execution: {message}");
                json!({ "detail": "Internal Server Error" }).to_string()
            }
            ExecutionError::Forbidden(detail) => json!({ "detail": detail }).to_string(),
            ExecutionError::BadRequest(message)
            | ExecutionError::Unprocessable(message)
            | ExecutionError::NotPorted(message) => json!({ "detail": message }).to_string(),
            // Same rule as `Internal`: the cause stays in the log, not in the worker's response.
            ExecutionError::Database(err) => {
                eprintln!("airflow-execution: database error: {err}");
                json!({ "detail": "Internal Server Error" }).to_string()
            }
        }
    }
}

impl From<sqlx::Error> for ExecutionError {
    fn from(err: sqlx::Error) -> Self {
        ExecutionError::Database(err)
    }
}

/// `UtcDateTime` (`api_fastapi/common/types.py`): six fraction digits when the microsecond is
/// non-zero, none when it is zero — the reference never trims a trailing zero.
pub(crate) fn isoformat_utc(value: Option<DateTime<Utc>>) -> Value {
    match value {
        None => Value::Null,
        Some(datetime) => {
            let base = datetime.format("%Y-%m-%dT%H:%M:%S").to_string();
            let micros = datetime.timestamp_subsec_micros();
            if micros == 0 {
                Value::String(format!("{base}Z"))
            } else {
                Value::String(format!("{base}.{micros:06}Z"))
            }
        }
    }
}

/// `utils/types.py`: the enum *value* for `run_type`/`state`.
pub(crate) fn enum_value(raw: &str) -> String {
    match raw {
        "BACKFILL_JOB" => "backfill".to_string(),
        other => other.to_lowercase(),
    }
}

/// Python truthiness for the JSONB `next_kwargs` value (`if ti.next_kwargs` in the 3.4.1
/// Execution API): SQL NULL and JSON null / `{}` are not resuming; a populated value is.
fn python_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|number| number != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

pub(crate) fn dag_run_json(row: &sqlx::postgres::PgRow) -> Result<Value, sqlx::Error> {
    let run_type: String = row.try_get("run_type")?;
    let state: Option<String> = row.try_get("run_state")?;
    Ok(json!({
        "dag_id": row.try_get::<String, _>("dag_id")?,
        "run_id": row.try_get::<String, _>("run_id")?,
        "logical_date": isoformat_utc(row.try_get("logical_date")?),
        "data_interval_start": isoformat_utc(row.try_get("data_interval_start")?),
        "data_interval_end": isoformat_utc(row.try_get("data_interval_end")?),
        "run_after": isoformat_utc(row.try_get("run_after")?),
        "start_date": isoformat_utc(row.try_get("dr_start_date")?),
        "end_date": isoformat_utc(row.try_get("dr_end_date")?),
        "clear_number": row.try_get::<i32, _>("clear_number")?,
        "run_type": enum_value(&run_type),
        "state": match state {
            Some(state) => Value::String(enum_value(&state)),
            None => Value::Null,
        },
        "conf": row.try_get::<Option<Value>, _>("conf")?.unwrap_or_else(|| json!({})),
        "triggering_user_name": row.try_get::<Option<String>, _>("triggering_user_name")?,
        "consumed_asset_events": [],
        "partition_key": row.try_get::<Option<String>, _>("partition_key")?,
        "partition_date": isoformat_utc(row.try_get("partition_date")?),
        "note": row.try_get::<Option<String>, _>("note")?,
        "team_name": if airflow_config::multi_team() {
            row.try_get::<Option<String>, _>("team_name")?
        } else {
            None
        },
    }))
}

fn python_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let fields: Vec<String> = map
                .iter()
                .map(|(key, value)| {
                    format!(
                        "{}: {}",
                        serde_json::to_string(key).unwrap_or_default(),
                        python_json(value)
                    )
                })
                .collect();
            format!("{{{}}}", fields.join(", "))
        }
        other => other.to_string(),
    }
}

/// `issue_execution_token`: same signer, `scope=execution`, `exp=now+ttl`.
pub fn execution_token(sub: &str, refresh: &Refresh, now: i64) -> Result<String, String> {
    #[derive(Serialize)]
    struct Claims<'a> {
        sub: &'a str,
        scope: &'a str,
        jti: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        iss: Option<&'a str>,
        aud: &'a str,
        nbf: i64,
        exp: i64,
        iat: i64,
    }
    let claims = Claims {
        sub,
        scope: "execution",
        jti: uuid::Uuid::new_v4().simple().to_string(),
        iss: refresh.issuer.as_deref(),
        aud: &refresh.audience,
        nbf: now,
        exp: now + refresh.ttl_secs,
        iat: now,
    };
    let mut header = Header::new(Algorithm::HS512);
    header.kid = Some("not-used".into());
    let key = EncodingKey::from_secret(refresh.secret.as_bytes()).map_err(|err| err.to_string())?;
    encode(&header, &claims, &key).map_err(|err| err.to_string())
}

pub async fn run_task_instance(
    pool: &PgPool,
    id: &str,
    scope: &str,
    payload: &RunPayload,
    refresh: Option<&Refresh>,
    api_version: &str,
) -> Result<RunContext, ExecutionError> {
    if scope != "workload" && scope != "execution" {
        return Err(ExecutionError::Forbidden(serde_json::json!(format!(
            "Scope '{scope}' is not allowed for this endpoint"
        ))));
    }
    if payload.state != "running" {
        return Err(ExecutionError::BadRequest(format!(
            "Invalid state: {}",
            payload.state
        )));
    }
    let ti_id = uuid::Uuid::parse_str(id).map_err(|_| {
        ExecutionError::NotFound(
            json!({ "reason": "not_found", "message": "Task Instance not found" }),
        )
    })?;

    let mut tx = pool.begin().await?;
    let row = sqlx::query(
        r#"
        select ti.state, ti.dag_id, ti.run_id, ti.task_id, ti.region_id, ti.region_index,
               ti.try_number, ti.max_tries, ti.start_date as ti_start_date, ti.next_method, ti.next_kwargs,
               ti.hostname, ti.unixname, ti.pid, ti.dag_version_id, ti.is_stub,
               dr.id as dag_run_id, dr.logical_date, dr.data_interval_start, dr.data_interval_end, dr.run_after,
               dr.start_date as dr_start_date, dr.end_date as dr_end_date,
               dr.clear_number, dr.run_type, dr.state as run_state, dr.conf,
               dr.triggering_user_name, dr.partition_key, dr.partition_date,
               (select n.content from dag_run_note n where n.dag_run_id = dr.id) as note,
               (select bt.team_name from dag d2
                  left join dag_bundle_team bt on bt.dag_bundle_name = d2.bundle_name
                 where d2.dag_id = ti.dag_id) as team_name,
               exists (select 1 from dagrun_asset_event dae where dae.dag_run_id = dr.id)
                 as has_consumed_asset_events,
               d.owners
        from task_instance ti
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
        join dag d on d.dag_id = ti.dag_id
        where ti.id = $1
        for update of ti
        "#,
    )
    .bind(ti_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": "Task Instance not found",
        })));
    };
    let region_id: uuid::Uuid = row.try_get("region_id")?;
    let region_index: i32 = row.try_get("region_index")?;
    let dag_version_id: Option<uuid::Uuid> = row.try_get("dag_version_id")?;
    let is_stub: bool = row.try_get::<Option<bool>, _>("is_stub")?.unwrap_or(false);

    let previous_state: Option<String> = row.try_get("state")?;
    let hostname: Option<String> = row.try_get("hostname")?;
    let unixname: Option<String> = row.try_get("unixname")?;
    let pid: Option<i32> = row.try_get("pid")?;
    let next_kwargs: Option<Value> = row.try_get("next_kwargs")?;
    let resuming = next_kwargs.as_ref().is_some_and(python_truthy);

    // The client identity is nullable in the table, and a successor attempt starts with it
    // empty (`_PER_ATTEMPT_COLUMNS`), so a queued retry has no hostname yet.
    let same_client = hostname.as_deref() == Some(payload.hostname.as_str())
        && unixname.as_deref() == Some(payload.unixname.as_str())
        && pid == Some(payload.pid);
    if previous_state.as_deref() == Some("restarting") && !same_client {
        return Err(ExecutionError::Conflict(json!({
            "reason": "running_elsewhere",
            "previous_state": "restarting",
        })));
    }
    let duplicate = previous_state.as_deref() == Some("running") && same_client;
    if !duplicate && previous_state.as_deref() != Some("queued") {
        return Err(ExecutionError::Conflict(json!({
            "reason": "invalid_state",
            "message": "TI was not in a state where it could be marked as running",
            "previous_state": previous_state,
        })));
    }

    sqlx::query(
        r#"
        update task_instance
           set state = 'running', hostname = $2, unixname = $3, pid = $4,
               start_date = case when $5 then start_date else $6::timestamptz end,
               end_date = null, last_heartbeat_at = now(),
               retry_delay_override = null, retry_at = null, retry_reason = null,
               updated_at = now()
         where id = $1
        "#,
    )
    .bind(ti_id)
    .bind(&payload.hostname)
    .bind(&payload.unixname)
    .bind(payload.pid)
    .bind(resuming)
    .bind(payload.start_date)
    .execute(&mut *tx)
    .await?;

    if !duplicate {
        let logical_date: Option<DateTime<Utc>> = row.try_get("logical_date")?;
        let owners: Option<String> = row.try_get("owners")?;
        let extra = if payload.hostname.is_empty() {
            Value::Null
        } else {
            Value::String(python_json(&json!({ "host_name": payload.hostname })))
        };
        sqlx::query(
            r#"
            insert into log (dttm, event, task_instance_id, task_id, dag_id, run_id, map_index,
                             try_number, logical_date, owner, extra)
            values (now(), 'running', $1, $2, $3, $4, $5, $6, $7, $8, $9)
            "#,
        )
        .bind(ti_id)
        .bind(row.try_get::<String, _>("task_id")?)
        .bind(row.try_get::<String, _>("dag_id")?)
        .bind(row.try_get::<String, _>("run_id")?)
        .bind(row.try_get::<i32, _>("region_index")?)
        .bind(row.try_get::<i32, _>("try_number")?)
        .bind(logical_date)
        .bind(owners)
        .bind(extra.as_str())
        .execute(&mut *tx)
        .await?;
    }

    // The reference reloads the run after the write and 404s when it disappeared mid-request.
    let dag_id: String = row.try_get("dag_id")?;
    let run_id: String = row.try_get("run_id")?;
    let run_exists: bool = sqlx::query_scalar(
        "select exists (select 1 from dag_run where dag_id = $1 and run_id = $2)",
    )
    .bind(&dag_id)
    .bind(&run_id)
    .fetch_one(&mut *tx)
    .await?;
    if !run_exists {
        tx.rollback().await?;
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": format!("DagRun with dag_id={dag_id} and run_id={run_id} not found"),
        })));
    }

    // `xcom_keys_to_clear` is skipped when resuming from a trigger.
    let next_method: Option<String> = row.try_get("next_method")?;
    let xcom_keys: Vec<String> = if next_method.is_some() {
        Vec::new()
    } else {
        sqlx::query_scalar("select key from xcom_v2 where task_instance_id = $1")
            .bind(ti_id)
            .fetch_all(&mut *tx)
            .await?
    };
    let (reschedule_count, first_reschedule): (i64, Option<DateTime<Utc>>) =
        sqlx::query_as("select count(*), min(start_date) from task_reschedule where ti_id = $1")
            .bind(ti_id)
            .fetch_one(&mut *tx)
            .await?;

    let mut dag_run = dag_run_json(&row)?;
    if row.try_get::<bool, _>("has_consumed_asset_events")?
        && let Some(object) = dag_run.as_object_mut()
    {
        object.insert(
            "consumed_asset_events".to_string(),
            crate::asset_changes::consumed_asset_events(&mut tx, row.try_get("dag_run_id")?)
                .await?,
        );
    }
    // Region/loop context and stub arg bindings: only a regional or stub task pays for the
    // pinned Dag load (`routes/task_instances.py:378-421`).
    let extras = crate::mapped::run_extras(
        &mut tx,
        &crate::mapped::Coordinates {
            dag_id: dag_id.clone(),
            run_id: run_id.clone(),
            task_id: row.try_get("task_id")?,
            dag_version_id,
            region_id,
            region_index,
            is_stub,
        },
        api_version,
    )
    .await?;
    let try_number: i32 = row.try_get("try_number")?;
    let max_tries: i32 = row.try_get("max_tries")?;
    let should_retry = previous_state.as_deref() == Some("restarting")
        || (max_tries != 0 && try_number <= max_tries);

    let mut context = Map::new();
    context.insert("dag_run".into(), dag_run);
    // The 2026-10-30 version bundle added these fields; older clients never see them
    // (`execution_api/versions/v2026_10_30.py`).
    let context_fields = crate::mapped::has_context_fields(api_version);
    if context_fields {
        if let Some(loop_context) = extras.loop_context {
            context.insert("loop".into(), loop_context);
        }
        if let Some(expanded) = extras.expanded_ti_count {
            context.insert("expanded_ti_count".into(), json!(expanded));
        }
    }
    context.insert("task_reschedule_count".into(), json!(reschedule_count));
    if first_reschedule.is_some() {
        context.insert(
            "first_task_reschedule_start_date".into(),
            isoformat_utc(first_reschedule),
        );
    }
    context.insert("max_tries".into(), json!(max_tries));
    context.insert("variables".into(), json!([]));
    context.insert("connections".into(), json!([]));
    if next_method.is_some() {
        context.insert("next_method".into(), json!(next_method));
        context.insert(
            "next_kwargs".into(),
            row.try_get::<Option<Value>, _>("next_kwargs")?
                .unwrap_or(Value::Null),
        );
    }
    context.insert("xcom_keys_to_clear".into(), json!(xcom_keys));
    context.insert("should_retry".into(), json!(should_retry));
    if next_method.is_some() {
        context.insert(
            "start_date".into(),
            isoformat_utc(row.try_get("ti_start_date")?),
        );
    }
    if let Some(arg_bindings) = extras.arg_bindings {
        context.insert("arg_bindings".into(), arg_bindings);
    }
    if context_fields {
        context.insert("multi_team".into(), json!(false));
    }

    tx.commit().await?;

    let refresh = match (scope, refresh) {
        ("workload", Some(refresh)) => {
            let now = Utc::now().timestamp();
            execution_token(&ti_id.to_string(), refresh, now).ok()
        }
        _ => None,
    };
    Ok(RunContext {
        body: Value::Object(context).to_string(),
        refresh,
    })
}

/// Outcome of `PATCH /task-instances/{id}/state`: 204, or 200 for a duplicate state.
pub struct StateOutcome {
    pub duplicate: bool,
}

/// Validates `trigger_kwargs` for the negotiated API version and returns the JSON object to store.
///
/// `RemoveStringTriggerKwargs` (`execution_api/versions/v2026_12_01.py:28-49`) rejects strings
/// only for clients on older API versions; head rejects them through the body schema
/// (`TIDeferredStatePayload.trigger_kwargs: dict[str, JsonValue]`, `datamodels/taskinstance.py:156-180`).
fn validate_deferred_trigger_kwargs(
    body: &Value,
    api_version: &str,
) -> Result<Value, ExecutionError> {
    match body.get("trigger_kwargs") {
        None => Ok(json!({})),
        Some(Value::Object(map)) => Ok(Value::Object(map.clone())),
        Some(Value::String(_)) if api_version != HEAD_VERSION => {
            Err(ExecutionError::InvalidPayload(json!({
                "reason": "invalid_trigger_kwargs",
                "message": "trigger_kwargs must be a serialized dict, not a string",
            })))
        }
        Some(other) => {
            let detail = if api_version == HEAD_VERSION {
                json!([{
                    "type": "dict_type",
                    "loc": ["body", "deferred", "trigger_kwargs"],
                    "msg": "Input should be a valid dictionary",
                    "input": other,
                }])
            } else {
                // `ModifyDeferredTaskKwargsToJsonValue` landed in 2026-04-06; before it the old
                // schema's dict branch was `dict[str, any]` (`versions/v2026_04_06.py`).
                let dictionary = if api_version <= "2025-11-05" {
                    "dict[str,any]"
                } else {
                    "dict[str,json-or-python[json=any,python=tagged-union[list[...],dict[str,...],str,bool,int,float,none]]]"
                };
                json!([
                    {
                        "type": "dict_type",
                        "loc": ["body", "deferred", "trigger_kwargs", dictionary],
                        "msg": "Input should be a valid dictionary",
                        "input": other,
                    },
                    {
                        "type": "string_type",
                        "loc": ["body", "deferred", "trigger_kwargs", "str"],
                        "msg": "Input should be a valid string",
                        "input": other,
                    }
                ])
            };
            Err(ExecutionError::InvalidPayload(detail))
        }
    }
}

/// Serializes validated `trigger_kwargs` for `trigger.kwargs`: Fernet-encrypted JSON when
/// `[core] fernet_key` is set, else plain JSON (`models/trigger.py:162-167`).
fn encode_deferred_trigger_kwargs(
    kwargs: &Value,
    fernet_key: Option<&str>,
) -> Result<String, ExecutionError> {
    let plaintext = python_json(kwargs);
    match fernet_key.filter(|keys| !keys.trim().is_empty()) {
        Some(keys) => airflow_fernet::encrypt_new(plaintext.as_bytes(), keys).map_err(|err| {
            ExecutionError::Internal(format!("cannot encrypt trigger kwargs: {err:?}"))
        }),
        None => Ok(plaintext),
    }
}

/// `[state_store] backend` default (`config.yml`): the backend that keeps its keys in
/// `task_state_store`. Any other backend is user code with its own storage.
const METASTORE_BACKEND: &str = "airflow.state.metastore.MetastoreBackend";

fn metastore_state_backend() -> bool {
    airflow_config::get("state_store", "backend")
        .map(|backend| backend.trim() == METASTORE_BACKEND)
        .unwrap_or(true)
}

/// `State.unfinished` (`utils/state.py`): the task states `_stop_remaining_tasks` fetches, plus NULL.
const UNFINISHED_STATES: [&str; 8] = [
    "scheduled",
    "queued",
    "running",
    "restarting",
    "up_for_retry",
    "up_for_reschedule",
    "deferred",
    "awaiting_input",
];

/// `PATCH /execution/task-instances/{id}/state` for the canary's four transitions.
///
/// Sources: `execution_api/routes/task_instances.py:895-1000` (terminal/retry/deferred), the
/// duration SQL at `models/taskinstance.py:3481-3487`, the retry archive/successor at
/// `models/taskinstance.py:1773-1812`, the duplicate/invalid guards at `:605-631`,
/// `execution_api/versions/v2026_12_01.py:28-49` (string kwargs rejected for older versions) and
/// `models/trigger.py:162-167` (Fernet-encrypted JSON kwargs).
/// `is_deadlock_error` (`utils/sqlalchemy.py:776-789`): a deadlock is transient, so the route
/// answers 5xx and the Task SDK retries instead of failing the task.
fn is_deadlock(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(database) if database.code().as_deref() == Some("40P01"))
}

/// A `DataError` (SQLSTATE class 22) is a client error: 3.4.1 lets it reach the 422 handler
/// instead of marking the task failed (`api_fastapi/common/exceptions.py:139-152`).
fn is_data_error(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(database)
        if database.code().is_some_and(|code| code.starts_with("22")))
}

pub async fn update_state(
    pool: &PgPool,
    id: &str,
    scope: &str,
    body: &Value,
    api_version: &str,
) -> Result<StateOutcome, ExecutionError> {
    // Only `/run` opts into workload tokens (`task_instances.py:138`).
    if scope != "execution" {
        return Err(ExecutionError::Forbidden(serde_json::json!(format!(
            "Scope '{scope}' is not allowed for this endpoint"
        ))));
    }
    let Some(raw_state) = body.get("state") else {
        return Err(ExecutionError::InvalidPayload(json!([{
            "type": "missing",
            "loc": ["body", "_other_", "state"],
            "msg": "Field required",
            "input": body,
        }])));
    };
    // `TIStateUpdate` is a discriminated union and the discriminator never fails
    // (`datamodels/taskinstance.py:250-295`): a state that names no member lands on
    // TITargetStatePayload ("_other_") and fails its `IntermediateTIState` enum.
    const MEMBER_STATES: [&str; 10] = [
        "success",
        "failed",
        "skipped",
        "removed",
        "upstream_failed",
        "server_terminated",
        "up_for_retry",
        "up_for_reschedule",
        "deferred",
        "awaiting_input",
    ];
    const TARGET_STATES: [&str; 3] = ["scheduled", "queued", "restarting"];
    let named_member = raw_state
        .as_str()
        .is_some_and(|state| MEMBER_STATES.contains(&state) || TARGET_STATES.contains(&state));
    if !named_member {
        const EXPECTED: &str = "'scheduled', 'queued', 'restarting', 'up_for_retry', 'up_for_reschedule', 'deferred' or 'awaiting_input'";
        return Err(ExecutionError::InvalidPayload(json!([{
            "type": "enum",
            "loc": ["body", "_other_", "state"],
            "msg": format!("Input should be {EXPECTED}"),
            "input": raw_state,
            "ctx": { "expected": EXPECTED },
        }])));
    }
    let state = raw_state.as_str().unwrap_or_default();
    let deferred_kwargs = match state {
        "deferred" => Some(validate_deferred_trigger_kwargs(body, api_version)?),
        _ => None,
    };
    let deferred_timeout = match state {
        "deferred" => validate_timedelta_body(body, "deferred", "trigger_timeout")?,
        "awaiting_input" => validate_timedelta_body(body, "awaiting_input", "timeout")?,
        _ => None,
    };
    let ti_id = uuid::Uuid::parse_str(id).map_err(|_| {
        ExecutionError::NotFound(
            json!({ "reason": "not_found", "message": "Task Instance not found" }),
        )
    })?;

    let terminal_end_date = if matches!(
        state,
        "failed" | "skipped" | "removed" | "upstream_failed" | "server_terminated"
    ) {
        validate_terminal_payload(body)?
    } else {
        None
    };

    if state == "server_terminated" {
        return acknowledge_server_terminated(pool, ti_id, body, terminal_end_date).await;
    }

    let mut tx = pool.begin().await?;
    // A failure on a `fail_fast` Dag locks the DagRun row before the attempt, the lock order the
    // other task-instance writers use (`acknowledge_server_terminated` below, the clear API).
    // Two failures arriving together then serialize: each task changes once instead of both
    // waiting on the other's row in the fail-fast stop. A Dag without `fail_fast` locks nothing.
    if state == "failed" {
        sqlx::query(
            r#"
            select dr.id from dag_run dr
             where exists (
                 select 1 from task_instance ti
                  join dag d on d.dag_id = ti.dag_id
                  where ti.id = $1 and ti.dag_id = dr.dag_id and ti.run_id = dr.run_id
                    and d.fail_fast)
             for update of dr
            "#,
        )
        .bind(ti_id)
        .fetch_all(&mut *tx)
        .await?;
    }
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        select ti.state, ti.working_set, ti.dag_id, ti.run_id, ti.task_id,
               {PUBLIC_MAP_INDEX} as public_map_index,
               ti.region_index, ti.region_id, ti.try_number, ti.max_tries, ti.hostname,
               ti.start_date, ti.next_method, ti.next_kwargs, ti.dag_version_id,
               ti.context_carrier,
               dr.logical_date, d.owners, d.fail_fast, dr.partition_key, dr.partition_date,
               dr.created_dag_version_id, dr.bundle_version
        from task_instance ti
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
        join dag d on d.dag_id = ti.dag_id
        where ti.id = $1
        for update of ti
        "#,
        PUBLIC_MAP_INDEX = crate::mapped::PUBLIC_MAP_INDEX,
    )))
    .bind(ti_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": "Task Instance not found",
        })));
    };
    let working_set: Option<bool> = row.try_get("working_set")?;
    if working_set != Some(true) {
        // The route checks liveness itself (`skip_auto_ti_attempt_live`) and the row is already
        // locked here, so no earlier query is added: archived is 410 from the 2026-10-30 API
        // version on, else 404.
        if working_set.is_none() && api_version >= "2026-10-30" {
            return Err(ExecutionError::Gone(json!({
                "reason": "not_found",
                "message": "Task Instance not found, it may have been moved to the Task Instance History table",
            })));
        }
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": "Task Instance not found",
        })));
    }
    let previous_state: Option<String> = row.try_get("state")?;
    if previous_state.as_deref() == Some(state) {
        tx.commit().await?;
        return Ok(StateOutcome { duplicate: true });
    }
    if previous_state.as_deref() != Some("running") {
        return Err(ExecutionError::Conflict(json!({
            "reason": "invalid_state",
            "message": "TI was not in the running state so it cannot be updated",
            "previous_state": previous_state,
        })));
    }

    let task_outlets: &[Value] = body
        .get("task_outlets")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let outlet_events: &[Value] = body
        .get("outlet_events")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    // Validated before any write, and before the catch-all that would mark the TI failed.
    if state == "success" {
        crate::asset_changes::validate_partition_keys(outlet_events).map_err(|message| {
            ExecutionError::InvalidPayload(json!({
                "reason": "invalid_partition_key",
                "message": message,
            }))
        })?;
    }

    let end_date = terminal_end_date.or_else(|| {
        body.get("end_date")
            .and_then(|value| serde_json::from_value::<DateTime<Utc>>(value.clone()).ok())
    });
    let rendered_map_index = body.get("rendered_map_index").and_then(Value::as_str);
    let retry_reason = body
        .get("retry_reason")
        .and_then(Value::as_str)
        .map(|reason| reason.chars().take(500).collect::<String>());
    let hostname: Option<String> = row.try_get("hostname")?;

    // A failed asset registration rewrites the state to `failed` below, and the log row must
    // record what was actually written.
    let mut state = state;
    match state {
        "success" | "failed" | "up_for_retry" | "skipped" | "removed" | "upstream_failed" => {
            let Some(end_date) = end_date else {
                return Err(ExecutionError::BadRequest(
                    "end_date is required".to_string(),
                ));
            };
            let has_rendered = body.get("rendered_map_index").is_some();
            sqlx::query(
                r#"
                update task_instance
                   set state = $2, end_date = $3,
                       updated_at = clock_timestamp(),
                       duration = case when start_date is not null
                                       then extract(epoch from ($3::timestamptz - start_date))
                                       else duration end,
                       retry_delay_override = case when $2 = 'up_for_retry' then $4
                                                   else retry_delay_override end,
                       retry_reason = case when $2 = 'up_for_retry' then $5
                                           when $2 = 'failed' then coalesce($5, retry_reason)
                                           else retry_reason end,
                       next_method = null, next_kwargs = 'null'::jsonb,
                       rendered_map_index = case when $7 then $6 else rendered_map_index end
                 where id = $1
                "#,
            )
            .bind(ti_id)
            .bind(state)
            .bind(end_date)
            .bind(body.get("retry_delay_seconds").and_then(Value::as_f64))
            .bind(&retry_reason)
            .bind(rendered_map_index)
            .bind(has_rendered)
            .execute(&mut *tx)
            .await?;

            if state == "success" {
                let dag_id: String = row.try_get("dag_id")?;
                let task_id: String = row.try_get("task_id")?;
                let run_id: String = row.try_get("run_id")?;
                let partition_key: Option<String> = row.try_get("partition_key")?;
                let task = crate::asset_changes::TaskRef {
                    id: ti_id,
                    dag_id: &dag_id,
                    task_id: &task_id,
                    run_id: &run_id,
                    map_index: row.try_get("public_map_index")?,
                    partition_key: partition_key.as_deref(),
                    partition_date: row.try_get("partition_date")?,
                };
                // A failed asset registration must not leave the TI running: 3.4.1 rolls the
                // session back and re-applies the update with state FAILED, except for a
                // deadlock, which answers 5xx so the Task SDK retries
                // (`execution_api/routes/task_instances.py:692-710`).
                let mut registration = sqlx::Acquire::begin(&mut *tx).await?;
                match crate::asset_changes::register(
                    &mut registration,
                    &task,
                    task_outlets,
                    outlet_events,
                )
                .await
                {
                    Ok(()) => registration.commit().await?,
                    Err(err) => {
                        registration.rollback().await?;
                        if matches!(&err, ExecutionError::Database(error) if is_deadlock(error)) {
                            return Err(err);
                        }
                        if matches!(&err, ExecutionError::Database(error) if is_data_error(error)) {
                            return Err(ExecutionError::InvalidPayload(json!({
                                "reason": "Value rejected by database",
                                "statement": Value::Null,
                                "orig_error": Value::Null,
                                "message": "Serious error when handling your request. Check logs for more details",
                            })));
                        }
                        eprintln!(
                            "airflow-execution: error updating the state of {}/{}/{}: {err:?}; setting the task to failed",
                            task.dag_id, task.run_id, task.task_id
                        );
                        // `duration_expression_update(timezone.utcnow())`
                        // (`models/taskinstance.py:3466-3486`): the failure is stamped now, not
                        // with the payload end date.
                        sqlx::query(
                            r#"
                            update task_instance
                               set state = 'failed', end_date = clock_timestamp(),
                                   duration = case when start_date is not null
                                                   then extract(epoch from (clock_timestamp() - start_date))
                                                   else duration end,
                                   updated_at = now()
                             where id = $1
                            "#,
                        )
                        .bind(ti_id)
                        .execute(&mut *tx)
                        .await?;
                        state = "failed";
                    }
                }
            }
            if state == "up_for_retry" {
                successor(&mut tx, ti_id).await?;
            }
            // `_handle_fail_fast_for_dag` also runs when the asset registration above rewrote a
            // success to `failed`.
            if state == "failed"
                && row
                    .try_get::<Option<bool>, _>("fail_fast")?
                    .unwrap_or(false)
            {
                stop_remaining_tasks(&mut tx, &row).await?;
            }
        }
        "awaiting_input" => {
            // `TIAwaitingInputStatePayload` (`datamodels/taskinstance.py:209-228`): park with the
            // human deadline; the Core API response or the scheduler sweep resumes it.
            let next_method = body
                .get("next_method")
                .and_then(Value::as_str)
                .ok_or_else(|| ExecutionError::BadRequest("next_method is required".to_string()))?;
            let mut next_kwargs = body
                .get("next_kwargs")
                .cloned()
                .unwrap_or_else(|| json!({}));
            // Fixed lock order (`routes/task_instances.py:1012-1042`): the task instance row is
            // locked above, then the HITL detail. A response that landed before this park resumes
            // the task straight to `scheduled`; parking it would strand it with no trigger/sweep.
            let response = crate::hitl::lock_response(&mut tx, ti_id)
                .await?
                .filter(|response| response.responded_at.is_some());
            if let Some(response) = response {
                let event = crate::hitl::resume_event(&response);
                match &mut next_kwargs {
                    Value::Object(kwargs) => {
                        kwargs.insert("event".to_string(), event);
                    }
                    _ => next_kwargs = json!({ "event": event }),
                }
                sqlx::query(
                    r#"
                    update task_instance
                       set state = 'scheduled', trigger_id = null, next_method = $2,
                           next_kwargs = $3, scheduled_dttm = now(), updated_at = now()
                     where id = $1
                    "#,
                )
                .bind(ti_id)
                .bind(next_method)
                .bind(&next_kwargs)
                .execute(&mut *tx)
                .await?;
            } else {
                sqlx::query(
                    r#"
                    update task_instance
                       set state = 'awaiting_input', trigger_id = null,
                           next_method = $2, next_kwargs = $3,
                           trigger_timeout = case when $4::double precision is null then null
                                                  else now() + make_interval(secs => $4) end,
                           updated_at = now()
                     where id = $1
                    "#,
                )
                .bind(ti_id)
                .bind(next_method)
                .bind(&next_kwargs)
                .bind(deferred_timeout)
                .execute(&mut *tx)
                .await?;
            }
        }
        "up_for_reschedule" => {
            // `TIRescheduleStatePayload` (`datamodels/taskinstance.py:191-205`): one
            // `task_reschedule` row plus the TI's own end/duration (`routes/task_instances.py:1042-1072`).
            let Some(end_date) = end_date else {
                return Err(ExecutionError::BadRequest(
                    "end_date is required".to_string(),
                ));
            };
            let reschedule_date = body
                .get("reschedule_date")
                .and_then(|value| serde_json::from_value::<DateTime<Utc>>(value.clone()).ok())
                .ok_or_else(|| {
                    ExecutionError::BadRequest("reschedule_date is required".to_string())
                })?;
            sqlx::query(
                r#"
                insert into task_reschedule (ti_id, start_date, end_date, duration, reschedule_date)
                values ($1, now(), $2, trunc(extract(epoch from ($2::timestamptz - now())))::int, $3)
                "#,
            )
            .bind(ti_id)
            .bind(end_date)
            .bind(reschedule_date)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                r#"
                update task_instance
                   set state = 'up_for_reschedule', end_date = $2,
                       duration = case when start_date is not null
                                       then extract(epoch from ($2::timestamptz - start_date))
                                       else duration end,
                       next_method = null, next_kwargs = 'null'::jsonb, updated_at = now()
                 where id = $1
                "#,
            )
            .bind(ti_id)
            .bind(end_date)
            .execute(&mut *tx)
            .await?;
        }
        "deferred" => {
            let classpath = body
                .get("classpath")
                .and_then(Value::as_str)
                .ok_or_else(|| ExecutionError::BadRequest("classpath is required".to_string()))?;
            let kwargs = match deferred_kwargs.as_ref() {
                Some(kwargs) => {
                    let keys = airflow_config::get("core", "fernet_key")
                        .filter(|keys| !keys.trim().is_empty());
                    encode_deferred_trigger_kwargs(kwargs, keys.as_deref())?
                }
                None => {
                    return Err(ExecutionError::Internal(
                        "deferred trigger kwargs were not validated".to_string(),
                    ));
                }
            };
            let queue = body.get("queue").and_then(Value::as_str);
            // `kwargs` is the text column the model maps as `encrypted_kwargs`: a Fernet token
            // when `[core] fernet_key` is set, else plain JSON starting with `{`
            // (`models/trigger.py:162-185`).
            let trigger_id: i32 = sqlx::query_scalar(
                r#"
                insert into trigger (classpath, kwargs, queue, created_date)
                values ($1, $2, $3, now())
                returning id
                "#,
            )
            .bind(classpath)
            .bind(kwargs)
            .bind(queue)
            .fetch_one(&mut *tx)
            .await?;
            sqlx::query(
                r#"
                update task_instance
                   set state = 'deferred', trigger_id = $2, next_method = $3,
                       next_kwargs = $4,
                       trigger_timeout = case when $5::double precision is null then null
                                              else now() + make_interval(secs => $5) end,
                       updated_at = now()
                 where id = $1
                "#,
            )
            .bind(ti_id)
            .bind(trigger_id)
            .bind(body.get("next_method").and_then(Value::as_str))
            .bind(
                body.get("next_kwargs")
                    .cloned()
                    .unwrap_or_else(|| json!({})),
            )
            .bind(deferred_timeout)
            .execute(&mut *tx)
            .await?;
        }
        other => {
            return Err(ExecutionError::NotPorted(format!(
                "state '{other}' is not ported"
            )));
        }
    }

    // The reference logs the original attempt, including for `up_for_retry`.
    let extra = hostname
        .as_deref()
        .filter(|host| !host.is_empty())
        .map(|host| python_json(&json!({ "host_name": host })));
    sqlx::query(
        r#"
        insert into log (dttm, event, task_instance_id, task_id, dag_id, run_id, map_index,
                         try_number, logical_date, owner, extra)
        values (now(), $2, $1, $3, $4, $5, $6, $7, $8, $9, $10)
        "#,
    )
    .bind(ti_id)
    .bind(state)
    .bind(row.try_get::<String, _>("task_id")?)
    .bind(row.try_get::<String, _>("dag_id")?)
    .bind(row.try_get::<String, _>("run_id")?)
    .bind(row.try_get::<i32, _>("region_index")?)
    .bind(row.try_get::<i32, _>("try_number")?)
    .bind(row.try_get::<Option<DateTime<Utc>>, _>("logical_date")?)
    .bind(row.try_get::<Option<String>, _>("owners")?)
    .bind(extra)
    .execute(&mut *tx)
    .await?;

    // `[state_store] clear_on_success` (`routes/task_instances.py:763-784`): the attempt's keys
    // go away with its success, in the same transaction. A custom backend is user code: the
    // metastore rows are not its storage, so leave them and say so.
    if state == "success"
        && airflow_config::get("state_store", "clear_on_success")
            .and_then(|value| airflow_config::parse_bool(&value))
            .unwrap_or(false)
    {
        if metastore_state_backend() {
            sqlx::query(
                r#"
                delete from task_state_store
                 where dag_id = $1 and run_id = $2 and task_id = $3
                   and region_id = $4 and region_index = $5
                "#,
            )
            .bind(row.try_get::<String, _>("dag_id")?)
            .bind(row.try_get::<String, _>("run_id")?)
            .bind(row.try_get::<String, _>("task_id")?)
            .bind(row.try_get::<uuid::Uuid, _>("region_id")?)
            .bind(row.try_get::<i32, _>("region_index")?)
            .execute(&mut *tx)
            .await?;
        } else {
            eprintln!(
                "airflow-execution: [state_store] backend is not the metastore backend; \
                 the task state store was not cleared on success"
            );
        }
    }

    tx.commit().await?;
    Ok(StateOutcome { duplicate: false })
}

/// `_stop_remaining_tasks` (`models/taskinstance.py:213-240`): after a failed task of a
/// `fail_fast` Dag, every other unfinished task of the run is failed when already running or
/// skipped otherwise; teardown tasks and tasks missing from the run's Dag version are left alone.
pub async fn stop_remaining_tasks(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &sqlx::postgres::PgRow,
) -> Result<(), sqlx::Error> {
    let dag_id: String = row.try_get("dag_id")?;
    let run_id: String = row.try_get("run_id")?;
    let task_id: String = row.try_get("task_id")?;
    let version_id = run_version(tx, row).await?;
    // An unreadable Dag document must not roll back the failure it arrived with: keep the state
    // and say why nothing was stopped. Only a database error ends the request.
    let data = match run_serialized_data(tx, &dag_id, version_id).await {
        Ok(Some(data)) => data,
        Ok(None) => return Ok(()),
        Err(sqlx::Error::Protocol(reason)) => {
            eprintln!(
                "airflow-execution: cannot decode the serialized Dag of {dag_id} \
                 (version {version_id:?}): {reason}; not stopping the run's tasks"
            );
            return Ok(());
        }
        Err(err) => return Err(err),
    };
    let tasks = airflow_dags::task_settings::DagTasks::from_data(&data);
    // `dag.task_dict.get(ti.task_id)` and `task.is_teardown`.
    let stoppable: Vec<String> = tasks
        .tasks()
        .iter()
        .filter(|(_, task)| task.get("is_teardown").and_then(Value::as_bool) != Some(true))
        .map(|(task_id, _)| task_id.clone())
        .collect();

    // The Log rows the reference adds before `set_state`: one per stopped attempt. Archived
    // attempts are absent because `fetch_task_instances` eager-loads `TI.dag_run`
    // (`lazy="joined", innerjoin=True`, `models/taskinstance.py:1274`) whose relationship
    // filters `working_set is true` (`models/dagrun.py:377-384`): the inner join drops them.
    sqlx::query(
        r#"
        insert into log (dttm, event, task_instance_id, task_id, dag_id, run_id, map_index,
                         try_number, logical_date, owner, extra)
        select now(),
               case when ti.state = 'running' then 'fail task' else 'skip task' end,
               ti.id, ti.task_id, ti.dag_id, ti.run_id, ti.region_index, ti.try_number,
               dr.logical_date, null,
               case when ti.state = 'running'
                    then 'Forcing task to fail due to dag''s `fail_fast` setting.'
                    else 'Skipping task due to dag''s `fail_fast` setting.' end
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.dag_id = $1 and ti.run_id = $2
           and ti.task_id <> $3
           and ti.task_id = any($4::text[])
           and (ti.state is null or ti.state = any($5::text[]))
           and ti.working_set is not null
        "#,
    )
    .bind(&dag_id)
    .bind(&run_id)
    .bind(&task_id)
    .bind(&stoppable)
    .bind(UNFINISHED_STATES.as_slice())
    .execute(&mut **tx)
    .await?;

    // One statement for the run: `ti.error()` keeps only the state, `ti.set_state(SKIPPED)` also
    // fills the start/end dates, the duration and clears the retry policy of a retrying attempt.
    // `updated_at` has an `onupdate` in 3.4.1; one wall-clock value per run serves the dates and
    // the duration, since the transaction may have waited for the run lock.
    sqlx::query(
        r#"
        with at as materialized (select clock_timestamp() as now)
        update task_instance ti
           set state = case when ti.state = 'running' then 'failed'
                            else 'skipped' end,
               start_date = case when ti.state = 'running' then ti.start_date
                                 else coalesce(ti.start_date, at.now) end,
               end_date = case when ti.state = 'running' then ti.end_date
                               else coalesce(ti.end_date, at.now) end,
               duration = case when ti.state = 'running' then ti.duration
                               else extract(epoch from (coalesce(ti.end_date, at.now)
                                                        - coalesce(ti.start_date, at.now))) end,
               retry_reason = case when ti.state = 'up_for_retry' then null
                                   else ti.retry_reason end,
               retry_delay_override = case when ti.state = 'up_for_retry' then null
                                           else ti.retry_delay_override end,
               retry_at = case when ti.state = 'up_for_retry' then null else ti.retry_at end,
               updated_at = at.now
          from at
         where ti.dag_id = $1 and ti.run_id = $2
           and ti.task_id <> $3
           and ti.task_id = any($4::text[])
           and (ti.state is null or ti.state = any($5::text[]))
           and ti.working_set is not null
        "#,
    )
    .bind(&dag_id)
    .bind(&run_id)
    .bind(&task_id)
    .bind(&stoppable)
    .bind(UNFINISHED_STATES.as_slice())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `prepare_db_for_next_try`: archive the attempt and insert its successor as `up_for_retry`.
pub async fn successor(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    old_id: uuid::Uuid,
) -> Result<String, sqlx::Error> {
    let old_try: i32 = sqlx::query_scalar("select try_number from task_instance where id = $1")
        .bind(old_id)
        .fetch_one(&mut **tx)
        .await?;
    sqlx::query(
        r#"
        update task_instance
           set working_set = null, archived_reason = 'retry',
               state = case when state in ('success', 'failed', 'skipped', 'removed', 'upstream_failed')
                            then state else 'failed' end,
               end_date = coalesce(end_date, now()),
               duration = coalesce(duration, case when start_date is not null
                                 then extract(epoch from (now() - start_date)) end),
               trigger_id = null, updated_at = now()
         where id = $1
        "#,
    )
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    let new_id = uuid::Uuid::now_v7().to_string();
    // Every column the reference keeps is copied; `_PER_ATTEMPT_COLUMNS`
    // (`models/taskinstance.py:149-160`) start empty and are the only ones nulled.
    sqlx::query(
        r#"
        insert into task_instance (
            id, task_id, dag_id, run_id, region_index, region_id, state, try_number, max_tries,
            working_set, archived_reason, hostname, unixname, pool, pool_slots, queue,
            priority_weight, operator, custom_operator_name, is_stub, executor, executor_config,
            start_date, end_date, duration, queued_dttm, scheduled_dttm, queued_by_job_id,
            last_heartbeat_at, pid, dag_version_id, context_carrier, task_display_name,
            retry_reason, retry_at, retry_delay_override, external_executor_id, trigger_id,
            trigger_timeout, next_method, next_kwargs, rendered_map_index, updated_at
        )
        select $1::uuid, ti.task_id, ti.dag_id, ti.run_id, ti.region_index, ti.region_id,
               'up_for_retry', $2, ti.max_tries, true, null, null, null, ti.pool,
               ti.pool_slots, ti.queue, ti.priority_weight, ti.operator, ti.custom_operator_name,
               ti.is_stub, ti.executor, ti.executor_config, null, null, null, null, null, null,
               null, null, ti.dag_version_id, ti.context_carrier, ti.task_display_name,
               ti.retry_reason,
               case when ti.retry_delay_override is not null
                    then coalesce(ti.end_date, now()) + make_interval(secs => ti.retry_delay_override)
                    else null end,
               ti.retry_delay_override, null, null, ti.trigger_timeout,
               ti.next_method, ti.next_kwargs, ti.rendered_map_index, ti.updated_at
        from task_instance ti where ti.id = $3
        "#,
    )
    .bind(&new_id)
    .bind(old_try + 1)
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    // `prepare_db_for_next_try` carries `TaskInstanceNote` over to the successor
    // (`models/taskinstance.py:1806-1812`), timestamps included.
    sqlx::query(
        r#"
        insert into task_instance_note (ti_id, user_id, content, created_at, updated_at)
        select $1::uuid, user_id, content, created_at, updated_at
        from task_instance_note where ti_id = $2
        "#,
    )
    .bind(&new_id)
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    Ok(new_id)
}

#[derive(Debug)]
struct TimedeltaError {
    kind: &'static str,
    message: Option<&'static str>,
}

fn parse_timedelta(value: &Value) -> Result<Option<f64>, TimedeltaError> {
    match value {
        Value::Null => Ok(None),
        Value::Bool(value) => Ok(Some(if *value { 1.0 } else { 0.0 })),
        Value::Number(number) => number.as_f64().map(Some).ok_or(TimedeltaError {
            kind: "time_delta_type",
            message: None,
        }),
        Value::String(text) => parse_timedelta_string(text).map(Some),
        _ => Err(TimedeltaError {
            kind: "time_delta_type",
            message: None,
        }),
    }
}

fn parse_timedelta_string(text: &str) -> Result<f64, TimedeltaError> {
    let invalid = |message| TimedeltaError {
        kind: "time_delta_parsing",
        message: Some(message),
    };
    if text.is_empty() || text == "PT" || text == "P" {
        return Err(invalid("input is too short"));
    }
    let (sign, rest) = match text.as_bytes()[0] {
        b'-' => (-1.0, &text[1..]),
        b'+' => (1.0, &text[1..]),
        _ => (1.0, text),
    };
    let Some(mut chars) = rest.strip_prefix('P') else {
        let first = rest.chars().next().unwrap_or_default();
        if first.is_ascii_digit() {
            return Err(invalid(
                "\"day\" identifier in duration not correctly formatted",
            ));
        }
        return Err(invalid("invalid character in hour"));
    };
    let mut total = 0.0;
    let mut any = false;
    let mut in_time = false;
    while !chars.is_empty() {
        if let Some(after) = chars.strip_prefix('T') {
            if in_time {
                return Err(invalid("quantity invalid in time part of duration"));
            }
            in_time = true;
            chars = after;
            continue;
        }
        let number_len = chars
            .bytes()
            .take_while(|byte| byte.is_ascii_digit() || *byte == b'.')
            .count();
        if number_len == 0 {
            return Err(invalid("invalid digit in duration"));
        }
        let (number_text, after_number) = chars.split_at(number_len);
        let Ok(number) = number_text.parse::<f64>() else {
            return Err(invalid("invalid digit in duration"));
        };
        let unit = after_number.chars().next().ok_or_else(|| {
            invalid(if in_time {
                "quantity invalid in time part of duration"
            } else {
                "quantity invalid in date part of duration"
            })
        })?;
        let multiplier = match (in_time, unit) {
            (false, 'Y') => 365.0 * 86400.0,
            (false, 'M') => 30.0 * 86400.0,
            (false, 'W') => 7.0 * 86400.0,
            (false, 'D') => 86400.0,
            (true, 'H') => 3600.0,
            (true, 'M') => 60.0,
            (true, 'S') => 1.0,
            (true, _) => return Err(invalid("quantity invalid in time part of duration")),
            (false, _) => return Err(invalid("quantity invalid in date part of duration")),
        };
        total += number * multiplier;
        any = true;
        chars = &after_number[unit.len_utf8()..];
    }
    if !any {
        return Err(invalid("input is too short"));
    }
    Ok(sign * total)
}

fn validate_timedelta_body(
    body: &Value,
    payload: &str,
    field: &str,
) -> Result<Option<f64>, ExecutionError> {
    let Some(value) = body.get(field) else {
        return Ok(None);
    };
    match parse_timedelta(value) {
        Ok(seconds) => Ok(seconds),
        Err(error) => {
            let message = match error.message {
                Some(detail) => format!("Input should be a valid timedelta, {detail}"),
                None => "Input should be a valid timedelta".to_string(),
            };
            let mut entry = Map::new();
            entry.insert("type".to_string(), json!(error.kind));
            entry.insert("loc".to_string(), json!(["body", payload, field]));
            entry.insert("msg".to_string(), json!(message));
            entry.insert("input".to_string(), value.clone());
            if let Some(detail) = error.message {
                entry.insert("ctx".to_string(), json!({"error": detail}));
            }
            Err(ExecutionError::InvalidPayload(json!([Value::Object(
                entry
            )])))
        }
    }
}

fn validate_terminal_payload(body: &Value) -> Result<Option<DateTime<Utc>>, ExecutionError> {
    const FIELDS: [&str; 7] = [
        "state",
        "end_date",
        "rendered_map_index",
        "retry_reason",
        "hostname",
        "pid",
        "loop_decision",
    ];
    if let Value::Object(map) = body {
        for key in map.keys() {
            if !FIELDS.contains(&key.as_str()) {
                return Err(ExecutionError::InvalidPayload(json!([{
                    "type": "extra_forbidden",
                    "loc": ["body", "_terminal_", key],
                    "msg": "Extra inputs are not permitted",
                    "input": map.get(key).cloned().unwrap_or(Value::Null),
                }])));
            }
        }
    }
    let Some(value) = body.get("end_date") else {
        return Err(ExecutionError::InvalidPayload(json!([{
            "type": "missing",
            "loc": ["body", "_terminal_", "end_date"],
            "msg": "Field required",
            "input": body,
        }])));
    };
    let parsed: Option<DateTime<Utc>> = serde_json::from_value(value.clone()).ok();
    let Some(parsed) = parsed else {
        let text = value.as_str().unwrap_or_default();
        let error = if text.chars().count() < 10 {
            "input is too short"
        } else {
            "invalid datetime"
        };
        return Err(ExecutionError::InvalidPayload(json!([{
            "type": "datetime_from_date_parsing",
            "loc": ["body", "_terminal_", "end_date"],
            "msg": format!("Input should be a valid datetime or date, {error}"),
            "input": value,
            "ctx": {"error": error},
        }])));
    };
    Ok(Some(parsed))
}

/// The `/state` payload must name the running task exactly. A missing payload hostname or pid is
/// a mismatch even when the row is NULL, as `task_instances.py` compares in 3.4.1.
fn running_elsewhere(
    row_hostname: Option<&str>,
    row_pid: Option<i32>,
    body_hostname: Option<&str>,
    body_pid: Option<i32>,
) -> bool {
    body_hostname.is_none()
        || body_pid.is_none()
        || body_hostname != row_hostname
        || body_pid != row_pid
}

async fn acknowledge_server_terminated(
    pool: &PgPool,
    ti_id: uuid::Uuid,
    body: &Value,
    end_date: Option<DateTime<Utc>>,
) -> Result<StateOutcome, ExecutionError> {
    let mut tx = pool.begin().await?;
    // `task_instances.py:469-480`: the DagRun row is locked before the attempt, the lock order
    // the other task-instance writers use.
    sqlx::query(
        r#"
        select dr.id from dag_run dr
         where exists (
             select 1 from task_instance ti
              where ti.id = $1 and ti.dag_id = dr.dag_id and ti.run_id = dr.run_id)
         for update of dr
        "#,
    )
    .bind(ti_id)
    .fetch_all(&mut *tx)
    .await?;
    let row = sqlx::query(
        r#"
        select ti.state, ti.working_set, ti.hostname, ti.pid, ti.try_number, ti.max_tries,
               ti.task_id, ti.dag_id, ti.run_id, ti.region_id, ti.region_index,
               dr.created_dag_version_id, dr.bundle_version
          from task_instance ti
          join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
         where ti.id = $1
         for update of ti
        "#,
    )
    .bind(ti_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(ExecutionError::NotFound(json!({"reason": "not_found"})));
    };
    let working_set: Option<bool> = row.try_get("working_set")?;
    if working_set.is_none() {
        tx.commit().await?;
        return Ok(StateOutcome { duplicate: false });
    }
    let hostname: Option<String> = row.try_get("hostname")?;
    let pid: Option<i32> = row.try_get("pid")?;
    let body_hostname = body.get("hostname").and_then(Value::as_str);
    let body_pid = body
        .get("pid")
        .and_then(Value::as_i64)
        .and_then(|value| i32::try_from(value).ok());
    if running_elsewhere(hostname.as_deref(), pid, body_hostname, body_pid) {
        return Err(ExecutionError::Conflict(
            json!({"reason": "running_elsewhere"}),
        ));
    }
    let state: Option<String> = row.try_get("state")?;
    match state.as_deref() {
        Some("restarting") => {
            let region_id: uuid::Uuid = row.try_get("region_id")?;
            if region_id != uuid::Uuid::nil() {
                return Err(ExecutionError::NotPorted(
                    "regional restarting attempts are not ported".to_string(),
                ));
            }
            let Some(end_date) = end_date else {
                return Err(ExecutionError::BadRequest(
                    "end_date is required".to_string(),
                ));
            };
            // `ti.end_date = payload.end_date; ti.set_duration()` (`taskinstance.py:501-502`,
            // `:2900-2906`) before the archival below closes the attempt.
            sqlx::query(
                r#"
                update task_instance
                   set end_date = $2,
                       duration = case when start_date is not null
                                       then extract(epoch from ($2::timestamptz - start_date))
                                       end,
                       updated_at = now()
                 where id = $1
                "#,
            )
            .bind(ti_id)
            .bind(end_date)
            .execute(&mut *tx)
            .await?;
            restart_successor(&mut tx, ti_id, &row).await?;
        }
        Some("success" | "failed" | "skipped" | "removed" | "upstream_failed") => {}
        _ => {
            return Err(ExecutionError::Conflict(json!({"reason": "invalid_state"})));
        }
    }
    tx.commit().await?;
    Ok(StateOutcome { duplicate: false })
}

/// `TaskInstance.complete_restart` (`models/taskinstance.py:1806-1841`): archive the cleared
/// attempt and leave the successor for the scheduler.
pub async fn restart_successor(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    old_id: uuid::Uuid,
    row: &sqlx::postgres::PgRow,
) -> Result<(), sqlx::Error> {
    let dag_id: String = row.try_get("dag_id")?;
    let run_id: String = row.try_get("run_id")?;
    let task_id: String = row.try_get("task_id")?;
    // `is_replaced_generated_work` (`models/taskinstance.py:1655-1672`): a mapped attempt whose
    // expansion was replaced has no successor; the attempt is archived as superseded.
    let replaced: bool = sqlx::query_scalar(
        r#"
        select exists (
            select 1 from dynamic_region
             where dag_id = $1 and run_id = $2 and node_id = $3
               and parent_region_id is null and forked_from_region_id is null)
        "#,
    )
    .bind(&dag_id)
    .bind(&run_id)
    .bind(&task_id)
    .fetch_one(&mut **tx)
    .await?;
    let region_index: i32 = row.try_get("region_index")?;
    if restart_is_superseded(region_index, replaced) {
        // The attempt is archived as superseded, then the replacement region's placeholder is
        // recreated (`dag_run.reconcile_legacy_expansions`, `models/dagrun.py:1954`); the
        // scheduler expands it again.
        airflow_dags::supersede_restarting_attempt(
            tx,
            &old_id.to_string(),
            &dag_id,
            &run_id,
            Utc::now(),
        )
        .await?;
        return Ok(());
    }
    let successor_id = successor(tx, old_id).await?;
    let try_number: i32 = row.try_get("try_number")?;
    let max_tries: i32 = row.try_get("max_tries")?;
    let version_id = run_version(tx, row).await?;
    let retries = task_retries(tx, &dag_id, &task_id, version_id).await?;
    let max_tries = match retries {
        Some(retries) => try_number + retries,
        None => max_tries.max(try_number),
    };
    // `successor.state = None`, `clear_next_method_args()` and the max-tries rule; the shared
    // retry helper already empties the per-attempt columns and carries the note.
    sqlx::query(
        r#"
        update task_instance
           set state = null, retry_at = null, next_method = null, next_kwargs = null,
               max_tries = $2, dag_version_id = coalesce($3::uuid, dag_version_id),
               updated_at = now()
         where id = $1::uuid
        "#,
    )
    .bind(&successor_id)
    .bind(max_tries)
    .bind(version_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// A mapped attempt whose task now has a top-level dynamic region was replaced: 3.4.1 archives
/// it as superseded instead of creating a successor.
fn restart_is_superseded(region_index: i32, replaced: bool) -> bool {
    region_index >= 0 && replaced
}

/// `DBDagBag._version_from_dag_run` (`models/dagbag.py:190-198`): the run's own version, else the
/// latest one.
async fn run_version(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    row: &sqlx::postgres::PgRow,
) -> Result<Option<uuid::Uuid>, sqlx::Error> {
    let created: Option<uuid::Uuid> = row.try_get("created_dag_version_id")?;
    let bundle_version: Option<String> = row.try_get("bundle_version")?;
    if bundle_version.is_none() || created.is_none() {
        let dag_id: String = row.try_get("dag_id")?;
        return sqlx::query_scalar(
            "select id from dag_version where dag_id = $1 order by version_number desc limit 1",
        )
        .bind(dag_id)
        .fetch_optional(&mut **tx)
        .await;
    }
    Ok(created)
}

/// The serialized Dag document of one version (the run's, else the latest), decoded from
/// `data` or the zlib `data_compressed` payload.
async fn run_serialized_data(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    dag_id: &str,
    version_id: Option<uuid::Uuid>,
) -> Result<Option<Value>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select data, data_compressed from serialized_dag
         where dag_version_id = coalesce(
                 $1::uuid,
                 (select id from dag_version where dag_id = $2
                   order by version_number desc limit 1))
        "#,
    )
    .bind(version_id)
    .bind(dag_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let data: Option<Value> = row.try_get("data")?;
    let compressed: Option<Vec<u8>> = row.try_get("data_compressed")?;
    serialized_document(data.as_ref(), compressed.as_deref()).map_err(sqlx::Error::Protocol)
}

/// The task's `retries` from the serialized Dag the run resolves to (`dag.get_task(ti.task_id)`
/// in `complete_restart`), or None when the task is missing.
async fn task_retries(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    dag_id: &str,
    task_id: &str,
    version_id: Option<uuid::Uuid>,
) -> Result<Option<i32>, sqlx::Error> {
    let data = run_serialized_data(tx, dag_id, version_id).await?;
    Ok(data
        .as_ref()
        .and_then(|data| task_retries_in(data, task_id)))
}

/// The Dag document stored for a version: `data`, else the zlib payload Airflow leaves in
/// `data_compressed` when `[core] compress_serialized_dags` is on. An undecodable payload is an
/// error, never "the task is missing".
fn serialized_document(
    data: Option<&Value>,
    compressed: Option<&[u8]>,
) -> Result<Option<Value>, String> {
    let data = data.filter(|value| !value.is_null());
    match (data, compressed) {
        (Some(data), _) => Ok(Some(data.clone())),
        (None, Some(blob)) => airflow_db::decode_compressed_payload(blob).map(Some),
        (None, None) => Ok(None),
    }
}

/// `dag.get_task(task_id).retries` over the effective serialized task settings, or None when the
/// task is missing.
fn task_retries_in(data: &Value, task_id: &str) -> Option<i32> {
    let tasks = airflow_dags::task_settings::DagTasks::from_data(data);
    let task = tasks.effective(task_id)?;
    let retries = task
        .get("retries")
        .and_then(|value| {
            value
                .as_i64()
                .or_else(|| value.as_f64().map(|float| float as i64))
        })
        .unwrap_or(0);
    Some(retries as i32)
}

/// `PUT /execution/task-instances/{id}/heartbeat`.
pub async fn heartbeat(
    pool: &PgPool,
    id: &str,
    hostname: &str,
    pid: i32,
) -> Result<(), ExecutionError> {
    let ti_id = uuid::Uuid::parse_str(id).map_err(|_| {
        ExecutionError::NotFound(
            json!({ "reason": "not_found", "message": "Task Instance not found" }),
        )
    })?;
    // The reference's fast path is an ORM update, so the attempt filter applies to it too.
    let updated = sqlx::query(
        "update task_instance set last_heartbeat_at = now(), updated_at = now() where id = $1 and working_set and state = 'running' and hostname = $2 and pid = $3",
    )
    .bind(ti_id)
    .bind(hostname)
    .bind(pid)
    .execute(pool)
    .await?
    .rows_affected();
    if updated > 0 {
        return Ok(());
    }
    let row =
        sqlx::query("select state, hostname, pid, working_set from task_instance where id = $1")
            .bind(ti_id)
            .fetch_optional(pool)
            .await?;
    let Some(row) = row else {
        return Err(ExecutionError::NotFound(json!({
            "reason": "not_found",
            "message": "Task Instance not found",
        })));
    };
    if !row
        .try_get::<Option<bool>, _>("working_set")?
        .unwrap_or(false)
    {
        return Err(ExecutionError::Gone(json!({
            "reason": "not_found",
            "message": "Task Instance not found, it may have been moved to the Task Instance History table",
        })));
    }
    let current_hostname: Option<String> = row.try_get("hostname")?;
    let current_pid: Option<i32> = row.try_get("pid")?;
    if current_hostname.as_deref() != Some(hostname) || current_pid != Some(pid) {
        return Err(ExecutionError::Conflict(json!({
            "reason": "running_elsewhere",
            "message": "TI is already running elsewhere",
            "current_hostname": current_hostname,
            "current_pid": current_pid,
        })));
    }
    let previous_state: Option<String> = row.try_get("state")?;
    Err(ExecutionError::Conflict(json!({
        "reason": "not_running",
        "message": "TI is no longer in the running state and task should terminate",
        "current_state": previous_state,
    })))
}

/// `PUT /execution/task-instances/{id}/rtif`: upsert the rendered fields (`rtif_v2`).
/// `ti_put_rtif` (`routes/task_instances.py:1346-1378`) and `update_rtif`
/// (`models/taskinstance.py:2670-2676`): store the rendered fields for a live attempt and keep the
/// RTIF history of the task bounded.
pub async fn rtif(
    pool: &PgPool,
    id: &str,
    rendered_fields: &Value,
    api_version: &str,
) -> Result<(), ExecutionError> {
    let ti_id = uuid::Uuid::parse_str(id).map_err(|_| {
        ExecutionError::NotFound(
            json!({ "reason": "not_found", "message": "Task Instance not found" }),
        )
    })?;
    if !rendered_fields.is_object() {
        return Err(ExecutionError::InvalidPayload(json!([{
            "type": "dict_type",
            "loc": ["body"],
            "msg": "Input should be a valid dictionary",
            "input": rendered_fields,
        }])));
    }
    let row = sqlx::query("select dag_id, task_id, working_set from task_instance where id = $1")
        .bind(ti_id)
        .fetch_optional(pool)
        .await?;
    let Some(row) = row else {
        return Err(ExecutionError::NotFound(
            json!({ "reason": "not_found", "message": "Task Instance not found" }),
        ));
    };
    if row.try_get::<Option<bool>, _>("working_set")? != Some(true) {
        // The automatic admission answers 410 for an archived attempt on the current API
        // versions; the handler's own message is the history one on the older ones.
        return Err(ExecutionError::Gone(if api_version >= "2026-10-30" {
            json!({
                "reason": "not_found",
                "message": "Task Instance not found in the working set; its attempt has been archived",
            })
        } else {
            json!({
                "reason": "not_found",
                "message": "Task Instance not found, it may have been moved to the Task Instance History table",
            })
        }));
    }
    let dag_id: String = row.try_get("dag_id")?;
    let task_id: String = row.try_get("task_id")?;
    let mut tx = pool.begin().await?;
    sqlx::query(
        r#"
        insert into rtif_v2 (id, task_instance_id, rendered_fields, k8s_pod_yaml)
        values ($1, $2, $3, null)
        on conflict (task_instance_id) do update set rendered_fields = excluded.rendered_fields
        "#,
    )
    .bind(uuid::Uuid::now_v7())
    .bind(ti_id)
    .bind(rendered_fields)
    .execute(&mut *tx)
    .await?;
    prune_rtif(&mut tx, &dag_id, &task_id).await?;
    tx.commit().await?;
    Ok(())
}

/// `RenderedTaskInstanceFields.delete_old_records` (`models/renderedtifields.py:294-372`): keep the
/// RTIF of the `[core] num_dag_runs_to_retain_rendered_fields` most recent runs of the Dag and
/// clear the next batch past them (older leftovers are `airflow db clean`'s).
async fn prune_rtif(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    dag_id: &str,
    task_id: &str,
) -> Result<(), sqlx::Error> {
    let num_to_keep: i64 = airflow_config::get("core", "num_dag_runs_to_retain_rendered_fields")
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(30);
    if num_to_keep <= 0 {
        return Ok(());
    }
    sqlx::query(
        r#"
        with recent as (
            select run_id from dag_run
             where dag_id = $1
             order by run_after desc, id desc
             offset $2 limit $2
        )
        delete from rtif_v2
         where task_instance_id in (
             -- Every attempt, archived included: the reference's DELETE runs with
             -- include_all_attempts=True (`renderedtifields.py:378-382`).
             select ti.id from task_instance ti
              where ti.dag_id = $1 and ti.task_id = $3
                and ti.run_id in (select run_id from recent)
         )
        "#,
    )
    .bind(dag_id)
    .bind(num_to_keep)
    .bind(task_id)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        r#"
        delete from rtif_v1
         where dag_id = $1 and task_id = $2
           and run_id not in (
               select run_id from dag_run
                where dag_id = $1 order by run_after desc, id desc limit $3
           )
        "#,
    )
    .bind(dag_id)
    .bind(task_id)
    .bind(num_to_keep)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `LOOP_XCOM_PREFIX` (`models/dynamic_region.py:56`).
const LOOP_XCOM_PREFIX: &str = "_airflow_loop_";

/// `reject_reserved_xcom_key` (`common/xcom.py:24`): only loop gates may write or delete these.
pub(crate) fn reject_reserved_xcom_key(key: &str) -> Result<(), ExecutionError> {
    if key.starts_with(LOOP_XCOM_PREFIX) {
        return Err(ExecutionError::BadRequest(
            "Reserved loop XCom key".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_FERNET_KEY: &str = "qyOVWl55xel275gBI9LtIWNMYOHDJvmj6XGX2HavK6A=";
    const LEGACY_VERSION: &str = "2026-10-30";

    fn deferred_body(trigger_kwargs: Option<Value>) -> Value {
        let mut body = json!({
            "state": "deferred",
            "classpath": "my-classpath",
            "next_method": "execute_callback",
        });
        if let Some(trigger_kwargs) = trigger_kwargs {
            body.as_object_mut()
                .expect("object")
                .insert("trigger_kwargs".to_string(), trigger_kwargs);
        }
        body
    }

    fn validated(trigger_kwargs: Option<Value>, version: &str) -> Value {
        validate_deferred_trigger_kwargs(&deferred_body(trigger_kwargs), version).expect("valid")
    }

    #[test]
    fn deferred_trigger_kwargs_default_to_an_empty_object() {
        let empty = validated(None, HEAD_VERSION);
        assert_eq!(empty, json!({}));
        assert_eq!(
            encode_deferred_trigger_kwargs(&empty, None).expect("encode"),
            "{}"
        );
        let explicit = validated(Some(json!({})), HEAD_VERSION);
        assert_eq!(explicit, json!({}));
        assert_eq!(
            encode_deferred_trigger_kwargs(&explicit, None).expect("encode"),
            "{}"
        );
    }

    #[test]
    fn deferred_trigger_kwargs_are_plain_json_without_a_key() {
        let value = validated(Some(json!({"key": "value", "n": 1})), HEAD_VERSION);
        assert_eq!(
            encode_deferred_trigger_kwargs(&value, None).expect("encode"),
            r#"{"key": "value", "n": 1}"#
        );
        assert_eq!(
            encode_deferred_trigger_kwargs(&value, Some("  ")).expect("encode"),
            r#"{"key": "value", "n": 1}"#
        );
    }

    #[test]
    fn deferred_trigger_kwargs_are_encrypted_with_fresh_tokens() {
        let value = validated(
            Some(json!({"key": "value", "nested": {"n": 1}})),
            HEAD_VERSION,
        );
        let plaintext = python_json(&value);
        let first = encode_deferred_trigger_kwargs(&value, Some(TEST_FERNET_KEY)).expect("first");
        let second = encode_deferred_trigger_kwargs(&value, Some(TEST_FERNET_KEY)).expect("second");
        assert!(!first.starts_with('{'));
        assert_ne!(first, second);
        for stored in [&first, &second] {
            let decrypted = airflow_fernet::decrypt(stored, TEST_FERNET_KEY).expect("decrypt");
            assert_eq!(decrypted, plaintext.as_bytes());
        }
    }

    #[test]
    fn head_deferred_trigger_kwargs_reject_non_objects() {
        for (value, expected_input) in [
            (json!("{\"key\": \"value\"}"), r#""{\"key\": \"value\"}""#),
            (json!(null), "null"),
            (json!([1, 2]), "[1,2]"),
            (json!(123), "123"),
            (json!(true), "true"),
        ] {
            let err = validate_deferred_trigger_kwargs(&deferred_body(Some(value)), HEAD_VERSION)
                .expect_err("rejects");
            assert_eq!(err.status(), 422);
            assert_eq!(
                err.body(),
                format!(
                    r#"{{"detail":[{{"type":"dict_type","loc":["body","deferred","trigger_kwargs"],"msg":"Input should be a valid dictionary","input":{expected_input}}}]}}"#
                )
            );
        }
    }

    #[test]
    fn legacy_deferred_trigger_kwargs_reject_strings_with_the_converter_body() {
        let err = validate_deferred_trigger_kwargs(
            &deferred_body(Some(json!("{\"key\": \"value\"}"))),
            LEGACY_VERSION,
        )
        .expect_err("rejects");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":{"reason":"invalid_trigger_kwargs","message":"trigger_kwargs must be a serialized dict, not a string"}}"#
        );
    }

    #[test]
    fn legacy_deferred_trigger_kwargs_reject_non_objects_with_both_union_errors() {
        let err =
            validate_deferred_trigger_kwargs(&deferred_body(Some(json!([1, 2]))), LEGACY_VERSION)
                .expect_err("rejects");
        assert_eq!(err.status(), 422);
        assert_eq!(
            err.body(),
            r#"{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs","dict[str,json-or-python[json=any,python=tagged-union[list[...],dict[str,...],str,bool,int,float,none]]]"],"msg":"Input should be a valid dictionary","input":[1,2]},{"type":"string_type","loc":["body","deferred","trigger_kwargs","str"],"msg":"Input should be a valid string","input":[1,2]}]}"#
        );

        let err = validate_deferred_trigger_kwargs(&deferred_body(Some(json!(null))), "2025-11-05")
            .expect_err("rejects");
        assert_eq!(
            err.body(),
            r#"{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs","dict[str,any]"],"msg":"Input should be a valid dictionary","input":null},{"type":"string_type","loc":["body","deferred","trigger_kwargs","str"],"msg":"Input should be a valid string","input":null}]}"#
        );
    }

    #[test]
    fn next_kwargs_truthiness_matches_python() {
        let resuming = |value: Option<Value>| value.as_ref().is_some_and(python_truthy);
        assert!(!resuming(None));
        assert!(!resuming(Some(json!(null))));
        assert!(!resuming(Some(json!({}))));
        assert!(!resuming(Some(json!([]))));
        assert!(!resuming(Some(json!(""))));
        assert!(!resuming(Some(json!(0))));
        assert!(!resuming(Some(json!(false))));
        assert!(resuming(Some(json!({"event": "x"}))));
        assert!(resuming(Some(json!([1]))));
        assert!(resuming(Some(json!("x"))));
        assert!(resuming(Some(json!(1))));
        assert!(resuming(Some(json!(true))));
    }

    #[test]
    fn malformed_fernet_key_fails_before_storing() {
        let value = validated(Some(json!({"key": "value"})), HEAD_VERSION);
        let err =
            encode_deferred_trigger_kwargs(&value, Some("not-a-fernet-key")).expect_err("rejects");
        assert_eq!(err.status(), 500);
        assert_eq!(err.body(), r#"{"detail":"Internal Server Error"}"#);
    }

    #[test]
    fn timedelta_payloads_match_pydantic_acceptance() {
        let seconds = |value: Value| parse_timedelta(&value).expect("valid");
        assert_eq!(seconds(json!(null)), None);
        assert_eq!(seconds(json!(5)), Some(5.0));
        assert_eq!(seconds(json!(true)), Some(1.0));
        assert_eq!(seconds(json!("PT5S")), Some(5.0));
        assert_eq!(seconds(json!("PT1M30S")), Some(90.0));
        assert_eq!(seconds(json!("P1DT2H3M4.5S")), Some(93784.5));
        assert_eq!(seconds(json!("-PT5S")), Some(-5.0));
        assert_eq!(seconds(json!("P1D")), Some(86400.0));
        assert_eq!(seconds(json!("P1DT")), Some(86400.0));
        assert_eq!(seconds(json!("+PT5S")), Some(5.0));
        assert_eq!(seconds(json!("-P1DT1H")), Some(-90000.0));
        assert_eq!(seconds(json!("PT0.000001S")), Some(0.000001));
        // Python's timedelta units: a year is 365 days, a month 30, a week 7.
        assert_eq!(seconds(json!("P1Y2M3W4DT5H6M7S")), Some(38898367.0));
        assert_eq!(seconds(json!("P1M")), Some(2592000.0));
        assert_eq!(seconds(json!("P0.5Y")), Some(15768000.0));
        // speedate sums repeated or out-of-order units instead of rejecting them.
        assert_eq!(seconds(json!("PT1S2S")), Some(3.0));
        for value in [
            "", "P", "PT", "P1D2H", "PT-5S", "--PT5S", "P-1D", "pt5s", "P1H", "PT1e3S", " PT5S",
            "PT5S ", "bogus", "PT5",
        ] {
            assert!(parse_timedelta(&json!(value)).is_err(), "{value}");
        }
        assert!(parse_timedelta(&json!([1])).is_err());
        let error = validate_timedelta_body(
            &json!({"state": "deferred", "trigger_timeout": "bogus"}),
            "deferred",
            "trigger_timeout",
        )
        .expect_err("invalid timeout");
        assert_eq!(error.status(), 422);
        assert_eq!(
            error.body(),
            r#"{"detail":[{"type":"time_delta_parsing","loc":["body","deferred","trigger_timeout"],"msg":"Input should be a valid timedelta, invalid character in hour","input":"bogus","ctx":{"error":"invalid character in hour"}}]}"#
        );
    }

    #[test]
    fn enums_lowercase_except_backfill() {
        assert_eq!(enum_value("MANUAL"), "manual");
        assert_eq!(enum_value("BACKFILL_JOB"), "backfill");
    }

    #[test]
    fn a_compressed_serialized_dag_is_decoded_and_an_undecodable_one_errors() {
        // zlib({"dag": {"tasks": [{"__var": {"task_id": "plain", "retries": 3}}]}})
        const COMPRESSED: &[u8] = b"x\x9c\xabVJILW\xb2R\xa8V*I,\xce.\x06\xb2\xa2\xab\x95\xe2\xe3\xcb\x12\x8b\xe0\x82\xf1\x99)@\xb6RANbf\x9e\x92\x8e\x82RQjIQf*H\xa9qmmlm-\x00\xd4H\x15\xbc";
        let data = serialized_document(None, Some(COMPRESSED))
            .expect("decode")
            .expect("document");
        assert_eq!(task_retries_in(&data, "plain"), Some(3));
        // An undecodable payload is an error, never "the task is missing".
        assert!(serialized_document(None, Some(b"not zlib")).is_err());
        assert!(
            serialized_document(Some(&Value::Null), None)
                .expect("absent")
                .is_none()
        );
        assert!(
            serialized_document(Some(&json!({"dag": {}})), None)
                .expect("plain")
                .is_some()
        );
    }

    #[test]
    fn a_replaced_generated_work_attempt_is_superseded_without_a_successor() {
        assert!(restart_is_superseded(0, true));
        assert!(!restart_is_superseded(-1, true));
        assert!(!restart_is_superseded(0, false));
    }

    #[test]
    fn task_retries_reads_plain_and_mapped_serialized_tasks() {
        let data = json!({"dag": {"tasks": [
            {"__var": {"task_id": "plain", "retries": 3}},
            {"__var": {"task_id": "mapped", "_is_mapped": true, "partial_kwargs": {"retries": 2}}},
            {"__var": {"task_id": "default"}},
        ]}});
        assert_eq!(task_retries_in(&data, "plain"), Some(3));
        assert_eq!(task_retries_in(&data, "mapped"), Some(2));
        assert_eq!(task_retries_in(&data, "default"), Some(0));
        assert_eq!(task_retries_in(&data, "missing"), None);
    }

    #[test]
    fn python_json_spacing() {
        assert_eq!(
            python_json(&json!({"host_name": "worker"})),
            r#"{"host_name": "worker"}"#
        );
    }

    #[test]
    fn reserved_loop_xcom_keys_are_rejected() {
        let error = reject_reserved_xcom_key("_airflow_loop_decision_reason").unwrap_err();
        assert_eq!(error.status(), 400);
        assert_eq!(error.body(), r#"{"detail":"Reserved loop XCom key"}"#);
        reject_reserved_xcom_key("_airflow_loop").unwrap();
        reject_reserved_xcom_key("plain").unwrap();
    }

    #[test]
    fn a_null_hostname_never_matches_the_running_task() {
        // A NULL row hostname (retry successors start with NULL) must not equal a payload name,
        // and a payload without hostname is a mismatch even when the row is NULL too.
        assert!(running_elsewhere(None, Some(1), Some("h"), Some(1)));
        assert!(running_elsewhere(None, Some(1), None, Some(1)));
        assert!(running_elsewhere(Some("h"), Some(1), None, Some(1)));
        assert!(!running_elsewhere(Some("h"), Some(1), Some("h"), Some(1)));
    }

    #[test]
    fn refreshed_token_has_execution_scope() {
        use jsonwebtoken::{DecodingKey, Validation, decode};
        let refresh = Refresh {
            secret: "secret".into(),
            issuer: Some("airflow".into()),
            audience: "urn:airflow.apache.org:task".into(),
            ttl_secs: 600,
        };
        let token = execution_token("id", &refresh, Utc::now().timestamp()).expect("mint");
        let mut validation = Validation::new(Algorithm::HS512);
        validation.set_audience(&["urn:airflow.apache.org:task"]);
        validation.set_issuer(&["airflow"]);
        let key = DecodingKey::from_secret(b"secret").expect("key");
        let claims = decode::<Value>(&token, &key, &validation)
            .expect("decode")
            .claims;
        assert_eq!(claims["scope"], "execution");
        assert_eq!(claims["sub"], "id");
    }

    /// A `DatabaseError` carrying only a SQLSTATE code, for the deadlock classification.
    #[derive(Debug)]
    struct FakeDatabaseError(&'static str);

    impl std::fmt::Display for FakeDatabaseError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "fake database error {}", self.0)
        }
    }

    impl std::error::Error for FakeDatabaseError {}

    impl sqlx::error::DatabaseError for FakeDatabaseError {
        fn message(&self) -> &str {
            "fake database error"
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(self.0.into())
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    #[test]
    fn only_a_deadlock_is_retried() {
        let deadlock = sqlx::Error::Database(Box::new(FakeDatabaseError("40P01")));
        assert!(is_deadlock(&deadlock));
        let unique_violation = sqlx::Error::Database(Box::new(FakeDatabaseError("23505")));
        assert!(!is_deadlock(&unique_violation));
        assert!(!is_deadlock(&sqlx::Error::RowNotFound));
    }

    #[test]
    fn only_a_class_22_sqlstate_is_a_client_error() {
        let too_long = sqlx::Error::Database(Box::new(FakeDatabaseError("22001")));
        assert!(is_data_error(&too_long));
        let deadlock = sqlx::Error::Database(Box::new(FakeDatabaseError("40P01")));
        assert!(!is_data_error(&deadlock));
        assert!(!is_data_error(&sqlx::Error::RowNotFound));
    }
}
