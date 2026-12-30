//! `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}`.
//!
//! Sources: `core_api/routes/public/task_instances.py:1552-1629` (route: validate, note before
//! state, answer the selected rows), `core_api/services/public/task_instances.py:155-169`
//! (`_validate_patch_task_instance_body`), `:212-316` (`_patch_ti_validate_request` and the region
//! selection), `:436-476` (`_patch_task_instance_state`), `:579-594` (note),
//! `core_api/datamodels/task_instances.py:328-353` (`PatchTaskInstanceBody` and the `new_state`
//! validator), `api/common/mark_tasks.py:40-146` (`set_state`: targets, relatives, state filter),
//! `serialization/definitions/dag.py:865-959` (`set_task_instance_state`: downstream tasks left
//! `failed`/`upstream_failed` are cleared so the run can resume) and `models/taskinstance.py:445-620`
//! (that clear), `:1626-1655` (`TaskInstance.set_state`).
//!
//! Refused instead of guessed (501): region coordinates (`region_id`/`region_index` query or body,
//! i.e. loop scopes), iterations that carry a region row or a `LoopGateOperator`, and
//! `include_future`/`include_past` (enumerating sibling runs needs the Dag timetable).
//!
//! Known gaps, marked at the code: the response is read back with the shared list helper, so
//! archived attempts of the task and the reference's `region_index` answer order are not kept.
//! Plugin listeners are called through `airflow_db::listeners`.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::api_error::{
    ApiError, as_bool, bool_error, extra_errors, field_error, parse_body, unprocessable,
};
use crate::task_settings::{DagTasks, TaskInstanceSettings};

const FIELDS: [&str; 8] = [
    "new_state",
    "region_id",
    "region_index",
    "note",
    "include_upstream",
    "include_downstream",
    "include_future",
    "include_past",
];
/// The states `validate_new_state` allows, already lowercased (`datamodels/task_instances.py:344-352`).
const NEW_STATES: [&str; 3] = ["success", "failed", "skipped"];
/// The region every non-regional task instance sits in (`models/dynamic_region.py:55`).
const SENTINEL_REGION: &str = "00000000-0000-0000-0000-000000000000";

struct PatchBody {
    new_state: Option<&'static str>,
    region_id: Option<String>,
    region_index: Option<i32>,
    note: Option<String>,
    include_upstream: bool,
    include_downstream: bool,
    include_future: bool,
    include_past: bool,
    /// `model_fields_set`: the keys the client sent, null ones included.
    present: HashSet<String>,
}

fn parse_bool(body: &Map<String, Value>, name: &str, errors: &mut Vec<Value>) -> bool {
    match body.get(name) {
        None => false,
        Some(Value::Null) => {
            errors.push(field_error(
                "bool_type",
                name,
                "Input should be a valid boolean",
                &Value::Null,
            ));
            false
        }
        Some(value) => match as_bool(value) {
            Some(flag) => flag,
            None => {
                errors.push(bool_error(name, value));
                false
            }
        },
    }
}

fn parse_text(body: &Map<String, Value>, name: &str, errors: &mut Vec<Value>) -> Option<String> {
    match body.get(name) {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(value) => {
            errors.push(field_error(
                "string_type",
                name,
                "Input should be a valid string",
                value,
            ));
            None
        }
    }
}

/// pydantic's `uuid_parsing` detail for the shapes a client actually sends.
pub(crate) fn uuid_error(location: &str, name: &str, text: &str) -> Value {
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
        "loc": [location, name],
        "msg": format!("Input should be a valid UUID, {detail}"),
        "input": text,
        "ctx": { "error": detail },
    })
}

fn parse_uuid(body: &Map<String, Value>, name: &str, errors: &mut Vec<Value>) -> Option<String> {
    match body.get(name) {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => match uuid::Uuid::parse_str(text) {
            Ok(id) => Some(id.to_string()),
            Err(_) => {
                errors.push(uuid_error("body", name, text));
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

fn int_value(value: &Value) -> Option<i32> {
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
    number.and_then(|number| i32::try_from(number).ok())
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

fn parse_int(body: &Map<String, Value>, name: &str, errors: &mut Vec<Value>) -> Option<i32> {
    match body.get(name) {
        None | Some(Value::Null) => None,
        Some(value) => match int_value(value) {
            Some(number) => Some(number),
            None => {
                errors.push(int_error(name, value));
                None
            }
        },
    }
}

/// A `field_validator` raising `ValueError`: `loc` points at the field, `ctx.error` serialises empty.
fn value_error(name: &str, message: &str, input: &Value) -> Value {
    json!({
        "type": "value_error",
        "loc": ["body", name],
        "msg": format!("Value error, {message}"),
        "input": input.clone(),
        "ctx": { "error": {} },
    })
}

/// The JSON type pydantic maps an input to, for the `new_state` validator's `AttributeError`.
fn python_type(value: &Value) -> &'static str {
    match value {
        Value::Bool(_) => "bool",
        Value::Number(number) if number.is_f64() => "float",
        Value::Number(_) => "int",
        Value::String(_) => "str",
        Value::Array(_) => "list",
        Value::Object(_) => "dict",
        Value::Null => "NoneType",
    }
}

fn parse_new_state(
    body: &Map<String, Value>,
    errors: &mut Vec<Value>,
) -> Result<Option<&'static str>, ApiError> {
    match body.get("new_state") {
        None => Ok(None),
        Some(Value::Null) => {
            errors.push(value_error(
                "new_state",
                "'new_state' should not be empty",
                &Value::Null,
            ));
            Ok(None)
        }
        Some(Value::String(text)) => {
            let lower = text.to_lowercase();
            match NEW_STATES.iter().copied().find(|state| *state == lower) {
                Some(state) => Ok(Some(state)),
                None => {
                    errors.push(value_error(
                        "new_state",
                        &format!("'{lower}' is not one of ['success', 'failed', 'skipped']"),
                        &Value::String(text.clone()),
                    ));
                    Ok(None)
                }
            }
        }
        // shortcut: `ns.lower()` on a non-string crashes the reference validator; keep the 500.
        Some(value) => Err(ApiError::Internal(format!(
            "'{}' object has no attribute 'lower'",
            python_type(value)
        ))),
    }
}

fn parse_patch(bytes: &[u8]) -> Result<PatchBody, ApiError> {
    let body = parse_body(bytes)?;
    let mut errors = Vec::new();

    let new_state = parse_new_state(&body, &mut errors)?;
    let region_id = parse_uuid(&body, "region_id", &mut errors);
    let region_index = parse_int(&body, "region_index", &mut errors);
    let note = parse_text(&body, "note", &mut errors);
    if note
        .as_ref()
        .is_some_and(|note| note.chars().count() > 1000)
    {
        errors.push(json!({
            "type": "string_too_long",
            "loc": ["body", "note"],
            "msg": "String should have at most 1000 characters",
            "input": note,
            "ctx": { "max_length": 1000 },
        }));
    }
    let include_upstream = parse_bool(&body, "include_upstream", &mut errors);
    let include_downstream = parse_bool(&body, "include_downstream", &mut errors);
    let include_future = parse_bool(&body, "include_future", &mut errors);
    let include_past = parse_bool(&body, "include_past", &mut errors);
    errors.extend(extra_errors(&body, &FIELDS));
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }

    Ok(PatchBody {
        new_state,
        region_id,
        region_index,
        note,
        include_upstream,
        include_downstream,
        include_future,
        include_past,
        present: body.keys().cloned().collect(),
    })
}

/// `model_fields_set ∩ update_mask`. An empty mask is falsy in the reference, so it filters nothing.
fn update_set<'a>(body: &'a PatchBody, mask: Option<&[String]>) -> HashSet<&'a str> {
    match mask {
        Some(mask) if !mask.is_empty() => body
            .present
            .iter()
            .filter(|key| mask.iter().any(|name| name == *key))
            .map(String::as_str)
            .collect(),
        _ => body.present.iter().map(String::as_str).collect(),
    }
}

fn validate_region(body: &PatchBody) -> Result<(), ApiError> {
    if body.region_id.is_some() != body.region_index.is_some() {
        return Err(ApiError::BadRequest(
            "region_id and region_index must be supplied together".to_string(),
        ));
    }
    if body.region_id.is_some() && (body.include_past || body.include_future) {
        return Err(ApiError::BadRequest(
            "Regional selection requires one explicit DagRun".to_string(),
        ));
    }
    Ok(())
}

/// `patch_region_selection`: the query coordinates win, but a body coordinate must agree with them.
fn merge_region(
    body: &mut PatchBody,
    query_id: Option<String>,
    query_index: Option<i32>,
) -> Result<(), ApiError> {
    if query_id.is_none() && query_index.is_none() {
        return validate_region(body);
    }
    if query_id.is_none() || query_index.is_none() {
        return Err(ApiError::BadRequest(
            "region_id and region_index must be supplied together".to_string(),
        ));
    }
    if (body.region_id.is_some() || body.region_index.is_some())
        && (body.region_id != query_id || body.region_index != query_index)
    {
        return Err(ApiError::BadRequest(
            "Body and query region coordinates conflict".to_string(),
        ));
    }
    body.region_id = query_id;
    body.region_index = query_index;
    validate_region(body)
}

fn effective_tasks(data: &Value) -> HashMap<String, Value> {
    DagTasks::from_data(data).tasks().iter().cloned().collect()
}

fn is_teardown(task: Option<&Value>) -> bool {
    task.and_then(|task| task.get("is_teardown"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// The latest version of the Dag, the one `get_latest_version_of_dag` answers with.
pub(crate) async fn latest_dag(pool: &PgPool, dag_id: &str) -> Result<Option<Value>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        select s.data->'dag' as dag, s.data_compressed
        from dag_version v
        join serialized_dag s on s.dag_version_id = v.id
        where v.dag_id = $1
        order by v.version_number desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await?;
    row.as_ref().map(airflow_db::serialized_row_dag).transpose()
}

/// `_patch_task_instance_note`: `""` drops the note, a value inserts or overwrites it in place.
async fn set_note(
    tx: &mut Transaction<'_, Postgres>,
    ti_id: &str,
    note: Option<&str>,
    user_id: Option<&str>,
) -> Result<(), sqlx::Error> {
    if matches!(note, Some("")) {
        sqlx::query("delete from task_instance_note where ti_id = $1::uuid")
            .bind(ti_id)
            .execute(&mut **tx)
            .await?;
        return Ok(());
    }
    sqlx::query(
        r#"
        insert into task_instance_note (ti_id, user_id, content, created_at, updated_at)
        values ($1::uuid, $2, $3, now(), now())
        on conflict (ti_id) do update
           set content = excluded.content, user_id = excluded.user_id, updated_at = now()
        "#,
    )
    .bind(ti_id)
    .bind(user_id)
    .bind(note)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `get_all_dag_task_query`: the run's rows for the selected tasks that are not already in `state`.
async fn candidates(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    targets: &HashSet<String>,
    task_id: &str,
    map_index: Option<i32>,
    state: &str,
) -> Result<Vec<String>, sqlx::Error> {
    let task_ids: Vec<String> = targets.iter().cloned().collect();
    let rows = sqlx::query(
        r#"
        select id::text as id
        from task_instance
        where dag_id = $1 and run_id = $2 and working_set
          and task_id = any($3::text[])
          and (state is null or state <> $4)
          and ($5::int is null or task_id <> $6 or region_index = $5)
        order by id
        for update
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(&task_ids)
    .bind(state)
    .bind(map_index)
    .bind(task_id)
    .fetch_all(&mut **tx)
    .await?;
    rows.iter().map(|row| row.try_get("id")).collect()
}

async fn set_states(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[String],
    state: &str,
) -> Result<(), sqlx::Error> {
    let now = Utc::now();
    sqlx::query(
        r#"
        update task_instance
           set state = $2,
               start_date = coalesce(start_date, $3),
               end_date = coalesce(end_date, $3),
               duration = extract(epoch from (coalesce(end_date, $3) - coalesce(start_date, $3))),
               retry_reason = case when state = 'up_for_retry' then null else retry_reason end,
               retry_delay_override = case when state = 'up_for_retry' then null else retry_delay_override end,
               retry_at = case when state = 'up_for_retry' then null else retry_at end,
               updated_at = $3
         where id = any($1::uuid[])
        "#,
    )
    .bind(ids)
    .bind(state)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Archive `old` and insert the successor `prepare_db_for_next_try` returns
/// (`cleared` failed attempts are archived and replaced, `models/taskinstance.py:1773-1812`).
async fn next_attempt(
    tx: &mut Transaction<'_, Postgres>,
    old_id: &str,
    settings: &TaskInstanceSettings,
    run_version: Option<&str>,
    carrier: &Value,
) -> Result<String, sqlx::Error> {
    let old_try: i32 =
        sqlx::query_scalar("select try_number from task_instance where id = $1::uuid")
            .bind(old_id)
            .fetch_one(&mut **tx)
            .await?;
    // `archive(reason="retry")`: the row leaves the working set and keeps its finished outcome.
    sqlx::query(
        r#"
        update task_instance
           set working_set = null,
               archived_reason = 'retry',
               trigger_id = null,
               updated_at = now()
         where id = $1::uuid
        "#,
    )
    .bind(old_id)
    .execute(&mut **tx)
    .await?;

    let successor = uuid::Uuid::now_v7().to_string();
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
        select $1::uuid, ti.task_id, ti.dag_id, ti.run_id, ti.region_index, ti.region_id, null,
               $2, $3, true, null, null, null, $4, $5, $6, $7, $8, $9, $10, $11, $12,
               null, null, null, null, null, null, null, null, coalesce(ti.dag_version_id, $13::uuid),
               $14, ti.task_display_name, null, null, null, null, null, ti.trigger_timeout, null,
               null, ti.rendered_map_index, now()
        from task_instance ti where ti.id = $15::uuid
        "#,
    )
    .bind(&successor)
    .bind(old_try + 1)
    .bind(i64::from(old_try).saturating_add(settings.max_tries))
    .bind(&settings.pool)
    .bind(settings.pool_slots)
    .bind(&settings.queue)
    .bind(settings.priority_weight)
    .bind(&settings.operator)
    .bind(settings.custom_operator_name.as_deref())
    .bind(settings.is_stub)
    .bind(settings.executor.as_deref())
    .bind(settings.executor_config.as_deref())
    .bind(run_version)
    .bind(json!({ "__var": carrier, "__type": "dict" }))
    .bind(old_id)
    .execute(&mut **tx)
    .await?;

    sqlx::query(
        r#"
        insert into task_instance_note (ti_id, user_id, content, created_at, updated_at)
        select $1::uuid, user_id, content, created_at, updated_at
        from task_instance_note where ti_id = $2::uuid
        "#,
    )
    .bind(&successor)
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    Ok(successor)
}

/// Requeue a finished run for the successor attempts (`clear_task_instances`'s run loop).
async fn touch_run(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    carrier: &Value,
    now: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let state: Option<String> = sqlx::query_scalar(
        "select state from dag_run where dag_id = $1 and run_id = $2 for update",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_one(&mut **tx)
    .await?;
    let finished = matches!(state.as_deref(), Some("success") | Some("failed"));
    sqlx::query(
        r#"
        update dag_run
           set clear_number = clear_number + 1,
               queued_at = $3,
               context_carrier = $4,
               state = case when $5 then 'queued' else state end,
               start_date = case when $5 then null else start_date end,
               last_scheduling_decision = case when $5 then null else last_scheduling_decision end,
               updated_at = $3
         where dag_id = $1 and run_id = $2
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(now)
    .bind(crate::task_carrier::encode_carrier(carrier))
    .bind(finished)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `set_task_instance_state`'s tail: the run's downstream tasks left `failed`/`upstream_failed` are
/// cleared, so a manual success/failure lets the rest of the run catch up
/// (`serialization/definitions/dag.py:919-944`); the group's `set_task_group_state` does the same
/// with every group task excluded (`:1034-1050`).
async fn clear_failed_downstream(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    task_ids: &[String],
    tasks: &HashMap<String, Value>,
    dag_tasks: &DagTasks,
) -> Result<(), sqlx::Error> {
    let mut downstream = crate::clear::relatives(tasks, task_ids, false, true);
    for task_id in task_ids {
        downstream.remove(task_id);
    }
    // shortcut: the setup/teardown companions of the subset are not added; ADR-032 leaves them out.
    if downstream.is_empty() {
        return Ok(());
    }
    let task_ids: Vec<String> = downstream.into_iter().collect();
    let rows = sqlx::query(
        r#"
        select id::text as id, task_id
        from task_instance
        where dag_id = $1 and run_id = $2 and working_set
          and task_id = any($3::text[])
          and state in ('failed', 'upstream_failed')
        order by id
        for update
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(&task_ids)
    .fetch_all(&mut **tx)
    .await?;
    if rows.is_empty() {
        return Ok(());
    }

    let (run_version, conf): (Option<String>, Option<Value>) = sqlx::query_as(
        "select created_dag_version_id::text, conf from dag_run where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_one(&mut **tx)
    .await?;
    let now = Utc::now();
    // `clear_task_instances`: a new run trace, sampled only as the run's conf says, and each
    // successor's carrier derived from it.
    let run_carrier = crate::task_carrier::new_dagrun_trace_carrier(&conf.unwrap_or_default());
    let carrier = crate::task_carrier::new_task_run_carrier(Some(&run_carrier));
    for row in &rows {
        let old_id: String = row.try_get("id")?;
        let failed_task_id: String = row.try_get("task_id")?;
        let settings = match dag_tasks.settings(&failed_task_id) {
            Some(Ok(settings)) => settings,
            Some(Err(err)) => return Err(sqlx::Error::Protocol(err.to_string())),
            None => continue,
        };
        next_attempt(tx, &old_id, &settings, run_version.as_deref(), &carrier).await?;
    }
    touch_run(tx, dag_id, run_id, &run_carrier, now).await
}

fn internal(err: impl std::fmt::Display) -> ApiError {
    ApiError::Internal(err.to_string())
}

#[allow(clippy::too_many_arguments)]
pub async fn patch(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    bytes: &[u8],
    update_mask: Option<Vec<String>>,
    map_index: Option<i32>,
    region_id: Option<&str>,
    region_index: Option<i32>,
    user_id: Option<&str>,
    dry_run: bool,
) -> Result<String, ApiError> {
    let mut tx = pool.begin().await.map_err(internal)?;
    let written = write(
        &mut tx,
        dag_id,
        run_id,
        task_id,
        bytes,
        update_mask,
        map_index,
        region_id,
        region_index,
        user_id,
    )
    .await?;
    if dry_run {
        // The reference reloads the rows after the uncommitted change, so the response is the
        // selected/affected TaskInstances with their current values (`_reload_tis_with_rendered_fields`).
        tx.rollback().await.map_err(internal)?;
        let collection = crate::task_instances::by_ids(pool, &written.affected)
            .await
            .map_err(internal)?;
        return Ok(collection.to_json());
    }
    tx.commit().await.map_err(internal)?;
    let selected = written.selected.clone();
    written.fire().await;

    let collection = crate::task_instances::by_ids(pool, &selected)
        .await
        .map_err(internal)?;
    Ok(collection.to_json())
}

/// What one patch wrote; [`Written::fire`] calls its listeners once the transaction has committed.
pub(crate) struct Written {
    selected: Vec<String>,
    affected: Vec<String>,
    state: Option<&'static str>,
}

impl Written {
    pub(crate) async fn fire(self) {
        if let Some(state) = self.state {
            airflow_db::listeners::task_instances(&self.affected, state).await;
        }
    }
}

/// The writes of [`patch`] inside the caller's transaction.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    bytes: &[u8],
    update_mask: Option<Vec<String>>,
    map_index: Option<i32>,
    region_id: Option<&str>,
    region_index: Option<i32>,
    user_id: Option<&str>,
) -> Result<Written, ApiError> {
    let mut body = parse_patch(bytes)?;
    let query_region = match region_id {
        None => None,
        Some(text) => Some(
            uuid::Uuid::parse_str(text)
                .map_err(|_| unprocessable(vec![uuid_error("query", "region_id", text)]))?
                .to_string(),
        ),
    };
    merge_region(&mut body, query_region, region_index)?;
    let mask_present = update_mask.as_ref().is_some_and(|mask| !mask.is_empty());
    let fields = update_set(&body, update_mask.as_deref());

    // On the transaction: a second pool connection per request can exhaust the pool.
    let Some(data) = crate::dag_details::latest_serialized_dag(&mut **tx, dag_id)
        .await
        .map_err(internal)?
    else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
    if body.region_id.is_some() || body.region_index.is_some() {
        return Err(ApiError::NotPorted(
            "regional task instance selection is not ported: it needs the dynamic_region machinery"
                .to_string(),
        ));
    }
    if body.include_future || body.include_past {
        return Err(ApiError::NotPorted(
            "include_future/include_past is not ported: the run range needs the Dag timetable"
                .to_string(),
        ));
    }
    let dag_tasks = DagTasks::from_data(&data);
    let tasks = effective_tasks(&data);
    if !tasks.contains_key(task_id) {
        return Err(ApiError::NotFound(format!(
            "Task '{task_id}' not found in Dag '{dag_id}'"
        )));
    }

    sqlx::query("select id from dag_run where dag_id = $1 and run_id = $2 for update")
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal)?;
    // `_patch_ti_validate_request`'s selection: the task's rows in this run, ordered by region.
    let map_index_filter = if map_index.is_some() {
        "and region_index = $4"
    } else {
        ""
    };
    let sql = format!(
        "select id::text as id, state, region_id::text as region_id, operator \
         from task_instance where dag_id = $1 and run_id = $2 and task_id = $3 and working_set \
         {map_index_filter} order by region_index"
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(dag_id)
        .bind(run_id)
        .bind(task_id);
    if let Some(index) = map_index {
        query = query.bind(index);
    }
    let rows = query.fetch_all(&mut **tx).await.map_err(internal)?;
    let mut selected: Vec<String> = Vec::with_capacity(rows.len());
    for row in &rows {
        let region: String = row.try_get("region_id").map_err(internal)?;
        let operator: Option<String> = row.try_get("operator").map_err(internal)?;
        if region != SENTINEL_REGION || operator.as_deref() == Some("LoopGateOperator") {
            return Err(ApiError::NotPorted(
                "loop-aware task instance patch is not ported: select no region and run on a Dag without loops"
                    .to_string(),
            ));
        }
        selected.push(row.try_get("id").map_err(internal)?);
    }
    if selected.is_empty() {
        let map_index = map_index.map_or_else(|| "None".to_string(), |index| index.to_string());
        return Err(ApiError::NotFoundValue(serde_json::json!([format!(
            "The Task Instance with dag_id: `{dag_id}`, run_id: `{run_id}`, task_id: `{task_id}` and map_index: `{map_index}` was not found"
        )])));
    }

    let mut response_ids = selected.clone();
    let mut hooks = None;

    // Apply "note" before "state" so listeners fired by the state change see the updated note.
    if fields.contains("note") && (mask_present || body.note.is_some()) {
        for id in &selected {
            set_note(tx, id, body.note.as_deref(), user_id)
                .await
                .map_err(internal)?;
        }
    }
    if fields.contains("new_state")
        && let Some(state) = body.new_state
    {
        let mut targets: HashSet<String> = HashSet::new();
        if body.include_downstream {
            let downstream = crate::clear::relatives(&tasks, &[task_id.to_string()], false, true);
            targets.extend(
                downstream
                    .into_iter()
                    .filter(|id| !is_teardown(tasks.get(id))),
            );
        }
        if body.include_upstream {
            targets.extend(crate::clear::relatives(
                &tasks,
                &[task_id.to_string()],
                true,
                false,
            ));
        }
        targets.insert(task_id.to_string());

        let ids = candidates(tx, dag_id, run_id, &targets, task_id, map_index, state)
            .await
            .map_err(internal)?;
        if ids.is_empty() {
            return Err(ApiError::Conflict(json!(format!(
                "Task id {task_id} is already in {state} state"
            ))));
        }
        response_ids = ids.clone();
        set_states(tx, &ids, state).await.map_err(internal)?;
        clear_failed_downstream(
            tx,
            dag_id,
            run_id,
            &[task_id.to_string()],
            &tasks,
            &dag_tasks,
        )
        .await
        .map_err(internal)?;
        hooks = Some(state);
    }
    Ok(Written {
        selected,
        affected: response_ids,
        state: hooks,
    })
}

/// Whether [`patch`] or [`patch_task_group`] would refuse this request with 501: a run range, a
/// region coordinate or a loop. An invalid body is answered natively.
pub async fn patch_needs_proxy(
    dag_id: &str,
    run_id: &str,
    bytes: &[u8],
    region_query: bool,
) -> Result<bool, ApiError> {
    let Ok(body) = parse_patch(bytes) else {
        return Ok(false);
    };
    if region_query
        || body.include_future
        || body.include_past
        || body.region_id.is_some()
        || body.region_index.is_some()
    {
        return Ok(true);
    }
    crate::clear_api::run_has_loop(dag_id, run_id).await
}

/// `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}` against the shared pool.
#[allow(clippy::too_many_arguments)]
pub async fn patch_task_instance(
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    bytes: &[u8],
    update_mask: Option<Vec<String>>,
    map_index: Option<i32>,
    region_id: Option<&str>,
    region_index: Option<i32>,
    user_id: Option<&str>,
    dry_run: bool,
) -> Result<String, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    patch(
        pool,
        dag_id,
        run_id,
        task_id,
        bytes,
        update_mask,
        map_index,
        region_id,
        region_index,
        user_id,
        dry_run,
    )
    .await
}

/// The serialized task-group tree (`serialization/serialized_objects.py:2224-2262`): each group
/// lists its children as `["operator", task_id]` or `["taskgroup", <group>]`, and a nested group's
/// public id takes its parent's prefix (`taskgroup.py:295-305,470-477`).
fn find_group<'a>(
    group: &'a Value,
    effective_id: Option<String>,
    requested: &str,
) -> Option<&'a Value> {
    if effective_id.as_deref() == Some(requested) {
        return Some(group);
    }
    let prefix = group
        .get("prefix_group_id")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    for child in group.get("children")?.as_object()?.values() {
        if child.get(0).and_then(Value::as_str) != Some("taskgroup") {
            continue;
        }
        let Some(sub) = child.get(1) else { continue };
        let own = sub.get("_group_id").and_then(Value::as_str);
        let sub_id = match (prefix, effective_id.as_deref(), own) {
            (true, Some(parent), Some(own)) => Some(format!("{parent}.{own}")),
            (_, _, own) => own.map(str::to_string),
        };
        if let Some(found) = find_group(sub, sub_id, requested) {
            return Some(found);
        }
    }
    None
}

fn collect_group_tasks(group: &Value, out: &mut Vec<String>) {
    let Some(children) = group.get("children").and_then(Value::as_object) else {
        return;
    };
    for child in children.values() {
        match child.get(0).and_then(Value::as_str) {
            Some("operator") => {
                if let Some(task_id) = child.get(1).and_then(Value::as_str) {
                    out.push(task_id.to_string());
                }
            }
            Some("taskgroup") => {
                if let Some(sub) = child.get(1) {
                    collect_group_tasks(sub, out);
                }
            }
            _ => {}
        }
    }
}

pub(crate) fn group_task_ids(serialized: &Value, group_id: &str) -> Option<Vec<String>> {
    let root = serialized.get("task_group")?;
    let root_id = root.get("_group_id").and_then(Value::as_str);
    let group = find_group(root, root_id.map(str::to_string), group_id)?;
    let mut task_ids = Vec::new();
    collect_group_tasks(group, &mut task_ids);
    Some(task_ids)
}

/// `PATCH …/taskGroupInstances/{group_id}` (`routes/public/task_instances.py:1345-1392`,
/// `services/public/task_instances.py:319-433,538-576`): the task patch body applied to every task
/// of a group; the dry run answers the rows the change would touch without committing.
#[allow(clippy::too_many_arguments)]
pub async fn patch_task_group(
    dag_id: &str,
    run_id: &str,
    group_id: &str,
    bytes: &[u8],
    update_mask: Option<Vec<String>>,
    region_id: Option<&str>,
    region_index: Option<i32>,
    user_id: Option<&str>,
    dry_run: bool,
) -> Result<String, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let mut body = parse_patch(bytes)?;
    let query_region = match region_id {
        None => None,
        Some(text) => Some(
            uuid::Uuid::parse_str(text)
                .map_err(|_| unprocessable(vec![uuid_error("query", "region_id", text)]))?
                .to_string(),
        ),
    };
    merge_region(&mut body, query_region, region_index)?;
    let mask_present = update_mask.as_ref().is_some_and(|mask| !mask.is_empty());
    let fields = update_set(&body, update_mask.as_deref());

    let Some(data) = crate::dag_details::latest_serialized_dag(pool, dag_id)
        .await
        .map_err(internal)?
    else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
    let serialized = data.get("dag").cloned().unwrap_or(Value::Null);
    if body.region_id.is_some() || body.region_index.is_some() {
        return Err(ApiError::NotPorted(
            "regional task group selection is not ported: it needs the dynamic_region machinery"
                .to_string(),
        ));
    }
    if body.include_future || body.include_past {
        return Err(ApiError::NotPorted(
            "include_future/include_past is not ported: the run range needs the Dag timetable"
                .to_string(),
        ));
    }
    let Some(group_tasks) = group_task_ids(&serialized, group_id) else {
        return Err(ApiError::NotFound(format!(
            "Task group '{group_id}' not found in DAG '{dag_id}'"
        )));
    };
    let dag_tasks = DagTasks::from_data(&data);
    let tasks = effective_tasks(&data);

    // `_get_task_group_task_instances`: the group's rows in this run, ordered like the reference.
    let rows = sqlx::query(
        r#"
        select id::text as id, region_id::text as region_id, operator
        from task_instance
        where dag_id = $1 and run_id = $2 and working_set and task_id = any($3::text[])
        order by task_id, region_id, region_index
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(&group_tasks)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    let mut selected: Vec<String> = Vec::with_capacity(rows.len());
    for row in &rows {
        let region: String = row.try_get("region_id").map_err(internal)?;
        let operator: Option<String> = row.try_get("operator").map_err(internal)?;
        if region != SENTINEL_REGION || operator.as_deref() == Some("LoopGateOperator") {
            return Err(ApiError::NotPorted(
                "loop-aware task group patch is not ported: select no region and run on a Dag without loops"
                    .to_string(),
            ));
        }
        selected.push(row.try_get("id").map_err(internal)?);
    }
    if selected.is_empty() {
        return Err(ApiError::NotFound(format!(
            "No task instances found for task group '{group_id}' in dag run '{run_id}'"
        )));
    }

    let mut response_ids = selected.clone();
    let mut tx = pool.begin().await.map_err(internal)?;
    sqlx::query("select id from dag_run where dag_id = $1 and run_id = $2 for update")
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal)?;

    // Apply "note" before "state" so listeners fired by the state change see the updated note.
    let mut created_notes: HashSet<String> = HashSet::new();
    let notes_applied = fields.contains("note") && (mask_present || body.note.is_some());
    if notes_applied {
        // A note created for a row that had none is still unflushed when the reference reloads the
        // response (`populate_existing` drops it), so that answer shows `null` unless a later state
        // change committed it (`services/public/task_instances.py:190-210,579-593`).
        if body.note.as_deref().is_some_and(|note| !note.is_empty()) {
            let with_note: HashSet<String> = sqlx::query_scalar::<_, String>(
                "select ti.id::text from task_instance ti \
                 join task_instance_note n on n.ti_id = ti.id where ti.id = any($1::uuid[])",
            )
            .bind(&selected)
            .fetch_all(&mut *tx)
            .await
            .map_err(internal)?
            .into_iter()
            .collect();
            created_notes = selected
                .iter()
                .filter(|id| !with_note.contains(*id))
                .cloned()
                .collect();
        }
        for id in &selected {
            set_note(&mut tx, id, body.note.as_deref(), user_id)
                .await
                .map_err(internal)?;
        }
    }
    let mut state_applied = None;
    if fields.contains("new_state")
        && let Some(state) = body.new_state
    {
        let mut targets: HashSet<String> = group_tasks.iter().cloned().collect();
        if body.include_downstream {
            let downstream = crate::clear::relatives(&tasks, &group_tasks, false, true);
            targets.extend(
                downstream
                    .into_iter()
                    .filter(|id| !is_teardown(tasks.get(id))),
            );
        }
        if body.include_upstream {
            targets.extend(crate::clear::relatives(&tasks, &group_tasks, true, false));
        }

        let ids = candidates(&mut tx, dag_id, run_id, &targets, "", None, state)
            .await
            .map_err(internal)?;
        if ids.is_empty() && !dry_run {
            return Err(ApiError::Conflict(json!(format!(
                "All task instances in the group are already in {state} state"
            ))));
        }
        response_ids = ids;
        if !dry_run {
            set_states(&mut tx, &response_ids, state)
                .await
                .map_err(internal)?;
            clear_failed_downstream(&mut tx, dag_id, run_id, &group_tasks, &tasks, &dag_tasks)
                .await
                .map_err(internal)?;
            state_applied = Some(state);
        }
    }
    if dry_run {
        tx.rollback().await.map_err(internal)?;
    } else {
        tx.commit().await.map_err(internal)?;
    }
    if let Some(state) = state_applied {
        airflow_db::listeners::task_instances(&response_ids, state).await;
    }

    let collection = crate::task_instances::by_ids(pool, &response_ids)
        .await
        .map_err(internal)?;
    let text = collection.to_json();
    if notes_applied && state_applied.is_none() && !created_notes.is_empty() {
        return Ok(stale_created_notes(&text, &created_notes));
    }
    Ok(text)
}

/// The reference answers an unflushed created note as `null`; rewrite those rows in the collection.
fn stale_created_notes(body: &str, ids: &HashSet<String>) -> String {
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(body) else {
        return body.to_string();
    };
    if let Some(items) = value
        .get_mut("task_instances")
        .and_then(Value::as_array_mut)
    {
        for item in items {
            if item
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| ids.contains(id))
            {
                item["note"] = Value::Null;
            }
        }
    }
    value.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(bytes: &[u8]) -> ApiError {
        match parse_patch(bytes) {
            Ok(_) => panic!("body must be rejected"),
            Err(error) => error,
        }
    }

    #[test]
    fn defaults_match_the_body_model() {
        let body = parse_patch(br#"{}"#).expect("empty body is valid");
        assert!(body.new_state.is_none());
        assert!(!body.include_upstream && !body.include_downstream);
        assert!(!body.include_future && !body.include_past);
        assert!(body.present.is_empty());
    }

    #[test]
    fn new_state_is_lowercased_and_restricted() {
        let body = parse_patch(br#"{"new_state": "SUCCESS"}"#).expect("valid");
        assert_eq!(body.new_state, Some("success"));
        let text = error(br#"{"new_state": "running"}"#).body();
        assert_eq!(
            text,
            r#"{"detail":[{"type":"value_error","loc":["body","new_state"],"msg":"Value error, 'running' is not one of ['success', 'failed', 'skipped']","input":"running","ctx":{"error":{}}}]}"#
        );
    }

    #[test]
    fn an_explicit_null_new_state_is_rejected() {
        let text = error(br#"{"new_state": null}"#).body();
        assert!(
            text.contains("Value error, 'new_state' should not be empty"),
            "{text}"
        );
    }

    #[test]
    fn non_string_new_state_keeps_the_reference_crash() {
        let failure = error(br#"{"new_state": 5}"#);
        assert_eq!(failure.status(), 500);
        assert_eq!(
            failure.body(),
            r#"{"detail":"'int' object has no attribute 'lower'"}"#
        );
    }

    #[test]
    fn note_type_and_length() {
        let text = error(br#"{"note": 5}"#).body();
        assert!(text.contains(r#""type":"string_type""#), "{text}");
        let long = "x".repeat(1001);
        let text = error(format!(r#"{{"note": "{long}"}}"#).as_bytes()).body();
        assert!(text.contains(r#""type":"string_too_long""#), "{text}");
    }

    #[test]
    fn region_coordinates_must_pair_up() {
        let mut body = parse_patch(br#"{"region_id": "00000000-0000-0000-0000-000000000000"}"#)
            .expect("the model does not pair them");
        assert_eq!(
            validate_region(&body).expect_err("must fail").body(),
            r#"{"detail":"region_id and region_index must be supplied together"}"#
        );
        body.region_index = Some(0);
        body.include_past = true;
        assert_eq!(
            validate_region(&body).expect_err("must fail").body(),
            r#"{"detail":"Regional selection requires one explicit DagRun"}"#
        );
    }

    #[test]
    fn a_malformed_region_id_is_the_uuid_error() {
        let text = error(br#"{"region_id": "nope"}"#).body();
        assert!(text.contains(r#""type":"uuid_parsing""#), "{text}");
        assert!(
            text.contains("invalid length: expected length 32 for simple format, found 4"),
            "{text}"
        );
    }

    #[test]
    fn query_coordinates_override_and_must_agree() {
        let mut body = parse_patch(br#"{}"#).expect("valid");
        merge_region(
            &mut body,
            Some("00000000-0000-0000-0000-000000000000".to_string()),
            Some(0),
        )
        .expect("query coordinates fill the body");
        assert_eq!(body.region_index, Some(0));

        let mut body = parse_patch(br#"{"region_index": 1}"#).expect("valid");
        let conflict = merge_region(
            &mut body,
            Some("00000000-0000-0000-0000-000000000000".to_string()),
            Some(0),
        );
        assert_eq!(
            conflict.expect_err("must fail").body(),
            r#"{"detail":"Body and query region coordinates conflict"}"#
        );
        let only_one = merge_region(&mut body, Some("x".to_string()), None);
        assert_eq!(
            only_one.expect_err("must fail").body(),
            r#"{"detail":"region_id and region_index must be supplied together"}"#
        );
        let unpaired = merge_region(&mut body, None, None);
        assert_eq!(
            unpaired.expect_err("must fail").body(),
            r#"{"detail":"region_id and region_index must be supplied together"}"#
        );
    }

    #[test]
    fn unknown_keys_are_forbidden() {
        let text = error(br#"{"new_state": "success", "include_deferred": true}"#).body();
        assert!(text.contains(r#""type":"extra_forbidden""#), "{text}");
        assert!(
            text.contains(r#""loc":["body","include_deferred"]"#),
            "{text}"
        );
    }

    #[test]
    fn mask_keeps_only_the_named_fields() {
        let body = parse_patch(br#"{"new_state": "failed", "note": "hi"}"#).expect("valid");
        let mask = vec!["new_state".to_string()];
        assert_eq!(update_set(&body, Some(&mask)), HashSet::from(["new_state"]));
        assert_eq!(update_set(&body, None).len(), 2);
    }

    #[test]
    fn relatives_skip_teardown_only_downstream() {
        let tasks: HashMap<String, Value> = [
            (
                "a",
                json!({"task_id": "a", "downstream_task_ids": ["b", "t"]}),
            ),
            ("b", json!({"task_id": "b"})),
            ("t", json!({"task_id": "t", "is_teardown": true})),
            ("u", json!({"task_id": "u"})),
        ]
        .into_iter()
        .map(|(id, task)| (id.to_string(), task))
        .collect();
        let downstream = crate::clear::relatives(&tasks, &["a".to_string()], false, true);
        let kept: HashSet<String> = downstream
            .into_iter()
            .filter(|id| !is_teardown(tasks.get(id)))
            .collect();
        assert_eq!(kept, HashSet::from(["b".to_string()]));
        assert!(is_teardown(tasks.get("t")));
        assert!(!is_teardown(tasks.get("u")));
    }
}
