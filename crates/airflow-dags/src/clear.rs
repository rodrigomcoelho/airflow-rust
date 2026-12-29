//! `POST /api/v2/dags/{dag_id}/clearTaskInstances`.
//!
//! Sources: `core_api/routes/public/task_instances.py:1031-1345` (route, selection and the
//! dry-run/clear split), `core_api/datamodels/task_instances.py:239-330` (`ClearTaskInstancesBody`
//! and its validators), `serialization/definitions/dag.py:1064-1130` (`_get_task_instances`
//! selection) and `models/taskinstance.py:445-700` (`clear_task_instances`: archive the attempt,
//! create its successor, requeue the run).
//!
//! Scope: whole-task, unmapped selections on the run's own Dag version. Mapped and loop rows,
//! `task_instance_ids`, `task_group_id` and `run_on_latest_version` are refused with 501 here; the
//! api-server asks [`clear_task_instances_needs_proxy`] first and sends those to the reference.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::api_error::{
    ApiError, as_bool, as_datetime, bool_error, datetime_error, extra_errors, field_error,
    model_error, parse_body, unprocessable,
};
use crate::clear_api::{DagTasks, archive_ti, insert_successor, refresh_ti_fields, task_retries};

const FIELDS: [&str; 20] = [
    "dry_run",
    "start_date",
    "end_date",
    "only_failed",
    "only_running",
    "reset_dag_runs",
    "task_ids",
    "task_group_id",
    "task_instance_ids",
    "whole_expansion_ids",
    "include_later_loop_iterations",
    "dag_run_id",
    "include_upstream",
    "include_downstream",
    "include_future",
    "include_past",
    "run_on_latest_version",
    "prevent_running_task",
    "keep_task_state",
    "note",
];

/// One entry of `task_ids`: a task, or `[task_id, map_index]`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum TaskMarker {
    Plain(String),
    Mapped(String, i64),
}

struct ClearBody {
    dry_run: bool,
    start_date: Option<DateTime<Utc>>,
    end_date: Option<DateTime<Utc>>,
    only_failed: bool,
    only_running: bool,
    reset_dag_runs: bool,
    task_ids: Option<Vec<TaskMarker>>,
    dag_run_id: Option<String>,
    include_upstream: bool,
    include_downstream: bool,
    include_future: bool,
    include_past: bool,
    prevent_running_task: bool,
    keep_task_state: bool,
    note: Option<String>,
    run_on_latest_version: Option<bool>,
    loop_selection: Option<&'static str>,
}

fn parse_bool(
    body: &Map<String, Value>,
    name: &str,
    default: bool,
    errors: &mut Vec<Value>,
) -> bool {
    match body.get(name) {
        None => default,
        Some(value) => match as_bool(value) {
            Some(flag) => flag,
            None => {
                errors.push(bool_error(name, value));
                default
            }
        },
    }
}

fn parse_date(
    body: &Map<String, Value>,
    name: &str,
    errors: &mut Vec<Value>,
) -> Option<DateTime<Utc>> {
    match body.get(name) {
        None | Some(Value::Null) => None,
        Some(value) => match as_datetime(value) {
            Some(datetime) => Some(datetime),
            None => {
                errors.push(datetime_error(name, value));
                None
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

/// `list[str | tuple[str, int]]`: one bad item fails, but the valid ones are still parsed.
fn parse_task_ids(body: &Map<String, Value>, errors: &mut Vec<Value>) -> Option<Vec<TaskMarker>> {
    let value = body.get("task_ids")?;
    if value.is_null() {
        return None;
    }
    let Some(items) = value.as_array() else {
        errors.push(field_error(
            "list_type",
            "task_ids",
            "Input should be a valid list",
            value,
        ));
        return None;
    };
    let mut markers = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let parsed = match item {
            Value::String(task_id) => Some(TaskMarker::Plain(task_id.clone())),
            Value::Array(pair) => match (pair.first(), pair.get(1)) {
                (Some(Value::String(task_id)), Some(Value::Number(index))) => index
                    .as_i64()
                    .map(|index| TaskMarker::Mapped(task_id.clone(), index)),
                _ => None,
            },
            _ => None,
        };
        match parsed {
            Some(marker) => markers.push(marker),
            None => errors.push(json!({
                "type": "string_type",
                "loc": ["body", "task_ids", index],
                "msg": "Input should be a valid string",
                "input": item,
            })),
        }
    }
    Some(markers)
}

fn string_list(
    body: &Map<String, Value>,
    name: &str,
    errors: &mut Vec<Value>,
) -> Option<Vec<String>> {
    let value = body.get(name)?;
    if value.is_null() {
        return None;
    }
    let Some(items) = value.as_array() else {
        errors.push(field_error(
            "list_type",
            name,
            "Input should be a valid list",
            value,
        ));
        return None;
    };
    let mut out = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        match item.as_str() {
            Some(text) => out.push(text.to_string()),
            None => errors.push(json!({
                "type": "uuid_parsing" ,
                "loc": ["body", name, index],
                "msg": "Input should be a valid UUID",
                "input": item,
            })),
        }
    }
    Some(out)
}

fn parse_clear(bytes: &[u8]) -> Result<ClearBody, ApiError> {
    let body = parse_body(bytes)?;
    let mut errors = Vec::new();

    let dry_run = parse_bool(&body, "dry_run", true, &mut errors);
    let start_date = parse_date(&body, "start_date", &mut errors);
    let end_date = parse_date(&body, "end_date", &mut errors);
    let only_failed = parse_bool(&body, "only_failed", true, &mut errors);
    let only_running = parse_bool(&body, "only_running", false, &mut errors);
    let reset_dag_runs = parse_bool(&body, "reset_dag_runs", true, &mut errors);
    let task_ids = parse_task_ids(&body, &mut errors);
    let dag_run_id = parse_text(&body, "dag_run_id", &mut errors);
    let include_upstream = parse_bool(&body, "include_upstream", false, &mut errors);
    let include_downstream = parse_bool(&body, "include_downstream", false, &mut errors);
    let include_future = parse_bool(&body, "include_future", false, &mut errors);
    let include_past = parse_bool(&body, "include_past", false, &mut errors);
    let prevent_running_task = parse_bool(&body, "prevent_running_task", false, &mut errors);
    let keep_task_state = parse_bool(&body, "keep_task_state", false, &mut errors);
    let run_on_latest_version = match body.get("run_on_latest_version") {
        None | Some(Value::Null) => None,
        Some(value) => match as_bool(value) {
            Some(flag) => Some(flag),
            None => {
                errors.push(bool_error("run_on_latest_version", value));
                None
            }
        },
    };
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
    let task_group_id = parse_text(&body, "task_group_id", &mut errors);
    let task_instance_ids = string_list(&body, "task_instance_ids", &mut errors);
    let whole_expansion_ids = string_list(&body, "whole_expansion_ids", &mut errors);
    errors.extend(extra_errors(&body, &FIELDS));

    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }
    if only_failed && only_running {
        return Err(unprocessable(vec![model_error(
            "only_failed and only_running both are set to True",
            &Value::Object(body.clone()),
            false,
        )]));
    }
    if let Some(message) = [
        (start_date.is_some() && end_date.is_some() && start_date > end_date)
            .then_some("end_date is sooner than start_date"),
        (start_date.is_some() && end_date.is_some() && dag_run_id.is_some())
            .then_some("Exactly one of dag_run_id or (start_date and end_date) must be provided"),
        (start_date.is_some() && dag_run_id.is_some())
            .then_some("Exactly one of dag_run_id or start_date must be provided"),
        (end_date.is_some() && dag_run_id.is_some())
            .then_some("Exactly one of dag_run_id or end_date must be provided"),
        (task_ids.as_ref().is_some_and(|ids| ids.is_empty()))
            .then_some("task_ids list should have at least 1 element."),
        (task_ids.is_some() && task_group_id.is_some())
            .then_some("Only one of task_ids or task_group_id may be provided"),
    ]
    .into_iter()
    .flatten()
    .next()
    {
        return Err(unprocessable(vec![model_error(
            message,
            &Value::Object(body.clone()),
            false,
        )]));
    }

    let loop_selection =
        if task_instance_ids.is_some() || !whole_expansion_ids.unwrap_or_default().is_empty() {
            Some("task_instance_ids is not ported")
        } else if task_group_id.is_some() {
            Some("task_group_id is not ported")
        } else {
            None
        };

    Ok(ClearBody {
        dry_run,
        start_date,
        end_date,
        only_failed,
        only_running,
        reset_dag_runs,
        task_ids,
        dag_run_id,
        include_upstream,
        include_downstream,
        include_future,
        include_past,
        prevent_running_task,
        keep_task_state,
        note,
        run_on_latest_version,
        loop_selection,
    })
}

fn serialized_tasks(dag: &Value, client_defaults: Option<&Value>) -> HashMap<String, Value> {
    dag.get("tasks")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("__var"))
                .filter_map(|task| {
                    let task = crate::tasks::effective_task(task, client_defaults);
                    let id = task.get("task_id").and_then(Value::as_str)?.to_string();
                    Some((id, task))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Transitively reachable tasks in the requested directions, excluding the requested ones
/// (`partial_subset(..., exclude_original=True)`).
pub(crate) fn relatives(
    tasks: &HashMap<String, Value>,
    start: &[String],
    upstream: bool,
    downstream: bool,
) -> HashSet<String> {
    let mut reverse: HashMap<String, Vec<String>> = HashMap::new();
    for (task_id, task) in tasks {
        for child in downstream_of(task) {
            reverse
                .entry(child.to_string())
                .or_default()
                .push(task_id.clone());
        }
    }
    let mut seen: HashSet<String> = HashSet::new();
    let mut pending: Vec<String> = Vec::new();
    for id in start {
        if downstream && let Some(task) = tasks.get(id) {
            pending.extend(downstream_of(task).map(str::to_string));
        }
        if upstream {
            pending.extend(reverse.get(id).cloned().unwrap_or_default());
        }
    }
    while let Some(id) = pending.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        if downstream && let Some(task) = tasks.get(&id) {
            pending.extend(downstream_of(task).map(str::to_string));
        }
        if upstream {
            pending.extend(reverse.get(&id).cloned().unwrap_or_default());
        }
    }
    seen
}

fn downstream_of(task: &Value) -> impl Iterator<Item = &str> {
    task.get("downstream_task_ids")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_str))
        .into_iter()
        .flatten()
}

/// `_get_task_instances`: the run/date/task/state filters, live rows only.
async fn candidates(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    body: &ClearBody,
    run_logical_date: Option<DateTime<Utc>>,
    markers: Option<&[TaskMarker]>,
) -> Result<Vec<String>, sqlx::Error> {
    let start = if body.include_past {
        None
    } else {
        body.start_date.or(run_logical_date)
    };
    let end = if body.include_future {
        None
    } else {
        body.end_date.or(run_logical_date)
    };
    let plain: Option<Vec<String>> = markers.map(|markers| {
        markers
            .iter()
            .filter_map(|marker| match marker {
                TaskMarker::Plain(task_id) => Some(task_id.clone()),
                TaskMarker::Mapped(_, _) => None,
            })
            .collect()
    });
    let mapped_pairs: Vec<(String, i64)> = markers
        .map(|markers| {
            markers
                .iter()
                .filter_map(|marker| match marker {
                    TaskMarker::Mapped(task_id, index) => Some((task_id.clone(), *index)),
                    TaskMarker::Plain(_) => None,
                })
                .collect()
        })
        .unwrap_or_default();

    let rows = sqlx::query(
        r#"
        select ti.id::text as id
        from task_instance ti
        join dag_run dr on dr.dag_id = ti.dag_id and dr.run_id = ti.run_id
        where ti.dag_id = $1 and ti.working_set
          and ($2::text is null or ti.run_id = $2)
          and ($3::timestamptz is null or dr.logical_date >= $3)
          and ($4::timestamptz is null or dr.logical_date <= $4)
          and (
              ($5::text[] is null and $8::text[] is null)
              or ($5::text[] is not null and ti.task_id = any($5))
              or ($8::text[] is not null and exists (
                  select 1 from unnest($8::text[], $9::bigint[]) as marker(task_id, map_index)
                  where marker.task_id = ti.task_id
                    and marker.map_index::int4 = ti.region_index
              ))
          )
          and ($6::boolean is not true or ti.state in ('failed', 'upstream_failed'))
          and ($7::boolean is not true or ti.state = 'running')
        order by ti.id
        "#,
    )
    .bind(dag_id)
    .bind(&body.dag_run_id)
    .bind(start)
    .bind(end)
    .bind(&plain)
    .bind(body.only_failed)
    .bind(body.only_running)
    .bind((!mapped_pairs.is_empty()).then(|| {
        mapped_pairs
            .iter()
            .map(|(task_id, _)| task_id.clone())
            .collect::<Vec<_>>()
    }))
    .bind(
        mapped_pairs
            .iter()
            .map(|(_, index)| *index)
            .collect::<Vec<_>>(),
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows.iter().map(|row| row.get("id")).collect())
}

/// The run's own Dart version, else the latest one — the code a cleared task will run.
async fn task_version(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    task_version_id: Option<&str>,
) -> Result<Option<String>, sqlx::Error> {
    if let Some(id) = task_version_id {
        return Ok(Some(id.to_string()));
    }
    let latest: Option<String> = sqlx::query_scalar(
        "select id::text from dag_version where dag_id = $1 order by version_number desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(latest)
}

/// An error from the shared clear engine, preserving SQLSTATE for backfill lock mapping.
pub enum ClearError {
    Sqlx(sqlx::Error),
    Conflict(Value),
}

impl From<sqlx::Error> for ClearError {
    fn from(error: sqlx::Error) -> Self {
        Self::Sqlx(error)
    }
}

impl ClearError {
    fn into_api(self) -> ApiError {
        match self {
            Self::Sqlx(error) => internal(error),
            Self::Conflict(detail) => ApiError::Conflict(detail),
        }
    }
}

struct ClearSelected<'a> {
    dag_id: &'a str,
    ids: &'a [String],
    tasks: &'a DagTasks,
    run_version_id: Option<&'a str>,
    definition_version: Option<&'a str>,
    reset_dag_runs: bool,
    keep_task_state: bool,
    prevent_running_task: bool,
    note: Option<&'a str>,
    user_id: Option<&'a str>,
    now: DateTime<Utc>,
}

/// `lock_dag_runs`: the runs of these task instances, in the order every clear takes them. A run
/// lock comes before a task instance lock.
async fn lock_runs(tx: &mut Transaction<'_, Postgres>, ids: &[String]) -> Result<(), sqlx::Error> {
    sqlx::query(
        "select 1 from dag_run where (dag_id, run_id) in \
             (select dag_id, run_id from task_instance where id = any($1::uuid[])) \
         order by dag_id, run_id for update",
    )
    .bind(ids)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The shared clear engine: archive/refresh `ids`, touch their runs and update notes/state store.
async fn clear_selected(
    tx: &mut Transaction<'_, Postgres>,
    options: ClearSelected<'_>,
) -> Result<Vec<String>, ClearError> {
    let mut touched_runs: HashMap<String, Option<Value>> = HashMap::new();
    let mut successors: Vec<String> = Vec::new();
    lock_runs(tx, options.ids).await?;
    for id in options.ids {
        let run_id: String =
            sqlx::query_scalar("select run_id from task_instance where id = $1::uuid")
                .bind(id)
                .fetch_one(&mut **tx)
                .await?;

        // Every cleared run is touched, running tasks included (`clear_task_instances` locks and
        // requeues the run before it branches on the TI's state).
        let carrier = match touched_runs.get(&run_id) {
            Some(carrier) => carrier.clone(),
            None => {
                let carrier = touch_run(
                    tx,
                    options.dag_id,
                    &run_id,
                    options.reset_dag_runs,
                    options.now,
                )
                .await?;
                if let Some(version) = options.run_version_id {
                    sqlx::query(
                        "update task_instance set dag_version_id = $3::uuid, updated_at = now() where dag_id = $1 and run_id = $2 and dag_version_id is null and working_set",
                    )
                    .bind(options.dag_id)
                    .bind(&run_id)
                    .bind(version)
                    .execute(&mut **tx)
                    .await?;
                }
                touched_runs.insert(run_id.clone(), carrier.clone());
                carrier
            }
        };

        // Locked, so the state branched on below is the state written over: a worker or the
        // scheduler that moved it first is waited for and read. An attempt archived since it was
        // selected has nothing left to clear.
        let Some(row) = sqlx::query(
            "select task_id, state, try_number::int4 as try_number, max_tries::int4 as max_tries, \
                    dag_version_id::text as version_id \
             from task_instance where id = $1::uuid and working_set for update",
        )
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        else {
            continue;
        };
        let task_id: String = row.try_get("task_id")?;
        let state: Option<String> = row.try_get("state")?;

        let version_id: Option<String> = row.try_get("version_id")?;
        let run_version = match version_id.or_else(|| options.run_version_id.map(str::to_string)) {
            Some(version) => Some(version),
            None => task_version(tx, options.dag_id, None).await?,
        };
        if state.as_deref() == Some("running") || state.as_deref() == Some("restarting") {
            if options.prevent_running_task {
                return Err(ClearError::Conflict(json!(
                    "AirflowClearRunningTaskException: Disable 'prevent_running_task' to proceed, or wait until the task is not running, queued, or scheduled state."
                )));
            }
            let ti_carrier = crate::task_carrier::new_task_run_carrier(carrier.as_ref());
            sqlx::query(
                "update task_instance set state = 'restarting', context_carrier = $2, updated_at = now() where id = $1::uuid",
            )
            .bind(id)
            .bind(crate::task_carrier::encode_carrier(&ti_carrier))
            .execute(&mut **tx)
            .await?;
            successors.push(id.clone());
            continue;
        }

        // A pending attempt (never started, or waiting to retry) is cleared in place: it has no
        // attempt to archive (`taskinstance.py:540-545`).
        let try_number: i32 = row.try_get("try_number")?;
        let in_place = state.is_none() || state.as_deref() == Some("up_for_retry");
        let (target, previous) = if in_place {
            (id.clone(), (try_number - 1).max(0))
        } else {
            archive_ti(tx, id, "retry", options.now).await?;
            (insert_successor(tx, id, options.now).await?, try_number)
        };
        // A task that left the Dag keeps every column its row has.
        let task = options.tasks.get(&task_id);
        let max_tries = match task {
            Some(task) => previous + task_retries(task),
            None => row
                .try_get::<Option<i32>, _>("max_tries")?
                .unwrap_or_default()
                .max(previous),
        };
        let ti_carrier = crate::task_carrier::new_task_run_carrier(carrier.as_ref());
        sqlx::query(
            r#"
            update task_instance
               set state = null,
                   max_tries = $2,
                   external_executor_id = null,
                   retry_reason = null,
                   retry_delay_override = null,
                   retry_at = null,
                   next_method = null,
                   next_kwargs = case when next_kwargs is not null then 'null'::jsonb else next_kwargs end,
                   dag_version_id = coalesce($3::uuid, dag_version_id),
                   context_carrier = $4,
                   updated_at = now()
             where id = $1::uuid
            "#,
        )
        .bind(&target)
        .bind(max_tries)
        .bind(&run_version)
        .bind(crate::task_carrier::encode_carrier(&ti_carrier))
        .execute(&mut **tx)
        .await?;
        if task.is_some() {
            refresh_ti_fields(
                tx,
                &target,
                task,
                Some(options.tasks),
                &task_id,
                max_tries,
                run_version.as_deref(),
                options.definition_version,
                options.now,
            )
            .await?;
        }
        successors.push(target);
    }

    // `"note": ""` deletes the note; a value updates it in place, keeping `created_at`.
    if let Some(note) = options.note {
        for id in &successors {
            if note.is_empty() {
                sqlx::query("delete from task_instance_note where ti_id = $1::uuid")
                    .bind(id)
                    .execute(&mut **tx)
                    .await?;
                continue;
            }
            let updated = sqlx::query(
                "update task_instance_note set content = $2, user_id = $3, updated_at = now() where ti_id = $1::uuid",
            )
            .bind(id)
            .bind(note)
            .bind(options.user_id)
            .execute(&mut **tx)
            .await?
            .rows_affected();
            if updated == 0 {
                sqlx::query(
                    r#"
                    insert into task_instance_note (ti_id, user_id, content, created_at, updated_at)
                    values ($1::uuid, $2, $3, now(), now())
                    "#,
                )
                .bind(id)
                .bind(options.user_id)
                .bind(note)
                .execute(&mut **tx)
                .await?;
            }
        }
    }

    if !options.keep_task_state {
        for id in &successors {
            sqlx::query(
                r#"
                delete from task_state_store tss
                using task_instance ti
                where ti.id = $1::uuid
                  and tss.dag_id = ti.dag_id
                  and tss.run_id = ti.run_id
                  and tss.task_id = ti.task_id
                  and tss.region_id = ti.region_id
                  and tss.region_index = ti.region_index
                "#,
            )
            .bind(id)
            .execute(&mut **tx)
            .await?;
        }
    }

    Ok(successors)
}

pub async fn clear(
    pool: &PgPool,
    dag_id: &str,
    bytes: &[u8],
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let body = parse_clear(bytes)?;
    if let Some(reason) = body.loop_selection {
        return Err(ApiError::NotPorted(reason.to_string()));
    }

    // The run fixes which Dag version its tasks are read from (`get_dag_for_run`): its own only
    // with a `bundle_version`; otherwise, or without a run, the latest one answers.
    let mut run_logical_date: Option<DateTime<Utc>> = None;
    let mut run_version_id: Option<String> = None;
    let mut definition_run_version: Option<String> = None;
    if let Some(run_id) = &body.dag_run_id {
        let row = sqlx::query(
            "select dr.logical_date, dr.created_dag_version_id::text as version_id, \
                    case when dr.bundle_version <> '' then dr.created_dag_version_id::text end as definition_id \
             from dag_run dr where dr.dag_id = $1 and dr.run_id = $2",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(pool)
        .await
        .map_err(internal)?;
        let Some(row) = row else {
            return Err(ApiError::NotFound(format!(
                "Dag Run id {run_id} not found in dag {dag_id}"
            )));
        };
        let logical_date: Option<DateTime<Utc>> = row.try_get("logical_date").map_err(internal)?;
        if (body.include_past || body.include_future) && logical_date.is_none() {
            return Err(ApiError::BadRequest(
                "Cannot use include_past or include_future with no logical_date(e.g. manually or asset-triggered)."
                    .to_string(),
            ));
        }
        run_logical_date = logical_date;
        run_version_id = row.try_get("version_id").map_err(internal)?;
        definition_run_version = row.try_get("definition_id").map_err(internal)?;
    }

    let serialized = serialized_for(pool, dag_id, definition_run_version.as_deref())
        .await
        .map_err(internal)?;
    let Some(serialized) = serialized else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
    let tasks = serialized_tasks(&serialized.0, serialized.1.as_ref());
    let wants_latest = resolve_run_on_latest_version(body.run_on_latest_version, &serialized.0);
    if wants_latest {
        return Err(ApiError::NotPorted(
            "run_on_latest_version is not ported".to_string(),
        ));
    }

    let mut markers = body.task_ids.clone();
    if let Some(markers) = markers.as_mut()
        && (body.include_upstream || body.include_downstream)
    {
        let requested: Vec<String> = markers
            .iter()
            .map(|marker| match marker {
                TaskMarker::Plain(task_id) | TaskMarker::Mapped(task_id, _) => task_id.clone(),
            })
            .collect();
        let extra = relatives(
            &tasks,
            &requested,
            body.include_upstream,
            body.include_downstream,
        );
        for task_id in extra {
            if !requested.contains(&task_id) {
                markers.push(TaskMarker::Plain(task_id));
            }
        }
    }

    let mut tx = pool.begin().await.map_err(internal)?;
    let definition_version: Option<String> = match definition_run_version {
        Some(version) => Some(version),
        None => task_version(&mut tx, dag_id, None)
            .await
            .map_err(internal)?,
    };
    let mut ids = candidates(&mut tx, dag_id, &body, run_logical_date, markers.as_deref())
        .await
        .map_err(internal)?;
    if !body.dry_run {
        // Selected again under the run locks, like the route: another clear may have replaced
        // these attempts while this one waited.
        lock_runs(&mut tx, &ids).await.map_err(internal)?;
        ids = candidates(&mut tx, dag_id, &body, run_logical_date, markers.as_deref())
            .await
            .map_err(internal)?;
    }

    // Loop gates and mapped expansions need the region machinery; refuse instead of guessing.
    if let Some(reason) = unported_selection(&mut tx, &ids).await.map_err(internal)? {
        tx.rollback().await.map_err(internal)?;
        return Err(ApiError::NotPorted(reason));
    }

    if body.dry_run {
        // Give the connection back first: `by_ids` takes another one, and a full pool would
        // otherwise wait on itself.
        tx.rollback().await.map_err(internal)?;
        let collection = crate::task_instances::by_ids(pool, &ids)
            .await
            .map_err(internal)?;
        return Ok(collection.to_json());
    }

    let now = Utc::now();
    let dag_tasks = DagTasks::from_dag(serialized.0.clone(), serialized.1.as_ref());
    let successors = clear_selected(
        &mut tx,
        ClearSelected {
            dag_id,
            ids: &ids,
            tasks: &dag_tasks,
            run_version_id: run_version_id.as_deref(),
            definition_version: definition_version.as_deref(),
            reset_dag_runs: body.reset_dag_runs,
            keep_task_state: body.keep_task_state,
            prevent_running_task: body.prevent_running_task,
            note: body.note.as_deref(),
            user_id,
            now,
        },
    )
    .await
    .map_err(ClearError::into_api)?;
    tx.commit().await.map_err(internal)?;
    let collection = crate::task_instances::by_ids(pool, &successors)
        .await
        .map_err(internal)?;
    Ok(collection.to_json())
}

/// The Dag's serialized body for the run's version, else the latest version: `(dag, client_defaults)`.
async fn serialized_for(
    pool: &PgPool,
    dag_id: &str,
    run_version: Option<&str>,
) -> Result<Option<(Value, Option<Value>)>, sqlx::Error> {
    let load = |row: Option<sqlx::postgres::PgRow>| match row {
        Some(row) => dag_and_client_defaults(&row),
        None => Ok(None),
    };
    if let Some(version) = run_version {
        let row = sqlx::query(
            "select data->'dag' as dag, data->'client_defaults' as client_defaults, \
             data_compressed from serialized_dag s where s.dag_version_id = $1::uuid",
        )
        .bind(version)
        .fetch_optional(pool)
        .await?;
        if let Some(serialized) = load(row)? {
            return Ok(Some(serialized));
        }
    }
    let row = sqlx::query(
        r#"
        select s.data->'dag' as dag, s.data->'client_defaults' as client_defaults, s.data_compressed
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
    load(row)
}

/// `(dag, client_defaults)` of a row selected as `data->'dag' as dag,
/// data->'client_defaults' as client_defaults, data_compressed`.
pub(crate) fn dag_and_client_defaults(
    row: &sqlx::postgres::PgRow,
) -> Result<Option<(Value, Option<Value>)>, sqlx::Error> {
    let (dag, client_defaults) = match airflow_db::serialized_row_compressed(row)? {
        Some(mut document) => (
            document.get_mut("dag").map(Value::take),
            document.get_mut("client_defaults").map(Value::take),
        ),
        None => (row.try_get("dag")?, row.try_get("client_defaults")?),
    };
    Ok(dag.map(|dag| (dag, client_defaults.filter(|value| !value.is_null()))))
}

/// A finished run the shared clear engine can reprocess exactly for a backfill, preflighted
/// before the backfill row is written. Shapes outside this subset stay on the reference proxy.
pub struct BackfillReprocess {
    ids: Vec<String>,
    tasks: Box<DagTasks>,
    run_version_id: Option<String>,
    definition_version: String,
}

/// shortcut: `is_stub`, a differing `_operator_name`, a non-built-in/null `weight_rule` or
/// non-integer `retries` stay on the proxy for backfills; widen after comparing them with 3.4.1.
fn clear_task_shape_supported(task: &Value) -> bool {
    match task.get("is_stub") {
        None | Some(Value::Bool(false)) => {}
        Some(_) => return false,
    }
    let task_type = task.get("task_type").and_then(Value::as_str).unwrap_or("");
    match task.get("_operator_name") {
        None => {}
        Some(Value::String(name)) if name == task_type => {}
        Some(_) => return false,
    }
    match task.get("weight_rule") {
        None => {}
        Some(Value::String(rule))
            if matches!(rule.as_str(), "absolute" | "downstream" | "upstream") => {}
        Some(_) => return false,
    }
    match task.get("retries") {
        None => {}
        Some(Value::Number(number)) if number.as_i64().is_some() => {}
        Some(_) => return false,
    }
    true
}

/// The engine preserves stored `executor_config` bytes only for the same definition version;
/// a version change or missing stored value must stay on the Python proxy.
fn executor_config_supported(
    task: &Value,
    old_version: Option<&str>,
    definition_version: Option<&str>,
    config_present: bool,
) -> bool {
    !crate::clear_api::task_has_executor_config(task)
        || (old_version == definition_version && config_present)
}

fn task_uses_regions(task: &Value) -> bool {
    task.get("_is_mapped").and_then(Value::as_bool) == Some(true)
        || task.get("_needs_expansion").and_then(Value::as_bool) == Some(true)
        || task.get("partial_kwargs").is_some()
}

/// `Dag.clear(run_id=..., dag_run_state=QUEUED, run_on_latest_version=...)` for a finished run.
/// Returns `None` when the shared engine does not match the reference for this run/version:
/// `run_on_latest_version=true`, mapped/loop rows, unsupported task shapes, compressed/absent
/// serialized versions, or a run-version lookup where `_version_from_dag_run` differs from
/// `serialized_for`.
pub async fn prepare_backfill_reprocess(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    run_on_latest_version: bool,
) -> Result<Option<BackfillReprocess>, sqlx::Error> {
    if run_on_latest_version {
        return Ok(None);
    }
    let run = sqlx::query(
        "select created_dag_version_id::text as version_id, bundle_version
           from dag_run where dag_id = $1 and run_id = $2",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(run) = run else {
        return Ok(None);
    };
    let created: Option<String> = run.try_get("version_id")?;
    let bundle_version: Option<String> = run.try_get("bundle_version")?;
    let latest_id: Option<String> = sqlx::query_scalar(
        "select id::text from dag_version where dag_id = $1 order by version_number desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(&mut **tx)
    .await?;
    // `DBDagBag._version_from_dag_run`: a run without a bundle version (or version id) resolves
    // to the latest version; otherwise it keeps its created version.
    let reference_version =
        if bundle_version.as_deref().is_none_or(str::is_empty) || created.is_none() {
            latest_id.clone()
        } else {
            created.clone()
        };
    let Some(reference_version) = reference_version else {
        return Ok(None);
    };
    let shared_has_created = match created.as_deref() {
        Some(version) => sqlx::query_scalar(
            "select exists(select 1 from serialized_dag where dag_version_id = $1::uuid and (data->'dag' is not null or data_compressed is not null))",
        )
        .bind(version)
        .fetch_one(&mut **tx)
        .await
        ?,
        None => false,
    };
    let shared_version = if shared_has_created {
        created.clone()
    } else {
        latest_id
    };
    if shared_version.as_deref() != Some(reference_version.as_str()) {
        return Ok(None);
    }
    let data: Option<Value> = sqlx::query_scalar(
        "select data from serialized_dag where dag_version_id = $1::uuid and data_compressed is null",
    )
    .bind(&reference_version)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(data) = data.filter(Value::is_object) else {
        return Ok(None);
    };
    let Some(dag) = data.get("dag").filter(|dag| dag.is_object()) else {
        return Ok(None);
    };
    let tasks = serialized_tasks(dag, data.get("client_defaults"));
    if tasks.values().any(|task| !clear_task_shape_supported(task)) {
        return Ok(None);
    }
    let rows = sqlx::query(
        "select id::text as id, task_id, state, dag_version_id::text as version_id,
                (executor_config is not null) as config_present
           from task_instance
          where dag_id = $1 and run_id = $2 and working_set
          order by id",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_all(&mut **tx)
    .await?;
    let mut ids = Vec::with_capacity(rows.len());
    for row in &rows {
        let id: String = row.try_get("id")?;
        let task_id: String = row.try_get("task_id")?;
        let Some(task) = tasks.get(&task_id) else {
            return Ok(None);
        };
        if task_uses_regions(task) {
            return Ok(None);
        }
        let state: Option<String> = row.try_get("state")?;
        if !matches!(state.as_deref(), Some("running" | "restarting")) {
            let old_version: Option<String> = row.try_get("version_id")?;
            let config_present: bool = row.try_get("config_present")?;
            if !executor_config_supported(
                task,
                old_version.as_deref(),
                Some(&reference_version),
                config_present,
            ) {
                return Ok(None);
            }
        }
        ids.push(id);
    }
    if unported_selection(tx, &ids).await?.is_some() {
        return Ok(None);
    }
    Ok(Some(BackfillReprocess {
        ids,
        tasks: Box::new(DagTasks::from_dag(dag.clone(), data.get("client_defaults"))),
        run_version_id: created,
        definition_version: reference_version,
    }))
}

/// Apply the prepared reprocess through the shared clear engine inside the caller's transaction.
pub async fn apply_backfill_reprocess(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    prep: &BackfillReprocess,
    now: DateTime<Utc>,
) -> Result<(), ClearError> {
    clear_selected(
        tx,
        ClearSelected {
            dag_id,
            ids: &prep.ids,
            tasks: &prep.tasks,
            run_version_id: prep.run_version_id.as_deref(),
            definition_version: Some(&prep.definition_version),
            reset_dag_runs: true,
            keep_task_state: true,
            prevent_running_task: false,
            note: None,
            user_id: None,
            now,
        },
    )
    .await?;
    Ok(())
}

/// `resolve_run_on_latest_version`: body → Dag setting → `[core] rerun_with_latest_version` → false.
fn resolve_run_on_latest_version(explicit: Option<bool>, dag: &Value) -> bool {
    if let Some(value) = explicit {
        return value;
    }
    if let Some(value) = dag
        .get("rerun_with_latest_version")
        .and_then(Value::as_bool)
    {
        return value;
    }
    airflow_config::get("core", "rerun_with_latest_version")
        .and_then(|value| as_bool(&Value::String(value)))
        .unwrap_or(false)
}

/// The run touch shared by every cleared TI: requeue a finished run, fresh carrier, new clear number.
async fn touch_run(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    reset_dag_runs: bool,
    now: DateTime<Utc>,
) -> Result<Option<Value>, sqlx::Error> {
    if !reset_dag_runs {
        let row = sqlx::query(
            "select context_carrier from dag_run where dag_id = $1 and run_id = $2 for update",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_one(&mut **tx)
        .await?;
        return row.try_get("context_carrier");
    }
    let row =
        sqlx::query("select state, conf from dag_run where dag_id = $1 and run_id = $2 for update")
            .bind(dag_id)
            .bind(run_id)
            .fetch_one(&mut **tx)
            .await?;
    let run_state: Option<String> = row.try_get("state")?;
    let conf: Value = row
        .try_get::<Option<Value>, _>("conf")?
        .unwrap_or_else(|| json!({}));
    let finished = matches!(run_state.as_deref(), Some("success") | Some("failed"));
    let carrier = crate::task_carrier::new_dagrun_trace_carrier(&conf);
    let encoded = crate::task_carrier::encode_carrier(&carrier);
    let updated = sqlx::query(
        r#"
        update dag_run
           set clear_number = clear_number + 1,
               queued_at = $3,
               context_carrier = $4,
               state = case when $5 then 'queued' else state end,
               start_date = case when $5 then null else start_date end,
               end_date = case when $5 then null else end_date end,
               last_scheduling_decision = case when $5 then null else last_scheduling_decision end
         where dag_id = $1 and run_id = $2
        returning id, logical_date
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(now)
    .bind(&encoded)
    .bind(finished)
    .fetch_one(&mut **tx)
    .await?;
    let run_pk: i32 = updated.try_get("id")?;
    let logical_date: Option<DateTime<Utc>> = updated.try_get("logical_date")?;
    crate::deadlines::recalculate_queued_at_deadlines(tx, run_pk, dag_id, now, logical_date, now)
        .await?;
    Ok(Some(encoded))
}

/// Refuse selections that belong to the loop/region machinery.
async fn unported_selection(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[String],
) -> Result<Option<String>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(None);
    }
    let row = sqlx::query(
        "select count(*) filter (where operator = 'LoopGateOperator') as gates, count(*) filter (where region_index > -1) as expanded from task_instance where id = any($1::uuid[])",
    )
    .bind(ids)
    .fetch_one(&mut **tx)
    .await?;
    let gates: i64 = row.try_get("gates")?;
    let expanded: i64 = row.try_get("expanded")?;
    Ok(if gates > 0 {
        Some("loop-aware clear is not ported".to_string())
    } else if expanded > 0 {
        Some("clearing mapped task instances is not ported".to_string())
    } else {
        None
    })
}

fn internal(err: impl std::fmt::Display) -> ApiError {
    ApiError::Internal(err.to_string())
}

pub use crate::clear_api::{
    BulkClear, bulk_clear, bulk_clear_body_parse_failed, bulk_clear_entities,
    bulk_clear_needs_proxy, clear_partitions, clear_partitions_needs_proxy, clear_run,
    clear_run_needs_proxy, parse_bulk_clear, validate_bulk_clear,
};

/// Whether [`clear`] would refuse this request (dry run included), or would have to refresh an
/// `executor_config` it cannot read. Writes nothing.
pub async fn clear_task_instances_needs_proxy(
    dag_id: &str,
    bytes: &[u8],
) -> Result<bool, ApiError> {
    let Ok(body) = parse_clear(bytes) else {
        return Ok(false);
    };
    if body.loop_selection.is_some() {
        return Ok(true);
    }
    let mut run_version_id: Option<String> = None;
    let mut run_logical_date: Option<DateTime<Utc>> = None;
    if let Some(run_id) = &body.dag_run_id {
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
        let row = sqlx::query(
            "select logical_date, \
                    case when bundle_version <> '' then created_dag_version_id::text end as version_id \
             from dag_run where dag_id = $1 and run_id = $2",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(pool)
        .await
        .map_err(internal)?;
        let Some(row) = row else { return Ok(false) };
        run_logical_date = row.try_get("logical_date").map_err(internal)?;
        run_version_id = row.try_get("version_id").map_err(internal)?;
    }
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let Some((dag_value, client_defaults)) =
        serialized_for(pool, dag_id, run_version_id.as_deref())
            .await
            .map_err(internal)?
    else {
        return Ok(false);
    };
    let tasks = serialized_tasks(&dag_value, client_defaults.as_ref());
    if resolve_run_on_latest_version(body.run_on_latest_version, &dag_value) {
        return Ok(true);
    }
    let mut markers = body.task_ids.clone();
    if let Some(markers) = markers.as_mut()
        && (body.include_upstream || body.include_downstream)
    {
        let requested: Vec<String> = markers
            .iter()
            .map(|marker| match marker {
                TaskMarker::Plain(task_id) | TaskMarker::Mapped(task_id, _) => task_id.clone(),
            })
            .collect();
        for task_id in relatives(
            &tasks,
            &requested,
            body.include_upstream,
            body.include_downstream,
        ) {
            if !requested.contains(&task_id) {
                markers.push(TaskMarker::Plain(task_id));
            }
        }
    }
    let mut tx = pool.begin().await.map_err(internal)?;
    let result: Result<bool, sqlx::Error> = async {
        let definition_version: Option<String> = match run_version_id.clone() {
            Some(version) => Some(version),
            None => task_version(&mut tx, dag_id, None).await?,
        };
        let ids = candidates(&mut tx, dag_id, &body, run_logical_date, markers.as_deref()).await?;
        if unported_selection(&mut tx, &ids).await?.is_some() {
            return Ok(true);
        }
        if body.dry_run {
            return Ok(false);
        }
        for id in &ids {
            let row = sqlx::query(
                "select task_id, state, dag_version_id::text as version_id, \
                 (executor_config is not null) as config_present \
                 from task_instance where id = $1::uuid",
            )
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
            let task_id: String = row.try_get("task_id")?;
            let state: Option<String> = row.try_get("state")?;
            if matches!(state.as_deref(), Some("running" | "restarting")) {
                continue;
            }
            let task = tasks.get(&task_id).cloned().unwrap_or_else(|| json!({}));
            if !crate::clear_api::task_has_executor_config(&task) {
                continue;
            }
            let old_version: Option<String> = row.try_get("version_id")?;
            let config_present: bool = row.try_get("config_present")?;
            if old_version.as_deref() != definition_version.as_deref() || !config_present {
                return Ok(true);
            }
        }
        Ok(false)
    }
    .await;
    let _ = tx.rollback().await;
    result.map_err(internal)
}

pub async fn clear_task_instances(
    dag_id: &str,
    bytes: &[u8],
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    clear(pool, dag_id, bytes, user_id).await
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_body_model() {
        let body = parse_clear(br#"{}"#).expect("empty body is valid");
        assert!(body.dry_run);
        assert!(body.only_failed);
        assert!(!body.only_running);
        assert!(body.reset_dag_runs);
    }

    #[test]
    fn cross_field_validators() {
        for (body, message) in [
            (
                br#"{"only_failed": true, "only_running": true}"#.as_slice(),
                "only_failed and only_running both are set to True",
            ),
            (
                br#"{"task_ids": []}"#.as_slice(),
                "task_ids list should have at least 1 element.",
            ),
            (
                br#"{"dag_run_id": "r", "start_date": "2026-01-01T00:00:00Z"}"#.as_slice(),
                "Exactly one of dag_run_id or start_date must be provided",
            ),
        ] {
            let error = match parse_clear(body) {
                Ok(_) => panic!("must fail"),
                Err(error) => error,
            };
            let text = error.body();
            assert!(text.contains(message), "{text}");
        }
    }

    #[test]
    fn bulk_clear_entries_follow_the_url_rules() {
        let bulk = parse_bulk_clear(
            "canary",
            br#"{"dag_runs":[{"dag_run_id":"r1"},{"dag_id":"","dag_run_id":"r2"},{"dag_run_id":"r1"}],"note":"n"}"#,
        )
        .expect("absent and empty entry dags mean the URL dag");
        assert_eq!(
            bulk.entries,
            vec![
                ("canary".to_string(), "r1".to_string()),
                ("canary".to_string(), "r2".to_string()),
            ]
        );
        assert_eq!(bulk.note.as_deref(), Some("n"));

        let mismatch = parse_bulk_clear(
            "canary",
            br#"{"dag_runs":[{"dag_id":"other","dag_run_id":"r1"}]}"#,
        )
        .expect_err("a mismatching entry dag is a 400");
        assert!(
            mismatch
                .body()
                .contains("Entry dag_id 'other' does not match the URL dag_id 'canary'.")
        );

        let missing = parse_bulk_clear("~", br#"{"dag_runs":[{"dag_id":"~","dag_run_id":"r1"}]}"#)
            .expect_err("the wildcard needs a concrete entry dag");
        assert!(missing.body().contains("(missing on dag_run_id: 'r1')."));

        assert_eq!(
            bulk_clear_entities(
                "~",
                br#"{"dag_runs":[{"dag_id":"canary","dag_run_id":"r1"},{"dag_run_id":"r2"}]}"#
            ),
            vec!["canary".to_string()]
        );
        assert_eq!(
            bulk_clear_entities("canary", br#"{"dag_runs":[{"dag_run_id":"r1"}]}"#),
            vec!["canary".to_string()]
        );
    }

    #[test]
    fn relatives_walk_the_edges() {
        let tasks: HashMap<String, Value> = [
            ("a", json!({"task_id": "a", "downstream_task_ids": ["b"]})),
            ("b", json!({"task_id": "b", "downstream_task_ids": ["c"]})),
            ("c", json!({"task_id": "c"})),
            ("d", json!({"task_id": "d"})),
        ]
        .into_iter()
        .map(|(id, task)| (id.to_string(), task))
        .collect();
        assert_eq!(
            relatives(&tasks, &["a".to_string()], false, true),
            HashSet::from(["b".to_string(), "c".to_string()])
        );
        assert_eq!(
            relatives(&tasks, &["c".to_string()], true, false),
            HashSet::from(["a".to_string(), "b".to_string()])
        );
        assert!(relatives(&tasks, &["d".to_string()], true, true).is_empty());
    }

    #[test]
    fn rerun_version_precedence() {
        let dag = json!({ "rerun_with_latest_version": true });
        assert!(resolve_run_on_latest_version(Some(true), &dag));
        assert!(!resolve_run_on_latest_version(Some(false), &dag));
        assert!(resolve_run_on_latest_version(None, &dag));
        assert!(!resolve_run_on_latest_version(None, &json!({})));
    }

    #[test]
    fn markers_parse_strings_and_pairs() {
        let body = parse_clear(br#"{"task_ids": ["a", ["b", 2]]}"#).expect("valid");
        let markers = body.task_ids.expect("some");
        assert_eq!(markers[0], TaskMarker::Plain("a".to_string()));
        assert_eq!(markers[1], TaskMarker::Mapped("b".to_string(), 2));
    }

    #[test]
    fn a_map_index_beyond_i32_is_not_wrapped() {
        let body = parse_clear(br#"{"task_ids": [["b", 4294967296]]}"#).expect("valid");
        let markers = body.task_ids.expect("some");
        assert_eq!(
            markers[0],
            TaskMarker::Mapped("b".to_string(), 4_294_967_296)
        );
    }
    fn probe_dag(task: Value) -> Value {
        json!({"tasks": [{"__type": "operator", "__var": task}]})
    }

    #[test]
    fn unsupported_clear_task_shapes_return_none() {
        let base = json!({"task_id": "t", "task_type": "EmptyOperator"});
        assert!(clear_task_shape_supported(&base));
        for (name, task) in [
            (
                "is_stub",
                json!({"task_id": "t", "task_type": "EmptyOperator", "is_stub": true}),
            ),
            (
                "operator_name",
                json!({"task_id": "t", "task_type": "EmptyOperator", "_operator_name": "custom"}),
            ),
            (
                "custom_weight_rule",
                json!({"task_id": "t", "task_type": "EmptyOperator",
                       "weight_rule": "example.plugins.CustomWeight"}),
            ),
            (
                "null_weight_rule",
                json!({"task_id": "t", "task_type": "EmptyOperator", "weight_rule": null}),
            ),
            (
                "float_retries",
                json!({"task_id": "t", "task_type": "EmptyOperator", "retries": 1.5}),
            ),
        ] {
            assert!(
                !clear_task_shape_supported(&task),
                "{name} should stay on the proxy"
            );
        }
        let config = json!({
            "task_id": "t", "task_type": "EmptyOperator",
            "executor_config": {"__type": "dict", "__var": {"pod_override": {}}}
        });
        assert!(executor_config_supported(
            &config,
            Some("v1"),
            Some("v1"),
            true
        ));
        assert!(!executor_config_supported(
            &config,
            Some("v0"),
            Some("v1"),
            true
        ));
        assert!(!executor_config_supported(
            &config,
            Some("v1"),
            Some("v1"),
            false
        ));
        let empty_executor = json!({
            "task_id": "t", "task_type": "EmptyOperator",
            "executor_config": {"__type": "dict", "__var": {}}
        });
        assert!(executor_config_supported(
            &empty_executor,
            None,
            Some("v1"),
            false
        ));
    }

    #[test]
    fn effective_clear_tasks_feed_relative_priority_weights() {
        let dag = json!({"tasks": [
            {"__var": {"task_id": "a", "task_type": "EmptyOperator",
                       "downstream_task_ids": ["b"], "weight_rule": "downstream"}},
            {"__var": {"task_id": "b", "task_type": "EmptyOperator"}}
        ]});
        let defaults = json!({"tasks": {"priority_weight": 4}});
        let tasks = serialized_tasks(&dag, Some(&defaults));
        let by_id: HashMap<&str, &Value> =
            tasks.iter().map(|(id, task)| (id.as_str(), task)).collect();
        assert_eq!(
            crate::dags_write::priority_weight(&tasks["a"], &by_id, "downstream"),
            8
        );
    }

    #[test]
    fn client_defaults_fold_into_effective_clear_tasks() {
        let dag = probe_dag(json!({"task_id": "t", "task_type": "EmptyOperator"}));
        let defaults = json!({"tasks": {"retries": 5, "queue": "probe_queue",
                                       "weight_rule": "absolute"}});
        let tasks = serialized_tasks(&dag, Some(&defaults));
        assert_eq!(tasks["t"]["retries"], json!(5));
        assert_eq!(tasks["t"]["queue"], json!("probe_queue"));
        assert_eq!(tasks["t"]["weight_rule"], json!("absolute"));

        for (name, defaults) in [
            ("float_retries", json!({"tasks": {"retries": 2.5}})),
            ("null_weight_rule", json!({"tasks": {"weight_rule": null}})),
        ] {
            let tasks = serialized_tasks(&dag, Some(&defaults));
            assert!(
                !clear_task_shape_supported(&tasks["t"]),
                "client_defaults {name} should stay on the proxy"
            );
        }
    }
}
