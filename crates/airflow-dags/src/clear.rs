//! `POST /api/v2/dags/{dag_id}/clearTaskInstances`.
//!
//! Sources: `core_api/routes/public/task_instances.py:1031-1345` (route, selection and the
//! dry-run/clear split), `core_api/datamodels/task_instances.py:239-330` (`ClearTaskInstancesBody`
//! and its validators), `serialization/definitions/dag.py:1064-1130` (`_get_task_instances`
//! selection) and `models/taskinstance.py:445-700` (`clear_task_instances`: archive the attempt,
//! create its successor, requeue the run).
//!
//! Scope: the non-loop path the UI uses. Loop-aware selections (`task_instance_ids`,
//! `task_group_id`, DAGs with a loop gate) answer 501 instead of guessing; they need
//! `dynamic_region` rows that none of the corpus DAGs produce.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::api_error::{
    ApiError, as_bool, as_datetime, bool_error, datetime_error, extra_errors, field_error,
    model_error, parse_body, unprocessable,
};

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

fn serialized_tasks(dag: &Value) -> HashMap<String, Value> {
    dag.get("tasks")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("__var"))
                .filter_map(|task| {
                    task.get("task_id")
                        .and_then(Value::as_str)
                        .map(|id| (id.to_string(), task.clone()))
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

/// Archive `old` and create the successor `prepare_db_for_next_try` returns.
/// Archive `old` and create the successor `prepare_db_for_next_try` returns.
async fn next_attempt(
    tx: &mut Transaction<'_, Postgres>,
    old_id: &str,
    task: &Value,
    retries: i32,
    run_version: Option<String>,
    carrier: &Value,
    tasks: &HashMap<String, Value>,
) -> Result<String, sqlx::Error> {
    let old_try: i32 =
        sqlx::query_scalar("select try_number from task_instance where id = $1::uuid")
            .bind(old_id)
            .fetch_one(&mut **tx)
            .await?;
    // `archive()`: an unfinished attempt ends failed with its duration closed out.
    sqlx::query(
        r#"
        update task_instance
           set working_set = null,
               archived_reason = 'retry',
               state = case when state in ('success', 'failed', 'skipped', 'removed', 'upstream_failed')
                            then state else 'failed' end,
               end_date = case when state in ('success', 'failed', 'skipped', 'removed', 'upstream_failed')
                               then end_date else coalesce(end_date, now()) end,
               duration = case when state in ('success', 'failed', 'skipped', 'removed', 'upstream_failed')
                               then duration
                               when start_date is not null
                               then extract(epoch from (coalesce(end_date, now()) - start_date))
                               else duration end,
               trigger_id = null
         where id = $1::uuid
        "#,
    )
    .bind(old_id)
    .execute(&mut **tx)
    .await?;

    let successor = uuid::Uuid::now_v7().to_string();
    let pool_slots = task
        .get("pool_slots")
        .and_then(Value::as_f64)
        .unwrap_or(1.0) as i64;
    let by_id: HashMap<&str, &Value> = tasks.iter().map(|(id, task)| (id.as_str(), task)).collect();
    let weight = crate::dags_write::priority_weight(
        task,
        &by_id,
        task.get("weight_rule")
            .and_then(Value::as_str)
            .unwrap_or("downstream"),
    );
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
               $2, $3, true, null, null, null, $4, $5, $6, $7, $8, $9, false, $10, $11,
               null, null, null, null, null, null, null, null, $12::uuid, $13, ti.task_display_name,
               null, null, null, null, null, ti.trigger_timeout, null, 'null'::jsonb, ti.rendered_map_index, now()
        from task_instance ti where ti.id = $14::uuid
        "#,
    )
    .bind(&successor)
    .bind(old_try + 1)
    .bind(old_try + retries)
    .bind(string_field(task, "pool", "default_pool"))
    .bind(pool_slots)
    .bind(string_field(task, "queue", "default"))
    .bind(weight)
    .bind(string_field(task, "task_type", ""))
    .bind(string_field(task, "task_type", ""))
    .bind(task.get("executor").and_then(Value::as_str))
    .bind(vec![0x80_u8, 0x05, 0x7d, 0x94, 0x2e])
    .bind(&run_version)
    .bind(json!({ "__var": carrier, "__type": "dict" }))
    .bind(old_id)
    .execute(&mut **tx)
    .await?;
    Ok(successor)
}

/// Clear a pending attempt in place: `try_number` stays, only its budget and task config refresh.
async fn weight_into(
    tx: &mut Transaction<'_, Postgres>,
    id: &str,
    task: &Value,
    retries: i32,
    run_version: Option<String>,
    carrier: &Value,
    tasks: &HashMap<String, Value>,
) -> Result<(), sqlx::Error> {
    let old_try: i32 =
        sqlx::query_scalar("select try_number from task_instance where id = $1::uuid")
            .bind(id)
            .fetch_one(&mut **tx)
            .await?;
    let by_id: HashMap<&str, &Value> = tasks.iter().map(|(id, task)| (id.as_str(), task)).collect();
    let weight = crate::dags_write::priority_weight(
        task,
        &by_id,
        task.get("weight_rule")
            .and_then(Value::as_str)
            .unwrap_or("downstream"),
    );
    let pool_slots = task
        .get("pool_slots")
        .and_then(Value::as_f64)
        .unwrap_or(1.0) as i64;
    sqlx::query(
        r#"
        update task_instance
           set state = null,
               max_tries = $2,
               external_executor_id = null,
               retry_reason = null,
               retry_delay_override = null,
               retry_at = null,
               next_method = case when next_method is not null then null else next_method end,
               next_kwargs = case when next_kwargs is not null then 'null'::jsonb else next_kwargs end,
               dag_version_id = coalesce($3::uuid, dag_version_id),
               queue = $4,
               pool = $5,
               pool_slots = $6,
               priority_weight = $7,
               executor = $8,
               executor_config = $9,
               operator = $10,
               custom_operator_name = $11,
               is_stub = false,
               context_carrier = $12,
               updated_at = now()
         where id = $1::uuid
        "#,
    )
    .bind(id)
    .bind((old_try - 1).max(0) + retries)
    .bind(&run_version)
    .bind(string_field(task, "queue", "default"))
    .bind(string_field(task, "pool", "default_pool"))
    .bind(pool_slots)
    .bind(weight)
    .bind(task.get("executor").and_then(Value::as_str))
    .bind(vec![0x80_u8, 0x05, 0x7d, 0x94, 0x2e])
    .bind(string_field(task, "task_type", ""))
    .bind(string_field(task, "task_type", ""))
    .bind(json!({ "__var": carrier, "__type": "dict" }))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn string_field(task: &Value, key: &str, default: &str) -> String {
    task.get(key)
        .and_then(Value::as_str)
        .unwrap_or(default)
        .to_string()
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
    tasks: &'a HashMap<String, Value>,
    run_version_id: Option<&'a str>,
    reset_dag_runs: bool,
    keep_task_state: bool,
    prevent_running_task: bool,
    note: Option<&'a str>,
    user_id: Option<&'a str>,
    now: DateTime<Utc>,
}

/// The shared clear engine: archive/refresh `ids`, touch their runs and update notes/state store.
async fn clear_selected(
    tx: &mut Transaction<'_, Postgres>,
    options: ClearSelected<'_>,
) -> Result<Vec<String>, ClearError> {
    let mut touched_runs: HashMap<String, Value> = HashMap::new();
    let mut successors: Vec<String> = Vec::new();
    for id in options.ids {
        let row = sqlx::query(
            r#"
            select ti.task_id, ti.run_id, ti.state, ti.dag_version_id::text as version_id,
                   (select count(*) from task_instance_note n where n.ti_id = ti.id) as note_count
            from task_instance ti where ti.id = $1::uuid
            "#,
        )
        .bind(id)
        .fetch_one(&mut **tx)
        .await?;
        let task_id: String = row.try_get("task_id")?;
        let run_id: String = row.try_get("run_id")?;
        let state: Option<String> = row.try_get("state")?;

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
                        "update task_instance set dag_version_id = $3::uuid where dag_id = $1 and run_id = $2 and dag_version_id is null and working_set",
                    )
                    .bind(options.dag_id)
                    .bind(&run_id)
                    .bind(version)
                    .execute(&mut **tx)
                    .await
                    ?;
                }
                touched_runs.insert(run_id.clone(), carrier.clone());
                carrier
            }
        };

        let version_id: Option<String> = row.try_get("version_id")?;
        let run_version = match version_id.or_else(|| options.run_version_id.map(str::to_string)) {
            Some(version) => Some(version),
            None => task_version(tx, options.dag_id, None).await?,
        };
        let task_value = options
            .tasks
            .get(&task_id)
            .cloned()
            .unwrap_or_else(|| json!({}));
        let retries = task_value
            .get("retries")
            .and_then(Value::as_i64)
            .unwrap_or_default() as i32;

        if state.as_deref() == Some("running") || state.as_deref() == Some("restarting") {
            if options.prevent_running_task {
                return Err(ClearError::Conflict(json!(
                    "AirflowClearRunningTaskException: Disable 'prevent_running_task' to proceed, or wait until the task is not running, queued, or scheduled state."
                )));
            }
            sqlx::query(
                "update task_instance set state = 'restarting', context_carrier = $2, updated_at = now() where id = $1::uuid",
            )
            .bind(id)
            .bind(json!({ "__var": carrier, "__type": "dict" }))
            .execute(&mut **tx)
            .await
            ?;
            successors.push(id.clone());
            continue;
        }

        // A pending attempt (never started, or waiting to retry) is cleared in place: it has no
        // attempt to archive (`taskinstance.py:540-545`).
        let in_place = state.is_none() || state.as_deref() == Some("up_for_retry");
        if in_place {
            weight_into(
                tx,
                id,
                &task_value,
                retries,
                run_version,
                &carrier,
                options.tasks,
            )
            .await?;
            successors.push(id.clone());
            continue;
        }

        let successor = next_attempt(
            tx,
            id,
            &task_value,
            retries,
            run_version,
            &carrier,
            options.tasks,
        )
        .await?;
        if row.try_get::<i64, _>("note_count").unwrap_or_default() > 0 {
            sqlx::query(
                r#"
                insert into task_instance_note (ti_id, user_id, content, created_at, updated_at)
                select $1::uuid, user_id, content, created_at, updated_at
                from task_instance_note where ti_id = $2::uuid
                "#,
            )
            .bind(&successor)
            .bind(id)
            .execute(&mut **tx)
            .await?;
        }
        successors.push(successor);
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
            .await
            ?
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

    // The run fixes which Dag version its tasks are read from (`get_dag_for_run`); without one,
    // the latest version answers (`get_latest_version_of_dag`).
    let mut run_logical_date: Option<DateTime<Utc>> = None;
    let mut run_version_id: Option<String> = None;
    if let Some(run_id) = &body.dag_run_id {
        let row = sqlx::query(
            "select dr.logical_date, dr.created_dag_version_id::text as version_id from dag_run dr where dr.dag_id = $1 and dr.run_id = $2",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_optional(pool)
        .await
        ?;
        let Some(row) = row else {
            return Err(ApiError::NotFound(format!(
                "Dag Run id {run_id} not found in dag {dag_id}"
            )));
        };
        let logical_date: Option<DateTime<Utc>> = row.try_get("logical_date")?;
        if (body.include_past || body.include_future) && logical_date.is_none() {
            return Err(ApiError::BadRequest(
                "Cannot use include_past or include_future with no logical_date(e.g. manually or asset-triggered)."
                    .to_string(),
            ));
        }
        run_logical_date = logical_date;
        run_version_id = row.try_get("version_id")?;
    }

    let serialized = serialized_for(pool, dag_id, run_version_id.as_deref()).await?;
    let Some(serialized) = serialized else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
    let tasks = serialized_tasks(&serialized);
    let wants_latest = resolve_run_on_latest_version(body.run_on_latest_version, &serialized);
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

    let mut tx = pool.begin().await?;
    let ids = candidates(&mut tx, dag_id, &body, run_logical_date, markers.as_deref()).await?;

    // Loop gates and mapped expansions need the region machinery; refuse instead of guessing.
    if let Some(reason) = unported_selection(&mut tx, &ids).await? {
        tx.rollback().await?;
        return Err(ApiError::NotPorted(reason));
    }

    if body.dry_run {
        let collection = crate::task_instances::by_ids(pool, &ids).await?;
        tx.rollback().await?;
        return Ok(collection.to_json());
    }

    let now = Utc::now();
    let successors = clear_selected(
        &mut tx,
        ClearSelected {
            dag_id,
            ids: &ids,
            tasks: &tasks,
            run_version_id: run_version_id.as_deref(),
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
    tx.commit().await?;
    let collection = crate::task_instances::by_ids(pool, &successors).await?;
    Ok(collection.to_json())
}

/// The Dag's serialized body for the run's version, else the latest version.
async fn serialized_for(
    pool: &PgPool,
    dag_id: &str,
    run_version: Option<&str>,
) -> Result<Option<Value>, sqlx::Error> {
    if let Some(version) = run_version {
        let serialized = sqlx::query_scalar(
            "select data->'dag' from serialized_dag s where s.dag_version_id = $1::uuid",
        )
        .bind(version)
        .fetch_optional(pool)
        .await?;
        if serialized.is_some() {
            return Ok(serialized);
        }
    }
    sqlx::query_scalar(
        r#"
        select s.data->'dag'
        from dag_version v
        join serialized_dag s on s.dag_version_id = v.id
        where v.dag_id = $1
        order by v.version_number desc
        limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
}

/// A finished run the shared clear engine can reprocess exactly for a backfill, preflighted
/// before the backfill row is written. Shapes outside this subset stay on the reference proxy.
pub struct BackfillReprocess {
    ids: Vec<String>,
    tasks: HashMap<String, Value>,
    run_version_id: Option<String>,
}

fn executor_config_is_empty(value: &Value) -> bool {
    let decoded = match value.as_object() {
        Some(map) if map.contains_key("__type") && map.contains_key("__var") => {
            map.get("__var").unwrap_or(value)
        }
        _ => value,
    };
    matches!(decoded, Value::Object(map) if map.is_empty())
}

/// Shapes `clear_selected` (`next_attempt`/`weight_into`) would write differently from
/// `TaskInstance.refresh_from_task`: non-empty executor_config, is_stub, differing
/// `_operator_name`, non-built-in/null weight_rule, or non-integer retries.
fn clear_task_shape_supported(task: &Value) -> bool {
    match task.get("executor_config") {
        None => {}
        Some(value) if executor_config_is_empty(value) => {}
        Some(_) => return false,
    }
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

fn effective_clear_tasks(
    dag: &Value,
    client_defaults: Option<&Value>,
) -> Option<HashMap<String, Value>> {
    let items = dag.get("tasks").and_then(Value::as_array)?;
    let mut tasks = HashMap::with_capacity(items.len());
    for item in items {
        let Some(serialized) = item.get("__var") else {
            continue;
        };
        let effective = crate::tasks::effective_task(serialized, client_defaults);
        let Some(task_id) = effective.get("task_id").and_then(Value::as_str) else {
            continue;
        };
        if !clear_task_shape_supported(&effective) {
            return None;
        }
        tasks.insert(task_id.to_string(), effective);
    }
    Some(tasks)
}

fn task_uses_regions(task: &Value) -> bool {
    task.get("_is_mapped").and_then(Value::as_bool) == Some(true)
        || task.get("_needs_expansion").and_then(Value::as_bool) == Some(true)
        || task.get("partial_kwargs").is_some()
}

/// `Dag.clear(run_id=..., dag_run_state=QUEUED, run_on_latest_version=...)` for a finished run.
/// Returns `None` when the shared engine does not match the reference for this run/version:
/// `run_on_latest_version=true`, mapped/loop rows, queued-at deadlines, compressed/absent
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
            "select exists(select 1 from serialized_dag where dag_version_id = $1::uuid and data->'dag' is not null)",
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
    let Some(tasks) = effective_clear_tasks(dag, data.get("client_defaults")) else {
        return Ok(None);
    };
    let rows = sqlx::query(
        "select id::text as id, task_id from task_instance
          where dag_id = $1 and run_id = $2 and working_set order by id",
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
        ids.push(id);
    }
    if unported_selection(tx, &ids).await?.is_some() {
        return Ok(None);
    }
    let has_queued_at_deadline: bool = sqlx::query_scalar(
        r#"
        select exists(
            select 1
              from deadline d
              join deadline_alert a on a.id = d.deadline_alert_id
              join dag_run dr on dr.id = d.dagrun_id
             where dr.dag_id = $1 and dr.run_id = $2
               and d.missed = false
               and a.reference->>'reference_type' = 'DagRunQueuedAtDeadline'
        )
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_one(&mut **tx)
    .await?;
    if has_queued_at_deadline {
        return Ok(None);
    }
    Ok(Some(BackfillReprocess {
        ids,
        tasks,
        run_version_id: created,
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
) -> Result<Value, sqlx::Error> {
    let carrier = new_carrier();
    if !reset_dag_runs {
        return Ok(carrier);
    }
    let row = sqlx::query("select state from dag_run where dag_id = $1 and run_id = $2 for update")
        .bind(dag_id)
        .bind(run_id)
        .fetch_one(&mut **tx)
        .await?;
    let run_state: Option<String> = row.try_get("state")?;
    let finished = matches!(run_state.as_deref(), Some("success") | Some("failed"));
    sqlx::query(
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
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(now)
    .bind(json!({ "__var": carrier, "__type": "dict" }))
    .bind(finished)
    .execute(&mut **tx)
    .await?;
    Ok(carrier)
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

fn new_carrier() -> Value {
    let trace_id = uuid::Uuid::new_v4().simple().to_string();
    let span_id = &uuid::Uuid::new_v4().simple().to_string()[..16];
    json!({ "traceparent": format!("00-{trace_id}-{span_id}-01") })
}

fn internal(err: impl std::fmt::Display) -> ApiError {
    ApiError::Internal(err.to_string())
}

/// `POST /api/v2/dags/{dag_id}/clearTaskInstances` against the shared pool.
/// Whether the single-run clear route may answer natively: the body is a clean
/// `DAGRunClearBody` with `dry_run=false` and neither `only_new` nor `only_failed`, and the run's
/// Dag has no mapped expansion (the whole-run clear of mapped tasks is not ported).
pub async fn clear_run_supported(dag_id: &str, run_id: &str, bytes: &[u8]) -> bool {
    let Ok(Value::Object(body)) = serde_json::from_slice::<Value>(bytes) else {
        return false;
    };
    let allowed = [
        "dry_run",
        "only_failed",
        "only_new",
        "run_on_latest_version",
        "note",
    ];
    if body.keys().any(|key| !allowed.contains(&key.as_str())) {
        return false;
    }
    if body.get("dry_run").and_then(Value::as_bool) != Some(false) {
        return false;
    }
    for flag in ["only_failed", "only_new"] {
        match body.get(flag) {
            None | Some(Value::Null) => {}
            Some(Value::Bool(false)) => {}
            _ => return false,
        }
    }
    match body.get("run_on_latest_version") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => {}
        _ => return false,
    }
    if !matches!(
        body.get("note"),
        None | Some(Value::Null) | Some(Value::String(_))
    ) {
        return false;
    }
    let Some(pool) = airflow_db::pool().await else {
        return false;
    };
    let tasks: Option<Value> = sqlx::query_scalar(
        r#"
        select s.data->'dag'->'tasks'
          from dag_run dr
          left join serialized_dag s on s.dag_version_id = dr.created_dag_version_id
         where dr.dag_id = $1 and dr.run_id = $2
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();
    match tasks {
        None => true,
        Some(tasks) => !tasks.as_array().is_some_and(|tasks| {
            tasks.iter().any(|task| {
                task.get("__var")
                    .and_then(|var| var.get("_needs_expansion"))
                    .and_then(Value::as_bool)
                    == Some(true)
            })
        }),
    }
}

/// One `clearDagRuns` entry after the URL/entry rules, plus the bulk note.
#[derive(Debug)]
pub struct BulkClear {
    pub entries: Vec<(String, String)>,
    pub note: Option<String>,
    pub dry_run: bool,
    pub only_failed: bool,
}

/// The two 400s of the bulk body (`dag_run.py:411-431`).
pub fn parse_bulk_clear(url_dag_id: &str, bytes: &[u8]) -> Result<BulkClear, ApiError> {
    let body = match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Object(body)) => body,
        _ => {
            return Err(ApiError::BadRequest(
                "The request body must be a JSON object".to_string(),
            ));
        }
    };
    let note = body.get("note").and_then(Value::as_str).map(str::to_string);
    let dry_run = body.get("dry_run").and_then(Value::as_bool).unwrap_or(true);
    let only_failed = body
        .get("only_failed")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut entries: Vec<(String, String)> = Vec::new();
    let mut seen = HashSet::new();
    let wildcard = url_dag_id == "~";
    for item in body
        .get("dag_runs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let Some(run_id) = item.get("dag_run_id").and_then(Value::as_str) else {
            continue;
        };
        // Python truthiness: an empty `dag_id` counts as absent (`dag_run.py:421-422`).
        let entry_dag = item
            .get("dag_id")
            .and_then(Value::as_str)
            .filter(|dag_id| !dag_id.is_empty());
        let dag_id = if wildcard {
            match entry_dag.filter(|dag_id| *dag_id != "~") {
                Some(dag_id) => dag_id.to_string(),
                None => {
                    return Err(ApiError::BadRequest(format!(
                        "When the URL dag_id is '~', every entry must provide a concrete dag_id \
                         (missing on dag_run_id: '{run_id}')."
                    )));
                }
            }
        } else {
            if let Some(entry_dag) = entry_dag
                && entry_dag != url_dag_id
            {
                return Err(ApiError::BadRequest(format!(
                    "Entry dag_id '{entry_dag}' does not match the URL dag_id '{url_dag_id}'."
                )));
            }
            url_dag_id.to_string()
        };
        if seen.insert((dag_id.clone(), run_id.to_string())) {
            entries.push((dag_id, run_id.to_string()));
        }
    }
    Ok(BulkClear {
        entries,
        note,
        dry_run,
        only_failed,
    })
}

/// The run's serialized tasks contain a mapped task; `None` when the run/version is missing.
async fn run_has_mapped_tasks(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
) -> Result<Option<bool>, sqlx::Error> {
    let tasks: Option<Value> = sqlx::query_scalar(
        r#"
        select s.data->'dag'->'tasks'
          from dag_run dr
          left join serialized_dag s on s.dag_version_id = dr.created_dag_version_id
         where dr.dag_id = $1 and dr.run_id = $2
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_optional(pool)
    .await?;
    Ok(tasks.map(|tasks| {
        tasks.as_array().is_some_and(|tasks| {
            tasks.iter().any(|task| {
                task.get("__var")
                    .and_then(|var| var.get("_needs_expansion"))
                    .and_then(Value::as_bool)
                    == Some(true)
            })
        })
    }))
}

/// Whether the bulk clear may answer natively: the full-clear body shape and no mapped task in
/// any addressed run.
pub async fn bulk_clear_supported(url_dag_id: &str, bytes: &[u8]) -> bool {
    let Ok(Value::Object(body)) = serde_json::from_slice::<Value>(bytes) else {
        return false;
    };
    let allowed = [
        "dag_runs",
        "dry_run",
        "only_failed",
        "only_new",
        "run_on_latest_version",
        "note",
        "partition_key",
        "partition_date_start",
        "partition_date_end",
    ];
    if body.keys().any(|key| !allowed.contains(&key.as_str())) {
        return false;
    }
    if [
        "partition_key",
        "partition_date_start",
        "partition_date_end",
    ]
    .iter()
    .any(|key| body.get(*key).is_some_and(|value| !value.is_null()))
    {
        return false;
    }
    match body.get("dry_run") {
        None | Some(Value::Bool(_)) => {}
        _ => return false,
    }
    match body.get("only_failed") {
        None | Some(Value::Bool(_)) => {}
        _ => return false,
    }
    match body.get("only_new") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => {}
        _ => return false,
    }
    match body.get("run_on_latest_version") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => {}
        _ => return false,
    }
    // `note: str | None = Field(None, max_length=1000)` (`datamodels/dag_run.py:135`).
    if !matches!(
        body.get("note"),
        None | Some(Value::Null) | Some(Value::String(_))
    ) || body
        .get("note")
        .and_then(Value::as_str)
        .is_some_and(|note| note.chars().count() > 1000)
    {
        return false;
    }
    let Some(items) = body.get("dag_runs").and_then(Value::as_array) else {
        return false;
    };
    if items.is_empty() {
        return false;
    }
    for item in items {
        let Some(Value::Object(item)) = Some(item) else {
            return false;
        };
        if item
            .keys()
            .any(|key| !["dag_run_id", "dag_id", "state", "note"].contains(&key.as_str()))
        {
            return false;
        }
        if !matches!(item.get("dag_run_id"), Some(Value::String(_))) {
            return false;
        }
        if !matches!(
            item.get("dag_id"),
            None | Some(Value::Null) | Some(Value::String(_))
        ) {
            return false;
        }
        // `state` is a `DagRunMutableStates | None` the clear ignores; anything else is a 422.
        if !matches!(item.get("state"), None | Some(Value::Null)) {
            return false;
        }
        if !matches!(
            item.get("note"),
            None | Some(Value::Null) | Some(Value::String(_))
        ) || item
            .get("note")
            .and_then(Value::as_str)
            .is_some_and(|note| note.chars().count() > 1000)
        {
            return false;
        }
    }
    let Ok(bulk) = parse_bulk_clear(url_dag_id, bytes) else {
        // The URL/entry rules are the handler's 400; keep it native.
        return true;
    };
    let Some(pool) = airflow_db::pool().await else {
        return false;
    };
    for (dag_id, run_id) in &bulk.entries {
        match run_has_mapped_tasks(pool, dag_id, run_id).await {
            Ok(Some(true)) => return false,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
    true
}

/// The Dags `requires_access_dag_run_clear_bulk` authorizes: each entry's `dag_id or URL dag`,
/// skipping `None`/empty/`~` (`security.py:1147-1152`).
pub fn bulk_clear_entities(url_dag_id: &str, bytes: &[u8]) -> Vec<String> {
    let Ok(Value::Object(body)) = serde_json::from_slice::<Value>(bytes) else {
        return Vec::new();
    };
    body.get("dag_runs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let entry_dag = item
                .get("dag_id")
                .and_then(Value::as_str)
                .filter(|dag_id| !dag_id.is_empty())
                .unwrap_or(url_dag_id);
            (entry_dag != "~" && !entry_dag.is_empty()).then(|| entry_dag.to_string())
        })
        .collect()
}

/// `POST /dags/{dag_id}/clearDagRuns` for the shape `bulk_clear_supported` accepts: each entry is
/// the proven single-run clear, the note applies to every run, and the answer is the run
/// collection (`dag_run.py:432-475`).
pub async fn bulk_clear(
    url_dag_id: &str,
    bytes: &[u8],
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let bulk = parse_bulk_clear(url_dag_id, bytes)?;
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    // The reference shares one session, so a later entry's 404 leaves no earlier run cleared:
    // resolve every run and Dag before the first mutation.
    for (dag_id, run_id) in &bulk.entries {
        let run_exists: bool = sqlx::query_scalar(
            "select exists (select 1 from dag_run where dag_id = $1 and run_id = $2)",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_one(pool)
        .await
        .map_err(internal)?;
        if !run_exists {
            return Err(ApiError::NotFound(format!(
                "The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
            )));
        }
        let dag_exists: bool =
            sqlx::query_scalar("select exists (select 1 from dag where dag_id = $1)")
                .bind(dag_id)
                .fetch_one(pool)
                .await
                .map_err(internal)?;
        if !dag_exists {
            return Err(ApiError::NotFound(format!(
                "Dag with id {dag_id} was not found"
            )));
        }
    }
    if bulk.dry_run {
        let mut affected = Vec::new();
        for (dag_id, run_id) in &bulk.entries {
            let body = json!({
                "dry_run": true,
                "only_failed": bulk.only_failed,
                "only_running": false,
                "dag_run_id": run_id,
                "reset_dag_runs": true,
                "keep_task_state": true,
            });
            let response = clear(pool, dag_id, body.to_string().as_bytes(), user_id).await?;
            let parsed: Value = serde_json::from_str(&response).map_err(internal)?;
            if let Some(items) = parsed.get("task_instances").and_then(Value::as_array) {
                affected.extend(items.iter().cloned());
            }
        }
        let total_entries = affected.len() as i64;
        return Ok(json!({
            "task_instances": affected,
            "total_entries": total_entries,
        })
        .to_string());
    }
    let mut runs = Vec::with_capacity(bulk.entries.len());
    for (dag_id, run_id) in &bulk.entries {
        let body = json!({
            "dry_run": false,
            "only_failed": bulk.only_failed,
            "only_running": false,
            "dag_run_id": run_id,
            "reset_dag_runs": true,
            "keep_task_state": true,
        });
        clear(pool, dag_id, body.to_string().as_bytes(), user_id).await?;
        if let Some(note) = &bulk.note {
            crate::dag_run_patch::set_run_note(dag_id, run_id, note, user_id).await?;
        }
        let run = crate::dag_runs::run(pool, dag_id, run_id)
            .await
            .map_err(internal)?
            .ok_or_else(|| ApiError::NotFound("Dag run not found after clearing".to_string()))?;
        runs.push(run);
    }
    Ok(crate::dag_runs::DagRunCollection {
        dag_runs: runs,
        total_entries: bulk.entries.len() as i64,
        total_entries_limit: None,
        next_cursor: None,
        previous_cursor: None,
    }
    .to_json())
}

/// `POST …/dagRuns/{run}/clear` for the shape `clear_run_supported` accepts.
pub async fn clear_run(
    dag_id: &str,
    run_id: &str,
    note: Option<&str>,
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let exists: bool = sqlx::query_scalar(
        "select exists (select 1 from dag_run where dag_id = $1 and run_id = $2)",
    )
    .bind(dag_id)
    .bind(run_id)
    .fetch_one(pool)
    .await
    .map_err(internal)?;
    if !exists {
        return Err(ApiError::NotFound(format!(
            "The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
        )));
    }
    let has_dag: bool = sqlx::query_scalar("select exists (select 1 from dag where dag_id = $1)")
        .bind(dag_id)
        .fetch_one(pool)
        .await
        .map_err(internal)?;
    if !has_dag {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    }
    let body = json!({
        "dry_run": false,
        "only_failed": false,
        "only_running": false,
        "dag_run_id": run_id,
        "reset_dag_runs": true,
        "keep_task_state": true,
    });
    clear(pool, dag_id, body.to_string().as_bytes(), user_id).await?;
    if let Some(note) = note {
        crate::dag_run_patch::set_run_note(dag_id, run_id, note, user_id).await?;
    }
    let run = crate::dag_runs::run(pool, dag_id, run_id)
        .await
        .map_err(internal)?
        .ok_or_else(|| {
            ApiError::NotFound(format!(
                "The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
            ))
        })?;
    Ok(run.to_json())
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
        assert!(effective_clear_tasks(&probe_dag(base.clone()), None).is_some());
        for (name, task) in [
            (
                "executor_config",
                json!({"task_id": "t", "task_type": "EmptyOperator",
                       "executor_config": {"__type": "dict", "__var": {"pod_override": {}}}}),
            ),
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
                effective_clear_tasks(&probe_dag(task), None).is_none(),
                "{name} should stay on the proxy"
            );
        }
        let empty_executor = json!({
            "tasks": [{"__var": {"task_id": "t", "task_type": "EmptyOperator",
                                 "executor_config": {"__type": "dict", "__var": {}}}}]
        });
        assert!(effective_clear_tasks(&empty_executor, None).is_some());
    }

    #[test]
    fn effective_clear_tasks_feed_relative_priority_weights() {
        let dag = json!({"tasks": [
            {"__var": {"task_id": "a", "task_type": "EmptyOperator",
                       "downstream_task_ids": ["b"], "weight_rule": "downstream"}},
            {"__var": {"task_id": "b", "task_type": "EmptyOperator"}}
        ]});
        let defaults = json!({"tasks": {"priority_weight": 4}});
        let tasks = effective_clear_tasks(&dag, Some(&defaults)).expect("supported");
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
        let tasks = effective_clear_tasks(&dag, Some(&defaults)).expect("supported");
        assert_eq!(tasks["t"]["retries"], json!(5));
        assert_eq!(tasks["t"]["queue"], json!("probe_queue"));
        assert_eq!(tasks["t"]["weight_rule"], json!("absolute"));

        for (name, defaults) in [
            (
                "executor_config",
                json!({"tasks": {"executor_config": {"pod_override": {}}}}),
            ),
            ("float_retries", json!({"tasks": {"retries": 2.5}})),
            ("null_weight_rule", json!({"tasks": {"weight_rule": null}})),
        ] {
            assert!(
                effective_clear_tasks(&dag, Some(&defaults)).is_none(),
                "client_defaults {name} should stay on the proxy"
            );
        }
    }
}

/// One matched partition run: `(id, run_id, partition_key, partition_date)`.
type PartitionRun = (i32, String, Option<String>, Option<DateTime<Utc>>);

/// The `clearPartitions` shapes this port answers: exactly one of `run_id`, `partition_key` or a
/// partition date window, with `clear_task_instances` and `dry_run` optional. Invalid shapes stay
/// on the proxy, including their 422s (`datamodels/dag_run.py:332-354`).
pub fn clear_partitions_supported(bytes: &[u8]) -> bool {
    let Ok(Value::Object(body)) = serde_json::from_slice::<Value>(bytes) else {
        return false;
    };
    let allowed = [
        "run_id",
        "partition_key",
        "partition_date_start",
        "partition_date_end",
        "clear_task_instances",
        "dry_run",
    ];
    if body.keys().any(|key| !allowed.contains(&key.as_str())) {
        return false;
    }
    match body.get("clear_task_instances") {
        None | Some(Value::Bool(_)) => {}
        _ => return false,
    }
    match body.get("dry_run") {
        None | Some(Value::Bool(_)) => {}
        _ => return false,
    }
    let run_present = match body.get("run_id") {
        None | Some(Value::Null) => false,
        Some(Value::String(_)) => true,
        Some(_) => return false,
    };
    let key_present = match body.get("partition_key") {
        None | Some(Value::Null) => false,
        Some(Value::String(_)) => true,
        Some(_) => return false,
    };
    let mut window_present = false;
    for key in ["partition_date_start", "partition_date_end"] {
        match body.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(text)) => {
                if chrono::DateTime::parse_from_rfc3339(text).is_err() {
                    return false;
                }
                window_present = true;
            }
            Some(_) => return false,
        }
    }
    (run_present as u8 + key_present as u8 + window_present as u8) == 1
}

fn partition_bound(
    body: &serde_json::Map<String, Value>,
    key: &str,
    timetable: &airflow_timetable::Timetable,
) -> Option<DateTime<Utc>> {
    let text = body.get(key)?.as_str()?;
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|value| timetable.localize_partition_datetime(value.with_timezone(&Utc)))
}

/// `POST /dags/{dag_id}/clearPartitions` for the shapes `clear_partitions_supported` accepts:
/// the partition fields of the selected runs are reset, the requested TaskInstances are cleared and
/// the counts come back (`routes/public/dag_run.py:480-510`, `models/dagrun.py:2914-3060`).
pub async fn clear_partitions(dag_id: &str, bytes: &[u8]) -> Result<String, ApiError> {
    let body = match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Object(body)) => body,
        _ => {
            return Err(ApiError::BadRequest(
                "The request body must be a JSON object".to_string(),
            ));
        }
    };
    let dry_run = body.get("dry_run").and_then(Value::as_bool).unwrap_or(true);
    let clear_tis = body
        .get("clear_task_instances")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let run_id = body.get("run_id").and_then(Value::as_str);
    let partition_key = body.get("partition_key").and_then(Value::as_str);
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let some_data: Option<sqlx::types::Json<Value>> = sqlx::query_scalar(
        "select s.data from serialized_dag s join dag_version v on v.id = s.dag_version_id \
         where s.dag_id = $1 order by v.version_number desc limit 1",
    )
    .bind(dag_id)
    .fetch_optional(pool)
    .await
    .map_err(internal)?;
    let Some(data) = some_data else {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    };
    let timetable = data
        .0
        .get("dag")
        .and_then(|dag| dag.get("timetable"))
        .and_then(|timetable| airflow_timetable::from_serialized(timetable).ok())
        .ok_or_else(|| {
            ApiError::NotPorted("the partition date window needs the native timetable".to_string())
        })?;
    let start = partition_bound(&body, "partition_date_start", &timetable);
    let end = partition_bound(&body, "partition_date_end", &timetable);

    let runs: Vec<PartitionRun> = if let Some(run_id) = run_id {
        sqlx::query_as(
            "select id, run_id, partition_key, partition_date from dag_run \
                 where dag_id = $1 and run_id = $2 order by partition_date, run_id",
        )
        .bind(dag_id)
        .bind(run_id)
        .fetch_all(pool)
        .await
        .map_err(internal)?
    } else if let Some(partition_key) = partition_key {
        sqlx::query_as(
            "select id, run_id, partition_key, partition_date from dag_run \
                 where dag_id = $1 and partition_key = $2 order by partition_date, run_id",
        )
        .bind(dag_id)
        .bind(partition_key)
        .fetch_all(pool)
        .await
        .map_err(internal)?
    } else if start.is_some() || end.is_some() {
        sqlx::query_as(
            "select id, run_id, partition_key, partition_date from dag_run \
                 where dag_id = $1 and (partition_key is not null or partition_date is not null) \
                   and ($2::timestamptz is null or partition_date >= $2) \
                   and ($3::timestamptz is null or partition_date <= $3) \
                 order by partition_date, run_id",
        )
        .bind(dag_id)
        .bind(start)
        .bind(end)
        .fetch_all(pool)
        .await
        .map_err(internal)?
    } else {
        return Err(ApiError::BadRequest(
            "Exactly one selector must be provided".to_string(),
        ));
    };
    // Runs already cleared (both fields none) are skipped without `clear_task_instances`.
    let ids: Vec<i32> = runs
        .iter()
        .filter(|(_, _, key, date)| key.is_some() || date.is_some())
        .map(|(id, _, _, _)| *id)
        .collect();
    if !dry_run && !ids.is_empty() {
        sqlx::query(
            "update dag_run set partition_key = null, partition_date = null where id = any($1)",
        )
        .bind(&ids)
        .execute(pool)
        .await
        .map_err(internal)?;
    }
    let mut task_instances_cleared: i64 = 0;
    if clear_tis {
        let run_ids: Vec<String> = runs
            .iter()
            .map(|(_, run_id, _, _)| run_id.clone())
            .collect();
        if !run_ids.is_empty() {
            task_instances_cleared = sqlx::query_scalar(
                "select count(*) from task_instance where dag_id = $1 and run_id = any($2)",
            )
            .bind(dag_id)
            .bind(&run_ids)
            .fetch_one(pool)
            .await
            .map_err(internal)?;
            if !dry_run {
                for run_id in &run_ids {
                    let clear_body = json!({
                        "dry_run": false,
                        "only_failed": false,
                        "only_running": false,
                        "dag_run_id": run_id,
                        "reset_dag_runs": true,
                        "keep_task_state": true,
                    });
                    clear(pool, dag_id, clear_body.to_string().as_bytes(), None).await?;
                }
            }
        }
    }
    Ok(json!({
        "dag_runs_cleared": ids.len() as i64,
        "task_instances_cleared": task_instances_cleared,
        "dry_run": dry_run,
    })
    .to_string())
}
