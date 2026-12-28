//! `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}`.
//!
//! Sources: `core_api/routes/public/dag_run.py:201-254` (route: run 404, `get_dag_for_run`, update
//! mask, note applied before state), `core_api/datamodels/dag_run.py:39-51`
//! (`DagRunMutableStates` and `DAGRunPatchBody`), `core_api/services/public/dag_run.py:198-254`
//! (`patch_dag_run_state`, `patch_dag_run_note`) and `models/dagrun.py:650-727`
//! (`DagRun.set_state`: which dates move). The terminal transition is
//! `api/common/mark_tasks.py:218-320,322-450`: `success`/`failed` move running task instances to
//! the new state and pending ones to `skipped`, `queued` only moves the run.
//!
//! Known gaps, marked at the code: the terminal transition covers every task instance of the run
//! (the serialized Dag's task list and its teardown exemption are not applied, as in ADR-032).
//! Plugin listeners are called through `airflow_db::listeners`.

use std::collections::HashSet;

use chrono::Utc;
use serde_json::{Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::api_error::{ApiError, extra_errors, field_error, parse_body, unprocessable};

const FIELDS: [&str; 2] = ["state", "note"];
const STATES: [&str; 3] = ["queued", "success", "failed"];
/// `State.finished` and the states a `set_state` call treats as running (`utils/state.py:180-214`).
const FINISHED_TI_STATES: &str = "'success', 'failed', 'skipped', 'upstream_failed', 'removed'";
const RUNNING_TI_STATES: &str = "'running', 'deferred', 'up_for_reschedule', 'awaiting_input'";

struct PatchBody {
    state: Option<&'static str>,
    note: Option<String>,
    /// `model_fields_set`: the keys the client sent, null ones included.
    present: HashSet<String>,
}

fn enum_error(value: &Value) -> Value {
    let mut error = field_error(
        "enum",
        "state",
        "Input should be 'queued', 'success' or 'failed'",
        value,
    );
    error["ctx"] = json!({ "expected": "'queued', 'success' or 'failed'" });
    error
}

fn parse_patch(bytes: &[u8]) -> Result<PatchBody, ApiError> {
    let body = parse_body(bytes)?;
    let mut errors = Vec::new();

    let state = match body.get("state") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let found = value
                .as_str()
                .and_then(|text| STATES.iter().copied().find(|state| *state == text));
            if found.is_none() {
                errors.push(enum_error(value));
            }
            found
        }
    };
    let note = match body.get("note") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(value) => {
            errors.push(field_error(
                "string_type",
                "note",
                "Input should be a valid string",
                value,
            ));
            None
        }
    };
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
    errors.extend(extra_errors(&body, &FIELDS));
    if !errors.is_empty() {
        return Err(unprocessable(errors));
    }

    Ok(PatchBody {
        state,
        note,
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

/// `patch_dag_run_note`: `""` drops the note, a value inserts or overwrites it in place.
pub(crate) async fn set_note(
    tx: &mut Transaction<'_, Postgres>,
    run_pk: i32,
    note: Option<&str>,
    user_id: Option<&str>,
) -> Result<(), sqlx::Error> {
    if matches!(note, Some("")) {
        sqlx::query("delete from dag_run_note where dag_run_id = $1")
            .bind(run_pk)
            .execute(&mut **tx)
            .await?;
        return Ok(());
    }
    sqlx::query(
        r#"
        insert into dag_run_note (dag_run_id, user_id, content, created_at, updated_at)
        values ($1, $2, $3, now(), now())
        on conflict (dag_run_id) do update
           set content = excluded.content, user_id = excluded.user_id, updated_at = now()
        "#,
    )
    .bind(run_pk)
    .bind(user_id)
    .bind(note)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// `patch_dag_run_note` for the clear route: `""` drops the note.
pub async fn set_run_note(
    dag_id: &str,
    run_id: &str,
    note: &str,
    user_id: Option<&str>,
) -> Result<(), ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    let run_pk: Option<i32> =
        sqlx::query_scalar("select id from dag_run where dag_id = $1 and run_id = $2")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(pool)
            .await
            .map_err(internal)?;
    let Some(run_pk) = run_pk else {
        return Err(ApiError::NotFound(format!(
            "The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
        )));
    };
    let mut tx = pool.begin().await.map_err(internal)?;
    set_note(&mut tx, run_pk, Some(note), user_id)
        .await
        .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(())
}

/// `DagRun.set_state` for the three states a patch may set.
async fn apply_state(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    current: Option<&str>,
    state: &str,
) -> Result<(), sqlx::Error> {
    let now = Utc::now();
    if current == Some(state) {
        // Re-setting the same state only refreshes `queued_at`.
        if state == "queued" {
            sqlx::query(
                "update dag_run set queued_at = $3, updated_at = $3 where dag_id = $1 and run_id = $2",
            )
            .bind(dag_id)
            .bind(run_id)
            .bind(now)
            .execute(&mut **tx)
            .await?;
        }
        return Ok(());
    }
    if state == "queued" {
        sqlx::query(
            r#"
            update dag_run
               set state = $3, queued_at = $4, start_date = null, end_date = null, updated_at = $4
             where dag_id = $1 and run_id = $2
            "#,
        )
        .bind(dag_id)
        .bind(run_id)
        .bind(state)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        return Ok(());
    }

    sqlx::query(
        r#"
        update dag_run
           set state = $3,
               end_date = case when state is null or state in ('queued', 'running')
                               then $4 else end_date end,
               updated_at = $4
         where dag_id = $1 and run_id = $2
        "#,
    )
    .bind(dag_id)
    .bind(run_id)
    .bind(state)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    terminal_task_instances(tx, dag_id, run_id, state, now).await
}

/// `_set_dag_run_terminal_state`: running task instances reach `state`, every non-finished and
/// non-running one is skipped. `TaskInstance.set_state` closes `end_date` and recomputes `duration`.
async fn terminal_task_instances(
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    state: &str,
    now: chrono::DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    // shortcut: teardown tasks are skipped too; ADR-032 leaves setups/teardowns out of the port.
    let pending = format!(
        r#"
        update task_instance
           set state = 'skipped',
               start_date = coalesce(start_date, $3),
               end_date = coalesce(end_date, $3),
               duration = extract(epoch from (coalesce(end_date, $3) - coalesce(start_date, $3))),
               updated_at = $3
         where dag_id = $1 and run_id = $2 and working_set
           and (state is null
                or (state not in ({FINISHED_TI_STATES}) and state not in ({RUNNING_TI_STATES})))
        "#
    );
    sqlx::query(sqlx::AssertSqlSafe(pending))
        .bind(dag_id)
        .bind(run_id)
        .bind(now)
        .execute(&mut **tx)
        .await?;

    let running = format!(
        r#"
        update task_instance
           set state = $3,
               start_date = coalesce(start_date, $4),
               end_date = coalesce(end_date, $4),
               duration = extract(epoch from (coalesce(end_date, $4) - coalesce(start_date, $4))),
               updated_at = $4
         where dag_id = $1 and run_id = $2 and working_set
           and state in ({RUNNING_TI_STATES})
        "#
    );
    sqlx::query(sqlx::AssertSqlSafe(running))
        .bind(dag_id)
        .bind(run_id)
        .bind(state)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// `killed_tis` of `_set_dag_run_terminal_state`: the running, non-teardown task instances of the
/// Dag's tasks, read before the state change.
async fn running_task_instances(
    pool: &PgPool,
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
) -> Result<Vec<String>, sqlx::Error> {
    let Some(data) = crate::dag_details::latest_serialized_dag(pool, dag_id).await? else {
        return Ok(Vec::new());
    };
    let tasks: Vec<String> = crate::task_settings::DagTasks::from_data(&data)
        .tasks()
        .iter()
        .filter(|(_, task)| task.get("is_teardown").and_then(Value::as_bool) != Some(true))
        .map(|(id, _)| id.clone())
        .collect();
    let running = format!(
        "select id::text from task_instance where dag_id = $1 and run_id = $2 and working_set \
         and task_id = any($3::text[]) and state in ({RUNNING_TI_STATES}) order by id"
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(running))
        .bind(dag_id)
        .bind(run_id)
        .bind(&tasks)
        .fetch_all(&mut **tx)
        .await
}

fn internal(err: impl std::fmt::Display) -> ApiError {
    ApiError::Internal(err.to_string())
}

pub async fn patch(
    pool: &PgPool,
    dag_id: &str,
    run_id: &str,
    bytes: &[u8],
    update_mask: Option<Vec<String>>,
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let mut tx = pool.begin().await.map_err(internal)?;
    let hooks = write(pool, &mut tx, dag_id, run_id, bytes, update_mask, user_id).await?;
    tx.commit().await.map_err(internal)?;
    if let Some(hooks) = hooks {
        hooks.fire().await;
    }

    crate::dag_runs::run(pool, dag_id, run_id)
        .await
        .map_err(internal)?
        .map(|dag_run| dag_run.to_json())
        .ok_or_else(|| ApiError::NotFound("Dag run not found after update".to_string()))
}

/// Listener calls of one patch, to fire once its transaction has committed.
pub(crate) struct Hooks {
    run_pk: i32,
    state: &'static str,
    killed: Vec<String>,
}

impl Hooks {
    pub(crate) async fn fire(self) {
        airflow_db::listeners::dag_run(self.run_pk, self.state, &self.killed).await;
    }
}

/// The writes of [`patch`] inside the caller's transaction.
pub(crate) async fn write(
    pool: &PgPool,
    tx: &mut Transaction<'_, Postgres>,
    dag_id: &str,
    run_id: &str,
    bytes: &[u8],
    update_mask: Option<Vec<String>>,
    user_id: Option<&str>,
) -> Result<Option<Hooks>, ApiError> {
    let body = parse_patch(bytes)?;
    let fields = update_set(&body, update_mask.as_deref());

    let row =
        sqlx::query("select id, state from dag_run where dag_id = $1 and run_id = $2 for update")
            .bind(dag_id)
            .bind(run_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal)?;
    let Some(row) = row else {
        return Err(ApiError::NotFound(format!(
            "The DagRun with dag_id: `{dag_id}` and run_id: `{run_id}` was not found"
        )));
    };
    let run_pk: i32 = row.try_get("id").map_err(internal)?;
    let current: Option<String> = row.try_get("state").map_err(internal)?;

    // `get_dag_for_run` runs on every patch, note-only ones included.
    let dag = sqlx::query_scalar::<_, i32>(
        r#"
        select 1 from dag_version v
        join serialized_dag s on s.dag_version_id = v.id
        where v.dag_id = $1 limit 1
        "#,
    )
    .bind(dag_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal)?;
    if dag.is_none() {
        return Err(ApiError::NotFound(format!(
            "The Dag with ID: `{dag_id}` was not found"
        )));
    }

    if fields.contains("note") {
        set_note(tx, run_pk, body.note.as_deref(), user_id)
            .await
            .map_err(internal)?;
    }
    let mut hooks = None;
    if fields.contains("state")
        && let Some(state) = body.state
    {
        // `patch_dag_run_state` notifies `success` and `failed`; `queued` is silent.
        if state != "queued" && airflow_db::listeners::enabled() {
            let killed = running_task_instances(pool, tx, dag_id, run_id)
                .await
                .map_err(internal)?;
            hooks = Some(Hooks {
                run_pk,
                state,
                killed,
            });
        }
        apply_state(tx, dag_id, run_id, current.as_deref(), state)
            .await
            .map_err(internal)?;
    }
    Ok(hooks)
}

/// `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` against the shared pool.
pub async fn patch_dag_run(
    dag_id: &str,
    run_id: &str,
    bytes: &[u8],
    update_mask: Option<Vec<String>>,
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| ApiError::Internal("database unavailable".to_string()))?;
    patch(pool, dag_id, run_id, bytes, update_mask, user_id).await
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
    fn unset_fields_are_absent() {
        let body = parse_patch(br#"{}"#).expect("empty body is valid");
        assert!(body.state.is_none());
        assert!(body.note.is_none());
        assert!(body.present.is_empty());
    }

    #[test]
    fn a_null_field_is_still_set() {
        let body = parse_patch(br#"{"state": null, "note": null}"#).expect("valid");
        assert!(body.state.is_none());
        assert!(body.present.contains("state") && body.present.contains("note"));
    }

    #[test]
    fn bad_state_is_the_enum_error() {
        let body = error(br#"{"state": "running"}"#).body();
        assert_eq!(
            body,
            r#"{"detail":[{"type":"enum","loc":["body","state"],"msg":"Input should be 'queued', 'success' or 'failed'","input":"running","ctx":{"expected":"'queued', 'success' or 'failed'"}}]}"#
        );
    }

    #[test]
    fn note_length_is_capped() {
        let long = "x".repeat(1001);
        let text = error(format!(r#"{{"note": "{long}"}}"#).as_bytes()).body();
        assert!(text.contains(r#""type":"string_too_long""#), "{text}");
        assert!(text.contains(r#""ctx":{"max_length":1000}"#), "{text}");
    }

    #[test]
    fn unknown_keys_are_forbidden() {
        let text = error(br#"{"state": "success", "state_note": "x"}"#).body();
        assert!(text.contains(r#""type":"extra_forbidden""#), "{text}");
        assert!(text.contains(r#""loc":["body","state_note"]"#), "{text}");
    }

    #[test]
    fn mask_keeps_only_the_named_fields() {
        let body = parse_patch(br#"{"state": "success", "note": "hi"}"#).expect("valid");
        let mask = vec!["note".to_string()];
        let fields = update_set(&body, Some(&mask));
        assert_eq!(fields, HashSet::from(["note"]));
        assert_eq!(update_set(&body, None).len(), 2);
        let empty: Vec<String> = Vec::new();
        assert_eq!(update_set(&body, Some(&empty)).len(), 2);
        let unknown = vec!["bogus".to_string()];
        assert!(update_set(&body, Some(&unknown)).is_empty());
    }
}
