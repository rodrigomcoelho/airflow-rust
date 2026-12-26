//! Human-in-the-loop reads and responses for the `/required_actions` page (RT-31).
//!
//! Sources, under `apache/airflow@3.4.0`:
//! - `core_api/routes/public/hitl.py:172-293` (the response write: locks, 404/409/403/400 cases,
//!   the recorded columns and the event-driven resume) and `:373-498` (the collection);
//! - `models/hitl.py:181-197` (`as_resume_event_payload`, shared with the scheduler sweep);
//! - `models/trigger.py:594-675` (`handle_event_submit`: the resume writes `next_kwargs.event`,
//!   clears the trigger and schedules the Task Instance);
//! - `core_api/datamodels/hitl.py:32-84` (the request/response shapes).
//!
//! The collection is `airflow-dags::hitl::details` (the native `GET hitlDetails` route) so the
//! page, a bookmark and the REST route answer from one SQL path. The resume event matches the one
//! `airflow-scheduler`'s HITL timeout sweep already writes, because both feed the same
//! `execute_complete` contract.

use std::collections::HashSet;

use airflow_ui_api::dto::hitl::{
    HitlDetailCollection, HitlResponse, HitlResponseRequest, HitlUser,
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};

use crate::error::ApiError;

/// `FORBIDDEN_XCOM_KEYS` (`airflow_shared/serialization/__init__.py:32-43`); `params_input` is
/// serialized into the resume event, so it gets the same guard XCom uses.
const FORBIDDEN_KEYS: [&str; 8] = [
    "__classname__",
    "__version__",
    "__data__",
    "__id__",
    "__cache__",
    "__type",
    "__source",
    "__var",
];

/// `GET /api/v2/dags/~/dagRuns/~/hitlDetails` with the page's filters.
pub async fn details(
    pool: &PgPool,
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<HitlDetailCollection, ApiError> {
    let params = airflow_dags::hitl::parse_params(query).map_err(param_error)?;
    let collection = airflow_dags::hitl::details(pool, "~", "~", &params, readable_dags).await?;
    // The domain serializer and the UI DTO share their wire names; one round trip keeps a single
    // field list instead of a field-by-field copy (proved by the DTO test).
    let value =
        serde_json::to_value(&collection).map_err(|error| ApiError::Internal(error.to_string()))?;
    serde_json::from_value(value).map_err(|error| ApiError::Internal(error.to_string()))
}

/// `PATCH /api/v2/dags/{dag}/dagRuns/{run}/taskInstances/{task}/{map}/hitlDetails`.
///
/// `user_id` is the authenticated principal; `user_name` its display name. Returns the recorded
/// response, and schedules the parked Task Instance with the resume event when it was still
/// waiting.
pub async fn respond(
    pool: &PgPool,
    request: &HitlResponseRequest,
    user_id: &str,
    user_name: &str,
) -> Result<HitlResponse, ApiError> {
    if request.chosen_options.is_empty() {
        return Err(ApiError::Response {
            status: 422,
            message: "chosen_options must contain at least one option".to_string(),
        });
    }
    let params_input = if request.params_input.is_null() {
        json!({})
    } else {
        request.params_input.clone()
    };
    if let Some(keys) = reserved_keys(&params_input, "params_input") {
        return Err(ApiError::Response {
            status: 422,
            message: format!(
                "{keys} contains reserved serialization keys: These keys are reserved for internal use."
            ),
        });
    }

    let mut transaction = pool.begin().await?;
    let task_instance = match lock_task_instance(&mut transaction, request).await? {
        TaskInstanceLock::NotFound => {
            return Err(ApiError::Response {
                status: 404,
                message: format!(
                    "The Task Instance with dag_id: `{}`, run_id: `{}`, task_id: `{}` and map_index: `{}` was not found",
                    request.dag_id, request.dag_run_id, request.task_id, request.map_index,
                ),
            });
        }
        TaskInstanceLock::Archived => {
            return Err(ApiError::Response {
                status: 409,
                message: "The Task Instance is no longer current".to_string(),
            });
        }
        TaskInstanceLock::Locked(row) => row,
    };
    let ti_id: String = task_instance.try_get("id")?;

    let Some(detail) = lock_detail(&mut transaction, &ti_id).await? else {
        return Err(ApiError::Response {
            status: 404,
            message: format!(
                "Human-in-the-loop detail does not exist for Task Instance with id {ti_id}"
            ),
        });
    };
    let created_at: DateTime<Utc> = detail.try_get("created_at")?;
    let responded_at: Option<DateTime<Utc>> = detail.try_get("responded_at")?;
    if responded_at.is_some() {
        return Err(ApiError::Response {
            status: 409,
            message: format!(
                "Human-in-the-loop detail has already been updated for Task Instance with id {ti_id} and is not allowed to write again."
            ),
        });
    }
    if let Some(loaded) = request
        .request_created_at
        .as_deref()
        .and_then(parse_datetime)
        && loaded != created_at
    {
        return Err(ApiError::Response {
            status: 409,
            message: "The Human-in-the-loop request was replaced after it was loaded. Reload it and answer the request that is waiting now.".to_string(),
        });
    }

    let assigned: Vec<Value> = detail
        .try_get::<Option<Value>, _>("assignees")?
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default();
    let assigned_ids: HashSet<String> = assigned
        .iter()
        .filter_map(|user| user.get("id").and_then(Value::as_str))
        .map(str::to_string)
        .collect();
    if assigned_denies(
        &assigned_ids,
        user_id,
        airflow_auth::simple::enabled() && airflow_auth::simple::all_admins(),
    ) {
        // The refusal names `get_name()`, not the display name the response records.
        let name = login_name(&mut transaction, user_id)
            .await?
            .unwrap_or_else(|| user_name.to_string());
        return Err(ApiError::Response {
            status: 403,
            message: format!("User={name} (id={user_id}) is not a respondent for the task."),
        });
    }

    let allowed: Vec<String> = detail
        .try_get::<Option<Value>, _>("options")?
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default()
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect();
    let allowed_set: HashSet<&str> = allowed.iter().map(String::as_str).collect();
    let mut invalid: Vec<String> = request
        .chosen_options
        .iter()
        .filter(|option| !allowed_set.contains(option.as_str()))
        .cloned()
        .collect();
    if !invalid.is_empty() {
        invalid.sort();
        let mut allowed_sorted = allowed.clone();
        allowed_sorted.sort();
        return Err(ApiError::Response {
            status: 400,
            message: format!(
                "Invalid options {}; allowed options are {}.",
                python_list(&invalid),
                python_list(&allowed_sorted)
            ),
        });
    }
    let multiple: Option<bool> = detail.try_get("multiple")?;
    if multiple != Some(true) && request.chosen_options.len() > 1 {
        return Err(ApiError::Response {
            status: 400,
            message: "Multiple options chosen but this Human-in-the-loop task accepts only a single option.".to_string(),
        });
    }
    let params = detail
        .try_get::<Option<Value>, _>("params")?
        .unwrap_or_else(|| json!({}));
    if let Err(message) = airflow_dags::hitl_params::validate_params_input(&params, &params_input) {
        return Err(ApiError::Response {
            status: 400,
            message,
        });
    }

    let state: Option<String> = task_instance.try_get("state")?;
    if !matches!(state.as_deref(), Some("awaiting_input" | "deferred")) {
        return Err(ApiError::Response {
            status: 409,
            message: "The Task Instance is no longer waiting for a response, so this Human-in-the-loop response was not recorded.".to_string(),
        });
    }

    let responded_by = json!({ "name": user_name, "id": user_id });
    sqlx::query(
        r#"
        update hitl_detail
           set responded_by = $2, responded_at = now(), chosen_options = $3, params_input = $4
         where ti_id = $1::uuid
        "#,
    )
    .bind(&ti_id)
    .bind(&responded_by)
    .bind(json!(request.chosen_options))
    .bind(&params_input)
    .execute(&mut *transaction)
    .await?;

    let event = json!({
        "chosen_options": request.chosen_options,
        "params_input": params_input,
        "responded_at": serde_datetime(Utc::now()),
        "responded_by_user": responded_by,
        "timedout": false,
    });
    resume(&mut transaction, &ti_id, event).await?;

    let row = sqlx::query(
        "select responded_at, responded_by, chosen_options, params_input from hitl_detail where ti_id = $1::uuid",
    )
    .bind(&ti_id)
    .fetch_one(&mut *transaction)
    .await?;
    transaction.commit().await?;

    let recorded_at: DateTime<Utc> = row.try_get("responded_at")?;
    let responded_by: Option<Value> = row.try_get("responded_by")?;
    let chosen_options: Option<Value> = row.try_get("chosen_options")?;
    let params_input: Option<Value> = row.try_get("params_input")?;
    Ok(HitlResponse {
        responded_by: HitlUser {
            id: user_id.to_string(),
            name: name_of(&responded_by, user_name),
        },
        responded_at: isoformat(recorded_at),
        chosen_options: chosen_options
            .and_then(|value| value.as_array().cloned())
            .unwrap_or_default()
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        params_input: params_input.unwrap_or_else(|| json!({})),
    })
}

/// The REST `PATCH .../hitlDetails` response over the resolved task scope.
#[expect(clippy::too_many_arguments)]
pub async fn respond_rest(
    pool: &PgPool,
    dag_id: &str,
    dag_run_id: &str,
    task_id: &str,
    map_index: i32,
    region_id: Option<&str>,
    region_index: Option<i32>,
    chosen_options: Vec<String>,
    params_input: Value,
    request_created_at: Option<String>,
    user_id: &str,
    user_name: &str,
) -> Result<String, ApiError> {
    let request = HitlResponseRequest {
        dag_id: dag_id.to_string(),
        dag_run_id: dag_run_id.to_string(),
        task_id: task_id.to_string(),
        map_index,
        region_id: region_id.map(str::to_string),
        region_index,
        chosen_options,
        params_input,
        request_created_at,
    };
    let response = respond(pool, &request, user_id, user_name).await?;
    serde_json::to_string(&response).map_err(|error| ApiError::Internal(error.to_string()))
}

/// FAB's `User.get_name`: `username or email` (`fab/auth_manager/models/__init__.py:363-364`).
async fn login_name(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    user_id: &str,
) -> Result<Option<String>, sqlx::Error> {
    let Ok(id) = user_id.parse::<i32>() else {
        return Ok(None);
    };
    // A Simple username may be a number, which must not select the FAB account with that id.
    if airflow_auth::simple::enabled() {
        return Ok(None);
    }
    sqlx::query_scalar("select coalesce(nullif(username, ''), email) from ab_user where id = $1")
        .bind(id)
        .fetch_optional(&mut **transaction)
        .await
}

/// `User.get_display_name` (`fab/auth_manager/models/__init__.py:366-367`): `first last`.
///
/// A principal that is not a FAB row (a non-database auth manager) keeps its id, the same
/// fallback `BaseUser.get_display_name` uses.
pub async fn user_display_name(pool: &PgPool, user_id: &str) -> Result<String, ApiError> {
    // A Simple username may be a number, which must not select the FAB account with that id.
    if airflow_auth::simple::enabled() {
        return Ok(user_id.to_string());
    }
    let Ok(id) = user_id.parse::<i32>() else {
        return Ok(user_id.to_string());
    };
    let Some(row) = sqlx::query("select first_name, last_name from ab_user where id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await?
    else {
        return Ok(user_id.to_string());
    };
    let first: Option<String> = row.try_get("first_name")?;
    let last: Option<String> = row.try_get("last_name")?;
    Ok(format!(
        "{} {}",
        first.unwrap_or_default(),
        last.unwrap_or_default()
    ))
}

/// `handle_event_submit` (`trigger.py:594-675`) for a HITL response: the event goes next to the
/// stored kwargs and the Task Instance becomes schedulable again.
async fn resume(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ti_id: &str,
    event: Value,
) -> Result<(), sqlx::Error> {
    let stored: Option<Value> =
        sqlx::query_scalar("select next_kwargs from task_instance where id = $1::uuid")
            .bind(ti_id)
            .fetch_one(&mut **transaction)
            .await?;
    let mut next_kwargs = stored.unwrap_or_else(|| json!({}));
    match &mut next_kwargs {
        Value::Object(kwargs) => {
            kwargs.insert("event".to_string(), event);
        }
        _ => next_kwargs = json!({ "event": event }),
    }
    sqlx::query(
        r#"
        update task_instance
           set next_kwargs = $2, trigger_id = null, state = 'scheduled', scheduled_dttm = now(),
               updated_at = now()
         where id = $1::uuid
        "#,
    )
    .bind(ti_id)
    .bind(&next_kwargs)
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

enum TaskInstanceLock {
    NotFound,
    Archived,
    Locked(sqlx::postgres::PgRow),
}

/// `_get_task_instance_with_hitl_detail`'s current-attempt lookup, then the PK re-read lock and
/// `working_set` check (`hitl.py:103-154,238-244`).
async fn lock_task_instance(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    request: &HitlResponseRequest,
) -> Result<TaskInstanceLock, sqlx::Error> {
    // Region coordinates win when the caller sent them (`resolve_task_scope`); otherwise a mapped
    // `map_index` addresses `region_index` and `-1` the sentinel region of the plain row.
    let sql = if request.region_id.is_some() {
        "select ti.id::text from task_instance ti \
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.working_set \
           and ti.region_id = $4::uuid and ti.region_index = $5 \
         order by ti.id limit 1"
    } else if request.map_index == -1 {
        "select ti.id::text from task_instance ti \
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.working_set \
           and ti.region_index = $4 and ti.region_id = '00000000-0000-0000-0000-000000000000'::uuid \
         order by ti.id limit 1"
    } else {
        "select ti.id::text from task_instance ti \
         where ti.dag_id = $1 and ti.run_id = $2 and ti.task_id = $3 and ti.working_set \
           and ti.region_index = $4 \
         order by ti.id limit 1"
    };
    let query = sqlx::query_scalar::<_, String>(sql)
        .bind(&request.dag_id)
        .bind(&request.dag_run_id)
        .bind(&request.task_id);
    let query = match (&request.region_id, request.region_index) {
        (Some(region_id), region_index) => query.bind(region_id).bind(region_index.unwrap_or(-1)),
        (None, _) => query.bind(request.map_index),
    };
    let Some(id) = query.fetch_optional(&mut **transaction).await? else {
        return Ok(TaskInstanceLock::NotFound);
    };
    let locked = sqlx::query(
        "select ti.id::text as id, ti.state, ti.working_set from task_instance ti \
         where ti.id = $1::uuid for update of ti",
    )
    .bind(&id)
    .fetch_optional(&mut **transaction)
    .await?;
    Ok(match locked {
        Some(row) => match row.try_get::<Option<bool>, _>("working_set")? {
            Some(true) => TaskInstanceLock::Locked(row),
            _ => TaskInstanceLock::Archived,
        },
        None => TaskInstanceLock::Archived,
    })
}

/// The row lock on the HITL detail, scoped with `of` so the eager join does not lock the nullable
/// side of the outer join (`hitl.py:206-216`).
async fn lock_detail(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ti_id: &str,
) -> Result<Option<sqlx::postgres::PgRow>, sqlx::Error> {
    sqlx::query(
        r#"
        select created_at, responded_at, options, assignees, multiple, params
          from hitl_detail
         where ti_id = $1::uuid
           for update of hitl_detail
        "#,
    )
    .bind(ti_id)
    .fetch_optional(&mut **transaction)
    .await
}

/// `SimpleAuthManager.is_authorized_hitl_task` (`simple_auth_manager.py:408-422`): under
/// `all_admins` anyone may respond; otherwise the caller must be one of the assignees.
fn assigned_denies(assigned: &HashSet<String>, user_id: &str, simple_all_admins: bool) -> bool {
    !assigned.is_empty() && !assigned.contains(user_id) && !simple_all_admins
}

/// The display name of the recorded user from its stored JSON copy.
fn name_of(responded_by: &Option<Value>, fallback: &str) -> String {
    responded_by
        .as_ref()
        .and_then(|user| user.get("name"))
        .and_then(Value::as_str)
        .unwrap_or(fallback)
        .to_string()
}

/// The pydantic validator error the XCom write bodies raise for a reserved key.
pub(crate) fn check_reserved_keys(value: &Value, root: &str) -> Result<(), ApiError> {
    match reserved_keys(value, root) {
        Some(found) => Err(ApiError::Response {
            status: 422,
            message: format!("Value error, {found}. These keys are reserved for internal use."),
        }),
        None => Ok(()),
    }
}

/// `find_reserved_keys` (`datamodels/common.py:39-90`): the first mapping holding a reserved key
/// and the keys it holds.
pub fn reserved_keys(value: &Value, root: &str) -> Option<String> {
    match value {
        Value::Object(object) => {
            let found: Vec<&str> = FORBIDDEN_KEYS
                .iter()
                .copied()
                .filter(|key| object.contains_key(*key))
                .collect();
            if !found.is_empty() {
                let mut found = found;
                found.sort_unstable();
                return Some(format!(
                    "{root} contains reserved serialization keys: {}",
                    found.join(", ")
                ));
            }
            object
                .iter()
                .find_map(|(key, item)| reserved_keys(item, &format!("{root}.{key}")))
        }
        Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(index, item)| reserved_keys(item, &format!("{root}[{index}]"))),
        _ => None,
    }
}

/// Python's `repr(list[str])`, which the reference's error detail embeds.
fn python_list(values: &[String]) -> String {
    let items: Vec<String> = values
        .iter()
        .map(|value| format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'")))
        .collect();
    format!("[{}]", items.join(", "))
}

/// `isoformat` with a `Z` suffix, matching the REST serializers.
fn isoformat(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

/// Pydantic's `AwareDatetime` for the `request_created_at` echo.
fn parse_datetime(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(value) = DateTime::parse_from_rfc3339(value) {
        return Some(value.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(value) = chrono::NaiveDateTime::parse_from_str(value, format) {
            return Some(value.and_utc());
        }
    }
    None
}

/// `serde.serialize`'s datetime form, the one `airflow-scheduler`'s HITL sweep already stores.
fn serde_datetime(value: DateTime<Utc>) -> Value {
    let timestamp =
        value.timestamp() as f64 + f64::from(value.timestamp_subsec_micros()) / 1_000_000.0;
    let tz_class = if airflow_config::multi_team() {
        "pendulum.tz.timezone.Timezone"
    } else {
        "pendulum.tz.timezone.FixedTimezone"
    };
    json!({
        "__classname__": "datetime.datetime",
        "__version__": 2,
        "__data__": {
            "timestamp": timestamp,
            "tz": {
                "__classname__": "builtins.tuple",
                "__version__": 1,
                "__data__": ["UTC", tz_class, 1, true],
            },
        },
    })
}

/// A query-validation failure keeps the reference status and detail (`ParamError` is the domain
/// layer's FastAPI shape).
pub(super) fn param_error(error: airflow_dags::hitl::ParamError) -> ApiError {
    let status = error.status();
    let body = error.body();
    let message = serde_json::from_str::<Value>(&body)
        .ok()
        .and_then(|value| value.get("detail").cloned())
        .map(|detail| match detail {
            Value::String(message) => message,
            other => other.to_string(),
        })
        .unwrap_or(body);
    ApiError::Response { status, message }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserved_keys_are_found_with_their_path() {
        assert_eq!(
            reserved_keys(&json!({"a": {"__classname__": "x"}}), "params_input").as_deref(),
            Some("params_input.a contains reserved serialization keys: __classname__")
        );
        assert_eq!(
            reserved_keys(
                &json!({"list": [{"__var": 1, "__type": "x"}]}),
                "params_input"
            )
            .as_deref(),
            Some("params_input.list[0] contains reserved serialization keys: __type, __var")
        );
        assert!(reserved_keys(&json!({"ok": 1}), "params_input").is_none());
    }

    #[test]
    fn the_python_list_matches_the_reference_detail() {
        assert_eq!(python_list(&[]), "[]");
        assert_eq!(
            python_list(&["Approve".to_string(), "Reject".to_string()]),
            "['Approve', 'Reject']"
        );
        assert_eq!(python_list(&["it's".to_string()]), r"['it\'s']");
    }

    #[test]
    fn the_resume_event_matches_the_scheduler_encoding() {
        let value = serde_datetime(
            DateTime::parse_from_rfc3339("2026-01-15T12:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        );
        assert_eq!(value["__classname__"], "datetime.datetime");
        assert_eq!(value["__data__"]["timestamp"], 1_768_478_400.0);
        assert_eq!(value["__data__"]["tz"]["__data__"][0], "UTC");
    }

    #[test]
    fn only_an_unassigned_non_admin_is_refused() {
        let assigned = HashSet::from(["airflow".to_string()]);
        assert!(!assigned_denies(&assigned, "airflow", false));
        assert!(assigned_denies(&assigned, "other", false));
        assert!(!assigned_denies(&assigned, "other", true));
        assert!(!assigned_denies(&HashSet::new(), "other", false));
    }

    #[test]
    fn the_created_at_echo_accepts_the_get_endpoint_spelling() {
        let parsed = parse_datetime("2026-01-15T11:56:20Z").unwrap();
        assert_eq!(isoformat(parsed), "2026-01-15T11:56:20Z");
        assert_eq!(
            parse_datetime("2026-01-15T11:56:20.123456Z")
                .map(isoformat)
                .as_deref(),
            Some("2026-01-15T11:56:20.123456Z")
        );
        assert!(parse_datetime("not a date").is_none());
    }
}
